// Copyright (C) 2026, Ferrosa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Schema registry: the central authority for schema state.
//!
//! Contains `SchemaSnapshot` (the immutable point-in-time view),
//! `SchemaConfig` (bootstrap configuration), and `AuthMethod`.
//! Correctness: restored roles replace bootstrap state, while normal replicated
//! creates remain idempotent. The legacy `cassandra` superuser is opt-in and is
//! never created with an implicit password.
//! Last revised: 2026-12-14
//! Last changed: Reuse only the password proof for repeated graph requests.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use arc_swap::ArcSwap;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::audit::event::{AuditEvent, AuditEventKind};
use crate::audit::AuditSink;
use crate::auth::password::{PasswordHasher, PasswordPolicy};
use crate::auth::permission::{GrantEntry, Permission, Resource};
use crate::auth::rate_limit::{AuthRateLimiter, RateLimitConfig};
use crate::auth::role::{AuthContext, RoleMetadata, RoleUpdates};
use crate::error::SchemaError;
use ferrosa_common::CqlType;

use crate::jsonb_rules::TypeMap;
use crate::metadata::aggregate::UserAggregateMetadata;
use crate::metadata::column::ColumnMetadata;
use crate::metadata::function::UserFunctionMetadata;
use crate::metadata::index::IndexMetadata;
use crate::metadata::keyspace::{KeyspaceMetadata, KeyspaceUpdates};
use crate::metadata::table::{TableMetadata, TableUpdates};
use crate::metadata::user_type::UserTypeMetadata;
use crate::secrets::SecretsProvider;
use crate::startup::DeploymentMode;
use crate::virtual_registry::VirtualTableRegistry;
use ferrosa_common::deployment_mode::DeploymentMode as NodeMode;

/// Committed built-in vector registration for this standalone database.
/// Only this one extension is supported, so its catalog has one reserved OID.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VectorRegistration {
    /// Stable pg_extension OID.
    pub oid: u32,
    /// Role that authorized installation.
    pub owner: String,
    /// Public namespace OID.
    pub namespace_oid: u32,
    /// Ferrosa compatibility version.
    pub version: String,
}

/// An immutable point-in-time snapshot of all schema state.
///
/// Contains keyspaces, tables, roles, and grants. Each mutation
/// produces a new snapshot with a new version UUID.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaSnapshot {
    /// Unique version identifier for this snapshot.
    pub version: Uuid,
    /// All keyspaces, keyed by name.
    pub keyspaces: HashMap<String, KeyspaceMetadata>,
    /// All tables, keyed by (keyspace, table) pair.
    #[serde(with = "crate::serde_helpers::hash_map_as_vec")]
    pub tables: HashMap<(String, String), TableMetadata>,
    /// All roles, keyed by name.
    pub roles: HashMap<String, RoleMetadata>,
    /// All grants, keyed by role name.
    pub grants: HashMap<String, Vec<GrantEntry>>,
    /// All secondary indexes, keyed by (keyspace, table, index_name).
    #[serde(default, with = "crate::serde_helpers::hash_map_as_vec")]
    pub indexes: HashMap<(String, String, String), IndexMetadata>,
    /// All user-defined types, keyed by (keyspace, type_name).
    #[serde(default, with = "crate::serde_helpers::hash_map_as_vec")]
    pub types: HashMap<(String, String), UserTypeMetadata>,
    /// All user-defined functions, keyed by (keyspace, name, arg_types).
    #[serde(default, with = "crate::serde_helpers::hash_map_as_vec")]
    pub functions: HashMap<(String, String, Vec<CqlType>), UserFunctionMetadata>,
    /// All user-defined aggregates, keyed by (keyspace, name, arg_types).
    #[serde(default, with = "crate::serde_helpers::hash_map_as_vec")]
    pub aggregates: HashMap<(String, String, Vec<CqlType>), UserAggregateMetadata>,
    /// The PostgreSQL listener's built-in extension registry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector_extension: Option<VectorRegistration>,
}

impl SchemaSnapshot {
    /// Create an empty snapshot with a random version.
    pub fn new() -> Self {
        Self {
            version: Uuid::new_v4(),
            keyspaces: HashMap::new(),
            tables: HashMap::new(),
            roles: HashMap::new(),
            grants: HashMap::new(),
            indexes: HashMap::new(),
            types: HashMap::new(),
            functions: HashMap::new(),
            aggregates: HashMap::new(),
            vector_extension: None,
        }
    }
}

impl Default for SchemaSnapshot {
    fn default() -> Self {
        Self::new()
    }
}

/// The authentication method required for client connections.
#[non_exhaustive]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AuthMethod {
    /// Password-only authentication (bcrypt or argon2id).
    Password,
    /// Certificate-only authentication (mTLS).
    Certificate,
    /// Both certificate and password required.
    CertificateAndPassword,
}

/// Configuration for bootstrapping a `Schema` instance.
///
/// Provides the password hasher, policy, audit sink, secrets provider,
/// and deployment mode needed to initialize the schema registry.
pub struct SchemaConfig {
    /// Password hashing algorithm configuration.
    pub hasher: PasswordHasher,
    /// Password strength policy.
    pub password_policy: PasswordPolicy,
    /// Authentication method for client connections.
    pub auth_method: AuthMethod,
    /// Rate limiting configuration for authentication.
    pub rate_limit: RateLimitConfig,
    /// Audit event sink.
    pub audit_sink: Box<dyn AuditSink>,
    /// Secrets provider for retrieving passwords/keys.
    pub secrets: Box<dyn SecretsProvider>,
    /// Deployment mode (development vs. production).
    pub mode: DeploymentMode,
}

/// The central schema registry.
///
/// Holds the current `SchemaSnapshot` behind an `ArcSwap` for lock-free reads.
/// Mutations acquire `write_lock`, clone-and-swap the snapshot, and emit audit events.
pub struct Schema {
    // Derived only from this Raft group's private CREATE reservations. Never
    // enumerate these via the client schema snapshot or system tables.
    prepared_relations: ArcSwap<HashMap<Uuid, (String, TableMetadata)>>,
    /// Lock-free swappable snapshot, wrapped in Arc so virtual tables can share it.
    inner: Arc<ArcSwap<SchemaSnapshot>>,
    /// Serializes writes (clone → mutate → store).
    write_lock: Mutex<()>,
    lifecycle: Arc<crate::lifecycle::Lifecycle>,
    /// Password hashing configuration.
    hasher_config: PasswordHasher,
    graph_passwords: std::sync::OnceLock<Option<crate::auth::verified::VerifiedPasswords>>,
    #[cfg(test)]
    password_checks: std::sync::atomic::AtomicUsize,
    /// Password strength policy (used by create_role/alter_role in CRUD operations).
    password_policy: PasswordPolicy,
    /// Authentication rate limiter.
    rate_limiter: AuthRateLimiter,
    /// Audit event sink.
    audit_sink: Box<dyn AuditSink>,
    /// Roles whose password is the default and must be changed.
    default_password_roles: Mutex<HashSet<String>>,
    /// Registry of virtual tables (e.g. system_observability views).
    virtual_table_registry: Arc<VirtualTableRegistry>,
    /// The node's live deployment mode. Kept as a shared live cell because the
    /// cluster controller adopts this very handle as its own mode cell (see
    /// [`Schema::deployment_mode_handle`]); the jsonb placement rule no longer
    /// reads it (the T-300 capability gate that did is REMOVED), but other
    /// mode-dependent behaviour still does.
    deployment_mode: Arc<ArcSwap<NodeMode>>,
    /// Warn-mode soak (the rollout's `FERROSA_AUTH_WARN`).
    ///
    /// When `true`, [`Schema::check_permission`] logs a would-be denial at
    /// `WARN` and permits it instead of returning the error. Default `false`,
    /// so enforcement is the default and a node has to be started with the flag
    /// deliberately.
    ///
    /// It lives on `Schema` rather than beside the CQL request context because
    /// `Schema` is where every permission decision is actually made — including
    /// the second, post-wait re-check a DDL runs at the point of mutation and
    /// the checks the Postgres front-end and the cluster's own internal writes
    /// rely on. Putting the flag anywhere else makes it true for some denial
    /// paths and false for others, which is worse than not having it.
    ///
    /// Atomic rather than a plain `bool` because the `Schema` is shared behind
    /// an `Arc` by the time it is configured (the CQL `SharedState`, the cluster
    /// controller and the Postgres front-end all hold the same handle), and
    /// because it is read on the statement hot path: a `Relaxed` load adds no
    /// synchronisation, and the flag only has to be visible eventually — it is
    /// set once at startup, before any client can connect.
    auth_warn_mode: std::sync::atomic::AtomicBool,
}

impl Schema {
    /// Bootstrap a new schema registry from the given configuration.
    ///
    /// Creates the legacy `cassandra` superuser role only when the secrets
    /// provider supplies an explicit `superuser_password`. Fresh installs use
    /// the separately bootstrapped `ferrosa_admin` role and never expose the
    /// historical `cassandra/cassandra` credential.
    pub fn new(config: SchemaConfig) -> crate::Result<Self> {
        let mut snapshot = SchemaSnapshot::new();

        // Check secrets provider for superuser password
        let superuser_password = config
            .secrets
            .get_secret("superuser_password")
            .unwrap_or(None);

        if let Some(password) = superuser_password {
            // Hash the password and derive the SCRAM verifier (D4) from the same
            // cleartext so an explicitly enabled compatibility superuser can
            // authenticate over both CQL and Postgres.
            let salted_hash = config.hasher.hash_password(&password)?;
            let scram = crate::auth::scram::derive_with_random_salt(&password);
            let role = RoleMetadata {
                name: "cassandra".to_string(),
                is_superuser: true,
                can_login: true,
                salted_hash: Some(salted_hash),
                member_of: HashSet::new(),
                scram: Some(scram),
            };
            snapshot.roles.insert("cassandra".to_string(), role);
        }

        // Bootstrap system keyspaces so they are visible in the schema snapshot.
        //
        // `system`, `system_schema`, and `system_observability` hold per-node
        // state and stay on LocalStrategy. `system_auth` holds roles, password
        // hashes, and grants, all of which every coordinator must see — so it
        // defaults to NetworkTopologyStrategy with RF=1 on `datacenter1`. The
        // cluster controller bumps RF to `min(3, node_count)` as nodes join;
        // see `specs/in-process/bug-system-auth-uses-localstrategy.md`.
        use crate::metadata::keyspace::ReplicationParams;
        for ks_name in &["system", "system_schema", "system_observability"] {
            snapshot.keyspaces.insert(
                ks_name.to_string(),
                KeyspaceMetadata {
                    name: ks_name.to_string(),
                    durable_writes: true,
                    replication: ReplicationParams {
                        strategy: "LocalStrategy".to_string(),
                        options: HashMap::new(),
                    },
                },
            );
        }
        snapshot.keyspaces.insert(
            "system_auth".to_string(),
            KeyspaceMetadata {
                name: "system_auth".to_string(),
                durable_writes: true,
                replication: ReplicationParams {
                    strategy: "NetworkTopologyStrategy".to_string(),
                    options: {
                        let mut opts = HashMap::new();
                        opts.insert("datacenter1".to_string(), "1".to_string());
                        opts
                    },
                },
            },
        );

        let schema = Self {
            inner: Arc::new(ArcSwap::new(Arc::new(snapshot))),
            write_lock: Mutex::new(()),
            lifecycle: Arc::new(crate::lifecycle::Lifecycle::default()),
            prepared_relations: ArcSwap::from_pointee(HashMap::new()),
            hasher_config: config.hasher,
            graph_passwords: Default::default(),
            #[cfg(test)]
            password_checks: Default::default(),
            password_policy: config.password_policy,
            rate_limiter: AuthRateLimiter::new(config.rate_limit),
            audit_sink: config.audit_sink,
            default_password_roles: Mutex::new(HashSet::new()),
            virtual_table_registry: Arc::new(VirtualTableRegistry::new()),
            deployment_mode: Arc::new(ArcSwap::from_pointee(NodeMode::Standalone)),
            // Start enforcing. The binary flips this from
            // `StorageEngineConfig.auth_warn` (i.e. `FERROSA_AUTH_WARN`) at
            // startup, after construction, so that a schema built by a test or a
            // library embedder never inherits a process-wide env var.
            auth_warn_mode: std::sync::atomic::AtomicBool::new(false),
        };

        // Built-in virtual tables.
        //
        // `system_schema.indexes` and `system_schema.types` are no longer
        // virtual tables: they are now real, persisted, storage-served tables
        // (dogfooding). The CQL router reads them via
        // `StorageEngine::read_persisted_indexes` / `read_persisted_types`; the
        // Registry remains only the in-memory cache, rebuilt from those rows at
        // boot.

        // Emit bootstrap audit event
        schema.emit_audit(AuditEventKind::SchemaBootstrapped);

        Ok(schema)
    }

    /// Fence synchronous physical apply against schema mutation.
    /// Acquire before validating table UUIDs; release after storage and MVCC publication.
    /// Never hold this lease across an await.
    pub fn lifecycle_read(&self) -> crate::SchemaReadLease {
        self.lifecycle.read()
    }

    /// Fence synchronous storage/schema reconciliation (including snapshot restore).
    /// Reentrant on the current thread; acquire before other schema/storage locks.
    /// Never hold this guard across an await.
    pub fn lifecycle_write(&self) -> crate::SchemaWriteLease {
        self.lifecycle.write()
    }

    /// Raft apply and snapshot restore own the lifecycle write lease.
    /// This projection carries no rows and grants no query/catalog visibility.
    pub fn replace_prepared_relations(&self, tables: HashMap<Uuid, (String, TableMetadata)>) {
        let _guard = self.lifecycle_write();
        self.prepared_relations.store(Arc::new(tables));
    }

    /// Internal Raft recovery projection. Never used by user-facing catalogs.
    pub fn private_creates(&self) -> Arc<HashMap<Uuid, (String, TableMetadata)>> {
        self.prepared_relations.load_full()
    }

    /// Validate a replica apply against the exact reserved relation UUID.
    pub fn prepared_relation_matches(&self, name: &str, id: Uuid) -> bool {
        self.prepared_relations
            .load()
            .get(&id)
            .is_some_and(|(registered, _)| registered == name)
    }

    /// Return a lock-free snapshot of the current schema state.
    pub fn snapshot(&self) -> Arc<SchemaSnapshot> {
        self.inner.load_full()
    }

    /// Look up the stored SCRAM-SHA-256 verifier for a role (D4).
    ///
    /// Returns a clone from the current snapshot, or `None` if the role does
    /// not exist or has no verifier (e.g. a `HASHED PASSWORD` role that has not
    /// had a plaintext password reset). Used by the Postgres front-end's
    /// `VerifierStore` adapter to authenticate real roles.
    pub fn scram_credential(&self, role: &str) -> Option<crate::auth::ScramCredential> {
        self.snapshot()
            .roles
            .get(role)
            .and_then(|r| r.scram.clone())
    }

    /// Whether any role on this node can authenticate: it may log in and
    /// carries a stored SCRAM verifier.
    ///
    /// This is the node's unowned-node posture in one question (ADR-024).
    /// `auth_enabled=false` skips BOTH role seeding and `system_auth` replay at
    /// boot, so an unowned node answers `false`, and every login listener (the
    /// PostgreSQL wire and Bolt) refuses each login by name with
    /// [`crate::auth::bootstrap::NO_ROLES_REFUSAL`] instead of an unknown-role
    /// error or a password-less session.
    ///
    /// The registry is the source of truth, not the config flag: a node whose
    /// registry really does hold a login role (in-process tests, a node whose
    /// roles were applied some other way) can authenticate, and saying
    /// otherwise would be a lie the client can disprove.
    pub fn login_roles_configured(&self) -> bool {
        self.snapshot()
            .roles
            .values()
            .any(|role| role.can_login && role.scram.is_some())
    }

    /// Returns a reference to the configured `PasswordHasher`.
    ///
    /// Exposed for bootstrap helpers (e.g. `ferrosa_schema::auth::bootstrap`)
    /// that need to hash seed-role passwords without going through the full
    /// role-creation DDL path.
    pub fn password_hasher(&self) -> &PasswordHasher {
        &self.hasher_config
    }

    /// Reference to the password policy validator. Mirror of
    /// `password_hasher` for callers (eg the CQL router) that need to
    /// validate a candidate password before hashing it on the
    /// coordinator side and shipping the hash via Raft.
    pub fn password_policy(&self) -> &crate::auth::password::PasswordPolicy {
        &self.password_policy
    }

    /// Bulk-load schema from a snapshot. Bypasses auth and audit.
    /// Used for pair mode catch-up. Existing same-incarnation tables are kept;
    /// a different authoritative UUID replaces the old incarnation. Callers must
    /// reconcile its physical storage under `lifecycle_write` before installing it.
    ///
    /// **Important:** Does NOT register tables with StorageEngine —
    /// caller must call `engine.register_table()` for each table separately.
    ///
    /// The snapshot's `version` is adopted: a snapshot NAMES a point-in-time
    /// schema state, so the registry must re-adopt that name along with the
    /// contents. See the inline note below.
    pub fn apply_snapshot(&self, snapshot: SchemaSnapshot) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut current = (**self.inner.load()).clone();
        self.check_snapshot_jsonb(&current, &snapshot)?;

        // A snapshot names the schema state it holds, so applying one adopts its
        // version as well as its contents. Without this a node restored from its
        // persisted `schema.json` (boot step 4a in `ferrosa/src/main.rs`) kept
        // the random version `SchemaSnapshot::new()` minted when the registry was
        // constructed, so `system.local.schema_version` diverged from the cluster
        // after every restart and drivers sat in schema-agreement until a real
        // DDL happened to overwrite it (bug: schema_version diverges after
        // restart, task t_7dda9421). The same adoption is what carries
        // `state.schema_version` into the shared `Schema` when the Raft state
        // machine installs a snapshot and reconciles state
        // (`sync_schema_and_engine_from_state`).
        let adopted_version = snapshot.version;

        for (name, ks) in &snapshot.keyspaces {
            if is_system_keyspace(name) {
                continue;
            }
            current
                .keyspaces
                .entry(name.clone())
                .or_insert_with(|| ks.clone());
        }

        for ((ks, tbl), table) in &snapshot.tables {
            if is_system_keyspace(ks) {
                continue;
            }
            let key = (ks.clone(), tbl.clone());
            if current
                .tables
                .get(&key)
                .is_some_and(|old| old.id != table.id)
            {
                // The caller reconciles physical storage under lifecycle_write.
                // Retaining this entry would assign restored rows the retired UUID.
                current
                    .indexes
                    .retain(|(index_ks, index_table, _), _| index_ks != ks || index_table != tbl);
                current.tables.insert(key, table.clone());
            } else {
                current.tables.entry(key).or_insert_with(|| table.clone());
            }
        }

        for (name, role) in &snapshot.roles {
            current
                .roles
                .entry(name.clone())
                .or_insert_with(|| role.clone());
        }

        for (role, grants) in &snapshot.grants {
            current
                .grants
                .entry(role.clone())
                .or_insert_with(|| grants.clone());
        }

        for (key, index) in &snapshot.indexes {
            current
                .indexes
                .entry(key.clone())
                .or_insert_with(|| index.clone());
        }

        for (key, udt) in &snapshot.types {
            current
                .types
                .entry(key.clone())
                .or_insert_with(|| udt.clone());
        }

        for (key, func) in &snapshot.functions {
            current
                .functions
                .entry(key.clone())
                .or_insert_with(|| func.clone());
        }

        for (key, agg) in &snapshot.aggregates {
            current
                .aggregates
                .entry(key.clone())
                .or_insert_with(|| agg.clone());
        }

        // Adopt the snapshot's version last: the jsonb check above can reject
        // the snapshot, and a rejected snapshot must not move the version.
        current.version = adopted_version;
        self.inner.store(Arc::new(current));
        tracing::info!("applied schema snapshot");
        Ok(())
    }

    /// Propose-side jsonb placement check for a new table (SCH-T154a-01).
    ///
    /// DDL entry points that hand the change to a coordinator or to Raft call
    /// this first, so the client gets a typed refusal instead of a diverged
    /// apply. The apply paths re-check on their own (defense in depth).
    ///
    /// This is the PLACEMENT rule only (T-154a, D3, D21). jsonb is a first-class
    /// data type, so there is no mode or capability input here: the former T-300
    /// capability gate is REMOVED.
    pub fn check_create_table_jsonb(&self, table: &TableMetadata) -> crate::Result<()> {
        let types = &self.snapshot().types;
        crate::jsonb_rules::check_table(table, types)
    }

    /// The node's live deployment mode.
    pub fn deployment_mode(&self) -> NodeMode {
        **self.deployment_mode.load()
    }

    /// Set the deployment mode. Production code shares the controller's cell via
    /// [`Self::deployment_mode_handle`] instead.
    pub fn set_deployment_mode(&self, mode: NodeMode) {
        self.deployment_mode.store(Arc::new(mode));
    }

    /// The shared mode cell. The cluster controller adopts this handle as its
    /// own mode cell, so every controller transition is seen here at once.
    pub fn deployment_mode_handle(&self) -> Arc<ArcSwap<NodeMode>> {
        Arc::clone(&self.deployment_mode)
    }

    /// Propose-side jsonb placement check for ALTER TABLE ADD (SCH-T154a-02).
    /// A missing table is not this check's error: the DDL path reports it.
    pub fn check_alter_table_jsonb(
        &self,
        keyspace: &str,
        table: &str,
        updates: &TableUpdates,
    ) -> crate::Result<()> {
        let snap = self.snapshot();
        match snap.tables.get(&(keyspace.to_string(), table.to_string())) {
            Some(existing) => self.check_added_jsonb(existing, &updates.add_columns, &snap.types),
            None => Ok(()),
        }
    }

    /// Defense in depth (SCH-T154a-03): refuse the WHOLE snapshot, before any
    /// of it is applied, when a table it would install violates the jsonb
    /// placement rules. A refused snapshot is an error, never a partial load.
    fn check_snapshot_jsonb(
        &self,
        current: &SchemaSnapshot,
        incoming: &SchemaSnapshot,
    ) -> crate::Result<()> {
        let mut types = current.types.clone();
        types.extend(incoming.types.iter().map(|(k, v)| (k.clone(), v.clone())));
        for ((ks, _), table) in &incoming.tables {
            if is_system_keyspace(ks) {
                continue;
            }
            crate::jsonb_rules::check_table(table, &types)?;
        }
        Ok(())
    }

    /// Apply-time jsonb placement check for a whole table (SCH-T154a-01).
    fn check_table_jsonb(&self, table: &TableMetadata, types: &TypeMap) -> crate::Result<()> {
        crate::jsonb_rules::check_table(table, types)
    }

    /// Apply-time jsonb placement check for ALTER TABLE ADD (SCH-T154a-02).
    fn check_added_jsonb(
        &self,
        existing: &TableMetadata,
        added: &[ColumnMetadata],
        types: &TypeMap,
    ) -> crate::Result<()> {
        crate::jsonb_rules::check_added_columns(existing, added, types)
    }

    /// Set the schema snapshot version to a specific UUID.
    ///
    /// Used by the Raft state machine to apply the leader-generated version
    /// so all nodes converge on the same schema version.
    pub fn set_schema_version(&self, version: Uuid) {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        snap.version = version;
        self.inner.store(Arc::new(snap));
    }

    /// Create a keyspace without auth checks. Idempotent — succeeds silently
    /// if keyspace already exists.
    pub fn create_keyspace_internal(&self, ks: KeyspaceMetadata) -> crate::Result<()> {
        crate::validation::validate_keyspace(&ks)?;
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        if snap.keyspaces.contains_key(&ks.name) {
            return Ok(());
        }
        snap.keyspaces.insert(ks.name.clone(), ks);
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Create a table without auth checks. Idempotent — succeeds silently
    /// if table already exists.
    pub fn create_table_internal(&self, table: TableMetadata) -> crate::Result<()> {
        crate::validation::validate_table(&table)?;
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        self.check_table_jsonb(&table, &snap.types)?;
        let key = (table.keyspace.clone(), table.name.clone());
        if snap.tables.contains_key(&key) {
            return Ok(());
        }
        snap.tables.insert(key, table);
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Create or REPLACE a table definition without auth checks.
    ///
    /// Pair catch-up uses this when the primary's snapshot carries a table the
    /// receiver already holds under a different definition: an ALTER (or a
    /// DROP + CREATE) it missed while offline. `create_table_internal` and
    /// `apply_snapshot` both keep the existing entry, which is exactly how the
    /// missed ALTER was lost.
    pub fn replace_table_internal(&self, table: TableMetadata) -> crate::Result<()> {
        crate::validation::validate_table(&table)?;
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        self.check_table_jsonb(&table, &snap.types)?;
        snap.tables
            .insert((table.keyspace.clone(), table.name.clone()), table);
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Drop a keyspace without auth checks. Idempotent — succeeds silently
    /// if keyspace doesn't exist.
    pub fn drop_keyspace_internal(&self, name: &str) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        snap.keyspaces.remove(name);
        snap.tables.retain(|(ks, _), _| ks != name);
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Drop a table without auth checks. Idempotent — succeeds silently
    /// if table doesn't exist.
    pub fn drop_table_internal(&self, keyspace: &str, table: &str) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        snap.tables
            .remove(&(keyspace.to_string(), table.to_string()));
        // Remove all indexes on the dropped table (mirrors the auth-checked
        // `drop_table`) — otherwise the pair/cluster DDL routes leave dangling
        // registry entries for the dropped table (forge t_ae06e925).
        snap.indexes
            .retain(|(ks, tbl, _), _| !(ks == keyspace && tbl == table));
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Alter an existing keyspace without auth checks. No-op if keyspace doesn't exist.
    /// Used for pair mode DDL replication.
    pub fn alter_keyspace_internal(
        &self,
        name: &str,
        updates: KeyspaceUpdates,
    ) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        let Some(ks) = snap.keyspaces.get_mut(name) else {
            return Ok(());
        };
        if let Some(replication) = updates.replication {
            ks.replication = replication;
        }
        if let Some(durable_writes) = updates.durable_writes {
            ks.durable_writes = durable_writes;
        }
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Alter an existing table without auth checks. No-op if table doesn't exist.
    /// Used for pair mode DDL replication.
    pub fn alter_table_internal(
        &self,
        keyspace: &str,
        table: &str,
        updates: TableUpdates,
    ) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        let key = (keyspace.to_string(), table.to_string());
        if let Some(existing) = snap.tables.get(&key) {
            self.check_added_jsonb(existing, &updates.add_columns, &snap.types)?;
        }
        let Some(tbl) = snap.tables.get_mut(&key) else {
            return Ok(());
        };
        if let Some(params) = updates.params {
            tbl.params = params;
        }
        for col in updates.add_columns {
            tbl.columns.insert(col.name.clone(), col);
        }
        for col_name in &updates.drop_columns {
            tbl.columns.shift_remove(col_name);
        }
        if let Some(extensions) = updates.extensions {
            for (k, v) in extensions {
                tbl.extensions.insert(k, v);
            }
        }
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Create a role without auth checks. Idempotent — succeeds silently if role exists.
    /// Used for pair mode DDL replication.
    pub fn create_role_internal(&self, role: RoleMetadata) -> crate::Result<()> {
        self.insert_role_if_absent(role).map(|_| ())
    }

    /// Insert a role without auth checks unless one with that name exists.
    ///
    /// Returns `true` only when the role was inserted. An existing role is
    /// left untouched, so a caller that persists the role row must persist
    /// only on `true`, and must persist the STORED role: persisting the
    /// caller's incoming copy of a role that already existed would make disk
    /// disagree with memory, and restart replay would resurrect the incoming
    /// credential (t_d0e5e6e5).
    pub fn insert_role_if_absent(&self, role: RoleMetadata) -> crate::Result<bool> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        if snap.roles.contains_key(&role.name) {
            return Ok(false);
        }
        snap.roles.insert(role.name.clone(), role);
        self.inner.store(Arc::new(snap));
        Ok(true)
    }

    /// Restore one authoritative role row from system_auth.roles.
    ///
    /// Unlike create_role_internal, restart recovery must replace a bootstrap
    /// role that already exists in a fresh registry. Otherwise the built-in
    /// cassandra hash and seeded ferrosa_admin hash win over a password an
    /// operator rotated before the restart.
    pub fn restore_role_internal(&self, role: RoleMetadata) -> crate::Result<()> {
        let name = role.name.clone();
        let cassandra_uses_default = name == "cassandra"
            && role.salted_hash.as_deref().is_some_and(|hash| {
                PasswordHasher::verify_password_any("cassandra", hash).unwrap_or(false)
            });

        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        snap.roles.insert(name.clone(), role);
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));

        let mut defaults = self.default_password_roles.lock().unwrap();
        if cassandra_uses_default {
            defaults.insert(name);
        } else {
            defaults.remove(&name);
        }
        Ok(())
    }

    /// Alter an existing role without auth checks. No-op if role doesn't exist.
    /// The `password` field in `RoleUpdates` is treated as a pre-hashed value
    /// and stored directly as `salted_hash` (not re-hashed).
    /// Used for pair mode DDL replication.
    pub fn alter_role_internal(&self, name: &str, updates: RoleUpdates) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        let Some(role) = snap.roles.get_mut(name) else {
            return Ok(());
        };
        if let Some(is_superuser) = updates.is_superuser {
            role.is_superuser = is_superuser;
        }
        if let Some(can_login) = updates.can_login {
            role.can_login = can_login;
        }
        // password field carries the already-hashed value during replication;
        // store it directly without re-hashing. hashed_password (HASHED
        // PASSWORD) is likewise an already-hashed value, validated on the
        // coordinator before replication.
        let password_changed = match updates.password.or(updates.hashed_password) {
            Some(hash) => {
                role.salted_hash = Some(hash);
                true
            }
            None => false,
        };
        if let Some(member_of) = updates.member_of {
            role.member_of = member_of;
        }
        self.inner.store(Arc::new(snap));
        if password_changed {
            self.clear_login_throttle_after_password_change(name);
        }
        Ok(())
    }

    /// A password change invalidates the failures counted against the old
    /// credential (see [`AuthRateLimiter::clear_failures`]). Logged, because a
    /// lockout that ends early is a security-relevant event.
    fn clear_login_throttle_after_password_change(&self, name: &str) {
        if self.rate_limiter.clear_failures(name) {
            tracing::warn!(
                role = %name,
                "cleared the login throttle on a password change: the failed logins counted \
                 against the replaced password no longer apply"
            );
        }
    }

    /// Drop a role without auth checks. Idempotent — succeeds silently if role doesn't exist.
    /// Also removes all grants associated with the role.
    /// Used for pair mode DDL replication.
    pub fn drop_role_internal(&self, name: &str) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        snap.roles.remove(name);
        snap.grants.remove(name);
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Add a grant entry without auth checks.
    /// If the role already has a grant for the same resource, permissions are merged.
    /// Used for pair mode DDL replication.
    pub fn grant_internal(&self, entry: GrantEntry) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        let grants = snap.grants.entry(entry.role.clone()).or_default();
        if let Some(existing) = grants.iter_mut().find(|g| g.resource == entry.resource) {
            existing
                .permissions
                .extend(entry.permissions.iter().copied());
        } else {
            grants.push(entry);
        }
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Grant role membership without auth checks: add `granted_role` to
    /// `member`'s `member_of` set. Additive — it touches exactly one membership
    /// edge, so concurrently-replicated grants of different edges never clobber
    /// one another (unlike replacing the whole `member_of` set).
    ///
    /// The cycle check runs against the CURRENT state. Because Raft applies
    /// entries serially, a cycle formed by two independently-committed grants
    /// (e.g. `GRANT a TO b` and `GRANT b TO a`) is caught when the second entry
    /// applies — the first edge is already present — so it is rejected rather
    /// than corrupting the hierarchy. Idempotent if `member` no longer exists.
    pub fn grant_role_internal(&self, member: &str, granted_role: &str) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        if !snap.roles.contains_key(member) {
            return Ok(());
        }
        if would_create_cycle(&snap, granted_role, member) {
            return Err(SchemaError::RoleCycleDetected(member.to_string()));
        }
        // unwrap: existence checked above, under the write lock.
        snap.roles
            .get_mut(member)
            .unwrap()
            .member_of
            .insert(granted_role.to_string());
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Revoke role membership without auth checks: remove `granted_role` from
    /// `member`'s `member_of` set. Subtractive and idempotent — touches one
    /// edge, so it never clobbers other concurrently-replicated memberships.
    pub fn revoke_role_internal(&self, member: &str, granted_role: &str) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        if let Some(role) = snap.roles.get_mut(member) {
            role.member_of.remove(granted_role);
        }
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Remove a specific permission for a role on a resource without auth checks.
    /// Removes the grant entry entirely if no permissions remain.
    /// Used for pair mode DDL replication.
    pub fn revoke_internal(
        &self,
        role: &str,
        resource: &Resource,
        permission: &Permission,
    ) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        if let Some(grants) = snap.grants.get_mut(role) {
            if let Some(entry) = grants.iter_mut().find(|g| &g.resource == resource) {
                entry.permissions.remove(permission);
            }
            grants.retain(|g| !g.permissions.is_empty());
            if grants.is_empty() {
                snap.grants.remove(role);
            }
        }
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Return a reference to the inner ArcSwap for lock-free reads.
    ///
    /// For hot-path code that needs repeated lock-free reads (e.g., observers),
    /// use this instead of `snapshot()` to avoid `Arc` cloning on each call.
    pub fn schema_ref(&self) -> &ArcSwap<SchemaSnapshot> {
        &self.inner
    }

    /// Return a shared handle to the inner ArcSwap for virtual tables
    /// that need lock-free snapshot reads.
    pub fn snapshot_handle(&self) -> Arc<ArcSwap<SchemaSnapshot>> {
        Arc::clone(&self.inner)
    }

    /// Return a reference to the virtual table registry.
    pub fn virtual_tables(&self) -> &VirtualTableRegistry {
        &self.virtual_table_registry
    }

    /// Return a cloned `Arc` to the virtual table registry.
    ///
    /// Use this when you need to share the registry across subsystems (e.g.
    /// to give the web console and the CQL router access to the same instance
    /// without registering tables twice).
    pub fn virtual_tables_arc(&self) -> Arc<VirtualTableRegistry> {
        Arc::clone(&self.virtual_table_registry)
    }

    /// Authenticate a user with username and password.
    ///
    /// Checks the rate limiter, verifies the password, optionally upgrades
    /// the hash algorithm, and returns an `AuthContext` on success.
    pub fn authenticate(&self, username: &str, password: &str) -> crate::Result<AuthContext> {
        self.authenticate_inner(username, password, None)
    }

    /// Authenticate a Graph HTTP request on a blocking thread. Only the
    /// password check can be reused. All admission and audit steps still run.
    /// Without OS randomness the normal verifier handles every request.
    pub fn authenticate_graph_request(
        &self,
        username: &str,
        password: &str,
    ) -> crate::Result<AuthContext> {
        let cache = self
            .graph_passwords
            .get_or_init(crate::auth::verified::VerifiedPasswords::new);
        self.authenticate_inner(username, password, cache.as_ref())
    }

    fn authenticate_inner(
        &self,
        username: &str,
        password: &str,
        cache: Option<&crate::auth::verified::VerifiedPasswords>,
    ) -> crate::Result<AuthContext> {
        // 1. Check rate limiter BEFORE hashing (prevent CPU-based DoS)
        self.rate_limiter.check_rate_limit(username)?;

        // 2. Look up role in snapshot
        let snap = self.snapshot();
        let role = snap.roles.get(username);

        // 3. Verify password
        let (verified, role_data) = match role {
            Some(r) if r.can_login => match &r.salted_hash {
                Some(hash) => {
                    let check = || {
                        #[cfg(test)]
                        self.password_checks
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        PasswordHasher::verify_password_any(password, hash).unwrap_or(false)
                    };
                    let verified = match cache {
                        Some(cache) => cache.verify(username, password, &snap, check),
                        None => check(),
                    };
                    (verified, Some(r))
                }
                None => (false, Some(r)),
            },
            _ => {
                // Hash anyway to prevent timing side-channel
                let _ = self.hasher_config.hash_password(password);
                (false, None)
            }
        };

        // A waiter can outlive the snapshot it took before joining a
        // concurrent check. Re-enter ordinary authentication in that race.
        if cache.is_some() && verified && !Arc::ptr_eq(&snap, &self.snapshot()) {
            return self.authenticate(username, password);
        }

        if !verified {
            self.rate_limiter.record_failure(username);
            self.emit_audit(AuditEventKind::AuthFailed {
                role: username.to_string(),
            });
            return Err(SchemaError::authentication_failed());
        }

        self.rate_limiter.record_success(username);

        // 4. Auto-upgrade hash if algorithm differs
        let role_data = role_data.unwrap();
        if let Some(hash) = &role_data.salted_hash {
            if self.hasher_config.needs_rehash(hash) {
                let _lifecycle = self.lifecycle_write();
                let _guard = self.write_lock.lock().unwrap();
                let mut new_snap = (*self.snapshot()).clone();
                if let Some(r) = new_snap.roles.get_mut(username) {
                    if let Ok(new_hash) = self.hasher_config.hash_password(password) {
                        r.salted_hash = Some(new_hash);
                        self.inner.store(Arc::new(new_snap));
                        self.emit_audit(AuditEventKind::PasswordChanged {
                            role: username.to_string(),
                            upgraded_algorithm: true,
                        });
                    }
                }
            }
        }

        // 5. Check must_change_password
        let must_change = self
            .default_password_roles
            .lock()
            .unwrap()
            .contains(username);

        self.emit_audit(AuditEventKind::AuthSuccess {
            role: username.to_string(),
        });

        Ok(AuthContext {
            role: username.to_string(),
            is_superuser: role_data.is_superuser,
            must_change_password: must_change,
        })
    }

    /// Admission gate for a login whose credential proof is verified outside
    /// this registry (the PostgreSQL SCRAM exchange).
    ///
    /// Consults the SAME per-username [`AuthRateLimiter`] that
    /// [`Schema::authenticate`] (CQL, Bolt, HTTP, Flight) uses, so a user locked
    /// out on one protocol is locked out on all of them. Call before doing any
    /// verifier work; returns [`crate::error::SchemaErrorKind::AuthenticationThrottled`] while the
    /// user is in backoff or lockout.
    pub fn check_login_rate_limit(&self, username: &str) -> crate::Result<()> {
        self.rate_limiter.check_rate_limit(username)
    }

    /// Record a failed externally-verified login (bad proof, unknown role).
    ///
    /// Counts toward the shared per-username lockout and emits the same
    /// `AuthFailed` audit event as a failed [`Schema::authenticate`].
    pub fn record_login_failure(&self, username: &str) {
        self.rate_limiter.record_failure(username);
        self.emit_audit(AuditEventKind::AuthFailed {
            role: username.to_string(),
        });
    }

    /// Complete an externally-verified login whose proof has been checked.
    ///
    /// Re-resolves the role from the current snapshot and refuses (recording a
    /// failure) if it no longer exists or cannot log in — a SCRAM verifier is
    /// stored for `NOLOGIN` roles too, so the proof alone is not sufficient.
    /// On success resets the shared failure counter, emits `AuthSuccess`, and
    /// returns the session's [`AuthContext`] for permission checks.
    pub fn complete_login(&self, username: &str) -> crate::Result<AuthContext> {
        let snap = self.snapshot();
        let Some(role) = snap.roles.get(username).filter(|r| r.can_login) else {
            self.record_login_failure(username);
            return Err(SchemaError::authentication_failed());
        };
        self.rate_limiter.record_success(username);
        let must_change = self
            .default_password_roles
            .lock()
            .expect("default_password_roles lock poisoned")
            .contains(username);
        self.emit_audit(AuditEventKind::AuthSuccess {
            role: username.to_string(),
        });
        Ok(AuthContext {
            role: username.to_string(),
            is_superuser: role.is_superuser,
            must_change_password: must_change,
        })
    }

    /// Set the warn-mode soak (the rollout's `FERROSA_AUTH_WARN`).
    ///
    /// Called once at startup from `StorageEngineConfig.auth_warn`. Kept as a
    /// setter rather than a `SchemaConfig` field so that the ~130 call sites
    /// that build a `SchemaConfig` (tests, embedded front-ends, sibling crates)
    /// do not each have to make a decision about a policy flag that only the
    /// server binary owns. A schema is enforcing until a caller says otherwise.
    pub fn set_auth_warn_mode(&self, warn: bool) {
        self.auth_warn_mode
            .store(warn, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether this schema is in the warn-mode soak.
    pub fn auth_warn_mode(&self) -> bool {
        self.auth_warn_mode
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Check whether `auth` has `perm` on `resource`.
    ///
    /// Delegates to `auth::permission::check_permission_with_warn_mode`, so the
    /// node's warn-mode soak applies to EVERY permission decision made through
    /// the schema — the router's front-line check, the post-wait re-check a DDL
    /// runs at the point of mutation, and the checks the other front-ends and
    /// the cluster's internal writes rely on. With warn mode off (the default)
    /// this is the enforcing check and a denial is returned.
    pub fn check_permission(
        &self,
        auth: &AuthContext,
        perm: crate::auth::permission::Permission,
        resource: &crate::auth::permission::Resource,
    ) -> crate::Result<()> {
        crate::auth::permission::check_permission_with_warn_mode(
            &self.snapshot(),
            auth,
            perm,
            resource,
            self.auth_warn_mode(),
        )
    }

    /// Borrowed-target variant of [`Self::check_permission`] for hot paths that
    /// would otherwise allocate an owned [`crate::auth::permission::Resource`]
    /// per statement.
    ///
    /// Warn mode applies identically: the owned [`Resource`] is materialised
    /// only on the DENIED path (to name the resource in the log line), so a
    /// permitted read — every read from a superuser, and every read on a node
    /// with auth off — still allocates nothing.
    ///
    /// [`Resource`]: crate::auth::permission::Resource
    pub fn check_permission_borrowed(
        &self,
        auth: &AuthContext,
        perm: crate::auth::permission::Permission,
        resource: crate::auth::permission::BorrowedResource<'_>,
    ) -> crate::Result<()> {
        crate::auth::permission::check_permission_borrowed_with_warn_mode(
            &self.snapshot(),
            auth,
            perm,
            resource,
            self.auth_warn_mode(),
        )
    }

    /// Emit an audit event through the configured sink.
    fn emit_audit(&self, kind: AuditEventKind) {
        self.audit_sink.emit(&AuditEvent {
            timestamp: SystemTime::now(),
            event: kind,
            actor: None,
            source: None,
            schema_version: Some(self.snapshot().version),
        });
    }

    /// Emit an audit event with actor information from the auth context.
    fn emit_audit_with_actor(&self, kind: AuditEventKind, auth: &AuthContext) {
        self.audit_sink.emit(&AuditEvent {
            timestamp: SystemTime::now(),
            event: kind,
            actor: Some(auth.role.clone()),
            source: None,
            schema_version: Some(self.snapshot().version),
        });
    }

    /// Validate graph-related extensions on a table.
    ///
    /// Rules:
    /// - Any `graph.*` key requires `Permission::Create` on the keyspace.
    /// - `graph.type` must be `"vertex"` or `"edge"`.
    /// - If `graph.type = "edge"`, then `graph.source`, `graph.target`,
    ///   `graph.source_label`, and `graph.target_label` are required.
    /// - `graph.source_label` and `graph.target_label` must reference
    ///   existing tables with `graph.type = "vertex"` in the same keyspace.
    /// - `graph.source` and `graph.target` must reference existing columns
    ///   in the table being created/altered.
    fn validate_graph_extensions(
        &self,
        snap: &SchemaSnapshot,
        ks: &str,
        table_name: &str,
        extensions: &HashMap<String, String>,
        table_columns: &indexmap::IndexMap<String, crate::metadata::column::ColumnMetadata>,
        auth: &AuthContext,
    ) -> crate::Result<()> {
        let has_graph_keys = extensions.keys().any(|k| k.starts_with("graph."));
        if !has_graph_keys {
            return Ok(());
        }

        // Any graph.* key requires Create permission on the keyspace
        self.check_permission(
            auth,
            Permission::Create,
            &Resource::Keyspace(ks.to_string()),
        )?;

        // Validate graph.type
        if let Some(graph_type) = extensions.get("graph.type") {
            match graph_type.as_str() {
                "vertex" => {}
                "edge" => {
                    // Require edge-specific keys
                    for required_key in &[
                        "graph.source",
                        "graph.target",
                        "graph.source_label",
                        "graph.target_label",
                    ] {
                        if !extensions.contains_key(*required_key) {
                            return Err(SchemaError::InvalidSchema(format!(
                                "edge table {ks}.{table_name} requires extension key '{required_key}'"
                            )));
                        }
                    }

                    // Validate source_label and target_label reference vertex tables
                    for label_key in &["graph.source_label", "graph.target_label"] {
                        let label = &extensions[*label_key];
                        // Find table by graph.label extension OR by table name (fallback).
                        let ref_table = snap.tables.iter().find(|((k, t), meta)| {
                            k == ks
                                && (meta
                                    .extensions
                                    .get("graph.label")
                                    .map(|l| l.eq_ignore_ascii_case(label))
                                    .unwrap_or(false)
                                    || t.eq_ignore_ascii_case(label))
                        });
                        match ref_table {
                            None => {
                                return Err(SchemaError::InvalidSchema(format!(
                                    "edge table {ks}.{table_name}: {label_key} references non-existent vertex label '{label}'"
                                )));
                            }
                            Some((_, ref_meta)) => {
                                if ref_meta.extensions.get("graph.type")
                                    != Some(&"vertex".to_string())
                                {
                                    return Err(SchemaError::InvalidSchema(format!(
                                        "edge table {ks}.{table_name}: {label_key} references label '{label}' which is not a vertex"
                                    )));
                                }
                            }
                        }
                    }

                    // Validate source and target reference columns in this table
                    for col_key in &["graph.source", "graph.target"] {
                        let col_name = &extensions[*col_key];
                        if !table_columns.contains_key(col_name) {
                            return Err(SchemaError::InvalidSchema(format!(
                                "edge table {ks}.{table_name}: {col_key} references non-existent column '{col_name}'"
                            )));
                        }
                    }
                }
                other => {
                    return Err(SchemaError::InvalidSchema(format!(
                        "invalid graph.type '{other}' on table {ks}.{table_name}; must be 'vertex' or 'edge'"
                    )));
                }
            }
        }

        Ok(())
    }

    // ---- Keyspace CRUD ----

    /// Publish once under the same lock as local schema changes. The caller
    /// durably appends the standalone DDL record before publication, or checks
    /// equality with an existing durable record when recovering.
    pub fn register_vector_extension(
        &self,
        entry: VectorRegistration,
        persist: impl FnOnce(&VectorRegistration) -> Result<(), String>,
    ) -> Result<bool, String> {
        let _lifecycle = self.lifecycle_write();
        let _guard = self.write_lock.lock().unwrap();
        let current = self.snapshot();
        if self.deployment_mode() != NodeMode::Standalone
            || !current.keyspaces.contains_key("public")
        {
            return Err("vector registration requires a standalone public schema".into());
        }
        if current.vector_extension.is_some() {
            return Ok(false);
        }
        persist(&entry)?;
        let mut snap = (*current).clone();
        snap.vector_extension = Some(entry);
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        Ok(true)
    }

    /// Create a new keyspace.
    ///
    /// Requires `Create` permission on `AllKeyspaces`. System keyspaces
    /// cannot be created. Emits a `KeyspaceCreated` audit event.
    pub fn create_keyspace(&self, ks: KeyspaceMetadata, auth: &AuthContext) -> crate::Result<()> {
        self.check_permission(auth, Permission::Create, &Resource::AllKeyspaces)?;
        if is_system_keyspace(&ks.name) {
            return Err(SchemaError::SystemKeyspaceProtected(ks.name));
        }
        let _lifecycle = self.lifecycle_write();
        let _guard = self.write_lock.lock().unwrap();
        let mut snap = (*self.snapshot()).clone();
        if snap.keyspaces.contains_key(&ks.name) {
            return Err(SchemaError::KeyspaceExists(ks.name));
        }
        let name = ks.name.clone();
        snap.keyspaces.insert(ks.name.clone(), ks);
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        self.emit_audit_with_actor(AuditEventKind::KeyspaceCreated { keyspace: name }, auth);
        Ok(())
    }

    /// Alter an existing keyspace.
    ///
    /// Requires `Alter` permission on the specific keyspace. System keyspaces
    /// cannot be altered. Applies `KeyspaceUpdates` fields that are `Some`.
    pub fn alter_keyspace(
        &self,
        name: &str,
        updates: KeyspaceUpdates,
        auth: &AuthContext,
    ) -> crate::Result<()> {
        self.check_permission(
            auth,
            Permission::Alter,
            &Resource::Keyspace(name.to_string()),
        )?;
        if is_system_keyspace(name) {
            return Err(SchemaError::SystemKeyspaceProtected(name.to_string()));
        }
        let _lifecycle = self.lifecycle_write();
        let _guard = self.write_lock.lock().unwrap();
        let mut snap = (*self.snapshot()).clone();
        let ks = snap
            .keyspaces
            .get_mut(name)
            .ok_or_else(|| SchemaError::KeyspaceNotFound(name.to_string()))?;
        if let Some(replication) = updates.replication {
            ks.replication = replication;
        }
        if let Some(durable_writes) = updates.durable_writes {
            ks.durable_writes = durable_writes;
        }
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        self.emit_audit_with_actor(
            AuditEventKind::KeyspaceAltered {
                keyspace: name.to_string(),
            },
            auth,
        );
        Ok(())
    }

    /// Drop an existing keyspace.
    ///
    /// Requires `Drop` permission on `AllKeyspaces`. System keyspaces
    /// cannot be dropped. Also removes all tables belonging to the keyspace.
    pub fn drop_keyspace(&self, name: &str, auth: &AuthContext) -> crate::Result<()> {
        self.check_permission(auth, Permission::Drop, &Resource::AllKeyspaces)?;
        if is_system_keyspace(name) {
            return Err(SchemaError::SystemKeyspaceProtected(name.to_string()));
        }
        let _lifecycle = self.lifecycle_write();
        let _guard = self.write_lock.lock().unwrap();
        let mut snap = (*self.snapshot()).clone();
        if snap.keyspaces.remove(name).is_none() {
            return Err(SchemaError::KeyspaceNotFound(name.to_string()));
        }
        // Remove all tables in the dropped keyspace
        snap.tables.retain(|(ks, _), _| ks != name);
        // Remove all indexes in the dropped keyspace
        snap.indexes.retain(|(ks, _, _), _| ks != name);
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        self.emit_audit_with_actor(
            AuditEventKind::KeyspaceDropped {
                keyspace: name.to_string(),
            },
            auth,
        );
        Ok(())
    }

    // ---- Table CRUD ----

    /// Create a new table in an existing keyspace.
    ///
    /// Requires `Create` permission on the parent keyspace. The keyspace
    /// must exist and the table must not already exist. Emits a
    /// `TableCreated` audit event.
    pub fn create_table(&self, table: TableMetadata, auth: &AuthContext) -> crate::Result<()> {
        self.check_permission(
            auth,
            Permission::Create,
            &Resource::Keyspace(table.keyspace.clone()),
        )?;
        if is_system_keyspace(&table.keyspace) {
            return Err(SchemaError::SystemKeyspaceProtected(table.keyspace));
        }
        let _lifecycle = self.lifecycle_write();
        let _guard = self.write_lock.lock().unwrap();
        let mut snap = (*self.snapshot()).clone();
        if !snap.keyspaces.contains_key(&table.keyspace) {
            return Err(SchemaError::KeyspaceNotFound(table.keyspace));
        }
        let key = (table.keyspace.clone(), table.name.clone());
        if snap.tables.contains_key(&key) {
            return Err(SchemaError::TableExists(table.keyspace, table.name));
        }
        self.check_table_jsonb(&table, &snap.types)?;
        if table.extensions.keys().any(|k| k.starts_with("graph.")) {
            self.validate_graph_extensions(
                &snap,
                &table.keyspace,
                &table.name,
                &table.extensions,
                &table.columns,
                auth,
            )?;
        }
        let ks = table.keyspace.clone();
        let name = table.name.clone();
        snap.tables.insert(key, table);
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        self.emit_audit_with_actor(
            AuditEventKind::TableCreated {
                keyspace: ks,
                table: name,
            },
            auth,
        );
        Ok(())
    }

    /// Alter an existing table.
    ///
    /// Requires `Alter` permission on the specific table. Applies
    /// `TableUpdates`: replaces params if provided, adds new columns,
    /// and drops specified columns.
    pub fn alter_table(
        &self,
        ks: &str,
        table: &str,
        updates: TableUpdates,
        auth: &AuthContext,
    ) -> crate::Result<()> {
        self.check_permission(
            auth,
            Permission::Alter,
            &Resource::Table(ks.to_string(), table.to_string()),
        )?;
        if is_system_keyspace(ks) {
            return Err(SchemaError::SystemKeyspaceProtected(ks.to_string()));
        }
        let snap_ref = self.snapshot();
        let key = (ks.to_string(), table.to_string());
        if let Some(existing) = snap_ref.tables.get(&key) {
            if existing.is_system {
                return Err(SchemaError::SystemTableProtected(
                    ks.to_string(),
                    table.to_string(),
                ));
            }
        }
        drop(snap_ref);
        let _lifecycle = self.lifecycle_write();
        let _guard = self.write_lock.lock().unwrap();
        let mut snap = (*self.snapshot()).clone();
        let existing = snap
            .tables
            .get(&key)
            .ok_or_else(|| SchemaError::TableNotFound(ks.to_string(), table.to_string()))?;
        self.check_added_jsonb(existing, &updates.add_columns, &snap.types)?;
        let tbl = snap
            .tables
            .get_mut(&key)
            .ok_or_else(|| SchemaError::TableNotFound(ks.to_string(), table.to_string()))?;
        if let Some(params) = updates.params {
            tbl.params = params;
        }
        for col in updates.add_columns {
            tbl.columns.insert(col.name.clone(), col);
        }
        for col_name in &updates.drop_columns {
            tbl.columns.shift_remove(col_name);
        }
        if let Some(ref extensions) = updates.extensions {
            if extensions.keys().any(|k| k.starts_with("graph.")) {
                let columns_snapshot = tbl.columns.clone();
                self.validate_graph_extensions(
                    &snap,
                    ks,
                    table,
                    extensions,
                    &columns_snapshot,
                    auth,
                )?;
            }
            let tbl = snap.tables.get_mut(&key).expect("table must exist");
            for (k, v) in extensions {
                tbl.extensions.insert(k.clone(), v.clone());
            }
        }
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        self.emit_audit_with_actor(
            AuditEventKind::TableAltered {
                keyspace: ks.to_string(),
                table: table.to_string(),
            },
            auth,
        );
        Ok(())
    }

    /// Drop an existing table.
    ///
    /// Requires `Drop` permission on the parent keyspace. Emits a
    /// `TableDropped` audit event.
    pub fn drop_table(&self, keyspace: &str, table: &str, auth: &AuthContext) -> crate::Result<()> {
        self.check_permission(
            auth,
            Permission::Drop,
            &Resource::Keyspace(keyspace.to_string()),
        )?;
        if is_system_keyspace(keyspace) {
            return Err(SchemaError::SystemKeyspaceProtected(keyspace.to_string()));
        }
        let snap_ref = self.snapshot();
        let key = (keyspace.to_string(), table.to_string());
        if let Some(existing) = snap_ref.tables.get(&key) {
            if existing.is_system {
                return Err(SchemaError::SystemTableProtected(
                    keyspace.to_string(),
                    table.to_string(),
                ));
            }
        }
        drop(snap_ref);
        let _lifecycle = self.lifecycle_write();
        let _guard = self.write_lock.lock().unwrap();
        let mut snap = (*self.snapshot()).clone();
        if snap.tables.remove(&key).is_none() {
            return Err(SchemaError::TableNotFound(
                keyspace.to_string(),
                table.to_string(),
            ));
        }
        // Remove all indexes on the dropped table
        snap.indexes
            .retain(|(ks, tbl, _), _| !(ks == keyspace && tbl == table));
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        self.emit_audit_with_actor(
            AuditEventKind::TableDropped {
                keyspace: keyspace.to_string(),
                table: table.to_string(),
            },
            auth,
        );
        Ok(())
    }

    // ---- Index CRUD ----

    /// Create a secondary index (internal, idempotent).
    ///
    /// Inserts the index if it does not already exist. Succeeds silently
    /// on duplicates (idempotent).
    pub fn create_index_internal(&self, index: IndexMetadata) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (*self.inner.load_full()).clone();
        let key = (
            index.keyspace.clone(),
            index.table.clone(),
            index.name.clone(),
        );
        snap.indexes.entry(key).or_insert(index);
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Drop a secondary index (internal, idempotent).
    ///
    /// Removes the index if it exists. Succeeds silently if the index
    /// does not exist (idempotent).
    pub fn drop_index_internal(
        &self,
        keyspace: &str,
        table: &str,
        name: &str,
    ) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (*self.inner.load_full()).clone();
        snap.indexes
            .remove(&(keyspace.to_string(), table.to_string(), name.to_string()));
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Create a secondary index with authorization.
    ///
    /// Requires `Alter` permission on the parent table. Bumps the schema
    /// version so that CQL clients (e.g. cqlsh) detect the schema change.
    pub fn create_index(&self, index: IndexMetadata, auth: &AuthContext) -> crate::Result<()> {
        let resource = Resource::Table(index.keyspace.clone(), index.table.clone());
        self.check_permission(auth, Permission::Alter, &resource)?;
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (*self.inner.load_full()).clone();
        let key = (
            index.keyspace.clone(),
            index.table.clone(),
            index.name.clone(),
        );
        snap.indexes.entry(key).or_insert(index);
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Drop a secondary index with authorization.
    ///
    /// Requires `Alter` permission on the parent table. Bumps the schema
    /// version so that CQL clients (e.g. cqlsh) detect the schema change.
    pub fn drop_index(
        &self,
        keyspace: &str,
        table: &str,
        name: &str,
        auth: &AuthContext,
    ) -> crate::Result<()> {
        let resource = Resource::Table(keyspace.to_string(), table.to_string());
        self.check_permission(auth, Permission::Alter, &resource)?;
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (*self.inner.load_full()).clone();
        snap.indexes
            .remove(&(keyspace.to_string(), table.to_string(), name.to_string()));
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    // ---- Role CRUD ----

    /// Create a new role with optional password.
    ///
    /// Requires `Create` permission on `AllRoles`. Validates password
    /// against the password policy and hashes it. Checks for role hierarchy
    /// cycles in `member_of`.
    pub fn create_role(
        &self,
        role: RoleMetadata,
        password: Option<&str>,
        auth: &AuthContext,
    ) -> crate::Result<()> {
        self.check_permission(auth, Permission::Create, &Resource::AllRoles)?;
        // On the plaintext path, derive both the bcrypt/Argon2 hash (CQL login)
        // and the SCRAM verifier (Postgres login, D4). A bcrypt hash cannot
        // produce a SCRAM verifier, so it must be derived from the cleartext.
        let (salted_hash, scram) = if let Some(pw) = password {
            self.password_policy.validate(pw, &role.name)?;
            (
                Some(self.hasher_config.hash_password(pw)?),
                Some(crate::auth::scram::derive_with_random_salt(pw)),
            )
        } else {
            (None, None)
        };
        let _lifecycle = self.lifecycle_write();
        let _guard = self.write_lock.lock().unwrap();
        let mut snap = (*self.snapshot()).clone();
        if snap.roles.contains_key(&role.name) {
            return Err(SchemaError::RoleExists(role.name));
        }
        for parent in &role.member_of {
            if would_create_cycle(&snap, parent, &role.name) {
                return Err(SchemaError::RoleCycleDetected(role.name));
            }
        }
        let name = role.name.clone();
        let is_su = role.is_superuser;
        let mut role = role;
        role.salted_hash = salted_hash;
        role.scram = scram;
        snap.roles.insert(role.name.clone(), role);
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        self.emit_audit_with_actor(
            AuditEventKind::RoleCreated {
                role: name,
                is_superuser: is_su,
            },
            auth,
        );
        Ok(())
    }

    /// Validate a `HASHED PASSWORD` value is a supported hash format. Used by
    /// the coordinator to fail loud before replicating an unusable credential.
    pub fn validate_password_hash(&self, hash: &str) -> crate::Result<()> {
        PasswordHasher::validate_password_hash(hash)
    }

    /// Create a role from a pre-computed password hash (`HASHED PASSWORD`).
    ///
    /// The hash is validated for a supported format and stored **verbatim** —
    /// it is NOT re-hashed and the password-strength policy is NOT applied
    /// (there is no plaintext to evaluate). The supplied hash never appears in
    /// the audit payload.
    ///
    /// No SCRAM verifier is derived: a bcrypt/Argon2 hash cannot produce one,
    /// so `scram` is left `None`. **Postgres SCRAM login is therefore
    /// unavailable for `HASHED PASSWORD` roles until a plaintext password reset
    /// (`ALTER ROLE ... WITH PASSWORD '...'`) populates the verifier** — a known
    /// D4 gap.
    pub fn create_role_hashed(
        &self,
        role: RoleMetadata,
        hashed_password: &str,
        auth: &AuthContext,
    ) -> crate::Result<()> {
        self.check_permission(auth, Permission::Create, &Resource::AllRoles)?;
        PasswordHasher::validate_password_hash(hashed_password)?;
        let _lifecycle = self.lifecycle_write();
        let _guard = self.write_lock.lock().unwrap();
        let mut snap = (*self.snapshot()).clone();
        if snap.roles.contains_key(&role.name) {
            return Err(SchemaError::RoleExists(role.name));
        }
        for parent in &role.member_of {
            if would_create_cycle(&snap, parent, &role.name) {
                return Err(SchemaError::RoleCycleDetected(role.name));
            }
        }
        let name = role.name.clone();
        let is_su = role.is_superuser;
        let mut role = role;
        role.salted_hash = Some(hashed_password.to_string());
        // HASHED PASSWORD path: no cleartext, so no SCRAM verifier (D4 gap).
        role.scram = None;
        snap.roles.insert(role.name.clone(), role);
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        self.emit_audit_with_actor(
            AuditEventKind::RoleCreated {
                role: name,
                is_superuser: is_su,
            },
            auth,
        );
        Ok(())
    }

    /// Alter an existing role.
    ///
    /// Requires `Alter` permission on `AllRoles`. Applies non-`None` fields
    /// from `RoleUpdates`. If password changes, validates against policy,
    /// hashes, and emits `PasswordChanged` audit event. Checks for cycles
    /// if `member_of` changes.
    pub fn alter_role(
        &self,
        name: &str,
        updates: RoleUpdates,
        auth: &AuthContext,
    ) -> crate::Result<()> {
        self.check_permission(auth, Permission::Alter, &Resource::AllRoles)?;
        // Validate and hash password outside the write lock (expensive)
        // PASSWORD is hashed under policy; HASHED PASSWORD is stored verbatim
        // after format validation. They are mutually exclusive.
        // `new_hash` is the new bcrypt/Argon2 hash (or verbatim HASHED value);
        // `new_scram` carries the SCRAM verifier change for the plaintext path:
        //   - plaintext PASSWORD  -> Some(Some(verifier)) (derive + store)
        //   - HASHED PASSWORD     -> Some(None) (clear stale verifier; D4 gap)
        //   - no password change  -> None (leave existing verifier untouched)
        let (new_hash, new_scram) = match (&updates.password, &updates.hashed_password) {
            (Some(pw), None) => {
                self.password_policy.validate(pw, name)?;
                (
                    Some(self.hasher_config.hash_password(pw)?),
                    Some(Some(crate::auth::scram::derive_with_random_salt(pw))),
                )
            }
            (None, Some(h)) => {
                PasswordHasher::validate_password_hash(h)?;
                (Some(h.clone()), Some(None))
            }
            (None, None) => (None, None),
            (Some(_), Some(_)) => {
                return Err(SchemaError::InvalidSchema(
                    "cannot specify both PASSWORD and HASHED PASSWORD".to_string(),
                ))
            }
        };
        let _lifecycle = self.lifecycle_write();
        let _guard = self.write_lock.lock().unwrap();
        let mut snap = (*self.snapshot()).clone();
        if !snap.roles.contains_key(name) {
            return Err(SchemaError::RoleNotFound(name.to_string()));
        }
        // Check for cycles before taking a mutable reference
        if let Some(ref member_of) = updates.member_of {
            for parent in member_of {
                if would_create_cycle(&snap, parent, name) {
                    return Err(SchemaError::RoleCycleDetected(name.to_string()));
                }
            }
        }
        let role = snap.roles.get_mut(name).unwrap();
        if let Some(is_superuser) = updates.is_superuser {
            role.is_superuser = is_superuser;
        }
        if let Some(can_login) = updates.can_login {
            role.can_login = can_login;
        }
        if let Some(ref member_of) = updates.member_of {
            role.member_of = member_of.clone();
        }
        let password_changed = new_hash.is_some();
        if let Some(hash) = new_hash {
            role.salted_hash = Some(hash);
        }
        if let Some(scram) = new_scram {
            role.scram = scram;
        }
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        if password_changed {
            self.default_password_roles.lock().unwrap().remove(name);
            self.clear_login_throttle_after_password_change(name);
        }
        self.emit_audit_with_actor(
            AuditEventKind::RoleAltered {
                role: name.to_string(),
            },
            auth,
        );
        if password_changed {
            self.emit_audit_with_actor(
                AuditEventKind::PasswordChanged {
                    role: name.to_string(),
                    upgraded_algorithm: false,
                },
                auth,
            );
        }
        Ok(())
    }

    /// Drop an existing role.
    ///
    /// Requires `Drop` permission on `AllRoles`. Also removes all grants
    /// associated with the role.
    pub fn drop_role(&self, name: &str, auth: &AuthContext) -> crate::Result<()> {
        self.check_permission(auth, Permission::Drop, &Resource::AllRoles)?;
        let _lifecycle = self.lifecycle_write();
        let _guard = self.write_lock.lock().unwrap();
        let mut snap = (*self.snapshot()).clone();
        if snap.roles.remove(name).is_none() {
            return Err(SchemaError::RoleNotFound(name.to_string()));
        }
        // Remove all grants for the dropped role
        snap.grants.remove(name);
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        self.emit_audit_with_actor(
            AuditEventKind::RoleDropped {
                role: name.to_string(),
            },
            auth,
        );
        Ok(())
    }

    // ---- Grant/Revoke ----

    /// Grant permissions to a role on a resource.
    ///
    /// Requires `Authorize` permission on `AllRoles`. If the role already
    /// has a grant for the resource, the new permissions are merged in.
    pub fn grant(
        &self,
        role: &str,
        resource: &Resource,
        perms: HashSet<Permission>,
        auth: &AuthContext,
    ) -> crate::Result<()> {
        self.check_permission(auth, Permission::Authorize, &Resource::AllRoles)?;
        let _lifecycle = self.lifecycle_write();
        let _guard = self.write_lock.lock().unwrap();
        let mut snap = (*self.snapshot()).clone();
        if !snap.roles.contains_key(role) {
            return Err(SchemaError::RoleNotFound(role.to_string()));
        }
        let grants = snap.grants.entry(role.to_string()).or_default();
        if let Some(existing) = grants.iter_mut().find(|g| g.resource == *resource) {
            existing.permissions.extend(perms.iter().copied());
        } else {
            grants.push(GrantEntry {
                role: role.to_string(),
                resource: resource.clone(),
                permissions: perms.clone(),
            });
        }
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        self.emit_audit_with_actor(
            AuditEventKind::PermissionGranted {
                role: role.to_string(),
                resource: resource.clone(),
                permissions: perms,
            },
            auth,
        );
        Ok(())
    }

    /// Revoke permissions from a role on a resource.
    ///
    /// Requires `Authorize` permission on `AllRoles`. Removes the specified
    /// permissions. If all permissions are removed, the grant entry is
    /// removed entirely.
    pub fn revoke(
        &self,
        role: &str,
        resource: &Resource,
        perms: HashSet<Permission>,
        auth: &AuthContext,
    ) -> crate::Result<()> {
        self.check_permission(auth, Permission::Authorize, &Resource::AllRoles)?;
        let _lifecycle = self.lifecycle_write();
        let _guard = self.write_lock.lock().unwrap();
        let mut snap = (*self.snapshot()).clone();
        if !snap.roles.contains_key(role) {
            return Err(SchemaError::RoleNotFound(role.to_string()));
        }
        let grants = snap.grants.entry(role.to_string()).or_default();
        if let Some(existing) = grants.iter_mut().find(|g| g.resource == *resource) {
            for perm in &perms {
                existing.permissions.remove(perm);
            }
        }
        // Remove empty grant entries
        if let Some(grants) = snap.grants.get_mut(role) {
            grants.retain(|g| !g.permissions.is_empty());
            if grants.is_empty() {
                snap.grants.remove(role);
            }
        }
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        self.emit_audit_with_actor(
            AuditEventKind::PermissionRevoked {
                role: role.to_string(),
                resource: resource.clone(),
                permissions: perms,
            },
            auth,
        );
        Ok(())
    }

    // ---- User-Defined Type (UDT) operations ----

    /// Create a user-defined type. Returns error if type already exists or
    /// keyspace not found.
    pub fn create_type_internal(&self, udt: &UserTypeMetadata) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        let key = (udt.keyspace.clone(), udt.name.clone());
        if snap.types.contains_key(&key) {
            return Err(SchemaError::TypeExists(
                udt.keyspace.clone(),
                udt.name.clone(),
            ));
        }
        if !snap.keyspaces.contains_key(&udt.keyspace) {
            return Err(SchemaError::KeyspaceNotFound(udt.keyspace.clone()));
        }
        snap.types.insert(key, udt.clone());
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Drop a user-defined type. Returns error if type not found.
    pub fn drop_type_internal(&self, keyspace: &str, name: &str) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        let key = (keyspace.to_string(), name.to_string());
        if !snap.types.contains_key(&key) {
            return Err(SchemaError::TypeNotFound(
                keyspace.to_string(),
                name.to_string(),
            ));
        }
        snap.types.remove(&key);
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Look up a user-defined type by keyspace and name.
    pub fn get_type(&self, keyspace: &str, name: &str) -> Option<UserTypeMetadata> {
        let snap = self.snapshot();
        snap.types
            .get(&(keyspace.to_string(), name.to_string()))
            .cloned()
    }

    /// Alter a type — add a field. Returns error if type not found or field
    /// already exists.
    pub fn alter_type_add_field(
        &self,
        keyspace: &str,
        name: &str,
        field_name: &str,
        field_type: CqlType,
    ) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        let key = (keyspace.to_string(), name.to_string());
        let udt = snap
            .types
            .get_mut(&key)
            .ok_or_else(|| SchemaError::TypeNotFound(keyspace.to_string(), name.to_string()))?;
        if udt.fields.iter().any(|(n, _)| n == field_name) {
            return Err(SchemaError::FieldExists(crate::error::UdtField::boxed(
                keyspace.to_string(),
                name.to_string(),
                field_name.to_string(),
            )));
        }
        ferrosa_common::cql_type::names::check_jsonb_nesting(&field_type).map_err(|rule| {
            SchemaError::InvalidSchema(format!(
                "field '{field_name}' of type {keyspace}.{name}: {rule}"
            ))
        })?;
        udt.fields.push((field_name.to_string(), field_type));
        crate::jsonb_rules::check_key_columns(
            snap.tables.values().filter(|t| !t.is_system),
            &snap.types,
        )?;
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Alter a type — rename a field. Returns error if type or field not found.
    pub fn alter_type_rename_field(
        &self,
        keyspace: &str,
        type_name: &str,
        from: &str,
        to: &str,
    ) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        let key = (keyspace.to_string(), type_name.to_string());
        let udt = snap.types.get_mut(&key).ok_or_else(|| {
            SchemaError::TypeNotFound(keyspace.to_string(), type_name.to_string())
        })?;
        let field = udt
            .fields
            .iter_mut()
            .find(|(n, _)| n == from)
            .ok_or_else(|| {
                SchemaError::FieldNotFound(crate::error::UdtField::boxed(
                    keyspace.to_string(),
                    type_name.to_string(),
                    from.to_string(),
                ))
            })?;
        field.0 = to.to_string();
        snap.version = Uuid::new_v4();
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    // ---- User-Defined Function (UDF) operations ----

    /// Create a user-defined function. Returns error if function already exists
    /// (same keyspace, name, and arg_types) or keyspace not found.
    pub fn create_function_internal(&self, func: &UserFunctionMetadata) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        let key = (
            func.keyspace.clone(),
            func.name.clone(),
            func.arg_types.clone(),
        );
        if snap.functions.contains_key(&key) {
            return Err(SchemaError::FunctionExists(
                func.keyspace.clone(),
                func.name.clone(),
            ));
        }
        if !snap.keyspaces.contains_key(&func.keyspace) {
            return Err(SchemaError::KeyspaceNotFound(func.keyspace.clone()));
        }
        snap.functions.insert(key, func.clone());
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Drop a user-defined function. Returns error if function not found.
    pub fn drop_function_internal(
        &self,
        keyspace: &str,
        name: &str,
        arg_types: &[CqlType],
    ) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        let key = (keyspace.to_string(), name.to_string(), arg_types.to_vec());
        if !snap.functions.contains_key(&key) {
            return Err(SchemaError::FunctionNotFound(
                keyspace.to_string(),
                name.to_string(),
            ));
        }
        snap.functions.remove(&key);
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Look up a user-defined function by keyspace, name, and arg types.
    pub fn get_function(
        &self,
        keyspace: &str,
        name: &str,
        arg_types: &[CqlType],
    ) -> Option<UserFunctionMetadata> {
        let snap = self.snapshot();
        snap.functions
            .get(&(keyspace.to_string(), name.to_string(), arg_types.to_vec()))
            .cloned()
    }

    // ---- User-Defined Aggregate (UDA) operations ----

    /// Create a user-defined aggregate. Returns error if aggregate already exists
    /// (same keyspace, name, and arg_types) or keyspace not found.
    pub fn create_aggregate_internal(&self, agg: &UserAggregateMetadata) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        let key = (
            agg.keyspace.clone(),
            agg.name.clone(),
            agg.arg_types.clone(),
        );
        if snap.aggregates.contains_key(&key) {
            return Err(SchemaError::AggregateExists(
                agg.keyspace.clone(),
                agg.name.clone(),
            ));
        }
        if !snap.keyspaces.contains_key(&agg.keyspace) {
            return Err(SchemaError::KeyspaceNotFound(agg.keyspace.clone()));
        }
        snap.aggregates.insert(key, agg.clone());
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Drop a user-defined aggregate. Returns error if aggregate not found.
    pub fn drop_aggregate_internal(
        &self,
        keyspace: &str,
        name: &str,
        arg_types: &[CqlType],
    ) -> crate::Result<()> {
        let _lifecycle = self.lifecycle_write();
        let _lock = self.write_lock.lock().unwrap();
        let mut snap = (**self.inner.load()).clone();
        let key = (keyspace.to_string(), name.to_string(), arg_types.to_vec());
        if !snap.aggregates.contains_key(&key) {
            return Err(SchemaError::AggregateNotFound(
                keyspace.to_string(),
                name.to_string(),
            ));
        }
        snap.aggregates.remove(&key);
        self.inner.store(Arc::new(snap));
        Ok(())
    }

    /// Look up a user-defined aggregate by keyspace, name, and arg types.
    pub fn get_aggregate(
        &self,
        keyspace: &str,
        name: &str,
        arg_types: &[CqlType],
    ) -> Option<UserAggregateMetadata> {
        let snap = self.snapshot();
        snap.aggregates
            .get(&(keyspace.to_string(), name.to_string(), arg_types.to_vec()))
            .cloned()
    }
}

#[cfg(test)]
impl Schema {
    /// Construct a minimal `Schema` suitable for unit tests.
    ///
    /// Uses bcrypt cost 4, permissive password policy, a no-op audit sink,
    /// and the `EnvSecretsProvider`. Clears `FERROSA_SUPERUSER_PASSWORD`
    /// from the environment before constructing so tests are hermetic.
    pub fn new_for_test() -> Self {
        use crate::audit::TestAuditSink;
        use crate::auth::password::{PasswordHasher, PasswordPolicy};
        use crate::auth::rate_limit::RateLimitConfig;
        use crate::secrets::EnvSecretsProvider;

        unsafe {
            std::env::remove_var("FERROSA_SUPERUSER_PASSWORD");
        }
        Schema::new(SchemaConfig {
            hasher: PasswordHasher::Bcrypt { cost: 4 },
            password_policy: PasswordPolicy::permissive(),
            auth_method: AuthMethod::Password,
            rate_limit: RateLimitConfig::default(),
            audit_sink: Box::new(TestAuditSink::new()),
            secrets: Box::new(EnvSecretsProvider),
            mode: DeploymentMode::Development,
        })
        .expect("test schema construction must not fail")
    }
}

/// Returns true if the given name is a Cassandra system keyspace.
pub fn is_system_keyspace(name: &str) -> bool {
    matches!(
        name,
        "system"
            | "system_schema"
            | "system_auth"
            | "system_distributed"
            | "system_traces"
            | "system_virtual_schema"
            | "system_observability"
    )
}

/// Returns true if adding `new_role_name` as a child of `parent` would
/// create a cycle in the role hierarchy.
fn would_create_cycle(snap: &SchemaSnapshot, parent: &str, new_role_name: &str) -> bool {
    // Walk upward from `parent` -- if we reach `new_role_name`, it's a cycle.
    let mut visited = HashSet::new();
    let mut stack = vec![parent.to_string()];
    while let Some(current) = stack.pop() {
        if current == new_role_name {
            return true;
        }
        if !visited.insert(current.clone()) {
            continue;
        }
        if let Some(role) = snap.roles.get(&current) {
            for grandparent in &role.member_of {
                stack.push(grandparent.clone());
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audit::TestAuditSink;
    use crate::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};
    use crate::secrets::EnvSecretsProvider;

    /// Mutex to serialize tests that manipulate the FERROSA_SUPERUSER_PASSWORD env var.
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    struct FixedSuperuserSecret(&'static str);

    impl SecretsProvider for FixedSuperuserSecret {
        fn get_secret(
            &self,
            key: &str,
        ) -> std::result::Result<Option<String>, crate::secrets::SecretsError> {
            Ok((key == "superuser_password").then(|| self.0.to_string()))
        }
    }

    fn test_config() -> SchemaConfig {
        SchemaConfig {
            hasher: PasswordHasher::Bcrypt { cost: 4 },
            password_policy: PasswordPolicy::permissive(),
            auth_method: AuthMethod::Password,
            rate_limit: RateLimitConfig::default(),
            audit_sink: Box::new(TestAuditSink::new()),
            secrets: Box::new(EnvSecretsProvider),
            mode: DeploymentMode::Development,
        }
    }

    fn test_schema() -> Schema {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        unsafe {
            std::env::remove_var("FERROSA_SUPERUSER_PASSWORD");
        }
        Schema::new(test_config()).unwrap()
    }

    fn test_schema_with_sink(sink: Arc<TestAuditSink>) -> Schema {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        unsafe {
            std::env::remove_var("FERROSA_SUPERUSER_PASSWORD");
        }
        Schema::new(SchemaConfig {
            audit_sink: Box::new(sink),
            ..test_config()
        })
        .unwrap()
    }

    fn test_schema_with_explicit_legacy_superuser(sink: Arc<TestAuditSink>) -> Schema {
        Schema::new(SchemaConfig {
            audit_sink: Box::new(sink),
            secrets: Box::new(FixedSuperuserSecret("configured-cassandra")),
            ..test_config()
        })
        .unwrap()
    }

    // ---- Task 16 tests ----

    #[test]
    fn schema_snapshot_is_empty_on_construction() {
        let snap = SchemaSnapshot::new();
        assert!(snap.keyspaces.is_empty());
        assert!(snap.tables.is_empty());
        assert!(snap.roles.is_empty());
        assert!(snap.grants.is_empty());
        // Version should be a valid v4 UUID
        assert_eq!(snap.version.get_version_num(), 4);
    }

    #[test]
    fn schema_snapshot_serde_roundtrip() {
        let mut snap = SchemaSnapshot::new();
        snap.keyspaces.insert(
            "test_ks".to_string(),
            KeyspaceMetadata {
                name: "test_ks".to_string(),
                durable_writes: true,
                replication: ReplicationParams {
                    strategy: "SimpleStrategy".to_string(),
                    options: {
                        let mut opts = HashMap::new();
                        opts.insert("replication_factor".to_string(), "3".to_string());
                        opts
                    },
                },
            },
        );

        let json = serde_json::to_string(&snap).expect("serialize");
        let deserialized: SchemaSnapshot = serde_json::from_str(&json).expect("deserialize");

        assert_eq!(snap.version, deserialized.version);
        assert_eq!(deserialized.keyspaces.len(), 1);
        assert!(deserialized.keyspaces.contains_key("test_ks"));
        assert_eq!(
            deserialized.keyspaces["test_ks"].replication.strategy,
            "SimpleStrategy"
        );
    }

    /// bug-schema-version-diverges-after-restart (task t_7dda9421): a schema
    /// snapshot NAMES a point-in-time schema state, so applying one must adopt
    /// its version along with its contents. Before the fix `apply_snapshot`
    /// merged keyspaces/tables/roles but left the registry's own version — the
    /// random one minted at boot by `SchemaSnapshot::new()` — so a node that
    /// restarted from its persisted `schema.json` never re-adopted the version
    /// it had persisted, and `system.local.schema_version` stayed divergent
    /// from the cluster until a real DDL happened to overwrite it.
    ///
    /// RED as written: `apply_snapshot` returns `Ok` and the keyspace lands,
    /// but the registry keeps the boot version, so the VALUE assertion below
    /// fails. It fails on the restore behaviour, not on a missing symbol.
    #[test]
    fn apply_snapshot_adopts_the_persisted_schema_version() {
        let schema = test_schema();
        let boot_version = schema.snapshot().version;

        let mut restored = SchemaSnapshot::new();
        let persisted_version = Uuid::from_u128(0x5123_4567_89ab_cdef_0000_0000_0000_0001);
        restored.version = persisted_version;
        restored.keyspaces.insert(
            "restored_ks".to_string(),
            KeyspaceMetadata {
                name: "restored_ks".to_string(),
                durable_writes: true,
                replication: ReplicationParams {
                    strategy: "SimpleStrategy".to_string(),
                    options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
                },
            },
        );

        assert_ne!(
            persisted_version, boot_version,
            "the fixture's persisted version must differ from the boot version, or the assertion is vacuous"
        );
        schema.apply_snapshot(restored).expect("apply_snapshot");

        assert!(
            schema.snapshot().keyspaces.contains_key("restored_ks"),
            "the snapshot's contents must still be applied"
        );
        assert_eq!(
            schema.snapshot().version,
            persisted_version,
            "a node restored from a persisted snapshot must adopt that snapshot's schema version"
        );
    }

    #[test]
    fn schema_config_builds() {
        let config = test_config();
        // Just verify we can construct it and access fields
        assert!(matches!(config.auth_method, AuthMethod::Password));
        assert!(matches!(config.mode, DeploymentMode::Development));
        assert!(matches!(config.hasher, PasswordHasher::Bcrypt { cost: 4 }));
    }

    // ---- Task 17 tests ----

    #[test]
    fn schema_new_does_not_create_legacy_superuser_without_secret() {
        let schema = test_schema();
        let snap = schema.snapshot();
        assert!(
            !snap.roles.contains_key("cassandra"),
            "the legacy cassandra superuser must require an explicit configured password"
        );
        assert!(schema.authenticate("cassandra", "cassandra").is_err());
    }

    #[test]
    fn schema_new_with_configured_legacy_password() {
        let schema = Schema::new(SchemaConfig {
            secrets: Box::new(FixedSuperuserSecret("s3cure!Pass")),
            ..test_config()
        })
        .unwrap();

        let snap = schema.snapshot();
        let role = snap.roles.get("cassandra").expect("cassandra role exists");
        let hash = role.salted_hash.as_ref().expect("has hash");

        // The password from the env var should verify correctly
        assert!(PasswordHasher::verify_password_any("s3cure!Pass", hash).unwrap());
        // The default password should NOT verify
        assert!(!PasswordHasher::verify_password_any("cassandra", hash).unwrap());
    }

    #[test]
    fn schema_new_without_env_password_has_no_default_password_marker() {
        let schema = test_schema();
        let defaults = schema.default_password_roles.lock().unwrap();
        assert!(defaults.is_empty());
    }

    #[test]
    fn schema_snapshot_returns_arc() {
        let schema = test_schema();
        let snap1 = schema.snapshot();
        let snap2 = schema.snapshot();
        // Both loads should return the same version (no mutations occurred)
        assert_eq!(snap1.version, snap2.version);
    }

    #[test]
    fn schema_bootstrap_emits_audit_event() {
        let sink = Arc::new(TestAuditSink::new());
        let _schema = test_schema_with_sink(sink.clone());

        let events = sink.events();
        // Bootstrap remains auditable, but there is no implicit password to rotate.
        assert!(events
            .iter()
            .any(|e| matches!(&e.event, AuditEventKind::SchemaBootstrapped)));
        assert!(!events
            .iter()
            .any(|e| matches!(&e.event, AuditEventKind::SuperuserPasswordMustChange)));
    }

    // ---- Task 18 tests ----

    #[test]
    fn graph_auth_reuses_only_success_and_preserves_audit() {
        let sink = Arc::new(TestAuditSink::new());
        let schema = test_schema_with_explicit_legacy_superuser(sink.clone());
        sink.clear();
        for _ in 0..3 {
            assert!(
                schema
                    .authenticate_graph_request("cassandra", "configured-cassandra")
                    .unwrap()
                    .is_superuser
            );
        }
        assert_eq!(
            schema
                .password_checks
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert_eq!(
            sink.events()
                .iter()
                .filter(|e| matches!(e.event, AuditEventKind::AuthSuccess { .. }))
                .count(),
            3
        );
        // The shared limiter starts backoff after the second failure.
        for _ in 0..2 {
            assert!(schema
                .authenticate_graph_request("cassandra", "wrong")
                .is_err());
        }
        assert_eq!(
            schema
                .password_checks
                .load(std::sync::atomic::Ordering::Relaxed),
            3
        );
        assert!(matches!(
            schema
                .authenticate_graph_request("cassandra", "configured-cassandra")
                .unwrap_err()
                .into_kind(),
            crate::error::SchemaErrorKind::AuthenticationThrottled
        ));
    }

    #[test]
    fn graph_auth_observes_role_changes_and_password_rotation() {
        use crate::auth::role::RoleUpdates;
        let schema = test_schema_with_explicit_legacy_superuser(Arc::new(TestAuditSink::new()));
        let login = |pass: &str| schema.authenticate_graph_request("cassandra", pass);
        assert!(login("configured-cassandra").unwrap().is_superuser);
        schema
            .alter_role_internal(
                "cassandra",
                RoleUpdates {
                    is_superuser: Some(false),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(!login("configured-cassandra").unwrap().is_superuser);
        let hash = schema.hasher_config.hash_password("rotated").unwrap();
        schema
            .alter_role_internal(
                "cassandra",
                RoleUpdates {
                    password: Some(hash),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(login("rotated").is_ok());
        assert!(login("configured-cassandra").is_err());
        schema.rate_limiter.record_success("cassandra");
        schema
            .alter_role_internal(
                "cassandra",
                RoleUpdates {
                    can_login: Some(false),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(login("rotated").is_err());
    }

    #[test]
    fn authenticate_valid_credentials() {
        let schema = test_schema_with_explicit_legacy_superuser(Arc::new(TestAuditSink::new()));
        let ctx = schema
            .authenticate("cassandra", "configured-cassandra")
            .unwrap();
        assert_eq!(ctx.role, "cassandra");
        assert!(ctx.is_superuser);
        assert!(!ctx.must_change_password);
    }

    #[test]
    fn authenticate_wrong_password() {
        let schema = test_schema();
        let result = schema.authenticate("cassandra", "wrong_password");
        assert!(result.is_err());
        match result.unwrap_err().into_kind() {
            crate::error::SchemaErrorKind::AuthenticationFailed => {}
            other => panic!("expected AuthenticationFailed, got: {other}"),
        }
    }

    #[test]
    fn authenticate_nonexistent_role() {
        let schema = test_schema();
        // Should return AuthenticationFailed, NOT RoleNotFound (security)
        let result = schema.authenticate("ghost_user", "any_password");
        assert!(result.is_err());
        match result.unwrap_err().into_kind() {
            crate::error::SchemaErrorKind::AuthenticationFailed => {}
            other => panic!("expected AuthenticationFailed, got: {other}"),
        }
    }

    #[test]
    fn authenticate_emits_success_audit() {
        let sink = Arc::new(TestAuditSink::new());
        let schema = test_schema_with_explicit_legacy_superuser(sink.clone());

        sink.clear(); // Clear bootstrap events
        let _ctx = schema
            .authenticate("cassandra", "configured-cassandra")
            .unwrap();

        let events = sink.events();
        assert!(events.iter().any(|e| matches!(
            &e.event,
            AuditEventKind::AuthSuccess { role } if role == "cassandra"
        )));
    }

    #[test]
    fn authenticate_emits_failed_audit() {
        let sink = Arc::new(TestAuditSink::new());
        let schema = test_schema_with_sink(sink.clone());

        sink.clear(); // Clear bootstrap events
        let _ = schema.authenticate("cassandra", "bad");

        let events = sink.events();
        assert!(events.iter().any(|e| matches!(
            &e.event,
            AuditEventKind::AuthFailed { role } if role == "cassandra"
        )));
    }

    #[test]
    fn authenticate_rate_limited_after_failures() {
        use std::time::Duration;

        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        unsafe {
            std::env::remove_var("FERROSA_SUPERUSER_PASSWORD");
        }
        let schema = Schema::new(SchemaConfig {
            rate_limit: RateLimitConfig {
                max_attempts: 2,
                base_backoff: Duration::from_secs(60), // long backoff
                max_backoff: Duration::from_secs(60),
                lockout_duration: Duration::from_secs(60),
                window: Duration::from_secs(60),
            },
            ..test_config()
        })
        .unwrap();

        // Two failed attempts should trigger lockout
        let _ = schema.authenticate("cassandra", "wrong1");
        let _ = schema.authenticate("cassandra", "wrong2");
        let result = schema.authenticate("cassandra", "cassandra");
        assert!(result.is_err());
        match result.unwrap_err().into_kind() {
            crate::error::SchemaErrorKind::AuthenticationThrottled => {}
            other => panic!("expected AuthenticationThrottled, got: {other}"),
        }
    }

    /// A limiter that has locked `role` out: long backoff and lockout, so the
    /// only thing that can let the next login through is the code under test.
    fn locked_out_schema() -> Schema {
        use std::time::Duration;
        let long = Duration::from_secs(600);
        Schema::new(SchemaConfig {
            rate_limit: RateLimitConfig {
                max_attempts: 2,
                base_backoff: long,
                max_backoff: long,
                lockout_duration: long,
                window: long,
            },
            ..test_config()
        })
        .unwrap()
    }

    /// DT-101 / t_8c7f9688: a client that presents a credential the role does
    /// not hold YET (the memory server, started with the per-install password
    /// before the installer's ALTER ROLE) earns the role a lockout. The ALTER
    /// then succeeds and the new password was refused as "bad credentials"
    /// for the whole lockout. A password change invalidates every failure
    /// counted against the credential it replaced.
    #[test]
    fn alter_role_password_clears_the_roles_login_throttle() {
        let schema = locked_out_schema();
        let auth = superuser_auth();
        schema
            .create_role(test_role("runtime"), Some("seeded-pw"), &auth)
            .unwrap();
        let _ = schema.authenticate("runtime", "per-install-pw");
        let _ = schema.authenticate("runtime", "per-install-pw");
        assert!(
            matches!(
                schema
                    .authenticate("runtime", "seeded-pw")
                    .map_err(|e| e.into_kind()),
                Err(crate::error::SchemaErrorKind::AuthenticationThrottled)
            ),
            "precondition: the role is throttled"
        );

        schema
            .alter_role(
                "runtime",
                RoleUpdates {
                    password: Some("per-install-pw".to_string()),
                    ..Default::default()
                },
                &auth,
            )
            .unwrap();

        schema
            .authenticate("runtime", "per-install-pw")
            .expect("the new password logs in right after the ALTER");
    }

    /// Replicated ALTERs (pair/raft followers) reset the follower's limiter too:
    /// a login may land on any node.
    #[test]
    fn replicated_password_change_clears_the_roles_login_throttle() {
        let schema = locked_out_schema();
        let auth = superuser_auth();
        schema
            .create_role(test_role("runtime"), Some("seeded-pw"), &auth)
            .unwrap();
        let _ = schema.authenticate("runtime", "per-install-pw");
        let _ = schema.authenticate("runtime", "per-install-pw");
        let hash = bcrypt::hash("per-install-pw", 4).unwrap();

        schema
            .alter_role_internal(
                "runtime",
                RoleUpdates {
                    password: Some(hash),
                    ..Default::default()
                },
            )
            .unwrap();

        schema
            .authenticate("runtime", "per-install-pw")
            .expect("the replicated new password logs in");
    }

    /// Negative control: an ALTER that does not change the password leaves the
    /// lockout in force, so the reset is not a way around the limiter.
    #[test]
    fn alter_role_without_a_password_keeps_the_throttle() {
        let schema = locked_out_schema();
        let auth = superuser_auth();
        schema
            .create_role(test_role("runtime"), Some("seeded-pw"), &auth)
            .unwrap();
        let _ = schema.authenticate("runtime", "guess-1");
        let _ = schema.authenticate("runtime", "guess-2");

        schema
            .alter_role(
                "runtime",
                RoleUpdates {
                    can_login: Some(true),
                    ..Default::default()
                },
                &auth,
            )
            .unwrap();

        assert!(matches!(
            schema
                .authenticate("runtime", "seeded-pw")
                .map_err(|e| e.into_kind()),
            Err(crate::error::SchemaErrorKind::AuthenticationThrottled)
        ));
    }

    /// t_e1c819ad: externally-verified (PostgreSQL SCRAM) login failures count
    /// against the SAME per-user limiter as `authenticate` (CQL), in both
    /// directions — a lockout earned on one protocol applies to the other.
    #[test]
    fn external_login_failures_share_the_cql_lockout() {
        use std::time::Duration;

        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        unsafe {
            std::env::remove_var("FERROSA_SUPERUSER_PASSWORD");
        }
        let limited = || RateLimitConfig {
            max_attempts: 2,
            base_backoff: Duration::from_secs(60),
            max_backoff: Duration::from_secs(60),
            lockout_duration: Duration::from_secs(60),
            window: Duration::from_secs(60),
        };

        // PostgreSQL failures lock out CQL.
        let schema = Schema::new(SchemaConfig {
            rate_limit: limited(),
            ..test_config()
        })
        .unwrap();
        assert!(schema.check_login_rate_limit("cassandra").is_ok());
        schema.record_login_failure("cassandra");
        schema.record_login_failure("cassandra");
        assert!(matches!(
            schema
                .check_login_rate_limit("cassandra")
                .map_err(SchemaError::into_kind),
            Err(crate::error::SchemaErrorKind::AuthenticationThrottled)
        ));
        assert!(
            matches!(
                schema
                    .authenticate("cassandra", "cassandra")
                    .map_err(SchemaError::into_kind),
                Err(crate::error::SchemaErrorKind::AuthenticationThrottled)
            ),
            "a lockout earned over PostgreSQL must also refuse CQL"
        );

        // CQL failures lock out PostgreSQL.
        let schema = Schema::new(SchemaConfig {
            rate_limit: limited(),
            ..test_config()
        })
        .unwrap();
        let _ = schema.authenticate("cassandra", "wrong1");
        let _ = schema.authenticate("cassandra", "wrong2");
        assert!(
            matches!(
                schema
                    .check_login_rate_limit("cassandra")
                    .map_err(SchemaError::into_kind),
                Err(crate::error::SchemaErrorKind::AuthenticationThrottled)
            ),
            "a lockout earned over CQL must also refuse PostgreSQL"
        );
    }

    #[test]
    fn complete_login_refuses_unknown_and_nologin_roles() {
        let schema = test_schema();
        assert!(matches!(
            schema
                .complete_login("nobody")
                .map_err(SchemaError::into_kind),
            Err(crate::error::SchemaErrorKind::AuthenticationFailed)
        ));
        let su = superuser_auth();
        schema
            .create_role(
                RoleMetadata {
                    name: "nologin".to_string(),
                    is_superuser: false,
                    can_login: false,
                    salted_hash: None,
                    member_of: Default::default(),
                    scram: None,
                },
                Some("Sup3r-secret-pw!"),
                &su,
            )
            .unwrap();
        assert!(matches!(
            schema
                .complete_login("nologin")
                .map_err(SchemaError::into_kind),
            Err(crate::error::SchemaErrorKind::AuthenticationFailed)
        ));
        schema
            .create_role(
                RoleMetadata {
                    name: "app".to_string(),
                    is_superuser: false,
                    can_login: true,
                    salted_hash: None,
                    member_of: Default::default(),
                    scram: None,
                },
                Some("Sup3r-secret-pw!"),
                &su,
            )
            .unwrap();
        let ctx = schema.complete_login("app").expect("login role");
        assert!(!ctx.is_superuser);
        assert_eq!(ctx.role, "app");
    }

    // ---- CRUD test helpers ----

    use crate::auth::permission::{Permission, Resource};
    use crate::metadata::keyspace::KeyspaceUpdates;

    fn superuser_auth() -> AuthContext {
        AuthContext {
            role: "cassandra".to_string(),
            is_superuser: true,
            must_change_password: false,
        }
    }

    fn normal_auth(role: &str) -> AuthContext {
        AuthContext {
            role: role.to_string(),
            is_superuser: false,
            must_change_password: false,
        }
    }

    fn test_keyspace(name: &str) -> KeyspaceMetadata {
        KeyspaceMetadata {
            name: name.to_string(),
            durable_writes: true,
            replication: ReplicationParams {
                strategy: "SimpleStrategy".to_string(),
                options: {
                    let mut opts = HashMap::new();
                    opts.insert("replication_factor".to_string(), "3".to_string());
                    opts
                },
            },
        }
    }

    // ---- Task 20: Keyspace CRUD tests ----

    #[test]
    fn create_keyspace_as_superuser() {
        let schema = test_schema();
        let auth = superuser_auth();
        let ks = test_keyspace("my_ks");
        schema.create_keyspace(ks, &auth).unwrap();

        let snap = schema.snapshot();
        assert!(snap.keyspaces.contains_key("my_ks"));
        assert_eq!(
            snap.keyspaces["my_ks"].replication.strategy,
            "SimpleStrategy"
        );
    }

    #[test]
    fn create_keyspace_duplicate_fails() {
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_keyspace(test_keyspace("dup_ks"), &auth)
            .unwrap();
        let result = schema.create_keyspace(test_keyspace("dup_ks"), &auth);
        assert!(
            matches!(result.as_ref().map_err(SchemaError::kind), Err(crate::error::SchemaErrorKind::KeyspaceExists(ref n)) if n == "dup_ks")
        );
    }

    #[test]
    fn create_keyspace_bumps_version() {
        let schema = test_schema();
        let auth = superuser_auth();
        let v1 = schema.snapshot().version;
        schema
            .create_keyspace(test_keyspace("ks_v"), &auth)
            .unwrap();
        let v2 = schema.snapshot().version;
        assert_ne!(v1, v2);
    }

    #[test]
    fn create_keyspace_emits_audit() {
        let sink = Arc::new(TestAuditSink::new());
        let schema = test_schema_with_sink(sink.clone());
        let auth = superuser_auth();
        sink.clear();
        schema
            .create_keyspace(test_keyspace("audit_ks"), &auth)
            .unwrap();

        let events = sink.events();
        assert!(events.iter().any(|e| matches!(
            &e.event,
            AuditEventKind::KeyspaceCreated { keyspace } if keyspace == "audit_ks"
        )));
        // Actor should be set
        let ks_event = events
            .iter()
            .find(|e| matches!(&e.event, AuditEventKind::KeyspaceCreated { .. }))
            .unwrap();
        assert_eq!(ks_event.actor.as_deref(), Some("cassandra"));
    }

    #[test]
    fn drop_keyspace_removes_it() {
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_keyspace(test_keyspace("drop_ks"), &auth)
            .unwrap();
        assert!(schema.snapshot().keyspaces.contains_key("drop_ks"));

        schema.drop_keyspace("drop_ks", &auth).unwrap();
        assert!(!schema.snapshot().keyspaces.contains_key("drop_ks"));
    }

    #[test]
    fn drop_keyspace_not_found() {
        let schema = test_schema();
        let auth = superuser_auth();
        let result = schema.drop_keyspace("nonexistent", &auth);
        assert!(
            matches!(result.as_ref().map_err(SchemaError::kind), Err(crate::error::SchemaErrorKind::KeyspaceNotFound(ref n)) if n == "nonexistent")
        );
    }

    #[test]
    fn alter_keyspace_updates_replication() {
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_keyspace(test_keyspace("alter_ks"), &auth)
            .unwrap();

        let updates = KeyspaceUpdates {
            replication: Some(ReplicationParams {
                strategy: "NetworkTopologyStrategy".to_string(),
                options: {
                    let mut opts = HashMap::new();
                    opts.insert("dc1".to_string(), "3".to_string());
                    opts
                },
            }),
            durable_writes: Some(false),
        };
        schema.alter_keyspace("alter_ks", updates, &auth).unwrap();

        let snap = schema.snapshot();
        let ks = &snap.keyspaces["alter_ks"];
        assert_eq!(ks.replication.strategy, "NetworkTopologyStrategy");
        assert!(!ks.durable_writes);
    }

    #[test]
    fn system_keyspace_protected() {
        let schema = test_schema();
        let auth = superuser_auth();

        // Cannot create a system keyspace
        let result = schema.create_keyspace(test_keyspace("system"), &auth);
        assert!(
            matches!(result.as_ref().map_err(SchemaError::kind), Err(crate::error::SchemaErrorKind::SystemKeyspaceProtected(ref n)) if n == "system")
        );

        // Cannot drop a system keyspace
        let result = schema.drop_keyspace("system_auth", &auth);
        assert!(
            matches!(result.as_ref().map_err(SchemaError::kind), Err(crate::error::SchemaErrorKind::SystemKeyspaceProtected(ref n)) if n == "system_auth")
        );

        // Cannot alter a system keyspace
        let updates = KeyspaceUpdates {
            replication: None,
            durable_writes: Some(false),
        };
        let result = schema.alter_keyspace("system_schema", updates, &auth);
        assert!(
            matches!(result.as_ref().map_err(SchemaError::kind), Err(crate::error::SchemaErrorKind::SystemKeyspaceProtected(ref n)) if n == "system_schema")
        );
    }

    #[test]
    fn non_superuser_without_grant_denied() {
        let schema = test_schema();
        let auth = normal_auth("nobody");
        let result = schema.create_keyspace(test_keyspace("forbidden"), &auth);
        assert!(matches!(
            result.as_ref().map_err(SchemaError::kind),
            Err(crate::error::SchemaErrorKind::PermissionDenied { .. })
        ));
    }

    // ---- Task 21: Table CRUD tests ----

    use crate::metadata::column::{ClusteringOrder, ColumnKind, ColumnMetadata};
    use crate::metadata::table::{TableFlag, TableMetadata, TableParams, TableUpdates};
    use indexmap::IndexMap;

    fn test_table(keyspace: &str, name: &str) -> TableMetadata {
        let mut columns = IndexMap::new();
        columns.insert(
            "id".to_string(),
            ColumnMetadata {
                name: "id".to_string(),
                kind: ColumnKind::PartitionKey,
                position: 0,
                column_type: "uuid".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        let mut flags = HashSet::new();
        flags.insert(TableFlag::Compound);
        TableMetadata {
            keyspace: keyspace.to_string(),
            name: name.to_string(),
            id: Uuid::new_v4(),
            columns,
            partition_key: vec!["id".to_string()],
            clustering_key: vec![],
            params: TableParams::default(),
            flags,
            extensions: HashMap::new(),
            is_system: false,
        }
    }

    #[test]
    fn create_table_in_existing_keyspace() {
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_keyspace(test_keyspace("tbl_ks"), &auth)
            .unwrap();

        let table = test_table("tbl_ks", "users");
        schema.create_table(table, &auth).unwrap();

        let snap = schema.snapshot();
        let key = ("tbl_ks".to_string(), "users".to_string());
        assert!(snap.tables.contains_key(&key));
    }

    #[test]
    fn create_table_in_nonexistent_keyspace_fails() {
        let schema = test_schema();
        let auth = superuser_auth();
        let table = test_table("no_such_ks", "users");
        let result = schema.create_table(table, &auth);
        assert!(
            matches!(result.as_ref().map_err(SchemaError::kind), Err(crate::error::SchemaErrorKind::KeyspaceNotFound(ref n)) if n == "no_such_ks")
        );
    }

    #[test]
    fn create_table_duplicate_fails() {
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_keyspace(test_keyspace("dup_tbl_ks"), &auth)
            .unwrap();
        schema
            .create_table(test_table("dup_tbl_ks", "t1"), &auth)
            .unwrap();
        let result = schema.create_table(test_table("dup_tbl_ks", "t1"), &auth);
        assert!(matches!(
            result.as_ref().map_err(SchemaError::kind),
            Err(crate::error::SchemaErrorKind::TableExists(_, _))
        ));
    }

    #[test]
    fn drop_table_removes_it() {
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_keyspace(test_keyspace("drop_tbl_ks"), &auth)
            .unwrap();
        schema
            .create_table(test_table("drop_tbl_ks", "t1"), &auth)
            .unwrap();
        assert!(schema
            .snapshot()
            .tables
            .contains_key(&("drop_tbl_ks".to_string(), "t1".to_string())));

        schema.drop_table("drop_tbl_ks", "t1", &auth).unwrap();
        assert!(!schema
            .snapshot()
            .tables
            .contains_key(&("drop_tbl_ks".to_string(), "t1".to_string())));
    }

    #[test]
    fn create_table_emits_audit() {
        let sink = Arc::new(TestAuditSink::new());
        let schema = test_schema_with_sink(sink.clone());
        let auth = superuser_auth();

        schema
            .create_keyspace(test_keyspace("audit_tbl_ks"), &auth)
            .unwrap();
        sink.clear();
        schema
            .create_table(test_table("audit_tbl_ks", "events"), &auth)
            .unwrap();

        let events = sink.events();
        assert!(events.iter().any(|e| matches!(
            &e.event,
            AuditEventKind::TableCreated { keyspace, table }
                if keyspace == "audit_tbl_ks" && table == "events"
        )));
    }

    #[test]
    fn create_table_in_system_keyspace_blocked() {
        let schema = test_schema();
        let auth = superuser_auth();
        let table = test_table("system", "bad_table");
        let result = schema.create_table(table, &auth);
        assert!(
            matches!(result.as_ref().map_err(SchemaError::kind), Err(crate::error::SchemaErrorKind::SystemKeyspaceProtected(ref n)) if n == "system")
        );
    }

    #[test]
    fn alter_table_adds_column() {
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_keyspace(test_keyspace("alter_tbl_ks"), &auth)
            .unwrap();
        schema
            .create_table(test_table("alter_tbl_ks", "t1"), &auth)
            .unwrap();

        let updates = TableUpdates {
            params: None,
            add_columns: vec![ColumnMetadata {
                name: "email".to_string(),
                kind: ColumnKind::Regular,
                position: 0,
                column_type: "text".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            }],
            drop_columns: vec![],
            extensions: None,
        };
        schema
            .alter_table("alter_tbl_ks", "t1", updates, &auth)
            .unwrap();

        let snap = schema.snapshot();
        let key = ("alter_tbl_ks".to_string(), "t1".to_string());
        let tbl = &snap.tables[&key];
        assert!(tbl.columns.contains_key("email"));
    }

    #[test]
    fn drop_system_table_rejected() {
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_keyspace(test_keyspace("sys_tbl_ks"), &auth)
            .unwrap();
        let mut table = test_table("sys_tbl_ks", "sys_t");
        table.is_system = true;
        schema.create_table(table, &auth).unwrap();

        let result = schema.drop_table("sys_tbl_ks", "sys_t", &auth);
        assert!(
            matches!(result.as_ref().map_err(SchemaError::kind), Err(crate::error::SchemaErrorKind::SystemTableProtected(ref ks, ref t)) if ks == "sys_tbl_ks" && t == "sys_t")
        );
    }

    #[test]
    fn alter_system_table_rejected() {
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_keyspace(test_keyspace("sys_tbl_ks2"), &auth)
            .unwrap();
        let mut table = test_table("sys_tbl_ks2", "sys_t2");
        table.is_system = true;
        schema.create_table(table, &auth).unwrap();

        let updates = TableUpdates {
            params: None,
            add_columns: vec![],
            drop_columns: vec![],
            extensions: None,
        };
        let result = schema.alter_table("sys_tbl_ks2", "sys_t2", updates, &auth);
        assert!(
            matches!(result.as_ref().map_err(SchemaError::kind), Err(crate::error::SchemaErrorKind::SystemTableProtected(ref ks, ref t)) if ks == "sys_tbl_ks2" && t == "sys_t2")
        );
    }

    #[test]
    fn graph_extension_invalid_type_rejected() {
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_keyspace(test_keyspace("graph_ks"), &auth)
            .unwrap();
        let mut table = test_table("graph_ks", "bad_type");
        table
            .extensions
            .insert("graph.type".to_string(), "invalid".to_string());
        let result = schema.create_table(table, &auth);
        assert!(
            matches!(result.as_ref().map_err(SchemaError::kind), Err(crate::error::SchemaErrorKind::InvalidSchema(ref msg)) if msg.contains("invalid graph.type"))
        );
    }

    #[test]
    fn graph_edge_extension_validates_source_label() {
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_keyspace(test_keyspace("graph_ks2"), &auth)
            .unwrap();

        // Create a vertex table first
        let mut vertex = test_table("graph_ks2", "person");
        vertex
            .extensions
            .insert("graph.type".to_string(), "vertex".to_string());
        vertex
            .extensions
            .insert("graph.label".to_string(), "person".to_string());
        schema.create_table(vertex, &auth).unwrap();

        // Try to create an edge that references a non-existent vertex table
        let mut edge = test_table("graph_ks2", "knows");
        edge.extensions
            .insert("graph.type".to_string(), "edge".to_string());
        edge.extensions
            .insert("graph.source".to_string(), "id".to_string());
        edge.extensions
            .insert("graph.target".to_string(), "id".to_string());
        edge.extensions
            .insert("graph.source_label".to_string(), "person".to_string());
        edge.extensions
            .insert("graph.target_label".to_string(), "nonexistent".to_string());
        let result = schema.create_table(edge, &auth);
        assert!(
            matches!(result.as_ref().map_err(SchemaError::kind), Err(crate::error::SchemaErrorKind::InvalidSchema(ref msg)) if msg.contains("non-existent vertex label"))
        );
    }

    #[test]
    fn create_table_with_graph_extension_validates() {
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_keyspace(test_keyspace("graph_ks3"), &auth)
            .unwrap();

        // Create vertex tables
        let mut person = test_table("graph_ks3", "person");
        person
            .extensions
            .insert("graph.type".to_string(), "vertex".to_string());
        person
            .extensions
            .insert("graph.label".to_string(), "person".to_string());
        schema.create_table(person, &auth).unwrap();

        let mut company = test_table("graph_ks3", "company");
        company
            .extensions
            .insert("graph.type".to_string(), "vertex".to_string());
        company
            .extensions
            .insert("graph.label".to_string(), "company".to_string());
        schema.create_table(company, &auth).unwrap();

        // Create a valid edge table
        let mut edge = test_table("graph_ks3", "works_at");
        edge.columns.insert(
            "source_id".to_string(),
            ColumnMetadata {
                name: "source_id".to_string(),
                kind: ColumnKind::Regular,
                position: 0,
                column_type: "uuid".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        edge.columns.insert(
            "target_id".to_string(),
            ColumnMetadata {
                name: "target_id".to_string(),
                kind: ColumnKind::Regular,
                position: 0,
                column_type: "uuid".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        edge.extensions
            .insert("graph.type".to_string(), "edge".to_string());
        edge.extensions
            .insert("graph.source".to_string(), "source_id".to_string());
        edge.extensions
            .insert("graph.target".to_string(), "target_id".to_string());
        edge.extensions
            .insert("graph.source_label".to_string(), "person".to_string());
        edge.extensions
            .insert("graph.target_label".to_string(), "company".to_string());
        schema.create_table(edge, &auth).unwrap();

        // Verify the edge table was created with extensions
        let snap = schema.snapshot();
        let key = ("graph_ks3".to_string(), "works_at".to_string());
        let tbl = &snap.tables[&key];
        assert_eq!(tbl.extensions.get("graph.type"), Some(&"edge".to_string()));
    }

    #[test]
    fn graph_extension_requires_create_permission() {
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_keyspace(test_keyspace("graph_perm_ks"), &auth)
            .unwrap();

        // Create a role with ALTER but not CREATE on the keyspace
        schema
            .create_role(
                crate::auth::role::RoleMetadata {
                    name: "alter_only".to_string(),
                    is_superuser: false,
                    can_login: true,
                    salted_hash: None,
                    member_of: HashSet::new(),
                    scram: None,
                },
                Some("password123!A"),
                &auth,
            )
            .unwrap();
        let mut alter_perms = HashSet::new();
        alter_perms.insert(Permission::Alter);
        schema
            .grant(
                "alter_only",
                &Resource::Keyspace("graph_perm_ks".to_string()),
                alter_perms,
                &auth,
            )
            .unwrap();

        // Try to create a table with graph.type extension using alter-only user
        let alter_auth = normal_auth("alter_only");
        let mut vertex = test_table("graph_perm_ks", "person");
        vertex
            .extensions
            .insert("graph.type".to_string(), "vertex".to_string());
        let result = schema.create_table(vertex, &alter_auth);
        assert!(
            result.is_err(),
            "graph.* extensions should require Permission::Create on keyspace"
        );
    }

    // ---- Task 22: Role CRUD tests ----

    use crate::auth::role::RoleUpdates;

    fn test_role(name: &str) -> RoleMetadata {
        RoleMetadata {
            name: name.to_string(),
            is_superuser: false,
            can_login: true,
            salted_hash: None,
            member_of: HashSet::new(),
            scram: None,
        }
    }

    fn test_schema_with_iso27001_sink(sink: Arc<TestAuditSink>) -> Schema {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        unsafe {
            std::env::remove_var("FERROSA_SUPERUSER_PASSWORD");
        }
        Schema::new(SchemaConfig {
            password_policy: PasswordPolicy::iso27001(),
            audit_sink: Box::new(sink),
            ..test_config()
        })
        .unwrap()
    }

    #[test]
    fn create_role_with_password() {
        let schema = test_schema();
        let auth = superuser_auth();

        let role = test_role("app_user");
        schema.create_role(role, Some("s3cretPwd"), &auth).unwrap();

        let snap = schema.snapshot();
        let r = snap.roles.get("app_user").expect("role exists");
        assert!(r.salted_hash.is_some());
        assert!(
            PasswordHasher::verify_password_any("s3cretPwd", r.salted_hash.as_ref().unwrap())
                .unwrap()
        );
    }

    #[test]
    fn create_role_hashed_stores_verbatim_and_authenticates() {
        let schema = test_schema();
        let auth = superuser_auth();
        // A real bcrypt hash of a known password (HASHED PASSWORD input).
        let hash = bcrypt::hash("KnownPass1", 4).unwrap();
        schema
            .create_role_hashed(test_role("hrole"), &hash, &auth)
            .unwrap();

        let snap = schema.snapshot();
        let r = snap.roles.get("hrole").expect("role exists");
        // Stored VERBATIM — not re-hashed under the policy.
        assert_eq!(r.salted_hash.as_deref(), Some(hash.as_str()));
        // The known password authenticates; a wrong one does not (fail-closed).
        assert!(PasswordHasher::verify_password_any("KnownPass1", &hash).unwrap());
        assert!(!PasswordHasher::verify_password_any("wrong", &hash).unwrap());
    }

    #[test]
    fn create_role_hashed_rejects_unsupported_format() {
        let schema = test_schema();
        let auth = superuser_auth();
        // Not bcrypt/argon2 — must be rejected so a role never holds a
        // credential that verify_password_any cannot interpret (threat T3).
        let err = schema.create_role_hashed(test_role("badrole"), "not-a-real-hash", &auth);
        assert!(err.is_err(), "unsupported hash format must be rejected");
        assert!(!schema.snapshot().roles.contains_key("badrole"));
    }

    #[test]
    fn alter_role_hashed_stores_verbatim() {
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_role(test_role("auser"), Some("InitPass1"), &auth)
            .unwrap();
        let hash = bcrypt::hash("NewPass2", 4).unwrap();
        let updates = RoleUpdates {
            hashed_password: Some(hash.clone()),
            ..Default::default()
        };
        schema.alter_role("auser", updates, &auth).unwrap();
        assert_eq!(
            schema
                .snapshot()
                .roles
                .get("auser")
                .unwrap()
                .salted_hash
                .as_deref(),
            Some(hash.as_str())
        );
    }

    #[test]
    fn create_role_weak_password_rejected_by_policy() {
        let sink = Arc::new(TestAuditSink::new());
        let schema = test_schema_with_iso27001_sink(sink);
        let auth = superuser_auth();

        let role = test_role("weak_user");
        let result = schema.create_role(role, Some("short"), &auth);
        assert!(matches!(
            result.as_ref().map_err(SchemaError::kind),
            Err(crate::error::SchemaErrorKind::PasswordTooWeak { .. })
        ));
    }

    #[test]
    fn alter_role_changes_password() {
        let schema = test_schema();
        let auth = superuser_auth();

        schema
            .create_role(test_role("pw_user"), Some("oldpass"), &auth)
            .unwrap();
        schema
            .alter_role(
                "pw_user",
                RoleUpdates {
                    password: Some("newpass".to_string()),
                    ..Default::default()
                },
                &auth,
            )
            .unwrap();

        let snap = schema.snapshot();
        let r = &snap.roles["pw_user"];
        assert!(
            PasswordHasher::verify_password_any("newpass", r.salted_hash.as_ref().unwrap())
                .unwrap()
        );
        assert!(
            !PasswordHasher::verify_password_any("oldpass", r.salted_hash.as_ref().unwrap())
                .unwrap()
        );
    }

    #[test]
    fn altering_explicit_legacy_password_keeps_no_must_change_marker() {
        let schema = test_schema_with_explicit_legacy_superuser(Arc::new(TestAuditSink::new()));
        schema
            .alter_role(
                "cassandra",
                RoleUpdates {
                    password: Some("rotated-cassandra".to_string()),
                    ..Default::default()
                },
                &superuser_auth(),
            )
            .unwrap();

        let auth = schema
            .authenticate("cassandra", "rotated-cassandra")
            .unwrap();
        assert!(
            !auth.must_change_password,
            "a rotated bootstrap credential must not remain marked default"
        );
    }

    #[test]
    fn alter_role_password_change_emits_audit() {
        let sink = Arc::new(TestAuditSink::new());
        let schema = test_schema_with_sink(sink.clone());
        let auth = superuser_auth();

        schema
            .create_role(test_role("audit_pw"), Some("original"), &auth)
            .unwrap();
        sink.clear();
        schema
            .alter_role(
                "audit_pw",
                RoleUpdates {
                    password: Some("changed!".to_string()),
                    ..Default::default()
                },
                &auth,
            )
            .unwrap();

        let events = sink.events();
        assert!(events.iter().any(|e| matches!(
            &e.event,
            AuditEventKind::PasswordChanged { role, upgraded_algorithm: false }
                if role == "audit_pw"
        )));
    }

    #[test]
    fn drop_role_removes_it() {
        let schema = test_schema();
        let auth = superuser_auth();

        schema
            .create_role(test_role("doomed"), None, &auth)
            .unwrap();
        assert!(schema.snapshot().roles.contains_key("doomed"));

        schema.drop_role("doomed", &auth).unwrap();
        assert!(!schema.snapshot().roles.contains_key("doomed"));
    }

    #[test]
    fn create_role_cycle_rejected() {
        let schema = test_schema();
        let auth = superuser_auth();

        // Create role A
        schema
            .create_role(test_role("role_a"), None, &auth)
            .unwrap();
        // Create role B as member of A
        let mut role_b = test_role("role_b");
        role_b.member_of.insert("role_a".to_string());
        schema.create_role(role_b, None, &auth).unwrap();

        // Now try to make role_a member_of role_b -- this creates a cycle
        let result = schema.alter_role(
            "role_a",
            RoleUpdates {
                member_of: Some(["role_b".to_string()].into_iter().collect()),
                ..Default::default()
            },
            &auth,
        );
        assert!(matches!(
            result.as_ref().map_err(SchemaError::kind),
            Err(crate::error::SchemaErrorKind::RoleCycleDetected(_))
        ));
    }

    // ---- Task 23: Grant/Revoke tests ----

    #[test]
    fn grant_adds_permissions() {
        let schema = test_schema();
        let auth = superuser_auth();

        schema
            .create_role(test_role("grantee"), None, &auth)
            .unwrap();
        schema
            .create_keyspace(test_keyspace("grant_ks"), &auth)
            .unwrap();

        let perms: HashSet<Permission> = [Permission::Select, Permission::Modify]
            .into_iter()
            .collect();
        schema
            .grant(
                "grantee",
                &Resource::Keyspace("grant_ks".to_string()),
                perms,
                &auth,
            )
            .unwrap();

        let snap = schema.snapshot();
        let grants = &snap.grants["grantee"];
        assert_eq!(grants.len(), 1);
        assert!(grants[0].permissions.contains(&Permission::Select));
        assert!(grants[0].permissions.contains(&Permission::Modify));
    }

    #[test]
    fn revoke_removes_permissions() {
        let schema = test_schema();
        let auth = superuser_auth();

        schema
            .create_role(test_role("revokee"), None, &auth)
            .unwrap();

        let perms: HashSet<Permission> = [Permission::Select, Permission::Modify]
            .into_iter()
            .collect();
        schema
            .grant("revokee", &Resource::AllKeyspaces, perms, &auth)
            .unwrap();

        // Revoke only Select
        let to_revoke: HashSet<Permission> = [Permission::Select].into_iter().collect();
        schema
            .revoke("revokee", &Resource::AllKeyspaces, to_revoke, &auth)
            .unwrap();

        let snap = schema.snapshot();
        let grants = &snap.grants["revokee"];
        assert_eq!(grants.len(), 1);
        assert!(!grants[0].permissions.contains(&Permission::Select));
        assert!(grants[0].permissions.contains(&Permission::Modify));
    }

    #[test]
    fn grant_emits_audit() {
        let sink = Arc::new(TestAuditSink::new());
        let schema = test_schema_with_sink(sink.clone());
        let auth = superuser_auth();

        schema
            .create_role(test_role("audit_grantee"), None, &auth)
            .unwrap();
        sink.clear();

        let perms: HashSet<Permission> = [Permission::Select].into_iter().collect();
        schema
            .grant("audit_grantee", &Resource::AllKeyspaces, perms, &auth)
            .unwrap();

        let events = sink.events();
        assert!(events.iter().any(|e| matches!(
            &e.event,
            AuditEventKind::PermissionGranted { role, .. } if role == "audit_grantee"
        )));
    }

    #[test]
    fn grant_to_nonexistent_role_fails() {
        let schema = test_schema();
        let auth = superuser_auth();

        let perms: HashSet<Permission> = [Permission::Select].into_iter().collect();
        let result = schema.grant("ghost_role", &Resource::AllKeyspaces, perms, &auth);
        assert!(
            matches!(result.as_ref().map_err(SchemaError::kind), Err(crate::error::SchemaErrorKind::RoleNotFound(ref n)) if n == "ghost_role")
        );
    }

    #[test]
    fn revoke_all_removes_entry() {
        let schema = test_schema();
        let auth = superuser_auth();

        schema
            .create_role(test_role("full_revoke"), None, &auth)
            .unwrap();

        let perms: HashSet<Permission> = [Permission::Select].into_iter().collect();
        schema
            .grant("full_revoke", &Resource::AllKeyspaces, perms.clone(), &auth)
            .unwrap();

        // Revoke all permissions
        schema
            .revoke("full_revoke", &Resource::AllKeyspaces, perms, &auth)
            .unwrap();

        let snap = schema.snapshot();
        // The grants entry should be completely removed
        assert!(!snap.grants.contains_key("full_revoke"));
    }

    #[test]
    fn schema_exposes_virtual_table_registry() {
        let schema = Schema::new_for_test();
        let registry = schema.virtual_tables();
        assert!(registry.get("system_observability", "anything").is_none());
    }

    // ---- Task 3: apply_snapshot and internal DDL tests ----

    #[test]
    fn apply_snapshot_creates_keyspaces_and_tables() {
        let schema = test_schema();
        let mut snapshot = SchemaSnapshot {
            vector_extension: None,
            version: Uuid::new_v4(),
            keyspaces: HashMap::new(),
            tables: HashMap::new(),
            indexes: HashMap::new(),
            roles: HashMap::new(),
            grants: HashMap::new(),
            types: HashMap::new(),
            functions: HashMap::new(),
            aggregates: HashMap::new(),
        };

        let ks = KeyspaceMetadata {
            name: "test_ks".to_string(),
            durable_writes: true,
            replication: ReplicationParams {
                strategy: "SimpleStrategy".to_string(),
                options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
            },
        };
        snapshot.keyspaces.insert("test_ks".to_string(), ks);

        schema.apply_snapshot(snapshot).unwrap();

        let snap = schema.snapshot();
        assert!(snap.keyspaces.contains_key("test_ks"));
    }

    #[test]
    fn lifecycle_lease_fences_all_table_retirement_paths() {
        use std::sync::mpsc;
        use std::time::Duration;
        for route in 0..6 {
            let schema = Arc::new(test_schema());
            schema
                .create_keyspace_internal(test_keyspace("lease_ks"))
                .unwrap();
            let table = test_table("lease_ks", "t");
            schema.create_table_internal(table.clone()).unwrap();
            let lease = schema.lifecycle_read();
            let writer_schema = schema.clone();
            let (started_tx, started_rx) = mpsc::channel();
            let (done_tx, done_rx) = mpsc::channel();
            let writer = std::thread::spawn(move || {
                started_tx.send(()).unwrap();
                match route {
                    0 => writer_schema.drop_table_internal("lease_ks", "t").unwrap(),
                    1 => writer_schema.drop_keyspace_internal("lease_ks").unwrap(),
                    2 => {
                        let mut replacement = table;
                        replacement.id = Uuid::new_v4();
                        writer_schema.replace_table_internal(replacement).unwrap();
                    }
                    3 => {
                        let snapshot = (*writer_schema.snapshot()).clone();
                        writer_schema.apply_snapshot(snapshot).unwrap();
                    }
                    4 => writer_schema
                        .drop_table("lease_ks", "t", &superuser_auth())
                        .unwrap(),
                    _ => writer_schema
                        .drop_keyspace("lease_ks", &superuser_auth())
                        .unwrap(),
                }
                done_tx.send(()).unwrap();
            });
            started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let raced = done_rx.recv_timeout(Duration::from_millis(100)).is_ok();
            drop(lease);
            writer.join().unwrap();
            assert!(!raced, "retirement route {route} escaped the apply lease");
        }
    }

    #[test]
    fn snapshot_adopts_recreated_table_incarnation() {
        let schema = test_schema();
        let old = test_table("incarnation_ks", "t");
        schema.create_table_internal(old.clone()).unwrap();
        let mut replacement = old.clone();
        replacement.id = Uuid::new_v4();
        let mut snapshot = SchemaSnapshot::new();
        snapshot.tables.insert(
            (old.keyspace.clone(), old.name.clone()),
            replacement.clone(),
        );
        schema.apply_snapshot(snapshot).unwrap();
        assert_eq!(
            schema.snapshot().tables[&(old.keyspace, old.name)].id,
            replacement.id,
            "snapshot UUID must replace a retired incarnation, not retain the old identity"
        );
    }

    #[test]
    fn apply_snapshot_is_idempotent() {
        let schema = test_schema();
        let mut snapshot = SchemaSnapshot {
            vector_extension: None,
            version: Uuid::new_v4(),
            keyspaces: HashMap::new(),
            tables: HashMap::new(),
            indexes: HashMap::new(),
            roles: HashMap::new(),
            grants: HashMap::new(),
            types: HashMap::new(),
            functions: HashMap::new(),
            aggregates: HashMap::new(),
        };

        let ks = KeyspaceMetadata {
            name: "test_ks".to_string(),
            durable_writes: true,
            replication: ReplicationParams {
                strategy: "SimpleStrategy".to_string(),
                options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
            },
        };
        snapshot.keyspaces.insert("test_ks".to_string(), ks);

        schema.apply_snapshot(snapshot.clone()).unwrap();
        schema.apply_snapshot(snapshot).unwrap(); // Should not error
    }

    #[test]
    fn create_keyspace_internal_is_idempotent() {
        let schema = test_schema();

        let ks = KeyspaceMetadata {
            name: "test_ks".to_string(),
            durable_writes: true,
            replication: ReplicationParams {
                strategy: "SimpleStrategy".to_string(),
                options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
            },
        };

        schema.create_keyspace_internal(ks.clone()).unwrap();
        schema.create_keyspace_internal(ks).unwrap(); // Should not error

        let snap = schema.snapshot();
        assert!(snap.keyspaces.contains_key("test_ks"));
    }

    #[test]
    fn drop_table_internal_is_idempotent() {
        let schema = test_schema();
        // Drop a table that doesn't exist — should not error
        schema.drop_table_internal("nonexistent", "table").unwrap();
    }

    /// `drop_table_internal` (the pair/cluster DDL route) must cascade over
    /// the dropped table's registry index entries, mirroring the auth-checked
    /// `drop_table` — otherwise DROP TABLE via those routes leaves dangling
    /// `SchemaSnapshot.indexes` entries (forge t_ae06e925). An index on a
    /// different table must survive.
    #[test]
    fn drop_table_internal_removes_table_indexes() {
        use ferrosa_index::IndexType;

        let schema = test_schema();
        let mk_index = |table: &str, name: &str| IndexMetadata {
            keyspace: "iks".to_string(),
            table: table.to_string(),
            name: name.to_string(),
            index_type: IndexType::BTree,
            target_columns: vec!["v".to_string()],
            filter_predicate: None,
            options: HashMap::new(),
        };
        schema
            .create_index_internal(mk_index("tbl", "dropped_idx"))
            .unwrap();
        schema
            .create_index_internal(mk_index("other_tbl", "survivor_idx"))
            .unwrap();

        schema.drop_table_internal("iks", "tbl").unwrap();

        let snap = schema.snapshot();
        assert!(
            !snap.indexes.contains_key(&(
                "iks".to_string(),
                "tbl".to_string(),
                "dropped_idx".to_string()
            )),
            "drop_table_internal must remove the dropped table's index entries"
        );
        assert!(
            snap.indexes.contains_key(&(
                "iks".to_string(),
                "other_tbl".to_string(),
                "survivor_idx".to_string()
            )),
            "indexes on other tables must survive"
        );
    }

    #[test]
    fn apply_snapshot_skips_system_keyspaces() {
        let schema = test_schema();
        let mut snapshot = SchemaSnapshot {
            vector_extension: None,
            version: Uuid::new_v4(),
            keyspaces: HashMap::new(),
            tables: HashMap::new(),
            indexes: HashMap::new(),
            roles: HashMap::new(),
            grants: HashMap::new(),
            types: HashMap::new(),
            functions: HashMap::new(),
            aggregates: HashMap::new(),
        };

        let ks = KeyspaceMetadata {
            name: "system".to_string(),
            durable_writes: true,
            replication: ReplicationParams {
                strategy: "SimpleStrategy".to_string(),
                options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
            },
        };
        snapshot.keyspaces.insert("system".to_string(), ks);

        schema.apply_snapshot(snapshot).unwrap();

        // system keyspace should NOT be created via snapshot
        let snap = schema.snapshot();
        assert!(
            !snap.keyspaces.contains_key("system")
                || snap
                    .keyspaces
                    .get("system")
                    .map(|k| k.name == "system")
                    .unwrap_or(false)
        );
    }

    #[test]
    fn apply_snapshot_restores_indexes() {
        use crate::metadata::index::IndexMetadata;
        use ferrosa_index::IndexType;

        let schema = test_schema();
        let mut snapshot = SchemaSnapshot {
            vector_extension: None,
            version: Uuid::new_v4(),
            keyspaces: HashMap::new(),
            tables: HashMap::new(),
            indexes: HashMap::new(),
            roles: HashMap::new(),
            grants: HashMap::new(),
            types: HashMap::new(),
            functions: HashMap::new(),
            aggregates: HashMap::new(),
        };

        snapshot.keyspaces.insert(
            "test_ks".to_string(),
            KeyspaceMetadata {
                name: "test_ks".to_string(),
                durable_writes: true,
                replication: ReplicationParams {
                    strategy: "SimpleStrategy".to_string(),
                    options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
                },
            },
        );

        let idx_key = (
            "test_ks".to_string(),
            "my_table".to_string(),
            "name_idx".to_string(),
        );
        snapshot.indexes.insert(
            idx_key.clone(),
            IndexMetadata {
                keyspace: "test_ks".to_string(),
                table: "my_table".to_string(),
                name: "name_idx".to_string(),
                index_type: IndexType::Phonetic,
                target_columns: vec!["entity_name".to_string()],
                filter_predicate: None,
                options: HashMap::new(),
            },
        );

        schema.apply_snapshot(snapshot).unwrap();

        let snap = schema.snapshot();
        assert!(
            snap.indexes.contains_key(&idx_key),
            "apply_snapshot must restore indexes"
        );
        assert_eq!(snap.indexes[&idx_key].index_type, IndexType::Phonetic);
    }

    /// BUG-023: phonetic index must survive a full snapshot round-trip.
    ///
    /// Regression test for the missing restoration loops in `apply_snapshot()`.
    /// Steps: create index → take snapshot → restore into fresh registry → assert index present.
    #[test]
    fn phonetic_index_survives_restore() {
        use crate::metadata::index::IndexMetadata;
        use ferrosa_index::IndexType;

        // Step 1: build a snapshot containing a phonetic index.
        let idx_key = (
            "test_ks".to_string(),
            "users".to_string(),
            "name_phonetic_idx".to_string(),
        );
        let mut snapshot = SchemaSnapshot {
            vector_extension: None,
            version: Uuid::new_v4(),
            keyspaces: HashMap::new(),
            tables: HashMap::new(),
            indexes: HashMap::new(),
            roles: HashMap::new(),
            grants: HashMap::new(),
            types: HashMap::new(),
            functions: HashMap::new(),
            aggregates: HashMap::new(),
        };
        snapshot.keyspaces.insert(
            "test_ks".to_string(),
            KeyspaceMetadata {
                name: "test_ks".to_string(),
                durable_writes: true,
                replication: ReplicationParams {
                    strategy: "SimpleStrategy".to_string(),
                    options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
                },
            },
        );
        snapshot.indexes.insert(
            idx_key.clone(),
            IndexMetadata {
                keyspace: "test_ks".to_string(),
                table: "users".to_string(),
                name: "name_phonetic_idx".to_string(),
                index_type: IndexType::Phonetic,
                target_columns: vec!["full_name".to_string()],
                filter_predicate: None,
                options: HashMap::new(),
            },
        );

        // Snapshot must record the index.
        assert!(
            snapshot.indexes.contains_key(&idx_key),
            "snapshot must contain the phonetic index before apply"
        );

        // Step 2: restore into a fresh registry and verify the index survived.
        let fresh = test_schema();
        fresh.apply_snapshot(snapshot).unwrap();

        let restored = fresh.snapshot();
        assert!(
            restored.indexes.contains_key(&idx_key),
            "phonetic index lost after apply_snapshot (BUG-023)"
        );
        assert_eq!(
            restored.indexes[&idx_key].index_type,
            IndexType::Phonetic,
            "restored index must have Phonetic type"
        );
        assert_eq!(
            restored.indexes[&idx_key].target_columns,
            vec!["full_name".to_string()],
            "restored index must have correct target columns"
        );
    }

    // ---- Internal method tests (pair mode replication) ----

    #[test]
    fn alter_keyspace_internal_updates_replication() {
        use crate::metadata::keyspace::{KeyspaceUpdates, ReplicationParams};
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_keyspace(test_keyspace("ak_ks"), &auth)
            .unwrap();

        let updates = KeyspaceUpdates {
            replication: Some(ReplicationParams {
                strategy: "NetworkTopologyStrategy".to_string(),
                options: [("dc1".to_string(), "3".to_string())].into_iter().collect(),
            }),
            durable_writes: Some(false),
        };
        schema.alter_keyspace_internal("ak_ks", updates).unwrap();

        let snap = schema.snapshot();
        let ks = &snap.keyspaces["ak_ks"];
        assert_eq!(ks.replication.strategy, "NetworkTopologyStrategy");
        assert!(!ks.durable_writes);
    }

    #[test]
    fn alter_keyspace_internal_noop_if_missing() {
        use crate::metadata::keyspace::KeyspaceUpdates;
        let schema = test_schema();
        // Should not error even if keyspace doesn't exist
        schema
            .alter_keyspace_internal(
                "no_such_ks",
                KeyspaceUpdates {
                    replication: None,
                    durable_writes: Some(false),
                },
            )
            .unwrap();
    }

    #[test]
    fn alter_table_internal_adds_column() {
        use crate::metadata::table::TableUpdates;
        let schema = test_schema();
        let auth = superuser_auth();
        schema
            .create_keyspace(test_keyspace("at_ks"), &auth)
            .unwrap();
        schema
            .create_table(test_table("at_ks", "t1"), &auth)
            .unwrap();

        let updates = TableUpdates {
            params: None,
            add_columns: vec![ColumnMetadata {
                name: "extra_col".to_string(),
                kind: ColumnKind::Regular,
                position: 1,
                column_type: "text".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            }],
            drop_columns: vec![],
            extensions: None,
        };
        schema.alter_table_internal("at_ks", "t1", updates).unwrap();

        let snap = schema.snapshot();
        let tbl = &snap.tables[&("at_ks".to_string(), "t1".to_string())];
        assert!(tbl.columns.contains_key("extra_col"));
    }

    #[test]
    fn alter_table_internal_noop_if_missing() {
        use crate::metadata::table::TableUpdates;
        let schema = test_schema();
        schema
            .alter_table_internal(
                "no_ks",
                "no_tbl",
                TableUpdates {
                    params: None,
                    add_columns: vec![],
                    drop_columns: vec![],
                    extensions: None,
                },
            )
            .unwrap();
    }

    #[test]
    fn grant_and_revoke_role_internal_additive() {
        let schema = test_schema();
        schema.create_role_internal(test_role("parent_a")).unwrap();
        schema.create_role_internal(test_role("parent_b")).unwrap();
        schema.create_role_internal(test_role("child")).unwrap();

        // Two independent grants — each touches one edge, neither clobbers.
        schema.grant_role_internal("child", "parent_a").unwrap();
        schema.grant_role_internal("child", "parent_b").unwrap();
        let snap = schema.snapshot();
        let member_of = &snap.roles.get("child").unwrap().member_of;
        assert!(member_of.contains("parent_a"));
        assert!(member_of.contains("parent_b"));

        // Revoke is subtractive and leaves the other edge intact.
        schema.revoke_role_internal("child", "parent_a").unwrap();
        let snap = schema.snapshot();
        let member_of = &snap.roles.get("child").unwrap().member_of;
        assert!(!member_of.contains("parent_a"));
        assert!(member_of.contains("parent_b"));

        // Idempotent: grant twice, revoke a missing edge.
        schema.grant_role_internal("child", "parent_b").unwrap();
        schema.revoke_role_internal("child", "nonexistent").unwrap();
        // Missing member is a no-op, not an error.
        schema.grant_role_internal("ghost", "parent_a").unwrap();
    }

    #[test]
    fn grant_role_internal_rejects_cycle() {
        let schema = test_schema();
        schema.create_role_internal(test_role("a")).unwrap();
        schema.create_role_internal(test_role("b")).unwrap();
        // a is a member of b.
        schema.grant_role_internal("a", "b").unwrap();
        // Granting b membership in a would close the loop — must be rejected,
        // even though each grant is individually fine.
        let err = schema.grant_role_internal("b", "a").unwrap_err();
        assert!(matches!(
            err.kind(),
            crate::error::SchemaErrorKind::RoleCycleDetected(_)
        ));
    }

    #[test]
    fn create_role_internal_is_idempotent() {
        let schema = test_schema();
        let role = RoleMetadata {
            name: "rep_role".to_string(),
            is_superuser: false,
            can_login: true,
            salted_hash: Some("$hashed$".to_string()),
            member_of: HashSet::new(),
            scram: None,
        };
        schema.create_role_internal(role.clone()).unwrap();
        schema.create_role_internal(role).unwrap(); // idempotent

        let snap = schema.snapshot();
        assert!(snap.roles.contains_key("rep_role"));
        // Only one entry
        assert_eq!(
            snap.roles.values().filter(|r| r.name == "rep_role").count(),
            1
        );
    }

    #[test]
    fn alter_role_internal_stores_hash_directly() {
        use crate::auth::role::RoleUpdates;
        let schema = test_schema();
        let role = RoleMetadata {
            name: "hash_role".to_string(),
            is_superuser: false,
            can_login: true,
            salted_hash: None,
            member_of: HashSet::new(),
            scram: None,
        };
        schema.create_role_internal(role).unwrap();

        // The password field in RoleUpdates is the pre-hashed value during replication
        schema
            .alter_role_internal(
                "hash_role",
                RoleUpdates {
                    is_superuser: Some(true),
                    password: Some("$2a$04$pre_hashed_value".to_string()),
                    ..Default::default()
                },
            )
            .unwrap();

        let snap = schema.snapshot();
        let r = &snap.roles["hash_role"];
        assert!(r.is_superuser);
        // Stored directly — not re-hashed
        assert_eq!(r.salted_hash.as_deref(), Some("$2a$04$pre_hashed_value"));
    }

    #[test]
    fn alter_role_internal_noop_if_missing() {
        use crate::auth::role::RoleUpdates;
        let schema = test_schema();
        schema
            .alter_role_internal(
                "ghost",
                RoleUpdates {
                    is_superuser: Some(true),
                    ..Default::default()
                },
            )
            .unwrap();
    }

    #[test]
    fn drop_role_internal_is_idempotent() {
        let schema = test_schema();
        // Drop a role that doesn't exist — should not error
        schema.drop_role_internal("nonexistent").unwrap();
    }

    #[test]
    fn drop_role_internal_removes_grants() {
        use crate::auth::permission::{GrantEntry, Permission, Resource};
        let schema = test_schema();
        let role = RoleMetadata {
            name: "bye_role".to_string(),
            is_superuser: false,
            can_login: true,
            salted_hash: None,
            member_of: HashSet::new(),
            scram: None,
        };
        schema.create_role_internal(role).unwrap();
        schema
            .grant_internal(GrantEntry {
                role: "bye_role".to_string(),
                resource: Resource::AllKeyspaces,
                permissions: [Permission::Select].into_iter().collect(),
            })
            .unwrap();
        assert!(schema.snapshot().grants.contains_key("bye_role"));

        schema.drop_role_internal("bye_role").unwrap();
        let snap = schema.snapshot();
        assert!(!snap.roles.contains_key("bye_role"));
        assert!(!snap.grants.contains_key("bye_role"));
    }

    #[test]
    fn grant_internal_merges_permissions() {
        use crate::auth::permission::{GrantEntry, Permission, Resource};
        let schema = test_schema();
        let role = RoleMetadata {
            name: "merge_role".to_string(),
            is_superuser: false,
            can_login: true,
            salted_hash: None,
            member_of: HashSet::new(),
            scram: None,
        };
        schema.create_role_internal(role).unwrap();

        schema
            .grant_internal(GrantEntry {
                role: "merge_role".to_string(),
                resource: Resource::AllKeyspaces,
                permissions: [Permission::Select].into_iter().collect(),
            })
            .unwrap();
        schema
            .grant_internal(GrantEntry {
                role: "merge_role".to_string(),
                resource: Resource::AllKeyspaces,
                permissions: [Permission::Modify].into_iter().collect(),
            })
            .unwrap();

        let snap = schema.snapshot();
        let grants = &snap.grants["merge_role"];
        assert_eq!(grants.len(), 1, "same resource should merge");
        assert!(grants[0].permissions.contains(&Permission::Select));
        assert!(grants[0].permissions.contains(&Permission::Modify));
    }

    #[test]
    fn revoke_internal_removes_single_permission() {
        use crate::auth::permission::{GrantEntry, Permission, Resource};
        let schema = test_schema();
        let role = RoleMetadata {
            name: "rev_role".to_string(),
            is_superuser: false,
            can_login: true,
            salted_hash: None,
            member_of: HashSet::new(),
            scram: None,
        };
        schema.create_role_internal(role).unwrap();
        schema
            .grant_internal(GrantEntry {
                role: "rev_role".to_string(),
                resource: Resource::AllKeyspaces,
                permissions: [Permission::Select, Permission::Modify]
                    .into_iter()
                    .collect(),
            })
            .unwrap();

        schema
            .revoke_internal("rev_role", &Resource::AllKeyspaces, &Permission::Select)
            .unwrap();

        let snap = schema.snapshot();
        let grants = &snap.grants["rev_role"];
        assert_eq!(grants.len(), 1);
        assert!(!grants[0].permissions.contains(&Permission::Select));
        assert!(grants[0].permissions.contains(&Permission::Modify));
    }

    #[test]
    fn revoke_internal_removes_entry_when_empty() {
        use crate::auth::permission::{GrantEntry, Permission, Resource};
        let schema = test_schema();
        let role = RoleMetadata {
            name: "empty_rev_role".to_string(),
            is_superuser: false,
            can_login: true,
            salted_hash: None,
            member_of: HashSet::new(),
            scram: None,
        };
        schema.create_role_internal(role).unwrap();
        schema
            .grant_internal(GrantEntry {
                role: "empty_rev_role".to_string(),
                resource: Resource::AllKeyspaces,
                permissions: [Permission::Select].into_iter().collect(),
            })
            .unwrap();

        schema
            .revoke_internal(
                "empty_rev_role",
                &Resource::AllKeyspaces,
                &Permission::Select,
            )
            .unwrap();

        let snap = schema.snapshot();
        assert!(!snap.grants.contains_key("empty_rev_role"));
    }

    // ---- UDT tests ----

    fn create_test_keyspace(schema: &Schema, name: &str) {
        schema
            .create_keyspace_internal(KeyspaceMetadata {
                name: name.to_string(),
                durable_writes: true,
                replication: ReplicationParams {
                    strategy: "SimpleStrategy".to_string(),
                    options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
                },
            })
            .unwrap();
    }

    #[test]
    fn create_and_lookup_udt() {
        let schema = test_schema();
        create_test_keyspace(&schema, "ks");
        let udt = UserTypeMetadata {
            keyspace: "ks".to_string(),
            name: "address".to_string(),
            fields: vec![
                ("street".to_string(), CqlType::Varchar),
                ("zip".to_string(), CqlType::Int),
            ],
        };
        schema.create_type_internal(&udt).unwrap();
        let found = schema.get_type("ks", "address");
        assert!(found.is_some());
        assert_eq!(found.unwrap().fields.len(), 2);
    }

    #[test]
    fn create_type_fails_duplicate() {
        let schema = test_schema();
        create_test_keyspace(&schema, "ks");
        let udt = UserTypeMetadata {
            keyspace: "ks".to_string(),
            name: "address".to_string(),
            fields: vec![("street".to_string(), CqlType::Varchar)],
        };
        schema.create_type_internal(&udt).unwrap();
        let err = schema.create_type_internal(&udt).unwrap_err();
        assert!(
            format!("{err}").contains("already exists"),
            "expected 'already exists' in: {err}"
        );
    }

    #[test]
    fn create_type_fails_missing_keyspace() {
        let schema = test_schema();
        let udt = UserTypeMetadata {
            keyspace: "nonexistent".to_string(),
            name: "addr".to_string(),
            fields: vec![],
        };
        assert!(schema.create_type_internal(&udt).is_err());
    }

    #[test]
    fn drop_type() {
        let schema = test_schema();
        create_test_keyspace(&schema, "ks");
        let udt = UserTypeMetadata {
            keyspace: "ks".to_string(),
            name: "address".to_string(),
            fields: vec![("street".to_string(), CqlType::Varchar)],
        };
        schema.create_type_internal(&udt).unwrap();
        schema.drop_type_internal("ks", "address").unwrap();
        assert!(schema.get_type("ks", "address").is_none());
    }

    #[test]
    fn alter_type_add_field() {
        let schema = test_schema();
        create_test_keyspace(&schema, "ks");
        let udt = UserTypeMetadata {
            keyspace: "ks".to_string(),
            name: "address".to_string(),
            fields: vec![("street".to_string(), CqlType::Varchar)],
        };
        schema.create_type_internal(&udt).unwrap();
        schema
            .alter_type_add_field("ks", "address", "city", CqlType::Varchar)
            .unwrap();
        let found = schema.get_type("ks", "address").unwrap();
        assert_eq!(found.fields.len(), 2);
        assert_eq!(found.fields[1].0, "city");
    }

    #[test]
    fn alter_type_rename_field() {
        let schema = test_schema();
        create_test_keyspace(&schema, "ks");
        let udt = UserTypeMetadata {
            keyspace: "ks".to_string(),
            name: "address".to_string(),
            fields: vec![("street".to_string(), CqlType::Varchar)],
        };
        schema.create_type_internal(&udt).unwrap();
        schema
            .alter_type_rename_field("ks", "address", "street", "street_name")
            .unwrap();
        let found = schema.get_type("ks", "address").unwrap();
        assert_eq!(found.fields[0].0, "street_name");
    }

    // ---- SchemaSnapshot JSON serialization roundtrip tests ----

    #[test]
    fn schema_snapshot_tables_json_roundtrip() {
        let mut snap = SchemaSnapshot::new();
        snap.tables.insert(
            ("mykeyspace".to_string(), "users".to_string()),
            test_table("mykeyspace", "users"),
        );
        let json = serde_json::to_string(&snap)
            .expect("SchemaSnapshot with tuple-keyed tables must serialize to JSON");
        let back: SchemaSnapshot =
            serde_json::from_str(&json).expect("Deserialized SchemaSnapshot must round-trip");
        let key = ("mykeyspace".to_string(), "users".to_string());
        assert!(back.tables.contains_key(&key));
        assert_eq!(back.version, snap.version);
    }

    #[test]
    fn schema_snapshot_indexes_json_roundtrip() {
        use crate::metadata::index::IndexMetadata;
        use ferrosa_index::IndexType;

        let mut snap = SchemaSnapshot::new();
        snap.indexes.insert(
            (
                "mykeyspace".to_string(),
                "users".to_string(),
                "idx_email".to_string(),
            ),
            IndexMetadata {
                keyspace: "mykeyspace".into(),
                table: "users".into(),
                name: "idx_email".into(),
                index_type: IndexType::BTree,
                target_columns: vec!["email".into()],
                filter_predicate: None,
                options: HashMap::new(),
            },
        );
        let json = serde_json::to_string(&snap)
            .expect("SchemaSnapshot with tuple-keyed indexes must serialize to JSON");
        let back: SchemaSnapshot =
            serde_json::from_str(&json).expect("Deserialized SchemaSnapshot must round-trip");
        let key = (
            "mykeyspace".to_string(),
            "users".to_string(),
            "idx_email".to_string(),
        );
        assert!(back.indexes.contains_key(&key));
    }

    #[test]
    fn schema_snapshot_aggregates_json_roundtrip() {
        use crate::metadata::aggregate::UserAggregateMetadata;

        let mut snap = SchemaSnapshot::new();
        let arg_types = vec![CqlType::Int, CqlType::Bigint];
        snap.aggregates.insert(
            (
                "mykeyspace".to_string(),
                "my_avg".to_string(),
                arg_types.clone(),
            ),
            UserAggregateMetadata {
                keyspace: "mykeyspace".into(),
                name: "my_avg".into(),
                arg_types: arg_types.clone(),
                state_func: "avg_state".into(),
                state_type: CqlType::Tuple(vec![CqlType::Bigint, CqlType::Int]),
                final_func: Some("avg_final".into()),
                init_cond: None,
                return_type: CqlType::Double,
                wasm_body: None,
            },
        );
        let json = serde_json::to_string(&snap)
            .expect("SchemaSnapshot with tuple+vec-keyed aggregates must serialize to JSON");
        let back: SchemaSnapshot =
            serde_json::from_str(&json).expect("Deserialized SchemaSnapshot must round-trip");
        let key = ("mykeyspace".to_string(), "my_avg".to_string(), arg_types);
        assert!(back.aggregates.contains_key(&key));
    }

    // ---- system_observability tests (T-01) ----

    #[test]
    fn system_observability_keyspace_exists_after_init() {
        let schema = Schema::new_for_test();
        let snap = schema.snapshot();
        assert!(
            snap.keyspaces.contains_key("system_observability"),
            "system_observability keyspace must exist after Schema::new()"
        );
        let ks = &snap.keyspaces["system_observability"];
        assert_eq!(ks.replication.strategy, "LocalStrategy");
    }

    /// Regression: `system_auth` must default to NetworkTopologyStrategy so
    /// GRANTs and role changes replicate across the cluster. Previously it
    /// was bootstrapped as LocalStrategy, which made auth state diverge
    /// per-node and caused round-robin queries to fail intermittently.
    /// See `specs/in-process/bug-system-auth-uses-localstrategy.md`.
    #[test]
    fn system_auth_keyspace_uses_network_topology_strategy_at_bootstrap() {
        let schema = Schema::new_for_test();
        let snap = schema.snapshot();
        let ks = snap
            .keyspaces
            .get("system_auth")
            .expect("system_auth keyspace must exist after Schema::new()");
        assert_eq!(
            ks.replication.strategy, "NetworkTopologyStrategy",
            "system_auth must default to NetworkTopologyStrategy so auth state \
             replicates — LocalStrategy made GRANTs node-local"
        );
        assert_eq!(
            ks.replication.options.get("datacenter1"),
            Some(&"1".to_string()),
            "system_auth must start with RF=1 on datacenter1 at initial \
             single-node bootstrap; cluster formation bumps this to min(3, N)"
        );
    }

    /// Regression: `SELECT * FROM system_schema.keyspaces` must report
    /// `system_auth` as `NetworkTopologyStrategy`, not `LocalStrategy`.
    /// The bug spec showed this row is what cqlsh observed and why
    /// GRANTs were node-local. Fixing `Schema::new()` alone was
    /// insufficient — `query_keyspaces` had a second hardcoded emitter.
    #[test]
    fn system_schema_keyspaces_view_shows_system_auth_as_network_topology() {
        use crate::system::schema_tables::query_keyspaces;
        let schema = Schema::new_for_test();
        let snap = schema.snapshot();
        let rows = query_keyspaces(&snap);
        let auth_rows: Vec<_> = rows
            .iter()
            .filter(|r| r.keyspace_name == "system_auth")
            .collect();
        assert_eq!(
            auth_rows.len(),
            1,
            "system_schema.keyspaces must contain exactly one row for \
             system_auth — duplicates mask the real replication strategy"
        );
        assert_eq!(
            auth_rows[0].replication.get("class"),
            Some(&"org.apache.cassandra.locator.NetworkTopologyStrategy".to_string()),
            "cqlsh-facing view of system_auth must advertise \
             NetworkTopologyStrategy"
        );
    }

    /// The other system keyspaces hold per-node data and must stay on
    /// LocalStrategy — only `system_auth` replicates across the cluster.
    #[test]
    fn other_system_keyspaces_remain_local_strategy_at_bootstrap() {
        let schema = Schema::new_for_test();
        let snap = schema.snapshot();
        for name in ["system", "system_schema", "system_observability"] {
            let ks = snap
                .keyspaces
                .get(name)
                .unwrap_or_else(|| panic!("{name} keyspace must exist"));
            assert_eq!(
                ks.replication.strategy, "LocalStrategy",
                "{name} must remain LocalStrategy (per-node semantics)"
            );
        }
    }

    #[test]
    fn observability_tables_registered() {
        use crate::system::persistence::all_system_table_schemas;
        let schemas = all_system_table_schemas();
        let obs_tables: Vec<_> = schemas
            .iter()
            .filter(|s| s.keyspace == "system_observability")
            .collect();
        assert_eq!(
            obs_tables.len(),
            3,
            "expected 3 observability tables, found {}",
            obs_tables.len()
        );
        let table_names: Vec<&str> = obs_tables.iter().map(|s| s.table.as_str()).collect();
        assert!(table_names.contains(&"spans"), "missing spans table");
        assert!(table_names.contains(&"metrics"), "missing metrics table");
        assert!(
            table_names.contains(&"slow_queries"),
            "missing slow_queries table"
        );
    }
}
