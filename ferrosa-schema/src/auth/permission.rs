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

//! Permission, resource, and grant types for Cassandra-style authorization.

use std::collections::HashSet;
use std::fmt;

use serde::{Deserialize, Serialize};

/// A database permission that can be granted or revoked.
///
/// Mirrors Cassandra's permission model. `#[non_exhaustive]` allows
/// adding new permissions (e.g., `Unmask`) without semver breakage.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Permission {
    /// Permission to create keyspaces, tables, roles, functions.
    Create,
    /// Permission to alter schema definitions.
    Alter,
    /// Permission to drop keyspaces, tables, roles, functions.
    Drop,
    /// Permission to read data from tables.
    Select,
    /// Permission to write data (INSERT, UPDATE, DELETE).
    Modify,
    /// Permission to grant/revoke permissions.
    Authorize,
    /// Permission to describe schema metadata.
    Describe,
    /// Permission to execute functions/aggregates.
    Execute,
    /// Permission for snapshot and restore operations.
    Backup,
}

impl fmt::Display for Permission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Create => write!(f, "CREATE"),
            Self::Alter => write!(f, "ALTER"),
            Self::Drop => write!(f, "DROP"),
            Self::Select => write!(f, "SELECT"),
            Self::Modify => write!(f, "MODIFY"),
            Self::Authorize => write!(f, "AUTHORIZE"),
            Self::Describe => write!(f, "DESCRIBE"),
            Self::Execute => write!(f, "EXECUTE"),
            Self::Backup => write!(f, "BACKUP"),
        }
    }
}

/// A database resource that permissions apply to.
///
/// Resources form a hierarchy: `AllKeyspaces` > `Keyspace` > `Table`.
/// `#[non_exhaustive]` allows adding new resource types without semver breakage.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Resource {
    /// All keyspaces (global scope).
    AllKeyspaces,
    /// A specific keyspace.
    Keyspace(String),
    /// A specific table (keyspace, table).
    Table(String, String),
    /// All roles (global scope).
    AllRoles,
    /// A specific role.
    Role(String),
    /// All functions in a keyspace.
    AllFunctions(String),
    /// A specific function (keyspace, function name, argument types).
    Function(String, String, Vec<String>),
}

impl fmt::Display for Resource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AllKeyspaces => write!(f, "ALL KEYSPACES"),
            Self::Keyspace(ks) => write!(f, "keyspace {ks}"),
            Self::Table(ks, tbl) => write!(f, "table {ks}.{tbl}"),
            Self::AllRoles => write!(f, "ALL ROLES"),
            Self::Role(name) => write!(f, "role {name}"),
            Self::AllFunctions(ks) => write!(f, "ALL FUNCTIONS IN KEYSPACE {ks}"),
            Self::Function(ks, name, args) => {
                write!(f, "function {ks}.{name}({})", args.join(", "))
            }
        }
    }
}

/// A grant entry binding a role to permissions on a resource.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrantEntry {
    /// The role being granted permissions.
    pub role: String,
    /// The resource the permissions apply to.
    pub resource: Resource,
    /// The set of permissions granted.
    pub permissions: HashSet<Permission>,
}

use crate::auth::role::AuthContext;
use crate::error::SchemaError;
use crate::registry::SchemaSnapshot;

/// Check whether `auth` has `perm` on `resource` according to the snapshot.
///
/// Superusers bypass all checks. For non-superusers, walks the grant
/// hierarchy (direct grants, resource hierarchy, role hierarchy via `member_of`).
///
/// This is the enforcing check: a denial is returned to the caller. The
/// warn-mode soak is [`check_permission_with_warn_mode`], which every router
/// site funnels through so that `FERROSA_AUTH_WARN` has exactly one meaning.
/// Enforcing callers that are not on the statement path (tests, tooling, other
/// front-ends) keep using this one.
pub fn check_permission(
    snap: &SchemaSnapshot,
    auth: &AuthContext,
    perm: Permission,
    resource: &Resource,
) -> crate::Result<()> {
    // Superuser bypass
    if auth.is_superuser {
        return Ok(());
    }

    let mut visited = HashSet::new();
    if has_permission_recursive(snap, &auth.role, perm, resource, &mut visited) {
        Ok(())
    } else {
        Err(SchemaError::from(
            crate::error::SchemaErrorKind::PermissionDenied {
                role: auth.role.clone(),
                permission: perm,
                resource: Box::new(resource.clone()),
            },
        ))
    }
}

/// [`check_permission`] with the rollout's warn-mode soak applied.
///
/// When `warn_mode` is false this is exactly [`check_permission`] and costs one
/// already-predicted branch.
///
/// When `warn_mode` is true, a denial is logged at `WARN` (greppable tag
/// `auth: WARN MODE`) and the check returns `Ok(())`, so the statement proceeds
/// as if permitted. That is the documented soak: an operator starts the node
/// with `FERROSA_AUTH_WARN=true`, watches for consumers that would break under
/// enforcement, fixes them, then restarts without the flag.
///
/// Why this lives here rather than at each router call site: DDL is authorised
/// twice — once in the CQL router, and again inside `Schema` at the point of
/// mutation (the second check is what makes a schema change safe against a
/// permission revoked while the DDL waited on the writer). A warn-mode that only
/// wrapped the first check would log "would deny but permitting" and then have
/// the statement rejected by the second, so the soak would silently not soak the
/// statements most likely to need it. One chokepoint makes the flag mean one
/// thing everywhere.
pub fn check_permission_with_warn_mode(
    snap: &SchemaSnapshot,
    auth: &AuthContext,
    perm: Permission,
    resource: &Resource,
    warn_mode: bool,
) -> crate::Result<()> {
    match check_permission(snap, auth, perm, resource) {
        Ok(()) => Ok(()),
        Err(denied) if warn_mode => {
            report_warn_denial(auth, perm, resource, &denied);
            Ok(())
        }
        Err(denied) => Err(denied),
    }
}

/// Count and log a denial that warn mode is turning into a permit.
///
/// One function for both the owned and the borrowed check so the two can never
/// disagree about whether a permitted denial was reported — the bug that made
/// the first cut of this fix print warnings without moving the counter.
fn report_warn_denial(
    auth: &AuthContext,
    perm: Permission,
    resource: &Resource,
    denied: &SchemaError,
) {
    let warn_denials = record_warn_denial(&auth.role, resource, perm);
    tracing::warn!(
        role = %auth.role,
        perm = %perm,
        resource = %resource,
        warn_denials,
        "auth: WARN MODE — would deny but permitting \
         (FERROSA_AUTH_WARN=true). This is a soak; denials \
         become errors once FERROSA_AUTH_WARN=false. \
         Underlying error: {denied}"
    );
}

/// Borrowed form of [`Resource`] for the permission-check hot path.
///
/// Only the resource shapes a data-path statement needs; a hot path uses this
/// so it does not build an owned [`Resource`] (two `String`s) for a check that
/// a superuser — or an auth-disabled node — answers without inspecting any
/// grant at all.
///
/// `Copy`: it is two borrows at most, and the warn-mode path needs to re-read
/// it after the check has consumed it (to name the resource in the log line).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BorrowedResource<'a> {
    /// All keyspaces (global scope).
    AllKeyspaces,
    /// A single keyspace.
    Keyspace(&'a str),
    /// A table (keyspace, table).
    Table(&'a str, &'a str),
}

impl BorrowedResource<'_> {
    /// Materialise the owned [`Resource`].
    ///
    /// Used only on the DENIED path — the client-visible error and the
    /// warn-mode log line both name the resource. A permitted check (every
    /// check from a superuser, every check on a node with auth off) never
    /// reaches it, so the borrowed form keeps its no-allocation property.
    pub fn to_owned_resource(&self) -> Resource {
        match self {
            BorrowedResource::AllKeyspaces => Resource::AllKeyspaces,
            BorrowedResource::Keyspace(ks) => Resource::Keyspace((*ks).to_string()),
            BorrowedResource::Table(ks, table) => {
                Resource::Table((*ks).to_string(), (*table).to_string())
            }
        }
    }
}

/// Borrowed-target variant of [`check_permission`].
///
/// Identical outcome; the only difference is that the target resource is
/// described by borrowed `&str`s, so a superuser (or any caller that will be
/// allowed without consulting grants) never pays for the owned [`Resource`]
/// allocation. A denied non-superuser still builds it, once, for the error.
pub fn check_permission_borrowed(
    snap: &SchemaSnapshot,
    auth: &AuthContext,
    perm: Permission,
    resource: BorrowedResource<'_>,
) -> crate::Result<()> {
    if auth.is_superuser {
        return Ok(());
    }
    check_permission(snap, auth, perm, &resource.to_owned_resource())
}

/// Recursively check grants for `role_name`, walking up the role hierarchy.
fn has_permission_recursive(
    snap: &SchemaSnapshot,
    role_name: &str,
    perm: Permission,
    resource: &Resource,
    visited: &mut HashSet<String>,
) -> bool {
    if !visited.insert(role_name.to_string()) {
        return false; // Cycle detected
    }

    // Check direct grants
    if let Some(grants) = snap.grants.get(role_name) {
        for grant in grants {
            if grant.permissions.contains(&perm) && resource_matches(&grant.resource, resource) {
                return true;
            }
        }
    }

    // Check inherited grants via member_of
    if let Some(role) = snap.roles.get(role_name) {
        for parent in &role.member_of {
            if has_permission_recursive(snap, parent, perm, resource, visited) {
                return true;
            }
        }
    }

    false
}

/// Returns true if `grant_resource` covers `target_resource`.
///
/// Resource hierarchy: `AllKeyspaces` > `Keyspace` > `Table`,
/// `AllRoles` > `Role`.
fn resource_matches(grant_resource: &Resource, target_resource: &Resource) -> bool {
    match (grant_resource, target_resource) {
        (Resource::AllKeyspaces, Resource::AllKeyspaces) => true,
        (Resource::AllKeyspaces, Resource::Keyspace(_)) => true,
        (Resource::AllKeyspaces, Resource::Table(_, _)) => true,
        (Resource::Keyspace(g), Resource::Keyspace(t)) => g == t,
        (Resource::Keyspace(g), Resource::Table(ks, _)) => g == ks,
        (Resource::Table(gks, gt), Resource::Table(tks, tt)) => gks == tks && gt == tt,
        (Resource::AllRoles, Resource::AllRoles) => true,
        (Resource::AllRoles, Resource::Role(_)) => true,
        (Resource::Role(g), Resource::Role(t)) => g == t,
        _ => grant_resource == target_resource,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permission_variants_are_distinct() {
        let perms = [
            Permission::Create,
            Permission::Alter,
            Permission::Drop,
            Permission::Select,
            Permission::Modify,
            Permission::Authorize,
            Permission::Describe,
            Permission::Execute,
            Permission::Backup,
        ];

        let set: HashSet<Permission> = perms.iter().copied().collect();
        assert_eq!(set.len(), 9, "all permission variants must be distinct");
    }

    #[test]
    fn resource_table_includes_keyspace() {
        let resource = Resource::Table("my_ks".to_string(), "my_table".to_string());
        match &resource {
            Resource::Table(ks, tbl) => {
                assert_eq!(ks, "my_ks");
                assert_eq!(tbl, "my_table");
            }
            _ => panic!("expected Resource::Table"),
        }
    }

    #[test]
    fn grant_entry_serde_roundtrip() {
        let entry = GrantEntry {
            role: "analyst".to_string(),
            resource: Resource::Table("analytics".to_string(), "events".to_string()),
            permissions: [Permission::Select, Permission::Describe]
                .into_iter()
                .collect(),
        };

        let json = serde_json::to_string(&entry).expect("serialize");
        let deserialized: GrantEntry = serde_json::from_str(&json).expect("deserialize");

        assert_eq!(deserialized.role, "analyst");
        assert_eq!(
            deserialized.resource,
            Resource::Table("analytics".to_string(), "events".to_string())
        );
        assert!(deserialized.permissions.contains(&Permission::Select));
        assert!(deserialized.permissions.contains(&Permission::Describe));
        assert_eq!(deserialized.permissions.len(), 2);
    }

    #[test]
    fn resource_display_for_error_messages() {
        assert_eq!(Resource::AllKeyspaces.to_string(), "ALL KEYSPACES");
        assert_eq!(
            Resource::Keyspace("my_ks".to_string()).to_string(),
            "keyspace my_ks"
        );
        assert_eq!(
            Resource::Table("ks".to_string(), "tbl".to_string()).to_string(),
            "table ks.tbl"
        );
        assert_eq!(Resource::AllRoles.to_string(), "ALL ROLES");
        assert_eq!(
            Resource::Role("admin".to_string()).to_string(),
            "role admin"
        );
        assert_eq!(
            Resource::AllFunctions("ks".to_string()).to_string(),
            "ALL FUNCTIONS IN KEYSPACE ks"
        );
        assert_eq!(
            Resource::Function(
                "ks".to_string(),
                "my_fn".to_string(),
                vec!["int".to_string(), "text".to_string()]
            )
            .to_string(),
            "function ks.my_fn(int, text)"
        );
    }

    #[test]
    fn permission_display() {
        assert_eq!(Permission::Create.to_string(), "CREATE");
        assert_eq!(Permission::Alter.to_string(), "ALTER");
        assert_eq!(Permission::Drop.to_string(), "DROP");
        assert_eq!(Permission::Select.to_string(), "SELECT");
        assert_eq!(Permission::Modify.to_string(), "MODIFY");
        assert_eq!(Permission::Authorize.to_string(), "AUTHORIZE");
        assert_eq!(Permission::Describe.to_string(), "DESCRIBE");
        assert_eq!(Permission::Execute.to_string(), "EXECUTE");
        assert_eq!(Permission::Backup.to_string(), "BACKUP");
    }

    // ---- Task 19: Permission checking tests ----

    use crate::auth::role::{AuthContext, RoleMetadata};
    use crate::registry::SchemaSnapshot;

    fn superuser_ctx() -> AuthContext {
        AuthContext {
            role: "admin".to_string(),
            is_superuser: true,
            must_change_password: false,
        }
    }

    fn normal_ctx(role: &str) -> AuthContext {
        AuthContext {
            role: role.to_string(),
            is_superuser: false,
            must_change_password: false,
        }
    }

    fn snap_with_grant(
        role_name: &str,
        resource: Resource,
        perms: Vec<Permission>,
    ) -> SchemaSnapshot {
        let mut snap = SchemaSnapshot::new();
        snap.roles.insert(
            role_name.to_string(),
            RoleMetadata {
                name: role_name.to_string(),
                is_superuser: false,
                can_login: true,
                salted_hash: None,
                member_of: HashSet::new(),
                scram: None,
            },
        );
        snap.grants.insert(
            role_name.to_string(),
            vec![GrantEntry {
                role: role_name.to_string(),
                resource,
                permissions: perms.into_iter().collect(),
            }],
        );
        snap
    }

    #[test]
    fn superuser_bypasses_all_checks() {
        let snap = SchemaSnapshot::new(); // no grants at all
        let auth = superuser_ctx();
        let result = check_permission(
            &snap,
            &auth,
            Permission::Drop,
            &Resource::Table("ks".into(), "tbl".into()),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn no_grant_means_denied() {
        let snap = SchemaSnapshot::new();
        let auth = normal_ctx("app_user");
        let result = check_permission(
            &snap,
            &auth,
            Permission::Select,
            &Resource::Table("ks".into(), "tbl".into()),
        );
        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err().kind(),
            crate::error::SchemaErrorKind::PermissionDenied { .. }
        ));
    }

    #[test]
    fn direct_grant_allows_access() {
        let snap = snap_with_grant(
            "reader",
            Resource::Table("analytics".into(), "events".into()),
            vec![Permission::Select],
        );
        let auth = normal_ctx("reader");
        let result = check_permission(
            &snap,
            &auth,
            Permission::Select,
            &Resource::Table("analytics".into(), "events".into()),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn table_inherits_keyspace_grant() {
        let snap = snap_with_grant(
            "ks_reader",
            Resource::Keyspace("my_ks".into()),
            vec![Permission::Select],
        );
        let auth = normal_ctx("ks_reader");
        // Check permission on a specific table in that keyspace
        let result = check_permission(
            &snap,
            &auth,
            Permission::Select,
            &Resource::Table("my_ks".into(), "users".into()),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn role_hierarchy_grants_inherited() {
        let mut snap = SchemaSnapshot::new();

        // Parent role "data_team" has SELECT on a keyspace
        snap.roles.insert(
            "data_team".to_string(),
            RoleMetadata {
                name: "data_team".to_string(),
                is_superuser: false,
                can_login: false,
                salted_hash: None,
                member_of: HashSet::new(),
                scram: None,
            },
        );
        snap.grants.insert(
            "data_team".to_string(),
            vec![GrantEntry {
                role: "data_team".to_string(),
                resource: Resource::Keyspace("analytics".into()),
                permissions: [Permission::Select].into_iter().collect(),
            }],
        );

        // Child role "alice" is a member of "data_team"
        snap.roles.insert(
            "alice".to_string(),
            RoleMetadata {
                name: "alice".to_string(),
                is_superuser: false,
                can_login: true,
                salted_hash: None,
                member_of: ["data_team".to_string()].into_iter().collect(),
                scram: None,
            },
        );

        let auth = normal_ctx("alice");
        let result = check_permission(
            &snap,
            &auth,
            Permission::Select,
            &Resource::Table("analytics".into(), "events".into()),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn cycle_detection_prevents_infinite_loop() {
        let mut snap = SchemaSnapshot::new();

        // role_a is member_of role_b, role_b is member_of role_a
        snap.roles.insert(
            "role_a".to_string(),
            RoleMetadata {
                name: "role_a".to_string(),
                is_superuser: false,
                can_login: true,
                salted_hash: None,
                member_of: ["role_b".to_string()].into_iter().collect(),
                scram: None,
            },
        );
        snap.roles.insert(
            "role_b".to_string(),
            RoleMetadata {
                name: "role_b".to_string(),
                is_superuser: false,
                can_login: false,
                salted_hash: None,
                member_of: ["role_a".to_string()].into_iter().collect(),
                scram: None,
            },
        );

        let auth = normal_ctx("role_a");
        // Neither role has any grants, so this should be denied (not loop forever)
        let result = check_permission(
            &snap,
            &auth,
            Permission::Select,
            &Resource::Table("ks".into(), "tbl".into()),
        );
        assert!(result.is_err());
    }

    #[test]
    fn all_keyspaces_grant_covers_table() {
        let snap = snap_with_grant(
            "global_reader",
            Resource::AllKeyspaces,
            vec![Permission::Select],
        );
        let auth = normal_ctx("global_reader");
        let result = check_permission(
            &snap,
            &auth,
            Permission::Select,
            &Resource::Table("any_ks".into(), "any_table".into()),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn backup_permission_display() {
        assert_eq!(format!("{}", Permission::Backup), "BACKUP");
    }

    #[test]
    fn backup_permission_serde_roundtrip() {
        let perm = Permission::Backup;
        let json = serde_json::to_string(&perm).unwrap();
        let deserialized: Permission = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized, perm);
    }
}

// ── Warn-mode soak accounting ───────────────────────────────────────────

/// Counter registry for would-be denials in warn mode, keyed by
/// `role|resource|perm`.
///
/// Lives here, beside the decision itself, because the warn/permit decision is
/// made inside `Schema::check_permission` — not in the CQL front-end that used
/// to hold this counter. A counter living anywhere other than where the
/// decision is made reports zero for exactly the denials an operator turned the
/// soak on to find, which is the failure this relocation fixes.
fn warn_counters() -> &'static std::sync::Mutex<std::collections::HashMap<String, u64>> {
    static C: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, u64>>> =
        std::sync::OnceLock::new();
    C.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Bump the warn-mode denial counter for a (role, resource, perm) triple.
///
/// Returns the new total for that triple. Public so the CQL router's
/// observability surface can report the same numbers the log lines carry.
pub fn record_warn_denial(role: &str, resource: &Resource, perm: Permission) -> u64 {
    // `Resource` and `Permission` already have human-friendly Display impls —
    // reuse them so counter keys, log lines and API fields agree.
    let key = format!("{role}|{resource}|{perm}");
    let mut counters = warn_counters().lock().unwrap();
    let cell = counters.entry(key).or_insert(0);
    *cell += 1;
    *cell
}

/// Read-only snapshot of the warn-mode denial counters.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct WarnDenialSnapshot {
    /// Total number of would-be denials, across all roles and resources.
    pub total: u64,
    /// `role -> count`.
    pub by_role: std::collections::BTreeMap<String, u64>,
    /// `resource -> count` (Display form, e.g. `table ks.tbl`).
    pub by_resource: std::collections::BTreeMap<String, u64>,
}

/// Take a snapshot of the current counter state.
///
/// The counters are additive, so a concurrent bump can only make the snapshot
/// slightly stale, never inconsistent. Matches the semantics of the other
/// `/api/observability/*` endpoints.
pub fn warn_denial_stats() -> WarnDenialSnapshot {
    let mut snap = WarnDenialSnapshot::default();
    for (key, count) in warn_counters().lock().unwrap().iter() {
        snap.total = snap.total.saturating_add(*count);
        // key format: `role|resource|perm`.
        let mut parts = key.splitn(3, '|');
        let role = parts.next().unwrap_or("").to_string();
        let resource = parts.next().unwrap_or("").to_string();
        *snap.by_role.entry(role).or_insert(0) += *count;
        *snap.by_resource.entry(resource).or_insert(0) += *count;
    }
    snap
}

/// Test-only: clear all counters. Exposed via a `__`-prefixed name so callers
/// know this is not part of the stable API.
#[doc(hidden)]
pub fn __clear_warn_denial_counters_for_tests() {
    warn_counters().lock().unwrap().clear();
}

/// [`check_permission_borrowed`] with the rollout's warn-mode soak applied.
///
/// The borrowed twin of [`check_permission_with_warn_mode`]; it exists so the
/// data-path checks (SELECT/INSERT/UPDATE/DELETE) report a permitted denial
/// through the SAME counter and log line as the DDL checks, without paying for
/// an owned [`Resource`] on the permitted path.
pub fn check_permission_borrowed_with_warn_mode(
    snap: &SchemaSnapshot,
    auth: &AuthContext,
    perm: Permission,
    resource: BorrowedResource<'_>,
    warn_mode: bool,
) -> crate::Result<()> {
    match check_permission_borrowed(snap, auth, perm, resource) {
        Ok(()) => Ok(()),
        Err(denied) if warn_mode => {
            report_warn_denial(auth, perm, &resource.to_owned_resource(), &denied);
            Ok(())
        }
        Err(denied) => Err(denied),
    }
}
