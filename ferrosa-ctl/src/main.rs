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

//! `ferrosa-ctl` — administration and observability CLI for Ferrosa.
//!
//! Connects to a running Ferrosa node via the CQL native protocol and issues
//! SELECT queries against `system_observability.*` virtual tables.
//!
//! # Usage
//!
//! ```text
//! ferrosa-ctl [--host 127.0.0.1:9042] <SUBCOMMAND>
//!
//! Subcommands:
//!   status       Node health summary
//!   connections  Active CQL connections
//!   queries      Currently running queries
//!   storage      Storage engine statistics
//!   topology     Ring topology / token assignments
//!   peers        Peer node list
//!   monitor      Interactive TUI dashboard (T24)
//!   snapshot     Manage node snapshots (create / list / delete)
//!   restore      Restore from a snapshot, optionally to a point in time
//! ```

use std::net::SocketAddr;
use std::process;

use clap::{Parser, Subcommand};

mod auth;
mod commands;
mod control;
mod credentials;
mod tui;

/// Administration and observability CLI for Ferrosa.
#[derive(Debug, Parser)]
#[command(
    name = "ferrosa-ctl",
    version,
    about = "Ferrosa node administration and observability"
)]
struct Cli {
    /// Address of the Ferrosa CQL endpoint.
    #[arg(long, default_value = "127.0.0.1:9042")]
    host: String,

    /// Port of the Ferrosa web admin API.
    #[arg(long, default_value_t = 9090)]
    web_port: u16,

    /// HTTPS origin for add-node, cluster status, switchover and promote.
    #[arg(long, global = true)]
    admin_url: Option<String>,

    /// User to authenticate as, for CQL and the web admin API. Falls back to
    /// FERROSA_CTL_USERNAME. Required for add-node and pair control.
    #[arg(long, global = true)]
    username: Option<String>,

    /// Read the password from one line of standard input. Otherwise
    /// FERROSA_CTL_PASSWORD is used, else an interactive prompt.
    #[arg(long, global = true)]
    password_stdin: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum CompactionAction {
    /// Request cancellation; committed replacements still finish normally.
    Stop {
        #[arg(long, requires = "table")]
        keyspace: Option<String>,
        #[arg(long, requires = "keyspace")]
        table: Option<String>,
    },
}

/// Available subcommands.
#[derive(Debug, Subcommand)]
enum Commands {
    /// Show node status and a connection count summary.
    Status,

    /// List active CQL connections.
    Connections {
        /// Sort results by this column name.
        #[arg(long)]
        sort: Option<String>,
    },

    /// List currently running CQL queries.
    Queries {
        /// Show only the longest-running queries (sorted by elapsed time).
        #[arg(long)]
        long_running: bool,
    },

    /// Cancel current compactions on this node (future scheduling stays enabled).
    Compaction {
        #[command(subcommand)]
        action: CompactionAction,
    },

    /// Show storage engine statistics.
    Storage,

    /// Show ring topology and token assignments.
    Topology,

    /// List peer nodes.
    Peers,

    /// Launch the interactive TUI dashboard (T24).
    Monitor {
        /// Panel to display (e.g. "connections", "storage").
        #[arg(long)]
        panel: Option<String>,
    },

    /// Approve a joining node and print its host UUID. Omit the ID for a fresh node.
    AddNode {
        /// An existing host ID. Never reassign an initialized node.
        host_id: Option<String>,
    },

    /// Decommission a node from the cluster.
    Decommission {
        /// Host ID of the node to decommission (defaults to the local node).
        host_id: Option<String>,
    },

    /// Show token ring distribution.
    Ring,

    /// Rebalance token distribution across the cluster.
    Rebalance,

    /// Run anti-entropy repair on a table — reconciles divergent replica
    /// content by exchanging Merkle trees with each peer and streaming
    /// the diverging partitions in the newer direction.
    Repair {
        /// Keyspace name (e.g. `agent_memory`).
        #[arg(long)]
        keyspace: String,
        /// Table name (e.g. `entity_store`).
        #[arg(long)]
        table: String,
        /// Replication factor. Defaults to 3.
        #[arg(long, default_value = "3")]
        rf: usize,
    },

    /// Manage node snapshots (create, list, delete).
    Snapshot {
        #[command(subcommand)]
        action: SnapshotAction,
    },

    /// Manage role authentication (set passwords, etc.).
    Auth {
        #[command(subcommand)]
        action: AuthAction,
    },

    /// Raft administration commands (ADR-012, W1.11, ADR-015).
    Raft {
        #[command(subcommand)]
        action: RaftAction,
    },

    /// Cluster operations — multi-DC bootstrap, etc. (ADR-015).
    Cluster {
        #[command(subcommand)]
        action: ClusterAction,
    },

    /// Schema agreement across the cluster's nodes.
    ///
    /// A node whose schema is stale cannot take part in schema agreement, so
    /// every fresh CQL session that issues a statement needing agreement -- even
    /// a satisfied `IF NOT EXISTS` -- waits and then times out. Membership and
    /// voter counts cannot see this condition; only the schema versions can.
    Schema {
        #[command(subcommand)]
        action: SchemaAction,
    },

    /// Restore from a snapshot, optionally to a point in time.
    Restore {
        /// Name of the snapshot to restore from.
        snapshot_name: String,

        /// Restore to this point in time (RFC 3339 timestamp, e.g. 2026-03-18T12:00:00Z).
        #[arg(long)]
        point_in_time: Option<String>,

        /// Skip confirmation prompt and proceed even if data will be overwritten.
        #[arg(long)]
        force: bool,
    },

    /// Secondary index build state, and repair for the ones that need it.
    Index {
        #[command(subcommand)]
        action: IndexAction,
    },

    /// Offline SSTable analysis and recovery (operates on a data directory; no
    /// live node connection required).
    Sstable {
        #[command(subcommand)]
        action: SstableAction,
    },

    /// Commit-log recovery (operates on a data directory; no live node
    /// connection required).
    Commitlog {
        #[command(subcommand)]
        action: CommitlogAction,
    },
}

/// Commit-log recovery sub-actions (offline, filesystem-only).
#[derive(Debug, Subcommand)]
enum CommitlogAction {
    /// Inspect the commit-log mutations startup replay set aside because no
    /// table schema was available (`<data dir>/commitlog-unreplayed/`), and
    /// replay them. Those rows are durable but invisible to reads, and `/readyz`
    /// reports the node as not ready until they are applied. A node re-ingests
    /// them itself once the table's schema registers. Dry-run by default — pass
    /// `--apply`, with the node STOPPED, to replay the frames whose table schema
    /// is known locally and drop them from the file.
    SetAside {
        /// The node's data directory (the one that holds `commitlog-unreplayed/`).
        dir: std::path::PathBuf,

        /// Actually replay. Without this flag the command only reports counts.
        /// The node MUST be stopped before applying.
        #[arg(long)]
        apply: bool,

        /// Emit machine-readable JSON instead of a table.
        #[arg(long)]
        json: bool,
    },
}

/// Index sub-actions. These ask ONE node: an index can be built on this
/// replica and failed on another, so the answers name the node they came from.
#[derive(Debug, Subcommand)]
enum IndexAction {
    /// Show every index this node has, and whether reads through it are
    /// complete. Reads `system_observability.secondary_indexes`.
    List {
        /// Show only indexes that cannot answer in full.
        #[arg(long)]
        problems: bool,
    },

    /// Rebuild one index's sidecars on this node, so reads through it are
    /// complete again. Exits non-zero if the rebuild does not cover every
    /// SSTable — a partial repair is not a success.
    Rebuild {
        /// Keyspace holding the table.
        keyspace: String,
        /// Table the index is on.
        table: String,
        /// Index to rebuild.
        index: String,
    },
}

/// SSTable analysis / recovery sub-actions (offline, filesystem-only).
#[derive(Debug, Subcommand)]
enum SstableAction {
    /// Classify every generation in a table directory (OK vs CORRUPT) using the
    /// engine's own startup smoke test — the exact check the self-heal detector
    /// runs to decide what to quarantine.
    Scan {
        /// Path to a table's SSTable directory
        /// (e.g. `/var/lib/ferrosa/sstables/agent_memory.entity_store`).
        dir: std::path::PathBuf,

        /// Also scan the `quarantine/` subdirectory.
        #[arg(long)]
        include_quarantine: bool,

        /// Emit machine-readable JSON instead of a table.
        #[arg(long)]
        json: bool,
    },

    /// Deep single-generation report: component sizes, partition counts,
    /// Data.db extent, timestamps, and a likely-corruption-class hint. Searches
    /// the table dir then its `quarantine/` subdir.
    Inspect {
        /// Path to a table's SSTable directory.
        dir: std::path::PathBuf,

        /// Generation number to inspect.
        gen: u64,

        /// Emit machine-readable JSON instead of text.
        #[arg(long)]
        json: bool,
    },

    /// Move every CORRUPT live generation into the `quarantine/` subdir so the
    /// engine stops re-detecting and re-pulling them every self-heal cycle.
    /// Healthy generations are never touched; files are moved, never deleted.
    /// Dry-run by default — pass `--apply` (with the node STOPPED) to act.
    Quarantine {
        /// Path to a table's SSTable directory.
        dir: std::path::PathBuf,

        /// Actually move the files. Without this flag the command only prints
        /// the plan. The node MUST be stopped before applying.
        #[arg(long)]
        apply: bool,

        /// Emit machine-readable JSON instead of a table.
        #[arg(long)]
        json: bool,
    },

    /// Measure how many rows are recoverable from each generation using the
    /// resilient salvage reader (recovers a partition's header + leading rows
    /// even when a later row fails to decode). Pure read — recovers nothing to
    /// disk; reports the yield so you can decide whether salvage is worthwhile.
    Salvage {
        /// Path to a table's SSTable directory.
        dir: std::path::PathBuf,

        /// Also measure generations in the `quarantine/` subdirectory.
        #[arg(long)]
        include_quarantine: bool,

        /// Emit machine-readable JSON instead of a table.
        #[arg(long)]
        json: bool,
    },

    /// Print every row whose partition key, clustering or a cell value contains
    /// a byte pattern, with each cell's column, type, value and timestamps as
    /// the generation's own header names them. Pure read; streams one
    /// partition at a time.
    Find {
        /// Path to a table's SSTable directory.
        dir: std::path::PathBuf,

        /// Bytes to search for, as hex. `-`, `:` and spaces are ignored, so a
        /// UUID can be pasted as is.
        hex: String,

        /// Also search generations in the `quarantine/` subdirectory.
        #[arg(long)]
        include_quarantine: bool,

        /// Emit machine-readable JSON instead of text.
        #[arg(long)]
        json: bool,
    },

    /// Salvage rows from this table's CORRUPT generations and re-insert them
    /// through the live cluster (`--host`) via the fixed write path (proper RF
    /// replication, original timestamps preserved). Dry-run by default — pass
    /// `--apply` to write. Connects to the node at the global `--host`.
    Reingest {
        /// Path to a table's SSTable directory (named `<keyspace>.<table>`).
        dir: std::path::PathBuf,

        /// CQL role to authenticate as.
        #[arg(long, default_value = "ferrosa_admin")]
        user: String,

        /// Environment variable holding the CQL password. If unset, the seed
        /// default password is tried.
        #[arg(long)]
        password_env: Option<String>,

        /// Actually execute the INSERTs. Without this, only the plan is printed.
        #[arg(long)]
        apply: bool,

        /// Also salvage generations from the `quarantine/` subdirectory.
        #[arg(long)]
        include_quarantine: bool,

        /// Cap the number of rows re-ingested (for a controlled first run /
        /// correctness check before a full recovery).
        #[arg(long)]
        limit: Option<u64>,
    },

    /// Delete CORRUPT generations' objects from the object store (S3/MinIO) so a
    /// cold restart cannot re-download and re-detect them. Reuses the engine's
    /// `FERROSA_S3_*` env config. Dry-run by default — pass `--apply` to delete.
    S3Clean {
        /// Path to a table's SSTable directory (named `<keyspace>.<table>`).
        dir: std::path::PathBuf,

        /// Actually delete the objects. Without this, only the plan is printed.
        #[arg(long)]
        apply: bool,
    },

    /// Mark generations an older ferrosa evicted without recording it, so the
    /// next start restores them from S3. Evidence is the node's log: each
    /// `evicted uploaded local SSTable from cache` line names one. Replaces the
    /// unsupported `scripts/recover-evicted-sstables.py`. Dry-run by default;
    /// refuses a data dir whose node is running (it probes the sled lock under
    /// `<data-dir>/raft`). Never overwrites an existing marker.
    MarkEvicted {
        /// The node's data directory (holds `sstables/` and `raft/`).
        #[arg(long)]
        data_dir: std::path::PathBuf,

        /// The node's stdout/stderr log recording the evictions.
        #[arg(long)]
        log: std::path::PathBuf,

        /// Scan only the last N MiB of the log (0 = all).
        #[arg(long, default_value_t = 0)]
        tail_mb: u64,

        /// Write the markers. Without this, only the plan is printed. The node
        /// MUST be stopped.
        #[arg(long)]
        apply: bool,

        /// With --apply, proceed although no lock file exists to prove the
        /// node is stopped (single-node dirs without a raft directory).
        #[arg(long)]
        assume_stopped: bool,
    },

    /// Move aside eviction markers an old evictor wrote for generations
    /// compaction had already retired (ST-114): unlisted in the manifest, no
    /// object left, and a newer listed generation in the table. Any other
    /// unresolvable marker blocks the run. Markers are moved to
    /// `<table>/quarantine/orphan-markers/`, never deleted. Reads the node's
    /// manifest and objects through the engine's `FERROSA_S3_*` env config.
    /// Dry-run by default; refuses a running node.
    ReconcileEvicted {
        /// The node's data directory (holds `sstables/` and `raft/`).
        #[arg(long)]
        data_dir: std::path::PathBuf,

        /// Move the retired markers. Without this, only the plan is printed.
        /// The node MUST be stopped.
        #[arg(long)]
        apply: bool,

        /// With --apply, proceed although no lock file exists to prove the
        /// node is stopped.
        #[arg(long)]
        assume_stopped: bool,
    },
}

/// Raft administration sub-actions.
///
/// Unifies the W1.11 "reset" command with the ADR-012 "transfer-leader"
/// command. Both share the same Raft-engine entry point, so they live
/// under one subcommand to avoid clap's "multiple variants with the
/// same name" error.
#[derive(Debug, Subcommand)]
enum RaftAction {
    /// Wipe a node's persisted Raft state (log + meta trees) so it
    /// rejoins the cluster as a fresh learner. The node must be stopped
    /// before running this — sled holds an exclusive flock(2) on the
    /// data directory.
    ///
    /// Use case: recovery from the disruptor-partition runaway-term
    /// failure mode (specs/in-process/bug-raft-stale-candidate-runaway-
    /// term-no-prevote.md). The leader's InstallSnapshot / AppendEntries
    /// will replay committed history onto the reset node.
    Reset {
        /// Path to the node's Raft data directory (e.g. `/var/lib/ferrosa/raft`).
        #[arg(long)]
        data_dir: std::path::PathBuf,

        /// Print what would be cleared without actually clearing.
        #[arg(long)]
        dry_run: bool,
    },

    /// Offline scan of a stopped node's raft log: decode every persisted
    /// entry with this build and report what is readable, where format
    /// drift starts, and the persisted vote/committed/purge markers.
    ///
    /// Recovery path for "raft log entry N is unreadable" startup fatals
    /// (specs/implemented/bug-raft-log-bincode-format-instability.md).
    /// The node must be stopped — sled holds an exclusive lock.
    LogInspect {
        /// Path to the node's Raft data directory (e.g. `/var/lib/ferrosa/raft`).
        #[arg(long)]
        data_dir: std::path::PathBuf,

        /// Emit machine-readable JSON instead of text.
        #[arg(long)]
        json: bool,
    },

    /// Offline removal of all raft log entries with index >= --from on a
    /// stopped node, clamping the committed marker to the surviving log
    /// (or the snapshot-covered purge point if the log empties).
    ///
    /// DESTRUCTIVE: committed metadata ops at and beyond --from are
    /// discarded. Use after `raft log-inspect` reports an unreadable tail;
    /// run on every node whose log carries the same damage, then restart.
    /// Requires --yes (or use --dry-run to preview).
    LogTruncate {
        /// Path to the node's Raft data directory (e.g. `/var/lib/ferrosa/raft`).
        #[arg(long)]
        data_dir: std::path::PathBuf,

        /// First log index to remove (everything at and above is dropped).
        /// Use the first-undecodable index from `raft log-inspect`.
        #[arg(long)]
        from: u64,

        /// Report what would be removed without mutating the store.
        #[arg(long)]
        dry_run: bool,

        /// Confirm the destructive truncation.
        #[arg(long)]
        yes: bool,
    },

    /// Transfer Raft leadership to a target node (Ongaro §3.10).
    ///
    /// Useful for graceful drains during DC-aware operations and for
    /// multi-DC failover. Calls `raft.trigger().transfer_to(target)` on the
    /// current leader; the target becomes leader within `election_timeout × 2`
    /// or the command returns `TransferError::Timeout`.
    ///
    /// **Status**: this subcommand is wired but the underlying
    /// `transfer_to` API is not yet implemented in the openraft fork. See
    /// `specs/in-process/sprint-03-openraft-patches.md` (W3.9). Until the
    /// engine work lands, the command emits a clear "not yet implemented"
    /// diagnostic.
    TransferLeader {
        /// Host ID of the target node (must currently be a Raft voter).
        #[arg(long = "to")]
        to: String,
    },
}

/// Auth sub-actions.
#[derive(Debug, Subcommand)]
enum AuthAction {
    /// Set the password for an existing role via CQL `ALTER ROLE`.
    ///
    /// The new password is read interactively from the terminal (no echo).
    /// The CLI authenticates as `--admin-user` using `--admin-password-env`
    /// (or a prompt if unset), then issues
    /// `ALTER ROLE "<user>" WITH PASSWORD = '<new>'`. The server hashes
    /// the cleartext via its own `PasswordHasher`. No password material
    /// is written to disk by this command.
    ///
    /// # Password policy
    ///
    /// - non-empty
    /// - at least 8 characters
    SetPassword {
        /// Role whose password to change. Defaults to the seed admin.
        #[arg(long, default_value = "ferrosa_admin")]
        user: String,

        /// Role used for the admin connection. Defaults to the seed admin.
        #[arg(long, default_value = "ferrosa_admin")]
        admin_user: String,

        /// Environment variable holding the admin password. If unset, the
        /// CLI tries the seed default first; on auth failure, prompts.
        #[arg(long)]
        admin_password_env: Option<String>,

        /// Use TLS for the CQL connection (currently a no-op placeholder;
        /// `CqlClient` does not yet support TLS). Errors out if requested.
        #[arg(long)]
        ssl: bool,

        /// Skip the SUPERUSER warning.
        #[arg(long)]
        force: bool,

        /// Skip the second-prompt confirmation (for scripting).
        #[arg(long)]
        no_confirm: bool,
    },
}

/// Cluster sub-actions (ADR-015).
#[derive(Debug, Subcommand)]
enum ClusterAction {
    /// Show authenticated cluster mode, pair role and host ID.
    Status,
    /// Transfer primary authority to the caught-up follower.
    Switchover,
    /// Promote the survivor only after fencing the failed primary.
    Promote {
        /// Confirm that the former primary cannot accept writes.
        #[arg(long, required = true)]
        primary_fenced: bool,
    },
    /// Bootstrap a new per-DC Raft group (W6.7, ADR-015).
    ///
    /// Creates a fresh Raft group identified by `RaftGroupId::for_dc(<dc>)`
    /// with the listed seed nodes as the initial voter set. Existing DC
    /// groups continue running unchanged. Useful for adding a third DC
    /// after initial cluster bring-up, or rebuilding a per-DC group
    /// after a catastrophic failure.
    ///
    /// **Status**: in-process scaffolding (Sprint 6). The HTTP wire-up
    /// to the running node lands alongside the multi-DC formation
    /// rollout in Sprint 7. Until then, the command computes the
    /// derived `RaftGroupId` and prints it so operators can verify
    /// the per-DC namespace before they pull the trigger.
    BootstrapDc {
        /// DC name. Must match the `FERROSA_DATA_CENTER` env on the
        /// seed nodes.
        #[arg(long = "dc")]
        dc: String,

        /// Comma-separated list of seed addresses, e.g.
        /// `node3a:7000,node3b:7000,node3c:7000`.
        #[arg(long = "seeds", value_delimiter = ',')]
        seeds: Vec<String>,
    },

    /// W8.5 — Add a long-lived learner replica to the cluster (ADR-014).
    ///
    /// The learner receives `AppendEntries` and applies log entries but
    /// does not vote. With `--owns-tokens=true` (the default) it
    /// participates in the ring as a read replica; with
    /// `--owns-tokens=false` it is a state-machine-only follower
    /// (analytics / future witness role).
    AddLearner {
        /// Host ID (UUID) of the new learner.
        host_id: String,
        /// Internode address `<host>:<port>` for the learner.
        addr: String,
        /// Whether the learner owns ring tokens (default: true).
        #[arg(long = "owns-tokens", default_value_t = true)]
        owns_tokens: bool,
    },

    /// W8.5 — Promote a learner to a voter (ADR-014).
    PromoteToVoter {
        /// Host ID of the learner to promote.
        host_id: String,
    },

    /// Take this node OUT of a Raft cluster and back into pair mode.
    ///
    /// The deliberate operator action the node's warning log refers to. The
    /// automatic lifecycle never does this: a multi-node Raft cluster does not
    /// revert to a pair on its own, because a pair replicates point-to-point
    /// and accepts writes a quorum would have refused while the rest of the
    /// cluster keeps committing through Raft. Friction is the point: first
    /// take a node down, so every member other than this node and the named
    /// peer is down, then run this naming the (connected) peer. The node stops
    /// its Raft group and installs the pair path; any shortcut is refused.
    /// The member taken down must stay down.
    DowngradeToPair {
        /// Host id of the peer to pair with.
        peer: String,
    },

    /// W8.5 — Demote a voter to a learner (ADR-014).
    ///
    /// If the target is the current Raft leader, leadership is
    /// transferred first (W4.14 self-transfer pattern).
    DemoteToLearner {
        /// Host ID of the voter to demote.
        host_id: String,
    },
}

/// Schema sub-actions.
#[derive(Debug, Subcommand)]
enum SchemaAction {
    /// Compare the schema version every node holds and report any divergence.
    ///
    /// Exits non-zero when the nodes disagree, so it can gate a rollout: a node
    /// left stale by a restart makes every fresh session's schema-agreement wait
    /// time out, and the cluster still reports a healthy voter count while it is
    /// in that state -- so voter counts cannot gate it.
    Check {
        /// Comma-separated admin endpoints to compare, e.g.
        /// `10.0.0.1:9090,10.0.0.2:9090,10.0.0.3:9090`. Each must be reachable.
        #[arg(long = "nodes", value_delimiter = ',')]
        nodes: Vec<String>,
    },
}

/// Snapshot sub-actions.
#[derive(Debug, Subcommand)]
enum SnapshotAction {
    /// Create a new snapshot.
    Create {
        /// Name for the new snapshot.
        name: String,

        /// Time-to-live in hours before the snapshot is automatically removed.
        #[arg(long)]
        ttl_hours: Option<u64>,
    },

    /// List existing snapshots.
    List,

    /// Delete a snapshot.
    Delete {
        /// Name of the snapshot to delete.
        name: String,
    },
}

/// Unified error type used by `main` so all match arms have the same type.
type MainError = Box<dyn std::error::Error + Send + Sync>;

#[tokio::main]
async fn main() {
    let cli = Cli::parse();

    // Resolve the host argument to a SocketAddr (used for CQL commands).
    let addr: SocketAddr = cli.host.parse().unwrap_or_else(|e| {
        eprintln!("error: invalid host address '{}': {e}", cli.host);
        process::exit(1);
    });

    // Extract just the IP/hostname for HTTP web-API commands.
    let web_host = addr.ip().to_string();
    let web_port = cli.web_port;

    // One credential source for every CQL and web call (see credentials.rs).
    let credentials =
        credentials::resolve_from_process(cli.username.as_deref(), cli.password_stdin)
            .unwrap_or_else(|e| {
                eprintln!("error: {e}");
                process::exit(1);
            });
    let creds = credentials.as_ref();

    if cli.admin_url.is_some()
        && !matches!(
            &cli.command,
            Commands::AddNode { .. }
                | Commands::Cluster {
                    action: ClusterAction::Status
                        | ClusterAction::Switchover
                        | ClusterAction::Promote { .. }
                }
        )
    {
        eprintln!("error: --admin-url applies to add-node, cluster status, cluster switchover and cluster promote");
        process::exit(1);
    }
    let control = |action| control::run(addr, web_port, cli.admin_url.as_deref(), creds, action);
    let result: Result<(), MainError> = match cli.command {
        Commands::Status => commands::run_status(addr, creds).await.map_err(Into::into),
        Commands::Connections { sort } => commands::run_connections(addr, sort.as_deref(), creds)
            .await
            .map_err(Into::into),
        Commands::Queries { long_running } => commands::run_queries(addr, long_running, creds)
            .await
            .map_err(Into::into),
        Commands::Compaction {
            action: CompactionAction::Stop { keyspace, table },
        } => {
            commands::compaction::stop(addr, web_port, keyspace.as_deref(), table.as_deref(), creds)
                .await
        }
        Commands::Storage => commands::run_storage(addr, creds).await.map_err(Into::into),
        Commands::Topology => commands::run_topology(addr, creds)
            .await
            .map_err(Into::into),
        Commands::Peers => commands::run_peers(addr, creds).await.map_err(Into::into),
        Commands::Monitor { panel } => commands::run_monitor(addr, panel.as_deref(), creds)
            .await
            .map_err(Into::into),
        Commands::AddNode { host_id } => control(control::Action::Add(host_id)).await,
        Commands::Decommission { host_id } => {
            commands::decommission(&web_host, web_port, host_id.as_deref(), creds).await
        }
        Commands::Ring => commands::ring(&web_host, web_port, creds).await,
        Commands::Rebalance => commands::rebalance(&web_host, web_port, creds).await,
        Commands::Repair {
            keyspace,
            table,
            rf,
        } => commands::repair(&web_host, web_port, &keyspace, &table, rf, creds).await,
        Commands::Snapshot { action } => match action {
            SnapshotAction::Create { name, ttl_hours } => {
                commands::snapshot_create(&web_host, web_port, &name, ttl_hours, creds).await
            }
            SnapshotAction::List => commands::snapshot_list(&web_host, web_port, creds).await,
            SnapshotAction::Delete { name } => {
                commands::snapshot_delete(&web_host, web_port, &name, creds).await
            }
        },
        Commands::Auth { action } => match action {
            AuthAction::SetPassword {
                user,
                admin_user,
                admin_password_env,
                ssl,
                force,
                no_confirm,
            } => {
                if let Err(e) = commands::run_auth_set_password(
                    addr,
                    &user,
                    &admin_user,
                    admin_password_env.as_deref(),
                    ssl,
                    force,
                    no_confirm,
                )
                .await
                {
                    eprintln!("error: {}", e.message());
                    process::exit(e.exit_code());
                }
                Ok(())
            }
        },
        Commands::Raft { action } => match action {
            RaftAction::Reset { data_dir, dry_run } => commands::raft_reset(&data_dir, dry_run),
            RaftAction::LogInspect { data_dir, json } => {
                commands::raft_log_inspect(&data_dir, json)
            }
            RaftAction::LogTruncate {
                data_dir,
                from,
                dry_run,
                yes,
            } => commands::raft_log_truncate(&data_dir, from, dry_run, yes),
            RaftAction::TransferLeader { to } => {
                commands::raft_transfer_leader(&web_host, web_port, &to, creds).await
            }
        },
        Commands::Cluster { action } => match action {
            ClusterAction::Status => control(control::Action::Status).await,
            ClusterAction::Switchover => control(control::Action::Switchover).await,
            ClusterAction::Promote {
                primary_fenced: true,
            } => control(control::Action::Promote).await,
            ClusterAction::Promote {
                primary_fenced: false,
            } => Err("promotion requires --primary-fenced".into()),
            ClusterAction::BootstrapDc { dc, seeds } => commands::cluster_bootstrap_dc(&dc, &seeds),
            ClusterAction::AddLearner {
                host_id,
                addr,
                owns_tokens,
            } => {
                commands::cluster_add_learner(
                    &web_host,
                    web_port,
                    &host_id,
                    &addr,
                    owns_tokens,
                    creds,
                )
                .await
            }
            ClusterAction::PromoteToVoter { host_id } => {
                commands::cluster_promote_to_voter(&web_host, web_port, &host_id, creds).await
            }
            ClusterAction::DemoteToLearner { host_id } => {
                commands::cluster_demote_to_learner(&web_host, web_port, &host_id, creds).await
            }
            ClusterAction::DowngradeToPair { peer } => {
                commands::cluster_downgrade_to_pair(&web_host, web_port, &peer, creds).await
            }
        },
        Commands::Restore {
            snapshot_name,
            point_in_time,
            force,
        } => {
            commands::restore(
                &web_host,
                web_port,
                &snapshot_name,
                point_in_time.as_deref(),
                force,
                creds,
            )
            .await
        }
        Commands::Index { action } => match action {
            IndexAction::List { problems } => {
                commands::index::run_index_list(addr, problems, creds)
                    .await
                    .map_err(Into::into)
            }
            IndexAction::Rebuild {
                keyspace,
                table,
                index,
            } => {
                commands::index::run_index_rebuild(
                    &web_host, web_port, &keyspace, &table, &index, creds,
                )
                .await
            }
        },
        Commands::Commitlog { action } => match action {
            CommitlogAction::SetAside { dir, apply, json } => {
                commands::set_aside::run_set_aside(&dir, apply, json)
            }
        },
        Commands::Sstable { action } => match action {
            SstableAction::Scan {
                dir,
                include_quarantine,
                json,
            } => commands::sstable::sstable_scan(&dir, include_quarantine, json),
            SstableAction::Inspect { dir, gen, json } => {
                commands::sstable::sstable_inspect(&dir, gen, json)
            }
            SstableAction::Quarantine { dir, apply, json } => {
                commands::sstable::sstable_quarantine(&dir, apply, json)
            }
            SstableAction::Salvage {
                dir,
                include_quarantine,
                json,
            } => commands::sstable::sstable_salvage(&dir, include_quarantine, json),
            SstableAction::Find {
                dir,
                hex,
                include_quarantine,
                json,
            } => commands::sstable::sstable_find(&dir, &hex, include_quarantine, json),
            SstableAction::Reingest {
                dir,
                user,
                password_env,
                apply,
                include_quarantine,
                limit,
            } => {
                let password = password_env
                    .and_then(|v| std::env::var(v).ok())
                    .unwrap_or_else(|| "ferrosa_admin".to_string());
                commands::sstable::sstable_reingest(
                    &dir,
                    addr,
                    &user,
                    &password,
                    apply,
                    include_quarantine,
                    limit,
                )
                .await
            }
            SstableAction::S3Clean { dir, apply } => {
                commands::sstable::sstable_s3_clean(&dir, apply).await
            }
            SstableAction::MarkEvicted {
                data_dir,
                log,
                tail_mb,
                apply,
                assume_stopped,
            } => commands::evicted::sstable_mark_evicted(
                &data_dir,
                &log,
                tail_mb,
                apply,
                assume_stopped,
            ),
            SstableAction::ReconcileEvicted {
                data_dir,
                apply,
                assume_stopped,
            } => {
                commands::evicted::sstable_reconcile_evicted(&data_dir, apply, assume_stopped).await
            }
        },
        Commands::Schema { action } => match action {
            SchemaAction::Check { nodes } => commands::schema_check(&nodes, creds).await,
        },
    };

    if let Err(e) = result {
        eprintln!("error: {e}");
        process::exit(1);
    }
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    /// Verify the CLI definition itself is internally consistent.
    #[test]
    fn cli_definition_is_valid() {
        Cli::command().debug_assert();
    }

    /// `schema check` must be reachable and take its node list.
    ///
    /// This is the command an operator runs to answer "did a restart leave a node
    /// behind?". If it were unreachable or misparsed, the detection would exist in
    /// the library and be unusable in practice.
    #[test]
    fn parse_schema_check_takes_nodes_and_credentials() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "schema",
            "check",
            "--nodes",
            "10.0.0.1:9090,10.0.0.2:9090",
            "--username",
            "ferrosa_admin",
        ])
        .unwrap();
        assert_eq!(cli.username.as_deref(), Some("ferrosa_admin"));
        assert!(!cli.password_stdin);
        match cli.command {
            Commands::Schema {
                action: SchemaAction::Check { nodes },
            } => assert_eq!(nodes, vec!["10.0.0.1:9090", "10.0.0.2:9090"]),
            other => panic!("unexpected: {other:?}"),
        }
    }

    /// The credentials are global: accepted before or after the subcommand, and
    /// the same for every command (2026-11-06: only `compaction stop` and
    /// `schema check` took them, so `repair`, `ring` and `status` could not
    /// authenticate at all). `--password-stdin` without a username parses; the
    /// refusal happens in `credentials::resolve`, which also sees
    /// FERROSA_CTL_USERNAME.
    #[test]
    fn credentials_are_global_flags() {
        let before = Cli::try_parse_from([
            "ferrosa-ctl",
            "--username",
            "operator",
            "--password-stdin",
            "repair",
            "--keyspace",
            "ks",
            "--table",
            "t",
        ])
        .unwrap();
        assert_eq!(before.username.as_deref(), Some("operator"));
        assert!(before.password_stdin);
        let after = Cli::try_parse_from(["ferrosa-ctl", "ring", "--username", "operator"]).unwrap();
        assert_eq!(after.username.as_deref(), Some("operator"));
        assert!(Cli::try_parse_from(["ferrosa-ctl", "status", "--password-stdin"]).is_ok());
    }

    /// `cluster downgrade-to-pair` must be reachable from the CLI.
    ///
    /// The node's formation-timeout log tells operators to use this action, so a
    /// rename or a misplaced variant would make that message point at a command
    /// that does not exist. It takes the peer's host id: the node never picks a
    /// peer itself (P0-5), so the bare form must not parse.
    #[test]
    fn parse_cluster_downgrade_to_pair() {
        let cli =
            Cli::try_parse_from(["ferrosa-ctl", "cluster", "downgrade-to-pair", "peer-1"]).unwrap();
        match cli.command {
            Commands::Cluster {
                action: ClusterAction::DowngradeToPair { peer },
            } => assert_eq!(peer, "peer-1"),
            other => panic!("unexpected command: {other:?}"),
        }
        assert!(
            Cli::try_parse_from(["ferrosa-ctl", "cluster", "downgrade-to-pair"]).is_err(),
            "a downgrade that names no peer must not parse"
        );
    }

    /// Verify default host value is parsed correctly.
    #[test]
    fn default_host_parses_as_socket_addr() {
        let addr: SocketAddr = "127.0.0.1:9042".parse().unwrap();
        assert_eq!(addr.port(), 9042);
    }

    /// Verify all subcommands are reachable via clap's try_parse_from.
    #[test]
    fn subcommand_status_parses() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "status"]).unwrap();
        assert!(matches!(cli.command, Commands::Status));
    }

    #[test]
    fn subcommand_connections_no_sort() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "connections"]).unwrap();
        assert!(matches!(cli.command, Commands::Connections { sort: None }));
    }

    #[test]
    fn subcommand_connections_with_sort() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "connections", "--sort", "addr"]).unwrap();
        match cli.command {
            Commands::Connections { sort: Some(s) } => assert_eq!(s, "addr"),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn subcommand_queries_default() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "queries"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::Queries {
                long_running: false
            }
        ));
    }

    #[test]
    fn subcommand_queries_long_running() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "queries", "--long-running"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::Queries { long_running: true }
        ));
    }

    #[test]
    fn compaction_stop_cli_parses_node_and_table_scope() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "compaction", "stop"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::Compaction {
                action: CompactionAction::Stop {
                    keyspace: None,
                    table: None,
                }
            }
        ));
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "compaction",
            "stop",
            "--keyspace",
            "ks",
            "--table",
            "t",
            "--username",
            "operator",
            "--password-stdin",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Commands::Compaction {
                action: CompactionAction::Stop {
                    keyspace: Some(_),
                    table: Some(_),
                }
            }
        ));
        for suffix in [["--keyspace", "ks"], ["--table", "t"]] {
            assert!(Cli::try_parse_from([
                "ferrosa-ctl",
                "compaction",
                "stop",
                suffix[0],
                suffix[1]
            ])
            .is_err());
        }
        // `--password-stdin` with no `--username` parses: the user may come from
        // FERROSA_CTL_USERNAME, which clap cannot see. `credentials::resolve`
        // refuses it when neither names a user
        // (`password_stdin_without_username_fails_loud`).
        assert!(
            Cli::try_parse_from(["ferrosa-ctl", "compaction", "stop", "--password-stdin"]).is_ok()
        );
    }

    #[test]
    fn subcommand_storage_parses() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "storage"]).unwrap();
        assert!(matches!(cli.command, Commands::Storage));
    }

    #[test]
    fn subcommand_topology_parses() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "topology"]).unwrap();
        assert!(matches!(cli.command, Commands::Topology));
    }

    #[test]
    fn subcommand_peers_parses() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "peers"]).unwrap();
        assert!(matches!(cli.command, Commands::Peers));
    }

    #[test]
    fn subcommand_monitor_no_panel() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "monitor"]).unwrap();
        assert!(matches!(cli.command, Commands::Monitor { panel: None }));
    }

    #[test]
    fn subcommand_monitor_with_panel() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "monitor", "--panel", "storage"]).unwrap();
        match cli.command {
            Commands::Monitor { panel: Some(p) } => assert_eq!(p, "storage"),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn custom_host_overrides_default() {
        let cli =
            Cli::try_parse_from(["ferrosa-ctl", "--host", "10.0.0.1:9042", "status"]).unwrap();
        assert_eq!(cli.host, "10.0.0.1:9042");
    }

    #[test]
    fn web_port_default_is_9090() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "ring"]).unwrap();
        assert_eq!(cli.web_port, 9090);
    }

    #[test]
    fn web_port_override() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "--web-port", "8080", "ring"]).unwrap();
        assert_eq!(cli.web_port, 8080);
    }

    /// W1.11 CLI parsing: `ferrosa-ctl raft reset --data-dir <path>` is
    /// recognized and produces the expected RaftAction::Reset variant.
    #[test]
    fn subcommand_raft_reset_parses() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "raft",
            "reset",
            "--data-dir",
            "/var/lib/ferrosa/raft",
        ])
        .unwrap();
        match cli.command {
            Commands::Raft {
                action: RaftAction::Reset { data_dir, dry_run },
            } => {
                assert_eq!(data_dir, std::path::PathBuf::from("/var/lib/ferrosa/raft"));
                assert!(!dry_run);
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    /// `ferrosa-ctl raft log-inspect --data-dir <path> --json` parses.
    #[test]
    fn subcommand_raft_log_inspect_parses() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "raft",
            "log-inspect",
            "--data-dir",
            "/var/lib/ferrosa/raft",
            "--json",
        ])
        .unwrap();
        match cli.command {
            Commands::Raft {
                action: RaftAction::LogInspect { data_dir, json },
            } => {
                assert_eq!(data_dir, std::path::PathBuf::from("/var/lib/ferrosa/raft"));
                assert!(json);
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    /// `ferrosa-ctl raft log-truncate` parses and `--from` is required.
    #[test]
    fn subcommand_raft_log_truncate_parses_and_requires_from() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "raft",
            "log-truncate",
            "--data-dir",
            "/var/lib/ferrosa/raft",
            "--from",
            "6000",
            "--yes",
        ])
        .unwrap();
        match cli.command {
            Commands::Raft {
                action:
                    RaftAction::LogTruncate {
                        data_dir,
                        from,
                        dry_run,
                        yes,
                    },
            } => {
                assert_eq!(data_dir, std::path::PathBuf::from("/var/lib/ferrosa/raft"));
                assert_eq!(from, 6000);
                assert!(!dry_run);
                assert!(yes);
            }
            other => panic!("unexpected: {other:?}"),
        }

        // --from is mandatory: truncating "everything" must be impossible
        // to express by accident.
        assert!(Cli::try_parse_from([
            "ferrosa-ctl",
            "raft",
            "log-truncate",
            "--data-dir",
            "/var/lib/ferrosa/raft",
            "--yes",
        ])
        .is_err());
    }

    /// W1.11 CLI parsing: `--dry-run` is supported.
    #[test]
    fn subcommand_raft_reset_dry_run_flag() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "raft",
            "reset",
            "--data-dir",
            "/tmp/x",
            "--dry-run",
        ])
        .unwrap();
        match cli.command {
            Commands::Raft {
                action: RaftAction::Reset { dry_run, .. },
            } => assert!(dry_run),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn authenticated_pair_commands_parse() {
        for args in [
            vec!["add-node"],
            vec!["cluster", "status"],
            vec!["cluster", "switchover"],
            vec!["cluster", "promote", "--primary-fenced"],
        ] {
            Cli::try_parse_from(
                ["ferrosa-ctl", "--username", "admin", "--password-stdin"]
                    .into_iter()
                    .chain(args),
            )
            .unwrap();
        }
        assert!(Cli::try_parse_from(["ferrosa-ctl", "cluster", "promote"]).is_err());
    }

    #[test]
    fn subcommand_add_node_parses() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "add-node", "host-uuid-1234"]).unwrap();
        match cli.command {
            Commands::AddNode { host_id } => assert_eq!(host_id.as_deref(), Some("host-uuid-1234")),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn subcommand_decommission_no_host_id() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "decommission"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::Decommission { host_id: None }
        ));
    }

    #[test]
    fn subcommand_decommission_with_host_id() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "decommission", "host-uuid-5678"]).unwrap();
        match cli.command {
            Commands::Decommission { host_id: Some(id) } => assert_eq!(id, "host-uuid-5678"),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn subcommand_ring_parses() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "ring"]).unwrap();
        assert!(matches!(cli.command, Commands::Ring));
    }

    #[test]
    fn subcommand_rebalance_parses() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "rebalance"]).unwrap();
        assert!(matches!(cli.command, Commands::Rebalance));
    }

    #[test]
    fn subcommand_repair_parses() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "repair",
            "--keyspace",
            "agent_memory",
            "--table",
            "entity_store",
        ])
        .unwrap();
        match cli.command {
            Commands::Repair {
                keyspace,
                table,
                rf,
            } => {
                assert_eq!(keyspace, "agent_memory");
                assert_eq!(table, "entity_store");
                assert_eq!(rf, 3, "rf must default to 3");
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn subcommand_repair_explicit_rf() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "repair",
            "--keyspace",
            "ks",
            "--table",
            "t",
            "--rf",
            "5",
        ])
        .unwrap();
        match cli.command {
            Commands::Repair { rf, .. } => assert_eq!(rf, 5),
            other => panic!("unexpected: {other:?}"),
        }
    }

    // ── Snapshot / Restore argument-parsing tests ─────────────────────────────

    #[test]
    fn parse_snapshot_create_minimal() {
        let cli =
            Cli::try_parse_from(["ferrosa-ctl", "snapshot", "create", "daily-backup"]).unwrap();
        match cli.command {
            Commands::Snapshot {
                action: SnapshotAction::Create { name, ttl_hours },
            } => {
                assert_eq!(name, "daily-backup");
                assert!(ttl_hours.is_none());
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_snapshot_create_with_ttl() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "snapshot",
            "create",
            "weekly",
            "--ttl-hours",
            "168",
        ])
        .unwrap();
        match cli.command {
            Commands::Snapshot {
                action: SnapshotAction::Create { name, ttl_hours },
            } => {
                assert_eq!(name, "weekly");
                assert_eq!(ttl_hours, Some(168));
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_snapshot_list() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "snapshot", "list"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::Snapshot {
                action: SnapshotAction::List,
            }
        ));
    }

    #[test]
    fn parse_snapshot_delete() {
        let cli =
            Cli::try_parse_from(["ferrosa-ctl", "snapshot", "delete", "daily-backup"]).unwrap();
        match cli.command {
            Commands::Snapshot {
                action: SnapshotAction::Delete { name },
            } => assert_eq!(name, "daily-backup"),
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_restore_minimal() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "restore", "my-snapshot"]).unwrap();
        match cli.command {
            Commands::Restore {
                snapshot_name,
                point_in_time,
                force,
            } => {
                assert_eq!(snapshot_name, "my-snapshot");
                assert!(point_in_time.is_none());
                assert!(!force);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_restore_with_force() {
        let cli =
            Cli::try_parse_from(["ferrosa-ctl", "restore", "my-snapshot", "--force"]).unwrap();
        match cli.command {
            Commands::Restore { force, .. } => assert!(force),
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_restore_with_point_in_time() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "restore",
            "my-snapshot",
            "--point-in-time",
            "2026-03-18T12:00:00Z",
        ])
        .unwrap();
        match cli.command {
            Commands::Restore { point_in_time, .. } => {
                assert_eq!(point_in_time.as_deref(), Some("2026-03-18T12:00:00Z"));
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    // ── auth set-password CLI tests ──────────────────────────────────────────

    #[test]
    fn parse_auth_set_password_defaults() {
        let cli = Cli::try_parse_from(["ferrosa-ctl", "auth", "set-password"]).unwrap();
        match cli.command {
            Commands::Auth {
                action:
                    AuthAction::SetPassword {
                        user,
                        admin_user,
                        admin_password_env,
                        ssl,
                        force,
                        no_confirm,
                    },
            } => {
                assert_eq!(user, "ferrosa_admin");
                assert_eq!(admin_user, "ferrosa_admin");
                assert!(admin_password_env.is_none());
                assert!(!ssl);
                assert!(!force);
                assert!(!no_confirm);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_auth_set_password_all_flags() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "auth",
            "set-password",
            "--user",
            "alice",
            "--admin-user",
            "root",
            "--admin-password-env",
            "MY_PW",
            "--ssl",
            "--force",
            "--no-confirm",
        ])
        .unwrap();
        match cli.command {
            Commands::Auth {
                action:
                    AuthAction::SetPassword {
                        user,
                        admin_user,
                        admin_password_env,
                        ssl,
                        force,
                        no_confirm,
                    },
            } => {
                assert_eq!(user, "alice");
                assert_eq!(admin_user, "root");
                assert_eq!(admin_password_env.as_deref(), Some("MY_PW"));
                assert!(ssl);
                assert!(force);
                assert!(no_confirm);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_auth_set_password_only_user() {
        let cli =
            Cli::try_parse_from(["ferrosa-ctl", "auth", "set-password", "--user", "bob"]).unwrap();
        match cli.command {
            Commands::Auth {
                action: AuthAction::SetPassword { user, .. },
            } => assert_eq!(user, "bob"),
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_restore_all_flags() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "restore",
            "backup-2026",
            "--point-in-time",
            "2026-03-01T00:00:00Z",
            "--force",
        ])
        .unwrap();
        match cli.command {
            Commands::Restore {
                snapshot_name,
                point_in_time,
                force,
            } => {
                assert_eq!(snapshot_name, "backup-2026");
                assert_eq!(point_in_time.as_deref(), Some("2026-03-01T00:00:00Z"));
                assert!(force);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    /// W3.13 (ADR-012): `ferrosa-ctl raft transfer-leader --to <host_id>`
    /// parses correctly. The actual server-side handler is deferred (W3.9).
    #[test]
    fn parse_raft_transfer_leader() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "raft",
            "transfer-leader",
            "--to",
            "host-uuid-abc",
        ])
        .unwrap();
        match cli.command {
            Commands::Raft {
                action: RaftAction::TransferLeader { to },
            } => {
                assert_eq!(to, "host-uuid-abc");
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    // ── sstable analysis/recovery CLI tests ──────────────────────────────────

    #[test]
    fn parse_sstable_scan_minimal() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "sstable",
            "scan",
            "/var/lib/ferrosa/sstables/ks.t",
        ])
        .unwrap();
        match cli.command {
            Commands::Sstable {
                action:
                    SstableAction::Scan {
                        dir,
                        include_quarantine,
                        json,
                    },
            } => {
                assert_eq!(
                    dir,
                    std::path::PathBuf::from("/var/lib/ferrosa/sstables/ks.t")
                );
                assert!(!include_quarantine, "include_quarantine defaults off");
                assert!(!json, "json defaults off");
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_sstable_scan_all_flags() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "sstable",
            "scan",
            "/data/ks.t",
            "--include-quarantine",
            "--json",
        ])
        .unwrap();
        match cli.command {
            Commands::Sstable {
                action:
                    SstableAction::Scan {
                        include_quarantine,
                        json,
                        ..
                    },
            } => {
                assert!(include_quarantine);
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_sstable_inspect_parses_gen_as_u64() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "sstable",
            "inspect",
            "/data/ks.t",
            "1776452472754713",
        ])
        .unwrap();
        match cli.command {
            Commands::Sstable {
                action: SstableAction::Inspect { dir, gen, json },
            } => {
                assert_eq!(dir, std::path::PathBuf::from("/data/ks.t"));
                assert_eq!(gen, 1776452472754713);
                assert!(!json);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_sstable_quarantine_defaults_to_dry_run() {
        let cli =
            Cli::try_parse_from(["ferrosa-ctl", "sstable", "quarantine", "/data/ks.t"]).unwrap();
        match cli.command {
            Commands::Sstable {
                action: SstableAction::Quarantine { dir, apply, json },
            } => {
                assert_eq!(dir, std::path::PathBuf::from("/data/ks.t"));
                assert!(!apply, "quarantine must default to dry-run (apply=false)");
                assert!(!json);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_sstable_mark_evicted_defaults_to_dry_run() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "sstable",
            "mark-evicted",
            "--data-dir",
            "/data/node1",
            "--log",
            "/logs/node1.log",
        ])
        .unwrap();
        match cli.command {
            Commands::Sstable {
                action:
                    SstableAction::MarkEvicted {
                        apply,
                        assume_stopped,
                        tail_mb,
                        ..
                    },
            } => {
                assert!(!apply, "mark-evicted must default to dry-run");
                assert!(!assume_stopped);
                assert_eq!(tail_mb, 0);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_sstable_quarantine_apply_flag() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "sstable",
            "quarantine",
            "/data/ks.t",
            "--apply",
        ])
        .unwrap();
        match cli.command {
            Commands::Sstable {
                action: SstableAction::Quarantine { apply, .. },
            } => assert!(apply),
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_sstable_salvage_flags() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "sstable",
            "salvage",
            "/data/ks.t",
            "--include-quarantine",
            "--json",
        ])
        .unwrap();
        match cli.command {
            Commands::Sstable {
                action:
                    SstableAction::Salvage {
                        dir,
                        include_quarantine,
                        json,
                    },
            } => {
                assert_eq!(dir, std::path::PathBuf::from("/data/ks.t"));
                assert!(include_quarantine);
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_sstable_reingest_defaults_to_dry_run() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "sstable",
            "reingest",
            "/data/agent_memory.entity_store",
        ])
        .unwrap();
        match cli.command {
            Commands::Sstable {
                action:
                    SstableAction::Reingest {
                        dir,
                        apply,
                        include_quarantine,
                        ..
                    },
            } => {
                assert_eq!(
                    dir,
                    std::path::PathBuf::from("/data/agent_memory.entity_store")
                );
                assert!(!apply, "reingest must default to dry-run");
                assert!(!include_quarantine);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parse_sstable_s3_clean_defaults_to_dry_run() {
        let cli = Cli::try_parse_from([
            "ferrosa-ctl",
            "sstable",
            "s3-clean",
            "/data/agent_memory.entity_store",
        ])
        .unwrap();
        match cli.command {
            Commands::Sstable {
                action: SstableAction::S3Clean { dir, apply },
            } => {
                assert_eq!(
                    dir,
                    std::path::PathBuf::from("/data/agent_memory.entity_store")
                );
                assert!(!apply, "s3-clean must default to dry-run");
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }
}
