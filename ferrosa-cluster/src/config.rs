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

//! Cluster behavior and consensus timing configuration.
//!
//! Responsibility: parse operator intent into bounded, fail-closed cluster
//! settings shared by formation, replication, and health reporting.
//! Correctness: explicit topology intent must never silently degrade to a
//! smaller deployment; invalid expected-size values keep readiness closed.
//! Last revised: 2026-08-26.
//! Last changed: add explicit expected cluster size for formation readiness.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::consistency::ConsistencyLevel;

/// Role of this node in the cluster.
///
/// Controls whether the node owns data (token ranges), runs index builds,
/// or both. `Indexer`-only nodes don't serve reads/writes but offload
/// index builds from data nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeRole {
    /// Owns token ranges, serves reads and writes. Builds indexes locally.
    Data,
    /// Dedicated index builder. No token ownership, reads from S3.
    Indexer,
    /// Both data and indexer (default).
    Both,
}

/// Cluster configuration. Parsed from `FERROSA_*` environment variables.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterConfig {
    /// Cluster name — must match across all nodes.
    pub cluster_name: String,
    /// This node's data center.
    pub data_center: String,
    /// This node's rack within the data center.
    pub rack: String,
    /// Number of virtual token ranges per node.
    pub num_tokens: u32,
    /// Default consistency level for queries that don't specify one.
    pub default_cl: ConsistencyLevel,
    /// Hinted handoff storage directory.
    pub hinted_handoff_dir: PathBuf,
    /// Maximum hint storage per peer in megabytes.
    pub hinted_handoff_max_mb: u64,
    /// Allow unapproved nodes to join (true for development).
    pub auto_join: bool,
    /// Directory for Raft log store (sled). Defaults to `FERROSA_DATA_DIR/raft`.
    pub raft_data_dir: Option<PathBuf>,
    /// Role of this node: data, indexer, or both.
    pub node_role: NodeRole,
    /// Maximum seconds to wait in Forming state before falling back to Pair.
    /// `None` uses the default of 60 seconds.
    pub formation_timeout_secs: Option<u64>,
    /// Operator-declared deployment size used to fail readiness closed while
    /// formation is incomplete. `0` preserves automatic standalone/pair mode;
    /// `1`, `2`, and `3+` require standalone, pair, and committed Raft
    /// membership respectively.
    ///
    /// Parsed from `FERROSA_EXPECTED_CLUSTER_SIZE`.
    #[serde(default)]
    pub expected_cluster_size: usize,
    /// Require a shared S3 WAL archive before singleton pair QUORUM ACK.
    /// ONE remains local; RF2 ALL/TWO always require the follower.
    ///
    /// Node-local: every node reads it from `FERROSA_PAIR_QUORUM_STRICT`. It
    /// is not part of the replicated (bincode) encoding; see
    /// `cluster_config_wire` for why and how 0.35.x records still decode.
    #[serde(default, with = "cluster_config_wire::node_local_flag")]
    pub pair_quorum_strict: bool,
    /// CQL broadcast address (host:port) for system.peers.
    /// When set, overrides the internode address for native_address.
    /// Parsed from FERROSA_CQL_BROADCAST env var.
    pub cql_broadcast: Option<String>,
    /// Raft heartbeat interval in milliseconds. Default: 300.
    pub raft_heartbeat_ms: u64,
    /// Raft minimum election timeout in milliseconds. Default: 1000.
    pub raft_election_timeout_min_ms: u64,
    /// Raft maximum election timeout in milliseconds. Default: 2000.
    pub raft_election_timeout_max_ms: u64,
    /// Whether to enable PreVote (Ongaro §9.6) — ferrosa fork extension per
    /// ADR-012. Default: `false`.
    ///
    /// ADR-012 intended this ON. As of 2026-09-21 the transport that was
    /// missing now exists — `FerrosRaftNetwork::pre_vote` sends
    /// `Message::RaftPreVote` (wire code 0x15) and `RaftPreVoteHandler` answers
    /// it — but the flag stays OFF for one more release. This is a **two-phase
    /// rollout**, and the ordering is not optional:
    ///
    /// - **Phase 1 (this release):** every node learns to ANSWER a pre-vote.
    ///   The receive handler is registered unconditionally in
    ///   `controller/cluster.rs`, independent of this flag.
    /// - **Phase 2 (next release, once no Phase-0 node remains):** flip this to
    ///   `true` so nodes begin SENDING pre-votes.
    ///
    /// Flipping it during a rolling upgrade breaks elections. The fork
    /// hard-gates the tick election path behind `run_pre_vote_round()`, which
    /// counts any RPC failure as a NO. A Phase-2 node probing a Phase-0 peer
    /// that does not know message type 0x15 reads the rejection as a NO, cannot
    /// reach a pre-vote quorum, and never starts an election — a transient vote
    /// loss becomes a PERMANENT formation stall (candidate frozen at its
    /// current term).
    ///
    /// Why it matters: without PreVote a partitioned node increments its term
    /// on every election timeout and disrupts the cluster on rejoin. The local
    /// ferrosa-memory cluster reached **term 1868** this way. See forge
    /// t_b0aac0d3 (root cause) and t_32cb5ad3 (the fork epic, now unblocked).
    /// Override with `FERROSA_RAFT_ENABLE_PRE_VOTE=true`.
    pub raft_enable_pre_vote: bool,
    /// CheckQuorum step-down ratio (Ongaro §6.4) — ferrosa fork extension per
    /// ADR-012. Default: `0.75` (ferrosa default; upstream openraft 0.9
    /// effectively has CheckQuorum disabled). Override with
    /// `FERROSA_RAFT_CHECK_QUORUM_RATIO=<float>`. Set to `0.0` to disable.
    pub raft_check_quorum_ratio: f64,
    /// W6.8: per-DC config overrides for nodes hosting more than one
    /// Raft group (e.g., the W6.7 `bootstrap-dc` operator command
    /// adding a third DC on the same physical node). Each entry maps
    /// a DC name to its overrides; missing entries inherit the
    /// node-level defaults.
    ///
    /// Parsed from environment variables of the form
    /// `FERROSA_RAFT_DATA_DIR_<DC_NAME>`,
    /// `FERROSA_RACK_<DC_NAME>`, etc. Default: empty (single-DC
    /// behavior unchanged).
    #[serde(default)]
    pub per_dc_overrides: BTreeMap<String, PerDcOverride>,
}

/// W6.8: per-DC config overrides — each field is `Option<T>` so the
/// node-level default applies for unspecified fields.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PerDcOverride {
    /// Override for [`ClusterConfig::raft_data_dir`].
    pub raft_data_dir: Option<PathBuf>,
    /// Override for [`ClusterConfig::rack`].
    pub rack: Option<String>,
}

impl PerDcOverride {
    /// True iff every field is `None` — used by `from_env` to skip
    /// recording empty overrides.
    pub fn is_empty(&self) -> bool {
        self.raft_data_dir.is_none() && self.rack.is_none()
    }
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            cluster_name: "ferrosa".to_string(),
            data_center: "datacenter1".to_string(),
            rack: "rack1".to_string(),
            num_tokens: 256,
            default_cl: ConsistencyLevel::Quorum,
            hinted_handoff_dir: PathBuf::from("data/hints"),
            hinted_handoff_max_mb: 1024,
            auto_join: true,
            raft_data_dir: None,
            node_role: NodeRole::Both,
            formation_timeout_secs: None,
            expected_cluster_size: 0,
            pair_quorum_strict: false,
            cql_broadcast: None,
            raft_heartbeat_ms: 300,
            raft_election_timeout_min_ms: 3000,
            raft_election_timeout_max_ms: 6000,
            raft_enable_pre_vote: false,
            raft_check_quorum_ratio: 0.75,
            per_dc_overrides: BTreeMap::new(),
        }
    }
}

/// The replicated encoding of [`ClusterConfig`], kept readable across releases.
///
/// `ClusterConfig` is bincode-encoded inside Raft log entries
/// (`RaftOp::UpdateConfig`), state-machine snapshots and Raft RPCs. Bincode is
/// positional: `#[serde(default)]` does nothing for it, so a field added in
/// the middle shifts every byte after it. 0.35.0 did exactly that with
/// `pair_quorum_strict`; every node upgraded from 0.30.x then failed to read
/// its own snapshot and refused to start Raft (2026-11-06).
///
/// So the flag's binary encoding is empty, which is byte-for-byte the 0.30.x
/// layout and stays readable by a node rolled back to it. Records written by
/// 0.35.x DO carry the byte; [`decode_with_legacy_fallback`] retries a failed
/// decode in that layout, says so loudly, and fails with the ORIGINAL error if
/// neither layout reads. Human-readable formats (JSON, TOML) carry the field
/// normally.
pub(crate) mod cluster_config_wire {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::cell::Cell;

    thread_local! {
        static READ_V035_LAYOUT: Cell<bool> = const { Cell::new(false) };
    }

    /// Serde adapter for [`super::ClusterConfig::pair_quorum_strict`].
    pub(crate) mod node_local_flag {
        use super::*;

        pub(crate) fn serialize<S: Serializer>(
            value: &bool,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            if serializer.is_human_readable() {
                serializer.serialize_bool(*value)
            } else {
                // Unit encodes as zero bytes in bincode: the 0.30.x layout.
                serializer.serialize_unit()
            }
        }

        pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<bool, D::Error> {
            if deserializer.is_human_readable() || READ_V035_LAYOUT.with(Cell::get) {
                bool::deserialize(deserializer)
            } else {
                <()>::deserialize(deserializer)?;
                Ok(false)
            }
        }
    }

    /// `bincode::deserialize`'s exact wire options, plus a read limit of the
    /// input's own length. A misaligned attempt (the first try of a record in
    /// the other layout) reads garbage length prefixes; unbounded, one of them
    /// asked for a 64 PiB allocation and aborted the process instead of
    /// returning an error the fallback could act on.
    fn bounded(len: usize) -> impl bincode::Options {
        use bincode::Options as _;
        bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .allow_trailing_bytes()
            .with_limit(len as u64)
    }

    /// Decode `bytes` as `bincode::deserialize` would, never reading or
    /// allocating more than `bytes.len()`.
    pub(crate) fn deserialize_bounded<T: serde::de::DeserializeOwned>(
        bytes: &[u8],
    ) -> bincode::Result<T> {
        use bincode::Options as _;
        bounded(bytes.len()).deserialize(bytes)
    }

    /// Decode the first value from `cursor`, bounded by the bytes it holds.
    pub(crate) fn deserialize_from_bounded<T: serde::de::DeserializeOwned>(
        cursor: &mut std::io::Cursor<&[u8]>,
    ) -> bincode::Result<T> {
        use bincode::Options as _;
        let len = cursor.get_ref().len();
        bounded(len).deserialize_from(cursor)
    }

    /// Restores the previous layout flag even if `decode` panics.
    struct LayoutGuard(bool);

    impl Drop for LayoutGuard {
        fn drop(&mut self) {
            READ_V035_LAYOUT.with(|flag| flag.set(self.0));
        }
    }

    /// A binary layout a replicated record may have been written in.
    ///
    /// Two independent changes are in play: `ClusterConfig` (0.35.x carried an
    /// extra byte, see the module doc) and `ColumnMetadata::char_width`
    /// (absent up to v0.41.4, see
    /// [`ferrosa_schema::metadata::column::char_width_wire`]). Only three
    /// combinations were ever written, so only three are read.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum RecordLayout {
        /// This build: 0.30-compatible `ClusterConfig`, columns carry
        /// `char_width`.
        Current,
        /// 0.36.0 through v0.41.4: 0.30-compatible `ClusterConfig`, no
        /// `char_width`.
        PreCharWidth,
        /// 0.35.x: `ClusterConfig` carries `pair_quorum_strict`, no
        /// `char_width`.
        V035,
    }

    impl RecordLayout {
        /// Every layout, newest first: the order an untagged record is tried
        /// in. Current first, because a pre-char_width record read as current
        /// fails at its first column (the next byte is a name length, not a
        /// valid `Option` tag) unless that name is one byte long.
        pub(crate) const UNTAGGED_ORDER: [Self; 3] =
            [Self::Current, Self::PreCharWidth, Self::V035];

        fn name(self) -> &'static str {
            match self {
                Self::Current => "current",
                Self::PreCharWidth => "pre-char_width (v0.41.4 and earlier)",
                Self::V035 => "ferrosa 0.35.x ClusterConfig",
            }
        }

        fn column_layout(self) -> ferrosa_schema::metadata::column::char_width_wire::ColumnLayout {
            use ferrosa_schema::metadata::column::char_width_wire::ColumnLayout;
            match self {
                Self::Current => ColumnLayout::CharWidth,
                Self::PreCharWidth | Self::V035 => ColumnLayout::PreCharWidth,
            }
        }

        /// Run `decode` reading in this layout.
        pub(crate) fn read<R>(self, decode: impl FnOnce() -> R) -> R {
            let _guard =
                LayoutGuard(READ_V035_LAYOUT.with(|flag| flag.replace(self == Self::V035)));
            ferrosa_schema::metadata::column::char_width_wire::read_in(self.column_layout(), decode)
        }
    }

    /// Run `decode` in each of `layouts` in turn and return the first that
    /// reads. A layout other than the first is logged loudly. When none
    /// reads, the FIRST layout's error is returned: it is the layout the
    /// record was expected to be in, so its error is the one that explains
    /// the damage. `what` names the record for the log line.
    pub(crate) fn decode_in_layouts<T, E: std::fmt::Display>(
        what: &str,
        layouts: &[RecordLayout],
        decode: impl Fn() -> Result<T, E>,
    ) -> Result<T, E> {
        let Some((first, rest)) = layouts.split_first() else {
            panic!("decode_in_layouts({what}) called with no layout to read");
        };
        let first_err = match first.read(&decode) {
            Ok(value) => return Ok(value),
            Err(e) => e,
        };
        for layout in rest {
            if let Ok(value) = layout.read(&decode) {
                if *layout == RecordLayout::PreCharWidth {
                    // Not a degraded path: this build itself writes the
                    // pre-char_width layout whenever it is lossless, so an
                    // untagged record from a current peer lands here too.
                    tracing::debug!(
                        record = what,
                        expected_layout = first.name(),
                        "decoded a record in the pre-char_width column layout"
                    );
                } else {
                    tracing::warn!(
                        record = what,
                        layout = layout.name(),
                        expected_layout = first.name(),
                        expected_layout_error = %first_err,
                        "decoded a record written in an older binary layout; \
                         it is rewritten in the current layout when next persisted"
                    );
                }
                return Ok(value);
            }
        }
        Err(first_err)
    }

    /// Decode a record that carries no format tag: every layout, newest first
    /// ([`RecordLayout::UNTAGGED_ORDER`]).
    pub(crate) fn decode_with_legacy_fallback<T, E: std::fmt::Display>(
        what: &str,
        decode: impl Fn() -> Result<T, E>,
    ) -> Result<T, E> {
        decode_in_layouts(what, &RecordLayout::UNTAGGED_ORDER, decode)
    }

    /// `bincode::serialize(value)` in the oldest column layout that loses
    /// nothing: byte-identical to v0.41.4 unless some column carries
    /// `char_width`. Returns the layout the bytes are in.
    pub(crate) fn serialize_compatible<T: serde::Serialize + ?Sized>(
        value: &T,
    ) -> bincode::Result<(
        Vec<u8>,
        ferrosa_schema::metadata::column::char_width_wire::ColumnLayout,
    )> {
        ferrosa_schema::metadata::column::char_width_wire::encode_lossless_pre_char_width_first(
            || bincode::serialize(value),
        )
    }
}

impl ClusterConfig {
    /// Parse configuration from environment variables.
    pub fn from_env() -> Self {
        let mut config = Self::default();
        match std::env::var("FERROSA_PAIR_QUORUM_STRICT") {
            Ok(value) => {
                config.pair_quorum_strict = value
                    .parse::<bool>()
                    .expect("FERROSA_PAIR_QUORUM_STRICT must be true or false")
            }
            Err(std::env::VarError::NotPresent) => {}
            Err(error) => panic!("invalid FERROSA_PAIR_QUORUM_STRICT: {error}"),
        }

        if let Ok(name) = std::env::var("FERROSA_CLUSTER_NAME") {
            config.cluster_name = name;
        }
        if let Ok(dc) = std::env::var("FERROSA_DATA_CENTER") {
            config.data_center = dc;
        }
        if let Ok(rack) = std::env::var("FERROSA_RACK") {
            config.rack = rack;
        }
        if let Ok(tokens) = std::env::var("FERROSA_NUM_TOKENS") {
            if let Ok(n) = tokens.parse() {
                config.num_tokens = n;
            }
        }
        if let Ok(cl) = std::env::var("FERROSA_DEFAULT_CL") {
            if let Some(parsed) = ConsistencyLevel::from_str(&cl) {
                config.default_cl = parsed;
            }
        }
        if let Ok(dir) = std::env::var("FERROSA_HINTED_HANDOFF_DIR") {
            config.hinted_handoff_dir = PathBuf::from(dir);
        }
        if let Ok(max) = std::env::var("FERROSA_HINTED_HANDOFF_MAX_MB") {
            if let Ok(n) = max.parse() {
                config.hinted_handoff_max_mb = n;
            }
        }
        if let Ok(auto) = std::env::var("FERROSA_AUTO_JOIN") {
            config.auto_join = auto == "true" || auto == "1";
        }
        if let Ok(timeout) = std::env::var("FERROSA_FORMATION_TIMEOUT_SECS") {
            if let Ok(n) = timeout.parse() {
                config.formation_timeout_secs = Some(n);
            }
        }
        if let Ok(value) = std::env::var("FERROSA_EXPECTED_CLUSTER_SIZE") {
            match value.parse::<usize>() {
                Ok(size) if size > 0 => config.expected_cluster_size = size,
                _ => {
                    // Fail readiness closed instead of silently reverting to
                    // automatic pair/standalone behavior on bad operator input.
                    config.expected_cluster_size = usize::MAX;
                    tracing::error!(
                        value = %value,
                        "FERROSA_EXPECTED_CLUSTER_SIZE must be a positive integer; readiness disabled"
                    );
                }
            }
        }
        if let Ok(role) = std::env::var("FERROSA_NODE_ROLE") {
            config.node_role = match role.to_lowercase().as_str() {
                "data" => NodeRole::Data,
                "indexer" => NodeRole::Indexer,
                "both" => NodeRole::Both,
                _ => NodeRole::Both,
            };
        }
        if let Ok(addr) = std::env::var("FERROSA_CQL_BROADCAST") {
            config.cql_broadcast = Some(addr);
        }
        if let Ok(dir) = std::env::var("FERROSA_RAFT_DATA_DIR") {
            config.raft_data_dir = Some(PathBuf::from(dir));
        }
        if let Ok(val) = std::env::var("FERROSA_RAFT_HEARTBEAT_MS") {
            if let Ok(n) = val.parse() {
                config.raft_heartbeat_ms = n;
            }
        }
        if let Ok(val) = std::env::var("FERROSA_RAFT_ELECTION_MIN_MS") {
            if let Ok(n) = val.parse() {
                config.raft_election_timeout_min_ms = n;
            }
        }
        if let Ok(val) = std::env::var("FERROSA_RAFT_ELECTION_MAX_MS") {
            if let Ok(n) = val.parse() {
                config.raft_election_timeout_max_ms = n;
            }
        }
        if let Ok(val) = std::env::var("FERROSA_RAFT_ENABLE_PRE_VOTE") {
            // Accept "true"/"false"/"1"/"0".
            match val.trim().to_ascii_lowercase().as_str() {
                "true" | "1" | "yes" => config.raft_enable_pre_vote = true,
                "false" | "0" | "no" => config.raft_enable_pre_vote = false,
                other => {
                    tracing::warn!(
                        value = %other,
                        "FERROSA_RAFT_ENABLE_PRE_VOTE: unrecognized value, keeping default"
                    );
                }
            }
        }
        if let Ok(val) = std::env::var("FERROSA_RAFT_CHECK_QUORUM_RATIO") {
            match val.parse::<f64>() {
                Ok(ratio) if (0.0..=2.0).contains(&ratio) => {
                    config.raft_check_quorum_ratio = ratio;
                }
                Ok(ratio) => {
                    tracing::warn!(
                        ratio,
                        "FERROSA_RAFT_CHECK_QUORUM_RATIO: out of range [0.0, 2.0], keeping default"
                    );
                }
                Err(e) => {
                    tracing::warn!(%e, value = %val, "FERROSA_RAFT_CHECK_QUORUM_RATIO: parse error, keeping default");
                }
            }
        }

        // W6.8: per-DC overrides. Pulled from the live env so we
        // don't need to hard-code a DC list — every env var matching
        // `FERROSA_RAFT_DATA_DIR_<NAME>` or `FERROSA_RACK_<NAME>` (with
        // `<NAME>` non-empty) populates an entry.
        config.per_dc_overrides = parse_per_dc_overrides_from_env();

        config
    }

    /// Effective `raft_data_dir` for a DC, honoring per-DC overrides.
    ///
    /// Returns the DC-specific override if one is configured;
    /// otherwise the node-level [`Self::raft_data_dir`].
    pub fn raft_data_dir_for_dc(&self, dc_name: &str) -> Option<PathBuf> {
        if let Some(o) = self.per_dc_overrides.get(dc_name) {
            if let Some(d) = &o.raft_data_dir {
                return Some(d.clone());
            }
        }
        self.raft_data_dir.clone()
    }

    /// Effective `rack` for a DC, honoring per-DC overrides.
    pub fn rack_for_dc(&self, dc_name: &str) -> String {
        if let Some(o) = self.per_dc_overrides.get(dc_name) {
            if let Some(r) = &o.rack {
                return r.clone();
            }
        }
        self.rack.clone()
    }
}

/// Parse per-DC overrides from the live process environment.
///
/// Recognised patterns (case-sensitive):
///
/// - `FERROSA_RAFT_DATA_DIR_<DC>` — path for that DC's sled log.
/// - `FERROSA_RACK_<DC>` — rack name within that DC.
///
/// `<DC>` is the literal DC name; characters allowed in env-var
/// names are constrained, so this is intended for ASCII DC names
/// like `dc1`, `us-east`, `eu_west_2`, etc. (the env-var var name
/// must remain a valid `[A-Za-z0-9_]+`; operators must use `_` in
/// place of `-` if their DC names contain dashes).
fn parse_per_dc_overrides_from_env() -> BTreeMap<String, PerDcOverride> {
    let mut overrides: BTreeMap<String, PerDcOverride> = BTreeMap::new();
    for (key, value) in std::env::vars() {
        let dc_opt = key
            .strip_prefix("FERROSA_RAFT_DATA_DIR_")
            .map(|dc| ("raft_data_dir", dc))
            .or_else(|| key.strip_prefix("FERROSA_RACK_").map(|dc| ("rack", dc)));
        let Some((field, dc)) = dc_opt else {
            continue;
        };
        if dc.is_empty() {
            continue;
        }
        let entry = overrides.entry(dc.to_string()).or_default();
        match field {
            "raft_data_dir" => entry.raft_data_dir = Some(PathBuf::from(value)),
            "rack" => entry.rack = Some(value),
            _ => unreachable!(),
        }
    }
    // Drop any entries that ended up empty (e.g., env contained only
    // an explicitly empty value).
    overrides.retain(|_, v| !v.is_empty());
    overrides
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_values() {
        let config = ClusterConfig::default();
        assert_eq!(config.cluster_name, "ferrosa");
        assert_eq!(config.data_center, "datacenter1");
        assert_eq!(config.rack, "rack1");
        assert_eq!(config.num_tokens, 256);
        assert_eq!(config.default_cl, ConsistencyLevel::Quorum);
        assert_eq!(config.hinted_handoff_max_mb, 1024);
        assert!(config.auto_join);
        assert_eq!(config.expected_cluster_size, 0);
    }

    /// W3.12 / ADR-012: CheckQuorum is on by default; PreVote is intentionally
    /// OFF until its network transport exists.
    #[test]
    fn default_raft_correctness_knobs_match_adr_012() {
        let config = ClusterConfig::default();
        // ADR-012 intended PreVote ON, but until FerrosRaftNetwork overrides
        // `pre_vote` the fork's tick election gate only SUBTRACTS liveness (any
        // multi-voter election becomes structurally unwinnable — forge
        // t_b0aac0d3). It stays OFF; election-storm mitigation remains the
        // election_guard watchdog, not pre-vote.
        assert!(
            !config.raft_enable_pre_vote,
            "PreVote must default OFF until FerrosRaftNetwork implements the \
             pre_vote transport (forge t_b0aac0d3 / t_32cb5ad3)"
        );
        assert_eq!(
            config.raft_check_quorum_ratio, 0.75,
            "ADR-012: CheckQuorum default ratio is 0.75 (not etcd's 1.0)"
        );
    }

    #[test]
    fn node_role_default_is_both() {
        let config = ClusterConfig::default();
        assert_eq!(config.node_role, NodeRole::Both);
    }

    #[test]
    fn node_role_serde_roundtrip() {
        for role in [NodeRole::Data, NodeRole::Indexer, NodeRole::Both] {
            let json = serde_json::to_string(&role).unwrap();
            let back: NodeRole = serde_json::from_str(&json).unwrap();
            assert_eq!(back, role);
        }
    }

    #[test]
    fn cluster_config_serde_with_node_role() {
        let config = ClusterConfig {
            node_role: NodeRole::Indexer,
            expected_cluster_size: 3,
            ..ClusterConfig::default()
        };

        let bytes = bincode::serialize(&config).unwrap();
        let decoded: ClusterConfig = bincode::deserialize(&bytes).unwrap();
        assert_eq!(decoded.node_role, NodeRole::Indexer);
        assert_eq!(decoded.expected_cluster_size, 3);
    }

    /// W6.8 RED: per-DC config carries independent raft_data_dir +
    /// rack overrides. Default node-level fields apply when no per-DC
    /// override exists.
    #[test]
    fn cluster_config_per_dc() {
        let mut overrides = BTreeMap::new();
        overrides.insert(
            "dc1".to_string(),
            PerDcOverride {
                raft_data_dir: Some(PathBuf::from("/var/lib/ferrosa/raft-dc1")),
                rack: Some("rack-east".to_string()),
            },
        );
        overrides.insert(
            "dc2".to_string(),
            PerDcOverride {
                raft_data_dir: Some(PathBuf::from("/var/lib/ferrosa/raft-dc2")),
                rack: None,
            },
        );

        let config = ClusterConfig {
            data_center: "dc1".to_string(),
            rack: "rack-default".to_string(),
            raft_data_dir: Some(PathBuf::from("/var/lib/ferrosa/raft-default")),
            per_dc_overrides: overrides,
            ..ClusterConfig::default()
        };

        // dc1 has both override fields.
        assert_eq!(
            config.raft_data_dir_for_dc("dc1"),
            Some(PathBuf::from("/var/lib/ferrosa/raft-dc1"))
        );
        assert_eq!(config.rack_for_dc("dc1"), "rack-east");

        // dc2 only overrides raft_data_dir; rack falls through to
        // node-level default.
        assert_eq!(
            config.raft_data_dir_for_dc("dc2"),
            Some(PathBuf::from("/var/lib/ferrosa/raft-dc2"))
        );
        assert_eq!(config.rack_for_dc("dc2"), "rack-default");

        // Unknown DC: both fall through.
        assert_eq!(
            config.raft_data_dir_for_dc("dc-unknown"),
            Some(PathBuf::from("/var/lib/ferrosa/raft-default"))
        );
        assert_eq!(config.rack_for_dc("dc-unknown"), "rack-default");
    }

    /// W6.8 RED: backward-compat — when no per-DC overrides are
    /// configured (the default), a single-DC cluster behaves
    /// exactly like today's clusters: node-level fields apply for
    /// every DC name.
    #[test]
    fn single_dc_default_keeps_node_level_fields_unchanged() {
        let config = ClusterConfig {
            rack: "rack9".to_string(),
            raft_data_dir: Some(PathBuf::from("/data/raft")),
            ..ClusterConfig::default()
        };
        assert!(config.per_dc_overrides.is_empty());
        assert_eq!(
            config.raft_data_dir_for_dc("default"),
            Some(PathBuf::from("/data/raft"))
        );
        assert_eq!(config.rack_for_dc("default"), "rack9");
    }

    /// W6.8: per-DC overrides round-trip through serde.
    #[test]
    fn per_dc_overrides_serde_roundtrip() {
        let mut overrides = BTreeMap::new();
        overrides.insert(
            "dc1".to_string(),
            PerDcOverride {
                raft_data_dir: Some(PathBuf::from("/raft/dc1")),
                rack: Some("rack-1".to_string()),
            },
        );
        let config = ClusterConfig {
            per_dc_overrides: overrides,
            ..ClusterConfig::default()
        };
        let bytes = bincode::serialize(&config).expect("ser");
        let back: ClusterConfig = bincode::deserialize(&bytes).expect("de");
        assert_eq!(back.per_dc_overrides.len(), 1);
        let dc1 = back.per_dc_overrides.get("dc1").unwrap();
        assert_eq!(dc1.raft_data_dir, Some(PathBuf::from("/raft/dc1")));
        assert_eq!(dc1.rack.as_deref(), Some("rack-1"));
    }

    /// W6.8: `parse_per_dc_overrides_from_env` reads `FERROSA_RAFT_DATA_DIR_<DC>`
    /// and `FERROSA_RACK_<DC>` and groups them by DC. Uses a shared
    /// global env, so this test sets/clears the vars within its own
    /// process scope.
    #[test]
    fn parse_per_dc_overrides_from_env_groups_by_dc() {
        // Env mutation is process-global; use a unique DC name so we
        // don't race with other tests.
        let dc = format!("env_dc_{}", uuid::Uuid::new_v4().simple());
        let raft_var = format!("FERROSA_RAFT_DATA_DIR_{dc}");
        let rack_var = format!("FERROSA_RACK_{dc}");
        // SAFETY: env vars are inherently process-global; this test
        // is single-threaded with respect to its own keys.
        std::env::set_var(&raft_var, "/raft/from-env");
        std::env::set_var(&rack_var, "rack-env");

        let overrides = parse_per_dc_overrides_from_env();
        let entry = overrides
            .get(&dc)
            .expect("env override grouped under DC name");
        assert_eq!(entry.raft_data_dir, Some(PathBuf::from("/raft/from-env")));
        assert_eq!(entry.rack.as_deref(), Some("rack-env"));

        std::env::remove_var(&raft_var);
        std::env::remove_var(&rack_var);
    }
}
