//! Accord transaction protocol support for ferrosa-storage.
//!
//! This module provides:
//!
//! - [`ConflictIndex`]: per-shard conflict detection with O(1) single-key
//!   and O(log n) range lookups for in-flight transactions.
//! - [`ProtocolLog`]: local-only log for PreAccepted, Accepted, and Committed
//!   entries. Never uploaded to S3.
//! - [`SyncWriter`]: fsync-before-ack wrapper ensuring durability before
//!   protocol replies are sent.
//! - [`check_write_gate`]: prevents non-transactional writes from bypassing
//!   Accord's ConflictIndex.
//! - [`CrashRecoveryReplay`]: replays persisted entries on startup to
//!   reconstruct Accord state after a crash.
//! - [`AccordSidecar`]: companion `.accord` files written alongside SSTables
//!   to record which transactions were applied in each SSTable.

pub mod conflict_index;
pub mod crash_recovery;
pub mod entries;
pub mod framed_log;
pub mod postgres_mvcc;
pub mod protocol_log;
pub mod read_2i;
pub mod row_read_set;
pub mod sidecar;
pub mod sync_writer;
pub mod transaction_committer;
pub mod write_gate;

pub use conflict_index::{
    ConflictIndex, InFlightWrite, TokenRange, TxnStatus, DEFAULT_CONFLICT_INDEX_RESERVE,
};
pub use crash_recovery::{
    resolve_orphan_intent, CrashRecoveryReplay, OrphanResolution, ReplayedConflictEntry,
    ReplayedPhase, ReplayedTxnState,
};
pub use entries::{AccordAppliedEntry, AccordProtocolEntry};
pub use postgres_mvcc::{
    decode_mutation as decode_postgres_mvcc_mutation,
    encode_mutation as encode_postgres_mvcc_mutation, PostgresMvccApplyObserver,
};
pub use protocol_log::ProtocolLog;
pub use read_2i::{
    ConsistencyMode, DepWaitOutcome, IndexResult, LayerId, Read2iMerger, Read2iQuery,
};
pub use row_read_set::{PgReadSet, RowReadSet, StagedRowReads};
pub use sidecar::{AccordSidecar, SidecarUploadManifest, SIDECAR_EXTENSION};
pub use sync_writer::{FileSyncWriter, MockSyncWriter, SyncWriteResult, SyncWriter};
pub use transaction_committer::{
    CommitError, CommitOutcome, CommitReads, MockTransactionCommitter, StagedAccordWriteSet,
    StagedAccordWriteSetBuilder, TransactionCommitter, TransactionRead, TransactionWrite,
    CQL_SNAPSHOT_KEYSPACE,
};
pub use write_gate::{check_write_gate, check_write_gate_range, WriteGateDecision};
