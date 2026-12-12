//! Error types shared across all Ferrosa crates.
//!
//! [`Error`] is `#[non_exhaustive]` so new variants can be added without
//! breaking downstream crates. The [`Result`] type alias is re-exported
//! from the crate root for convenience.
//!
//! Key variants for SSTable operations:
//! - [`Error::InvalidFormat`] — file doesn't match expected structure
//! - [`Error::ChecksumMismatch`] — data corruption detected
//! - [`Error::UnsupportedCompression`] — algorithm not yet implemented

use std::fmt;

/// Errors that can occur across Ferrosa crates.
///
/// `#[non_exhaustive]` allows adding variants without semver breakage.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// I/O error (disk, network, S3).
    Io(std::io::Error),
    /// Data does not conform to expected format.
    InvalidData(String),
    /// A table rejected a write because local storage pressure is above its
    /// configured hard limit.
    Overloaded { reason: String, table: String },
    /// File or structure format not recognized.
    InvalidFormat(String),
    /// Checksum verification failed.
    ChecksumMismatch { expected: u32, actual: u32 },
    /// SSTable or protocol version not supported.
    UnsupportedVersion(String),
    /// Compression algorithm not supported.
    UnsupportedCompression(String),
    /// A read could not be resolved because a snapshotted SSTable was
    /// genuinely corrupt (the view-retry bound was exhausted with the file
    /// still failing) and no healthy local source held the key.
    ///
    /// This is a *typed* signal — never string-matched — so the read
    /// coordinator can (a) treat the local replica as failed and fail over to
    /// another replica, and (b) target anti-entropy repair at the corrupt
    /// SSTable's covered token range. The corrupt SSTable has already been
    /// quarantined by the storage layer when this error is raised.
    CorruptSstable {
        /// Stable generation ID of the corrupt SSTable (file-name / pool key).
        gen: String,
        /// Smallest partition token the corrupt SSTable covered — the lower
        /// bound of the range repair must refill from a healthy replica.
        min_token: i64,
        /// Largest partition token the corrupt SSTable covered.
        max_token: i64,
    },
    /// The commit log cannot make a write durable: its sync thread died, its
    /// fsyncs are failing, or they have fallen behind the stall deadline.
    ///
    /// The write is NOT acknowledged. Its entry may still be in the segment
    /// buffer and reach disk later, so the outcome is unknown, exactly like a
    /// write timeout: the caller must not report it as applied, and may retry.
    CommitLogNotDurable { reason: String },
    /// A coordinated read got fewer replica responses than its consistency
    /// level needs. Carried typed (not as a message) across the storage
    /// boundary so the CQL layer can answer with the protocol's Read_timeout
    /// error and its fields (outage 2026-10-10, t_43f70b3a).
    ReadTimeout {
        consistency: String,
        received: usize,
        required: usize,
        data_present: bool,
    },
    /// A coordinated write got fewer acknowledgements than its consistency
    /// level needs. Typed for the same reason as [`Error::ReadTimeout`].
    WriteTimeout {
        consistency: String,
        received: usize,
        required: usize,
    },
    /// Fewer replicas are eligible than the consistency level needs, so the
    /// operation was not attempted. Typed for the same reason as
    /// [`Error::ReadTimeout`].
    Unavailable {
        consistency: String,
        required: usize,
        alive: usize,
    },
    /// A read or scan was asked for a table that is not registered on this
    /// node — present in the catalog but absent from storage (timing, a partial
    /// DDL broadcast, the D8 keyspace/database mapping race), or dropped here.
    ///
    /// A typed signal, never string-matched, for the same reason as
    /// [`Error::ReadTimeout`]: the scan contract has to keep *table-absent*
    /// distinguishable from *table-empty* (`Ok`, zero rows), and a front end
    /// maps this to the protocol's undefined-relation class (`42P01` /
    /// `3D000`) instead of an empty result set.
    NoSuchTable {
        /// The table as `keyspace.table`, for the message and that mapping.
        table: String,
    },
}

/// The payload of an [`Error`], for matching: `match err.kind() { .. }`.
///
/// Transitional: still the same type as `Error` until it is boxed.
pub type ErrorKind = Error;

impl Error {
    /// The error's payload, for matching.
    pub fn kind(&self) -> &ErrorKind {
        self
    }

    /// Take the payload by value.
    pub fn into_kind(self) -> ErrorKind {
        self
    }

    /// Returns true when this error represents deliberate server-side
    /// backpressure rather than a malformed request or unexpected failure.
    pub fn is_backpressure(&self) -> bool {
        match self {
            Error::Overloaded { .. } => true,
            Error::InvalidData(msg) => {
                msg.contains("local disk free space below write reserve")
                    || msg.starts_with("overloaded:")
                    || msg.contains(": overloaded:")
            }
            _ => false,
        }
    }

    /// Construct a [`Error::CorruptSstable`] from the corrupt SSTable's
    /// generation and covered token range.
    pub fn corrupt_sstable(gen: impl Into<String>, min_token: i64, max_token: i64) -> Self {
        Error::CorruptSstable {
            gen: gen.into(),
            min_token,
            max_token,
        }
    }

    /// When this error is a [`Error::CorruptSstable`], return the corrupt
    /// SSTable's covered token range `(min_token, max_token)` so the caller can
    /// target anti-entropy repair at exactly that range. `None` for every other
    /// error variant — the typed alternative to matching on a message string.
    pub fn corrupt_sstable_range(&self) -> Option<(i64, i64)> {
        match self {
            Error::CorruptSstable {
                min_token,
                max_token,
                ..
            } => Some((*min_token, *max_token)),
            _ => None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "I/O error: {e}"),
            Error::InvalidData(msg) => write!(f, "invalid data: {msg}"),
            Error::Overloaded { reason, table } => {
                write!(f, "overloaded: table={table} reason={reason}")
            }
            Error::InvalidFormat(msg) => write!(f, "invalid format: {msg}"),
            Error::ChecksumMismatch { expected, actual } => {
                write!(
                    f,
                    "checksum mismatch: expected {expected:#x}, got {actual:#x}"
                )
            }
            Error::UnsupportedVersion(v) => write!(f, "unsupported version: {v}"),
            Error::UnsupportedCompression(c) => write!(f, "unsupported compression: {c}"),
            Error::CorruptSstable {
                gen,
                min_token,
                max_token,
            } => write!(
                f,
                "corrupt SSTable made the read unresolvable [gen={gen} \
                 tokens=[{min_token},{max_token}]]; quarantined and scheduled \
                 for anti-entropy repair"
            ),
            Error::CommitLogNotDurable { reason } => write!(
                f,
                "commit log not durable, write not acknowledged: {reason}"
            ),
            // Same text as the coordinator's own error, so a log line or a
            // message reads the same on either side of the boundary.
            Error::ReadTimeout {
                consistency,
                received,
                required,
                data_present,
            } => write!(
                f,
                "read timeout: CL={consistency}, received={received}, \
                 required={required}, data_present={data_present}"
            ),
            Error::WriteTimeout {
                consistency,
                received,
                required,
            } => write!(
                f,
                "write timeout: CL={consistency}, received={received}, required={required}"
            ),
            Error::Unavailable {
                consistency,
                required,
                alive,
            } => write!(
                f,
                "unavailable: CL={consistency}, required={required}, alive={alive}"
            ),
            // Same wording as the engine's `require_table` refusal, so a log
            // line reads the same whichever helper raised it.
            Error::NoSuchTable { table } => write!(f, "table not registered: {table}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

/// Result type alias used throughout Ferrosa.
pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn io_error_conversion() {
        let io_err = std::io::Error::new(std::io::ErrorKind::NotFound, "gone");
        let err: Error = io_err.into();
        assert!(matches!(err, Error::Io(_)));
        assert!(err.to_string().contains("gone"));
    }

    /// Golden: every variant's exact Display text. The CQL and Postgres front
    /// ends embed these strings in client-visible messages, so a change to the
    /// type's layout must not change them.
    #[test]
    fn display_golden() {
        let cases: Vec<(Error, &str)> = vec![
            (Error::Io(std::io::Error::other("disk")), "I/O error: disk"),
            (Error::InvalidData("x".into()), "invalid data: x"),
            (
                Error::Overloaded {
                    reason: "r".into(),
                    table: "ks.t".into(),
                },
                "overloaded: table=ks.t reason=r",
            ),
            (Error::InvalidFormat("f".into()), "invalid format: f"),
            (
                Error::ChecksumMismatch {
                    expected: 0xab,
                    actual: 0xcd,
                },
                "checksum mismatch: expected 0xab, got 0xcd",
            ),
            (
                Error::UnsupportedVersion("v9".into()),
                "unsupported version: v9",
            ),
            (
                Error::UnsupportedCompression("lz9".into()),
                "unsupported compression: lz9",
            ),
            (
                Error::corrupt_sstable("g1", -5, 7),
                "corrupt SSTable made the read unresolvable [gen=g1 tokens=[-5,7]]; \
                 quarantined and scheduled for anti-entropy repair",
            ),
            (
                Error::CommitLogNotDurable {
                    reason: "fsync".into(),
                },
                "commit log not durable, write not acknowledged: fsync",
            ),
            (
                Error::ReadTimeout {
                    consistency: "QUORUM".into(),
                    received: 1,
                    required: 2,
                    data_present: false,
                },
                "read timeout: CL=QUORUM, received=1, required=2, data_present=false",
            ),
            (
                Error::WriteTimeout {
                    consistency: "ONE".into(),
                    received: 0,
                    required: 1,
                },
                "write timeout: CL=ONE, received=0, required=1",
            ),
            (
                Error::Unavailable {
                    consistency: "ALL".into(),
                    required: 3,
                    alive: 2,
                },
                "unavailable: CL=ALL, required=3, alive=2",
            ),
            (
                Error::NoSuchTable {
                    table: "ks.t".into(),
                },
                "table not registered: ks.t",
            ),
        ];
        for (err, expected) in cases {
            assert_eq!(err.to_string(), expected, "{err:?}");
        }
    }

    /// Hot-path size ratchet: every storage `Result` carries an `Error`, moved
    /// through async state machines on each request. Pinned at today's 56 bytes
    /// so it cannot grow; the target is 16 (a boxed newtype), see forge task
    /// t_6e068600.
    #[test]
    fn error_is_small() {
        assert!(
            std::mem::size_of::<Error>() <= 56,
            "Error is {} bytes",
            std::mem::size_of::<Error>()
        );
        assert!(
            std::mem::size_of::<Result<()>>() <= 56,
            "Result<()> is {} bytes",
            std::mem::size_of::<Result<()>>()
        );
    }

    #[test]
    fn checksum_mismatch_display() {
        let err = Error::ChecksumMismatch {
            expected: 0xDEAD,
            actual: 0xBEEF,
        };
        let s = err.to_string();
        assert!(s.contains("0xdead"));
        assert!(s.contains("0xbeef"));
    }

    #[test]
    fn error_is_send_and_sync() {
        fn assert_send<T: Send>() {}
        fn assert_sync<T: Sync>() {}
        assert_send::<Error>();
        assert_sync::<Error>();
    }

    #[test]
    fn overloaded_is_typed_backpressure() {
        let err = Error::Overloaded {
            reason: "hard memtable pressure".to_owned(),
            table: "ks.tbl".to_owned(),
        };
        assert!(err.is_backpressure());
        assert!(err.to_string().contains("table=ks.tbl"));
    }
}
