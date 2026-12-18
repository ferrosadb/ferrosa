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

//! Error types shared across all Ferrosa crates.
//!
//! [`Error`] is one pointer: a boxed [`ErrorKind`], so every storage
//! `Result<T>` with a register-sized `T` is returned in registers. Match on
//! [`Error::kind`]; [`ErrorKind`] is `#[non_exhaustive]` so new variants can
//! be added without breaking downstream crates. The [`Result`] type alias is
//! re-exported from the crate root for convenience.
//!
//! Key variants for SSTable operations:
//! - [`ErrorKind::InvalidFormat`] — file doesn't match expected structure
//! - [`ErrorKind::ChecksumMismatch`] — data corruption detected
//! - [`ErrorKind::UnsupportedCompression`] — algorithm not yet implemented

use std::fmt;

/// Errors that can occur across Ferrosa crates.
///
/// One pointer wide: the payload is a boxed [`ErrorKind`]. Build with the
/// variant-named constructors (`Error::InvalidData(msg)`) or
/// `ErrorKind::X { .. }.into()`; match with `err.kind()`.
pub struct Error(Box<ErrorKind>);

/// What went wrong; the payload of an [`Error`].
///
/// `#[non_exhaustive]` allows adding variants without semver breakage.
#[derive(Debug)]
#[non_exhaustive]
pub enum ErrorKind {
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
    /// level needs. Typed for the same reason as [`ErrorKind::ReadTimeout`].
    WriteTimeout {
        consistency: String,
        received: usize,
        required: usize,
    },
    /// Fewer replicas are eligible than the consistency level needs, so the
    /// operation was not attempted. Typed for the same reason as
    /// [`ErrorKind::ReadTimeout`].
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
    /// [`ErrorKind::ReadTimeout`]: the scan contract has to keep *table-absent*
    /// distinguishable from *table-empty* (`Ok`, zero rows), and a front end
    /// maps this to the protocol's undefined-relation class (`42P01` /
    /// `3D000`) instead of an empty result set.
    NoSuchTable {
        /// The table as `keyspace.table`, for the message and that mapping.
        table: String,
    },
    /// The object store did not deliver an object it holds: the request
    /// failed (network, timeout, throttling, credentials), as opposed to the
    /// object being absent or its bytes failing to parse.
    ///
    /// Typed, never string-matched, so the read path can tell a store outage
    /// from a corrupt SSTable: an outage fails the read loud but must not
    /// quarantine the generation, which is healthy and readable again once the
    /// store answers (t_bbf28115, R2 outage on the Mac memory cluster
    /// 2026-12-13).
    ObjectStoreUnavailable(String),
    /// A write was planned under columns the table no longer has, or does not
    /// have yet, because an `ALTER TABLE` ran in between. Nothing was written.
    /// The statement is valid to retry: planned again, it sees one schema.
    SchemaChanged {
        /// The table as `keyspace.table`.
        table: String,
        /// Which column did not fit.
        detail: String,
    },
}

impl Error {
    /// The error's payload, for matching.
    pub fn kind(&self) -> &ErrorKind {
        &self.0
    }

    /// Take the payload by value.
    pub fn into_kind(self) -> ErrorKind {
        *self.0
    }

    /// Returns true when this error represents deliberate server-side
    /// backpressure rather than a malformed request or unexpected failure.
    pub fn is_backpressure(&self) -> bool {
        match self.kind() {
            ErrorKind::Overloaded { .. } => true,
            ErrorKind::InvalidData(msg) => {
                msg.contains("local disk free space below write reserve")
                    || msg.starts_with("overloaded:")
                    || msg.contains(": overloaded:")
            }
            _ => false,
        }
    }

    /// Construct a [`ErrorKind::CorruptSstable`] from the corrupt SSTable's
    /// generation and covered token range.
    pub fn corrupt_sstable(gen: impl Into<String>, min_token: i64, max_token: i64) -> Self {
        Error::from(ErrorKind::CorruptSstable {
            gen: gen.into(),
            min_token,
            max_token,
        })
    }

    /// Whether the object store failed to deliver an object it holds
    /// ([`ErrorKind::ObjectStoreUnavailable`]): an outage, not a statement
    /// about the object's bytes.
    pub fn is_object_store_unavailable(&self) -> bool {
        matches!(self.kind(), ErrorKind::ObjectStoreUnavailable(_))
    }

    /// When this error is a [`ErrorKind::CorruptSstable`], return the corrupt
    /// SSTable's covered token range `(min_token, max_token)` so the caller can
    /// target anti-entropy repair at exactly that range. `None` for every other
    /// error variant — the typed alternative to matching on a message string.
    pub fn corrupt_sstable_range(&self) -> Option<(i64, i64)> {
        match self.kind() {
            ErrorKind::CorruptSstable {
                min_token,
                max_token,
                ..
            } => Some((*min_token, *max_token)),
            _ => None,
        }
    }
}

/// Constructors named after the [`ErrorKind`] tuple variants they build, so
/// `Error::InvalidData(msg)` and `.map_err(Error::Io)` read as they did when
/// `Error` was the enum. The names break the snake-case convention on
/// purpose; that keeps several hundred construction sites unchanged.
#[allow(non_snake_case)]
impl Error {
    pub fn Io(err: std::io::Error) -> Self {
        ErrorKind::Io(err).into()
    }
    pub fn InvalidData(msg: String) -> Self {
        ErrorKind::InvalidData(msg).into()
    }
    pub fn InvalidFormat(msg: String) -> Self {
        ErrorKind::InvalidFormat(msg).into()
    }
    pub fn UnsupportedVersion(version: String) -> Self {
        ErrorKind::UnsupportedVersion(version).into()
    }
    pub fn UnsupportedCompression(codec: String) -> Self {
        ErrorKind::UnsupportedCompression(codec).into()
    }
    pub fn ObjectStoreUnavailable(msg: String) -> Self {
        ErrorKind::ObjectStoreUnavailable(msg).into()
    }
}

impl From<ErrorKind> for Error {
    fn from(kind: ErrorKind) -> Self {
        Self(Box::new(kind))
    }
}

/// Prints the payload, exactly as `{:?}` did before it was boxed.
impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&*self.0, f)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&*self.0, f)
    }
}

impl fmt::Display for ErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ErrorKind::Io(e) => write!(f, "I/O error: {e}"),
            ErrorKind::InvalidData(msg) => write!(f, "invalid data: {msg}"),
            ErrorKind::Overloaded { reason, table } => {
                write!(f, "overloaded: table={table} reason={reason}")
            }
            ErrorKind::SchemaChanged { table, detail } => write!(
                f,
                "the columns of {table} changed while the statement ran ({detail}); nothing was \
                 written, retry the statement"
            ),
            ErrorKind::InvalidFormat(msg) => write!(f, "invalid format: {msg}"),
            ErrorKind::ChecksumMismatch { expected, actual } => {
                write!(
                    f,
                    "checksum mismatch: expected {expected:#x}, got {actual:#x}"
                )
            }
            ErrorKind::UnsupportedVersion(v) => write!(f, "unsupported version: {v}"),
            ErrorKind::UnsupportedCompression(c) => write!(f, "unsupported compression: {c}"),
            ErrorKind::CorruptSstable {
                gen,
                min_token,
                max_token,
            } => write!(
                f,
                "corrupt SSTable made the read unresolvable [gen={gen} \
                 tokens=[{min_token},{max_token}]]; quarantined and scheduled \
                 for anti-entropy repair"
            ),
            ErrorKind::CommitLogNotDurable { reason } => write!(
                f,
                "commit log not durable, write not acknowledged: {reason}"
            ),
            // Same text as the coordinator's own error, so a log line or a
            // message reads the same on either side of the boundary.
            ErrorKind::ReadTimeout {
                consistency,
                received,
                required,
                data_present,
            } => write!(
                f,
                "read timeout: CL={consistency}, received={received}, \
                 required={required}, data_present={data_present}"
            ),
            ErrorKind::WriteTimeout {
                consistency,
                received,
                required,
            } => write!(
                f,
                "write timeout: CL={consistency}, received={received}, required={required}"
            ),
            ErrorKind::Unavailable {
                consistency,
                required,
                alive,
            } => write!(
                f,
                "unavailable: CL={consistency}, required={required}, alive={alive}"
            ),
            // Same wording as the engine's `require_table` refusal, so a log
            // line reads the same whichever helper raised it.
            ErrorKind::NoSuchTable { table } => write!(f, "table not registered: {table}"),
            ErrorKind::ObjectStoreUnavailable(msg) => write!(f, "object store unavailable: {msg}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self.kind() {
            ErrorKind::Io(e) => Some(e),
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
        assert!(matches!(err.kind(), ErrorKind::Io(_)));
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
                Error::from(ErrorKind::Overloaded {
                    reason: "r".into(),
                    table: "ks.t".into(),
                }),
                "overloaded: table=ks.t reason=r",
            ),
            (Error::InvalidFormat("f".into()), "invalid format: f"),
            (
                Error::from(ErrorKind::ChecksumMismatch {
                    expected: 0xab,
                    actual: 0xcd,
                }),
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
                Error::from(ErrorKind::CommitLogNotDurable {
                    reason: "fsync".into(),
                }),
                "commit log not durable, write not acknowledged: fsync",
            ),
            (
                Error::from(ErrorKind::ReadTimeout {
                    consistency: "QUORUM".into(),
                    received: 1,
                    required: 2,
                    data_present: false,
                }),
                "read timeout: CL=QUORUM, received=1, required=2, data_present=false",
            ),
            (
                Error::from(ErrorKind::WriteTimeout {
                    consistency: "ONE".into(),
                    received: 0,
                    required: 1,
                }),
                "write timeout: CL=ONE, received=0, required=1",
            ),
            (
                Error::from(ErrorKind::Unavailable {
                    consistency: "ALL".into(),
                    required: 3,
                    alive: 2,
                }),
                "unavailable: CL=ALL, required=3, alive=2",
            ),
            (
                Error::from(ErrorKind::NoSuchTable {
                    table: "ks.t".into(),
                }),
                "table not registered: ks.t",
            ),
        ];
        for (err, expected) in cases {
            assert_eq!(err.to_string(), expected, "{err:?}");
        }
    }

    /// Hot-path size guard. `Error` is one pointer, so `Result<()>` uses the
    /// Box's non-null niche, and a `Result` with a register-sized `Ok` fits the
    /// two return registers (x86_64 RAX/RDX, aarch64 x0/x1) instead of going
    /// through a hidden out-pointer.
    #[test]
    fn error_is_small() {
        use std::mem::size_of;
        assert_eq!(size_of::<Error>(), 8);
        assert_eq!(size_of::<Result<()>>(), 8);
        assert!(size_of::<Result<u64>>() <= 16);
        assert!(size_of::<Result<std::sync::Arc<()>>>() <= 16);
        assert!(size_of::<Result<bool>>() <= 16);
    }

    #[test]
    fn checksum_mismatch_display() {
        let err = Error::from(ErrorKind::ChecksumMismatch {
            expected: 0xDEAD,
            actual: 0xBEEF,
        });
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
        let err = Error::from(ErrorKind::Overloaded {
            reason: "hard memtable pressure".to_owned(),
            table: "ks.tbl".to_owned(),
        });
        assert!(err.is_backpressure());
        assert!(err.to_string().contains("table=ks.tbl"));
    }
}
