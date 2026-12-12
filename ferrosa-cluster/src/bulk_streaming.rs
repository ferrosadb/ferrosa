//! The `FERROSA_BULK_STREAMING_*` kill switches.
//!
//! Correctness: one grammar for every switch, parsed here and nowhere else.
//! Last revised: 2026-12-11
//! Last changed: Created; the grammar was private to the coordinator, so other
//! crates that had to honour the range-read switch copied it.
//!
//! Both switches default to streaming ON and opt OUT for mixed-version rolling
//! upgrades. A crate that needs to know which range-read path a node uses asks
//! [`range_reads_from_env`] (or, holding a write path,
//! `WritePath::streaming_range_reads`) instead of reading the variable itself.

/// Opts out of ADR-020 streaming range reads (`0` selects the legacy capped
/// single-shot range RPC, which cannot serve an uncapped scan).
pub const RANGE_READ_ENV: &str = "FERROSA_BULK_STREAMING_RANGE_READ";

/// Opts out of the streaming fulltext protocol (t_4ae47a9f).
pub const FULLTEXT_ENV: &str = "FERROSA_BULK_STREAMING_FULLTEXT";

/// Whether a `FERROSA_BULK_STREAMING_*` value leaves streaming enabled.
///
/// Unrecognized values leave streaming ON. That fails safe, but it also means
/// an operator who writes `False` or `no` has not opted out and is told
/// nothing; the accepted spellings are exactly the ones matched here.
pub fn bulk_streaming_enabled(value: Option<&str>) -> bool {
    !matches!(
        value.map(str::trim),
        Some("0") | Some("false") | Some("FALSE") | Some("off") | Some("OFF")
    )
}

/// Whether this process's environment leaves streaming range reads on. The
/// coordinator decides once, at construction, from this same function.
pub fn range_reads_from_env() -> bool {
    bulk_streaming_enabled(std::env::var(RANGE_READ_ENV).ok().as_deref())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_documented_spellings_opt_out() {
        assert!(bulk_streaming_enabled(None));
        for off in ["0", "false", "FALSE", "off", "OFF", " 0 "] {
            assert!(!bulk_streaming_enabled(Some(off)), "{off:?}");
        }
        for on in ["1", "true", "False", "no", ""] {
            assert!(bulk_streaming_enabled(Some(on)), "{on:?}");
        }
    }
}
