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

//! Runtime control of jemalloc's page-decay options.
//!
//! The binary ships a compile-time `malloc_conf` (`dirty_decay_ms:0,
//! muzzy_decay_ms:0`; see `main.rs`) that releases freed pages straight back to
//! the OS, which keeps RSS low on a memory-capped node. It costs CPU: in the
//! 2026-12-11 lab profile (KeyValue 50/50, RF3) 2.9% of node CPU was `madvise`
//! from jemalloc's decay purge, run inline on request threads when a thread
//! cache flushes. The decay windows are therefore tunables.
//!
//! `malloc_conf` is consumed by jemalloc **before `main` runs**, so the config
//! file cannot reach it. These knobs are applied through jemalloc's runtime
//! control API (`mallctl`) once the config file has been read and validated.
//!
//! | config file | env var | mallctl names |
//! |---|---|---|
//! | `[memory] jemalloc_dirty_decay_ms` | `FERROSA_JEMALLOC_DIRTY_DECAY_MS` | `arenas.dirty_decay_ms`, `arena.<i>.dirty_decay_ms` |
//! | `[memory] jemalloc_muzzy_decay_ms` | `FERROSA_JEMALLOC_MUZZY_DECAY_MS` | `arenas.muzzy_decay_ms`, `arena.<i>.muzzy_decay_ms` |
//!
//! The config file wins over the env var (`main.rs` bridges it). Unset or empty
//! keeps the compiled-in value. `-1` means never purge, `0` purge immediately.
//! A malformed value (not a whole number, or below `-1`) refuses startup by
//! name ([`validate_env`]).
//!
//! Things learned the hard way, all encoded below:
//!
//! - **`arenas.<knob>` only seeds arenas created later.** Arenas already in use
//!   keep their own `arena.<i>.<knob>`, and by the time the config file is read
//!   the runtime threads have allocated, so their arenas exist. Every initialized
//!   arena is set as well (`a_decay_knob_reaches_arenas_that_already_exist`).
//! - The root **`opt.*`** names carry only the startup values and are
//!   **read-only**: a write returns `EPERM` and changes nothing.
//! - Applying a knob is only proven by **reading it back**. Every write is
//!   re-read, and a mismatch is an error.
//! - `background_thread` is not exposed. It would move the purge off request
//!   threads, but jemalloc supports it only on some platforms (not macOS, where
//!   the mallctl node is absent); see the crate roadmap.

use std::ffi::{c_char, c_int, c_void, CString};

/// `mallctl(name, NULL, NULL, &value, len)` — write one `ssize_t` option.
///
/// # Safety
///
/// `value` must point to a value of the type and size the named option expects,
/// as documented in jemalloc's `mallctl(3)`. `oldp`/`oldlenp` are null because we
/// only ever write.
unsafe fn mallctl_write_ssize(name: &str, value: &mut i64) -> std::io::Result<()> {
    let cname = CString::new(name).expect("mallctl option name has no interior NUL");
    let rc: c_int = unsafe {
        tikv_jemalloc_sys::mallctl(
            cname.as_ptr() as *const c_char,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            value as *mut i64 as *mut c_void,
            std::mem::size_of::<i64>(),
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::from_raw_os_error(rc))
    }
}

/// `mallctl(name, &value, &len, NULL, 0)` — read a `T`-typed option.
///
/// # Safety
///
/// SAFETY: sound only when `T` is the type the named option has (`ssize_t` =
/// `i64`, `unsigned` = `u32`, `bool` = `bool`), because jemalloc writes that
/// type through `oldp`; the length is checked by jemalloc before it writes, so
/// a size mismatch is `EINVAL`, never a write past `value`.
unsafe fn mallctl_read<T: Copy + Default>(name: &str) -> std::io::Result<T> {
    let cname = CString::new(name).expect("mallctl option name has no interior NUL");
    let mut value = T::default();
    let mut len = std::mem::size_of::<T>();
    // SAFETY: `cname` is NUL-terminated and outlives the call; `value` and `len`
    // are live locals sized exactly for `T`, the buffer `mallctl` writes into.
    let rc: c_int = unsafe {
        tikv_jemalloc_sys::mallctl(
            cname.as_ptr() as *const c_char,
            &mut value as *mut T as *mut c_void,
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc == 0 {
        Ok(value)
    } else {
        Err(std::io::Error::from_raw_os_error(rc))
    }
}

/// Read an `ssize_t` option.
fn mallctl_read_ssize(name: &str) -> std::io::Result<i64> {
    // SAFETY: valid because this is only used with the decay option names, whose
    // C type is `ssize_t` (an `i64` here), so `T` matches the option.
    unsafe { mallctl_read::<i64>(name) }
}

/// Write one `ssize_t` decay option and prove it took by reading it back.
fn write_and_verify(name: &str, want: i64) -> Result<(), String> {
    // SAFETY: `want.clone()` is a fresh `i64` that outlives the call because it is
    // a temporary of this statement, and every name passed here is an `ssize_t`
    // decay option, so the pointed-to value has the size the option expects.
    unsafe { mallctl_write_ssize(name, &mut want.clone()) }
        .map_err(|e| format!("jemalloc: could not apply {name}={want}: {e}"))?;
    match mallctl_read_ssize(name) {
        Ok(got) if got == want => Ok(()),
        Ok(got) => Err(format!(
            "jemalloc: wrote {name}={want} but it reads back {got}; the change did not take effect"
        )),
        Err(e) => Err(format!(
            "jemalloc: wrote {name}={want} but could not read it back to verify: {e}"
        )),
    }
}

/// Apply one decay knob to future arenas and to every initialized arena.
/// Returns the number of existing arenas changed.
fn set_decay_everywhere(knob: &str, want: i64) -> Result<u32, String> {
    write_and_verify(&format!("arenas.{knob}"), want)?;
    // SAFETY: valid because `arenas.narenas` is declared `unsigned` in mallctl(3),
    // which is a `u32` on every target jemalloc builds for here.
    let narenas = unsafe { mallctl_read::<u32>("arenas.narenas") }
        .map_err(|e| format!("jemalloc: could not read arenas.narenas: {e}"))?;
    let mut applied = 0;
    for arena in 0..narenas {
        let name = format!("arena.{arena}.initialized");
        // SAFETY: valid because `arena.<i>.initialized` is declared `bool` in
        // mallctl(3), the same one-byte layout as Rust's `bool`.
        let initialized = unsafe { mallctl_read::<bool>(&name) }
            .map_err(|e| format!("jemalloc: could not read {name}: {e}"))?;
        if initialized {
            write_and_verify(&format!("arena.{arena}.{knob}"), want)?;
            applied += 1;
        }
    }
    Ok(applied)
}

/// The decay knobs: `(env var, mallctl knob)`.
const DECAY_KNOBS: [(&str, &str); 2] = [
    ("FERROSA_JEMALLOC_DIRTY_DECAY_MS", "dirty_decay_ms"),
    ("FERROSA_JEMALLOC_MUZZY_DECAY_MS", "muzzy_decay_ms"),
];

/// Parse a configured decay. `Ok(None)` for unset or empty (keep the
/// compiled-in value); an error, naming `env_key`, for anything that is not a
/// whole number of milliseconds of `-1` or more.
fn parse_decay(env_key: &str, raw: Option<&str>) -> Result<Option<i64>, String> {
    let Some(raw) = raw else { return Ok(None) };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    match trimmed.parse::<i64>() {
        Ok(ms) if ms >= -1 => Ok(Some(ms)),
        _ => Err(format!(
            "{env_key} = {raw:?} is not a decay in milliseconds (a whole number, -1 or more)"
        )),
    }
}

/// Refuse a malformed decay knob, by name, before anything is applied.
pub fn validate_env() -> Result<(), String> {
    for (env_key, _) in DECAY_KNOBS {
        parse_decay(env_key, std::env::var(env_key).ok().as_deref())?;
    }
    Ok(())
}

/// Apply the configured decay knobs to every arena and log each one. A no-op
/// when every knob is unset. An error means jemalloc refused or did not keep
/// a valid value; the caller refuses to start rather than run on a setting
/// nobody chose.
pub fn apply_from_env() -> Result<(), String> {
    for (env_key, knob) in DECAY_KNOBS {
        let Some(want) = parse_decay(env_key, std::env::var(env_key).ok().as_deref())? else {
            continue;
        };
        let arenas = set_decay_everywhere(knob, want)?;
        tracing::info!(
            knob,
            value_ms = want,
            existing_arenas = arenas,
            "jemalloc: applied decay to every arena"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::parse_decay;

    /// A decay knob must reach the arenas that already exist when it is
    /// applied, not only arenas created later. By the time `main` applies the
    /// config-file values the runtime threads have allocated, so their arenas
    /// (and arena 0, live from the first allocation) exist. Proven by reading
    /// `arena.0.<knob>` back through `mallctl`.
    #[test]
    fn a_decay_knob_reaches_arenas_that_already_exist() {
        let _ = vec![0u8; 64]; // arena 0 is live
        std::env::set_var("FERROSA_JEMALLOC_DIRTY_DECAY_MS", "4321");
        std::env::set_var("FERROSA_JEMALLOC_MUZZY_DECAY_MS", "1234");
        let applied = super::apply_from_env();
        std::env::remove_var("FERROSA_JEMALLOC_DIRTY_DECAY_MS");
        std::env::remove_var("FERROSA_JEMALLOC_MUZZY_DECAY_MS");
        applied.expect("valid decay values must apply");
        assert_eq!(
            super::mallctl_read_ssize("arena.0.dirty_decay_ms").unwrap(),
            4321,
            "arena 0 still runs its old dirty decay"
        );
        assert_eq!(
            super::mallctl_read_ssize("arena.0.muzzy_decay_ms").unwrap(),
            1234,
            "arena 0 still runs its old muzzy decay"
        );
    }

    #[test]
    fn decay_unset_or_empty_keeps_the_compiled_in_value() {
        assert_eq!(parse_decay("K", None), Ok(None));
        assert_eq!(parse_decay("K", Some("")), Ok(None));
        assert_eq!(parse_decay("K", Some("   ")), Ok(None));
    }

    #[test]
    fn decay_accepts_minus_one_zero_and_positive() {
        assert_eq!(parse_decay("K", Some("0")), Ok(Some(0)));
        assert_eq!(parse_decay("K", Some("-1")), Ok(Some(-1)));
        assert_eq!(parse_decay("K", Some(" 1000 ")), Ok(Some(1000)));
    }

    #[test]
    fn a_malformed_decay_is_refused_with_its_name() {
        for bad in ["nonsense", "1.5", "10ms", "1_000", "-2"] {
            let err = parse_decay("FERROSA_JEMALLOC_DIRTY_DECAY_MS", Some(bad)).unwrap_err();
            assert!(
                err.contains("FERROSA_JEMALLOC_DIRTY_DECAY_MS"),
                "{bad}: {err}"
            );
        }
    }
}
