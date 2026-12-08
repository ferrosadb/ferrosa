//! `tracing` with logging disabled, for the Lean extraction only.
//!
//! scripts/lean_gap_report.py patches this crate in for `tracing` for the length of one
//! charon run, and restores Cargo.lock afterwards. It never reaches a real build.
//!
//! Every item of the real crate is re-exported, so the dependency graph builds unchanged.
//! Only the macros that register a callsite are replaced:
//! - the event macros expand to `()`;
//! - the span macros expand to a disabled span;
//! - the `enabled` family expands to `false`.
//!
//! A callsite is two statics that refer to each other, and it carries its message as
//! `&dyn Value`. Aeneas cannot translate either, so every function that logs used to
//! extract as `sorry`.
//!
//! What the extraction then proves is the path where logging is disabled. Macro field
//! arguments are not extracted, so their side effects are not either. That matches tracing,
//! which evaluates fields lazily and skips them when the callsite is disabled.

pub use tracing_real::*;

#[macro_export]
macro_rules! event {
    ($($tokens:tt)*) => {
        ()
    };
}

#[macro_export]
macro_rules! trace {
    ($($tokens:tt)*) => {
        ()
    };
}

#[macro_export]
macro_rules! debug {
    ($($tokens:tt)*) => {
        ()
    };
}

#[macro_export]
macro_rules! info {
    ($($tokens:tt)*) => {
        ()
    };
}

#[macro_export]
macro_rules! warn {
    ($($tokens:tt)*) => {
        ()
    };
}

#[macro_export]
macro_rules! error {
    ($($tokens:tt)*) => {
        ()
    };
}

#[macro_export]
macro_rules! span {
    ($($tokens:tt)*) => {
        $crate::Span::none()
    };
}

#[macro_export]
macro_rules! trace_span {
    ($($tokens:tt)*) => {
        $crate::Span::none()
    };
}

#[macro_export]
macro_rules! debug_span {
    ($($tokens:tt)*) => {
        $crate::Span::none()
    };
}

#[macro_export]
macro_rules! info_span {
    ($($tokens:tt)*) => {
        $crate::Span::none()
    };
}

#[macro_export]
macro_rules! warn_span {
    ($($tokens:tt)*) => {
        $crate::Span::none()
    };
}

#[macro_export]
macro_rules! error_span {
    ($($tokens:tt)*) => {
        $crate::Span::none()
    };
}

#[macro_export]
macro_rules! enabled {
    ($($tokens:tt)*) => {
        false
    };
}

#[macro_export]
macro_rules! event_enabled {
    ($($tokens:tt)*) => {
        false
    };
}

#[macro_export]
macro_rules! span_enabled {
    ($($tokens:tt)*) => {
        false
    };
}
