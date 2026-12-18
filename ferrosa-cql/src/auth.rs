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

//! CQL-layer auth glue. Two concerns live here:
//!
//! 1. SASL PLAIN decode + role lookup (called from the STARTUP/AUTH_RESPONSE
//!    frame handlers in `server.rs`). The server sends AUTHENTICATE with
//!    the authenticator class name, the client responds with
//!    AUTH_RESPONSE containing a SASL PLAIN payload
//!    (`\0username\0password`), and the server validates via
//!    `ferrosa_schema::Schema::authenticate()`.
//! 2. Re-exports of the warn-mode soak types. The soak itself — the
//!    warn/permit decision, the `WARN` log line and the would-be-denial
//!    counters — lives in `ferrosa_schema::auth::permission`, beside
//!    `Schema::check_permission`, because that is where every permission
//!    decision is actually made (including the second, post-wait check a DDL
//!    runs at the point of mutation). See
//!    `specs/decisions/design-cql-role-auth-rollout.md` Sprint D.
//!
//!    [`enforce_permission`] is kept as the CQL-facing entry point onto that
//!    implementation; it is not the only way a check runs, so its presence is
//!    not evidence that a statement kind is authorized. The router calls
//!    `Schema::check_permission` directly in ~40 places.

use bytes::BufMut;

use ferrosa_schema::auth::permission::{Permission, Resource};
use ferrosa_schema::auth::role::AuthContext;
use ferrosa_schema::Schema;

use crate::error::CqlError;

/// The authenticator class name sent to drivers.
pub const AUTHENTICATOR_CLASS: &str = "org.apache.cassandra.auth.PasswordAuthenticator";

/// Maximum auth attempts before closing the connection.
pub const MAX_AUTH_ATTEMPTS: u32 = 3;

/// Parse a SASL PLAIN payload into (username, password).
///
/// SASL PLAIN format: `[authzid]\0<username>\0<password>`
/// The authzid (authorization identity) is ignored.
pub fn parse_sasl_plain(payload: &[u8]) -> Result<(&str, &str), CqlError> {
    let mut nulls = payload
        .iter()
        .enumerate()
        .filter(|(_, &b)| b == 0)
        .map(|(i, _)| i);

    let first = nulls
        .next()
        .ok_or_else(|| CqlError::Protocol("SASL PLAIN: missing null separator".into()))?;
    let second = nulls
        .next()
        .ok_or_else(|| CqlError::Protocol("SASL PLAIN: missing second null separator".into()))?;

    let username = std::str::from_utf8(&payload[first + 1..second])
        .map_err(|e| CqlError::Protocol(format!("SASL PLAIN: invalid UTF-8 username: {e}")))?;
    let password = std::str::from_utf8(&payload[second + 1..])
        .map_err(|e| CqlError::Protocol(format!("SASL PLAIN: invalid UTF-8 password: {e}")))?;

    Ok((username, password))
}

/// Encode the body of an AUTHENTICATE response frame.
///
/// Format: `[string authenticator_class]`
pub fn encode_authenticate_response() -> Vec<u8> {
    let mut buf = Vec::with_capacity(2 + AUTHENTICATOR_CLASS.len());
    buf.put_u16(AUTHENTICATOR_CLASS.len() as u16);
    buf.extend_from_slice(AUTHENTICATOR_CLASS.as_bytes());
    buf
}

/// Encode the body of an AUTH_SUCCESS response frame (empty token).
pub fn encode_auth_success() -> Vec<u8> {
    // [int length][-1 for null token]
    (-1i32).to_be_bytes().to_vec()
}

// ── Permission enforcement with warn-mode escape hatch ──────────────────

// The warn-mode soak itself — the decision, the log line and the would-be-denial
// counters — lives in `ferrosa_schema::auth::permission`, beside
// `Schema::check_permission`, because that is where every permission decision is
// actually made. It used to live here, in a helper the router called from
// nowhere: the counters and the log were correct but nothing reached them, so a
// `FERROSA_AUTH_WARN=true` node denied exactly like an enforcing one and
// `/api/observability/auth_warn_denials` always reported zero.
//
// These re-exports keep the existing CQL-facing API (and the tests and the web
// handler that use it) pointed at the one implementation.

pub use ferrosa_schema::auth::permission::{
    record_warn_denial, warn_denial_stats, WarnDenialSnapshot,
};

/// Test-only: clear all counters.
#[doc(hidden)]
pub fn __clear_warn_denial_counters_for_tests() {
    ferrosa_schema::auth::permission::__clear_warn_denial_counters_for_tests();
}

/// Enforce a CQL permission check with an optional warn-mode escape hatch.
///
/// Thin wrapper over `ferrosa_schema`'s one implementation, kept because
/// callers in this crate and its tests reference it by name. The decision, the
/// `WARN` log line and the counter bump all happen inside
/// `Schema::check_permission`, so a warning emitted here always corresponds to
/// a request that really was permitted — a detail that matters when the same
/// statement is also re-checked deeper in the schema at the point of mutation.
///
/// - If the schema grants the permission: `Ok(())`.
/// - If denied and `auth_warn == false`: `Err(CqlError::Unauthorized(..))`.
/// - If denied and `auth_warn == true`: emit a `WARN` log line, bump the
///   counter, and return `Ok(())`. The request then proceeds as if permitted.
///   This is the soak described in Sprint D of
///   `specs/decisions/design-cql-role-auth-rollout.md`.
pub fn enforce_permission(
    schema: &Schema,
    ctx: &AuthContext,
    perm: Permission,
    resource: &Resource,
    auth_warn: bool,
) -> Result<(), CqlError> {
    ferrosa_schema::auth::permission::check_permission_with_warn_mode(
        &schema.snapshot(),
        ctx,
        perm,
        resource,
        auth_warn,
    )
    .map_err(CqlError::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_sasl_plain_valid() {
        let payload = b"\0cassandra\0cassandra";
        let (user, pass) = parse_sasl_plain(payload).unwrap();
        assert_eq!(user, "cassandra");
        assert_eq!(pass, "cassandra");
    }

    #[test]
    fn parse_sasl_plain_with_authzid() {
        let payload = b"ignored\0user\0pass";
        let (user, pass) = parse_sasl_plain(payload).unwrap();
        assert_eq!(user, "user");
        assert_eq!(pass, "pass");
    }

    #[test]
    fn parse_sasl_plain_empty_password() {
        let payload = b"\0user\0";
        let (user, pass) = parse_sasl_plain(payload).unwrap();
        assert_eq!(user, "user");
        assert_eq!(pass, "");
    }

    #[test]
    fn parse_sasl_plain_no_null() {
        let payload = b"no nulls here";
        assert!(parse_sasl_plain(payload).is_err());
    }

    #[test]
    fn authenticator_class_name() {
        assert_eq!(
            AUTHENTICATOR_CLASS,
            "org.apache.cassandra.auth.PasswordAuthenticator"
        );
    }

    #[test]
    fn encode_authenticate_body() {
        let body = encode_authenticate_response();
        let len = u16::from_be_bytes([body[0], body[1]]) as usize;
        let class = std::str::from_utf8(&body[2..2 + len]).unwrap();
        assert_eq!(class, AUTHENTICATOR_CLASS);
    }
}
