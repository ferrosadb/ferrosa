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

//! CQL permission enforcement on the query path.
//!
//! The permission model (`GRANT`/`REVOKE`, `check_permission`, role hierarchy)
//! and the router's per-handler checks both existed, but two statement kinds
//! reached an execution path with no check at all:
//!
//! - `EXPLAIN <select>` returned the chosen scan plan — and, with it, whether
//!   the table exists and which index the query would use — to a role holding
//!   no grant on the table. `route_explain` reads `snap.tables` directly and
//!   never asked for `SELECT`.
//! - The warn-mode soak (`FERROSA_AUTH_WARN`) was inert. The flag was written at
//!   startup and read by no enforcement path: every check called
//!   `Schema::check_permission` directly, the only warn-aware helper
//!   (`ferrosa_cql::auth::enforce_permission`) had no caller in production, and
//!   the warn accounting lived in a crate `ferrosa-schema` could not see. A
//!   `FERROSA_AUTH_WARN=true` node therefore denied exactly like an enforcing
//!   one, and `/api/observability/auth_warn_denials` always reported zero.
//!
//! Every test below is behavioural: each asserts what a client sees, and each of
//! the two marked "regression" printed a failure before the fix. The remaining
//! two are the negative controls that keep the pair from drifting.

use std::sync::Arc;

use ferrosa_cluster::consistency::ConsistencyLevel;
use ferrosa_cql::ast::Statement;
use ferrosa_cql::auth::{__clear_warn_denial_counters_for_tests, warn_denial_stats};
use ferrosa_cql::error::CqlError;
use ferrosa_cql::router::{route, RequestContext, SharedState};
use ferrosa_schema::auth::role::AuthContext;

fn superuser() -> AuthContext {
    AuthContext {
        role: "cassandra".into(),
        is_superuser: true,
        must_change_password: false,
    }
}

fn role(name: &str) -> AuthContext {
    AuthContext {
        role: name.into(),
        is_superuser: false,
        must_change_password: false,
    }
}

fn ctx<'a>(auth: &'a AuthContext) -> RequestContext<'a> {
    RequestContext {
        auth,
        current_keyspace: &None,
        consistency: ConsistencyLevel::One,
        serial_consistency: None,
        paging: ferrosa_cql::paging::PagingParams::default(),
        client_address: "127.0.0.1:40000".into(),
        protocol_version: 4,
    }
}

async fn run(state: &Arc<SharedState>, auth: &AuthContext, cql: &str) -> Result<(), CqlError> {
    let c = ctx(auth);
    let stmt: Statement =
        ferrosa_cql::parser::parse(cql).unwrap_or_else(|e| panic!("parse `{cql}`: {e}"));
    route(state, &c, stmt).await.map(|_| ())
}

/// A standalone node whose schema carries `warn_mode`, i.e. the state a node
/// started with `FERROSA_AUTH_WARN=<warn>` has.
///
/// `Schema::set_auth_warn_mode` is the same seam `ferrosa/src/main.rs` uses at
/// startup, so this fixture exercises the production wiring rather than a
/// parallel test-only flag.
fn state_with_auth_warn(dir: &std::path::Path, warn: bool) -> Arc<SharedState> {
    let state = ferrosa_cql::test_util::standalone_for_test(dir);
    state.engine.register_system_tables().unwrap();
    state.schema.set_auth_warn_mode(warn);
    state
}

/// Keyspaces `a` and `b`, a `t(v int)` table in each, one row in each, and a
/// `granted` role holding `SELECT ON KEYSPACE a` only.
///
/// Keyspace-level `SELECT` on `a` is deliberately the grant: it is the exact
/// shape the rollout's `ddl/100_roles.cql` uses, and it exercises the resource
/// hierarchy (`Keyspace(a)` must cover `Table(a, t)` and must NOT cover
/// `Table(b, t)`).
async fn fixture(warn: bool) -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let state = state_with_auth_warn(dir.path(), warn);
    let admin = superuser();
    for cql in [
        "CREATE KEYSPACE a WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
        "CREATE KEYSPACE b WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
        "CREATE TABLE a.t (k int PRIMARY KEY, v int)",
        "CREATE TABLE b.t (k int PRIMARY KEY, v int)",
        "INSERT INTO a.t (k, v) VALUES (1, 1)",
        "INSERT INTO b.t (k, v) VALUES (1, 1)",
        "CREATE ROLE granted WITH PASSWORD = 'p' AND LOGIN = true",
        "GRANT SELECT ON KEYSPACE a TO granted",
    ] {
        run(&state, &admin, cql)
            .await
            .unwrap_or_else(|e| panic!("fixture `{cql}`: {e}"));
    }
    (state, dir)
}

/// The grant is honoured: `granted` reads `a.t` and is refused `b.t` with the
/// same "lacks SELECT" shape every other handler produces.
///
/// This is the brief's suggested control. It passes both before and after the
/// fix — the data path was already enforced — and it is kept as the guard that
/// the fix did not break the case that already worked.
#[tokio::test]
#[serial_test::serial(warn_counters)]
async fn keyspace_select_grant_is_honoured_on_the_table_in_and_denied_outside_it() {
    let (state, _dir) = fixture(false).await;
    let granted = role("granted");

    run(&state, &granted, "SELECT * FROM a.t")
        .await
        .expect("SELECT ON KEYSPACE a must permit reading a.t");

    match (run(&state, &granted, "SELECT * FROM b.t").await).map_err(CqlError::into_kind) {
        Err(ferrosa_cql::error::CqlErrorKind::Unauthorized(msg)) => assert!(
            msg.contains("granted") && msg.contains("SELECT") && msg.contains("b.t"),
            "denial must name the role, the permission and the table; got {msg}"
        ),
        other => panic!("SELECT ON KEYSPACE a must NOT permit reading b.t, got {other:?}"),
    }
}

/// `EXPLAIN <select>` is a read of the table's plan, so it needs the same
/// `SELECT` the statement it describes needs.
///
/// Before the fix `route_explain` read `snap.tables` and answered regardless of
/// grants, so a role with no grant on `b.t` learned that the table exists, its
/// primary key, and which index the query would use. It must be refused with the
/// same "lacks SELECT" shape as the SELECT itself.
#[tokio::test]
#[serial_test::serial(warn_counters)]
async fn explain_requires_select_on_the_table_it_describes() {
    let (state, _dir) = fixture(false).await;
    let granted = role("granted");

    // The grant holder may plan a query against the table it can read ...
    run(&state, &granted, "EXPLAIN SELECT * FROM a.t")
        .await
        .expect("EXPLAIN of a table the role may SELECT must be permitted");

    // ... and must not plan one against a table it cannot read. A missing
    // refusal here is the leak: the plan discloses table existence, key layout
    // and index choice.
    match (run(&state, &granted, "EXPLAIN SELECT * FROM b.t").await).map_err(CqlError::into_kind) {
        Err(ferrosa_cql::error::CqlErrorKind::Unauthorized(msg)) => assert!(
            msg.contains("granted") && msg.contains("SELECT") && msg.contains("b.t"),
            "EXPLAIN denial must name the role, the permission and the table; got {msg}"
        ),
        other => panic!(
            "EXPLAIN of a table the role has no SELECT on must be refused with Unauthorized \
             (it discloses table existence, key layout and index choice), got {other:?}"
        ),
    }
}

/// With `auth_warn` set, a would-be denial is a loud `WARN` and the statement
/// still runs — the soak the rollout's Sprint D requires before enforcement
/// bites.
///
/// Before the fix `SessionCore.auth_warn` was written at startup and read by no
/// router call site, so a `FERROSA_AUTH_WARN=true` node denied exactly like an
/// enforcing one and the counter the observability endpoint reports stayed at
/// zero. That made the documented soak a no-op: an operator who turned it on to
/// find their un-granted consumers saw nothing and learned nothing.
#[tokio::test]
#[serial_test::serial(warn_counters)]
async fn warn_mode_permits_a_would_be_denial_and_counts_it() {
    __clear_warn_denial_counters_for_tests();
    let (state, _dir) = fixture(true).await;
    let denied = role("granted");

    assert!(
        state.schema.auth_warn_mode(),
        "fixture must build a schema in warn mode"
    );

    // No SELECT on b.t — in enforcement mode this is `Unauthorized`.
    run(&state, &denied, "SELECT * FROM b.t")
        .await
        .expect("warn mode must PERMIT the statement it would otherwise deny");

    // MODIFY on b.t is likewise denied in enforcement mode.
    run(&state, &denied, "INSERT INTO b.t (k, v) VALUES (2, 2)")
        .await
        .expect("warn mode must PERMIT a write it would otherwise deny");

    let stats = warn_denial_stats();
    assert_eq!(
        stats.total, 2,
        "each permitted would-be denial must be counted so the soak surfaces its \
         consumers; got {stats:?}"
    );
    assert_eq!(
        stats.by_role.get("granted").copied(),
        Some(2),
        "counters must attribute the denials to the role; got {stats:?}"
    );
    assert_eq!(
        stats.by_resource.get("table b.t").copied(),
        Some(2),
        "counters must attribute the denials to the resource; got {stats:?}"
    );
}

/// The soak must be an OBSERVATION mode, not a hole: with `auth_warn` off the
/// same statements are refused and nothing is counted.
///
/// Pinned next to the warn-mode test so the pair cannot drift — one flipping
/// `auth_warn` to `true` in the default fixture would make every other auth test
/// in the workspace silently permissive.
#[tokio::test]
#[serial_test::serial(warn_counters)]
async fn enforcing_mode_still_denies_and_keeps_the_warn_counter_at_zero() {
    __clear_warn_denial_counters_for_tests();
    let (state, _dir) = fixture(false).await;
    let granted = role("granted");

    assert!(
        !state.schema.auth_warn_mode(),
        "fixture must build a schema out of warn mode (enforcing)"
    );

    assert!(
        matches!(
            run(&state, &granted, "SELECT * FROM b.t")
                .await
                .map_err(CqlError::into_kind),
            Err(ferrosa_cql::error::CqlErrorKind::Unauthorized(_))
        ),
        "enforcement mode must deny"
    );
    assert!(
        matches!(
            run(&state, &granted, "INSERT INTO b.t (k, v) VALUES (2, 2)")
                .await
                .map_err(CqlError::into_kind),
            Err(ferrosa_cql::error::CqlErrorKind::Unauthorized(_))
        ),
        "enforcement mode must deny"
    );
    assert_eq!(
        warn_denial_stats().total,
        0,
        "a denial that is returned to the client is not a would-be denial and must \
         not be counted; got {:?}",
        warn_denial_stats()
    );
}

/// Captures `tracing` output in memory so a test can assert on the soak's log
/// line, which is the operator-facing half of warn mode.
#[derive(Clone, Default)]
struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

struct CapturedLogWriter(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .expect("log capture buffer poisoned")
            .extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLogs {
    type Writer = CapturedLogWriter;
    fn make_writer(&'a self) -> Self::Writer {
        CapturedLogWriter(Arc::clone(&self.0))
    }
}

impl CapturedLogs {
    fn contents(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().expect("log capture buffer poisoned")).into_owned()
    }
}

/// The full soak on one live node, through `route`: with `FERROSA_AUTH_WARN`
/// on, a would-be denial is permitted AND logged as `auth: WARN MODE` naming the
/// role, permission and resource; flipping the flag off on the same schema makes
/// the identical statement a refusal, with no further warn line.
///
/// The flip is on the same `Schema` (not a second fixture) because that is the
/// rollout's last step: an operator who has watched the soak turns enforcement
/// on, and the statements the soak reported must start failing.
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(warn_counters)]
async fn warn_mode_logs_the_would_be_denial_and_flipping_it_off_refuses() {
    __clear_warn_denial_counters_for_tests();
    let (state, _dir) = fixture(true).await;
    let granted = role("granted");

    let logs = CapturedLogs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    run(&state, &granted, "SELECT * FROM b.t")
        .await
        .expect("warn mode must PERMIT the statement it would otherwise deny");
    let soak = logs.contents();
    let line = soak
        .lines()
        .find(|l| l.contains("auth: WARN MODE"))
        .unwrap_or_else(|| panic!("warn mode must log `auth: WARN MODE`; got:\n{soak}"));
    assert!(
        line.contains("granted") && line.contains("SELECT") && line.contains("b.t"),
        "the soak line must name the role, the permission and the resource; got: {line}"
    );
    assert_eq!(
        warn_denial_stats().total,
        1,
        "the permitted denial is counted"
    );

    state.schema.set_auth_warn_mode(false);
    match (run(&state, &granted, "SELECT * FROM b.t").await).map_err(CqlError::into_kind) {
        Err(ferrosa_cql::error::CqlErrorKind::Unauthorized(msg)) => assert!(
            msg.contains("granted") && msg.contains("b.t"),
            "the refusal must name the role and the table; got {msg}"
        ),
        other => panic!(
            "with FERROSA_AUTH_WARN flipped off the statement must be refused, got {other:?}"
        ),
    }
    let after = logs.contents();
    assert_eq!(
        after.matches("auth: WARN MODE").count(),
        1,
        "an enforced refusal must not log a soak line; got:\n{after}"
    );
    assert_eq!(
        warn_denial_stats().total,
        1,
        "an enforced refusal must not be counted as a would-be denial"
    );
}
