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

//! How the real-process harnesses settle a CREATE whose commit was not
//! confirmed in time (`common/ddl.rs`, t_3fc83f5a).

mod common;

use std::cell::RefCell;
use std::time::Duration;

use common::ddl::create_confirmed;

/// The texts are what the node sends; `ferrosa-cluster/src/error.rs` owns them.
const UNCONFIRMED: &str = "SQLSTATE 58000 CREATE TABLE failed: DDL proposal not agreed: \
     CreateTable public.t was accepted by the Raft leader but was not committed within 5000ms \
     (waited 5001ms, quorum required=2, alive=1); the DDL is unconfirmed, retry it";
const FORMING: &str = "DDL unavailable: cluster formation in progress, no Raft leader elected \
     within 5000ms (waited 5000ms); the DDL was not applied, retry it";
const NO_SCHEMA: &str = "SQLSTATE 3F000 schema \"public\" does not exist (detail None)";
const EXISTS: &str = "SQLSTATE 42P07 relation \"t\" already exists (detail None)";

/// Plays `replies` one per attempt, the last one for ever. Returns the outcome
/// and the number of attempts.
async fn play(replies: &[Result<(), &str>]) -> (Result<(), String>, usize) {
    let attempts = RefCell::new(0usize);
    let outcome = create_confirmed(Duration::from_secs(120), || {
        let reply = replies[(*attempts.borrow()).min(replies.len() - 1)];
        *attempts.borrow_mut() += 1;
        async move { reply.map_err(str::to_string) }
    })
    .await;
    let attempts = *attempts.borrow();
    (outcome, attempts)
}

#[tokio::test(start_paused = true)]
async fn an_unconfirmed_create_that_committed_is_a_success() {
    for exists in [
        EXISTS,
        "server error: keyspace already exists: relay_probe_1",
    ] {
        let (outcome, attempts) = play(&[Err(UNCONFIRMED), Err(exists)]).await;
        assert_eq!(outcome, Ok(()), "{exists}");
        assert_eq!(attempts, 2);
    }
}

#[tokio::test(start_paused = true)]
async fn an_unconfirmed_create_that_did_not_commit_is_sent_again() {
    let (outcome, attempts) = play(&[Err(UNCONFIRMED), Err(UNCONFIRMED), Ok(())]).await;
    assert_eq!((outcome, attempts), (Ok(()), 3));
}

/// Nobody left this CREATE unconfirmed, so the object is someone else's.
#[tokio::test(start_paused = true)]
async fn an_object_this_create_did_not_make_is_a_conflict() {
    let (outcome, attempts) = play(&[Err(EXISTS)]).await;
    assert_eq!((outcome, attempts), (Err(EXISTS.to_string()), 1));
    let (outcome, attempts) = play(&[Err(FORMING), Err(EXISTS)]).await;
    assert_eq!((outcome, attempts), (Err(EXISTS.to_string()), 2));
}

/// The node says these did not apply: the cluster or its default schema is
/// still being set up.
#[tokio::test(start_paused = true)]
async fn a_create_refused_while_the_cluster_forms_is_sent_again() {
    let (outcome, attempts) = play(&[Err(FORMING), Err(NO_SCHEMA), Ok(())]).await;
    assert_eq!((outcome, attempts), (Ok(()), 3));
}

#[tokio::test(start_paused = true)]
async fn any_other_error_fails_at_once() {
    let error = "SQLSTATE 42601 syntax error";
    let (outcome, attempts) = play(&[Err(error), Ok(())]).await;
    assert_eq!((outcome, attempts), (Err(error.to_string()), 1));
}

#[tokio::test(start_paused = true)]
async fn a_create_that_never_settles_fails_with_its_last_error() {
    let (outcome, attempts) = play(&[Err(UNCONFIRMED)]).await;
    assert_eq!(outcome, Err(UNCONFIRMED.to_string()));
    assert!(attempts > 1, "{attempts}");
}
