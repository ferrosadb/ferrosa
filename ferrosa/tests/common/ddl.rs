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

//! Creating an object through a replicated DDL whose outcome can be unknown.
//!
//! A DDL has one 5 s budget to commit (`DDL_AGREEMENT_TIMEOUT`). Past it the
//! node answers "the DDL is unconfirmed, retry it", and the proposal may still
//! commit. The retry of such a CREATE then finds the object it made itself:
//! that is success, not a conflict (t_3fc83f5a). Only then: "already exists" on
//! a CREATE that was never left unconfirmed is a real conflict, and any error
//! that does not say to retry is the test's failure, reported at once.

use std::future::Future;
use std::time::Duration;
use tokio::time::Instant;

/// The proposal was accepted and may still commit.
const UNCONFIRMED: &str = "the DDL is unconfirmed, retry it";

/// The node says the CREATE did not apply, and why that will pass: no Raft
/// leader yet, or the default schema is still being created at boot.
const NOT_APPLIED: [&str; 2] = ["the DDL was not applied, retry it", "SQLSTATE 3F000"];

const EXISTS: &str = "already exists";

/// Runs `attempt` (one CREATE) until its object exists, for at most `budget`.
/// `attempt` reports an error as the text the client received.
pub async fn create_confirmed<F, Fut>(budget: Duration, mut attempt: F) -> Result<(), String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    let deadline = Instant::now() + budget;
    let mut unconfirmed = false;
    // Ends at the deadline at the latest.
    loop {
        let Err(error) = attempt().await else {
            return Ok(());
        };
        if unconfirmed && error.contains(EXISTS) {
            return Ok(());
        }
        unconfirmed |= error.contains(UNCONFIRMED);
        let retryable =
            error.contains(UNCONFIRMED) || NOT_APPLIED.iter().any(|text| error.contains(text));
        if !retryable || Instant::now() >= deadline {
            return Err(error);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}
