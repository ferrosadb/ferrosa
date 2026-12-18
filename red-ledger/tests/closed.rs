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

//! Reds that have a closing test but are still listed as red.
//!
//! A closing test lives in the crate that owns the code and carries the red's name. Once it exists,
//! the Lean item is flipped to `.met` and the generator drops the row from [`red_ledger::REDS`].
//! `CLOSED` lists the names whose closing tests have landed; a name in both lists is the state where
//! somebody has written the test but not closed the ledger.

use red_ledger::REDS;

/// Names of reds whose closing test has landed in the owning crate.
const CLOSED: &[&str] = &[
    // ferrosa-storage/src/commitlog/v2_integration_tests.rs:
    // `the_engine_quarantines_a_failed_section_instead_of_stopping`, `v2_quarantine_keeps_every_byte`.
    "storage_commitlogframe__code_the_engine_quarantines_a_failed_section_instead_of_stopping",
];

#[test]
fn a_closed_red_is_no_longer_listed_as_red() {
    for name in CLOSED {
        assert!(
            !REDS.iter().any(|red| red.name == *name),
            "{name} has a closing test, but the Lean ledger still lists it as red — close the \
             claim in the specification so the row leaves the table"
        );
    }
}
