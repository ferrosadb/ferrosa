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

//! Runs a property written with plain assertions over generated input.
//!
//! `proptest!` hands the test body a closure returning `TestCaseError`, which is
//! 32 bytes and over this workspace's `large-error-threshold`. A test that only
//! asserts does not need that type, so [`check`] generates and shrinks here.
//!
//! Correctness: every case is run, a failing case is reduced to a smaller failing
//! one within `MAX_SHRINK_STEPS`, and the reduced input is printed and fails the
//! test with its own assertion message.
//!
//! Last revised: 2026-12-17
//! Last changed: first version.

use std::panic::{catch_unwind, AssertUnwindSafe};

use proptest::strategy::{Strategy, ValueTree};
use proptest::test_runner::TestRunner;

/// Most inputs tried while reducing a failing one.
const MAX_SHRINK_STEPS: usize = 2_000;

/// Run `property` on `cases` values of `strategy`, freshly seeded each run.
///
/// # Panics
/// When `property` panics on any of them, after printing the reduced input.
pub fn check<S: Strategy>(cases: u32, strategy: &S, property: impl Fn(S::Value)) {
    let mut runner = TestRunner::default();
    let fails = |value| catch_unwind(AssertUnwindSafe(|| property(value))).is_err();
    for case in 0..cases {
        let Ok(mut tree) = strategy.new_tree(&mut runner) else {
            panic!("case {case}: the strategy produced no value");
        };
        if !fails(tree.current()) {
            continue;
        }
        reduce(&mut tree, &fails);
        eprintln!("case {case} fails; reduced input: {:#?}", tree.current());
        property(tree.current());
        panic!(
            "case {case} failed, then passed on the same input: the property is not deterministic"
        );
    }
}

/// Leave `tree` on the smallest failing value found.
fn reduce<T: ValueTree>(tree: &mut T, fails: &impl Fn(T::Value) -> bool) {
    let mut failing = true;
    for _ in 0..MAX_SHRINK_STEPS {
        let moved = if failing {
            tree.simplify()
        } else {
            tree.complicate()
        };
        if !moved {
            break;
        }
        failing = fails(tree.current());
    }
    // `complicate` steps back towards the last failing value.
    while !failing && tree.complicate() {
        failing = fails(tree.current());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};

    #[test]
    fn a_property_that_holds_is_run_on_every_case() {
        let ran = Cell::new(0);
        check(50, &(0u32..10), |v| {
            assert!(v < 10);
            ran.set(ran.get() + 1);
        });
        assert_eq!(ran.get(), 50);
    }

    #[test]
    fn a_failing_input_is_reduced_to_the_smallest_one() {
        let last = RefCell::new(None);
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            check(200, &(0u32..10_000), |v| {
                *last.borrow_mut() = Some(v);
                assert!(v < 100, "too large");
            });
        }));
        let panic = outcome.expect_err("the property does not hold");
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"too large"));
        assert_eq!(*last.borrow(), Some(100));
    }
}
