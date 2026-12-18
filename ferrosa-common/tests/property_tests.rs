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

//! Property-based tests for ferrosa-common types.

// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]

use ferrosa_common::murmur3::hash3_x64_128;
use ferrosa_common::{DecoratedKey, PartitionKey, Token};
use proptest::prelude::*;

proptest! {
    /// Murmur3 is deterministic: same input always produces same output.
    #[test]
    fn murmur3_deterministic(data: Vec<u8>, seed: i64) {
        let a = hash3_x64_128(&data, seed);
        let b = hash3_x64_128(&data, seed);
        prop_assert_eq!(a, b);
    }

    /// Token::from_key is deterministic.
    #[test]
    fn token_from_key_deterministic(key: Vec<u8>) {
        let a = Token::from_key(&key);
        let b = Token::from_key(&key);
        prop_assert_eq!(a, b);
    }

    /// DecoratedKey ordering is consistent: token-first, then key bytes.
    #[test]
    fn decorated_key_ordering_consistent(
        key_a: Vec<u8>,
        key_b: Vec<u8>,
    ) {
        let dk_a = DecoratedKey::new(PartitionKey::new(key_a));
        let dk_b = DecoratedKey::new(PartitionKey::new(key_b));

        // Ordering must be total and consistent
        let cmp_ab = dk_a.cmp(&dk_b);
        let cmp_ba = dk_b.cmp(&dk_a);
        prop_assert_eq!(cmp_ab, cmp_ba.reverse());

        // Token comparison drives the primary order
        if dk_a.token != dk_b.token {
            prop_assert_eq!(cmp_ab, dk_a.token.cmp(&dk_b.token));
        }
    }

    /// DecoratedKey::filter_hash h1 always equals the token value.
    #[test]
    fn filter_hash_h1_equals_token(key: Vec<u8>) {
        let dk = DecoratedKey::new(PartitionKey::new(key));
        let (h1, _h2) = dk.filter_hash();
        prop_assert_eq!(h1, dk.token.0);
    }
}
