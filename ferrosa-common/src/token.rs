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

//! Token type representing a position on the Murmur3 hash ring.
//!
//! A [`Token`] wraps an `i64` produced by [`murmur3::hash3_x64_128`](crate::murmur3::hash3_x64_128).
//! The full `i64::MIN..=i64::MAX` range is used, matching Cassandra's `LongToken`.
//! Tokens determine data placement: which node owns a partition and where it
//! appears in SSTables.

/// Position on the Murmur3 hash ring.
///
/// Wraps an `i64` produced by `murmur3::hash3_x64_128`. The full range
/// `i64::MIN..=i64::MAX` is used, matching Cassandra's `LongToken`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Token(pub i64);

impl Token {
    pub const MIN: Token = Token(i64::MIN);
    pub const MAX: Token = Token(i64::MAX);

    /// Compute the token for a raw partition key by hashing with Murmur3.
    ///
    /// ```
    /// use ferrosa_common::Token;
    ///
    /// let token = Token::from_key(b"hello");
    /// assert_eq!(token, Token::from_key(b"hello")); // deterministic
    /// assert_ne!(token, Token::from_key(b"world")); // different keys differ
    /// ```
    pub fn from_key(key: &[u8]) -> Token {
        let (h1, _) = crate::murmur3::hash3_x64_128(key, 0);
        Token(h1)
    }
}

impl std::fmt::Display for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn min_and_max() {
        assert_eq!(Token::MIN.0, i64::MIN);
        assert_eq!(Token::MAX.0, i64::MAX);
        assert!(Token::MIN < Token::MAX);
    }

    #[test]
    fn from_key_deterministic() {
        let a = Token::from_key(b"hello");
        let b = Token::from_key(b"hello");
        assert_eq!(a, b);
    }

    #[test]
    fn from_key_different_keys_differ() {
        let a = Token::from_key(b"hello");
        let b = Token::from_key(b"world");
        assert_ne!(a, b);
    }

    #[test]
    fn from_empty_key() {
        let t = Token::from_key(b"");
        assert_eq!(t, Token(0));
    }

    #[test]
    fn ordering_matches_i64() {
        let a = Token(-100);
        let b = Token(0);
        let c = Token(100);
        assert!(a < b);
        assert!(b < c);
    }
}
