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

//! Partition key types: [`PartitionKey`] (raw bytes) and [`DecoratedKey`]
//! (key + cached token).
//!
//! [`DecoratedKey`] is the primary key type throughout the storage engine.
//! It pairs raw partition key bytes with their Murmur3 token, computed once
//! at construction. Ordering is by token first, then by raw key bytes for
//! tie-breaking (matching Cassandra's `DecoratedKey.compareTo`).
//!
//! # Bloom Filter Integration
//!
//! [`DecoratedKey::filter_hash`] returns both `(h1, h2)` from Murmur3 for
//! Bloom filter double-hashing in `ferrosa-sstable`.

use std::cmp::Ordering;

use crate::cell_bytes::{CellBytes, CellBytesMut};
use crate::Token;

/// Raw partition key bytes.
///
/// For simple partition keys, this is the CQL-serialized value of the
/// partition column. For composite keys, it's the length-prefixed
/// concatenation of component values (serialization handled by ferrosa-cql).
///
/// The bytes are immutable and shared: a clone bumps a reference count and
/// never copies them (t_7a1e2cc3). A key is held in several places at once —
/// the memtable's index and its partition, every read result, each replica a
/// coordinator fans a write out to — and each of those used to be a heap
/// allocation plus a copy. Building a key from a `Vec` adopts the vector's
/// buffer; only [`From<&[u8]>`] copies, once. Equality, ordering, hashing and
/// `Debug` depend only on the bytes, exactly as they did for `Vec<u8>`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PartitionKey(CellBytes);

impl PartitionKey {
    /// A key that adopts `data`'s buffer: no copy.
    pub fn new(data: Vec<u8>) -> Self {
        Self(CellBytes::from(data))
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_slice()
    }

    /// The key's bytes as a vector: moves the buffer out when this is the
    /// key's only holder, copies it when the key is shared.
    pub fn into_bytes(self) -> Vec<u8> {
        self.0.into_vec()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Heap bytes behind this key: its shared owner and the bytes' buffer at
    /// capacity. Clones share them, so charge them once per key, not once per
    /// holder (a memtable's index and partition hold one key between them).
    pub fn retained_heap_bytes(&self) -> usize {
        self.0.retained_heap_bytes()
    }
}

impl Ord for PartitionKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.as_slice().cmp(other.0.as_slice())
    }
}

impl PartialOrd for PartitionKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl From<Vec<u8>> for PartitionKey {
    fn from(data: Vec<u8>) -> Self {
        Self::new(data)
    }
}

impl From<&[u8]> for PartitionKey {
    /// One copy of `data`; a short key is stored inline in its one allocation.
    fn from(data: &[u8]) -> Self {
        let mut bytes = CellBytesMut::default();
        bytes.resize(data.len(), 0);
        bytes.as_mut().copy_from_slice(data);
        Self(bytes.freeze())
    }
}

/// A partition key decorated with its token (position on the hash ring).
///
/// The token is computed once via Murmur3 and cached. DecoratedKey is the
/// primary key type used throughout the storage engine — it determines
/// both which node owns the partition and where it lives within SSTables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecoratedKey {
    pub token: Token,
    pub key: PartitionKey,
}

impl DecoratedKey {
    /// Create a DecoratedKey by hashing the partition key with Murmur3.
    ///
    /// ```
    /// use ferrosa_common::{DecoratedKey, PartitionKey, Token};
    ///
    /// let dk = DecoratedKey::new(PartitionKey::from(b"hello".as_slice()));
    /// assert_eq!(dk.token, Token::from_key(b"hello"));
    /// ```
    pub fn new(key: PartitionKey) -> Self {
        let token = Token::from_key(key.as_bytes());
        Self { token, key }
    }

    /// Returns both Murmur3 hash values `(h1, h2)`.
    /// `h1` is the token. Both are needed for Bloom filter hashing.
    pub fn filter_hash(&self) -> (i64, i64) {
        crate::murmur3::hash3_x64_128(self.key.as_bytes(), 0)
    }
}

impl Ord for DecoratedKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.token
            .cmp(&other.token)
            .then_with(|| self.key.cmp(&other.key))
    }
}

impl PartialOrd for DecoratedKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partition_key_from_bytes() {
        let pk = PartitionKey::from(b"hello".as_slice());
        assert_eq!(pk.as_bytes(), b"hello");
        assert_eq!(pk.len(), 5);
        assert!(!pk.is_empty());
    }

    #[test]
    fn partition_key_empty() {
        let pk = PartitionKey::new(vec![]);
        assert!(pk.is_empty());
        assert_eq!(pk.len(), 0);
    }

    #[test]
    fn decorated_key_computes_token() {
        let dk = DecoratedKey::new(PartitionKey::from(b"hello".as_slice()));
        let expected_token = Token::from_key(b"hello");
        assert_eq!(dk.token, expected_token);
    }

    #[test]
    fn decorated_key_ordering_by_token() {
        let a = DecoratedKey::new(PartitionKey::from(b"aaa".as_slice()));
        let b = DecoratedKey::new(PartitionKey::from(b"bbb".as_slice()));
        // Ordering is by token, not by key bytes
        if a.token < b.token {
            assert!(a < b);
        } else {
            assert!(a > b);
        }
    }

    #[test]
    fn decorated_key_filter_hash_matches_token() {
        let dk = DecoratedKey::new(PartitionKey::from(b"test".as_slice()));
        let (h1, _h2) = dk.filter_hash();
        assert_eq!(h1, dk.token.0);
    }

    #[test]
    fn decorated_key_same_token_breaks_tie_by_key() {
        // Construct two keys with the same token (unlikely but must handle)
        let dk1 = DecoratedKey {
            token: Token(42),
            key: PartitionKey::from(b"aaa".as_slice()),
        };
        let dk2 = DecoratedKey {
            token: Token(42),
            key: PartitionKey::from(b"bbb".as_slice()),
        };
        assert!(dk1 < dk2); // tie-broken by key bytes
    }

    /// A key is held in several places at once (memtable index and partition,
    /// read results, replica fan-out). Cloning it must share the bytes, not
    /// allocate and copy them (t_7a1e2cc3).
    #[test]
    fn clone_shares_the_key_bytes() {
        let long = DecoratedKey::new(PartitionKey::new(vec![7u8; 211]));
        let short = DecoratedKey::new(PartitionKey::from(b"k".as_slice()));
        for dk in [long, short] {
            let copy = dk.clone();
            assert_eq!(copy, dk);
            assert_eq!(
                copy.key.as_bytes().as_ptr(),
                dk.key.as_bytes().as_ptr(),
                "a DecoratedKey clone must share its key bytes"
            );
        }
    }

    #[test]
    fn new_adopts_the_vector_buffer() {
        let data = vec![1u8; 100];
        let address = data.as_ptr();
        let pk = PartitionKey::new(data);
        assert_eq!(pk.as_bytes().as_ptr(), address, "no copy on construction");
        let back = pk.into_bytes();
        assert_eq!(back.as_ptr(), address, "an unshared key moves out");
    }

    #[test]
    fn key_handles_stay_small() {
        // Token (8) + one shared pointer (8). Was 32 with a Vec.
        assert_eq!(std::mem::size_of::<PartitionKey>(), 8);
        assert_eq!(std::mem::size_of::<DecoratedKey>(), 16);
    }

    /// Goldens for the key's observable behavior, pinned before its storage
    /// changes (t_7a1e2cc3). A HashMap keyed by PartitionKey, every sort, and
    /// every `{:?}` log line depend on these staying byte-identical.
    mod golden {
        use super::*;
        use std::hash::{Hash, Hasher};

        /// Records exactly what `Hash` feeds the hasher, so the test pins the
        /// byte stream, not one hasher's digest of it.
        #[derive(Default)]
        struct Recorder(Vec<u8>);

        impl Hasher for Recorder {
            fn finish(&self) -> u64 {
                0
            }
            fn write(&mut self, bytes: &[u8]) {
                self.0.extend_from_slice(bytes);
            }
        }

        fn hash_stream(pk: &PartitionKey) -> Vec<u8> {
            let mut r = Recorder::default();
            pk.hash(&mut r);
            r.0
        }

        #[test]
        fn hash_feeds_length_prefix_then_bytes() {
            let mut expected = 3usize.to_ne_bytes().to_vec();
            expected.extend_from_slice(&[0xAA, 0x00, 0x7F]);
            assert_eq!(
                hash_stream(&PartitionKey::new(vec![0xAA, 0x00, 0x7F])),
                expected
            );
            assert_eq!(
                hash_stream(&PartitionKey::new(vec![])),
                0usize.to_ne_bytes().to_vec()
            );
        }

        #[test]
        fn eq_and_ord_are_bytewise() {
            let k = |b: &[u8]| PartitionKey::from(b);
            assert_eq!(k(b"abc"), k(b"abc"));
            assert_ne!(k(b"abc"), k(b"abd"));
            assert!(k(b"ab") < k(b"abc"));
            assert!(k(b"abc") < k(b"abd"));
            assert!(k(b"") < k(b"\x00"));
            assert!(k(b"\x7f") < k(b"\x80"), "unsigned byte order");
        }

        #[test]
        fn debug_output() {
            assert_eq!(
                format!("{:?}", PartitionKey::new(vec![1, 2, 255])),
                "PartitionKey([1, 2, 255])"
            );
            let dk = DecoratedKey {
                token: Token(-7),
                key: PartitionKey::new(vec![9]),
            };
            assert_eq!(
                format!("{dk:?}"),
                "DecoratedKey { token: Token(-7), key: PartitionKey([9]) }"
            );
        }

        #[test]
        fn decorated_key_token_and_order() {
            let dk = DecoratedKey::new(PartitionKey::from(b"golden".as_slice()));
            assert_eq!(dk.token, Token::from_key(b"golden"));
            let (h1, h2) = dk.filter_hash();
            assert_eq!(
                (h1, h2),
                crate::murmur3::hash3_x64_128(b"golden", 0),
                "filter hash is murmur3 over the raw key bytes"
            );
            let same_token = |b: &[u8]| DecoratedKey {
                token: Token(1),
                key: PartitionKey::from(b),
            };
            assert!(same_token(b"a") < same_token(b"b"));
            assert_eq!(same_token(b"a"), same_token(b"a"));
        }

        #[test]
        fn bytes_round_trip() {
            let pk = PartitionKey::new(vec![3, 1, 4, 1, 5]);
            assert_eq!(pk.as_bytes(), &[3, 1, 4, 1, 5]);
            assert_eq!(pk.len(), 5);
            assert_eq!(pk.clone().into_bytes(), vec![3, 1, 4, 1, 5]);
        }
    }
}
