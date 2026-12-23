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

//! Mutable vector index for memtable-level ANN search.
//!
//! Wraps an HNSW graph behind `RwLock` for concurrent read/write access.
//! Unlike the scalar MemtableIndex (persistent/functional), HNSW mutation
//! is inherently in-place, so we use locking instead of path-copying.

// IndexError (32 B) from the vector index, which only vector-indexed tables use; typed-error work is on the board under t_6e068600.
#![allow(clippy::result_large_err)]

use std::sync::Arc;

use parking_lot::RwLock;

use ferrosa_index::vector::{distance, IndexResult, RowPosition};
use ferrosa_index::DistanceMetric;

/// An ANN result paired with the partition-key scope captured at insert time
/// (`None` when the entry was inserted without a scope).
pub type ScopedIndexResult = (IndexResult, Option<Arc<[u8]>>);

/// One entry as a flush reads it: shared with the index, not copied out of it.
pub type ScopedVector = (Option<Arc<[u8]>>, RowPosition, Arc<[f32]>);

/// Mutable in-memory vector index backed by a brute-force linear scan.
///
/// Thread safety: `RwLock` -- writers take exclusive lock for insert,
/// readers take shared lock for search. This simple implementation stores
/// all vectors and scans them at query time. It is suitable for the memtable
/// path where the number of vectors is bounded by memtable flush size.
pub struct VectorMemtableIndex {
    metric: DistanceMetric,
    m: usize,
    ef_construction: usize,
    inner: RwLock<VectorMemtableInner>,
}

/// Vectors and scopes are shared slices, so a flush (which must leave the
/// index serving reads until its sidecar is installed) reads them out as
/// reference counts instead of copies.
struct VectorMemtableInner {
    vectors: Vec<Arc<[f32]>>,
    positions: Vec<RowPosition>,
    scopes: Vec<Option<Arc<[u8]>>>,
}

impl VectorMemtableInner {
    fn new() -> Self {
        Self {
            vectors: Vec::new(),
            positions: Vec::new(),
            scopes: Vec::new(),
        }
    }
}

impl VectorMemtableIndex {
    /// Create a new empty vector memtable index.
    ///
    /// `m` and `ef_construction` are HNSW parameters kept for API
    /// compatibility with the full HNSW implementation; this implementation
    /// performs a brute-force linear scan.
    pub fn new(metric: DistanceMetric, m: usize, ef_construction: usize) -> Self {
        Self {
            metric,
            m,
            ef_construction,
            inner: RwLock::new(VectorMemtableInner::new()),
        }
    }

    /// Insert a vector and its associated row position.
    pub fn insert(&self, position: RowPosition, vector: impl Into<Arc<[f32]>>) {
        self.insert_with_scope(position, vector, None);
    }

    /// Insert a vector and its associated row position plus optional prefix
    /// scope. Pass an `Arc` to share a slice already built (one scope per
    /// partition, not one per row); a `Vec` is copied into one.
    pub fn insert_with_scope(
        &self,
        position: RowPosition,
        vector: impl Into<Arc<[f32]>>,
        scope: Option<Arc<[u8]>>,
    ) {
        let vector = vector.into();
        let mut inner = self.inner.write();
        inner.positions.push(position);
        inner.vectors.push(vector);
        inner.scopes.push(scope);
    }

    /// Only for the row-addressable cache, where positions are consecutive
    /// slots and every entry belongs to the same partition.
    pub(crate) fn edit_dense_slot(
        &self,
        slot: usize,
        present: bool,
        value: Option<Arc<[f32]>>,
        scope: &Arc<[u8]>,
    ) {
        let mut inner = self.inner.write();
        match (present, value) {
            (true, Some(v)) => inner.vectors[slot] = v,
            (false, Some(v)) => {
                let pos = RowPosition::new(inner.positions.len() as u64);
                inner.positions.push(pos);
                inner.scopes.push(Some(scope.clone()));
                inner.vectors.insert(slot, v);
            }
            (true, None) => {
                inner.vectors.remove(slot);
                inner.positions.pop();
                inner.scopes.pop();
            }
            (false, None) => {}
        }
    }

    /// Search for the `k` nearest vectors to `query`.
    ///
    /// `ef_search` is accepted for API compatibility but ignored in this
    /// brute-force implementation.
    pub fn search(
        &self,
        query: &[f32],
        k: usize,
        _ef_search: usize,
    ) -> Result<Vec<IndexResult>, ferrosa_index::IndexError> {
        let inner = self.inner.read();

        if inner.vectors.is_empty() {
            return Ok(Vec::new());
        }

        // Brute-force: compute distance to every vector
        let mut scored: Vec<(f32, RowPosition)> = inner
            .vectors
            .iter()
            .zip(inner.positions.iter())
            .map(|(vec, pos)| (distance(&self.metric, query, vec), *pos))
            .collect();

        // Sort ascending by distance (lowest = closest)
        scored.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
        scored.truncate(k);

        let results = scored
            .into_iter()
            .map(|(score, position)| IndexResult { position, score })
            .collect();

        Ok(results)
    }

    /// Search for nearest vectors restricted to a specific prefix scope.
    pub fn search_with_scope(
        &self,
        query: &[f32],
        k: usize,
        _ef_search: usize,
        scope: &[u8],
    ) -> Result<Vec<IndexResult>, ferrosa_index::IndexError> {
        let inner = self.inner.read();

        if inner.vectors.is_empty() {
            return Ok(Vec::new());
        }

        let mut scored: Vec<(f32, RowPosition)> = inner
            .vectors
            .iter()
            .zip(inner.positions.iter())
            .zip(inner.scopes.iter())
            .filter_map(|((vec, pos), entry_scope)| {
                entry_scope
                    .as_deref()
                    .filter(|entry_scope| *entry_scope == scope)
                    .map(|_| (distance(&self.metric, query, vec), *pos))
            })
            .collect();

        // Match CQL ranking before truncating. Stable order breaks equal
        // distances by insertion (clustering) order.
        scored.sort_by(|a, b| a.0.total_cmp(&b.0));
        scored.truncate(k);

        Ok(scored
            .into_iter()
            .map(|(score, position)| IndexResult { position, score })
            .collect())
    }

    /// Search for the `k` nearest vectors to `query`, returning each result
    /// paired with the partition-key scope captured at insert time.
    ///
    /// The scope is the serialized partition key bytes recorded via
    /// `insert_with_scope`. It is `None` for entries inserted without a scope.
    /// The router-level index-consult path uses the scope to recover the base
    /// table row, since the vector `RowPosition::offset` is only a sequential
    /// placeholder in the memtable and cannot address a row on its own.
    ///
    /// `ef_search` is accepted for API compatibility but ignored in this
    /// brute-force implementation.
    pub fn search_with_scopes(
        &self,
        query: &[f32],
        k: usize,
        _ef_search: usize,
    ) -> Result<Vec<ScopedIndexResult>, ferrosa_index::IndexError> {
        let inner = self.inner.read();

        if inner.vectors.is_empty() {
            return Ok(Vec::new());
        }

        // Scored by index; only the k kept take a reference to their scope.
        let mut scored: Vec<(f32, usize)> = inner
            .vectors
            .iter()
            .enumerate()
            .map(|(i, vec)| (distance(&self.metric, query, vec), i))
            .collect();

        scored.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
        scored.truncate(k);

        Ok(scored
            .into_iter()
            .map(|(score, i)| {
                let position = inner.positions[i];
                (IndexResult { position, score }, inner.scopes[i].clone())
            })
            .collect())
    }

    /// Returns the number of vectors stored in this index.
    pub fn len(&self) -> usize {
        self.inner.read().vectors.len()
    }

    /// Returns `true` if no vectors have been inserted.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Drain all vectors from the index, returning them for use during flush.
    ///
    /// After calling this, the index is empty and ready to receive new writes.
    pub fn drain(&self) -> Vec<(RowPosition, Arc<[f32]>)> {
        let mut inner = self.inner.write();
        let positions = std::mem::take(&mut inner.positions);
        let vectors = std::mem::take(&mut inner.vectors);
        let _ = std::mem::take(&mut inner.scopes);
        positions.into_iter().zip(vectors).collect()
    }

    /// Every vector with its optional prefix scope, leaving the index intact:
    /// a flush reads a frozen memtable's index this way so ANN reads can keep
    /// using it until the flushed sidecar is installed. Each vector and scope
    /// is shared with the index, never copied.
    pub fn entries_with_scopes(&self) -> Vec<ScopedVector> {
        let inner = self.inner.read();
        inner
            .scopes
            .iter()
            .cloned()
            .zip(inner.positions.iter().copied())
            .zip(inner.vectors.iter().cloned())
            .map(|((scope, position), vector)| (scope, position, vector))
            .collect()
    }

    /// Drain all vectors from the index with their optional prefix scopes.
    pub fn drain_with_scopes(&self) -> Vec<ScopedVector> {
        let mut inner = self.inner.write();
        let positions = std::mem::take(&mut inner.positions);
        let vectors = std::mem::take(&mut inner.vectors);
        let scopes = std::mem::take(&mut inner.scopes);
        scopes
            .into_iter()
            .zip(positions)
            .zip(vectors)
            .map(|((scope, position), vector)| (scope, position, vector))
            .collect()
    }

    /// HNSW `m` parameter (max connections per node per layer).
    pub fn m(&self) -> usize {
        self.m
    }

    /// HNSW `ef_construction` parameter (construction-time search width).
    pub fn ef_construction(&self) -> usize {
        self.ef_construction
    }

    /// Distance metric used by this index.
    pub fn metric(&self) -> DistanceMetric {
        self.metric
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_index::vector::RowPosition;
    use ferrosa_index::DistanceMetric;

    #[test]
    fn scoped_limit_uses_cql_total_distance_order() {
        let index = VectorMemtableIndex::new(DistanceMetric::L2, 16, 200);
        for (pos, x) in [(0, f32::NAN), (1, 1.0), (2, 1.0)] {
            index.insert_with_scope(RowPosition::new(pos), vec![x], Some(Arc::from(&b"k"[..])));
        }
        let hits = index.search_with_scope(&[1.0], 1, 20, b"k").unwrap();
        assert_eq!(hits[0].position.offset, 1);
    }

    #[test]
    fn insert_and_search_l2() {
        let index = VectorMemtableIndex::new(DistanceMetric::L2, 16, 200);
        index.insert(RowPosition::new(0), vec![1.0, 0.0, 0.0]);
        index.insert(RowPosition::new(100), vec![0.0, 1.0, 0.0]);
        index.insert(RowPosition::new(200), vec![0.9, 0.1, 0.0]);

        let results = index.search(&[1.0, 0.0, 0.0], 2, 50).unwrap();
        assert_eq!(results.len(), 2);
        // Closest should be the exact match at offset 0
        assert_eq!(results[0].position.offset, 0);
        assert!(results[0].score < 1e-6);
    }

    #[test]
    fn search_empty_index() {
        let index = VectorMemtableIndex::new(DistanceMetric::L2, 16, 200);
        let results = index.search(&[1.0, 0.0], 5, 50).unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn search_cosine_metric() {
        let index = VectorMemtableIndex::new(DistanceMetric::Cosine, 16, 200);
        index.insert(RowPosition::new(0), vec![1.0, 0.0]);
        index.insert(RowPosition::new(100), vec![0.0, 1.0]);
        index.insert(RowPosition::new(200), vec![0.7, 0.7]);

        let results = index.search(&[1.0, 0.0], 1, 50).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].position.offset, 0);
    }

    #[test]
    fn concurrent_insert_and_search() {
        use std::sync::Arc;
        use std::thread;

        let index = Arc::new(VectorMemtableIndex::new(DistanceMetric::L2, 16, 200));
        let num_threads = 4;
        let inserts_per_thread = 50;

        let handles: Vec<_> = (0..num_threads)
            .map(|t| {
                let idx = Arc::clone(&index);
                thread::spawn(move || {
                    for i in 0..inserts_per_thread {
                        let offset = (t * inserts_per_thread + i) as u64 * 100;
                        let v = vec![t as f32, i as f32, 0.0];
                        idx.insert(RowPosition::new(offset), v);
                    }
                })
            })
            .collect();

        // Concurrent reader
        let reader_idx = Arc::clone(&index);
        let reader = thread::spawn(move || {
            for _ in 0..100 {
                let _ = reader_idx.search(&[0.0, 0.0, 0.0], 5, 50);
            }
        });

        for h in handles {
            h.join().unwrap();
        }
        reader.join().unwrap();

        // After all inserts, search should return results
        let results = index.search(&[0.0, 0.0, 0.0], 5, 50).unwrap();
        assert!(!results.is_empty());
    }

    #[test]
    fn entry_count_tracks_inserts() {
        let index = VectorMemtableIndex::new(DistanceMetric::L2, 16, 200);
        assert_eq!(index.len(), 0);
        index.insert(RowPosition::new(0), vec![1.0, 0.0]);
        index.insert(RowPosition::new(100), vec![0.0, 1.0]);
        assert_eq!(index.len(), 2);
    }

    #[test]
    fn drain_clears_index() {
        let index = VectorMemtableIndex::new(DistanceMetric::L2, 16, 200);
        index.insert(RowPosition::new(0), vec![1.0, 0.0]);
        index.insert(RowPosition::new(100), vec![0.0, 1.0]);
        assert_eq!(index.len(), 2);

        let drained = index.drain();
        assert_eq!(drained.len(), 2);
        assert_eq!(index.len(), 0);
    }

    #[test]
    fn drain_returns_all_entries() {
        let index = VectorMemtableIndex::new(DistanceMetric::L2, 16, 200);
        index.insert(RowPosition::new(0), vec![1.0, 0.0]);
        index.insert(RowPosition::new(100), vec![0.5, 0.5]);

        let drained = index.drain();
        let offsets: Vec<u64> = drained.iter().map(|(pos, _)| pos.offset).collect();
        assert!(offsets.contains(&0));
        assert!(offsets.contains(&100));
    }

    #[test]
    fn search_returns_at_most_k() {
        let index = VectorMemtableIndex::new(DistanceMetric::L2, 16, 200);
        for i in 0..10u64 {
            index.insert(RowPosition::new(i * 100), vec![i as f32, 0.0]);
        }
        let results = index.search(&[0.0, 0.0], 3, 50).unwrap();
        assert_eq!(results.len(), 3);
    }

    #[test]
    fn search_with_scopes_returns_partition_scope_in_distance_order() {
        let index = VectorMemtableIndex::new(DistanceMetric::L2, 16, 200);
        index.insert_with_scope(
            RowPosition::new(0),
            vec![10.0, 0.0],
            Some(Arc::from(&b"pk_far"[..])),
        );
        index.insert_with_scope(
            RowPosition::new(1),
            vec![1.0, 0.0],
            Some(Arc::from(&b"pk_near"[..])),
        );
        index.insert_with_scope(
            RowPosition::new(2),
            vec![5.0, 0.0],
            Some(Arc::from(&b"pk_mid"[..])),
        );

        let results = index.search_with_scopes(&[0.0, 0.0], 3, 50).unwrap();
        assert_eq!(results.len(), 3);
        // Nearest first: pk_near, pk_mid, pk_far.
        assert_eq!(results[0].1.as_deref(), Some(b"pk_near".as_ref()));
        assert_eq!(results[1].1.as_deref(), Some(b"pk_mid".as_ref()));
        assert_eq!(results[2].1.as_deref(), Some(b"pk_far".as_ref()));
        // Scores are non-decreasing.
        for w in results.windows(2) {
            assert!(w[0].0.score <= w[1].0.score);
        }
    }

    #[test]
    fn search_with_scopes_truncates_to_k() {
        let index = VectorMemtableIndex::new(DistanceMetric::L2, 16, 200);
        for i in 0..10u64 {
            index.insert_with_scope(
                RowPosition::new(i),
                vec![i as f32, 0.0],
                Some(Arc::from(format!("pk{i}").as_bytes())),
            );
        }
        let results = index.search_with_scopes(&[0.0, 0.0], 3, 50).unwrap();
        assert_eq!(results.len(), 3);
    }

    #[test]
    fn search_with_scopes_carries_none_for_unscoped_inserts() {
        let index = VectorMemtableIndex::new(DistanceMetric::L2, 16, 200);
        index.insert(RowPosition::new(0), vec![1.0, 0.0]);
        let results = index.search_with_scopes(&[1.0, 0.0], 1, 50).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].1, None);
    }

    #[test]
    fn search_results_sorted_by_distance() {
        let index = VectorMemtableIndex::new(DistanceMetric::L2, 16, 200);
        index.insert(RowPosition::new(0), vec![10.0, 0.0]);
        index.insert(RowPosition::new(100), vec![1.0, 0.0]);
        index.insert(RowPosition::new(200), vec![5.0, 0.0]);

        let results = index.search(&[0.0, 0.0], 3, 50).unwrap();
        assert_eq!(results.len(), 3);
        // Scores must be non-decreasing
        for w in results.windows(2) {
            assert!(w[0].score <= w[1].score);
        }
        // Closest is [1.0, 0.0] at offset 100
        assert_eq!(results[0].position.offset, 100);
    }
}
