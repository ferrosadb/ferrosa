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

//! Full-text index (FTI) reader.
//!
//! Deserializes an FTI byte buffer (produced by [`super::builder::serialize_fti`])
//! into a queryable in-memory structure, then executes full-text queries against
//! it using BM25 scoring.

use std::collections::HashMap;

use super::analyzer::{default_analyzer, Analyzer};
use super::builder::{FullTextIndex, Posting, TermEntry, FTI_MAGIC, FTI_VERSION};
use super::query::{analyze_query, parse_fts_query, FtsQuery};
use super::scoring::{bm25_score, Bm25Params};
use super::topk::TopK;

/// A scored search result from a full-text query.
#[derive(Debug, Clone)]
pub struct FtsHit {
    /// Partition key bytes of the matching document.
    pub partition_key: Vec<u8>,
    /// BM25 relevance score.
    pub score: f64,
}

/// Wraps a deserialized [`FullTextIndex`] and exposes query operations.
pub struct FullTextIndexReader {
    index: FullTextIndex,
    /// The analyzer applied to query terms before evaluation. It MUST be the
    /// same analyzer the builder used to index the documents, or query tokens
    /// won't match index tokens (see [`analyze_query`]). The serialized FTI
    /// format does not record the analyzer, so callers that build with a
    /// non-default analyzer must open with the matching `*_with_analyzer`
    /// constructor.
    analyzer: Analyzer,
}

impl FullTextIndexReader {
    /// Open an FTI from raw bytes, using the shared [`default_analyzer`].
    ///
    /// Validates the magic/version header before deserializing.
    pub fn open(bytes: Vec<u8>) -> Result<Self, String> {
        Self::open_with_analyzer(bytes, default_analyzer())
    }

    /// Open an FTI from raw bytes with an explicit query-side analyzer.
    ///
    /// Use this when the index was built with a non-default analyzer, to keep
    /// query-term normalization in parity with document indexing.
    pub fn open_with_analyzer(bytes: Vec<u8>, analyzer: Analyzer) -> Result<Self, String> {
        let fti = deserialize_fti(&bytes)?;
        Ok(Self {
            index: fti,
            analyzer,
        })
    }

    /// Wrap an already-built in-memory [`FullTextIndex`] directly, using the
    /// shared [`default_analyzer`].
    ///
    /// Avoids the `serialize_fti` → `deserialize_fti` round trip that the
    /// transient memtable / sidecar-less-SSTable search paths used to pay
    /// (3× the indexed text held at once — t_ee98faa0 layer 2).
    pub fn from_index(index: FullTextIndex) -> Self {
        Self::from_index_with_analyzer(index, default_analyzer())
    }

    /// Wrap an already-built in-memory [`FullTextIndex`] with an explicit
    /// query-side analyzer (parity with a non-default index analyzer).
    pub fn from_index_with_analyzer(index: FullTextIndex, analyzer: Analyzer) -> Self {
        Self { index, analyzer }
    }

    /// Total number of documents in this index.
    pub fn doc_count(&self) -> u32 {
        self.index.doc_count
    }

    /// Average document length across the corpus.
    pub fn avgdl(&self) -> f64 {
        self.index.avgdl()
    }

    /// Look up raw postings for a single term.
    ///
    /// Returns an empty slice when the term is not in the index.
    pub fn lookup(&self, term: &str) -> Vec<&Posting> {
        match self.index.terms.get(term) {
            Some(entry) => entry.postings.iter().collect(),
            None => vec![],
        }
    }

    /// Execute a parsed [`FtsQuery`] and return scored hits.
    ///
    /// Results are sorted by descending BM25 score, one hit per key: a key's
    /// per-term scores sum. Equal scores are ordered by ascending key so the
    /// result is deterministic across processes and index layouts.
    pub fn search(&self, query: &FtsQuery) -> Vec<FtsHit> {
        // Normalize query terms through the index's analyzer first, so a term
        // the index dropped/rewrote (e.g. a stop word) can't silently force a
        // false-empty result. A query that analyzes away entirely matches
        // nothing (without erroring).
        let Some(normalized) = analyze_query(query, &self.analyzer) else {
            return vec![];
        };
        let mut score_map: HashMap<&[u8], f64> = HashMap::new();
        self.eval_query(&normalized, &mut score_map);

        let mut hits: Vec<FtsHit> = score_map
            .into_iter()
            .map(|(pk, score)| FtsHit {
                partition_key: pk.to_vec(),
                score,
            })
            .collect();
        hits.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| a.partition_key.cmp(&b.partition_key))
        });
        hits
    }

    /// Execute a query string (parses then searches).
    ///
    /// # Errors
    ///
    /// Returns `Err` if the query string fails to parse.
    pub fn search_str(&self, query: &str) -> Result<Vec<FtsHit>, String> {
        let parsed = parse_fts_query(query)?;
        Ok(self.search(&parsed))
    }

    /// Execute a parsed [`FtsQuery`] keeping only the `k` best-scoring hits,
    /// with per-search memory bounded by the QUERY-derived `k` — never
    /// score-everything-then-rank (t_ee98faa0 layer 2).
    ///
    /// Matching semantics are identical to [`Self::search`]; only the amount
    /// of state held at once differs:
    ///   * `Term` — streams the term's postings through a bounded top-k heap:
    ///     O(k) additional memory, independent of the matching-doc count.
    ///   * `MultiTerm` / `Phrase` — drives the smallest posting list and
    ///     intersects against per-term key maps that BORROW from the index
    ///     (no key clones); the owned result set is O(k).
    ///   * Other shapes (`And`/`Or`/`Not`/`Prefix`) — borrow-based evaluation
    ///     (no key clones) followed by bounded top-k selection; the owned
    ///     result set is O(k), the transient borrowed map is O(matching docs)
    ///     of pointers.
    pub fn search_top_k(&self, query: &FtsQuery, k: usize) -> Vec<FtsHit> {
        if k == 0 {
            return vec![];
        }
        // Analyzer parity (same as `search`): normalize before evaluating so a
        // stop-word/punctuation term can't force a false-empty result.
        let Some(normalized) = analyze_query(query, &self.analyzer) else {
            return vec![];
        };
        let mut topk = TopK::new(k);
        match &normalized {
            FtsQuery::Term(term) => self.stream_term_top_k(term, &mut topk),
            FtsQuery::MultiTerm(terms) | FtsQuery::Phrase(terms) => {
                self.stream_conjunction_top_k(terms, &mut topk);
            }
            other => {
                // Compound shapes reuse the exact evaluator; keys stay
                // borrowed (pointer-sized) until the k winners are cloned.
                let mut scores: HashMap<&[u8], f64> = HashMap::new();
                self.eval_query(other, &mut scores);
                for (pk, score) in scores {
                    topk.push(pk, score);
                }
            }
        }
        topk.into_hits()
    }

    /// Stream a single term's postings through the bounded top-k heap:
    /// O(k) additional memory, independent of the matching-doc count. A
    /// posting list holds one posting per document, so no dedup map is needed.
    fn stream_term_top_k(&self, term: &str, topk: &mut TopK) {
        let Some(entry) = self.index.terms.get(term) else {
            return;
        };
        let params = Bm25Params::default();
        let n = self.index.doc_count as u64;
        let df = entry.doc_freq as u64;
        let avgdl = self.index.avgdl();
        for posting in &entry.postings {
            let s = bm25_score(posting.term_freq, df, n, posting.doc_len, avgdl, &params);
            topk.push(&posting.partition_key, s);
        }
    }

    /// Bounded conjunction (`MultiTerm`/`Phrase`): drive the smallest posting
    /// list, intersect against the other terms' postings via key maps that
    /// BORROW from the index (no key clones), sum the per-term BM25 scores —
    /// identical semantics to the map-based evaluator — and retain only the
    /// top-k. Owned memory is O(k); the transient borrowed maps are
    /// pointer-sized per posting of the non-driver terms.
    fn stream_conjunction_top_k(&self, terms: &[String], topk: &mut TopK) {
        if terms.is_empty() {
            return;
        }
        let mut entries: Vec<&TermEntry> = Vec::with_capacity(terms.len());
        for term in terms {
            match self.index.terms.get(term) {
                Some(e) => entries.push(e),
                // Conjunction: a missing term means nothing matches.
                None => return,
            }
        }
        let driver_idx = (0..entries.len())
            .min_by_key(|&i| entries[i].postings.len())
            .expect("non-empty terms");

        // Borrowed key → posting maps for every non-driver DISTINCT entry.
        let mut other_maps: Vec<(usize, HashMap<&[u8], &Posting>)> = Vec::new();
        for (i, entry) in entries.iter().enumerate() {
            if i == driver_idx {
                continue;
            }
            let map: HashMap<&[u8], &Posting> = entry
                .postings
                .iter()
                .map(|p| (p.partition_key.as_slice(), p))
                .collect();
            other_maps.push((i, map));
        }

        let params = Bm25Params::default();
        let n = self.index.doc_count as u64;
        let avgdl = self.index.avgdl();
        'postings: for posting in &entries[driver_idx].postings {
            let key = posting.partition_key.as_slice();
            let mut score = bm25_score(
                posting.term_freq,
                entries[driver_idx].doc_freq as u64,
                n,
                posting.doc_len,
                avgdl,
                &params,
            );
            for (i, map) in &other_maps {
                let Some(other) = map.get(key) else {
                    continue 'postings; // must contain ALL terms
                };
                score += bm25_score(
                    other.term_freq,
                    entries[*i].doc_freq as u64,
                    n,
                    other.doc_len,
                    avgdl,
                    &params,
                );
            }
            topk.push(key, score);
        }
    }

    /// Parse `query` then run [`Self::search_top_k`].
    ///
    /// # Errors
    ///
    /// Returns `Err` if the query string fails to parse.
    pub fn search_top_k_str(&self, query: &str, k: usize) -> Result<Vec<FtsHit>, String> {
        let parsed = parse_fts_query(query)?;
        Ok(self.search_top_k(&parsed, k))
    }

    // ── Private query evaluation ──────────────────────────────────────────────
    //
    // Score maps BORROW their doc keys from the index (t_ee98faa0 layer 2):
    // evaluation never clones a doc key, so transient state is pointer-sized
    // per matched doc. Owned keys are produced only for the final hits.

    fn eval_query<'a>(&'a self, query: &FtsQuery, scores: &mut HashMap<&'a [u8], f64>) {
        match query {
            FtsQuery::Term(term) => self.score_term(term, scores),
            FtsQuery::MultiTerm(terms) => {
                // Implicit AND: a document must contain all terms.
                // We score each term independently and intersect.
                if terms.is_empty() {
                    return;
                }
                let mut first_scores: HashMap<&[u8], f64> = HashMap::new();
                self.score_term(&terms[0], &mut first_scores);
                for term in &terms[1..] {
                    let mut term_scores: HashMap<&[u8], f64> = HashMap::new();
                    self.score_term(term, &mut term_scores);
                    // Keep only partition keys present in both sets.
                    first_scores.retain(|pk, _| term_scores.contains_key(pk));
                    // Accumulate scores for the intersection.
                    for (pk, s) in &term_scores {
                        if let Some(existing) = first_scores.get_mut(pk) {
                            *existing += s;
                        }
                    }
                }
                for (pk, s) in first_scores {
                    let entry = scores.entry(pk).or_insert(0.0);
                    *entry = entry.max(s);
                }
            }
            FtsQuery::Phrase(words) => {
                // For phrase queries: all words must occur in the document.
                // We approximate by requiring each word term to be present
                // and summing their scores (full positional index is future work).
                if words.is_empty() {
                    return;
                }
                let mut candidates: Option<HashMap<&[u8], f64>> = None;
                for word in words {
                    let mut word_scores: HashMap<&[u8], f64> = HashMap::new();
                    self.score_term(word, &mut word_scores);
                    match candidates.take() {
                        None => candidates = Some(word_scores),
                        Some(mut prev) => {
                            prev.retain(|pk, _| word_scores.contains_key(pk));
                            for (pk, s) in &word_scores {
                                if let Some(existing) = prev.get_mut(pk) {
                                    *existing += s;
                                }
                            }
                            candidates = Some(prev);
                        }
                    }
                }
                if let Some(phrase_scores) = candidates {
                    for (pk, s) in phrase_scores {
                        let entry = scores.entry(pk).or_insert(0.0);
                        *entry = entry.max(s);
                    }
                }
            }
            FtsQuery::And(left, right) => {
                let mut left_scores: HashMap<&[u8], f64> = HashMap::new();
                let mut right_scores: HashMap<&[u8], f64> = HashMap::new();
                self.eval_query(left, &mut left_scores);
                self.eval_query(right, &mut right_scores);
                // Intersection: only keys present in both.
                for (pk, ls) in &left_scores {
                    if let Some(rs) = right_scores.get(pk) {
                        let entry = scores.entry(pk).or_insert(0.0);
                        *entry = entry.max(ls + rs);
                    }
                }
            }
            FtsQuery::Or(left, right) => {
                self.eval_query(left, scores);
                self.eval_query(right, scores);
            }
            FtsQuery::Prefix(prefix) => {
                self.eval_prefix(prefix, scores);
            }
            FtsQuery::Not(inner) => {
                // NOT: collect all documents, then remove those matching inner.
                let mut all_scores: HashMap<&[u8], f64> = HashMap::new();
                for entry in self.index.terms.values() {
                    for posting in &entry.postings {
                        all_scores
                            .entry(posting.partition_key.as_slice())
                            .or_insert(1.0);
                    }
                }
                let mut excluded: HashMap<&[u8], f64> = HashMap::new();
                self.eval_query(inner, &mut excluded);
                for pk in excluded.keys() {
                    all_scores.remove(pk);
                }
                for (pk, s) in all_scores {
                    scores.entry(pk).or_insert(s);
                }
            }
        }
    }

    /// Evaluate a prefix wildcard query, expanding to every matching term.
    ///
    /// The expansion STREAMS: each matching term is scored directly into
    /// `scores` as it is found, so the full matching-term list is never
    /// materialized and no term is silently dropped (t_83f5226d). The old shape
    /// collected every matching term and, past a fixed 10_000 cap, kept only
    /// the highest-doc-frequency terms — a silent, wrong partial result. Result
    /// volume is bounded upstream by the caller's own LIMIT/top-k; this function
    /// adds no result bound of its own.
    fn eval_prefix<'a>(&'a self, prefix: &str, scores: &mut HashMap<&'a [u8], f64>) {
        for (term, _) in self
            .index
            .terms
            .iter()
            .filter(|(term, _)| term.starts_with(prefix))
        {
            self.score_term(term, scores);
        }
    }

    /// Score all postings for a single term using BM25.
    fn score_term<'a>(&'a self, term: &str, scores: &mut HashMap<&'a [u8], f64>) {
        let entry = match self.index.terms.get(term) {
            Some(e) => e,
            None => return,
        };
        let params = Bm25Params::default();
        let n = self.index.doc_count as u64;
        let df = entry.doc_freq as u64;
        let avgdl = self.index.avgdl();

        for posting in &entry.postings {
            let s = bm25_score(posting.term_freq, df, n, posting.doc_len, avgdl, &params);
            let entry_score = scores
                .entry(posting.partition_key.as_slice())
                .or_insert(0.0);
            *entry_score += s;
        }
    }
}

// ── Deserialization ───────────────────────────────────────────────────────────

/// Deserialize a FTI byte buffer into a [`FullTextIndex`].
pub fn deserialize_fti(bytes: &[u8]) -> Result<FullTextIndex, String> {
    let mut pos = 0;

    // Header: magic(4) + version(1) + doc_count(4) = 9 bytes
    if bytes.len() < 9 {
        return Err(format!(
            "FTI too short: {} bytes (need at least 9 for header)",
            bytes.len()
        ));
    }

    let magic = &bytes[pos..pos + 4];
    if magic != FTI_MAGIC {
        return Err(format!("invalid FTI magic: {magic:?}"));
    }
    pos += 4;

    let version = bytes[pos];
    if version != FTI_VERSION {
        return Err(format!(
            "unsupported FTI version {version} (expected {FTI_VERSION})"
        ));
    }
    pos += 1;

    let doc_count = read_u32_le(bytes, pos)?;
    pos += 4;

    // term_count(4)
    let term_count = read_u32_le(bytes, pos)? as usize;
    pos += 4;

    let mut terms = HashMap::with_capacity(term_count);

    for _ in 0..term_count {
        // term_len(2) + term_bytes + doc_freq(4) + posting_count(4)
        let term_len = read_u16_le(bytes, pos)? as usize;
        pos += 2;

        if pos + term_len > bytes.len() {
            return Err("FTI truncated while reading term bytes".into());
        }
        let term = std::str::from_utf8(&bytes[pos..pos + term_len])
            .map_err(|e| format!("invalid UTF-8 in term: {e}"))?
            .to_string();
        pos += term_len;

        let doc_freq = read_u32_le(bytes, pos)?;
        pos += 4;

        let posting_count = read_u32_le(bytes, pos)? as usize;
        pos += 4;

        let mut postings = Vec::with_capacity(posting_count);
        for _ in 0..posting_count {
            let pk_len = read_u16_le(bytes, pos)? as usize;
            pos += 2;

            if pos + pk_len > bytes.len() {
                return Err("FTI truncated while reading partition key".into());
            }
            let pk = bytes[pos..pos + pk_len].to_vec();
            pos += pk_len;

            let term_freq = read_u32_le(bytes, pos)?;
            pos += 4;
            let doc_len = read_u32_le(bytes, pos)?;
            pos += 4;

            postings.push(Posting {
                partition_key: pk,
                term_freq,
                doc_len,
            });
        }

        terms.insert(term, TermEntry { doc_freq, postings });
    }

    // Corpus stats: total_doc_len(8)
    let total_doc_len = read_u64_le(bytes, pos)?;

    Ok(FullTextIndex {
        doc_count,
        total_doc_len,
        terms,
    })
}

fn read_u16_le(bytes: &[u8], pos: usize) -> Result<u16, String> {
    if pos + 2 > bytes.len() {
        return Err(format!("FTI truncated at offset {pos} reading u16"));
    }
    Ok(u16::from_le_bytes([bytes[pos], bytes[pos + 1]]))
}

fn read_u32_le(bytes: &[u8], pos: usize) -> Result<u32, String> {
    if pos + 4 > bytes.len() {
        return Err(format!("FTI truncated at offset {pos} reading u32"));
    }
    Ok(u32::from_le_bytes([
        bytes[pos],
        bytes[pos + 1],
        bytes[pos + 2],
        bytes[pos + 3],
    ]))
}

fn read_u64_le(bytes: &[u8], pos: usize) -> Result<u64, String> {
    if pos + 8 > bytes.len() {
        return Err(format!("FTI truncated at offset {pos} reading u64"));
    }
    Ok(u64::from_le_bytes([
        bytes[pos],
        bytes[pos + 1],
        bytes[pos + 2],
        bytes[pos + 3],
        bytes[pos + 4],
        bytes[pos + 5],
        bytes[pos + 6],
        bytes[pos + 7],
    ]))
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fulltext::builder::FullTextIndexBuilder;

    fn make_reader(docs: &[(&[u8], &str)]) -> FullTextIndexReader {
        let mut builder = FullTextIndexBuilder::new();
        for (pk, text) in docs {
            builder.add_document(pk.to_vec(), text);
        }
        let bytes = builder.finish().unwrap();
        FullTextIndexReader::open(bytes).unwrap()
    }

    #[test]
    fn search_single_term_finds_matching_docs() {
        let reader = make_reader(&[
            (b"pk1", "rust programming language"),
            (b"pk2", "go programming language"),
            (b"pk3", "python scripting"),
        ]);
        let hits = reader.search_str("rust").unwrap();
        assert_eq!(hits.len(), 1, "expected 1 hit for 'rust'");
        assert_eq!(hits[0].partition_key, b"pk1");
    }

    #[test]
    fn search_common_term_finds_multiple_docs() {
        let reader = make_reader(&[
            (b"pk1", "rust programming language"),
            (b"pk2", "go programming language"),
            (b"pk3", "python scripting"),
        ]);
        let hits = reader.search_str("programming").unwrap();
        assert_eq!(hits.len(), 2, "expected 2 hits for 'programming'");
    }

    #[test]
    fn search_returns_scores_in_descending_order() {
        let reader = make_reader(&[
            (b"pk1", "rust rust rust best language"),
            (b"pk2", "rust language"),
        ]);
        let hits = reader.search_str("rust").unwrap();
        assert!(hits.len() >= 2);
        assert!(
            hits[0].score >= hits[1].score,
            "results must be sorted by descending score"
        );
        // pk1 has tf=3, so it should score higher.
        assert_eq!(hits[0].partition_key, b"pk1");
    }

    #[test]
    fn equal_score_hits_are_ordered_by_key() {
        let reader = make_reader(&[(b"pk3", "rust"), (b"pk1", "rust"), (b"pk2", "rust")]);
        for _ in 0..20 {
            let hits = reader.search_str("rust").unwrap();
            let keys: Vec<Vec<u8>> = hits.iter().map(|hit| hit.partition_key.clone()).collect();
            assert_eq!(
                keys,
                vec![b"pk1".to_vec(), b"pk2".to_vec(), b"pk3".to_vec()],
                "equal-score hits must be ordered by key"
            );
        }
    }

    #[test]
    fn search_and_query_requires_both_terms() {
        let reader = make_reader(&[
            (b"pk1", "rust programming language"),
            (b"pk2", "go language"),
            (b"pk3", "python scripting"),
        ]);
        let hits = reader.search_str("rust AND language").unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].partition_key, b"pk1");
    }

    #[test]
    fn search_or_query_returns_union() {
        let reader = make_reader(&[
            (b"pk1", "rust programming language"),
            (b"pk2", "go language"),
            (b"pk3", "python scripting"),
        ]);
        let hits = reader.search_str("rust OR python").unwrap();
        let pks: Vec<_> = hits.iter().map(|h| h.partition_key.clone()).collect();
        assert!(pks.contains(&b"pk1".to_vec()), "pk1 must be in OR result");
        assert!(pks.contains(&b"pk3".to_vec()), "pk3 must be in OR result");
    }

    #[test]
    fn search_prefix_query() {
        let reader = make_reader(&[
            (b"pk1", "rustacean rust programming"),
            (b"pk2", "python scripting"),
            (b"pk3", "rustic furniture"),
        ]);
        let hits = reader.search_str("rust*").unwrap();
        let pks: Vec<_> = hits.iter().map(|h| h.partition_key.as_slice()).collect();
        assert!(
            pks.contains(&b"pk1".as_slice()),
            "pk1 has 'rustacean' and 'rust'"
        );
        assert!(pks.contains(&b"pk3".as_slice()), "pk3 has 'rustic'");
        assert!(!pks.contains(&b"pk2".as_slice()), "pk2 has no rust* term");
    }

    #[test]
    fn search_not_query() {
        let reader = make_reader(&[
            (b"pk1", "rust programming"),
            (b"pk2", "go programming"),
            (b"pk3", "python scripting"),
        ]);
        let hits = reader.search_str("NOT rust").unwrap();
        let pks: Vec<_> = hits.iter().map(|h| h.partition_key.as_slice()).collect();
        assert!(
            !pks.contains(&b"pk1".as_slice()),
            "pk1 has 'rust' — excluded"
        );
        assert!(pks.contains(&b"pk2".as_slice()), "pk2 should remain");
        assert!(pks.contains(&b"pk3".as_slice()), "pk3 should remain");
    }

    #[test]
    fn fts_wildcard_bare_star_rejected() {
        let reader = make_reader(&[(b"pk1", "hello world")]);
        let result = reader.search_str("*");
        assert!(result.is_err(), "bare star must be rejected");
    }

    #[test]
    fn fts_wildcard_expansion_capped() {
        // Create index with many unique terms starting with "a".
        let mut builder = FullTextIndexBuilder::new();
        for i in 0..500 {
            builder.add_document(format!("pk{i}").into_bytes(), &format!("a{i:05} other"));
        }
        let bytes = builder.finish().unwrap();
        let reader = FullTextIndexReader::open(bytes).unwrap();
        // Prefix search should work without OOM.
        let hits = reader.search_str("a*").unwrap();
        assert!(!hits.is_empty(), "prefix search must return results");
        assert!(hits.len() <= 500, "must not exceed doc count");
    }

    // ── Analyzer parity (query side == index side) ────────────────────────────
    //
    // Documents are indexed through the index's analyzer, which for the default
    // `StandardAnalyzer` strips English stop words (a, an, ..., was, were, ...).
    // The query side must apply the SAME analyzer to its terms, or a natural-
    // language query carrying a stop word looks up a posting list the analyzer
    // guarantees can never exist → a deterministic false-empty result. Live
    // repro: ferrosa-memory `fixed_document_search_survives_fts_stopword_
    // absent_from_corpus`.

    #[test]
    fn search_matches_when_query_contains_stopword_absent_from_corpus() {
        // "by"/"the" are stripped at index time; "were" must be stripped at
        // query time so the plain conjunction reduces to reports AND emitted.
        let reader = make_reader(&[
            (
                b"pk1",
                "quarterly latency reports emitted by the ingest pipeline",
            ),
            (b"pk2", "python scripting only"),
        ]);
        let hits = reader.search_str("reports were emitted").unwrap();
        let pks: Vec<_> = hits.iter().map(|h| h.partition_key.as_slice()).collect();
        assert!(
            pks.contains(&b"pk1".as_slice()),
            "stop word 'were' must be dropped, not required — pk1 has reports+emitted"
        );
        assert!(
            !pks.contains(&b"pk2".as_slice()),
            "pk2 lacks reports/emitted"
        );
    }

    #[test]
    fn search_all_stopword_query_matches_nothing_without_error() {
        let reader = make_reader(&[(b"pk1", "reports emitted")]);
        // Every term analyzes away; the query must not error, it matches nothing.
        let hits = reader.search_str("was there").expect("must not error");
        assert!(hits.is_empty(), "all-stop-word query matches nothing");
    }

    #[test]
    fn search_stopword_dropped_from_explicit_and() {
        let reader = make_reader(&[
            (b"pk1", "reports emitted here"),
            (b"pk2", "nothing relevant"),
        ]);
        // The stop-word operand collapses to its sibling in both orders.
        for q in ["reports AND were", "were AND reports"] {
            let hits = reader.search_str(q).unwrap();
            let pks: Vec<_> = hits.iter().map(|h| h.partition_key.as_slice()).collect();
            assert!(pks.contains(&b"pk1".as_slice()), "{q}: pk1 has 'reports'");
            assert!(
                !pks.contains(&b"pk2".as_slice()),
                "{q}: pk2 lacks 'reports'"
            );
        }
    }

    #[test]
    fn search_stopword_dropped_from_explicit_or() {
        let reader = make_reader(&[(b"pk1", "reports emitted"), (b"pk2", "python scripting")]);
        let hits = reader.search_str("reports OR were").unwrap();
        let pks: Vec<_> = hits.iter().map(|h| h.partition_key.as_slice()).collect();
        assert!(pks.contains(&b"pk1".as_slice()), "pk1 has 'reports'");
        assert!(
            !pks.contains(&b"pk2".as_slice()),
            "pk2 has neither 'reports' nor a real 'were' token"
        );
    }

    #[test]
    fn search_phrase_with_stopword_matches() {
        let reader = make_reader(&[
            (
                b"pk1",
                "quarterly latency reports emitted by the ingest pipeline",
            ),
            (b"pk2", "reports without the other word"),
        ]);
        // Phrase eval approximates as a conjunction of present terms; the stop
        // word 'were' must drop so the phrase reduces to reports + emitted.
        let hits = reader.search_str("\"reports were emitted\"").unwrap();
        let pks: Vec<_> = hits.iter().map(|h| h.partition_key.as_slice()).collect();
        assert!(pks.contains(&b"pk1".as_slice()), "pk1 has reports+emitted");
        assert!(!pks.contains(&b"pk2".as_slice()), "pk2 lacks 'emitted'");
    }

    #[test]
    fn search_query_term_with_trailing_punctuation_matches() {
        // A single query term carrying punctuation must analyze to the same
        // token the index stored ("emitted." → "emitted"), not be looked up
        // verbatim.
        let reader = make_reader(&[(b"pk1", "latency reports emitted")]);
        let hits = reader.search_str("emitted.").unwrap();
        assert_eq!(hits.len(), 1, "'emitted.' must match indexed 'emitted'");
        assert_eq!(hits[0].partition_key, b"pk1");
    }

    #[test]
    fn search_not_with_only_stopword_still_returns_all_docs() {
        // `NOT was` excludes documents containing 'was'; since the analyzer
        // never indexed 'was', nothing is excluded → every document qualifies.
        let reader = make_reader(&[(b"pk1", "reports emitted"), (b"pk2", "python only")]);
        let hits = reader.search_str("NOT was").unwrap();
        let pks: Vec<_> = hits.iter().map(|h| h.partition_key.as_slice()).collect();
        assert!(
            pks.contains(&b"pk1".as_slice()),
            "pk1 not excluded by 'was'"
        );
        assert!(
            pks.contains(&b"pk2".as_slice()),
            "pk2 not excluded by 'was'"
        );
    }

    #[test]
    fn deserialize_invalid_magic_returns_err() {
        let bad = b"XXXX\x01\x00\x00\x00\x00";
        assert!(deserialize_fti(bad).is_err());
    }

    #[test]
    fn deserialize_truncated_returns_err() {
        let truncated = &b"FTIX"[..]; // only magic, nothing else
        assert!(deserialize_fti(truncated).is_err());
    }
}
