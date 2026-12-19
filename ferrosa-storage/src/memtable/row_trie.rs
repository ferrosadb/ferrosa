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

//! The clustered rows of one memtable partition, in a byte trie keyed by
//! [`ClusteringComparator::encode_sort_key`] (t_1150572d).
//!
//! A sorted `Vec` made a write whose clustering key lands mid-partition shift
//! the buffer's tail: O(N) per write, O(N^2) to replay a partition written in
//! random clustering order. Here a write costs one walk down the trie (at most
//! one level per sort-key byte, fewer where keys share bytes) and a shift
//! inside one leaf of at most [`LEAF_CAP`] rows, whatever the partition's size.
//!
//! # Shape
//!
//! - An **inner** node has a `depth`: every key below it shares its first
//!   `depth` bytes (its prefix). It holds `value`, the row whose key is exactly
//!   that prefix (at most one: the encoding is injective), and `children`
//!   sorted by a byte `lo`. Bytes a parent and child both share are not stored
//!   on the edge (a compressed, or Patricia, edge): a write or seek checks them
//!   against the child's leftmost row.
//! - A **leaf** child of an inner node at depth `d` covers the bytes
//!   `[lo, next lo)` at position `d`: every row's key has a byte at `d` in that
//!   range. It holds up to [`LEAF_CAP`] rows sorted by the table's
//!   [`ClusteringComparator`]. The root leaf covers every key.
//! - An **inner** child covers exactly the one byte `lo` at its parent's depth,
//!   and its own depth is deeper.
//!
//! In-order (value, then children by `lo`, each leaf in comparator order) is
//! bytewise order of the sort keys, which is comparator order because
//! `encode_sort_key` is an order embedding (proptested in
//! `ferrosa-common/tests/clustering_order_tests.rs`; the model and proof are
//! `specs/lean4/Ferrosa/Storage/MemtableRowTrie.lean`).
//!
//! A full leaf splits before it takes a new row: an append past its last byte
//! or a prepend before its first starts a new leaf, otherwise it splits at a
//! byte boundary (toward the end being written, so sequential writes leave
//! full leaves behind), and a leaf whose rows all share their byte becomes an
//! inner node at the length of their common prefix. A key that leaves a
//! compressed edge early splits the edge there. Nothing is ever rebalanced or
//! merged back: a memtable only grows until it is flushed.
//!
//! # Sharing
//!
//! Nodes sit behind `Arc` and every mutation goes through `Arc::make_mut`: a
//! clone of the trie is O(1), and a write into a trie a reader still holds
//! copies only the nodes on its path (path copying), never the partition.

use std::cell::RefCell;
use std::sync::Arc;

use ferrosa_common::schema::TableSchema;
use ferrosa_common::{ClusteringComparator, Error, Result, RowRange};
use ferrosa_sstable::reader::RowDirection;
use ferrosa_sstable::types::Row;

use super::sharded::{estimate_row_size, merge_into_stored_row, ARC_HEADER_BYTES};

/// Most rows a leaf holds. A mid-leaf insert shifts at most this many row
/// pointers, and a write into a trie a reader holds copies at most this many
/// per level.
pub(crate) const LEAF_CAP: usize = 128;

/// Rows reserved by a leaf a split starts: the end being written fills it.
const SPLIT_LEAF_CAPACITY: usize = LEAF_CAP;

/// Rows reserved by a leaf started for a byte no child covers yet.
const GAP_LEAF_CAPACITY: usize = 32;

/// Children reserved by a new inner node.
const INNER_CHILD_CAPACITY: usize = 4;

/// One child slot of an inner node.
const CHILD_SLOT_BYTES: usize = std::mem::size_of::<(u8, Arc<Node>)>();

/// More levels than any sort key has bytes: a walk that takes this many steps
/// is a broken trie, reported rather than looped on.
const MAX_LEVELS: usize = 1 << 20;

thread_local! {
    /// The sort key of the row being written or read. Reused, so a write
    /// allocates no key; it keeps the capacity of the longest key this thread
    /// has encoded (a clustering key is at most 64 KiB).
    static KEY: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    /// The sort key of a stored row, while a write or seek reads its bytes.
    static PROBE: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    /// A second stored row's sort key, while a split compares two.
    static SPARE: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

enum Node<T = Arc<Row>> {
    Leaf(Vec<T>),
    Inner(Inner<T>),
}

struct Inner<T = Arc<Row>> {
    /// The byte position this node branches on; every key below it shares
    /// the bytes before it.
    depth: usize,
    value: Option<T>,
    children: Vec<(u8, Arc<Node<T>>)>,
}

/// A path copy keeps the buffer's reserved capacity: the copy is charged
/// exactly what the node it replaces was, and its next insert does not
/// reallocate.
impl<T: Clone> Clone for Node<T> {
    fn clone(&self) -> Self {
        fn same_capacity<T: Clone>(items: &Vec<T>) -> Vec<T> {
            let mut copy = Vec::with_capacity(items.capacity());
            copy.extend(items.iter().cloned());
            copy
        }
        match self {
            Node::Leaf(rows) => Node::Leaf(same_capacity(rows)),
            Node::Inner(inner) => Node::Inner(Inner {
                depth: inner.depth,
                value: inner.value.clone(),
                children: same_capacity(&inner.children),
            }),
        }
    }
}

/// The clustered rows of one partition. See the module docs.
#[derive(Clone)]
pub(crate) struct RowTrie<T = Arc<Row>> {
    root: Option<Arc<Node<T>>>,
    len: usize,
}

/// What a write did: the change in [`RowTrie::heap_bytes`] and whether it
/// added a row (rather than merging into one).
struct Written {
    delta: isize,
    inserted: bool,
}

/// Where a byte at an inner node's depth leads.
enum Route {
    /// The leaf child at this index covers the byte.
    Leaf(usize),
    /// The inner child at this index is exactly the byte.
    Inner(usize),
    /// No child covers the byte; a new leaf for it goes at this index.
    Gap(usize),
}

/// One step of a write at an inner node.
enum Step {
    Done(Written),
    /// Descend into the inner child at this index; the heap bytes the splits
    /// that led there added.
    Descend(usize, isize),
}

/// A broken trie invariant: a bug, surfaced as a failed write or read rather
/// than a misplaced row.
fn invariant(what: &str) -> Error {
    Error::InvalidData(format!("memtable row trie invariant broken: {what}"))
}

fn node_bytes<T: Clone>(node: &Node<T>) -> usize {
    ARC_HEADER_BYTES
        + std::mem::size_of::<Node<T>>()
        + match node {
            Node::Leaf(rows) => rows.capacity() * std::mem::size_of::<T>(),
            Node::Inner(inner) => inner.children.capacity() * CHILD_SLOT_BYTES,
        }
}

fn signed(bytes: usize) -> isize {
    bytes as isize
}

/// Run `read` on `row`'s sort key (in the reused probe buffer).
fn with_probe<T: Clone, R>(order: &impl TrieOrder<T>, row: &T, read: impl FnOnce(&[u8]) -> R) -> R {
    PROBE.with(|probe| {
        let mut probe = probe.borrow_mut();
        probe.clear();
        order.encode(row, &mut probe);
        read(&probe)
    })
}

/// The byte at `depth` of `row`'s sort key, `None` when the key is shorter.
fn key_byte<T: Clone>(order: &impl TrieOrder<T>, row: &T, depth: usize) -> Option<u8> {
    with_probe(order, row, |key| key.get(depth).copied())
}

/// [`key_byte`] for a row a leaf at `depth` holds, which always has one.
fn leaf_byte<T: Clone>(order: &impl TrieOrder<T>, row: &T, depth: usize) -> Result<u8> {
    key_byte(order, row, depth).ok_or_else(|| invariant("a leaf row's key ends above its leaf"))
}

/// The length of the prefix the sort keys of `first` and `last` share.
fn common_prefix<T: Clone>(order: &impl TrieOrder<T>, first: &T, last: &T) -> usize {
    SPARE.with(|spare| {
        let mut first_key = spare.borrow_mut();
        first_key.clear();
        order.encode(first, &mut first_key);
        with_probe(order, last, |last_key| {
            first_key
                .iter()
                .zip(last_key)
                .take_while(|(a, b)| a == b)
                .count()
        })
    })
}

/// The leftmost row under `node`: its value, or its first child's.
fn leftmost<T: Clone>(node: &Node<T>) -> Result<&T> {
    let mut node = node;
    for _ in 0..MAX_LEVELS {
        match node {
            Node::Leaf(rows) => return rows.first().ok_or_else(|| invariant("an empty leaf")),
            Node::Inner(inner) => {
                if let Some(value) = &inner.value {
                    return Ok(value);
                }
                let (_, child) = inner
                    .children
                    .first()
                    .ok_or_else(|| invariant("an inner node with no rows"))?;
                node = child;
            }
        }
    }
    Err(invariant("no leftmost row within the level bound"))
}

/// The first position in `[from, to)` where `key` leaves the prefix the rows
/// under `node` share (or ends), `None` when it follows it to `to`.
fn leaves_prefix<T: Clone>(
    node: &Node<T>,
    key: &[u8],
    from: usize,
    to: usize,
    order: &impl TrieOrder<T>,
) -> Result<Option<(usize, std::cmp::Ordering)>> {
    // An edge that skips no byte has nothing to check (the common case).
    if to <= from {
        return Ok(None);
    }
    let rep = leftmost(node)?;
    Ok(with_probe(order, rep, |prefix| {
        (from..to)
            .find(|&at| key.get(at) != prefix.get(at))
            .map(|at| (at, key.get(at).cmp(&prefix.get(at))))
    }))
}

fn route<T: Clone>(children: &[(u8, Arc<Node<T>>)], byte: u8) -> Route {
    let after = children.partition_point(|(lo, _)| *lo <= byte);
    let Some(index) = after.checked_sub(1) else {
        return Route::Gap(0);
    };
    match &*children[index].1 {
        Node::Leaf(_) => Route::Leaf(index),
        Node::Inner(_) if children[index].0 == byte => Route::Inner(index),
        Node::Inner(_) => Route::Gap(after),
    }
}

impl<T> Default for RowTrie<T> {
    fn default() -> Self {
        Self { root: None, len: 0 }
    }
}

/// Key encoding and duplicate handling vary. Node layout, path copying,
/// byte routing and leaf splits are shared between both index levels.
pub(super) trait TrieOrder<T> {
    fn encode(&self, item: &T, out: &mut Vec<u8>);
    fn compare_items(&self, a: &T, b: &T) -> std::cmp::Ordering;
    fn merge(&self, old: &mut T, new: T, schema: &TableSchema) -> Result<isize>;
    fn retained(&self, _: &T) -> usize {
        0
    }
}
impl TrieOrder<Arc<Row>> for ClusteringComparator {
    fn encode(&self, item: &Arc<Row>, out: &mut Vec<u8>) {
        self.encode_sort_key(&item.clustering, out);
    }
    fn compare_items(&self, a: &Arc<Row>, b: &Arc<Row>) -> std::cmp::Ordering {
        self.compare(&a.clustering, &b.clustering)
    }
    fn merge(&self, old: &mut Arc<Row>, new: Arc<Row>, schema: &TableSchema) -> Result<isize> {
        merge_into_stored_row(old, new, schema)
    }
    fn retained(&self, r: &Arc<Row>) -> usize {
        estimate_row_size(r)
    }
}
impl<T: Clone> RowTrie<T> {
    /// How many rows the trie holds.
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Merge `row` into the row with the same clustering key, or insert it.
    /// Returns the change in retained bytes.
    pub(crate) fn upsert(
        &mut self,
        row: T,
        order: &impl TrieOrder<T>,
        schema: &TableSchema,
    ) -> Result<isize> {
        KEY.with(|key| {
            let mut key = key.borrow_mut();
            key.clear();
            order.encode(&row, &mut key);
            let written = self.upsert_encoded(row, &key, order, schema)?;
            if written.inserted {
                self.len += 1;
            }
            Ok(written.delta)
        })
    }

    fn upsert_encoded(
        &mut self,
        row: T,
        key: &[u8],
        order: &impl TrieOrder<T>,
        schema: &TableSchema,
    ) -> Result<Written> {
        let Some(root) = self.root.as_mut() else {
            let added = order.retained(&row);
            let leaf = Node::Leaf(vec![row]);
            let delta = signed(node_bytes(&leaf) + added);
            self.root = Some(Arc::new(leaf));
            return Ok(Written {
                delta,
                inserted: true,
            });
        };
        let full_root = match Arc::make_mut(root) {
            Node::Leaf(rows) => match rows.binary_search_by(|r| order.compare_items(r, &row)) {
                Ok(at) => {
                    return Ok(Written {
                        delta: order.merge(&mut rows[at], row, schema)?,
                        inserted: false,
                    })
                }
                Err(at) if rows.len() < LEAF_CAP => {
                    return Ok(insert_into_leaf(rows, at, row, order))
                }
                Err(_) => true,
            },
            Node::Inner(_) => false,
        };
        let mut grown = 0isize;
        if full_root {
            // The full root leaf moves under a new inner root.
            let leaf = self
                .root
                .take()
                .ok_or_else(|| invariant("the root vanished"))?;
            let inner = branch_leaf(leaf, order)?;
            grown = signed(node_bytes(&inner));
            self.root = Some(Arc::new(inner));
        }
        let root = self
            .root
            .as_mut()
            .ok_or_else(|| invariant("the root vanished"))?;
        let mut written = upsert_below(root, row, key, order, schema)?;
        written.delta += grown;
        Ok(written)
    }

    pub(super) fn lookup(
        &self,
        key: &[u8],
        order: &impl TrieOrder<T>,
        compare: impl Fn(&T) -> std::cmp::Ordering,
    ) -> Result<Option<&T>> {
        let Some(mut node) = self.root.as_deref() else {
            return Ok(None);
        };
        let mut checked = 0usize;
        for _ in 0..MAX_LEVELS {
            let inner = match node {
                Node::Leaf(rows) => {
                    return Ok(rows.binary_search_by(&compare).ok().map(|at| &rows[at]));
                }
                Node::Inner(inner) => inner,
            };
            if leaves_prefix(node, key, checked, inner.depth, order)?.is_some() {
                return Ok(None);
            }
            let Some(&byte) = key.get(inner.depth) else {
                return Ok(inner.value.as_ref());
            };
            match route(&inner.children, byte) {
                Route::Leaf(at) => node = &inner.children[at].1,
                Route::Inner(at) => {
                    node = &inner.children[at].1;
                    checked = inner.depth + 1;
                }
                Route::Gap(_) => return Ok(None),
            }
        }
        Err(invariant("a lookup walked past the level bound"))
    }
}
impl RowTrie {
    /// The row whose clustering key `order` holds equal to `clustering`.
    pub(crate) fn get(
        &self,
        clustering: &[u8],
        order: &ClusteringComparator,
    ) -> Result<Option<&Arc<Row>>> {
        KEY.with(|key| {
            let mut key = key.borrow_mut();
            key.clear();
            order.encode_sort_key(clustering, &mut key);
            self.lookup(&key, order, |r| order.compare(&r.clustering, clustering))
        })
    }

    /// Visit the rows in clustering order, starting after the row whose key is
    /// `after` (exclusive) when one is given, until `visit` returns `false`.
    pub(crate) fn visit(
        &self,
        after: Option<&[u8]>,
        order: &ClusteringComparator,
        visit: &mut dyn FnMut(&Arc<Row>) -> bool,
    ) -> Result<()> {
        let Some(root) = self.root.as_deref() else {
            return Ok(());
        };
        let mut stack: Vec<Frame<'_>> = Vec::new();
        match after {
            None => push_node(root, &mut stack),
            Some(after) => KEY.with(|key| {
                let mut key = key.borrow_mut();
                key.clear();
                order.encode_sort_key(after, &mut key);
                seek(root, &key, after, order, &mut stack)
            })?,
        }
        drain(stack, visit);
        Ok(())
    }

    /// Visit the rows of `range` from the end `direction` names, until `visit`
    /// returns `false`. Rows outside the range are never walked.
    pub(crate) fn visit_range(
        &self,
        range: &RowRange,
        order: &ClusteringComparator,
        direction: RowDirection,
        visit: &mut dyn FnMut(&Arc<Row>) -> bool,
    ) -> Result<()> {
        use std::cmp::Ordering::{Equal, Greater, Less};
        let Some(root) = self.root.as_deref() else {
            return Ok(());
        };
        let side = |row: &Row| range.locate(order, &row.clustering);
        let mut visit_inside = |row: &Arc<Row>| side(row) == Equal && visit(row);
        match direction {
            RowDirection::Ascending => {
                let rows = rows_after(root, &|row| side(row) == Less)?;
                drain(rows, &mut visit_inside);
            }
            RowDirection::Descending => {
                let rows = rows_of_prefix(root, &|row| side(row) != Greater)?;
                drain_backward(rows, &mut visit_inside);
            }
        }
        Ok(())
    }

    /// Every row, in clustering order.
    pub(crate) fn rows(&self) -> Vec<Arc<Row>> {
        let mut rows = Vec::with_capacity(self.len);
        if let Some(root) = self.root.as_deref() {
            let mut stack = Vec::new();
            push_node(root, &mut stack);
            drain(stack, &mut |row| {
                rows.push(Arc::clone(row));
                true
            });
        }
        rows
    }

    /// Heap bytes the trie holds: every node (its `Arc` allocation and child
    /// or row buffer at reserved capacity) and every row. Walks the whole
    /// trie: the write path keeps a running total from [`Self::upsert`]'s
    /// deltas instead.
    pub(crate) fn heap_bytes(&self) -> usize {
        let Some(root) = self.root.as_deref() else {
            return 0;
        };
        let mut total = 0usize;
        let mut pending: Vec<&Node> = vec![root];
        while let Some(node) = pending.pop() {
            total += node_bytes(node);
            match node {
                Node::Leaf(rows) => {
                    total += rows.iter().map(|r| estimate_row_size(r)).sum::<usize>();
                }
                Node::Inner(inner) => {
                    total += inner.value.as_deref().map_or(0, estimate_row_size);
                    pending.extend(inner.children.iter().map(|(_, child)| &**child));
                }
            }
        }
        total
    }

    /// Check the shape the module docs describe. For tests.
    #[cfg(test)]
    pub(crate) fn check_shape(
        &self,
        order: &ClusteringComparator,
    ) -> std::result::Result<(), String> {
        let mut counted = 0usize;
        if let Some(root) = self.root.as_deref() {
            check_node(root, &[], None, order, &mut counted)?;
        }
        if counted != self.len {
            return Err(format!("len {} but {counted} rows", self.len));
        }
        Ok(())
    }
}

fn insert_into_leaf<T: Clone>(
    rows: &mut Vec<T>,
    at: usize,
    row: T,
    order: &impl TrieOrder<T>,
) -> Written {
    let added = order.retained(&row);
    let slots_before = rows.capacity();
    rows.insert(at, row);
    Written {
        delta: signed(added + (rows.capacity() - slots_before) * std::mem::size_of::<T>()),
        inserted: true,
    }
}

/// Make the full `leaf` the one child of a new inner node at the length of its
/// rows' common prefix, the row that is exactly that prefix (if any) as the
/// node's value. `leaf` must be the only handle (it is mutated in place).
fn branch_leaf<T: Clone>(mut leaf: Arc<Node<T>>, order: &impl TrieOrder<T>) -> Result<Node<T>> {
    let Node::Leaf(rows) = Arc::make_mut(&mut leaf) else {
        return Err(invariant("branching an inner node"));
    };
    let (Some(first), Some(last)) = (rows.first(), rows.last()) else {
        return Err(invariant("branching an empty leaf"));
    };
    let depth = common_prefix(order, first, last);
    let value = match key_byte(order, first, depth) {
        None => Some(rows.remove(0)),
        Some(_) => None,
    };
    let first = rows
        .first()
        .ok_or_else(|| invariant("a full leaf held only its value"))?;
    let lo = leaf_byte(order, first, depth)?;
    let mut children = Vec::with_capacity(INNER_CHILD_CAPACITY);
    children.push((lo, leaf));
    Ok(Node::Inner(Inner {
        depth,
        value,
        children,
    }))
}

/// Write `row` (sort key `key`) into the trie under the inner node `node`.
fn upsert_below<T: Clone>(
    mut node: &mut Arc<Node<T>>,
    row: T,
    key: &[u8],
    order: &impl TrieOrder<T>,
    schema: &TableSchema,
) -> Result<Written> {
    let mut row = Some(row);
    let mut checked = 0usize;
    let mut grown = 0isize;
    for _ in 0..MAX_LEVELS {
        let depth = match &**node {
            Node::Inner(inner) => inner.depth,
            Node::Leaf(_) => return Err(invariant("descended into a leaf as an inner node")),
        };
        if let Some((at, _)) = leaves_prefix(node, key, checked, depth, order)? {
            let mut written = split_edge(node, at, take(&mut row)?, key, order)?;
            written.delta += grown;
            return Ok(written);
        }
        let Node::Inner(inner) = Arc::make_mut(node) else {
            return Err(invariant("descended into a leaf as an inner node"));
        };
        match settle(inner, &mut row, key, order, schema)? {
            Step::Done(mut written) => {
                written.delta += grown;
                return Ok(written);
            }
            Step::Descend(at, split) => {
                grown += split;
                checked = depth + 1;
                node = &mut inner.children[at].1;
            }
        }
    }
    Err(invariant("a write walked past the level bound"))
}

fn take<T: Clone>(row: &mut Option<T>) -> Result<T> {
    row.take()
        .ok_or_else(|| invariant("the row was placed twice"))
}

/// A key leaves the prefix shared under `node` at byte `at`: put a new inner
/// node at depth `at` in its place, holding `node` and the new row.
fn split_edge<T: Clone>(
    node: &mut Arc<Node<T>>,
    at: usize,
    row: T,
    key: &[u8],
    order: &impl TrieOrder<T>,
) -> Result<Written> {
    let existing_byte = leaf_byte(order, leftmost(node)?, at)?;
    let added = order.retained(&row);
    let mut children = Vec::with_capacity(INNER_CHILD_CAPACITY);
    let mut started = 0usize;
    let value = match key.get(at) {
        None => Some(row),
        Some(&byte) => {
            let mut rows = Vec::with_capacity(GAP_LEAF_CAPACITY);
            rows.push(row);
            let leaf = Node::Leaf(rows);
            started = node_bytes(&leaf);
            children.push((byte, Arc::new(leaf)));
            None
        }
    };
    // A second handle for the new node to own; replacing `node` drops the
    // first, so nothing is copied.
    let existing = Arc::clone(node);
    let slot = children.partition_point(|(lo, _)| *lo < existing_byte);
    children.insert(slot, (existing_byte, existing));
    let inner = Node::Inner(Inner {
        depth: at,
        value,
        children,
    });
    let delta = signed(node_bytes(&inner) + started + added);
    *node = Arc::new(inner);
    Ok(Written {
        delta,
        inserted: true,
    })
}

/// Place the row at `inner`: into its value slot, a leaf, or a new leaf,
/// splitting a full leaf first; or say which inner child to descend into.
fn settle<T: Clone>(
    inner: &mut Inner<T>,
    row: &mut Option<T>,
    key: &[u8],
    order: &impl TrieOrder<T>,
    schema: &TableSchema,
) -> Result<Step> {
    let depth = inner.depth;
    let Some(&byte) = key.get(depth) else {
        let row = take(row)?;
        let written = match inner.value.as_mut() {
            Some(stored) => Written {
                delta: order.merge(stored, row, schema)?,
                inserted: false,
            },
            None => {
                let added = order.retained(&row);
                inner.value = Some(row);
                Written {
                    delta: signed(added),
                    inserted: true,
                }
            }
        };
        return Ok(Step::Done(written));
    };
    let mut delta = 0isize;
    // A split leaves the row a leaf with room or an inner child: one split
    // before it lands.
    for _ in 0..3 {
        match route(&inner.children, byte) {
            Route::Inner(at) => return Ok(Step::Descend(at, delta)),
            Route::Gap(at) => {
                let slots_before = inner.children.capacity();
                let mut rows = Vec::with_capacity(GAP_LEAF_CAPACITY);
                let written_row = take(row)?;
                let added = order.retained(&written_row);
                rows.push(written_row);
                let leaf = Node::Leaf(rows);
                let bytes = node_bytes(&leaf) + added;
                inner.children.insert(at, (byte, Arc::new(leaf)));
                let slots = (inner.children.capacity() - slots_before) * CHILD_SLOT_BYTES;
                return Ok(Step::Done(Written {
                    delta: delta + signed(bytes + slots),
                    inserted: true,
                }));
            }
            Route::Leaf(at) => {
                let Node::Leaf(rows) = Arc::make_mut(&mut inner.children[at].1) else {
                    return Err(invariant("route named an inner child as a leaf"));
                };
                let new_row = row
                    .as_ref()
                    .ok_or_else(|| invariant("the row was placed twice"))?;
                match rows.binary_search_by(|r| order.compare_items(r, new_row)) {
                    Ok(found) => {
                        let merged = order.merge(&mut rows[found], take(row)?, schema)?;
                        return Ok(Step::Done(Written {
                            delta: delta + merged,
                            inserted: false,
                        }));
                    }
                    Err(slot) if rows.len() < LEAF_CAP => {
                        let mut written = insert_into_leaf(rows, slot, take(row)?, order);
                        written.delta += delta;
                        return Ok(Step::Done(written));
                    }
                    Err(slot) => {
                        delta += split_full_leaf(&mut inner.children, at, slot, byte, depth, order)?
                    }
                }
            }
        }
    }
    Err(invariant("a full leaf did not make room after splitting"))
}

/// Make room in the full leaf `children[at]` (under an inner node at depth
/// `depth`) for a row with byte `byte` there, landing at `slot`. Returns the
/// change in heap bytes. Rows keep their order; only node boundaries move.
fn split_full_leaf<T: Clone>(
    children: &mut Vec<(u8, Arc<Node<T>>)>,
    at: usize,
    slot: usize,
    byte: u8,
    depth: usize,
    order: &impl TrieOrder<T>,
) -> Result<isize> {
    let slots_before = children.capacity();
    let Node::Leaf(rows) = Arc::make_mut(&mut children[at].1) else {
        return Err(invariant("split of an inner node"));
    };
    let len = rows.len();
    let (Some(first), Some(last)) = (rows.first(), rows.last()) else {
        return Err(invariant("split of an empty leaf"));
    };
    let first_byte = leaf_byte(order, first, depth)?;
    let last_byte = leaf_byte(order, last, depth)?;

    let started = if slot == len && byte > last_byte {
        // Append past the leaf's last byte: a new leaf takes [byte, next).
        let leaf = Node::Leaf(Vec::with_capacity(SPLIT_LEAF_CAPACITY));
        let bytes = node_bytes(&leaf);
        children.insert(at + 1, (byte, Arc::new(leaf)));
        bytes
    } else if slot == 0 && byte < first_byte {
        // Prepend before its first byte: the full leaf now starts at its first
        // byte and a new leaf takes [lo, first byte).
        let lo = children[at].0;
        children[at].0 = first_byte;
        let leaf = Node::Leaf(Vec::with_capacity(SPLIT_LEAF_CAPACITY));
        let bytes = node_bytes(&leaf);
        children.insert(at, (lo, Arc::new(leaf)));
        bytes
    } else if first_byte < last_byte {
        let split = split_byte(rows, slot, first_byte, depth, order)?;
        let keep = first_index_at_or_above(rows, split, depth, order)?;
        let mut right = Vec::with_capacity(SPLIT_LEAF_CAPACITY);
        right.extend(rows.drain(keep..));
        let leaf = Node::Leaf(right);
        let bytes = node_bytes(&leaf);
        children.insert(at + 1, (split, Arc::new(leaf)));
        bytes
    } else {
        // Every row shares its byte here: the leaf moves under an inner node
        // at the length of the rows' common prefix.
        let (_, leaf) = children.remove(at);
        let inner = branch_leaf(leaf, order)?;
        let bytes = node_bytes(&inner);
        children.insert(at, (first_byte, Arc::new(inner)));
        bytes
    };
    let slots = (children.capacity() - slots_before) * CHILD_SLOT_BYTES;
    Ok(signed(started + slots))
}

/// The byte a leaf whose rows' bytes start at `first_byte` (and do not all
/// share it) splits at: the rows from it on start a new leaf. Toward the end
/// being written, so a run of appends or prepends leaves full leaves behind;
/// otherwise at the middle row.
fn split_byte<T: Clone>(
    rows: &[T],
    slot: usize,
    first_byte: u8,
    depth: usize,
    order: &impl TrieOrder<T>,
) -> Result<u8> {
    let last = rows
        .last()
        .ok_or_else(|| invariant("split of an empty leaf"))?;
    if slot == rows.len() {
        return leaf_byte(order, last, depth);
    }
    let middle = leaf_byte(order, &rows[rows.len() / 2], depth)?;
    if slot != 0 && middle > first_byte {
        return Ok(middle);
    }
    // Prepending, or the lower half all shares the first byte: split just
    // above it.
    let above = first_index_at_or_above(rows, first_byte + 1, depth, order)?;
    let row = rows
        .get(above)
        .ok_or_else(|| invariant("no row above the leaf's first byte"))?;
    leaf_byte(order, row, depth)
}

/// The index of the first row whose byte at `depth` is at least `byte`
/// (bytes at `depth` are non-decreasing along a leaf).
fn first_index_at_or_above<T: Clone>(
    rows: &[T],
    byte: u8,
    depth: usize,
    order: &impl TrieOrder<T>,
) -> Result<usize> {
    let (mut low, mut high) = (0usize, rows.len());
    while low < high {
        let mid = low + (high - low) / 2;
        if leaf_byte(order, &rows[mid], depth)? < byte {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    Ok(low)
}

/// A pending piece of an in-order walk.
enum Frame<'a> {
    Rows(&'a [Arc<Row>]),
    Children(&'a [(u8, Arc<Node>)]),
}

fn push_node<'a>(node: &'a Node, stack: &mut Vec<Frame<'a>>) {
    match node {
        Node::Leaf(rows) => stack.push(Frame::Rows(rows)),
        Node::Inner(inner) => {
            stack.push(Frame::Children(&inner.children));
            stack.push(Frame::Rows(inner.value.as_slice()));
        }
    }
}

/// Stack what follows `after` (sort key `key`) in an in-order walk from `root`.
fn seek<'a>(
    root: &'a Node,
    key: &[u8],
    after: &[u8],
    order: &ClusteringComparator,
    stack: &mut Vec<Frame<'a>>,
) -> Result<()> {
    let mut node = root;
    let mut checked = 0usize;
    for _ in 0..MAX_LEVELS {
        let inner = match node {
            Node::Leaf(rows) => {
                let from = rows.partition_point(|r| order.compare(&r.clustering, after).is_le());
                stack.push(Frame::Rows(&rows[from..]));
                return Ok(());
            }
            Node::Inner(inner) => inner,
        };
        if let Some((_, side)) = leaves_prefix(node, key, checked, inner.depth, order)? {
            // `after` leaves this subtree's prefix: all of it sorts after
            // (`after` is smaller there, or ends) or all of it before.
            if side.is_lt() {
                push_node(node, stack);
            }
            return Ok(());
        }
        // The value's key is a prefix of `key` (or equal): never after it.
        let Some(&byte) = key.get(inner.depth) else {
            stack.push(Frame::Children(&inner.children));
            return Ok(());
        };
        let covering = inner.children.partition_point(|(lo, _)| *lo <= byte);
        stack.push(Frame::Children(&inner.children[covering..]));
        let Some(index) = covering.checked_sub(1) else {
            return Ok(());
        };
        let (lo, child) = &inner.children[index];
        match &**child {
            Node::Leaf(_) => node = child,
            Node::Inner(_) if *lo == byte => {
                node = child;
                checked = inner.depth + 1;
            }
            // An inner child for a smaller byte: all of it sorts before.
            Node::Inner(_) => return Ok(()),
        }
    }
    Err(invariant("a seek walked past the level bound"))
}

fn drain(mut stack: Vec<Frame<'_>>, visit: &mut dyn FnMut(&Arc<Row>) -> bool) {
    while let Some(frame) = stack.pop() {
        match frame {
            Frame::Rows(rows) => {
                for row in rows {
                    if !visit(row) {
                        return;
                    }
                }
            }
            Frame::Children(children) => {
                let Some(((_, first), rest)) = children.split_first() else {
                    continue;
                };
                stack.push(Frame::Children(rest));
                push_node(first, &mut stack);
            }
        }
    }
}

/// How many of `children` begin with a row `in_prefix` holds for.
/// `in_prefix` must hold for the first rows in order and for no later one.
fn children_begun(children: &[(u8, Arc<Node>)], in_prefix: &dyn Fn(&Row) -> bool) -> Result<usize> {
    let (mut low, mut high) = (0usize, children.len());
    while low < high {
        let mid = low + (high - low) / 2;
        if in_prefix(leftmost(&children[mid].1)?) {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    Ok(low)
}

/// Stack the rows after the prefix `in_prefix` holds for, for [`drain`].
fn rows_after<'a>(root: &'a Node, in_prefix: &dyn Fn(&Row) -> bool) -> Result<Vec<Frame<'a>>> {
    let mut stack = Vec::new();
    let mut node = root;
    for _ in 0..MAX_LEVELS {
        let inner = match node {
            Node::Leaf(rows) => {
                let from = rows.partition_point(|row| in_prefix(row));
                stack.push(Frame::Rows(&rows[from..]));
                return Ok(stack);
            }
            Node::Inner(inner) => inner,
        };
        if inner.value.as_ref().is_some_and(|row| !in_prefix(row)) {
            push_node(node, &mut stack);
            return Ok(stack);
        }
        // Only the last child that has begun can hold the end of the prefix.
        let begun = children_begun(&inner.children, in_prefix)?;
        stack.push(Frame::Children(&inner.children[begun..]));
        let Some(index) = begun.checked_sub(1) else {
            return Ok(stack);
        };
        node = &inner.children[index].1;
    }
    Err(invariant("a range seek walked past the level bound"))
}

/// Stack the rows of the prefix `in_prefix` holds for, for [`drain_backward`].
fn rows_of_prefix<'a>(root: &'a Node, in_prefix: &dyn Fn(&Row) -> bool) -> Result<Vec<Frame<'a>>> {
    let mut stack = Vec::new();
    let mut node = root;
    for _ in 0..MAX_LEVELS {
        let inner = match node {
            Node::Leaf(rows) => {
                let to = rows.partition_point(|row| in_prefix(row));
                stack.push(Frame::Rows(&rows[..to]));
                return Ok(stack);
            }
            Node::Inner(inner) => inner,
        };
        if inner.value.as_ref().is_some_and(|row| !in_prefix(row)) {
            return Ok(stack);
        }
        stack.push(Frame::Rows(inner.value.as_slice()));
        let begun = children_begun(&inner.children, in_prefix)?;
        let Some(index) = begun.checked_sub(1) else {
            return Ok(stack);
        };
        stack.push(Frame::Children(&inner.children[..index]));
        node = &inner.children[index].1;
    }
    Err(invariant("a range seek walked past the level bound"))
}

/// [`drain`], from the last row to the first.
fn drain_backward(mut stack: Vec<Frame<'_>>, visit: &mut dyn FnMut(&Arc<Row>) -> bool) {
    while let Some(frame) = stack.pop() {
        match frame {
            Frame::Rows(rows) => {
                for row in rows.iter().rev() {
                    if !visit(row) {
                        return;
                    }
                }
            }
            Frame::Children(children) => {
                let Some(((_, last), rest)) = children.split_last() else {
                    continue;
                };
                stack.push(Frame::Children(rest));
                match &**last {
                    Node::Leaf(rows) => stack.push(Frame::Rows(rows)),
                    Node::Inner(inner) => {
                        stack.push(Frame::Rows(inner.value.as_slice()));
                        stack.push(Frame::Children(&inner.children));
                    }
                }
            }
        }
    }
}

/// Check `node` against the module docs: `required` is the prefix its path
/// fixes, `range` the depth and `[lo, hi)` byte range a leaf child covers.
#[cfg(test)]
fn check_node(
    node: &Node,
    required: &[u8],
    range: Option<(usize, u8, Option<u8>)>,
    order: &ClusteringComparator,
    counted: &mut usize,
) -> std::result::Result<(), String> {
    let key_of = |row: &Row| {
        let mut key = Vec::new();
        order.encode_sort_key(&row.clustering, &mut key);
        key
    };
    match node {
        Node::Leaf(rows) => {
            if rows.is_empty() || rows.len() > LEAF_CAP {
                return Err(format!("leaf of {} rows", rows.len()));
            }
            for pair in rows.windows(2) {
                if !order
                    .compare(&pair[0].clustering, &pair[1].clustering)
                    .is_lt()
                {
                    return Err("leaf rows out of order".into());
                }
            }
            for row in rows {
                let key = key_of(row);
                if !key.starts_with(required) {
                    return Err("leaf row outside its prefix".into());
                }
                if let Some((depth, lo, hi)) = range {
                    let byte = *key.get(depth).ok_or("leaf row ends at its depth")?;
                    if byte < lo || hi.is_some_and(|hi| byte >= hi) {
                        return Err(format!("leaf row byte {byte} outside [{lo}, {hi:?})"));
                    }
                }
            }
            *counted += rows.len();
        }
        Node::Inner(inner) => {
            let rep = key_of(leftmost(node).map_err(|e| e.to_string())?);
            if inner.depth < required.len() || rep.len() < inner.depth {
                return Err(format!("inner depth {} above its path", inner.depth));
            }
            let prefix = &rep[..inner.depth];
            if !prefix.starts_with(required) {
                return Err("inner prefix leaves its path".into());
            }
            if let Some(value) = &inner.value {
                if key_of(value) != prefix {
                    return Err("value is not its node's prefix".into());
                }
                *counted += 1;
            }
            if inner.children.is_empty() {
                return Err("inner node with no children".into());
            }
            for (i, (lo, child)) in inner.children.iter().enumerate() {
                let next = inner.children.get(i + 1).map(|(next, _)| *next);
                if next.is_some_and(|next| next <= *lo) {
                    return Err("children out of order".into());
                }
                match &**child {
                    Node::Leaf(_) => check_node(
                        child,
                        prefix,
                        Some((inner.depth, *lo, next)),
                        order,
                        counted,
                    )?,
                    Node::Inner(grandchild) => {
                        let mut deeper = prefix.to_vec();
                        deeper.push(*lo);
                        if grandchild.depth <= inner.depth {
                            return Err("inner child not deeper than its parent".into());
                        }
                        check_node(child, &deeper, None, order, counted)?;
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(feature = "skiplist-memtable")]
impl<T: Clone> RowTrie<T> {
    /// One root handle and one frame per level, independent of shard size.
    /// A concurrent split copies the affected path, preserving this cursor.
    pub(super) fn cursor(&self) -> impl Iterator<Item = T> + use<T> {
        let mut stack = Vec::new();
        if let Some(root) = &self.root {
            stack.push((root.clone(), 0usize));
        }
        std::iter::from_fn(move || loop {
            let (node, pos) = stack.last_mut()?;
            let at = *pos;
            *pos += 1;
            match node.as_ref() {
                Node::Leaf(items) => {
                    if let Some(item) = items.get(at) {
                        return Some(item.clone());
                    }
                }
                Node::Inner(inner) if at == 0 => {
                    if let Some(item) = &inner.value {
                        return Some(item.clone());
                    }
                    continue;
                }
                Node::Inner(inner) => {
                    if let Some((_, child)) = inner.children.get(at - 1) {
                        let next = child.clone();
                        stack.push((next, 0));
                        continue;
                    }
                }
            }
            stack.pop();
        })
    }
}

#[cfg(test)]
mod allocation_tests {
    use super::*;

    #[test]
    fn generic_nodes_charge_their_actual_entry_layout() {
        type Wide = [u64; 8];
        let node = Node::<Wide>::Leaf(Vec::with_capacity(4));
        assert_eq!(
            node_bytes(&node),
            ARC_HEADER_BYTES + std::mem::size_of_val(&node) + 4 * std::mem::size_of::<Wide>()
        );
    }
}
