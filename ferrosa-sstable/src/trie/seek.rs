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

//! Ordered seeks in a trie: the first entry from a position, the last before it.
//! Correctness: Agrees with a sorted list of the trie's keys at every position.
//! Last revised: 2026-12-17
//! Last changed: Added, so a range read starts at its first row (t_321e923b).
//!
//! A position is just before or just after every key that starts with the
//! given bytes. Each call reads one node per byte of the keys on its path.

use ferrosa_common::{Error, Result};

use super::walker::MAX_NODE_READ_BYTES;
use crate::io::ReadAt;
use crate::trie::node::{decode_payload, payload_size, NodeView};

/// Which side of the keys starting with the sought bytes the position is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Before,
    After,
}

/// What a seek needs from one node.
struct Node {
    payload: Option<i64>,
    /// The child for the sought byte.
    child: Option<u64>,
    /// The nearest child below the sought byte, or the last one without it.
    below: Option<u64>,
    /// The nearest child above the sought byte, or the first one without it.
    above: Option<u64>,
}

fn read_node(reader: &impl ReadAt, pos: u64, byte: Option<u8>) -> Result<Node> {
    let len = reader.len()?;
    if pos >= len {
        return Err(Error::InvalidData(format!(
            "trie node position {pos} out of bounds (len={len})"
        )));
    }
    let mut scratch = [0u8; MAX_NODE_READ_BYTES];
    let read_len = MAX_NODE_READ_BYTES.min((len - pos) as usize);
    let buf = reader.read_exact_slice(&mut scratch[..read_len], pos)?;
    let view = NodeView::read(buf)?;
    let payload = if view.payload_bits == 0 {
        None
    } else {
        let end = view.payload_position + payload_size(view.payload_bits);
        let bytes = buf
            .get(view.payload_position..end)
            .ok_or_else(|| Error::InvalidData("payload extends beyond buffer".into()))?;
        Some(decode_payload(view.payload_bits, bytes)?.1)
    };
    let mut node = Node {
        payload,
        child: None,
        below: None,
        above: None,
    };
    for slot in 0..view.slots() {
        let Some((transition, distance)) = view.slot(slot)? else {
            continue;
        };
        // Children are written first, so each is at a lower position. This is
        // also what makes every descent end.
        if distance == 0 || distance > pos {
            return Err(Error::InvalidData(format!(
                "child distance {distance} is not within position {pos}"
            )));
        }
        let child = pos - distance;
        match byte.map(|b| transition.cmp(&b)) {
            Some(std::cmp::Ordering::Equal) => node.child = Some(child),
            Some(std::cmp::Ordering::Less) => node.below = Some(child),
            Some(std::cmp::Ordering::Greater) => {
                node.above = Some(child);
                break;
            }
            None => {
                node.below = Some(child);
                node.above = node.above.or(Some(child));
            }
        }
    }
    Ok(node)
}

/// The payload of the first key after the position, or `None` past the last.
pub fn first_from(reader: &impl ReadAt, root: u64, key: &[u8], side: Side) -> Result<Option<i64>> {
    let mut pos = root;
    let mut next = None;
    for &byte in key {
        let node = read_node(reader, pos, Some(byte))?;
        next = node.above.or(next);
        match node.child {
            Some(child) => pos = child,
            None => return next.map(|n| first_under(reader, n)).transpose(),
        }
    }
    let start = match side {
        Side::Before => Some(pos),
        Side::After => next,
    };
    start.map(|n| first_under(reader, n)).transpose()
}

/// The payload of the last key before the position, or `None` before the first.
pub fn last_until(reader: &impl ReadAt, root: u64, key: &[u8], side: Side) -> Result<Option<i64>> {
    /// The keys passed most recently on the way down.
    enum Passed {
        Entry(i64),
        Subtree(u64),
    }
    let mut pos = root;
    let mut passed = None;
    let mut found = true;
    for &byte in key {
        let node = read_node(reader, pos, Some(byte))?;
        // A node's own key sorts before every key under it.
        passed = node
            .below
            .map(Passed::Subtree)
            .or(node.payload.map(Passed::Entry))
            .or(passed);
        match node.child {
            Some(child) => pos = child,
            None => {
                found = false;
                break;
            }
        }
    }
    if found && side == Side::After {
        return last_under(reader, pos).map(Some);
    }
    match passed {
        None => Ok(None),
        Some(Passed::Entry(payload)) => Ok(Some(payload)),
        Some(Passed::Subtree(node)) => last_under(reader, node).map(Some),
    }
}

fn first_under(reader: &impl ReadAt, mut pos: u64) -> Result<i64> {
    loop {
        let node = read_node(reader, pos, None)?;
        match (node.payload, node.above) {
            (Some(payload), _) => return Ok(payload),
            (None, Some(child)) => pos = child,
            (None, None) => return Err(empty_node(pos)),
        }
    }
}

fn last_under(reader: &impl ReadAt, mut pos: u64) -> Result<i64> {
    loop {
        let node = read_node(reader, pos, None)?;
        match (node.below, node.payload) {
            (Some(child), _) => pos = child,
            (None, Some(payload)) => return Ok(payload),
            (None, None) => return Err(empty_node(pos)),
        }
    }
}

fn empty_node(pos: u64) -> Error {
    Error::InvalidData(format!("trie node at {pos} has no entry and no child"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trie::builder::{TrieBuilder, TriePayload};

    /// Keys that share prefixes, contain each other, and fan out wide enough
    /// for sparse and dense nodes.
    fn keys() -> Vec<Vec<u8>> {
        let mut keys: Vec<Vec<u8>> = vec![b"a".to_vec(), b"ab".to_vec(), b"abc".to_vec()];
        keys.extend((0..=255u8).step_by(3).map(|b| vec![b'm', b]));
        keys.extend((0..200u8).map(|b| vec![b'p', b, b ^ 0x55]));
        keys.extend([vec![0xFF], vec![0xFF, 0x00], vec![0xFF, 0xFF, 0xFF]]);
        keys.sort();
        keys.dedup();
        keys
    }

    fn trie(keys: &[Vec<u8>]) -> (Vec<u8>, u64) {
        let mut builder = TrieBuilder::new();
        for (i, key) in keys.iter().enumerate() {
            let payload = TriePayload {
                hash: None,
                position: i as i64,
            };
            builder.add(key, payload).unwrap();
        }
        builder.finish().unwrap()
    }

    #[test]
    fn seeks_agree_with_a_sorted_list() {
        let keys = keys();
        let (data, root) = trie(&keys);
        let mut probes = keys.clone();
        probes.push(Vec::new());
        for a in (0..=255u8).step_by(5) {
            probes.push(vec![a]);
            probes.extend((0..=255u8).step_by(7).map(|b| vec![a, b]));
            probes.extend([vec![b'm', a], vec![b'p', a], vec![b'p', a, a]]);
        }
        assert!(probes.len() > 2_000, "test setup: too few probes");
        for probe in &probes {
            let before = keys.partition_point(|k| k < probe);
            let after = keys.partition_point(|k| k < probe || k.starts_with(probe));
            for (side, at) in [(Side::Before, before), (Side::After, after)] {
                let next = (at < keys.len()).then_some(at as i64);
                let previous = at.checked_sub(1).map(|i| i as i64);
                let what = format!("{side:?} {probe:02x?}");
                assert_eq!(
                    first_from(&data, root, probe, side).unwrap(),
                    next,
                    "{what}"
                );
                assert_eq!(
                    last_until(&data, root, probe, side).unwrap(),
                    previous,
                    "{what}"
                );
            }
        }
    }

    /// A child that points at itself must be an error, not an endless descent.
    #[test]
    fn a_node_that_is_its_own_child_is_an_error() {
        // Single8, no payload, transition 'a', distance 0.
        let type_byte = (crate::trie::node::NodeType::Single8 as u8) << 4;
        let data = vec![type_byte, b'a', 0];
        assert!(first_from(&data, 0, b"", Side::Before).is_err());
        assert!(last_until(&data, 0, b"", Side::After).is_err());
    }
}
