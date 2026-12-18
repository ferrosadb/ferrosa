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

//! Full-precision one-list IVFFlat sidecars. All postings are streamed in
//! input order. A single list needs no training or centroid comparison.
use super::{distance_le, DistanceMetric, IndexError, IndexResult, RowPosition};
use std::io::Write;

const MAGIC: &[u8; 8] = b"FIVFL2\0\x01";
const HEADER: usize = 12;

fn corrupt() -> IndexError {
    IndexError::Corrupt("invalid full-precision IVF list".into())
}

/// Stream a single L2 posting list. The enclosing storage layer owns publication.
/// The fixed-width records contain one position and the original float bits.
pub fn build<V: AsRef<[f32]>, W: Write>(
    entries: impl IntoIterator<Item = (RowPosition, V)>,
    mut out: W,
) -> Result<u64, IndexError> {
    let mut rows = entries.into_iter().peekable();
    let dim = rows.peek().map_or(0, |(_, v)| v.as_ref().len());
    if dim == 0 || dim > super::VECTOR_MAX_DIMENSIONS_F32 as usize {
        return Err(corrupt());
    }
    let mut hash = crc32fast::Hasher::new();
    let mut size = 0u64;
    let mut emit = |bytes: &[u8]| -> Result<(), IndexError> {
        out.write_all(bytes)?;
        hash.update(bytes);
        size = size.checked_add(bytes.len() as u64).ok_or_else(corrupt)?;
        Ok(())
    };
    emit(MAGIC)?;
    emit(&(dim as u32).to_le_bytes())?;
    let mut buf = [0u8; 1024];
    for (pos, v) in rows {
        let v = v.as_ref();
        if v.len() != dim {
            return Err(IndexError::DimensionMismatch {
                expected: dim,
                got: v.len(),
            });
        }
        emit(&pos.offset.to_le_bytes())?;
        for part in v.chunks(256) {
            for (chunk, f) in buf.as_chunks_mut::<4>().0.iter_mut().zip(part) {
                if !f.is_finite() {
                    return Err(corrupt());
                }
                chunk.copy_from_slice(&f.to_le_bytes());
            }
            emit(&buf[..part.len() * 4])?;
        }
    }
    out.write_all(&hash.finalize().to_le_bytes())?;
    Ok(size + 4)
}

/// Validate the checksum and layout before trusting mapped row offsets.
pub fn inspect(bytes: &[u8]) -> Result<(usize, usize), IndexError> {
    let (data, crc) = bytes.split_last_chunk::<4>().ok_or_else(corrupt)?;
    if data.len() <= HEADER
        || !data.starts_with(MAGIC)
        || crc32fast::hash(data) != u32::from_le_bytes(*crc)
    {
        return Err(corrupt());
    }
    let dim = u32::from_le_bytes(data[8..HEADER].try_into().map_err(|_| corrupt())?) as usize;
    if dim == 0 || dim > super::VECTOR_MAX_DIMENSIONS_F32 as usize {
        return Err(corrupt());
    }
    let stride = 8 + 4 * dim;
    if !(data.len() - HEADER).is_multiple_of(stride) {
        return Err(corrupt());
    }
    Ok(((data.len() - HEADER) / stride, dim))
}

/// Single-row scope for a SQL L2 scan. Preserve SQL's serial f32 addition
/// order and rank squared distances before the f64 square root.
pub fn single_squared(bytes: &[u8], query: &[f32]) -> Result<Option<f32>, IndexError> {
    let (rows, dim) = inspect(bytes)?;
    if rows != 1 || dim != query.len() {
        return Ok(None);
    }
    let score = bytes[HEADER + 8..bytes.len() - 4]
        .as_chunks::<4>()
        .0
        .iter()
        .zip(query)
        .map(|(chunk, q)| {
            let delta = f32::from_le_bytes(*chunk) - q;
            delta * delta
        })
        .sum::<f32>();
    Ok(score.is_finite().then_some(score))
}

/// Score mapped postings in place and retain at most k row references.
pub fn search(bytes: &[u8], query: &[f32], k: usize) -> Result<Vec<IndexResult>, IndexError> {
    let (count, dim) = inspect(bytes)?;
    if query.len() != dim {
        return Err(IndexError::DimensionMismatch {
            expected: dim,
            got: query.len(),
        });
    }
    if !query.iter().all(|v| v.is_finite()) {
        return Err(corrupt());
    }
    if k == 0 {
        return Ok(Vec::new());
    }
    let mut best = std::collections::BinaryHeap::with_capacity(k.min(count));
    for posting in bytes[HEADER..bytes.len() - 4].chunks_exact(8 + 4 * dim) {
        let (pos, vector) = posting.split_first_chunk::<8>().ok_or_else(corrupt)?;
        let score = distance_le(&DistanceMetric::L2, vector, query);
        if score.is_nan() {
            return Err(corrupt());
        }
        // Non-negative L2 distances preserve order in unsigned IEEE bits.
        let key = (score.to_bits(), u64::from_le_bytes(*pos));
        if best.len() < k {
            best.push(key);
        } else if let Some(mut worst) = best.peek_mut() {
            if key < *worst {
                *worst = key;
            }
        }
    }
    Ok(best
        .into_sorted_vec()
        .into_iter()
        .map(|(bits, offset)| IndexResult {
            position: RowPosition::new(offset),
            score: f32::from_bits(bits),
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_list_boundaries_and_corruption() {
        let points = [
            (RowPosition::new(8), [9., 0.]),
            (RowPosition::new(4), [0., 1.]),
            (RowPosition::new(2), [0., 1.]),
        ];
        let mut bytes = Vec::new();
        let size = build(points, &mut bytes).unwrap();
        assert_eq!(size, bytes.len() as u64);
        assert_eq!(inspect(&bytes).unwrap(), (3, 2));
        let hits = search(&bytes, &[0., 1.], 2).unwrap();
        assert_eq!(
            hits.iter().map(|h| h.position.offset).collect::<Vec<_>>(),
            [2, 4]
        );
        assert!(search(&bytes, &[1.], 2).is_err());
        assert!(search(&bytes, &[1., 0.], 0).unwrap().is_empty());
        assert_eq!(search(&bytes, &[0., 0.], usize::MAX).unwrap().len(), 3);
        for len in 0..bytes.len() {
            assert!(inspect(&bytes[..len]).is_err());
        }
        bytes[16] ^= 1;
        assert!(search(&bytes, &[0., 0.], 3).is_err());
    }
}
