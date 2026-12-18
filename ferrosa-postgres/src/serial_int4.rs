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

//! Standalone SERIAL uses a distinct durable high-water mark per column.
//! Reserve the whole INSERT before using any id. Rollback leaves a gap.
//! Replicated deployments require a consensus allocator and refuse this path.
use ferrosa_schema::TableMetadata;
use std::path::{Path, PathBuf};
use uuid::Uuid;

const PREFIX: &str = "serial4:";
pub(crate) fn extension(column: &str) -> (String, String) {
    (
        format!("{}{column}", crate::pg_default::SERIAL_PREFIX),
        format!("{PREFIX}{}", Uuid::new_v4()),
    )
}

#[derive(Clone, Copy)]
pub(crate) struct Sequence {
    id: Uuid,
    max: i64,
}

pub(crate) fn sequence(meta: &TableMetadata, column: &str) -> Result<Option<Sequence>, String> {
    if let Some(id) = meta
        .extensions
        .get(&format!("pg.bigserial_sequence.{column}"))
    {
        return Ok(Some(Sequence {
            id: Uuid::parse_str(id).map_err(|e| e.to_string())?,
            max: i64::MAX,
        }));
    }
    meta.extensions
        .get(&format!("{}{column}", crate::pg_default::SERIAL_PREFIX))
        .and_then(|s| s.strip_prefix(PREFIX))
        .map(|s| {
            Uuid::parse_str(s)
                .map(|id| Sequence {
                    id,
                    max: i64::from(i32::MAX),
                })
                .map_err(|e| e.to_string())
        })
        .transpose()
}

pub(crate) async fn allocate(
    dir: PathBuf,
    id: Sequence,
    count: Option<usize>,
) -> Result<i64, String> {
    tokio::task::spawn_blocking(move || reserve(&dir, id, count))
        .await
        .map_err(|e| e.to_string())?
}

/// None initializes a fresh sequence. Never recreate a missing counter during INSERT.
fn reserve(
    dir: &Path,
    Sequence { id, max }: Sequence,
    count: Option<usize>,
) -> Result<i64, String> {
    let name = format!("pg-serial-{id}.json");
    let path = dir.join(&name);
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .read(true)
        .open(dir.join(".pg-serial.lock"))
        .map_err(|e| e.to_string())?;
    lock.lock().map_err(|e| e.to_string())?;
    let (previous, end) = if let Some(n) = count {
        // A decimal u64 fits in 20 bytes. Never accept a truncated prefix.
        let mut buf = [0u8; 20];
        let len = std::fs::File::open(&path)
            .and_then(|mut file| std::io::copy(&mut file, &mut &mut buf[..]))
            .map_err(|e| format!("cannot read SERIAL counter: {e}"))?;
        let previous = std::str::from_utf8(&buf[..len as usize])
            .map_err(|e| format!("invalid SERIAL counter: {e}"))?
            .parse::<u64>()
            .map_err(|e| format!("invalid SERIAL counter: {e}"))?;
        let end = u64::try_from(n)
            .ok()
            .and_then(|n| previous.checked_add(n))
            .filter(|end| *end <= max as u64 && *end > previous)
            .ok_or_else(|| "SERIAL sequence exhausted".to_owned())?;
        (previous, end)
    } else {
        if path.try_exists().map_err(|e| e.to_string())? {
            return Err("SERIAL counter already exists".into());
        }
        (0, 0)
    };
    ferrosa_storage::schema_snapshot::persist_bounded_json(dir, &name, &end)
        .map_err(|e| e.to_string())?;
    i64::try_from(previous + 1).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bigserial_reaches_the_last_int8_without_wrapping() {
        let dir = tempfile::tempdir().unwrap();
        let seq = Sequence {
            id: Uuid::new_v4(),
            max: i64::MAX,
        };
        let path = dir.path().join(format!("pg-serial-{}.json", seq.id));
        std::fs::write(&path, (i64::MAX - 1).to_string()).unwrap();
        assert_eq!(reserve(dir.path(), seq, Some(1)).unwrap(), i64::MAX);
        assert!(reserve(dir.path(), seq, Some(1)).is_err());
        assert_eq!(std::fs::read_to_string(path).unwrap(), i64::MAX.to_string());
    }

    #[test]
    fn durable_ranges_are_disjoint_and_missing_state_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let id = Sequence {
            id: Uuid::new_v4(),
            max: i64::from(i32::MAX),
        };
        assert!(reserve(dir.path(), id, Some(1)).is_err());
        reserve(dir.path(), id, None).unwrap();
        assert!(reserve(dir.path(), id, None).is_err());
        let mut starts = std::thread::scope(|s| {
            let workers: Vec<_> = (0..4)
                .map(|_| s.spawn(|| reserve(dir.path(), id, Some(3)).unwrap()))
                .collect();
            workers
                .into_iter()
                .map(|w| w.join().unwrap())
                .collect::<Vec<_>>()
        });
        starts.sort();
        assert_eq!(starts, [1, 4, 7, 10]);
        assert!(reserve(dir.path(), id, Some(i32::MAX as usize)).is_err());
        assert_eq!(reserve(dir.path(), id, Some(1)).unwrap(), 13);
    }
}
