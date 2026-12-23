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

//! Disposable immutable index pages held in the native SSTable cache.
//! File contents are local to the current process and never published as SSTables.
use crate::{
    compression::Compression,
    resident_cache::{self, chunks::CacheHandle},
};
use ferrosa_common::{Error, Result};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    sync::Mutex,
};

struct Page {
    offset: u64,
    stored: usize,
    plain: usize,
    crc: u32,
}

/// A sequence of checksummed LZ4 pages with an anonymous backing file.
/// One handle owns all page admissions. Dropping the index releases both.
pub struct Projection {
    file: Mutex<File>,
    cache: CacheHandle,
    pages: Vec<Page>,
}

impl Projection {
    /// Use the node's shared cache and its existing eviction policy.
    pub fn new() -> Result<Self> {
        Self::with_cache(resident_cache::global()?.handle())
    }

    fn with_cache(cache: CacheHandle) -> Result<Self> {
        Ok(Self {
            file: Mutex::new(tempfile::tempfile()?),
            cache,
            pages: Vec::new(),
        })
    }

    /// Append one immutable page. Cache admission is optional.
    pub fn append(&mut self, bytes: &[u8]) -> Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        let compressed = Compression::Lz4.compress(bytes)?;
        let file = self.file.get_mut().unwrap_or_else(|e| e.into_inner());
        let offset = file.seek(SeekFrom::End(0))?;
        file.write_all(&compressed)?;
        self.cache.admit_written(self.pages.len(), bytes, false);
        self.pages.push(Page {
            offset,
            stored: compressed.len(),
            plain: bytes.len(),
            crc: crc32fast::hash(&compressed),
        });
        Ok(())
    }

    fn load(&self, page: &Page, out: &mut [u8]) -> Result<usize> {
        let mut compressed = vec![0; page.stored];
        {
            let mut f = self.file.lock().unwrap_or_else(|e| e.into_inner());
            f.seek(SeekFrom::Start(page.offset))?;
            f.read_exact(&mut compressed)?;
        }
        if crc32fast::hash(&compressed) != page.crc
            || Compression::Lz4.decompress_into(&compressed, out)? != page.plain
        {
            return Err(Error::InvalidData("invalid index projection page".into()));
        }
        Ok(page.plain)
    }

    /// Release each pin before advancing. If admission is refused, reuse a
    /// single scratch buffer and keep reading from the compressed file.
    pub fn visit(&self, mut visitor: impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
        let mut scratch = Vec::new();
        for (i, page) in self.pages.iter().enumerate() {
            if let Some(pin) = self.cache.load(i, page.plain, |out| self.load(page, out))? {
                visitor(pin.as_ref())?;
            } else {
                ferrosa_common::read_scope::gate(
                    ferrosa_common::read_scope::ReadRefusal::ChunkNotResident,
                )?;
                scratch.resize(page.plain, 0);
                self.load(page, &mut scratch)?;
                visitor(&scratch)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn projection_streams_beyond_cache_and_detects_damage() {
        for capacity in [0, 65536, 4 << 20] {
            let cache = resident_cache::ResidentCache::new(capacity).unwrap();
            let mut index = Projection::with_cache(cache.handle()).unwrap();
            for i in 0..48 {
                index.append(&vec![i; 16384]).unwrap();
            }
            assert!(index.pages.iter().all(|p| p.stored < p.plain));
            for _ in 0..2 {
                let mut i = 0;
                index
                    .visit(|b| {
                        assert_eq!(b.len(), 16384);
                        assert!(b.iter().all(|&v| v == i));
                        i += 1;
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(i, 48);
            }
            if capacity == 0 {
                let f = index.file.get_mut().unwrap();
                f.rewind().unwrap();
                f.write_all(&[255; 8]).unwrap();
                assert!(index.visit(|_| Ok(())).is_err());
            }
        }
    }
}
