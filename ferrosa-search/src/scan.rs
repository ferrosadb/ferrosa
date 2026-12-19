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

//! Pull pages on the blocking query worker. Only the page cursor survives
//! between CQL reads. A PIT replays a private immutable file instead.
use super::*;
use cluster::{unavailable, KS, TABLE};
use ferrosa_cluster::write_path::ScanResume;
use ferrosa_cluster::{ConsistencyLevel, WritePath};
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_storage::TableId;
use futures::StreamExt;
use std::io::{BufReader, BufWriter, Write};
use tempfile::NamedTempFile;

const PAGE: usize = 256;
type Page = Vec<Arc<ferrosa_sstable::types::Row>>;
type Pages<'a> = Box<dyn Iterator<Item = Result<Page>> + 'a>;

pub(super) enum Reader {
    Live {
        path: Arc<WritePath>,
        strategy: Arc<cluster::Routing>,
        name: Arc<str>,
        resume: ScanResume,
        table: TableId,
    },
    Snapshot(NamedTempFile),
}

pub(super) enum Entry<'a> {
    Stored(String, Doc),
    Local(&'a str, &'a Doc),
}
impl Entry<'_> {
    pub fn id(&self) -> &str {
        match self {
            Self::Stored(id, _) => id,
            Self::Local(id, _) => id,
        }
    }
    pub fn doc(&self) -> &Doc {
        match self {
            Self::Stored(_, d) => d,
            Self::Local(_, d) => d,
        }
    }
}

type Rows<'a> = Box<dyn Iterator<Item = Result<Entry<'a>>> + 'a>;

impl Reader {
    pub fn live(
        path: Arc<WritePath>,
        strategy: Arc<cluster::Routing>,
        name: Arc<str>,
        bucket: &str,
    ) -> Self {
        Self::Live {
            path,
            strategy,
            name,
            table: TableId::new(KS, TABLE),
            resume: ScanResume {
                key: DecoratedKey::new(PartitionKey::new(cluster::routing_key(Some(bucket)))),
                clustering: None,
            },
        }
    }

    pub(super) fn iter(&self) -> Rows<'_> {
        let (name, pages) = match self {
            Self::Snapshot(file) => return snapshot_rows(file),
            Self::Live {
                path,
                strategy,
                name,
                resume,
                table,
            } => {
                let pages = match partition_pages(path, strategy, resume, table) {
                    Ok(pages) => pages,
                    Err(err) => return Box::new(std::iter::once(Err(err))),
                };
                (name, pages)
            }
        };
        Box::new(
            pages
                .flat_map(|page| {
                    let (rows, err) = match page {
                        Ok(rows) => (rows, None),
                        Err(e) => (Vec::new(), Some(e)),
                    };
                    rows.into_iter().map(Ok).chain(err.map(Err))
                })
                .filter_map(move |row| {
                    let row = match row {
                        Ok(row) => row,
                        Err(err) => return Some(Err(err)),
                    };
                    let value = row.cells.first()?.1.value.as_ref()?;
                    Some((|| {
                        let (index, id): (String, String) =
                            serde_json::from_slice(&row.clustering).map_err(internal)?;
                        if index != name.as_ref() || id.is_empty() {
                            return Err(internal("unexpected document key"));
                        }
                        Ok(Entry::Stored(
                            id,
                            serde_json::from_slice(value.as_slice()).map_err(internal)?,
                        ))
                    })())
                }),
        )
    }
}

fn snapshot_rows(file: &NamedTempFile) -> Rows<'_> {
    match file.reopen() {
        Ok(f) => Box::new(
            serde_json::Deserializer::from_reader(BufReader::new(f))
                .into_iter::<(String, Doc)>()
                .map(|row| row.map(|(id, d)| Entry::Stored(id, d)).map_err(internal)),
        ),
        Err(e) => Box::new(std::iter::once(Err(internal(e)))),
    }
}

// The CQL cursor starts at an inclusive partition key. Drop the stream at
// the next partition so a scan cannot consume another index's documents.
fn partition_pages<'a>(
    path: &'a WritePath,
    strategy: &'a cluster::Routing,
    resume: &'a ScanResume,
    table: &'a TableId,
) -> Result<Pages<'a>> {
    let key = &resume.key;
    cluster::check_key(path, strategy, key.key.as_bytes())?;
    if !path.streaming_range_reads() {
        return Ok(legacy_pages(path, strategy, key, table));
    }
    let handle = tokio::runtime::Handle::current();
    let mut stream = handle
        .block_on(strategy.reads(path).range_read_stream_all_from(
            table,
            Some(resume),
            ConsistencyLevel::Quorum,
        ))
        .map_err(unavailable)?;
    Ok(Box::new(std::iter::from_fn(move || {
        match handle.block_on(stream.next())? {
            Ok(part) if part.key == *key => Some(Ok(part.rows)),
            Ok(_) => None,
            Err(err) => Some(Err(unavailable(err))),
        }
    })))
}

// Retain only the last row as an exclusive cursor on clusters with the
// legacy range coordinator. Keep quorum even when streaming is disabled.
fn legacy_pages<'a>(
    path: &'a WritePath,
    strategy: &'a cluster::Routing,
    key: &'a DecoratedKey,
    table: &'a TableId,
) -> Pages<'a> {
    let order = ferrosa_common::ClusteringComparator::from_types(["blob"]);
    let mut cursor: Option<Arc<ferrosa_sstable::types::Row>> = None;
    let handle = tokio::runtime::Handle::current();
    Box::new(std::iter::from_fn(move || {
        let read = handle.block_on(async {
            match &cursor {
                None => {
                    strategy
                        .reads(path)
                        .pk_read_limited_rows(table, key, ConsistencyLevel::Quorum, PAGE)
                        .await
                }
                Some(row) => {
                    strategy
                        .reads(path)
                        .pk_read_limited_rows_from(
                            table,
                            key,
                            &row.clustering,
                            ConsistencyLevel::Quorum,
                            PAGE,
                        )
                        .await
                }
            }
        });
        let part = match read {
            Ok(part) => part?,
            Err(err) => return Some(Err(unavailable(err))),
        };
        let last = part.rows.last()?;
        if cursor
            .as_ref()
            .is_some_and(|prev| !order.compare(&prev.clustering, &last.clustering).is_lt())
        {
            return Some(Err(internal("search cursor did not advance")));
        }
        cursor = Some(Arc::clone(last));
        Some(Ok(part.rows))
    }))
}

impl Index {
    pub(super) fn rows(&self) -> Rows<'_> {
        match &self.reader {
            Some(reader) => reader.iter(),
            None => Box::new(self.docs.iter().map(|(id, d)| Ok(Entry::Local(id, d)))),
        }
    }
    pub(super) fn checkpoint(&self) -> Result<u64> {
        if let Some(next) = self.meta.sequence {
            return Ok(next);
        }
        self.rows()
            .try_fold(0, |n, entry| Ok(n.max(entry?.doc().seq + 1)))
    }
    pub(super) fn counts(&self) -> Result<(usize, usize)> {
        self.rows().try_fold((0, 0), |(live, deleted), row| {
            Ok(if row?.doc().source.is_some() {
                (live + 1, deleted)
            } else {
                (live, deleted + 1)
            })
        })
    }
    pub(super) fn fetch(&self, id: &str) -> Result<Option<Doc>> {
        if self.docs.contains_key(id) {
            return Ok(None);
        }
        let Some(Reader::Live {
            path,
            strategy,
            name,
            resume,
            table,
        }) = self.reader.as_deref()
        else {
            return Ok(None);
        };
        let key = &resume.key;
        cluster::check_key(path, strategy, key.key.as_bytes())?;
        let clustering = serde_json::to_vec(&(name.as_ref(), id)).map_err(internal)?;
        let part = tokio::runtime::Handle::current()
            .block_on(strategy.reads(path).pk_read_clustering_row(
                table,
                key,
                &clustering,
                ConsistencyLevel::Quorum,
            ))
            .map_err(unavailable)?;
        part.as_ref()
            .and_then(|p| p.rows.first()?.cells.first()?.1.value.as_ref())
            .map(|v| serde_json::from_slice(v.as_slice()).map_err(internal))
            .transpose()
    }
    pub(super) fn freeze(mut self) -> Result<Self> {
        let mut file = NamedTempFile::new().map_err(internal)?;
        {
            let mut out = BufWriter::new(file.as_file_mut());
            for row in self.rows() {
                let row = row?;
                serde_json::to_writer(&mut out, &(row.id(), row.doc())).map_err(internal)?;
                out.write_all(b"\n").map_err(internal)?;
            }
            out.flush().map_err(internal)?;
        }
        self.docs.clear();
        self.reader = Some(Arc::new(Reader::Snapshot(file)));
        Ok(self)
    }
}
