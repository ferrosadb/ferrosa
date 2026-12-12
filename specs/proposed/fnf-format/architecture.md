---
title: "fnf native SSTable format — architecture"
status: proposed
component: ferrosa-sstable, ferrosa-storage, ferrosa-index
last_revised: 2026-12-11
executive_summary: >
  How the fnf format in ADR-022 fits the code that exists. Current state: BTI
  only, one object per component, index components memory-mapped, ranged reads
  for Data.db alone, fixed 8 MiB upload parts sent after the file is complete,
  index sidecars outside the format, no application-level encryption. Future
  state: a format dimension in ferrosa-sstable, every component read by range
  through a chunk directory, parts shipped while writing, index components
  inside the format, per-unit encryption. The format is referenced from 12
  crates, and four existing mechanisms do not survive unchanged: memory-mapped
  indexes, full-generation rehydration, the single-size manifest entry and the
  post-publish index build.
---

# fnf native SSTable format — architecture

Design source: [ADR-022](../../decisions/022-ferrosa-native-sstable-format.md).
Formal model: `specs/lean4/Ferrosa/Storage/{Format,ObjectFormat}.lean`.

## Current state

Taken from the code on `main` as of 2026-12-11.

| Area | What exists | Where |
|---|---|---|
| Format | BTI only. `ReadAt` and `WriteAt` traits separate SSTable logic from the backing store. | `ferrosa-sstable/src/io.rs` |
| Index components | Small ones buffered, larger ones memory-mapped up to a configured limit. | `ferrosa-sstable/src/io.rs`, `index_memory.rs` |
| Object layout | One object per component: `{prefix}/{hex}/{table_id}/{sstable_id}/{sstable_id}-{component}`. | `ferrosa-storage/src/upload/manager.rs` |
| Evicted reads | Index components downloaded whole; `Data.db` paged by range through process-wide hooks; 1 MiB pages, 256 MiB cache. | `ferrosa-storage/src/evicted_read.rs` |
| Rehydration | Full-generation download for startup restore and compaction inputs. | `ferrosa_sstable::io::rehydrate_file` |
| Upload | After the file is complete. Fixed 8 MiB part, read into memory per part. A failed multipart upload is aborted and restarted. | `ferrosa-storage/src/upload/manager.rs` |
| Manifest | Per SSTable: id, one `size`, token range, timestamp range. Compare-and-swap writes. | `ferrosa-storage/src/manifest.rs` |
| Secondary indexes | Per-SSTable sidecar files (`FXSI` v3), memory-mapped, built in process or by a remote builder over HTTP with a bearer token. | `ferrosa-storage/src/index/` |
| Encryption | None at application level. Bucket-side encryption and an encrypted local filesystem are deployment requirements. | `specs/security/threat-model.md` T19, T24 |

Coupling, by count of source files:

| Crate | Files importing `ferrosa_sstable::` | Files naming a component file |
|---|---|---|
| `ferrosa-storage` | 61 | 42 |
| `ferrosa-cluster` | 38 | 10 |
| `ferrosa-graph` | 11 | 0 |
| `ferrosa-postgres` | 5 | 0 |
| `ferrosa-cql`, `ferrosa-sparql` | 4 each | 1, 0 |
| `ferrosa-ctl` | 2 | 3 |
| others (`ferrosa`, `ferrosa-schema`, `ferrosa-row-bridge`, `ferrosa-loadgen`, `ferrosa-index-builder`) | 2 to 3 each | 0 to 1 |

Sixteen crates depend on `ferrosa-sstable` in their manifests. The existing
audit in `specs/lean4/Ferrosa/Codec/Audit.lean` counts 437 literal component
file names in 21 crates. The dependency-structure tool could not run in this
session (it did not find `cargo`), so no propagation cost or cycle count is
reported.

## Future state

```mermaid
flowchart TD
    subgraph engine["Storage engine (trusted)"]
        MT[Memtable / compaction merge]
        W[fnf writer]
        IB[Index builder]
        R[fnf reader]
        PC[Page cache]
        KC[DEK cache]
    end
    subgraph local["Local disk (cache)"]
        LF[In-flight file tail]
        CK[Writer checkpoint]
    end
    subgraph store["Object store"]
        OBJ[Component objects]
        MAN[Manifest]
    end
    KMS[Key source: key service, or env var / secret file]
    RAFT[Raft metadata]

    MT --> W
    W --> IB
    W --> LF
    W --> CK
    LF -->|parts, synced bytes only| OBJ
    W -->|publish| MAN
    MAN -.->|version anchor| RAFT
    R -->|tail read, ranged GET| OBJ
    R --> PC
    KMS -->|kms: wrap, unwrap; env: master key at start| KC
    KC --> W
    KC --> R
```

| Area | Change | ADR-022 section |
|---|---|---|
| Format | `Format::{Bti, Fnf}` on read (magic sniff) and write (per table). | Decision |
| Reads | Every component over the unit ceiling is read by range through a chunk directory. Opening is a tail read. | Object-storage reads |
| Rehydration | Never required for `fnf`. Compaction inputs are sequential ranged streams. | Very large objects |
| Upload | Parts ship while the file is written. Part size is chosen from the expected size. Completed parts are recorded durably. | Very large objects |
| Indexes | Scalar indexes are `Index-<id>.db` components with locators. | Secondary indexes and links |
| Encryption | Per unit, after compression, under a per-file key wrapped by the customer's key. | Encryption at rest |
| Settings | Recorded per file; reader uses the file's values. | Tunables |

## Where the design does not fit the code

These are the structural mismatches. Each is a failure mode in
[fmea.md](fmea.md) or a threat in [threat-model.md](threat-model.md).

| # | Mismatch | Consequence |
|---|---|---|
| 1 | **Memory-mapped indexes.** An encrypted or chunked index cannot be mapped and used in place. | Decrypted index blocks need a bounded heap cache; the memory model and the point-read gate both change. FM-10 |
| 2 | **Framing needs the length first.** `len` and `crc32c` precede the body and the chunk directory sits in the record head. | A writer must buffer a whole partition before writing it. FM-1 |
| 3 | **Shipped parts cannot be read back.** Parts of an incomplete multipart upload are not readable. | After a crash the index under construction is gone and cannot be rebuilt from shipped bytes. FM-2 |
| 4 | **One `size` per manifest entry.** The tail-read plan needs the size of each component object. | The manifest entry needs per-component sizes and the part size. FM-12 |
| 5 | **Parts are buffered in memory.** One `Vec` per part. | At 5 GiB parts this exhausts memory. FM-9 |
| 6 | **Indexes are published after the file.** In-process and remote builders add a sidecar later. | The file's table of contents becomes mutable, and new files are born without an index. FM-14, FM-15 |
| 7 | **The remote index builder is outside the trust boundary of the key.** It reads SSTables over HTTP with a bearer token. | For an encrypted table it needs the file key or the plaintext. T-6 |
| 8 | **SSTable ids are not unique across nodes.** The manifest tests cover two nodes flushing the same generation number with different data. | Anything keyed by generation number (cache, key binding, index binding) can confuse two files. FM-22 |
| 9 | **Process-wide read hooks.** Ranged reads are registered as global hooks keyed by local path. | A second format needs the hook contract to be format-aware, or replaced by the `ReadAt` seam. |
| 10 | **Forty-two files in `ferrosa-storage` name component files.** | Component naming must move behind one function before a second format exists. |

## Consumers

| Consumer | Interface used | Effect |
|---|---|---|
| `ferrosa-dbaas` fork and PITR | Server-side object copy under a new prefix | Copies above 5 GiB are multipart copies. A fork shares the source's file keys. Anything bound to a path or table id breaks on copy, so key binding uses a file-intrinsic id. |
| `ferrosa-memory` | CQL only | No interface change. Small-partition overhead matters for its workload. FM-11 |
| `ferrosa-graph` | Adjacency table, per-hop key reads | Batched link resolution is additive. Incoming adjacency stays as rows (decision O9). |
| `ferrosa-postgres` | Index consults, joins | Covering postings must respect shadowing. FM-27 |
| `ferrosa-ctl`, `sstable-verify` | Local files | Must work on ranged, encrypted files without the key for framing checks. |
