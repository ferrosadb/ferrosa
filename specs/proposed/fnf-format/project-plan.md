---
title: "fnf native SSTable format — project plan"
status: proposed
component: ferrosa-sstable, ferrosa-storage, ferrosa-index
last_revised: 2026-12-11
executive_summary: >
  Risk-ordered plan for implementing the fnf format. Sprint 0 is decisions and
  ADR corrections, because the open decisions change the layout. Sprint 1
  builds the seams the format needs before any fnf byte is written. Sprints 2
  to 5 deliver the reader, the writer and upload path, index components, and
  encryption, each closing named failure modes and threats. Sprint 6 measures
  the gates. No effort estimates are given: none has been calibrated against
  this codebase. A compiled, agent-executable plan is not produced until the
  Sprint 0 decisions are made.
---

# fnf native SSTable format — project plan

Inputs: [decisions.md](decisions.md), [architecture.md](architecture.md),
[threat-model.md](threat-model.md), [fmea.md](fmea.md), and the formal model in
`specs/lean4/Ferrosa/Storage/{Format,ObjectFormat}.lean`.

Every task follows the repository rules: test first, feature branch, crate
documentation updated with the change, no ignored tests, live-store tests behind
`live-infra-tests`.

## Sprint 0 — decisions and design corrections

Nothing here is code. It blocks the layout.

| Task | Closes | Verification |
|---|---|---|
| Decide the eight open items in [decisions.md](decisions.md). O4, O8 and O10 were decided on 2026-12-11 (D11 to D13). | — | Each row has an owner's answer recorded. |
| Correct ADR-022's layout blocks: sync word, record head with directories, frame chain, component trailer, per-component sizes, file id, settings in the header. | forge `t_baa8ecf3`; FM-1, FM-12, FM-22 | The layout section and the object-storage section agree; `ObjectFormat.lean` builds. |
| State the on-disk version and compatibility policy for `fnf`. | FM-20 | A reader's behaviour for a newer and an older file version is written down. |
| Specify the ordering rules: wrapped key before first unit; checkpoint before each shipped part; commit-log release after upload. | FM-4, FM-2 | Each rule has a theorem or a red ledger row. |

## Sprint 1 — seams, before any fnf byte

| Task | Closes | Depends on | Verification |
|---|---|---|---|
| One function for component names and object keys; remove literal component names from callers. | architecture mismatch 10 | — | No literal component name outside `ferrosa-sstable` and the key function. |
| `Format` dimension on reader and writer behind the existing traits; BTI behaviour unchanged. | D1 | — | Full BTI test suite passes unchanged. |
| Cluster feature gate for `fnf` writes. | FM-20 | — | A cluster with one older node refuses to create an `fnf` table. |
| Random file id in the header; cache, index and key binding keyed by it. | FM-22 | `Format` | Two nodes flushing the same generation number never share a cache page. |
| Manifest entry carries per-component sizes and part size. | FM-12 | — | An evicted generation opens with `HEAD` denied. |
| Stream upload parts through a bounded buffer. | FM-9 | — | Largest part size uploads under a memory limit. |
| Abort sweep and lifecycle rule for incomplete uploads; metric. | FM-3 | — | After repeated kills, bytes in incomplete uploads return to zero. |

## Sprint 2 — reader

| Task | Closes | Depends on | Verification |
|---|---|---|---|
| Framing, frame chain (refuse gaps), scan, three file states, resync. | `Format.lean` reds; FM-1, FM-30 | Sprint 1 | The red rows in `Format.lean` for one-record blast radius and footerless files turn green against code. |
| Key check on every trie lookup. | `Format.trie_cannot_produce_a_wrong_value` | framing | A corrupted trie yields absent, never another key's row. |
| Chunk directory and ranged reads for every component; tail open. | D2, D3 | manifest sizes | Requests and bytes per read recorded; bound independent of file size. |
| Bounded cache for index blocks that cannot be mapped. | FM-10 | ranged reads | Index heap stays within budget under load. |
| Reader allocation capped by a node limit. | T-13, FM-17 | — | A file with an oversized length is refused by name. |
| Compaction inputs as ranged streams; no rehydration for `fnf`. | forge `t_dc14de17`; FM-25 | ranged reads | Compaction of evicted inputs completes with local disk smaller than the inputs. |

## Sprint 3 — writer and upload

| Task | Closes | Depends on | Verification |
|---|---|---|---|
| `fnf` writer with frame chain and chunked arena. | FM-1 | Sprint 2 | A partition larger than memory is written with bounded memory. |
| Parts shipped while writing; synced bytes only. | forge `t_5c9ab18c` | writer | `resume_never_rewrites_shipped_bytes` holds in a kill test. |
| Durable checkpoint of index-builder state and part ledger. | FM-2 | streamed parts | Upload resumes after a kill at every part boundary. |
| Part size from expected size; store part rules as configuration; roll at the limit. | FM-8 | streamed parts | A tenfold size underestimate rolls cleanly. |
| Bloom segments sized as they close. | FM-16 | writer | Achieved false-positive rate within bound at ten times the hint. |
| Settings recorded in the file. | D4 | writer | Files written under different settings are read side by side. |
| BTI export and ingest. | D1 | writer | Cassandra reads the export; ingest round-trips. |

## Sprint 4 — index components and links

| Task | Closes | Depends on | Verification |
|---|---|---|---|
| Scalar index as a component with locators; built at flush. | D5; FM-15 | Sprint 3 | New files are born indexed. |
| Posting recheck; index state per file; refusal or scan, never a partial answer. | D10 | index component | `an_answer_is_the_whole_answer` holds against code. |
| Index-only reads merge with newer files and tombstones. | FM-27 | index component | Property test against the row path. |
| Link column kind; batched, token-sorted resolution. | D6 | — | Requests per hop recorded. |

## Sprint 4b — integrity evidence

Independent of encryption (D13); needs the writer and the manifest changes.

| Task | Closes | Depends on | Verification |
|---|---|---|---|
| SHA-384 unit digests and a Merkle root per component, in the trailer. | D13; FM-19 | Sprint 3 | A flipped byte in any unit fails verification against the root. |
| File digest over header, footer fields, file id and component roots. | T-17 | Merkle roots | A narrowed token range in a footer is refused. |
| Signed, chained manifest versions (ML-DSA-87); anchor in Raft metadata. | T-1 | file digest; decision O11 | A rolled-back or edited manifest is refused; `a_rolled_back_manifest_is_refused` holds against code. |
| Verify command in `ferrosa-ctl`; exportable checkpoints; scrub against roots. | D13; FM-19 | signed manifest | An auditor with the public key and no data key verifies a table and gets bytes verified against bytes stored. |
| Throughput gate with integrity on. | FM-31 | Merkle roots | Recorded result. |

## Sprint 5 — encryption

| Task | Closes | Depends on | Verification |
|---|---|---|---|
| `KeyProvider` with two sources: in-process wrap under a key from an environment variable or secret file (`env`), then a key-management service (`kms`); key check value; immutable versioned wrap records. | D7, D14; FM-5, FM-32, FM-7 | Sprint 3 | A missing or wrong key is named per table; restore after rotation works; a table can move between sources by re-wrap. |
| Per-unit AES-256-GCM bound to owner and ordinal; per-span subkeys; key commitment. | D8, D9; T-2, T-11 | key hierarchy | A redirected directory entry fails to open. |
| Algorithm allow-list at configuration and at open. | D8 | — | A file naming a refused algorithm is not opened. |
| Wrapped key durable before the first unit. | FM-4 | key hierarchy | Kill test: the recovered prefix decrypts. |
| Index build for encrypted tables inside the trust boundary. | T-6 | Sprint 4 | The remote builder never receives a key or plaintext it has no identity for. |
| Reseed on machine resume; no snapshot with an open writer. | FM-21 | — | Clone test. |
| Key hygiene in memory; audit records. | T-8, T-12 | — | No key bytes in a core dump of a test process. |
| Commit log, hints, spill, index artifacts and archives under the same policy. | T-7 | forge `t_51118af2` | No plaintext row bytes at rest for an encrypted table. |
| Post-quantum key exchange on key-service, store and internode connections. | T-5 | forge `t_1f44b350` | Classical-only negotiation fails in production mode. |
| Re-wrap on fork. | T-15 | forge `t_a02e0435` | A fork is unreadable with the source tenant's key. |

## Sprint 6 — measurement

| Task | Closes | Verification |
|---|---|---|
| Benchmark matrix for the tunables against a real store. | forge `t_8446d8af` | Defaults and bounds set from results. |
| Gates: point-read p99 and compaction throughput against BTI; with encryption against plain `fnf`; requests and bytes per cold read. | ADR-022 gates | Each gate has a recorded result. |
| Scrub by sampling with reported coverage. | FM-19 | A planted corruption is found within the coverage period. |
| Small-record overhead. | FM-11 | Bytes per record reported with encryption on. |

## Backlog

Full-text, vector and geo artifacts under the same component rules
(`t_41c6dcbd`); `Columns.db` (`t_d334f067`); padding of sizes (T-3).

## Phases of the blueprint not run

| Phase | Why |
|---|---|
| Plan interrogation as a question-by-question session | Settled decisions were taken from ADR-022 and the design discussion; the ten open ones are listed for the owner. |
| Dependency-structure analysis | The tool did not find `cargo` in this session. Coupling is reported by file count in [architecture.md](architecture.md). |
| Language hazard scan, pipeline audit, code scan for markers | The component has no code yet. |
| Test stubs and harness | This repository forbids ignored or early-returning tests, which is what a stub is. Tests are specified in [fmea.md](fmea.md) and written with the code. |
| Compiled plan | Blocked on the Sprint 0 decisions; several change the layout and therefore the tasks. |
