---
title: "fnf native SSTable format — decisions"
status: proposed
component: ferrosa-sstable, ferrosa-storage, ferrosa-index
last_revised: 2026-12-11
executive_summary: >
  Decision record for the fnf format blueprint. Fourteen decisions are settled:
  ten by ADR-022 and the design conversation that extended it, and three by the
  owner on 2026-12-11 (a partition is a chain of bounded frames; fnf is opt-in
  and BTI stays the default; the manifest and file metadata are authenticated,
  with evidence that data has not been altered), and one on 2026-12-12 (the
  encryption key comes from a key-management service or from an environment
  variable or injected secret, per table).
  Eight are open, each with a
  recommendation; the new one is where the signing key lives (O11).
---

# fnf native SSTable format — decisions

Source: [ADR-022](../../decisions/022-ferrosa-native-sstable-format.md). No
question-and-answer session was run for this blueprint; settled items are taken
from the ADR and from the design discussion that produced its object-storage,
index, encryption and tunables sections. Open items are questions that analysis
raised and that only the owner can settle.

## Settled

| ID | Decision | Source |
|---|---|---|
| D1 | `fnf` is a second on-disk format beside BTI. BTI stays as the export and ingest format. | ADR-022, Decision |
| D2 | A file must be readable in place in the object store, by byte range, with no local copy. | ADR-022, Object-storage reads |
| D3 | A component may be as large as the store allows (48.8 TiB on S3). Read cost must not depend on file size. | ADR-022, Very large objects |
| D4 | Object size, chunk size and read behaviour are tunables. Every file records the settings that shaped it. | ADR-022, Tunables |
| D5 | Scalar secondary indexes are components of the format. Postings carry an in-file locator. | ADR-022, Secondary indexes and links |
| D6 | A link is a typed reference cell. Links across files are logical keys, never physical pointers. | ADR-022, Links |
| D7 | Encryption at rest is opt-in per table and off by default; no table requires it. When on, it uses a customer-held key, is configured like compression, and is applied after compression. | ADR-022, Encryption; owner, 2026-12-12 |
| D8 | Only post-quantum algorithms are supported. The allow-list is compiled in. | ADR-022, Algorithm policy |
| D9 | An encrypted unit is bound to its owning record and ordinal, not to its byte offset. | ADR-022, Order and units; `ObjectFormat.lean` |
| D11 | A partition is a chain of bounded frames. A reader refuses a chain with a gap or no last frame. (Was O4.) | Owner, 2026-12-11; ADR-022, Layout |
| D12 | `fnf` is opt-in per table behind a cluster feature gate. The default format stays BTI. (Was O10.) | Owner, 2026-12-11; ADR-022, Decision |
| D13 | The manifest and each file's header and footer are authenticated, and the format carries evidence that data has not been altered: Merkle roots per component, signed and chained manifest versions, an anchor outside the bucket. Independent of encryption. (Was O8.) | Owner, 2026-12-11; ADR-022, Integrity evidence |
| D14 | The encryption key comes from one of two sources, chosen per table: a key-management service called to wrap and unwrap (`kms`), or a key supplied to the node as an environment variable or injected secret file through `SecretsProvider` (`env`). Both sit behind one `KeyProvider` interface and produce the same wrap record. | Owner, 2026-12-12; ADR-022, Key hierarchy |
| D10 | Indexes and the trie are accelerators. Data is the authority; a damaged index can miss and cannot return a wrong value. | ADR-022; `Format.lean`, `ObjectFormat.lean` |

## Open

Each row names the failure mode or threat that raised it.

| ID | Question | Recommendation | Raised by |
|---|---|---|---|
| O1 | Does `Columns.db` hold its own copy of the values it covers, or answer only from statistics and dictionaries? | Own copy. It is the only form that makes a column scan sequential on object storage. | ADR-022 open point; forge `t_d334f067` |
| O2 | Is a hybrid key exchange (ML-KEM with X25519) acceptable, or only pure ML-KEM? | Hybrid. It is no weaker than ML-KEM alone and is what endpoints offer. | ADR-022; forge `t_1f44b350` |
| O3 | One object per component, or one object per generation? | One per component. It matches the upload manager and the evicted-read path. | ADR-022 open point |
| O5 | How is a small partition encrypted? Two units and a directory per record add about 102 bytes (26 of framing, 56 of encryption, 20 of directory). | One unit per record below a size threshold, with no directory. | FM-11 |
| O6 | With the `kms` source, is there a table-level key between the customer's key and the per-file key? | Yes. It reduces key-service calls from one per file to one per table. Not needed for `env`. | FM-32 |
| O7 | Under the post-quantum policy, what happens with an object store or key-service endpoint that does not offer ML-KEM key exchange? | Production mode refuses to serve an encrypted table against it; unencrypted tables are unaffected. A development-mode override is allowed and logged. | T-5 |
| O11 | Where does the manifest signing key live? | The same two sources as the encryption key (D14): signed by the key service, or an ML-DSA-87 private key supplied as a secret. | D13 |
| O9 | Does the graph layer derive incoming adjacency from an index on the link column? | No. Keep the synchronous OUT and IN rows; an index is built per file and can lag. | FM-23 |

## Not decided here

Items already captured on the task board and unchanged by this blueprint:
commit-log and spill-file encryption (`t_51118af2`), full-text, vector and geo
artifacts (`t_41c6dcbd`), tunable defaults (`t_8446d8af`), and the fork and
tenant-key model in `ferrosa-dbaas` (`t_a02e0435`).
