---
title: "fnf native SSTable format — threat model"
status: proposed
component: ferrosa-sstable, ferrosa-storage, ferrosa-index
last_revised: 2026-12-11
executive_summary: >
  STRIDE analysis of the fnf design in ADR-022, scoped to the format and its
  storage path. Five trust boundaries, 19 threats, 9 rated high or critical.
  Rollback of the file set and tampering with pruning metadata were decided on
  2026-12-11 (signed, chained, anchored manifest with per-file Merkle roots)
  and are mitigated in the design, not yet in code.
  The critical one is plaintext that remains at rest outside SSTable components
  (commit log, hints, spill, index artifacts). The high-rated design gaps are:
  per-file encryption gives no integrity for the set of files, so a bucket
  writer can roll a table back; the footer, header and manifest fields that
  drive pruning are unauthenticated, so tampering can hide a file from reads;
  the remote index builder sits outside the key's trust boundary; and transport
  key exchange must be post-quantum for the file encryption to mean anything.
---

# fnf native SSTable format — threat model

Scope: the format and the path between the storage engine, local disk, the
object store and the customer's key service. Out of scope: client protocols,
authentication and authorization of queries, and the cluster control plane,
which `specs/security/threat-model.md` covers. This document extends that
model's T19 (SSTables readable by anyone with bucket access).

Nothing here is implemented. Threats are against the design as written.

Encryption is opt-in per table and off by default. Threats about keys, wrapping and
key exchange (T-2, T-4 to T-6, T-8 to T-11, T-15, T-16) apply only to tables that turn it on.
An unencrypted table relies on bucket-side encryption and access control for
confidentiality, as today, and still gets the integrity controls (T-1, T-17).

## Data flow and trust boundaries

```mermaid
flowchart LR
    subgraph TB1["TB1: engine process"]
        E[Storage engine]
        MEM[Block cache, DEK cache]
    end
    subgraph TB2["TB2: local host"]
        D[Local disk cache]
    end
    subgraph TB3["TB3: object store"]
        O[Component objects]
        M[Manifest]
    end
    subgraph TB4["TB4: key source"]
        K[Master key: key service or supplied secret]
    end
    subgraph TB5["TB5: remote index builder"]
        B[Index builder]
    end
    E --> D
    E -->|TLS: PUT parts, ranged GET| O
    E -->|TLS: CAS write| M
    K -->|env: key at start; kms: TLS wrap, unwrap| E
    E -->|HTTP, bearer token| B
    B -->|reads SSTables| O
    E --- MEM
```

| Boundary | Who is on the other side |
|---|---|
| TB1 engine process | Trusted. Holds plaintext and unwrapped keys. |
| TB2 local host | Co-tenants, volume snapshots, a stolen disk. |
| TB3 object store | The provider, and any principal with read or write access to the bucket. |
| TB4 key source | With `kms`: the customer's key service; Ferrosa may call wrap and unwrap and nothing else. With `env`: the secrets manager or platform environment that hands the node the master key at start; anyone who can read it holds the key. |
| TB5 remote index builder | A separate process, reachable over the network, reading the same bucket. |

## Assets

| ID | Asset | Property |
|---|---|---|
| A1 | Row data in SSTable components | Confidentiality, integrity |
| A2 | The set of live files for a table (manifest) | Integrity, freshness |
| A3 | File keys (DEKs) and derived subkeys | Confidentiality |
| A4 | The customer's master key | Confidentiality and availability. With `env` the node holds it in memory; with `kms` it never does. |
| A5 | Index and trie components | Integrity (as accelerators), confidentiality (they hold keys) |
| A6 | Availability of reads | Availability |

## Threats

Risk is likelihood times impact, each 1 to 3. High is 6 or more; critical is 9.

| ID | STRIDE | Threat | L | I | Risk | Status in the design |
|---|---|---|---|---|---|---|
| T-1 | T | **Table rollback.** A principal with bucket write access replaces the manifest or restores deleted objects, so the node serves an older set of files: deleted rows return and tombstones vanish. Every file still authenticates. | 2 | 3 | **6** | Mitigated in design (decided 2026-12-11): signed, chained manifest versions anchored in Raft metadata; exportable checkpoints detect a rollback of cluster and bucket together. Not built. |
| T-2 | T | Chunk-directory redirect: an entry is repointed at another genuine unit. | 2 | 3 | 6 | Mitigated in design: units are bound to owner and ordinal (`binding_to_the_identity_refuses_a_redirect`). |
| T-3 | I | **Metadata disclosure.** A bucket reader sees object sizes and counts, the size of every record and chunk, partition counts, each file's token range, and write and compaction timing. The provider also sees which ranges are read. | 3 | 1 | 3 | Accepted and disclosed in ADR-022. No padding is designed. |
| T-4 | I | Compression side channel: an attacker who can write rows next to a secret and observe stored sizes learns about the secret from how well the chunk compresses. | 1 | 2 | 2 | Open. Mitigation is to disable compression per table where this applies. |
| T-5 | I | **Record now, decrypt later.** With the `kms` source, traffic to the key service carries the unwrapped DEK; internode streaming carries plaintext partitions. A classical key exchange on either defeats the file encryption once a quantum computer exists. | 2 | 3 | **6** | Open. Policy stated in ADR-022; implementation is forge `t_1f44b350`. Endpoints without ML-KEM are decision O7. |
| T-6 | I, E | **The remote index builder holds keys or plaintext.** To index an encrypted table it must decrypt files. Today it authenticates with a shared bearer token and its endpoints are configured as `http://`. | 2 | 3 | **6** | Open. Options: build indexes in the engine for encrypted tables, or give the builder its own identity at the key service and post-quantum TLS. |
| T-7 | I | **Plaintext outside SSTable components**: commit log, hints, spill files, index artifacts, PITR commit-log archives. | 3 | 3 | **9** | Open. ADR-022 states the scope limit; forge `t_51118af2`. Until closed, "encrypted at rest" is true of SSTables only. |
| T-8 | I | **Keys in process memory and in the delivery path.** Always: file keys, the block cache, decrypted index blocks, core dumps, swap. With the `env` source, also the master key itself; an environment variable is readable through the process table, inherited by child processes, and can appear in crash reports and workload descriptions. | 3 | 3 | **9** | Open. Zeroize on drop, no core dumps in production mode, memory locking, remove the variable from the environment after reading, never log it; prefer a mounted secret file, or the `kms` source where the master key must not reach the node. |
| T-9 | D | `Encryption.db` deleted or damaged: the whole generation is unreadable. | 2 | 2 | 4 | Partly inherent (a bucket writer can delete data anyway). A second copy of the wrapped DEK in the manifest removes the single point. |
| T-10 | S, T | Key substitution: a forged generation names a key id the attacker chose. | 1 | 3 | 3 | Open. The table's permitted key id belongs in Raft-replicated schema; a file naming another is refused. |
| T-11 | T | AES-GCM does not commit to its key: a ciphertext can be built to authenticate under two keys. Relevant where an attacker influences which key is tried. | 1 | 2 | 2 | Open. A key-commitment value derived from the DEK and stored in `Encryption.db` closes it cheaply. |
| T-12 | R | No audit record of key unwraps, of a table's encryption being removed, or of a plaintext BTI export. | 2 | 2 | 4 | Open. Emit to the existing audit log. |
| T-13 | D | **Allocation by untrusted length.** The directory, the frame `len` and the header are plaintext. A tampered `stored_len` or unit ceiling makes the reader allocate up to 4 GiB per unit. | 2 | 2 | 4 | Open. The reader caps allocation by a node limit, not by a value read from the file, and refuses above it. |
| T-14 | D | Cost amplification: tampered or pathological layouts force many small requests or many key-service calls. | 2 | 2 | 4 | Open. Per-read request budget with a named error; see FM-5 for the key-service side. |
| T-15 | E, I | **Fork shares keys across tenants.** A server-side copy carries `Encryption.db`, so a fork is readable with the source tenant's master key and unreadable without it. | 2 | 3 | **6** | Open. Forge `t_a02e0435`. A fork must re-wrap under the destination's key before it is handed over. |
| T-16 | I | **Plaintext export.** Switching an encrypted table to BTI writes plaintext into the same bucket. | 2 | 3 | **6** | Partly mitigated: ADR-022 refuses the switch unless encryption is removed in the same statement. Needs the audit record in T-12 and a separate destination. |
| T-17 | T | **Unauthenticated pruning metadata.** The footer's token range and counts, and the manifest's token and timestamp ranges, are plaintext and decide whether a file is consulted. Narrowing them makes reads skip a file: rows silently go missing. | 2 | 3 | **6** | Mitigated in design (decided 2026-12-11): the file digest in the signed manifest covers header, footer fields and component roots. Not built. |
| T-18 | T | Supply chain: the AES, HKDF and ML-KEM implementations. | 1 | 3 | 3 | Use one audited provider; pin it; keep it in `cargo deny`. |

| T-19 | S, E | **Signing key misuse.** Whoever can use the manifest signing key can publish a false file set with a valid signature. If the key is a cluster key, a compromised node is such a party. | 1 | 3 | 3 | Open (decision O11). A key held in the customer's key service narrows this to principals the customer authorizes, and gives an audit record per signature. |

Summary: 19 threats; 2 critical (T-7, T-8); 7 high (T-1, T-2, T-5, T-6, T-15,
T-16, T-17), of which T-1, T-2 and T-17 are mitigated in the design.

## Required mitigations, in priority order

| # | Control | Closes |
|---|---|---|
| 1 | Encrypt every at-rest artifact under the same policy, or state per table that it is not fully encrypted. | T-7 |
| 2 | Decided: Merkle root per component, file digest over header and footer, signed and chained manifest versions, anchor in Raft metadata, exportable checkpoints. | T-1, T-17 |
| 3 | Post-quantum key exchange on key-service, object-store and internode connections; fail closed. | T-5 |
| 4 | Keep the index build for encrypted tables inside the engine, or give the builder its own key-service identity. | T-6 |
| 5 | Re-wrap on fork; never hand a tenant a file wrapped under another tenant's key. | T-15 |
| 6 | Key hygiene in memory: zeroize, lock, no core dumps. | T-8 |
| 7 | Cap reader allocation by a node limit. | T-13 |
| 8 | Audit unwrap, encryption removal and export. | T-12, T-16 |
| 9 | Pin the permitted key id per table in schema; add a key-commitment value. | T-10, T-11 |

## Assumptions

- The key service, or the secrets manager or platform that delivers a supplied key, is correct;
  it is not attacked here.
- The engine process and its host kernel are trusted.
- AES-256-GCM, HKDF-SHA-384 and ML-KEM-1024 hold. No verified break of any is
  known to this document.
- Bucket-side encryption and an encrypted local filesystem remain deployment
  requirements (ADR-010) and are defence in depth, not the control.

## Open questions

- Is padding of record and chunk sizes worth its storage cost for any table?
- Does the manifest's authentication key derive from the table key, and what
  authenticates a manifest that spans tables with different keys?
- Which object stores other than AWS S3 offer post-quantum key exchange today?
  Not verified.
