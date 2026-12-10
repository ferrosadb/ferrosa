---
title: Encryption at rest for hosts outside the trust zone
status: proposed
date: 2026-11-28
owner: engine
board: t_5c3f4756 (engine packet), t_25da3829 (lease packets), t_a83c6e70 (decision), parent t_a4789008
supersedes-in-part: specs/decisions/010-production-mode.md item 4 ("local data directory is on an encrypted filesystem")
executive_summary: >
  Ben's rule (2026-11-28): on any host outside the trust zone (the devices that hold the
  vault keys locally), every file Ferrosa persists is stored encrypted with a strong
  algorithm and is never stored in plaintext anywhere. The keys stay in the trust zone;
  everything outside it gets ciphertext plus a revocable lease. Ferrosa has no encryption at rest today. This spec adds it to the engine:
  AES-256-GCM over every persisted byte, a fresh data key for every file or segment, data
  keys wrapped by a key-encryption key (KEK) that exists only in process memory and comes
  from a Trust Center vault lease, authenticated headers, and a sealed boot that refuses
  to serve until the KEK arrives. A missing key or a bad tag fails loud. Plaintext is never
  a fallback. Provider disk encryption (Fly volumes, R2 SSE) is defense in depth and does
  not count. Estimate: about 46 agent-days PERT for the engine packet, plus about 17 for
  the ferrosa-memory and mobile lease packets in section 15.
---

# Encryption at rest for hosts outside the trust zone

## 1. The rule and the trust zone

**The rule.** On a non-trust host, every file that Ferrosa (and the ferrosa-memory
services that embed or sit beside it) persists is ciphertext under authenticated
encryption, from the first byte written. No code path writes plaintext and then encrypts
it later.

**The trust zone is where the keys are stored locally** (Ben, 2026-11-28). It is the
Trust Center's local key store: the devices that hold a vault wrap key (VWK) in their own
hardware or keychain and can unwrap the account vault key (AVK) themselves.
credential-vault.md section 1 describes them: the Secure Enclave or Keychain on Ben's
iPhone and Mac, and Android StrongBox or TEE.

Trust follows key custody. A tab classification does not confer it.

**Non-trust means any machine that does not hold the keys locally.** That includes:

- every Fly machine (aw-demo, the gate machines);
- Cloudflare Containers;
- R2, S3 and Tigris buckets;
- any host that only **receives a lease**.

gpu-pc is inside only if it is an enrolled vault device holding its own VWK. Otherwise it
is non-trust too.

**The principle.** The keys stay in the trust zone, and everything outside it gets
ciphertext plus a revocable lease. **Revoking the lease must make the host's data
unreadable.** That implies:

1. **No KEK is cached on disk** on a non-trust host, ever. That includes wrapped-under-a-
   local-key forms, unless they meet the rule in section 7.5.
2. **On revoke or expiry, the in-memory keys are zeroized:** the KEK, every cached DEK and
   the name key (section 7.4).
3. **The node refuses to serve, loudly, without a live lease** (sealed state, section 7.2).
4. **Ben decides the lease renewal cadence and any offline grace** (D-ENC-1). The default
   in this spec is no offline grace: an expired lease seals the node.
5. **A restarted host needs a fresh lease before it can read its own data.** Restart
   equals sealed until a trust-zone device approves (directly, or through a standing
   approval).

**The engine's switch.** The engine receives one fact, `encryption.required`. It defaults
to `true` in production and on every host. `false` is accepted only on a vault device: the
co-located listener must attest that this machine holds a local VWK wrap
(`vault_device_wraps` row for this device, signature-verified). A config flag alone is not
enough.

**Until the feature lands, the freeze in t_a83c6e70 stands.** Non-trust hosts carry
fixtures only.

The Trust Center's Machines and Sandboxes classification
(`TrustCenterModels.kt:47-50`, `TrustCenterView.swift:586`) stays display-only. It is not
the trust zone, and this spec does not change it.

## 2. Current state (audit, origin/main 0a1954d40, v0.38.0)

| Area | State | Evidence |
|---|---|---|
| SSTables (Data, Partitions, Rows, Filter, Statistics, CompressionInfo, TOC, Digest) | **plaintext** | `ferrosa-sstable/src/writer.rs`, `io.rs:758`, `io.rs:1005`; compression only (`compression.rs:137` 16 KiB chunks, LZ4/Zstd); no cipher. The live scan found keyspace names in `system_auth.role_permissions/*-Data.db` and `system_schema.indexes/*-{Data,Partitions,Rows}.db` |
| Commit log | **plaintext**; the encryption flag is only reserved | `ferrosa-storage/src/commitlog/descriptor.rs:8` "config_flags ... reserved for future use (compression, encryption)"; `descriptor.rs:40` writes `config_flags: 0`. The live scan found keyspace names inside `commitlog-2.log` |
| Commit log checkpoint, CDC, Accord framed log and sidecars, Raft log store, recovery journal | **plaintext** | `commitlog/checkpoint.rs:188`, `commitlog/cdc.rs`, `accord/framed_log.rs:40` (`FACCLOG1`), `accord/sidecar.rs:44`, `ferrosa-cluster/src/raft/log_store.rs`, `raft/recovery_journal.rs` |
| Schema and metadata JSON (schema.json and its generations, storage-schema.json, dropped-tables, pending sweeps, manifest) | **plaintext** | `ferrosa-storage/src/schema_snapshot.rs`, `manifest.rs`, `table_drops.rs`. The live scan matched all of them |
| Spill and temp (external sort, write-set spill, spilling dedup, full-text scratch, SQL spill, graph executor spill) | **plaintext** | `external_sort.rs`, `write_set_spill.rs`, `spilling_dedup.rs`, `fulltext_scratch.rs`, `spill_pool.rs`, `ferrosa-sql/src/spill.rs`, `ferrosa-graph/src/executor/spill.rs` |
| Index and vector sidecars (FXSI, HNSW, IVF, quantized cache) | **plaintext** | `index/sidecar.rs:64,79`, `store.rs:186` (`FERROSA-QVEC-HNSW-V1`), `ferrosa-index/src/vector/{hnsw,ivfflat}.rs` |
| Graph engine storage | **plaintext.** Adjacency lives in engine system tables, so it is covered once SSTables are. The heal record is its own file | `ferrosa-graph/src/adjacency/mod.rs:1`, `adjacency/heal_record.rs` |
| Object-store sync (S3, R2, Tigris), PITR snapshots, restore | **plaintext bytes uploaded.** No SSE header is set, and there is no client-side encryption | `upload/manager.rs:767,846,867` (`put`, `put_multipart`, no attributes, `manager.rs:1117`); `snapshot/mod.rs:1-8`; `restore/` |
| Crypto dependencies | present transitively, unused for data | `Cargo.lock`: `aes-gcm`, `aws-lc-rs`, `hkdf`, `zeroize`, `ring` |
| Production gate | **the claim is unimplemented** | ADR-010 item 4 and `FERROSA_ALLOW_UNENCRYPTED_DISK` (`specs/decisions/010-production-mode.md:21,35,49`). In code, `ProductionViolation::UnencryptedLocalStorage` is declared (`ferrosa-schema/src/startup.rs:79`) and printed (`:134`), but only a test constructs it (`:564`). `ProductionCheckConfig` (`:170-187`) has no disk field, and the env var is read nowhere. Production mode starts on a plaintext disk without a word. Even implemented, a filesystem-encryption probe would not satisfy this rule (provider encryption does not count) |
| Open PRs | none | `gh pr list -R ferrosadb/ferrosa --search encryption --state all`: no encryption-at-rest PR |
| No central file I/O layer | about 60 non-test modules call `File::create`, `OpenOptions` or `fs::write` directly | Top sites: `ferrosa-storage/src/engine.rs`, `flush.rs`, `ferrosa-cluster/src/raft/state_machine.rs`, `commitlog/mod.rs`, `ferrosa-sstable/src/io.rs`. This is the main cost driver (section 14) |

**Verdict: missing.** No artifact class is encrypted. Nothing is partial except the
reserved commit-log flag and the dead production-violation variant.

## 3. Threat model

**Assets:** row data, schema (keyspace, table and column names), indexes and Bloom
filters (Bloom filters reveal key membership), credentials stored in tables
(`system_auth`), vault ciphertext and labels, the commit log, snapshots and backups.

| # | Adversary | Capability | In scope | Mitigation |
|---|---|---|---|---|
| A1 | Cloud provider operator, or someone with host or hypervisor disk access at rest | reads volume blocks, snapshots, decommissioned disks | yes | every file is ciphertext; the KEK is never on disk |
| A2 | Object-store reader (leaked bucket token, provider staff, misconfigured public bucket) | reads and lists objects | yes | objects are the same ciphertext; opaque object names (section 6.4) |
| A3 | Volume snapshot or backup thief | offline copy | yes | as A1. Old plaintext blocks: section 11 |
| A4 | Tamperer with write access to disk or bucket | flips, swaps, truncates or replays files | yes | AEAD with AAD bound to file id, chunk index and final flag; a manifest of file ids and sizes; fail loud |
| A5 | Live root on the running host | reads process memory | **no** (not achievable without a TEE) | keys are mlocked and excluded from core dumps; revocation seals within seconds (section 7.4). Stated as residual risk |
| A6 | Log and crash-dump harvesting | reads journald, core files, logs | yes | core dumps off, `MADV_DONTDUMP`, a log redaction rule, logs on the encrypted sink (section 6.6) |
| A7 | Rollback of the whole volume to an older consistent state | replaces all files with older valid ciphertext | partial | the KEK epoch and file-set generation are checked against a counter held by the vault (section 7.3); single-file rollback is caught by the manifest |

STRIDE coverage: Information disclosure (A1-A3, A6), Tampering (A4, A7), Denial of
service (a missing key seals the node; this is intended and loud), Elevation (none new).

## 4. Algorithms and rationale

| Use | Algorithm | Why |
|---|---|---|
| Bulk data (SSTable chunks, commit log records, spill, sidecars, uploads) | **AES-256-GCM**. Each file has a unique random DEK, and the 96-bit nonce is a deterministic counter (`chunk_index` or `record_seq`) | Hardware AES on every target (Fly AMD EPYC with AES-NI and VAES; Apple M-series and gpu-pc with ARMv8 or x86 crypto extensions) runs at multiple GB/s per core. A unique key per file plus a strictly increasing counter rules out nonce reuse by construction, with no random-nonce birthday bound. `aws-lc-rs` is already in the lock (FIPS-capable) |
| DEK wrapping under the KEK; small whole-file sealing (metadata JSON, checkpoints, lock-free single-shot files) | **XChaCha20-Poly1305** with a random 192-bit nonce | Random nonces are safe at any volume, so rewrite-in-place metadata needs no counter state. It matches the vault's item cipher (credential-vault.md section 4) |
| CPUs without AES acceleration (if ever) | XChaCha20-Poly1305 for bulk, chosen by `suite_id` in the header | The header carries the suite, so readers support both |
| Key derivation | HKDF-SHA256 | subkeys for opaque names and per-purpose separation from the KEK |
| Hashing for opaque names | HMAC-SHA256 truncated to 128 bits | stable, unlinkable names (section 6.4) |

Compress, then encrypt (LZ4 or Zstd first). The length leak at rest is accepted, because
there is no attacker-chosen plaintext in a live compression oracle at rest. GCM-SIV was
considered and rejected for bulk data: its two-pass cost is not needed when nonces are
unique by construction. It stays an option for wraps if a future reviewer prefers it,
since `suite_id` makes it pluggable.

## 5. On-disk format

### 5.1 File header (every encrypted file, fixed 128 bytes, authenticated)

```
offset size field
0      8    magic          "FRSENC01"
8      2    format_version 1
10     2    suite_id       1 = AES-256-GCM bulk + XChaCha20-Poly1305 wrap; 2 = XChaCha20 bulk
12     4    file_kind      sstable_component | commitlog_segment | spill | sidecar | meta | upload | log
16     16   file_id        random 128-bit; also the AAD root for every chunk
32     16   kek_id         which KEK version wrapped the DEK (rotation)
48     8    kek_epoch      monotone epoch (rollback check, section 7.3)
56     4    chunk_size     plaintext chunk size (default 16 KiB = compression chunk)
60     4    flags          bit0 = final-chunk-flag-in-AAD (always set), bit1 = ephemeral key (spill)
64     24   wrap_nonce     XChaCha20 nonce for the DEK wrap
88     48   wrapped_dek    32-byte DEK + 16-byte tag   (AAD = header bytes 0..64)
136 -> header MAC: none separate; the header is bound because
       (a) bytes 0..64 are the wrap AAD, and (b) every chunk's AAD includes file_id and header_digest
```

(The header is 136 bytes on disk: 128 bytes of fields plus padding to 8. `header_digest`
is the SHA-256 of bytes 0..136, carried in every chunk's AAD, so any header edit breaks
every chunk.)

### 5.2 Chunk framing

- `ciphertext_i = AES-GCM(DEK, nonce = be96(i), aad = file_id || header_digest || be64(i) || is_final_u8, plaintext_i)`, with a 16-byte tag.
- The final-chunk flag in the AAD stops truncation at a chunk boundary (the STREAM
  construction). A file that ends without a valid final chunk is corrupt: fail loud.
- SSTable compression offsets (CompressionInfo) record ciphertext offsets. Each chunk
  grows by 16 bytes. O_DIRECT (`ferrosa-sstable/src/direct.rs`, `dio_align.rs`) is
  unaffected: compressed chunks are already unaligned within aligned read buffers.
- **Commit log:** one DEK per segment. Each record is a chunk with
  `nonce = be96(record_seq_in_segment)`, so records are not padded to 16 KiB. The
  descriptor's `config_flags` (`descriptor.rs:8`) gets bit0 = encrypted. Replay rule: only
  the **last** record of the newest segment may fail its tag, which is a torn write. A bad
  tag followed by any valid record, or in a non-newest segment, is corruption and fatal.
- **Small metadata files** (`file_kind = meta`): one chunk, rewritten through
  write-tmp-fsync-rename with a fresh DEK each time. The tmp file is encrypted too.

### 5.3 Engine-wide encrypted manifest

`encryption-manifest` (itself `meta`) lists `file_id -> (opaque name, kind, length,
generation)` for every live file, plus the `kek_epoch`. Startup verifies that each file it
opens is listed, with the matching id and length. A file that is missing, extra or swapped
fails loud and is moved to the existing quarantine path (`ferrosa-storage/src/quarantine.rs`).
It is never silently skipped.

## 6. Coverage: every persisted artifact

| Artifact | Treatment |
|---|---|
| 6.1 SSTable components (all eight), compaction outputs, flush outputs, streaming receiver files (`ferrosa-cluster/src/streaming/receiver.rs`) | bulk chunked. Streaming between nodes sends the ciphertext file plus a DEK rewrap for the receiver's KEK (both nodes must be non-trust-capable). If the receiver has no KEK, it refuses |
| 6.2 Commit log segments, checkpoint, CDC log, Accord framed log and sidecar, Raft log store, recovery journal, batchlog, hints | per-segment DEK, record framing (5.2); checkpoints and journals as `meta` |
| 6.3 Schema snapshots and generations, storage-schema, manifest, dropped tables, pending sweeps and uploads, table tombstones, eviction markers and audit, restore and compaction intents, `host_id`, VERSION | `meta`. `host_id` and VERSION are not secret but are sealed anyway, so the scan can be strict ("every file has the header") |
| 6.4 **File and directory names** | `sstables/agent_memory.vault_items/` leaks schema in the path. On a non-trust host, directory and object names become `HMAC(K_name, keyspace.table)` hex (with `K_name = HKDF(KEK, "names")`). The name map lives in the encrypted manifest. Object-store keys use the same opaque names |
| 6.5 Spill and temp (external sort, write-set spill, dedup, full-text scratch, SQL spill, graph spill, index build staging) | bulk with an **ephemeral per-process key**, random at start and never wrapped or persisted (flag bit1). After a crash these files are unreadable garbage and are deleted at startup. This is designed, documented and logged ("deleted N orphaned spill files sealed under a previous process key") |
| 6.6 Logs and crash dumps | The engine never logs row values, keys or credential material (lint rule plus test). On a non-trust host: `RLIMIT_CORE=0` and `PR_SET_DUMPABLE=0`; key pages `mlock` + `MADV_DONTDUMP`; startup refuses if unencrypted swap is active. Engine file logs, if enabled, use `file_kind = log` with an ephemeral-per-rotation DEK wrapped by the KEK. stdout/journald is the operator's surface: the installer sets `Storage=volatile` for journald on non-trust hosts (the live demo host has a persistent journal at `/var/log/journal`, section 12) |
| 6.7 Index and vector sidecars (FXSI, HNSW, IVF, quantized range cache), graph heal record | bulk or `meta` by size |
| 6.8 Object-store sync (upload, download, pending-upload log), PITR snapshots, restore | upload the **same ciphertext bytes** (encrypt once, never re-encrypt for upload). Objects are self-describing through the header, so restore works on any node holding the KEK for `kek_id`. Restore validation (`restore/validation.rs`) verifies every chunk tag before it admits a file. The downloaded tmp (`upload/download.rs:326`) is ciphertext. SSE is still requested where supported, as defense in depth only |
| 6.9 Backups made by operators (`ferrosa-ctl`, volume snapshots) | ciphertext by construction. `ferrosa-ctl` gets `--require-encrypted` (default on) and refuses to export plaintext |
| 6.10 Lock files (`ferrosa.lock`, `*.lock`) | empty or PID only. They are exempt from the header rule, by an explicit allowlist in the scanner and in code, because they contain no data |

**Out of the engine's scope, owned by ferrosa-memory and the installer** (section 15, its
own packet; not a workaround, since these are that service's own files): device and
enrollment keys (`config/devices/*.json`, `enrollment-request`), CQL credential files
(`cql-*.secret`, `cql-credentials.json`, `ferrosa-memory*.toml`), `http-auth.*`,
`cohort-engine.token`, `coordinator.token`, `control-listen.env`, ferrosa-memory logs, and
leased cloud credentials (credential-vault.md section 8.3, which today stores leases as
0600 plaintext files). They use the same `ferrosa-crypt` crate and the same host KEK
(section 8).

## 7. Key hierarchy

```mermaid
flowchart TD
  DEV[User's enrolled device, VWK in Secure Enclave or StrongBox] -->|unwraps| AVK[Account vault key]
  AVK -->|unwraps vault item| HK[Host data KEK, 256-bit, one per non-trust host]
  HK -->|HPKE seal to the host's per-boot ephemeral key| LEASE[KEK lease]
  LEASE -->|unseal socket, memory only| ENG[ferrosa engine: KEK in mlocked memory]
  ENG -->|XChaCha20-Poly1305 wrap| DEK[Per-file and per-segment DEK]
  DEK -->|AES-256-GCM| DATA[file chunks]
  ENG -->|HKDF| KN[K_name for opaque names]
  ENG -.->|random per process, never persisted| EK[Ephemeral spill key]
```

### 7.1 The KEK

- **A new vault item kind, `host_data_kek`.** It is generated on a trust-zone device (one holding a local VWK) when a lease-only host
  is enrolled. It is stored like any vault item (credential-vault.md sections 4 and 5,
  migration 085 tables): ciphertext under a per-item DEK, under the AVK.
- **Only a trust-zone device can unwrap it.** The ciphertext may sync to the protected
  host's own memory store, but the AVK never leaves the trust zone, so the host cannot
  unwrap it.
- **Delivery is a lease** (credential-vault.md section 8):
  - The host's listener (ferrosa-memory-sync) sends a
    `credential_request{provider: "ferrosa_host_kek", ref: host_device_id, ttl_secs}`
    with a per-boot ephemeral X25519 key.
  - A user device approves it with a biometric check, or through a **standing approval**
    for that host (section 8.3 of the vault spec), and HPKE-seals the KEK to that key.
- **The engine receives it over a local unseal socket** (Unix socket, 0600, `SO_PEERCRED`
  must match the listener's uid), never over the network, and never through an env var or
  a file.
- **It is held only in memory:** mlocked, zeroized on drop (`zeroize`), and excluded from
  dumps.

### 7.2 Sealed boot

A node with `encryption.required = true` starts **SEALED**:

- It opens no data file and binds no client listener.
- Its health endpoint reports `sealed: waiting_for_kek` with the lease request id. The
  Needs-you row on the phone says: "‹host› is locked until you approve its data key."

Behaviour by case:

- **The KEK arrives.** The node verifies `kek_id` and `kek_epoch` against the manifest,
  then opens, replays and serves.
- **No device approves.** The node stays sealed indefinitely. This is a loud, visible
  state, not a crash loop.
- **The key is wrong.** The manifest fails to authenticate. The node exits non-zero with
  `kek mismatch: manifest kek_id=… lease kek_id=…`.

### 7.3 Rotation and rollback

- **KEK rotation** (on demand, or after suspected exposure): a new `host_data_kek`
  version is leased. The header digest is in every chunk's AAD, so the wrap cannot be
  swapped in place. Rotation instead re-wraps each file as compaction rewrites it, and a
  forced full compaction covers files that compaction would not otherwise reach. Until
  then both KEK versions stay leased. The vault keeps an old KEK version until the
  manifest reports no file under it.
- **DEK rotation** is natural: every new file and segment gets a fresh DEK.
- **Rollback (A7).** The vault item stores the highest `kek_epoch` and file-set generation
  the host has reported. A lease response carries that floor, and the engine refuses a
  manifest whose generation is below it.

### 7.4 Revocation

When the user revokes the lease or the host's vault access (vault section 11), or moves the
host's data off, the listener tells the engine to **seal**:

1. Stop the listeners.
2. Finish the in-flight commit-log fsync.
3. Zeroize the KEK, all cached DEKs and the ephemeral key.
4. Return to SEALED.

Target: under 5 seconds. Each step is logged as an edge.

A lease that expires without renewal has the same effect as a revocation.

### 7.5 Host-side wrapping keys (only if Ben grants an offline grace)

This follows Ben's vault unlock rule: "unlock biometrics rely on silicon hardware if there
is; [if] no hardware biometrics ... unlocked by password to a strong key like PGP
encrypted files."

- **The default is no host-side wrapping key at all.** The KEK exists only as a lease, in
  memory.
- **If an offline grace period is approved** (D-ENC-1), surviving a restart inside it may
  use a host-side wrap of the KEK. The wrapping key must meet one of two conditions:
  - **Hardware-bound:** TPM 2.0, a cloud vTPM, a Nitro enclave or similar, with the key
    non-exportable and sealed to the boot measurements.
  - **Derived with Argon2id** (m ≥ 256 MiB, t ≥ 3) from a secret that is **not on that
    disk**, such as an operator passphrase entered at boot.
- **Fly machines and Cloudflare Containers expose no TPM today.** On those hosts the
  hardware-bound option does not exist, and only the Argon2id-from-off-disk-secret option
  could apply.
- **An unwrapped key on disk is never acceptable.**
- **Missing hardware, a missing secret, or a wrap that fails to authenticate fails loud.**
  The node stays sealed and names the reason. It never falls back to plaintext and never
  falls back to a weaker wrap.
- **The grace wrap is bounded.** It carries its own expiry in its authenticated header.
  Past that expiry it is refused, and the node needs a fresh lease.

## 8. Shared crate: `ferrosa-crypt`

This is a new workspace crate in the ferrosa repo, published for reuse by ferrosa-memory.
It contains:

- `SealedWriter`, `SealedReader` (chunked), `seal_small` and `open_small`, and the header
  codec;
- `KeyProvider` trait: `current_kek()`, `kek(kek_id)`, `ephemeral()`, with the
  implementations `LeasedKek` (unseal socket) and `TestKek`. A `PlaintextNoop` provider
  exists **only** under `cfg(test)` and for trusted-zone mode. It cannot be constructed
  when `encryption.required = true`, and that is enforced by a type-state constructor;
- the zeroize and mlock helpers;
- a clippy-level gate: `disallowed-methods` for `std::fs::File::create`,
  `OpenOptions::open` with write, `std::fs::write` and `tokio::fs::*` writes in engine
  crates outside `ferrosa-crypt` and a small allowlist (lock files). New code cannot add a
  plaintext writer without a reviewed allowlist entry.

## 9. Failure modes: fail loud, never plaintext

| Condition | Behaviour | Signal |
|---|---|---|
| `encryption.required` and no KEK | SEALED; no listener | health `sealed`, a log edge, a Needs-you row |
| Bad chunk tag in an SSTable | the read errors for that request; the file goes to quarantine and repair; never skipped or returned partially | `sstable_tag_failure{file_id}` counter plus an error log, once per file |
| Bad tag in the commit log, not the torn tail | startup fails with segment and record named | exit non-zero |
| Header magic missing on a non-trust host (a plaintext file appears) | refuse to open; quarantine | `plaintext_file_refused{path}` |
| Unknown `suite_id` or `format_version` | refuse | error naming the value |
| Manifest mismatch (extra, missing or swapped file) | quarantine the file; fail startup if it is a commit log or schema file | error |
| KEK revoked while running | seal (7.4) | edges: sealing, sealed |
| Unencrypted swap active, or core dumps enabled, on a non-trust host | refuse to start in production; warn in development | ProductionViolation |
| Upload of a file without a header | refuse the upload | error |

Production gate: replace the dead `UnencryptedLocalStorage` with
`EncryptionAtRestNotEnabled` (raised when `encryption.required` is false without a signed
trusted membership) and `KeyProviderNotLeased`. Remove `FERROSA_ALLOW_UNENCRYPTED_DISK`
from ADR-010 and add an amendment.

## 10. Performance budget

| Path | Budget | How measured |
|---|---|---|
| Write throughput (CQL insert, RF=1, flush and compaction included) | ≤ 5% regression | `ferrosa-loadgen` A/B, same host, 3 runs |
| Cache-miss point read p99 | ≤ 3% or ≤ 50 µs, whichever is larger | loadgen read mix |
| Compaction throughput | ≤ 7% | compaction bench |
| Commit log append p99 | ≤ 5 µs added per record | microbench |
| Startup (seal to serving, warm) | ≤ 300 ms added, excluding lease approval time | timer |
| Memory | KEK and DEK cache ≤ 1 MiB mlocked | gauge |

AES-256-GCM through aws-lc-rs runs at 3-6 GB/s per core with AES-NI, against SSTable
writes of about 0.5-1 GB/s per core with compression, so the budget is realistic. The
commit log costs one GCM call per record. The DEK cache is keyed by `file_id` (bounded LRU,
4096 entries) so reads do not unwrap per chunk.

## 11. Migration of existing plaintext data

Two paths. **Ben decides per host** (recorded on t_a83c6e70).

1. **Rebuild (recommended for every non-trust host):**
   - Start a fresh node with encryption on a **new** volume.
   - Stream the data in (bootstrap or repair). Streaming re-encrypts under the
     receiver's DEKs, and plaintext streaming is accepted only from a trusted source.
   - Then destroy the old volume, its snapshots and its bucket prefixes.
   - Why this is preferred: rewriting files in place leaves plaintext blocks on SSD and
     thin-provisioned volumes, and in provider snapshots. Only destroying the volume removes
     them.
2. **Re-encrypt in place (trusted hosts only, or with Ben's explicit acceptance of
   remnant risk):**
   - `ferrosa-ctl encrypt-in-place` rewrites every SSTable through compaction
     ("upgradesstables"), rolls the commit log, seals the metadata files, then deletes the
     plaintext originals and runs `fstrim`.
   - It reports remnant risk in its output.

**Mixed mode.** A reader accepts a header-less legacy file **only** when
`encryption.required = false` or during an explicit `encrypt-in-place` run. On a non-trust
host with `required = true`, a plaintext file is refused (section 9). Plaintext is never
silently read.

Object-store prefixes that hold plaintext uploads are listed by `ferrosa-ctl s3-audit`
(objects without the header) and re-uploaded from encrypted local copies. The old objects
and their versions are deleted, which needs an operator flag. Ben decides.

## 12. Tests

1. **Unit (ferrosa-crypt):**
   - round-trip each `file_kind`;
   - flip each header byte, each chunk byte, each tag byte → error;
   - swap two chunks, swap chunks between files, drop the final chunk, append a chunk →
     error;
   - wrong KEK → error;
   - nonce uniqueness property test (100k files × chunks);
   - zeroize-on-drop test;
   - `PlaintextNoop` is unconstructible when required (compile-fail test).
2. **Engine integration:**
   - write, flush, compact, restart and read with encryption;
   - commit-log torn-tail replay accepted, mid-segment corruption fatal;
   - streaming between two encrypted nodes;
   - upload, download and PITR restore against MinIO;
   - revocation seals in under 5 s;
   - sealed boot binds no port (connect refused) until unseal.
3. **Acceptance scan: header, entropy and tags first; markers second.**

   A marker search alone is **unsound**. Compression hides plaintext from a byte search:
   a Zstd-compressed plaintext SSTable fixture contained no keyspace or canary bytes,
   while the LZ4 one still leaked literals. A marker-only scan can therefore pass on
   unencrypted data. Acceptance is structural.

   Every regular file under the data dir, the tmp and spill dirs and the bucket is
   checked. The only exceptions are an explicit allowlist of non-data paths (public
   model weights, ext4 `lost+found`, lock files of 64 bytes or less, distro shell rc,
   installer unit files). Each allowlist entry carries its reason, in code. Empty files
   are counted.

   Each file must pass every check below:

   1. **Header, decisive.**
      - The file starts with `FRSENC01`.
      - `format_version` = 1, and `suite_id` and `file_kind` are known.
      - `chunk_size` is a power of two in [4 KiB, 1 MiB].
      - Flags bit0 is set and the reserved bits are zero.
      - The file is at least header-sized.
      - A missing or invalid header FAILS (`no_header`, `header_invalid:<field>`),
        whatever the markers say.
   2. **Tags, in-engine only.** `ferrosa-ctl verify-encryption` runs on the host under a
      live lease. It unwraps every DEK and verifies every chunk tag, the final-chunk flag
      and the manifest. A host-side scanner without the KEK **cannot** verify tags, so a
      forged header over random bytes passes checks 1 and 3. This command is the only
      check that catches that case. Its exit status is part of acceptance.
   3. **Entropy.**
      - Sample up to 4 blocks of 16 KiB from the body (start, 1/3, 2/3, end).
      - Each block's Shannon estimate must be at least `H_min(n) = 8 − 265.5/n`. That is
        7.984 bits per byte at n = 16 KiB, 7.935 at 4 KiB, and 7.741 at 1 KiB.
      - **Derivation.** For uniform bytes, the plug-in deficit is about
        χ²₂₅₅ / (2n ln 2): mean 184/n, standard deviation 16.3/n. The threshold is mean
        − 5 sd, so real ciphertext falsely fails at a rate of about 3×10⁻⁷ per block.
      - **Why a flat 7.9 is not enough.** The Zstd plaintext fixture behind a forged
        header measured **7.915**, so a flat 7.9 would pass it. The size-scaled
        threshold fails it.
      - A body under 512 bytes gets no entropy verdict; the header and tags decide.
      - Code: `low_entropy`.
   4. **Markers, secondary.** These are searched over the whole file:
      - the canary;
      - `canary_ks`, `agent_memory`, `system_auth`, `system_schema`;
      - SSTable TOC text;
      - JSON `"enrollment…"`, `"private_key"` and `"secret_hex"`;
      - password assignments;
      - PEM headers.

      Code: `marker:<name>`.

   **Output and exits.** Output is paths and reason codes only, never content. The
   computation runs on the host, so no data leaves it. Exit codes: 0 means clean, 1
   means any failure, and 2 means incomplete. An incomplete scan is never clean.

   **Engine test (CI):**
   1. Insert a canary row (`FERROSA-PLAINTEXT-CANARY-<random>`) into
      `canary_ks.canary_tbl`.
   2. Flush, compact, force a commit-log segment, snapshot, and upload to MinIO.
   3. Run the scan and `verify-encryption`. Both must report clean.

   **Sabotage, all required:**
   - **(a)** A test-only build routes one writer (for example spill) around
     `ferrosa-crypt`. The scan must name that file.
   - **(b)** A Zstd-compressed plaintext SSTable must fail with `no_header` even though
     the marker search finds nothing.
   - **(c)** The same compressed body behind a forged valid header must fail with
     `low_entropy`.
   - **(d)** Random bytes behind a forged valid header must pass the scan and **fail
     `verify-encryption`** (tag). This shows why the in-engine check is required.
   - **(e)** A header with `format_version = 9` must fail with
     `header_invalid:format_version`.

   **Host-level twin.** `handoff/app-wiring/nontrust-plaintext-scan.sh` implements
   checks 1, 3 and 4. Sabotage cases (b), (c) and (e) were demonstrated on aw-demo
   `/tmp` on 2026-11-28, and case (d) passed the scan as predicted.
4. **Fail-loud:** each row of section 9 has a test that asserts the error, the metric and
   the log line.
5. **Performance:** the section 10 A/B runs are recorded in the PR. A budget breach blocks
   merge.
6. **Lint:** the `disallowed-methods` gate passes. A test PR that adds a raw
   `File::create` in `ferrosa-storage` fails CI (red-first).

## 13. FMEA

| # | Failure mode | Effect | S | O | D | RPN | Mitigation | Test |
|---|---|---|---|---|---|---|---|---|
| F1 | A new write path bypasses ferrosa-crypt | plaintext on disk, unnoticed | 10 | 6 | 3 | 180 | `disallowed-methods` gate; header-strict scanner in CI; sabotage test | 12.3, 12.6 |
| F14 | Acceptance relies on a marker search, which compression defeats | a compressed plaintext SSTable passes acceptance | 10 | 7 | 2 | 140 | header-first and size-scaled entropy; in-engine tag verification; sabotage cases (b) to (e) | 12.3 |
| F2 | Nonce reuse under one DEK | GCM confidentiality and integrity broken | 10 | 2 | 4 | 80 | unique DEK per file or segment; counter nonce; never reopen for append except commit-log records with persisted seq | property test |
| F3 | KEK lost (every device that can approve is gone) | data unrecoverable | 9 | 2 | 2 | 36 | the vault recovery key (vault section 1); documented; the replica on a trusted host is the backup | doc |
| F4 | Lease not approved after a restart (phone offline) | node sealed; outage | 6 | 5 | 1 | 30 | standing approval per host; Needs-you push; sealed state is explicit | 12.2 |
| F5 | Torn commit-log tail misread as corruption, or corruption misread as torn | false outage, or silent loss | 8 | 3 | 3 | 72 | only the last record of the newest segment may fail; anything else is fatal | 12.2 |
| F6 | Streaming sends plaintext to a non-trust node | plaintext on the receiver | 10 | 3 | 3 | 90 | the receiver refuses header-less files when required | 12.2 |
| F7 | Upload re-encrypts or uploads a decrypted cache | plaintext in the bucket | 10 | 2 | 3 | 60 | upload the source file bytes; refuse header-less | 12.3 |
| F8 | Key material in a core dump, swap or log | key disclosure | 9 | 3 | 4 | 108 | core off, mlock, DONTDUMP, swap refusal, log lint | 12.4 |
| F9 | Performance regression over budget | slower DB; pressure to disable | 5 | 4 | 2 | 40 | budget gate in PR | 12.5 |
| F10 | Opaque-name map lost | files unaddressable | 8 | 2 | 3 | 48 | the map is in the encrypted manifest, fsynced with the files; recovery by scanning headers (file_id) | 12.2 |
| F11 | Rollback of the whole volume to an older state | stale data served | 7 | 2 | 5 | 70 | vault-held epoch floor | 12.2 |
| F12 | A non-trust host claims vault-device status to skip encryption | plaintext on a cloud host | 10 | 2 | 3 | 60 | `required=false` only with a signature-verified local VWK wrap; default true | 12.4 |
| F13 | KEK or a grace wrap persisted to disk | revocation no longer makes the data unreadable | 10 | 3 | 3 | 90 | no persistence API in `KeyProvider`; the scanner checks for 32-byte key files; the section 7.5 rule | 12.3 |

## 14. Estimate (engine packet, t_5c3f4756)

| # | Work | O | M | P (agent-days) |
|---|---|---|---|---|
| E1 | `ferrosa-crypt`: header, AEAD, KeyProvider, zeroize and mlock, lint gate | 3 | 4 | 6 |
| E2 | SSTable writer, reader, compression offsets, O_DIRECT, streaming receiver | 5 | 6 | 9 |
| E3 | Commit log, checkpoint, CDC, Accord framed log and sidecar, Raft log store, recovery journal | 5 | 6 | 9 |
| E4 | Metadata files (about 40 sites) and the encrypted manifest | 4 | 5 | 8 |
| E5 | Spill, temp, index and vector sidecars, graph spill and heal record | 3 | 4 | 6 |
| E6 | Object store, snapshot, restore, `ferrosa-ctl` audit and export | 3 | 4 | 6 |
| E7 | Sealed boot, unseal socket, revocation, production gate and ADR-010 amendment | 3 | 4 | 6 |
| E8 | Opaque file and object names | 2 | 3 | 4 |
| E9 | Migration (`encrypt-in-place`, legacy-read rules, `s3-audit`) | 2 | 3 | 5 |
| E10 | Tests: crypto units, integration, scanner and sabotage, fault, performance | 4 | 5 | 8 |
| | **Engine total** | **34** | **44** | **67** |

PERT = (34 + 4×44 + 67) / 6 ≈ **46 agent-days**. E2-E6 parallelize after E1, so with 3-4
agents this is about **3-4 calendar weeks**, plus review. The lease packets in section 15
add about 17 agent-days PERT and mostly run in parallel.

## 15. Lease delivery and the ferrosa-memory side (cross-repo packets)

Trust follows key custody (section 1). No membership table is needed: whether a machine
is inside is decided by whether it holds a local VWK wrap (`vault_device_wraps`,
migration 085).

### 15.1 Packets

| Packet | Repo | What | Depends on | O | M | P |
|---|---|---|---|---|---|---|
| L-1 | ferrosa-memory and ferrosa-mobile | vault `host_data_kek` item kind; `ferrosa_host_kek` lease kind; standing approval per host; renewal and expiry per D-ENC-1; revoke pushes seal | vault V-packets (085) | 3 | 4 | 6 |
| L-2 | ferrosa-memory | host listener: per-boot ephemeral key, lease request, unseal-socket client, renewal loop, seal on revoke or expiry, vault-device attestation for `required=false` | L-1, E7 | 3 | 4 | 6 |
| L-3 | ferrosa-mobile | approval UI for host-KEK leases ("‹host› is locked until you approve its data key"), standing approval list, revoke, sealed-host Needs-you row | L-1 | 2 | 3 | 5 |
| L-4 | ferrosa-memory and installer | seal its own local secrets and logs with `ferrosa-crypt` under the host KEK: device key, CQL credential files, http-auth, tokens, leased cloud credentials (vault section 8.3 0600 files), logs; installer sets `Storage=volatile` for journald and core dumps off | E1, L-2 | 3 | 4 | 6 |
| ENGINE | ferrosa | E1-E10 (section 14) | — | 34 | 44 | 67 |
| ACCEPT | suite | phone acceptance on a Fly host, `nontrust-plaintext-scan.sh` CLEAN plus sabotage | ENGINE, L-2, L-4 | | | |

L-1 to L-4 total O 11, M 15, P 23, so PERT is about 15.7, rounded to about 17 with review.

### 15.2 DSM order

```
E1 -> {E2, E3, E4, E5, E6, E8} -> E7 -> E9 -> E10
L-1 -> {L-2 (needs E7), L-3}
{E1, L-2} -> L-4
{ENGINE, L-2, L-4} -> ACCEPT
```

**Phone acceptance on Fly hosts is blocked until ENGINE, L-2 and L-4 land.** In the
meantime the acceptance backend can run on a machine inside the trust zone: this Mac,
running a separate ferrosa-memory instance (not the live `~/.ferrosa` stack). gpu-pc
qualifies only if it holds its own VWK wrap. Otherwise it needs encryption like any
lease-only host.

### 15.3 Totals

| | PERT agent-days |
|---|---|
| ENGINE | about 46 |
| L-1 to L-4 | about 17 |
| **Overall** | **about 63** |

That is about 4 calendar weeks with 3-4 parallel lanes.

## 16. Open decisions (for Ben)

- **D-ENC-1. Lease renewal cadence and offline grace.**
  - Proposed default: leases of 1 h, renewed every 20 min through a standing approval;
    **no offline grace**, so an expired lease seals the node, and a restart needs a fresh
    lease.
  - Any grace must follow section 7.5: a hardware-bound wrap, or Argon2id from an
    off-disk secret, never an unwrapped key.
- **D-ENC-2. Opaque names (6.4).** Required in v1 (proposed), or a follow-up?
- **D-ENC-3. Host identity key on non-trust hosts.**
  - The problem: it must exist before the KEK, so it cannot be sealed under the KEK.
  - Option A (proposed): a per-boot ephemeral key, with the standing approval bound to the
    Fly machine's OIDC workload claims (app, machine id).
  - Option B: keep a persistent key and accept that it is the one plaintext secret,
    mitigated by approval-gating every lease.
  - Under the rule, B needs Ben's explicit exception.
- **D-ENC-4. Per-host migration choice.** Rebuild or in place (section 11).
