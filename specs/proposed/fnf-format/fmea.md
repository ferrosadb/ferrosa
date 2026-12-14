---
title: "fnf native SSTable format — FMEA"
status: proposed
component: ferrosa-sstable, ferrosa-storage, ferrosa-index
last_revised: 2026-12-11
executive_summary: >
  Failure-mode analysis of the fnf design in ADR-022. 30 failure modes; 10 with
  RPN of 200 or more; 3 of severity 10. The severity-10 items are an
  index-only read that returns deleted or overwritten data (FM-27), a file key
  that is not durable before the data it encrypts (FM-4), and a customer key
  deleted by an operator (FM-6). The highest RPNs are structural: indexes can
  no longer be memory-mapped (FM-10), a multi-terabyte object cannot be scrubbed
  affordably by reading it (FM-19), a partition larger than one frame cannot be
  written without buffering it (FM-1), orphaned multipart uploads cost money
  silently (FM-3), and a streamed upload cannot resume after a crash because
  shipped parts cannot be read back (FM-2). Each RPN of 50 or more carries a
  test triad.
---

# fnf native SSTable format — FMEA

Severity, occurrence and detection are each 1 to 10 (higher is worse, more
frequent, harder to detect). RPN is their product. Occurrence is scored for the
design as written, were it implemented without the mitigation. Encryption is opt-in per
table; FM-4 to FM-7, FM-11, FM-21 and FM-32 arise only for tables that turn it on. Work items exist
for RPN of 200 or more and for every severity-10 item.

## Failure modes

| ID | Function | Failure mode | Effect | S | O | D | RPN | Mitigation |
|---|---|---|---|---|---|---|---|---|
| FM-10 | Index read | **Indexes cannot be memory-mapped.** Encrypted or chunked trie and index blocks must be decrypted into the heap. | Index memory moves from reclaimable mapped pages to owned heap; the index memory budget is exceeded or lookups slow down; the 5% point-read gate is at risk. | 7 | 7 | 5 | **245** | A bounded cache of decrypted blocks with its own budget; measure against the gate before committing to per-block encryption of the trie. |
| FM-19 | Integrity | **A multi-terabyte object cannot be scrubbed by reading it.** The footer's whole-file CRC needs every byte. | Scrub is skipped for cost; latent corruption in cold ranges goes unnoticed until read. | 7 | 5 | 7 | **245** | Have the store verify a checksum per part at upload; scrub by sampling units against the component's Merkle root (D13) under a byte budget; report coverage. |
| FM-1 | Write | **A partition larger than one frame.** `len:u32` caps a record at 4 GiB, and the length, CRC and chunk directory precede the body. | The writer buffers a whole partition before writing it: memory exhaustion for wide partitions, and a refused write above 4 GiB. | 8 | 6 | 5 | **240** | Decided (D11): a partition is a chain of bounded frames; the row trie points into the chain; a gap or a missing last frame is refused. |
| FM-3 | Upload | **Orphaned multipart uploads.** A crash or failed abort leaves parts in the store. | Parts are billed and invisible to listings of objects. Today a failed abort is only logged. | 5 | 6 | 8 | **240** | A lifecycle rule to abort incomplete uploads; a startup sweep that lists and aborts unknown uploads; a metric for bytes held in incomplete uploads. |
| FM-27 | Index read | **A covering read returns shadowed data.** An index-only read answers from one file's postings without consulting newer writes, tombstones or TTL. | Deleted, overwritten or expired values are returned. Wrong answers, silently. | 10 | 4 | 6 | **240** | A posting carries its write timestamp and expiry; an index-only read merges with newer files' postings and tombstones exactly as a row read does; property test against the row path. |
| FM-7 | Key rotation | **Re-wrapping overwrites `Encryption.db`.** Snapshots, PITR points and forks captured the old object. | A restore to an earlier point names a key that was since withdrawn and fails. | 8 | 4 | 7 | **224** | Wrap records are immutable and versioned: rotation adds a new object and the manifest names the current one. Test restore after rotation. |
| FM-9 | Upload | **A part is buffered in memory.** One allocation per part, as today. | At 5 GiB parts and any concurrency the node runs out of memory. | 9 | 8 | 3 | **216** | Stream each part from the file through a bounded buffer. |
| FM-2 | Upload | **A streamed upload cannot resume.** The trie, bloom filter and statistics under construction are in memory; parts of an incomplete upload cannot be read back to rebuild them. | After a crash the upload restarts from zero. A multi-day upload on a node that restarts periodically never completes. | 6 | 7 | 5 | **210** | Checkpoint the index builder's state durably before each part ships, with the part ledger; or keep the file local until complete below a size threshold. |
| FM-20 | Upgrade | **No way back.** An older binary cannot read `fnf`, and ADR-022 makes it the default for new tables at once. | After the first `fnf` write a rollback loses access to those tables. A mixed-version cluster or an older restore target fails. | 8 | 5 | 5 | **200** | Decided (D12): opt-in per table, default BTI, behind a cluster feature gate that requires every node at the new version. |
| FM-4 | Write | **File key not durable before data.** Units are written and synced; the wrapped DEK exists only in memory. | A crash leaves a verified prefix nobody can decrypt. With acknowledgement at data fsync, acknowledged writes are lost if the commit log was released. | 10 | 3 | 6 | 180 | The wrapped DEK is fsynced before the first unit is written; the commit log is not released until the file is complete and uploaded. |
| FM-14 | Index build | **Index published after the file.** Builders add a component to a generation that compaction may retire meanwhile. | Orphan index objects; an index attached to the wrong file where ids collide; a generation that stays unindexed. | 6 | 5 | 6 | 180 | Index components bind to a file-intrinsic id; index state lives in the tracker, not in the file's table of contents; alert on generations unindexed past a threshold. |
| FM-15 | Index read | **Scan fallback on an unbuilt index.** Correct, and it is a full scan of that file from the object store per query. | Latency and request cost rise by orders of magnitude without an error. | 6 | 6 | 5 | 180 | Build the index at flush from the memtable index so files are born indexed; refuse by default above a file size; count fallbacks. |
| FM-26 | Index read | **One request per trie block.** A cold descent fetches 4 KiB units one at a time. | Requests per point read multiply by trie depth. | 6 | 7 | 4 | 168 | Fetch the root end of the trie whole; coalesce adjacent blocks; raise index block size for evicted-heavy tables; measure. |
| FM-21 | Encryption | **Nonce reuse after a machine clone.** A microVM snapshot or clone duplicates the random generator's state and an open writer's key. | Two machines encrypt different data under one key with the same nonces: confidentiality and authenticity of those units are lost. | 9 | 2 | 9 | 162 | Reseed on resume (VM generation id); refuse to snapshot or fork a machine with an open writer; include a writer-instance id in the nonce. |
| FM-23 | Graph | Incoming adjacency derived from an index that is built per file and can lag. | A hop misses edges or falls back to a scan. | 8 | 4 | 5 | 160 | Keep the synchronous OUT and IN rows (decision O9). Only arises if adopted. |
| FM-16 | Bloom | **Filter sized without the key count.** A streamed output does not know its cardinality at the start. | False-positive rate drifts; wasted data requests on misses. | 4 | 6 | 6 | 144 | Segment by key range and size each segment as it closes; record the achieved rate in the file; metric. |
| FM-5 | Key supply (`env`) | **Key not supplied, or the wrong key supplied.** A node starts without a table's secret, or with a different key under the same id. | The table is unavailable on that node; with the wrong key, every unit fails authentication. | 7 | 4 | 3 | 84 | A key check value in the wrap record names the mismatch; a missing key reports the table unavailable by name; a malformed key refuses the start. |
| FM-32 | Key service (`kms`) | **Unwrap storm.** One unwrap per file opened, at startup, across many small files. | Throttling and timeouts; tables unavailable until calls succeed. | 7 | 5 | 4 | 140 | A table key between the master key and file keys (decision O6); lazy unwrap; backoff with a named state. |
| FM-6 | Operator | **Customer key lost.** With `env`, the secret is deleted or rotated without keeping the old value. With `kms`, the key is deleted or disabled. | Every copy of the data, including backups, is unreadable. Permanent with `env`, since no service holds a recoverable copy; with `kms`, permanent once the service's waiting period ends. | 10 | 3 | 7 | 210 | Refuse to withdraw a key id that a live file, snapshot or fork still names; list key ids in use; alert on a service key pending deletion; document that for `env` the secrets manager's own versioning is the only recovery. |
| FM-13 | Schema | **Fingerprint mismatch after a schema change.** If the header's fingerprint is compared with the current schema, adding a column makes old files refuse to open. | A table becomes unreadable after `ALTER TABLE`. | 9 | 5 | 3 | 135 | The fingerprint identifies the schema version the file was written under; a file is refused only when that version is unknown. Test add, drop and re-add. |
| FM-22 | Identity | **Generation numbers collide across nodes.** | A cache page, key binding or index keyed by generation number is applied to a different file. | 9 | 3 | 5 | 135 | A random 128-bit file id in the header, used for cache keys, key binding and index binding. |
| FM-18 | Read | Concentrated load on one large object draws `503 Slow Down`. | Latency spikes; retries. | 5 | 5 | 5 | 125 | Backoff, metrics, and target object size as a tunable. |
| FM-8 | Upload | **Part size chosen from a wrong size estimate.** Too small exhausts 10,000 parts mid-file; too large holds more on local disk. Some stores require equal part sizes, so the size cannot grow mid-upload. | A forced roll to a new generation, or an upload failure. | 5 | 6 | 4 | 120 | Record the store's part rules as configuration; roll at the limit; grow part size only where the store allows it. |
| FM-11 | Storage cost | **Small-partition overhead.** Two encrypted units, a directory entry and the 26-byte frame add about 102 bytes per record. | Storage grows by tens of percent on small-record tables. | 5 | 8 | 3 | 120 | One unit per small record with no directory (decision O5); measure on a small-record workload. |
| FM-12 | Open | **The manifest has one size per SSTable.** | The footer of each component cannot be located without an extra request per component. | 4 | 9 | 3 | 108 | Per-component sizes and the part size in the manifest entry. |
| FM-25 | Compaction | Ranged-stream inputs stall under throttling. | Long compactions hold their inputs and local space. | 5 | 5 | 4 | 100 | Resume a stream at the last verified frame; bound read-ahead; metrics. |
| FM-17 | Tunables | A file written with a larger unit ceiling than the reading node can hold. | The file is unreadable on that node, or it exhausts memory. | 7 | 3 | 4 | 84 | Reader refuses by a node limit with a named error; restore checks limits first. |
| FM-30 | Read | **A missing frame in a chain.** A frame of a wide partition is damaged or absent. | If the rest were served, rows and tombstones in the lost frame would vanish and older data in other files would reappear. | 9 | 3 | 3 | 81 | The reader refuses a chain with a gap or no last frame and reports the partition damaged (`a_gap_in_a_chain_is_refused`); repair restores it from a replica. |
| FM-31 | Integrity | **Hashing cost.** SHA-384 over every stored byte at write time. | Flush and compaction throughput fall; the 90% compaction gate is at risk. | 5 | 6 | 3 | 90 | Measure with integrity on; hash in the upload stream alongside the CRC; hardware SHA where available. |
| FM-29 | Links | A link names a table that was dropped and recreated. | Dangling or misdirected reference. | 4 | 3 | 5 | 60 | Links carry the table id, not the name; resolution of an unknown id is absent, not an error. |

Counts: 30 failure modes; 10 critical (RPN 200 or more); 15 high (100 to 199);
5 medium. FM-1 and FM-20 were decided on 2026-12-11 and stay listed until built. Severity 10: FM-27, FM-4, FM-6. Identifiers are not contiguous.

## Tests

For each failure mode: detection, exploitation (try to cause it), recovery.

| ID | Detection | Exploitation | Recovery |
|---|---|---|---|
| FM-10 | Index heap bytes are reported and bounded by the budget. | Open more encrypted index bytes than the budget under concurrent lookups. | Lookups continue within budget; none fails for memory. |
| FM-19 | Scrub reports bytes verified against bytes stored. | Flip one byte in a cold unit of a large object in the test store. | Sampled scrub finds it within the documented coverage period; the unit is named. |
| FM-1 | Writer memory stays bounded while writing a partition larger than memory. | Compact a partition of several gigabytes with a small memory limit. | The partition is readable by key and by clustering range across frame boundaries. |
| FM-3 | Bytes in incomplete uploads are reported. | Kill the node mid-upload, repeatedly. | Startup sweep aborts them; the count returns to zero. |
| FM-27 | An index-only read equals the row read for the same query. | Overwrite, delete and expire indexed rows across several files, then read by index. | Property test: no shadowed value is ever returned. |
| FM-7 | Restore names the wrap record it needs. | Rotate the key, withdraw the old key, restore to before the rotation. | Restore succeeds from the versioned wrap record or fails with the key named. |
| FM-9 | Upload memory is bounded independently of part size. | Upload with the largest part size under a memory limit. | Completes. |
| FM-2 | The checkpoint and part ledger are present after each shipped part. | Kill the node after each part of a multi-part upload. | Upload resumes from the last shipped part and the finished object verifies. |
| FM-20 | The feature gate reports each node's version. | Start an older binary against a data set with `fnf` files. | It refuses the tables by name and does not treat them as empty or damaged. |
| FM-4 | The wrapped key is on disk before the first unit. | Kill the writer between the first unit and the footer. | The recovered prefix decrypts. |
| FM-14 | Unindexed generations are listed with their age. | Retire a generation while its index build is in flight. | No orphan index object remains; no index attaches to another file. |
| FM-15 | Scan fallbacks are counted per table. | Query by index with one large unindexed file present. | Refused with a named error, or scanned when the query allows it. |
| FM-26 | Requests per point read are recorded. | Cold point reads on a deep trie. | Within the request gate. |
| FM-21 | Reseed is logged on resume. | Clone a machine with an open writer in a test harness. | The clone refuses to continue the file, or nonces differ. |
| FM-23 | Edge counts by direction agree. | Read incoming edges during an index build. | Not applicable if rows are kept. |
| FM-16 | Achieved false-positive rate is recorded per file. | Write far more keys than the hint. | Rate stays within the configured bound. |
| FM-5 | A missing or mismatched key is reported per table and key id. | Start a node with no key, then with a different key under the same id. | No table is reported empty; supplying the right key and restarting restores reads. |
| FM-32 | Unwrap calls per start are recorded. | Start with many files and a throttled key service. | Tables come online as keys arrive; none is reported empty. |
| FM-6 | Key ids still in use are listed. | Remove a key that a snapshot still names, then restore the snapshot. | The restore fails with the key id named; supplying the key again restores it. |
| FM-13 | The header's schema version resolves. | Add, drop and re-add a column with a different type, then read old files. | Old files open; cells of the dropped column are not misread. |
| FM-22 | File ids are unique across nodes in a test cluster. | Two nodes flush the same generation number. | Cache, keys and indexes never cross. |
| FM-18 | `503` responses are counted. | Concentrated reads against one object in a rate-limited test store. | Reads succeed within the retry cap or fail with a named error. |
| FM-8 | Parts used against the limit are reported. | Underestimate the output size by an order of magnitude. | The writer rolls to a new generation before the limit. |
| FM-11 | Bytes of overhead per record are reported. | Write a table of very small partitions with encryption on. | Overhead within the stated bound. |
| FM-12 | The manifest entry holds each component's size. | Open an evicted generation with no `HEAD` permitted. | Opens. |
| FM-25 | Stream restarts are counted. | Throttle the store during compaction of evicted inputs. | Compaction completes; output verifies. |
| FM-17 | The node limit is checked at open. | Open a file whose ceiling exceeds the node's. | Refused by name. |
| FM-30 | A chain with a gap is reported per partition. | Remove a middle frame of a multi-frame partition that holds a tombstone. | The read fails by name; no shadowed row is returned; repair restores the partition. |
| FM-31 | Throughput with integrity on is recorded. | Compact with integrity on and off. | Within the gate, or the gate is restated. |
| FM-29 | Unknown table ids in links are counted. | Drop and recreate a linked table. | Old links resolve to absent. |

These tests need a live object store. Under this repository's test policy they
sit behind the `live-infra-tests` feature and panic with setup instructions when
the store is absent; none may be marked ignored or return early.
