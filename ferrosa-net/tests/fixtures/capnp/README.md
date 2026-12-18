---
title: "Cap’n Proto internode fixtures"
executive_summary:
  purpose: >-
    These examples check the complete binary message exchanged by two peers.
  critical_items:
    - >-
      Test the header and the body together.
---

# Cap’n Proto internode fixtures

[Ferrosa internals](../../../../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Testing a rolling upgrade one frame at a time

Two releases can agree on a message schema and disagree about how many bytes to
read. A test that starts from the decoded envelope misses that failure. A saved
frame starts at the boundary the receiving peer sees.

```mermaid
flowchart LR
    N0["Saved bytes"] --> N1["Frame header"] --> N2["Envelope"] --> N3["Message"]
```

Read [the conformance tests](../../capnp_conformance.rs) beside [the
codec](../../../src/codec.rs). Truncate a frame in a test and check where it
fails. A decoder that retries the bytes under a different format can hide a
negotiation error.

## Saved frame contents

These binary fixtures are golden full internode frames, not only CapnProto envelope bodies. They cover the negotiated frame header plus the CapnProto body so rolling-upgrade tests catch both header-version drift and schema/body drift.

- `invite_frame_v1.bin` is a three-node cluster invite from node 1 to node 2 that names node 2 and node 3 as peers.
- `bootstrap_plan_frame_v1.bin` is a bootstrap-control plan from node 2 to node 3 for `ks.tbl` with a bounded SSTable bulk plan.

`ferrosa-net/tests/capnp_conformance.rs` decodes these fixtures through `InternodeCodec` in CapnProto-envelope mode, rejects malformed/truncated mutations without falling back to legacy framing, checks the version/feature negotiation matrix, and runs a small in-memory three-node invite/rejoin/bootstrap wire smoke.

Interaction with the non-destructive local roll / fmem smoke card: these are protocol-level compatibility fixtures and do not start local nodes, rewrite cluster state, or wipe data. The local roll/fmem smoke should consume the same negotiated CapnProto frame mode as an end-to-end deployment check; these tests stay fast and deterministic so the destructive/non-destructive data-safety boundary remains in the live smoke card rather than hidden in unit tests.

---

Previous · [Who owns the end of a range?](../../../../scripts/cassandra-lab/proof/README.md)

Next · [Collection replacement and tombstones](../../../../ferrosa-sstable/tests/fixtures/cassandra_collections/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../../../../LICENSE). See [NOTICE](../../../../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
