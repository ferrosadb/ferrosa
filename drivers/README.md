---
title: "The Ferrosa Python driver"
executive_summary:
  purpose: >-
    The Python driver supports ordinary CQL and live subscriptions.
  critical_items:
    - >-
      A new connection does not recover events missed during a gap.
---

# The Ferrosa Python driver

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Subscription connections

A normal query has a final response. A subscription can deliver another result
long after the first call returns. Giving those frames to an ordinary request
dispatcher would leave it looking for an outstanding query that already
finished. Compare the two paths in [the Python package](ferrosa_driver/).

```mermaid
flowchart LR
    N0["Python client"] --> N1["Ordinary session"] --> N2["Query reply"]
    N0 --> N3["Subscription"] --> N4["Repeated frames"]
```

Try the [examples](examples/) with a writer and a separate listener. Record
which stream you selected and what happens if the listener falls behind.
Restarting a connection restores transport, while recovering missing
observations requires application state. The [bus
chapter](../ferrosa-cdc/README.md) explains that distinction.

## Python driver compatibility

A **drop-in replacement for the DataStax `cassandra-driver`** that adds
ferrosa's `SUBSCRIBE` — real-time, push-based change streaming over the CQL
wire (port 9042).

Standard statements (`SELECT`/`INSERT`/`CREATE`/…) go through the real
`cassandra-driver` unchanged. `SUBSCRIBE` cannot — it is a *continuous server
push*, not one-response-per-query, which the stock driver's request/response
model can't consume — so it runs over a dedicated raw connection that streams
each change as it commits.

## Install

```bash
pip install ./drivers          # or: cd drivers && pip install -e .
```

Requires `cassandra-driver>=3.0` (pulled in automatically).

## Drop-in usage

Swap the import; everything else is identical:

```python
# before:  from cassandra.cluster import Cluster
#          from cassandra.auth import PlainTextAuthProvider
from ferrosa_driver import Cluster, PlainTextAuthProvider

cluster = Cluster(["127.0.0.1"], port=9042,
                  auth_provider=PlainTextAuthProvider("cassandra", "cassandra"))
session = cluster.connect()
session.execute("INSERT INTO demo.t (id, v) VALUES (1, 'a')")   # standard path
```

## SUBSCRIBE (the addition)

Two equivalent entry points — a standalone function, or `session.subscribe(...)`
which reuses the session's contact point + credentials:

```python
from ferrosa_driver import subscribe

with subscribe("127.0.0.1", "SUBSCRIBE SELECT * FROM demo.t ON COMMITTED",
               username="cassandra", password="cassandra") as stream:
    for change in stream:        # blocks until the next change is *pushed*
        print(change)            # namedtuple keyed by the result columns

# or, reusing an existing session:
with session.subscribe("SUBSCRIBE SELECT * FROM demo.t ON LOCAL") as stream:
    for change in stream:
        print(change)
```

- `ON LOCAL` → the **WrittenOnNode** stream: every local commit (commit-log append).
- `ON COMMITTED` → the **CommittedToCluster** stream: changes committed across the cluster.

Each item is a `namedtuple` keyed by the result columns — the same shape the
`cassandra-driver` yields for a `SELECT` row.

## How the server produces updates

The examples here request `ON LOCAL` or `ON COMMITTED`. Both read from the
[change bus](../ferrosa-cdc/README.md). The client waits for a frame on a
dedicated connection. Ordinary SELECT subscriptions can instead re-run a
query periodically on the server. See [the subscription tasks](../ferrosa-cql/src/subscribe.rs)
when diagnosing a delay.

## Two-process demo

Against a running ferrosa server (CQL on 9042):

```bash
# terminal 1 — subscribe (prints each change live)
python examples/subscribe_process.py --stream COMMITTED

# terminal 2 — write (standard driver INSERTs)
python examples/write_process.py --rows 5
```

Each `INSERT` in terminal 2 appears in terminal 1 in real time.

## Offline tests

The wire codec has server-free tests (synthetic frames):

```bash
python tests/test_protocol.py
```

## Protocol note

`SUBSCRIBE` is delivered as a sequence of CQL `RESULT`/`Rows` frames pushed on
the query's stream id over time. This package speaks CQL native protocol v4
directly for that path (STARTUP → optional PLAIN auth → `QUERY(SUBSCRIBE)` →
loop-read `RESULT` frames), decoding the common scalar/temporal types. All other
functionality is delegated to `cassandra-driver`.

---

Previous · [Which event did the subscriber see?](../ferrosa-cdc/README.md)

Next · [Portals and transaction snapshots](../ferrosa-postgres/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
