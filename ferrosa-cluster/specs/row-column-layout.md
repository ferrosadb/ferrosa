# Rows between nodes name their columns

Task t_91e466cd. Code: `ferrosa-storage/src/column_layout.rs` (the layout, its
encoding and the mapping), used by the senders and receivers below.

## Problem

A cell travels as `(ordinal, value)`. The ordinal is the column's place among
the sender's columns: statics, then regulars, each sorted by name. `ALTER TABLE`
re-sorts them. While two nodes have applied different ALTERs, one ordinal names
two columns, and the receiver used its own list. A value of the wrong type
fails to decode; a value of the same type is silently wrong, and a forwarded
write stores it.

## Layout

A `ColumnLayout` lists a table's static and regular columns in flat-ordinal
order, each as its name and a 64-bit hash of its type. It is built once per
schema version and cached beside the schema, so it cannot disagree with it.

Encoded, it is a trailer: magic, body length, column counts, columns. Equal
layouts have equal bytes, so the receiver's usual case is one byte compare.

A column matches by name, kind (static or regular) and type. Same name with
another kind or type is a conflict, never a match.

## Reads: the responder answers in the requester's layout

The requester appends its layout to the request. The responder converts the
request's projection, its rows and its digest to that layout. Responses keep
their format, and a digest is comparable because both sides number alike.

| Case | Result |
|---|---|
| Responder lacks a requested column | No cell, as for a row never given one |
| Responder has a column the requester lacks | Cell left out and counted |
| Conflict | The read is refused; the coordinator treats the replica as failed |

## Anti-entropy repair

Digest trees hash cells by ordinal, so trees built under two layouts cannot be
compared. Each tree and each fetched page carries its sender's layout. When the
layouts differ, the repairing node waits a bounded time for them to agree, then
compares the whole range row by row, mapped by name. An apply request carries
the layout its rows use. A cell whose column the receiver lacks is refused, not
left out: leaving it out would record the ranges as equal.

## Writes: the sender says what it wrote

The sender appends its layout after the mutation's rows. The receiver decodes
the rows, then requires the remaining bytes to be exactly one layout, or none.
It never searches for a layout from the end of the body: a user value can hold
any bytes.

Only cells that are present need a match. If one has none, the receiver waits
for its schema as it already does for a missing table, then does not
acknowledge. The coordinator hints the write.

A stored frame (hint, batchlog) keeps the layout it was written with. On replay
the node that stored it first converts the frame to its own current layout. A
column that is gone there was dropped, so the cell is discarded and counted;
otherwise one dropped column would block that peer's hints for good.

## Row streaming (bootstrap, decommission, rebalance)

A session carries one table, read under one layout. The layout follows the
`StreamEnd` body, before anything is stored. The receiver maps every partition
or rejects the session, which the sender already treats as "not moved". SSTable
file streaming is not affected: a file carries its own column names.

## Rows read while an ALTER runs

A layout is only right if the rows beside it use it. `ALTER` publishes the new
columns, then writes the old memtable to an SSTable. Until that file is
installed, reads still merge the old memtable, and they took its rows by
position. A read now takes its schema from the same view as its sources and
renumbers a memtable written under another schema, as it already did for an
older SSTable. `column_layout` comes from that view too.

## Mixed versions

Old builds decode these bodies without checking for trailing bytes, so they
ignore a layout; frozen fixtures hold that down. A body without a layout is
read by position, as before. So a new node and an old node keep serving each
other in both directions, and **between them rows stay unprotected while their
ALTER states differ**. Protection needs both ends on the new build.

A body from an old sender is counted in `ferrosa_row_layout_missing_total` and
logged once per process, so an operator can see that old senders remain.

## Restart

Code: `src/raft/schema_floor.rs`.

A restarting node recovers its Raft snapshot, then replays the log, while peers
can already reach it. The snapshot is usually older than the schema on disk.
Applying it, and then each ALTER again, took the table back through its old
column numbers.

Recovery now finds, for each table, the last CREATE or ALTER in the local log
after which the table has exactly the columns its engine holds. That entry is
the table's floor. Until replay reaches it, the snapshot and earlier ALTERs
change only Raft's own state, and the table's engine and registry schema stay
as they are. The entry at the floor, and everything after it, applies in full.

If no entry gives the engine's columns, the engine is stale and the snapshot
corrects it, as before. Columns are compared by name, kind and type, and the
table id must match.

Why the last match and not the first: ADD, DROP, ADD again gives the same
columns twice, and stopping at the first would go back through the DROP.

## Not covered

- t_237efb08: a local writer that built its row before an ALTER and is admitted
  after it. The same window exists between mapping a received row and admitting
  it.
- Either side on an old build: positions, as before (see Mixed versions).
- `RaftOp::AlterTable` changes the registry, then the engine. A statement
  planned between the two builds rows from the newer list and labels them with
  the older.
- A pair-mode commit-log entry written before an ALTER and replayed to the peer
  after it. The log stores no layout, so it goes out unlabelled and is counted.
- Restart: a node stopped between two ALTERs of an ADD, DROP, ADD again
  sequence holds the first result, and is taken to hold the last. Replay then
  skips the DROP's change to the live schema, which the last ADD undoes anyway.
