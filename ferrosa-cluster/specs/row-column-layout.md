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

Repair is different: leaving a cell out would record the ranges as equal, so a
repair fetch that meets an unknown column is refused and retried later.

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

## Mixed versions

Old builds decode these bodies without checking for trailing bytes, so they
ignore a layout; frozen fixtures hold that down. A body without a layout is
read by position, as before. So a new node and an old node keep serving each
other in both directions, and **between them rows stay unprotected while their
ALTER states differ**. Protection needs both ends on the new build.

## Restart

A restarting node recovers its Raft snapshot, then replays the log. The
snapshot can be older than the schema already on disk, and the node already
serves. If replaying committed entries after the snapshot reaches the engine's
layout, recovery starts from that point, so the schema never moves back. If no
committed entry explains the engine's layout, the engine is stale and the
snapshot corrects it, as before.

## Not covered

- t_237efb08: a local writer that built its row before an ALTER and is admitted
  after it. The same window exists between mapping a received row and admitting
  it.
