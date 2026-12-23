-- Copyright (C) 2026, Ferrosa, Inc.
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     https://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

/-
  Ferrosa formal specification — root module.
  ==========================================

  Build:   lake build
  Review:  start with README.md, then FINDINGS.md.

  Trace 1 (write-path correctness):  Ferrosa.WritePath
  Trace 2 (replication ladder):      Ferrosa.Topology.Ladder + the per-rung files
  Accord / Jepsen serializability:   Ferrosa.Accord.*  (History → Serializable →
                                     Protocol → Recovery → Strict → Edn)
  Existing-spec audit:               Ferrosa.TlaCheck, Ferrosa.Accord.AccordMultiDcLean
-/
import Ferrosa.Core
import Ferrosa.Ledger
import Ferrosa.WritePath
import Ferrosa.TlaCheck
import Ferrosa.Accord.AccordMultiDcLean
import Ferrosa.Topology.Basic
import Ferrosa.Topology.Pair
import Ferrosa.Topology.Single
import Ferrosa.Topology.ThreeNode
import Ferrosa.Topology.FiveNode
import Ferrosa.Topology.TwoDc
import Ferrosa.Topology.ThreeDcRing
import Ferrosa.Topology.Ladder
import Ferrosa.Accord.History
import Ferrosa.Accord.Serializable
import Ferrosa.Accord.Protocol
import Ferrosa.Accord.Recovery
import Ferrosa.Accord.Strict
import Ferrosa.Accord.CommitValidation
import Ferrosa.Accord.CommitValidationCluster
import Ferrosa.Accord.Edn
import Ferrosa.Topology.ConsistencyLevels
import Ferrosa.Topology.DcQuorum
import Ferrosa.Topology.CheckQuorum
import Ferrosa.Cql.Syntax
import Ferrosa.Cql.Classify
import Ferrosa.Cql.Conformance
import Ferrosa.Cql.Batch
import Ferrosa.Cql.Lwt
import Ferrosa.Cql.Refine
import Ferrosa.Cql.Collections
import Ferrosa.Cql.Index
import Ferrosa.Index.FullText
import Ferrosa.Cql.Aggregate
import Ferrosa.Cql.AggregateObligations
import Ferrosa.Cql.V5Framing
import Ferrosa.Cql.RequestAccounting
import Ferrosa.Storage.Recovery
import Ferrosa.Storage.Tombstone
import Ferrosa.Storage.MemtableRowTrie
import Ferrosa.Storage.Format
import Ferrosa.Storage.ObjectFormat
import Ferrosa.Storage.EvictionMarker
import Ferrosa.Sql.Semantics
import Ferrosa.Sql.Expr
import Ferrosa.Sql.Limit
import Ferrosa.Sql.Dml
import Ferrosa.Sql.Oid
import Ferrosa.Sql.TableLock
import Ferrosa.Sql.AdvisoryLock
import Ferrosa.Sql.JsonbAccess
import Ferrosa.Sql.ClusterAdvisoryLock
import Ferrosa.Sql.Interval
import Ferrosa.Sql.Upsert
import Ferrosa.Sql.Unnest
import Ferrosa.Sql.SimpleSplit
import Ferrosa.Bolt.Session
import Ferrosa.Sparql.Semantics
import Ferrosa.Sql.Index
import Ferrosa.Sql.Txn
import Ferrosa.Sql.AutocommitRetry
import Ferrosa.Sql.ScanStarvation
import Ferrosa.Sql.ReadyzVerdict
import Ferrosa.Sql.NumericCompare
import Ferrosa.Sql.Ddl
import Ferrosa.Sql.CreateRecovery
import Ferrosa.Sql.Enum
import Ferrosa.Sql.Serial
import Ferrosa.Sql.Constraint
import Ferrosa.Storage.Mvcc
import Ferrosa.Storage.CopyBatch
import Ferrosa.Storage.Streaming
import Ferrosa.Storage.SyncHealth
import Ferrosa.Storage.CommitLogFrame
import Ferrosa.Ownership.Machine
import Ferrosa.Ownership.Audit
import Ferrosa.Ownership.Obligations
import Ferrosa.Codec.Canonical
import Ferrosa.Codec.Seam
import Ferrosa.Codec.Audit
import Ferrosa.Streaming.Machine
import Ferrosa.Streaming.Obligations
import Ferrosa.Streaming.Audit
import Ferrosa.Raft.StateMachine
import Ferrosa.Raft.Surfaces
import Ferrosa.Raft.Startup
import Ferrosa.Raft.Partial
import Ferrosa.Raft.Obligations
import Ferrosa.SystemTables.Projection
import Ferrosa.Sql.Consistency
import Ferrosa.Sql.Plpgsql
import Ferrosa.Sql.Notify
import Ferrosa.Sql.Trigger
import Ferrosa.Cdc.Subscribe
import Ferrosa.Cql.Subscribe
import Ferrosa.Flight.Subscribe
import Ferrosa.Commons.Tactics
import Ferrosa.Commons.Hll
import Ferrosa.Commons.Flow
import Ferrosa.Commons.Stream
import Ferrosa.Commons.FrontEnd
import Ferrosa.Testing.Jepsen
import Ferrosa.Testing.JepsenModels
import Ferrosa.Testing.Histories
import Ferrosa.Testing.Guarantees
import Ferrosa.Unsafe.Invariants
import Ferrosa.Todo
import Ferrosa.Broken
import Ferrosa.Unimplemented
import Ferrosa.Witnesses
