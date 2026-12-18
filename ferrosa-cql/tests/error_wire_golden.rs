// Copyright (C) 2026, Ferrosa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Golden tests: the exact CQL ERROR body (code, message, trailer) every
//! `CqlError` variant puts on the wire, and the error each upstream error type
//! becomes on its way to the client.
//!
//! Error codes and messages sent to CQL drivers are a compatibility contract:
//! drivers pick retry policy from the code and parse the trailer by code, and
//! operators and tests match on the message. These tests pin the bytes so a
//! change to the error types' layout (boxing, newtypes) cannot change what a
//! client receives.

use ferrosa_cluster::consistency::ConsistencyLevel;
use ferrosa_cql::error::CqlError;

/// Build the expected body: `[int code][string message][trailer]`.
fn frame(code: u32, message: &str, trailer: &[u8]) -> Vec<u8> {
    let mut out = code.to_be_bytes().to_vec();
    out.extend_from_slice(&(message.len() as u16).to_be_bytes());
    out.extend_from_slice(message.as_bytes());
    out.extend_from_slice(trailer);
    out
}

/// `[short consistency][int a][int b]`, the Unavailable / timeout prefix.
fn cl_counts(consistency: ConsistencyLevel, a: i32, b: i32) -> Vec<u8> {
    let mut out = consistency.to_wire().to_be_bytes().to_vec();
    out.extend_from_slice(&a.to_be_bytes());
    out.extend_from_slice(&b.to_be_bytes());
    out
}

fn cql_string(value: &str) -> Vec<u8> {
    let mut out = (value.len() as u16).to_be_bytes().to_vec();
    out.extend_from_slice(value.as_bytes());
    out
}

fn assert_body(err: &CqlError, code: u32, message: &str, trailer: &[u8]) {
    assert_eq!(err.error_code(), code, "code of {err:?}");
    assert_eq!(err.to_string(), message, "message of {err:?}");
    assert_eq!(
        err.encode_body().to_vec(),
        frame(code, message, trailer),
        "wire body of {err:?}"
    );
}

#[test]
fn golden_string_variants() {
    assert_body(
        &CqlError::ServerError("boom".into()),
        0x0000,
        "server error: boom",
        &[],
    );
    assert_body(
        &CqlError::Protocol("bad opcode".into()),
        0x000A,
        "protocol error: bad opcode",
        &[],
    );
    assert_body(
        &CqlError::Overloaded("slow down".into()),
        0x1001,
        "slow down",
        &[],
    );
    assert_body(
        &CqlError::SyntaxError("line 1:0 no viable alternative".into()),
        0x2000,
        "line 1:0 no viable alternative",
        &[],
    );
    assert_body(
        &CqlError::Unauthorized("no SELECT".into()),
        0x2100,
        "unauthorized: no SELECT",
        &[],
    );
    assert_body(
        &CqlError::Invalid("unknown column x".into()),
        0x2200,
        "unknown column x",
        &[],
    );
    assert_body(
        &CqlError::ReadConflict("a row changed; nothing was applied, retry".into()),
        0x2200,
        "a row changed; nothing was applied, retry",
        &[],
    );
    assert_body(
        &CqlError::ConfigError("bad replication".into()),
        0x2300,
        "config error: bad replication",
        &[],
    );
}

#[test]
fn golden_unit_and_small_variants() {
    assert_body(&CqlError::bad_credentials(), 0x0100, "bad credentials", &[]);

    let mut id = [0u8; 16];
    for (i, b) in id.iter_mut().enumerate() {
        *b = i as u8 * 17;
    }
    let mut trailer = 16u16.to_be_bytes().to_vec();
    trailer.extend_from_slice(&id);
    assert_body(
        &CqlError::Unprepared(id),
        0x2500,
        "unprepared: 00112233445566778899aabbccddeeff",
        &trailer,
    );

    assert_body(
        &CqlError::from(ferrosa_cql::error::CqlErrorKind::ProtocolVersionMismatch {
            requested: 6,
            supported: 5,
        }),
        0x000A,
        "Invalid or unsupported protocol version (6); the lowest supported version is 3 \
         and the greatest is 5",
        &[],
    );

    assert_body(
        &CqlError::from(ferrosa_cql::error::CqlErrorKind::ConditionalUnsupported {
            scope: "a BEGIN TRANSACTION block",
        }),
        0x2200,
        "IF conditions are not supported in a BEGIN TRANSACTION block: the statement was \
         rejected and nothing was written (issue the conditional statement on its own \
         instead)",
        &[],
    );
}

#[test]
fn golden_availability_and_timeout_variants() {
    assert_body(
        &CqlError::from(ferrosa_cql::error::CqlErrorKind::Unavailable {
            consistency: ConsistencyLevel::Quorum,
            required: 2,
            alive: 1,
        }),
        0x1000,
        "unavailable: CL=QUORUM, required=2, alive=1",
        &cl_counts(ConsistencyLevel::Quorum, 2, 1),
    );

    let mut trailer = cl_counts(ConsistencyLevel::LocalQuorum, 1, 2);
    trailer.extend_from_slice(&cql_string("SIMPLE"));
    assert_body(
        &CqlError::write_timeout(ConsistencyLevel::LocalQuorum, 1, 2, "SIMPLE"),
        0x1100,
        "write timeout: CL=LOCAL_QUORUM, received=1, required=2",
        &trailer,
    );

    let mut trailer = cl_counts(ConsistencyLevel::All, 2, 3);
    trailer.push(1);
    assert_body(
        &CqlError::from(ferrosa_cql::error::CqlErrorKind::ReadTimeout {
            consistency: ConsistencyLevel::All,
            received: 2,
            required: 3,
            data_present: true,
        }),
        0x1200,
        "read timeout: CL=ALL, received=2, required=3, data_present=true",
        &trailer,
    );

    // Counts past i32::MAX saturate on the wire but print in full.
    let huge = usize::MAX;
    assert_body(
        &CqlError::from(ferrosa_cql::error::CqlErrorKind::Unavailable {
            consistency: ConsistencyLevel::One,
            required: huge,
            alive: 0,
        }),
        0x1000,
        &format!("unavailable: CL=ONE, required={huge}, alive=0"),
        &cl_counts(ConsistencyLevel::One, i32::MAX, 0),
    );

    let mut trailer = cl_counts(ConsistencyLevel::Serial, 0, 0);
    trailer.extend_from_slice(&cql_string("CAS"));
    assert_body(
        &CqlError::from(ferrosa_cql::error::CqlErrorKind::TransactionTimeout {
            timeout_ms: 1000,
            elapsed_ms: 1200,
        }),
        0x1100,
        "transaction timed out and was aborted: budget=1000ms, elapsed=1200ms; nothing \
         was persisted",
        &trailer,
    );

    assert_body(
        &CqlError::ddl_proposal_not_agreed("DropTable ks.tbl".into(), 2, 1),
        0x1000,
        "DDL proposal not agreed: DropTable ks.tbl was not committed: the Raft leader \
         reaches 1 of the 2 voters a commit needs, so it did not propose it; retry it",
        &cl_counts(ConsistencyLevel::Quorum, 2, 1),
    );
}

#[test]
fn golden_schema_object_variants() {
    let mut trailer = cql_string("ks");
    trailer.extend_from_slice(&cql_string("tbl"));
    assert_body(
        &CqlError::already_exists("ks".into(), "tbl".into()),
        0x2400,
        "table already exists: ks.tbl",
        &trailer,
    );

    let mut trailer = cql_string("ks");
    trailer.extend_from_slice(&cql_string(""));
    assert_body(
        &CqlError::already_exists("ks".into(), String::new()),
        0x2400,
        "keyspace already exists: ks",
        &trailer,
    );

    assert_body(
        &CqlError::transaction_fence_closed("ks".into(), "tbl".into(), "repair pending".into()),
        0x2200,
        "transaction fence closed on ks.tbl: repair pending. A cluster transaction may \
         read the table once every node applied its transaction advisory and a repair \
         placed every earlier write on a quorum; nothing was applied, retry",
        &[],
    );

    let corrupt = ferrosa_row_bridge::RowDecodeError::new("v", &[0xab, 0x01], "truncated");
    assert_body(
        &CqlError::from(corrupt).in_table("ks.tbl"),
        0x0000,
        "server error: corrupt cell in table ks.tbl, column v, partition key 0xab01: \
         truncated",
        &[],
    );
}

#[test]
fn golden_schema_error_mapping() {
    use ferrosa_schema::{Permission, Resource, SchemaError};
    let cases: Vec<(SchemaError, u32, &str)> = vec![
        (
            SchemaError::KeyspaceExists("ks".into()),
            0x2400,
            "keyspace already exists: ks",
        ),
        (
            SchemaError::TableExists("ks".into(), "t".into()),
            0x2400,
            "table already exists: ks.t",
        ),
        (
            SchemaError::KeyspaceNotFound("ks".into()),
            0x2200,
            "keyspace not found: ks",
        ),
        (
            SchemaError::TableNotFound("ks".into(), "t".into()),
            0x2200,
            "table not found: ks.t",
        ),
        (
            SchemaError::RoleExists("r".into()),
            0x2200,
            "role already exists: r",
        ),
        (
            SchemaError::RoleNotFound("r".into()),
            0x2200,
            "role not found: r",
        ),
        (
            SchemaError::authentication_failed(),
            0x0100,
            "bad credentials",
        ),
        // DT-101 (main 03d1acd0f): same 0x0100 code as bad credentials, but a
        // throttled login says it was throttled.
        (
            SchemaError::authentication_throttled(),
            0x0100,
            "authentication throttled: too many failed logins for this role, so this \
             attempt was not checked; retry after the lockout expires, or change the \
             role's password, which clears it",
        ),
        (
            SchemaError::from(ferrosa_schema::error::SchemaErrorKind::PermissionDenied {
                role: "bob".into(),
                permission: Permission::Select,
                resource: Box::new(Resource::AllKeyspaces),
            }),
            0x2100,
            "unauthorized: bob lacks SELECT on ALL KEYSPACES",
        ),
        (
            SchemaError::SystemKeyspaceProtected("system".into()),
            0x2200,
            "cannot modify system keyspace: system",
        ),
        (
            SchemaError::from(ferrosa_schema::error::SchemaErrorKind::PasswordTooWeak {
                violations: vec!["too short".into(), "no digit".into()],
            }),
            0x2200,
            "password too weak: too short, no digit",
        ),
        (
            SchemaError::RoleCycleDetected("r".into()),
            0x2200,
            "role cycle detected involving: r",
        ),
        (
            SchemaError::InvalidSchema("bad".into()),
            0x2300,
            "config error: bad",
        ),
        (
            SchemaError::TypeNotFound("ks".into(), "ty".into()),
            0x0000,
            "server error: schema error: type not found: ks.ty",
        ),
    ];
    for (schema_err, code, message) in cases {
        let err = CqlError::from(schema_err);
        assert_eq!(err.error_code(), code, "code of {err:?}");
        assert_eq!(err.to_string(), message, "message of {err:?}");
    }
}

#[test]
fn golden_storage_and_cluster_error_mapping() {
    use ferrosa_cluster::ClusterError;
    use ferrosa_common::Error as StorageError;

    let cases: Vec<(CqlError, u32, &str)> = vec![
        (
            StorageError::from(ferrosa_common::ErrorKind::Overloaded {
                reason: "hard memtable pressure".into(),
                table: "ks.t".into(),
            })
            .into(),
            0x1001,
            "table=ks.t reason=hard memtable pressure",
        ),
        (
            StorageError::from(ferrosa_common::ErrorKind::ReadTimeout {
                consistency: "LOCAL_QUORUM".into(),
                received: 1,
                required: 2,
                data_present: false,
            })
            .into(),
            0x1200,
            "read timeout: CL=LOCAL_QUORUM, received=1, required=2, data_present=false",
        ),
        (
            StorageError::from(ferrosa_common::ErrorKind::WriteTimeout {
                consistency: "QUORUM".into(),
                received: 1,
                required: 2,
            })
            .into(),
            0x1100,
            "write timeout: CL=QUORUM, received=1, required=2",
        ),
        (
            StorageError::from(ferrosa_common::ErrorKind::Unavailable {
                consistency: "ALL".into(),
                required: 3,
                alive: 2,
            })
            .into(),
            0x1000,
            "unavailable: CL=ALL, required=3, alive=2",
        ),
        (
            StorageError::InvalidData("local disk free space below write reserve".into()).into(),
            0x1001,
            "storage backpressure: invalid data: local disk free space below write reserve",
        ),
        (
            StorageError::InvalidFormat("bad magic".into()).into(),
            0x0000,
            "server error: storage error: invalid format: bad magic",
        ),
        (
            ClusterError::Overloaded("queue full".into()).into(),
            0x1001,
            "queue full",
        ),
        (
            ClusterError::from(ferrosa_cluster::error::ClusterErrorKind::Unavailable {
                consistency: "QUORUM".into(),
                required: 2,
                alive: 1,
            })
            .into(),
            0x1000,
            "unavailable: CL=QUORUM, required=2, alive=1",
        ),
        (
            ClusterError::from(ferrosa_cluster::error::ClusterErrorKind::WriteTimeout {
                consistency: "ONE".into(),
                received: 0,
                required: 1,
            })
            .into(),
            0x1100,
            "write timeout: CL=ONE, received=0, required=1",
        ),
        (
            ClusterError::from(ferrosa_cluster::error::ClusterErrorKind::ReadTimeout {
                consistency: "TWO".into(),
                received: 1,
                required: 2,
                data_present: true,
            })
            .into(),
            0x1200,
            "read timeout: CL=TWO, received=1, required=2, data_present=true",
        ),
        (
            ClusterError::Storage(StorageError::from(ferrosa_common::ErrorKind::Unavailable {
                consistency: "THREE".into(),
                required: 3,
                alive: 1,
            }))
            .into(),
            0x1000,
            "unavailable: CL=THREE, required=3, alive=1",
        ),
        (
            ClusterError::Storage(StorageError::from(ferrosa_common::ErrorKind::Overloaded {
                reason: "r".into(),
                table: "ks.t".into(),
            }))
            .into(),
            0x1001,
            "table=ks.t reason=r",
        ),
        (
            ClusterError::Internal("oops".into()).into(),
            0x0000,
            "server error: cluster error: internal: oops",
        ),
        (
            ClusterError::from(ferrosa_cluster::error::ClusterErrorKind::NotLeader {
                leader_id: Some(3),
            })
            .into(),
            0x0000,
            "server error: cluster error: not Raft leader; forward to node 3",
        ),
    ];
    for (err, code, message) in cases {
        assert_eq!(err.error_code(), code, "code of {err:?}");
        assert_eq!(err.to_string(), message, "message of {err:?}");
        assert_eq!(err.encode_body()[..4], code.to_be_bytes(), "{err:?}");
    }
}
