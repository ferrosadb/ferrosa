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

//! One built-in extension, owned by the database (the engine's durable root).
//! With no update or drop, the standalone DDL journal has one immutable event.
use crate::{
    catalog::{namespace_oid, synthetic_oid},
    ddl_txn::DdlStep,
    extended::Session,
    messages::BackendMessage,
    query::error_response,
    server::QueryContext,
};
use ferrosa_common::deployment_mode::DeploymentMode;
use ferrosa_schema::{registry::VectorRegistration, Schema};
use std::{
    io,
    path::{Path, PathBuf},
    sync::Arc,
};

const FILE: &str = "pg-vector-extension.json";
pub(crate) const VERSION: &str = "ferrosa-1";
pub(crate) const DUPLICATE: &str = "extension \"vector\" already exists";

fn registration(owner: String) -> VectorRegistration {
    VectorRegistration {
        oid: synthetic_oid("extension", "vector"),
        owner,
        namespace_oid: namespace_oid("public"),
        version: VERSION.into(),
    }
}

fn read(dir: &Path) -> io::Result<Option<VectorRegistration>> {
    let mut file = match std::fs::File::open(dir.join(FILE)) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    // A fixed-size metadata record. Reject overflow instead of parsing a prefix.
    let mut buf = [0u8; 4096];
    let len = io::copy(&mut file, &mut &mut buf[..])? as usize;
    let entry: VectorRegistration = serde_json::from_slice(&buf[..len])?;
    if entry.owner.is_empty() || entry != registration(entry.owner.clone()) {
        return Err(io::Error::other("invalid vector extension record"));
    }
    Ok(Some(entry))
}

fn restore(schema: &Schema, dir: &Path) -> io::Result<()> {
    if let Some(entry) = read(dir)? {
        schema
            .register_vector_extension(entry.clone(), |_| Ok(()))
            .map_err(io::Error::other)?;
        if schema.snapshot().vector_extension.as_ref() != Some(&entry) {
            return Err(io::Error::other("conflicting extension identity"));
        }
    }
    Ok(())
}

pub(crate) async fn recover(ctx: &QueryContext) -> io::Result<()> {
    let schema = ctx.schema.clone();
    let dir = ctx.engine.data_dir().to_path_buf();
    if schema.deployment_mode() != DeploymentMode::Standalone {
        return Ok(());
    }
    tokio::task::spawn_blocking(move || restore(&schema, &dir))
        .await
        .map_err(io::Error::other)?
}

pub(crate) async fn install(
    schema: Arc<Schema>,
    dir: PathBuf,
    entry: VectorRegistration,
) -> Result<bool, String> {
    tokio::task::spawn_blocking(move || {
        if entry != registration(entry.owner.clone()) {
            return Err("invalid extension identity".into());
        }
        schema.register_vector_extension(entry, |entry| {
            if !is_admin(&schema, &entry.owner) {
                return Err("extension administrator role revoked".into());
            }
            if read(&dir).map_err(|e| e.to_string())?.is_some() {
                return Err("extension journal already exists".into());
            }
            if serde_json::to_vec(entry).map_err(|e| e.to_string())?.len() > 4096 {
                return Err("extension record too large".into());
            }
            ferrosa_storage::schema_snapshot::persist_bounded_json(&dir, FILE, entry)
                .map_err(|e| e.to_string())
        })
    })
    .await
    .map_err(|e| e.to_string())?
}

fn is_admin(schema: &Schema, owner: &str) -> bool {
    schema
        .snapshot()
        .roles
        .get(owner)
        .is_some_and(|role| role.is_superuser && role.can_login)
}

fn complete(created: bool, conditional: bool) -> Vec<BackendMessage> {
    let mut msgs = Vec::new();
    if !created {
        if !conditional {
            return vec![error_response("42710", DUPLICATE)];
        }
        msgs.push(BackendMessage::NoticeResponse {
            fields: vec![
                (b'S', "NOTICE".into()),
                (b'C', "42710".into()),
                (b'M', format!("{DUPLICATE}, skipping")),
            ],
        });
    }
    msgs.push(BackendMessage::CommandComplete {
        tag: "CREATE EXTENSION".into(),
    });
    msgs
}

pub(crate) async fn execute(
    ctx: &QueryContext,
    session: &mut Session,
    conditional: bool,
) -> Vec<BackendMessage> {
    let auth = session.auth();
    if !auth.is_superuser
        || auth.must_change_password
        || auth.role.is_empty()
        || !is_admin(&ctx.schema, &auth.role)
    {
        return vec![error_response(
            "42501",
            "CREATE EXTENSION vector requires an administrator",
        )];
    }
    let Some(executor) = ctx
        .ddl
        .as_ref()
        .filter(|_| ctx.schema.deployment_mode() == DeploymentMode::Standalone)
    else {
        return vec![error_response(
            "0A000",
            "extension registration requires standalone DDL",
        )];
    };
    let entry = registration(auth.role.clone());
    let snap = ctx.schema.snapshot();
    if !snap.keyspaces.contains_key("public") {
        return vec![error_response("3F000", "schema public does not exist")];
    }
    if snap.vector_extension.is_some() {
        return complete(false, conditional);
    }
    let result = if session.in_txn() {
        let batch = session.txn_writes_mut().ddl_batch_mut();
        if batch.view(&ctx.schema).vector_extension.is_some() {
            return complete(false, conditional);
        }
        batch
            .push(&ctx.schema, DdlStep::RegisterVector { entry, conditional })
            .map(|_| true)
    } else {
        executor.register_vector(entry).await
    };
    match result {
        Ok(created) => complete(created, conditional),
        Err(e) => vec![error_response("58000", &e)],
    }
}
