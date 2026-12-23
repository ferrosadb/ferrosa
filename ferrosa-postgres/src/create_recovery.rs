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

//! Private CREATE recovery on the current Raft leader. The timeout only
//! schedules a conditional action. Raft serializes it against the writer.
use crate::{ddl::DdlExecutor, server::QueryContext};
use base64::{engine::general_purpose::STANDARD_NO_PAD as B64, Engine};
use ferrosa_cluster::ddl_path::{CreatePhase, PRIVATE_CREATE};
use ferrosa_schema::TableMetadata;
use ferrosa_storage::accord::{transaction_committer::PrivateCreateJournal, TransactionCommitter};
use std::{
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

pub(crate) struct Journal {
    pub ddl: Arc<dyn DdlExecutor>,
    pub table: Arc<TableMetadata>,
    pub committer: Arc<dyn TransactionCommitter>,
}

#[async_trait::async_trait]
impl PrivateCreateJournal for Journal {
    async fn bind(&self, id: &[u8]) -> Result<(), String> {
        self.ddl
            .transactional_create(
                &self.table,
                CreatePhase::Record(format!("bound:{}", B64.encode(id))),
            )
            .await
    }
    async fn seal(&self, id: &[u8], writes: &[u8]) -> Result<(), String> {
        let record = format!("sealed:{}:{}", B64.encode(id), B64.encode(writes));
        self.ddl
            .transactional_create(&self.table, CreatePhase::Record(record))
            .await?;
        checkpoint("decided").await;
        self.committer
            .recover_private_create(id, Some(writes), Some(self))
            .await
    }
    async fn checkpoint(&self, point: &str) {
        checkpoint(point).await;
    }
}

pub(crate) async fn checkpoint(_point: &str) {
    #[cfg(feature = "pg-recovery-test")]
    if let Some(dir) = std::env::var_os("FERROSA_CREATE_FAULT_DIR") {
        let dir = std::path::PathBuf::from(dir);
        if std::fs::read_to_string(dir.join("arm")).ok().as_deref() == Some(_point) {
            std::fs::write(dir.join("paused"), _point).unwrap();
            std::future::pending::<()>().await;
        }
    }
}

async fn finish(
    ctx: &QueryContext,
    ddl: &dyn DdlExecutor,
    reserved: &TableMetadata,
) -> Result<(), String> {
    let mut table = reserved.clone();
    let phase = table
        .extensions
        .remove(PRIVATE_CREATE)
        .ok_or("missing phase")?;
    let record = |tag| ddl.transactional_create(&table, CreatePhase::Record(tag));
    let committer = ctx.accord.committer().ok_or("Accord not ready")?;
    let action = if let Some(pair) = phase.strip_prefix("sealed:") {
        let (identity, data) = pair.split_once(':').ok_or("missing replay record")?;
        let id = B64.decode(identity).map_err(|e| e.to_string())?;
        let frozen = B64.decode(data).map_err(|e| e.to_string())?;
        // Reconfirm the exact UUID and decision on all members first.
        record(phase).await?;
        committer
            .recover_private_create(&id, Some(&frozen), None)
            .await?;
        CreatePhase::Publish
    } else if let Some(binding) = phase
        .strip_prefix("bound:")
        .or_else(|| phase.strip_prefix("cancel:"))
    {
        let id = B64.decode(binding).map_err(|e| e.to_string())?;
        record(format!("cancel:{binding}")).await?;
        committer.recover_private_create(&id, None, None).await?;
        CreatePhase::Abort
    } else {
        match phase.as_str() {
            "open" => CreatePhase::Abort,
            "empty" => CreatePhase::Publish,
            _ => return Err("unrecognized or pre-recovery reservation retained".into()),
        }
    };
    ddl.transactional_create(&table, action).await
}

pub(crate) fn start(weak: Weak<QueryContext>) {
    tokio::spawn(async move {
        let mut since = std::collections::HashMap::new();
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let Some(ctx) = weak.upgrade() else {
                break;
            };
            let pending = ctx.schema.private_creates();
            since.retain(|id, _| pending.contains_key(id));
            let Some(ddl) = ctx.ddl.as_deref().filter(|d| d.recovery_leader()) else {
                continue;
            };
            for (id, (_, table)) in pending.iter() {
                let start = since.entry(*id).or_insert_with(Instant::now);
                let grace = if cfg!(feature = "pg-recovery-test")
                    && std::env::var_os("FERROSA_CREATE_FAULT_DIR").is_some()
                {
                    4
                } else {
                    60
                };
                if start.elapsed() < Duration::from_secs(grace) {
                    continue;
                }
                if !ddl.recovery_leader() {
                    break;
                }
                match tokio::time::timeout(Duration::from_secs(30), finish(&ctx, ddl, table)).await
                {
                    Ok(Ok(())) => {
                        since.remove(id);
                        tracing::info!(%id,"resolved transactional CREATE");
                    }
                    other => tracing::warn!(%id,?other,"private CREATE remains fenced"),
                }
            }
        }
    });
}
