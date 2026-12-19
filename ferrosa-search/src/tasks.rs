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

//! A one-off submission survives the HTTP client. Its result shares the write batch.
use super::*;
use ferrosa_jobs::{Action, Status};
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) enum Caller<'a> {
    Client(&'a str),
    Tick(u64),
    Worker(&'a str, String),
}
pub(super) fn background(method: &Method, path: &str, params: &Params) -> bool {
    if method == Method::POST && path.trim_matches('/') == "_jobs/_run" {
        return true;
    }
    method == Method::POST
        && path.trim_matches('/') == "_reindex"
        && params
            .get("wait_for_completion")
            .is_some_and(|v| v == "false")
}

/// Admission precedes publication. A disconnected HTTP client cannot drop the worker.
pub(super) async fn submit(
    service: Arc<Service>,
    role: String,
    method: Method,
    uri: Uri,
    params: Params,
    body: Bytes,
) -> Reply {
    let permit = Arc::clone(&service.workers)
        .try_acquire_owned()
        .map_err(|_| error(429, "es_rejected_execution_exception", "task workers busy"))?;
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let _permit = permit;
        let reply = cluster::execute(
            &service,
            method,
            uri,
            params,
            body,
            false,
            Caller::Client(&role),
        )
        .await;
        let id = reply
            .as_ref()
            .ok()
            .and_then(|(_, v)| v["task"].as_str())
            .map(str::to_owned);
        let _ = tx.send(reply);
        if let Some(id) = id {
            // Only this typed caller can execute a stored request. No internal route is exposed.
            if let Err(e) = cluster::execute(
                &service,
                Method::POST,
                Uri::from_static("/_reindex"),
                Params::new(),
                Bytes::new(),
                false,
                Caller::Worker(&role, id),
            )
            .await
            {
                tracing::warn!(status = e.0, "task outcome requires reconciliation");
            }
        }
    });
    rx.await.map_err(internal)?
}

fn millis() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(internal)?
        .as_millis() as u64)
}
fn view(row: &V) -> V {
    let mut value = json!({"completed":row["completed"],"task":row["task"]});
    for field in ["response", "error"] {
        if let Some(v) = row.get(field) {
            value[field] = json!(v)
        }
    }
    value
}
impl Catalog {
    pub(super) fn queue_reindex(&mut self, body: V) -> Reply {
        self.reindex_targets(&body)?;
        self.queue_once("indices:data/write/reindex", body)
    }

    pub(super) fn queue_wasm(&mut self, body: V) -> Reply {
        if object(&body)?
            .keys()
            .any(|k| !matches!(k.as_str(), "wasm" | "records" | "connector"))
        {
            return Err(bad("unsupported guest option"));
        }
        if let Some(binding) = body.get("connector") {
            self.owned(&format!("c:{}", required(binding)?))?;
        }
        let bytes = required(&body["wasm"])?;
        if !bytes.starts_with("0061736d01000000")
            || bytes.len() > 32768
            || bytes.len() % 2 != 0
            || !bytes.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(bad("expected a hex-encoded core Wasm binary"));
        }
        if array(&body["records"])?.len() > 256 {
            return Err(bad("too many records"));
        }
        self.queue_once("ferrosa:jobs/wasm", body)
    }

    fn wasm_batch(&self, input: &V, executor: Option<&ferrosa_udf::UdfExecutor>) -> Reply {
        let executor =
            executor.ok_or_else(|| error(403, "security_exception", "job role revoked"))?;
        let bytes =
            hex::decode(required(&input["wasm"])?).map_err(|_| bad("invalid guest module"))?;
        let binding = if let Some(id) = input.get("connector") {
            let record = self.owned(&format!("c:{}", required(id)?))?;
            // Only public metadata from one explicitly bound, role-owned connector.
            Some(serde_json::to_vec(&json!({"id":record["id"],"name":record["name"],"index_name":record["index_name"]})).map_err(internal)?)
        } else {
            None
        };
        let payload = serde_json::to_vec(&input["records"]).map_err(internal)?;
        let output = executor
            .job_batch(&bytes, &payload, binding)
            .map_err(|_| bad("job module failed"))?;
        let records = decode(&output)?;
        if array(&records)?.len() > 256 {
            return Err(bad("too many emitted records"));
        }
        let mut result = json!({});
        result["records"] = records;
        ok(result)
    }
    fn queue_once(&mut self, action: &str, body: V) -> Reply {
        if self.visible_tasks().count() >= 256 {
            return Err(error(
                429,
                "es_rejected_execution_exception",
                "delete completed tasks first",
            ));
        }
        let node = self.services.node;
        let number = uuid::Uuid::new_v4().as_u128() as u64 & i64::MAX as u64;
        let id = format!("{node}:{number}");
        let mut row = json!({"kind":"once","completed":false,"task":{
            "node":node,"id":number,"type":"transport","action":action,
            "start_time_in_millis":millis()?,"cancellable":true,"cancelled":false,
            "status":{"state":Status::Pending}
        }});
        row["input"] = body;
        self.persist(format!("t:{id}"), row)?;
        ok(json!({"task":id}))
    }

    pub(super) fn run_once(
        &mut self,
        id: &str,
        executor: Option<&ferrosa_udf::UdfExecutor>,
    ) -> Reply {
        let key = format!("t:{id}");
        if self.owned(&key)?["completed"] != false {
            return Err(bad("task already settled"));
        }
        let mut row = self.take_service(&key)?;
        let state = Status::deserialize(&row["task"]["status"]["state"]).map_err(internal)?;
        let running = state
            .apply(Action::Claim)
            .ok_or_else(|| bad("cannot claim task"))?;
        let input = row["input"].take();
        let outcome = match row["task"]["action"].as_str() {
            Some("ferrosa:jobs/wasm") => self.wasm_batch(&input, executor),
            Some("indices:data/write/reindex") => self.reindex(&input),
            _ => Err(bad("unsupported task action")),
        };
        let action = match outcome {
            Ok((_, result)) => {
                row["response"] = result;
                Action::Complete
            }
            Err(Failure(_, e)) => {
                // Drop every staged document before persisting an operation failure.
                self.store.pending.clear();
                self.store.discard = true;
                row["error"] = *e;
                Action::Fail
            }
        };
        let terminal = running
            .apply(action)
            .ok_or_else(|| internal("invalid task outcome"))?;
        row["task"]["status"]["state"] = json!(terminal);
        row["task"]["cancellable"] = false.into();
        row["completed"] = true.into();
        row["completed_at"] = millis()?.into();
        self.persist(key, row)?;
        ok(V::Null)
    }

    pub(super) fn cat_tasks(&self) -> Reply {
        let tasks=self.visible_tasks().filter(|(_,row)|row["completed"]==false).map(|(id,row)|json!({"task_id":id,"action":row["task"]["action"],"node":row["task"]["node"],"type":"transport"})).collect();
        ok(V::Array(tasks))
    }

    pub(super) fn tasks(&mut self, m: &str, tail: &[&str], p: &Params, body: &[u8]) -> Reply {
        if !p.is_empty() || !body.is_empty() {
            return Err(bad("unsupported task options"));
        }
        match (m, tail) {
            ("GET", []) => {
                let mut nodes = json!({});
                for (id, row) in self
                    .visible_tasks()
                    .filter(|(_, row)| row["completed"] == false)
                {
                    let node = required(&row["task"]["node"])?;
                    nodes[node]["tasks"][id] = json!(row["task"]);
                }
                let mut out = json!({});
                out["nodes"] = nodes;
                ok(out)
            }
            ("GET", [id]) => ok(view(self.owned(&format!("t:{id}"))?)),
            ("DELETE", [id]) => {
                let key = format!("t:{id}");
                if self.owned(&key)?["completed"] != true {
                    return Err(bad("task still active"));
                }
                self.remove_service(&key)
            }
            ("POST", [id, "_cancel"]) => {
                let key = format!("t:{id}");
                let mut nodes = json!({});
                if self.owned(&key).is_ok_and(|r| r["completed"] == false) {
                    let mut row = self.take_service(&key)?;
                    row["completed"] = true.into();
                    row["task"]["status"]["state"] = json!(Status::Canceled);
                    row["task"]["cancelled"] = true.into();
                    row["task"]["cancellable"] = false.into();
                    row["error"] = json!({"type":"task_cancelled_exception","reason":"canceled before commit"});
                    let node = required(&row["task"]["node"])?;
                    nodes[node]["tasks"][*id] = json!(row["task"]);
                    self.persist(key, row)?;
                }
                ok(json!({"nodes":nodes,"node_failures":[]}))
            }
            _ => Err(bad("unsupported task operation")),
        }
    }
}
