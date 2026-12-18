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

//! One bounded partition so a connector and its jobs share a conditional read set.
use super::*;
use ferrosa_jobs::{Action, Status};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

pub(super) const PARTITION: &str = "_ferrosa_jobs_v1";
#[derive(Default)]
pub(super) struct Records {
    pub principal: Box<str>,
    pub node: uuid::Uuid,
    pub can_schedule: bool,
    pub(super) pipeline: Option<super::ingest::Pipeline>,
    rows: BTreeMap<String, Record>,
}

#[derive(Serialize, Deserialize)]
struct Record {
    // Ownership is private even when the public document is listed.
    owner: Box<str>,
    data: V,
}
fn missing() -> Failure {
    error(
        404,
        "resource_not_found_exception",
        "connector or sync job missing",
    )
}
fn conflict() -> Failure {
    error(
        409,
        "version_conflict_engine_exception",
        "job state conflicts with request",
    )
}
fn now() -> Result<String> {
    OffsetDateTime::now_utc().format(&Rfc3339).map_err(internal)
}
fn checked_id(id: &str) -> Result<&str> {
    if id.is_empty()
        || id.len() > 255
        || id.starts_with('_')
        || id.contains('/')
        || id.chars().any(char::is_control)
    {
        return Err(bad("invalid identifier"));
    }
    Ok(id)
}
fn allowed(body: &V, fields: &[&str]) -> Result<()> {
    if object(body)?.keys().any(|k| !fields.contains(&k.as_str())) {
        return Err(bad("unsupported field"));
    }
    Ok(())
}
fn status(data: &V) -> Result<Status> {
    Status::deserialize(&data["status"]).map_err(internal)
}
impl Catalog {
    pub(super) fn load_services(&mut self, part: ferrosa_sstable::types::Partition) -> Result<()> {
        self.store.include(part, Some(PARTITION), |_, id, bytes| {
            self.services
                .rows
                .insert(id, serde_json::from_slice(bytes).map_err(internal)?);
            Ok(())
        })
    }

    pub(super) fn persist(&mut self, key: String, data: V) -> Result<()> {
        if self.services.rows.contains_key(&key) {
            self.owned(&key)?;
        }
        let record = Record {
            owner: self.services.principal.as_ref().into(),
            data,
        };
        let bytes = serde_json::to_vec(&record).map_err(internal)?;
        if bytes.len() > 65536 {
            return Err(error(
                413,
                "content_too_long_exception",
                "record exceeds 64 KiB",
            ));
        }
        self.store.save(PARTITION, vec![(&key, Some(bytes))])?;
        self.services.rows.insert(key, record);
        Ok(())
    }
    pub(super) fn owned(&self, key: &str) -> Result<&V> {
        self.services
            .rows
            .get(key)
            .filter(|r| r.owner == self.services.principal)
            .map(|r| &r.data)
            .ok_or_else(missing)
    }
    pub(super) fn take_service(&mut self, key: &str) -> Result<V> {
        self.owned(key)?;
        self.services
            .rows
            .remove(key)
            .map(|r| r.data)
            .ok_or_else(missing)
    }
    pub(super) fn visible_tasks(&self) -> impl Iterator<Item = (&str, &V)> {
        self.services.rows.iter().filter_map(|(key, row)| {
            if row.owner != self.services.principal {
                return None;
            }
            key.strip_prefix("t:").map(|id| (id, &row.data))
        })
    }
    pub(super) fn remove_service(&mut self, key: &str) -> Reply {
        self.owned(key)?;
        self.store.save(PARTITION, vec![(key, None)])?;
        self.services.rows.remove(key);
        ok(json!({"acknowledged":true}))
    }

    fn list_services(&self, jobs: bool, p: &Params) -> Reply {
        let number = |name, default| {
            p.get(name).map_or(Ok(default), |s| {
                s.parse::<usize>().map_err(|_| bad("invalid pagination"))
            })
        };
        let from = number("from", 0)?;
        let size = number("size", 10)?;
        if size > 100
            || p.keys().any(|k| {
                !matches!(k.as_str(), "from" | "size" | "pretty")
                    && !(jobs && matches!(k.as_str(), "connector_id" | "status" | "job_type"))
            })
        {
            return Err(bad("unsupported filter or page size"));
        }
        let prefix = if jobs { "j:" } else { "c:" };
        let mut count = 0;
        let mut results = Vec::new();
        for (key, row) in &self.services.rows {
            if !key.starts_with(prefix) || row.owner != self.services.principal {
                continue;
            }
            let data = &row.data;
            if jobs
                && [
                    ("connector_id", &data["connector"]["id"]),
                    ("status", &data["status"]),
                    ("job_type", &data["job_type"]),
                ]
                .iter()
                .any(|(k, v)| p.get(*k).is_some_and(|s| v.as_str() != Some(s.as_str())))
            {
                continue;
            }
            if count >= from && results.len() < size {
                results.push(data)
            }
            count += 1;
        }
        ok(json!({"count":count,"results":results}))
    }
    pub(super) fn connector(&mut self, m: &str, path: &[&str], p: &Params, bytes: &[u8]) -> Reply {
        if m == "PUT" && matches!(path, [_, "_scheduling"]) && !self.services.can_schedule {
            return Err(error(
                403,
                "security_exception",
                "connector schedules require an authenticated login role",
            ));
        }
        if bytes.len() > 65536 {
            return Err(error(
                413,
                "content_too_long_exception",
                "connector input exceeds 64 KiB",
            ));
        }
        let (jobs, tail) = match path {
            ["_sync_job", rest @ ..] => (true, rest),
            _ => (false, path),
        };
        if matches!(m, "GET" | "DELETE") && !bytes.is_empty() {
            return Err(bad("unexpected body"));
        }
        if m == "GET" && tail.is_empty() {
            return self.list_services(jobs, p);
        }
        if p.keys().any(|k| k != "pretty") {
            return Err(bad("unsupported parameter"));
        }
        let mut body = if bytes.is_empty() {
            json!({})
        } else {
            decode(bytes)?
        };
        object(&body)?;
        if m == "POST" && tail.is_empty() && jobs {
            return self.queue_job(body);
        }
        if !jobs && matches!((m, tail), ("PUT", [_]) | ("POST", [])) {
            let id = match tail {
                [id] => checked_id(id)?.to_owned(),
                _ => uuid::Uuid::new_v4().to_string(),
            };
            let key = format!("c:{id}");
            if self.services.rows.contains_key(&key) {
                return Err(conflict());
            }
            allowed(
                &body,
                &[
                    "name",
                    "description",
                    "index_name",
                    "service_type",
                    "is_native",
                    "language",
                ],
            )?;
            for (k, v) in object(&body)? {
                if k == "is_native" {
                    if !v.is_boolean() {
                        return Err(bad("expected boolean"));
                    }
                } else if k == "index_name" {
                    valid_name(required(v)?)?
                } else {
                    required(v)?;
                }
            }
            body["id"] = V::String(id);
            body["status"] = "created".into();
            let reply = json!({"id":body["id"],"result":"created"});
            self.persist(key, body)?;
            return Ok((201, reply));
        }
        let Some((id, rest)) = tail.split_first() else {
            return Err(missing());
        };
        let key = format!("{}:{}", if jobs { "j" } else { "c" }, checked_id(id)?);
        let data = self.owned(&key).map_err(|e| {
            if !jobs && rest == ["_check_in"] {
                error(404, "document_missing_exception", "connector missing")
            } else {
                e
            }
        })?;
        match (m, rest) {
            ("GET", []) => ok(json!(data)),
            ("DELETE", []) => {
                if (jobs && !status(data)?.terminal())
                    || (!jobs
                        && self
                            .services
                            .rows
                            .iter()
                            .any(|(k, r)| k.starts_with("j:") && r.data["connector"]["id"] == *id))
                {
                    return Err(conflict());
                }
                self.store.save(PARTITION, vec![(&key, None)])?;
                self.services.rows.remove(&key);
                ok(json!({"acknowledged":true}))
            }
            ("PUT", [op]) => {
                // Request-local catalog. Failed changes never enter the coordinator batch.
                let mut record = self.services.rows.remove(&key).ok_or_else(missing)?;
                let result = update(&mut record.data, jobs, op, body);
                if let Err(e) = result {
                    self.services.rows.insert(key, record);
                    return Err(e);
                }
                self.persist(key, record.data)?;
                ok(json!({"result":"updated"}))
            }
            _ => Err(bad("unsupported connector operation")),
        }
    }

    fn queue_job(&mut self, body: V) -> Reply {
        allowed(&body, &["id", "job_type", "trigger_method"])?;
        let connector = checked_id(required(&body["id"])?)?;
        self.owned(&format!("c:{connector}"))?;
        let kind = body
            .get("job_type")
            .map(required)
            .transpose()?
            .unwrap_or("full");
        let trigger = body
            .get("trigger_method")
            .map(required)
            .transpose()?
            .unwrap_or("on_demand");
        if !matches!(kind, "full" | "incremental" | "access_control")
            || !matches!(trigger, "on_demand" | "scheduled")
        {
            return Err(bad("invalid job or trigger"));
        }
        let id = uuid::Uuid::new_v4().to_string();
        self.persist(format!("j:{id}"),json!({"id":id,"connector":{"id":connector},"job_type":kind,"trigger_method":trigger,"created_at":now()?,"status":Status::Pending}))?;
        Ok((201, json!({"id":id})))
    }
}

fn update(data: &mut V, jobs: bool, op: &str, mut body: V) -> Result<()> {
    if !jobs {
        if op == "_scheduling" {
            return schedule(data, body);
        }
        allowed(&body, &[])?;
        if op != "_check_in" {
            return Err(bad("unsupported connector operation"));
        }
        data["last_seen"] = now()?.into();
        return Ok(());
    }
    let current = status(data)?;
    let transition = |action| current.apply(action).ok_or_else(conflict);
    let time = now()?;
    let next = match op {
        "_claim" => {
            allowed(&body, &["worker_hostname"])?;
            if required(&body["worker_hostname"])?.is_empty() {
                return Err(bad("missing worker hostname"));
            }
            let next = transition(Action::Claim)?;
            data["worker_hostname"] = body["worker_hostname"].take();
            data["started_at"] = json!(time);
            next
        }
        "_cancel" => {
            allowed(&body, &[])?;
            let next = transition(Action::Cancel)?;
            data["cancelation_requested_at"] = json!(time);
            next
        }
        "_error" => {
            allowed(&body, &["error"])?;
            required(&body["error"])?;
            let next = transition(Action::Fail)?;
            data["error"] = body["error"].take();
            next
        }
        "_check_in" if matches!(current, Status::InProgress | Status::Canceling) => {
            allowed(&body, &[])?;
            current
        }
        "_stats" if current == Status::InProgress => {
            let fields = [
                "deleted_document_count",
                "indexed_document_count",
                "indexed_document_volume",
                "total_document_count",
            ];
            allowed(&body, &fields)?;
            for field in fields {
                if field == "total_document_count" && body.get(field).is_none() {
                    continue;
                }
                if !body[field].is_u64() {
                    return Err(bad("invalid counter"));
                }
            }
            for field in fields {
                if body.get(field).is_some() {
                    data[field] = body[field].take()
                }
            }
            current
        }
        "_check_in" | "_stats" => return Err(conflict()),
        _ => return Err(bad("unsupported sync job operation")),
    };
    data["status"] = json!(next);
    if next.terminal() {
        data["completed_at"] = json!(time)
    }
    data["last_seen"] = time.into();
    Ok(())
}

fn schedule(data: &mut V, mut body: V) -> Result<()> {
    allowed(&body, &["scheduling"])?;
    let settings = &mut body["scheduling"];
    if single(settings)?.0 != "full" {
        return Err(bad("only full sync schedules are supported"));
    }
    let full = &settings["full"];
    allowed(full, &["enabled", "interval"])?;
    if !full["enabled"].is_boolean()
        || ferrosa_jobs::Cron::parse(required(&full["interval"])?).is_none()
    {
        return Err(bad("expected enabled and a daily UTC minute schedule"));
    }
    if &data["scheduling"] != settings {
        data["scheduling"] = settings.take();
        data["last_scheduled_minute"] = json!(OffsetDateTime::now_utc().unix_timestamp() / 60);
    }
    Ok(())
}

impl Catalog {
    /// Advance each due cursor in the same partition write as its new job.
    /// Only the elected writer or a successful conditional commit publishes work.
    pub(super) fn tick(&mut self, minute: u64, authorized: impl Fn(&str) -> bool) -> Reply {
        let mut active = BTreeSet::new();
        for (key, entry) in &self.services.rows {
            if key.starts_with("j:") && !status(&entry.data)?.terminal() {
                active.insert(required(&entry.data["connector"]["id"])?);
            }
        }
        // Bound the number of moved rows staged per tick. Later ticks pick up the remainder.
        let mut due = Vec::new();
        for (key, entry) in &self.services.rows {
            let Some(id) = key.strip_prefix("c:") else {
                continue;
            };
            let full = &entry.data["scheduling"]["full"];
            if full["enabled"] != true || active.contains(id) || !authorized(&entry.owner) {
                continue;
            }
            let cron = ferrosa_jobs::Cron::parse(required(&full["interval"])?)
                .ok_or_else(|| internal("invalid stored schedule"))?;
            let cursor = entry.data["last_scheduled_minute"]
                .as_u64()
                .ok_or_else(|| internal("missing schedule cursor"))?;
            if let Some(nominal) = cron.due(minute, cursor) {
                due.push((key.to_owned(), nominal));
                if due.len() == 16 {
                    break;
                }
            }
        }
        let count = due.len();
        for (key, nominal) in due {
            let mut record = self.services.rows.remove(&key).ok_or_else(missing)?;
            let caller = std::mem::replace(&mut self.services.principal, record.owner);
            let request = json!({"id":record.data["id"],"trigger_method":"scheduled"});
            record.data["last_scheduled_minute"] = nominal.into();
            // Restore the owner binding before validating the new job. Both writes
            // remain private to this catalog until the tick succeeds.
            let result = self
                .persist(key, record.data)
                .and_then(|_| self.queue_job(request));
            self.services.principal = caller;
            result?;
        }
        ok(json!({"queued":count}))
    }
}
