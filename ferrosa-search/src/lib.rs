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

//! Opt-in document HTTP API on the live Ferrosa deployment.
mod aggregation;
mod api;
mod cluster;
mod connectors;
mod discovery;
mod documents;
mod ingest;
mod multidc;
mod pit;
mod query;
mod scan;
mod store;
mod tasks;
mod usage;
mod validation;

use axum::{
    body::Bytes,
    extract::{Query, State},
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    Extension, Json, Router,
};
use ferrosa_schema::auth::role::AuthContext;
use ferrosa_session::SessionCore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as V};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

type Params = BTreeMap<String, String>;
type Result<T> = std::result::Result<T, Failure>;
type Reply = Result<(u16, V)>;
#[derive(Debug)]
pub struct Failure(u16, Box<V>);
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.0, self.1)
    }
}
impl std::error::Error for Failure {}
fn error(code: u16, kind: &str, reason: &str) -> Failure {
    Failure(code, Box::new(json!({"type":kind,"reason":reason})))
}
fn bad(reason: &str) -> Failure {
    error(400, "illegal_argument_exception", reason)
}
fn parse(reason: &str) -> Failure {
    error(400, "parsing_exception", reason)
}
fn internal(e: impl std::fmt::Display) -> Failure {
    tracing::error!(error=%e,"search request failed");
    error(500, "internal_server_error", "search operation failed")
}
fn response(reply: Reply) -> Response {
    let (code, body) = reply.unwrap_or_else(|Failure(code, err)| {
        let mut body = json!({});
        if !err.is_string() || code == 405 {
            body["status"] = code.into();
        }
        body["error"] = *err;
        (code, body)
    });
    if body.is_null() && code == 404 {
        return StatusCode::NOT_FOUND.into_response();
    }
    (
        StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        Json(body),
    )
        .into_response()
}
fn shards() -> V {
    json!({"total":1,"successful":1,"failed":0})
}
fn ok(body: V) -> Reply {
    Ok((200, body))
}
fn required(v: &V) -> Result<&str> {
    v.as_str().ok_or_else(|| parse("expected string"))
}
fn object(v: &V) -> Result<&serde_json::Map<String, V>> {
    v.as_object().ok_or_else(|| parse("expected object"))
}
fn array(v: &V) -> Result<&Vec<V>> {
    v.as_array().ok_or_else(|| parse("expected array"))
}
fn single(v: &V) -> Result<(&str, &V)> {
    let map = object(v)?;
    if map.len() != 1 {
        return Err(parse("expected a single field"));
    }
    map.iter()
        .next()
        .map(|(k, v)| (k.as_str(), v))
        .ok_or_else(|| parse("missing field"))
}
fn decode(data: &[u8]) -> Result<V> {
    serde_json::from_slice(data).map_err(|_| parse("invalid JSON"))
}

#[derive(Default, Serialize, Deserialize)]
struct Meta {
    mapping: V,
    aliases: BTreeSet<String>,
    // Older records derive their first checkpoint from the persisted rows.
    #[serde(default)]
    sequence: Option<u64>,
    #[serde(default)]
    bucket: Option<String>,
}
#[derive(Serialize, Deserialize)]
struct Doc<T = V> {
    source: Option<T>,
    version: u64,
    seq: u64,
}
#[derive(Default, Serialize, Deserialize)]
struct Index {
    meta: Meta,
    docs: BTreeMap<String, Doc>,
    #[serde(skip)]
    reader: Option<Arc<scan::Reader>>,
    #[serde(skip)]
    dirty: bool,
}
struct Catalog {
    services: connectors::Records,
    indexes: BTreeMap<Arc<str>, Index>,
    store: store::Store,
}
#[derive(Clone)]
struct Service {
    // One counter set per listener, shared by every handler.
    usage: Arc<usage::Usage>,
    // All requests on this listener share one bounded lease budget.
    leases: Arc<pit::Registry>,
    authenticated: bool,
    workers: Arc<tokio::sync::Semaphore>,
    core: Arc<SessionCore>,
    serial: Arc<tokio::sync::Mutex<()>>,
}

/// Mount behind the graph listener's credential middleware.
pub fn router(core: Arc<SessionCore>) -> Router {
    router_with_auth(core, false)
}

/// Enable guest jobs only when the enclosing listener authenticates every request.
pub fn router_with_auth(core: Arc<SessionCore>, authenticated: bool) -> Router {
    // A weak reference lets the timer stop when the listener is dropped.
    let state = Arc::new(Service {
        core,
        authenticated,
        // Four slots cap guest stores and in-flight catalog work per listener.
        workers: Arc::new(tokio::sync::Semaphore::new(4)),
        serial: Default::default(),
        leases: Default::default(),
        usage: Default::default(),
    });
    if authenticated && !state.core.auth_warn {
        cluster::start_clock(Arc::downgrade(&state));
    }
    Router::new().fallback(handle).with_state(state)
}

// Reject maintenance before schema creation or a partition read. Split first
// so a document ID containing an encoded slash cannot become a route.
fn preflight(auth: &AuthContext, path: &str) -> Result<()> {
    if !auth.is_superuser || auth.must_change_password {
        return Err(error(
            403,
            "security_exception",
            "search requires a superuser",
        ));
    }
    let mut parts = path.trim_matches('/').split('/');
    let first = parts.next().unwrap_or_default();
    let second = parts.next();
    if parts.next().is_some() {
        return Ok(());
    }
    let op = percent_encoding::percent_decode_str(second.unwrap_or(first))
        .decode_utf8()
        .map_err(|_| bad("invalid path"))?;
    match op.as_ref() {
        "_flush" | "_forcemerge" => Err(error(
            404,
            "resource_not_found_exception",
            "unsupported maintenance operation",
        )),
        "_refresh" | "_pit" | "_search_shards" if second.is_some() => valid_name(
            &percent_encoding::percent_decode_str(first)
                .decode_utf8()
                .map_err(|_| bad("invalid index"))?,
        ),
        "_refresh" => Err(bad("refresh requires a single index")),
        _ => Ok(()),
    }
}

async fn handle(
    State(state): State<Arc<Service>>,
    Extension(auth): Extension<AuthContext>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    Query(params): Query<Params>,
    body: Bytes,
) -> Response {
    if let Err(denied) = preflight(&auth, uri.path()) {
        tracing::warn!(status = denied.0, "search request denied before storage");
        return response(Err(denied));
    }
    state.usage.record(&method, uri.path());
    let pair_one = match headers.get("x-ferrosa-consistency") {
        None => false,
        Some(value) if value.as_bytes().eq_ignore_ascii_case(b"one") => true,
        _ => return response(Err(bad("only ONE is supported as a pair override"))),
    };
    if method == Method::GET
        && !pair_one
        && body.is_empty()
        && params
            .iter()
            .all(|(key, value)| key == "format" && value == "json")
    {
        if let Some(reply) = state
            .usage
            .local(&state.core.node_config, uri.path().trim_matches('/'))
        {
            return response(reply);
        }
        if let Some(reply) = api::local(&state.core.node_config, uri.path().trim_matches('/')) {
            return reply;
        }
    }
    if tasks::background(&method, uri.path(), &params) {
        if uri.path().trim_matches('/') == "_jobs/_run"
            && (!state.authenticated || state.core.auth_warn)
        {
            return response(Err(error(
                403,
                "security_exception",
                "guest jobs require enforced authentication",
            )));
        }
        if pair_one {
            return response(Err(bad("background tasks require normal consistency")));
        }
        return response(tasks::submit(state, auth.role, method, uri, params, body).await);
    }
    response(
        cluster::execute(
            &state,
            method,
            uri,
            params,
            body,
            pair_one,
            tasks::Caller::Client(&auth.role),
        )
        .await,
    )
}

fn valid_name(name: &str) -> Result<()> {
    if name.len() > 255
        || name.is_empty()
        || name.starts_with(['_', '-', '+'])
        || matches!(name, "." | "..")
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b))
    {
        return Err(error(
            400,
            "invalid_index_name_exception",
            "invalid index name",
        ));
    }
    Ok(())
}

impl Catalog {
    fn resolve(&self, name: &str) -> Result<Arc<str>> {
        self.indexes
            .iter()
            .find(|(n, i)| n.as_ref() == name || i.meta.aliases.contains(name))
            .map(|(n, _)| Arc::clone(n))
            .ok_or_else(|| error(404, "index_not_found_exception", "no such index"))
    }

    fn save_meta(&mut self, name: &str, meta: Meta) -> Result<()> {
        self.store.save(
            name,
            vec![("", Some(serde_json::to_vec(&meta).map_err(internal)?))],
        )?;
        self.indexes.entry(name.into()).or_default().meta = meta;
        Ok(())
    }

    fn dispatch(&mut self, method: &str, path: &str, p: &Params, bytes: &[u8]) -> Reply {
        // Split before decoding so an escaped slash belongs to the document ID.
        let decoded = path
            .trim_matches('/')
            .split('/')
            .map(|part| {
                percent_encoding::percent_decode_str(part)
                    .decode_utf8()
                    .map_err(|_| bad("invalid UTF-8 in path"))
            })
            .collect::<Result<Vec<_>>>()?;
        let parts: Vec<&str> = decoded.iter().map(|p| p.as_ref()).collect();
        if matches!(
            parts.as_slice(),
            ["_security" | "_ml" | "_ssl", ..] | ["_cat", "ml", ..]
        ) {
            return Err(api::unregistered(method, path, parts.len()));
        }
        validation::validate(method, &parts, bytes.is_empty(), p)?;
        if method == "POST" && path.trim_matches('/') == "_jobs/_run" {
            if !p.is_empty() || bytes.len() > 49152 {
                return Err(bad("unexpected parameters or oversized job"));
            }
            return self.queue_wasm(decode(bytes)?);
        }
        if let ["_tasks", tail @ ..] = parts.as_slice() {
            return self.tasks(method, tail, p, bytes);
        }
        if parts == ["_cat", "tasks"]
            && method == "GET"
            && bytes.is_empty()
            && p.len() == 1
            && p.get("format").is_some_and(|s| s == "json")
        {
            return self.cat_tasks();
        }
        if let ["_connector", tail @ ..] = parts.as_slice() {
            return self.connector(method, tail, p, bytes);
        }
        if let ["_ingest", tail @ ..] = parts.as_slice() {
            if !p.is_empty() {
                return Err(bad("unsupported ingest option"));
            }
            return self.ingest(method, tail, bytes);
        }
        self.services.pipeline = None;
        for (key, value) in p {
            let supported = match (method, parts.last().copied(), key.as_str()) {
                ("GET", _, "format") if parts[0] == "_cat" => value == "json",
                (_, Some("_field_caps"), "fields") => true,
                (_, Some("_search" | "_count"), "q" | "sort" | "size" | "from") => true,
                ("GET" | "HEAD", _, "_source_includes" | "_source") => true,
                ("PUT" | "POST" | "DELETE", _, "refresh") => {
                    matches!(value.as_str(), "true" | "false" | "wait_for")
                }
                ("PUT" | "POST" | "DELETE", _, "if_seq_no" | "if_primary_term") => {
                    parts.len() == 3 && matches!(parts[1], "_doc" | "_update" | "_create")
                }
                ("POST" | "PUT", _, "pipeline")
                    if matches!(
                        parts.as_slice(),
                        [_, "_doc" | "_create", _] | [_, "_doc"] | ["_bulk"] | [_, "_bulk"]
                    ) =>
                {
                    self.services.pipeline = Some(self.pipeline(value)?);
                    true
                }
                ("POST", _, "wait_for_completion") if path.trim_matches('/') == "_reindex" => {
                    matches!(value.as_str(), "true" | "false")
                }
                (_, _, "pretty") => true,
                _ => false,
            };
            if !supported {
                return Err(bad("unsupported query parameter"));
            }
        }
        let parts = parts.as_slice();
        match (method, parts) {
            ("GET", ["_cat", "allocation", "_local"]) if p.contains_key("format") => {
                return ok(json!([{"shards":self.indexes.len().to_string()}]))
            }
            ("GET", ["_cat", kind, target])
                if p.contains_key("format")
                    && matches!(*kind, "aliases" | "count" | "indices" | "shards") =>
            {
                return self.cat(kind, target)
            }
            ("GET" | "HEAD", [""]) => {
                return ok(
                    json!({"name":"ferrosa","cluster_name":"ferrosa","cluster_uuid":"_na_","tagline":"Ferrosa","version":{"number":env!("CARGO_PKG_VERSION")}}),
                )
            }
            ("GET", ["_resolve", kind @ ("index" | "cluster"), target]) => {
                return self.resolve_target(kind, target)
            }
            ("GET" | "POST", [kind @ ("_sql" | "_query")]) => {
                return api::literal_projection(&decode(bytes)?, *kind == "_query")
            }
            ("GET", ["_cluster", "health", target]) => {
                self.resolve(target)?;
                return ok(
                    json!({"cluster_name":"ferrosa","status":"green","timed_out":false,"number_of_nodes":1,"number_of_data_nodes":1,"active_primary_shards":1,"active_shards":1,"active_shards_percent_as_number":100.0,"relocating_shards":0,"initializing_shards":0,"unassigned_shards":0,"unassigned_primary_shards":0,"delayed_unassigned_shards":0,"number_of_pending_tasks":0,"number_of_in_flight_fetch":0,"task_max_waiting_in_queue_millis":0}),
                );
            }
            ("GET", ["_cluster", "health"] | ["_cat", "health"]) => {
                return ok(
                    json!({"cluster_name":"ferrosa","status":"green","timed_out":false,"number_of_nodes":1,"number_of_data_nodes":1,"active_primary_shards":self.indexes.len(),"active_shards":self.indexes.len()}),
                )
            }
            ("POST" | "PUT", [prefix @ .., "_bulk"]) if prefix.len() <= 1 => {
                return self.bulk(prefix.first().copied(), p, bytes)
            }
            ("POST" | "GET", [prefix @ .., "_mget"]) if prefix.len() <= 1 => {
                return self.mget(prefix.first().copied(), &decode(bytes)?)
            }
            _ => {}
        }
        if let Some(reply) = self.reserved(method, parts) {
            return reply;
        }
        let name = parts[0];
        let tail = &parts[1..];
        if method == "POST" && tail == ["_msearch"] {
            return self.multi_search(name, bytes);
        }
        let mut body = if bytes.is_empty() {
            json!({})
        } else {
            decode(bytes)?
        };
        if method == "POST" && parts == ["_reindex"] {
            if tasks::background(&Method::POST, path, p) {
                return self.queue_reindex(body);
            }
            return self.reindex(&body);
        }
        if method == "PUT" && tail.is_empty() {
            valid_name(name)?;
            if self.resolve(name).is_ok() {
                return Err(error(
                    400,
                    "resource_already_exists_exception",
                    "index already exists",
                ));
            }
            if object(&body)?
                .keys()
                .any(|k| !matches!(k.as_str(), "mappings" | "settings"))
            {
                return Err(bad("unknown create index option"));
            }
            if let Some(settings) = body.get("settings") {
                if object(settings)?
                    .keys()
                    .any(|k| !matches!(k.as_str(), "number_of_shards" | "number_of_replicas"))
                {
                    return Err(bad("unsupported index setting"));
                }
            }
            let settings = &body["settings"];
            if settings.get("number_of_shards").is_some_and(|x| x != 1)
                || settings.get("number_of_replicas").is_some_and(|x| x != 0)
            {
                return Err(bad("only one shard and zero replicas are supported"));
            }
            let mut meta = Meta {
                sequence: Some(0),
                bucket: self.store.writer.as_ref().map(|_| store::generation()),
                mapping: json!({"properties":{}}),
                ..Meta::default()
            };
            if let Some(m) = body.get_mut("mappings") {
                meta.extend(m.take())?;
            }
            self.save_meta(name, meta)?;
            return ok(json!({"acknowledged":true,"shards_acknowledged":true,"index":name}));
        }
        let resolved = self.resolve(name)?;
        if resolved.as_ref() != name && method == "DELETE" && tail.is_empty() {
            return Err(bad("cannot delete an index through an alias"));
        }
        let name = resolved.as_ref();
        let idx = &self.indexes[name];
        match (method, tail) {
            ("POST", ["_delete_by_query" | "_update_by_query"]) => {
                self.mutate_matching(name, &body, tail[0] == "_delete_by_query")
            }
            ("POST", ["_async_search"]) => idx.completed_search(name, body),
            ("POST" | "GET", ["_terms_enum"]) => idx.terms(&body),
            ("POST" | "GET", ["_termvectors", id]) if object(&body)?.is_empty() => {
                idx.vectors(name, id)
            }
            ("POST" | "GET", ["_mtermvectors"]) => idx.multi_vectors(name, &body),
            ("GET" | "POST", ["_mvt", field, _, _, _])
                if !matches!(
                    idx.meta.mapping["properties"][*field]["type"].as_str(),
                    Some("geo_point" | "geo_shape")
                ) =>
            {
                Err(error(
                    400,
                    "search_phase_execution_exception",
                    "tile field must be geographic",
                ))
            }
            ("POST", ["_fleet", "_fleet_search"]) => idx.search(name, body, p, false),
            ("GET", ["_fleet", "global_checkpoints"]) => {
                ok(json!({"global_checkpoints":[idx.checkpoint()? as i128-1],"timed_out":false}))
            }
            ("GET", ["_stats", "_all"] | ["_stats"]) => idx.stats(name),
            ("POST", ["_rollup_search"]) => {
                if body.get("size").is_some_and(|n| n != 0) {
                    return Err(bad("rollup search requires size zero"));
                }
                object(&body)?;
                idx.search(name, body, p, false)
            }
            ("GET", ["_ilm" | "_lifecycle", "explain"]) => {
                ok(json!({"indices":{name:{"index":name,"managed":false}}}))
            }
            ("POST", ["_open"]) if object(&body)?.is_empty() => {
                ok(json!({"acknowledged":true,"shards_acknowledged":true}))
            }
            ("HEAD", []) => ok(json!({})),
            ("GET", []) => ok(
                json!({name:{"mappings":idx.meta.mapping,"aliases":idx.meta.aliases.iter().map(|a|(a,json!({}))).collect::<BTreeMap<_,_>>()}}),
            ),
            ("DELETE", []) => {
                if let Some(source) = &idx.reader {
                    self.store.retired = Some(store::Retired {
                        name: Arc::clone(&resolved),
                        bucket: idx.meta.bucket.as_deref().unwrap_or(name).to_owned(),
                        source: Arc::clone(source),
                    });
                }
                self.store.save(name, vec![("", None)])?;
                self.indexes.remove(name);
                ok(json!({"acknowledged":true}))
            }
            ("GET", ["_mapping"]) => ok(json!({name:{"mappings":idx.meta.mapping}})),
            ("GET", ["_mapping", "field", field]) => idx.field_mapping(name, field),
            ("GET", ["_settings", key]) => api::settings(name, key),
            ("PUT", ["_settings"]) => api::check_settings(&body),
            ("POST" | "PUT", ["_mapping"]) => {
                let mut meta =
                    std::mem::take(&mut self.indexes.get_mut(name).expect("resolved index").meta);
                meta.extend(body)?;
                self.save_meta(name, meta)?;
                ok(json!({"acknowledged":true}))
            }
            ("GET" | "HEAD", ["_alias" | "_aliases", alias])
                if idx.meta.aliases.contains(*alias) =>
            {
                ok(json!({name:{"aliases":{*alias:{}}}}))
            }
            ("POST" | "PUT" | "DELETE", ["_alias" | "_aliases", alias]) => {
                valid_name(alias)?;
                let mut meta =
                    std::mem::take(&mut self.indexes.get_mut(name).expect("resolved index").meta);
                if method != "DELETE" {
                    if !object(&body)?.is_empty() || self.resolve(alias).is_ok() {
                        return Err(bad("alias already exists or unsupported options"));
                    }
                    meta.aliases.insert((*alias).into());
                } else if !meta.aliases.remove(*alias) {
                    return Err(error(404, "aliases_not_found_exception", "alias missing"));
                }
                self.save_meta(name, meta)?;
                ok(json!({"acknowledged":true,"errors":false}))
            }
            ("GET" | "POST", ["_field_caps"]) => {
                let mut fields = json!({});
                for f in p
                    .get("fields")
                    .ok_or_else(|| bad("missing fields"))?
                    .split(',')
                {
                    if let Some(t) = idx.meta.mapping["properties"][f]["type"].as_str() {
                        fields[f] = json!({t:{"type":t,"metadata_field":false,"searchable":true,"aggregatable":t!="text"}});
                    }
                }
                ok(json!({"fields":fields,"indices":[name]}))
            }
            ("POST" | "GET", ["_analyze"]) => query::analyze(&body),
            ("POST" | "GET", ["_explain", id]) => idx.explain(name, id, &body["query"]),
            ("POST" | "GET", ["_search", "template"]) => idx.template(name, body),
            ("GET" | "POST", ["_refresh"]) => ok(json!({"_shards":shards()})),
            ("GET" | "POST", ["_search" | "_count"]) => {
                idx.search(name, body, p, tail[0] == "_count")
            }
            ("GET" | "POST", ["_validate", "query"]) => {
                idx.validate(&body["query"])?;
                ok(json!({"valid":true,"_shards":shards()}))
            }
            ("GET" | "HEAD", ["_doc" | "_source", id]) => {
                idx.get(name, id, p, tail[0] == "_source")
            }
            ("POST", ["_doc"]) => self.write(
                name,
                &uuid::Uuid::new_v4().simple().to_string(),
                "create",
                body,
                p,
            ),
            ("PUT" | "POST", ["_doc" | "_create", id]) => self.write(
                name,
                id,
                if tail[0] == "_create" {
                    "create"
                } else {
                    "index"
                },
                body,
                p,
            ),
            ("POST", ["_update", id]) => self.write(name, id, "update", body, p),
            ("DELETE", ["_doc", id]) => self.write(name, id, "delete", body, p),
            _ => Err(error(
                404,
                "resource_not_found_exception",
                "unknown search route",
            )),
        }
    }
}

// Repeated IDs in _mget and repeated searches can amplify a small request.
const REPLY_LIMIT: usize = 16 * 1024 * 1024;
fn charge(remaining: &mut usize, item: &V) -> Result<()> {
    // Count the serializer's actual byte stream without building a second reply.
    struct Counter(usize);
    impl std::io::Write for Counter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Counter(0);
    serde_json::to_writer(&mut count, item).map_err(internal)?;
    let size = count.0;
    *remaining = remaining.checked_sub(size).ok_or_else(|| {
        error(
            413,
            "content_too_long_exception",
            "response too large; request fewer documents",
        )
    })?;
    Ok(())
}

#[cfg(test)]
mod tests;
