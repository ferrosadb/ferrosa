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

//! Opt-in document HTTP API for a standalone Ferrosa server.
mod documents;
mod query;
mod store;

use axum::{
    body::Bytes,
    extract::{Query, State},
    http::{Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    Extension, Json, Router,
};
use ferrosa_schema::auth::role::AuthContext;
use ferrosa_storage::StorageEngine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as V};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
pub use store::register;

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
    let (code, body) =
        reply.unwrap_or_else(|Failure(code, err)| (code, json!({"status":code,"error":err})));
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

#[derive(Default, Serialize, Deserialize, Clone)]
struct Meta {
    mapping: V,
    aliases: BTreeSet<String>,
}
#[derive(Serialize, Deserialize)]
struct Doc {
    source: Option<V>,
    version: u64,
    seq: u64,
}
#[derive(Default)]
struct Index {
    meta: Meta,
    docs: BTreeMap<String, Doc>,
    next: u64,
}
struct Catalog {
    indexes: BTreeMap<String, Index>,
    store: store::Store,
}
#[derive(Clone)]
struct Service {
    catalog: Arc<tokio::sync::Mutex<Catalog>>,
    standalone: Arc<dyn Fn() -> bool + Send + Sync>,
}

/// Mount behind the graph listener's credential middleware.
pub fn router(
    engine: Arc<StorageEngine>,
    standalone: impl Fn() -> bool + Send + Sync + 'static,
) -> Result<Router> {
    let catalog = store::Store::load(engine)?;
    Ok(Router::new().fallback(handle).with_state(Service {
        catalog: Arc::new(tokio::sync::Mutex::new(catalog)),
        standalone: Arc::new(standalone),
    }))
}

async fn handle(
    State(state): State<Service>,
    Extension(auth): Extension<AuthContext>,
    method: Method,
    uri: Uri,
    Query(params): Query<Params>,
    body: Bytes,
) -> Response {
    if !auth.is_superuser || auth.must_change_password {
        return response(Err(error(
            403,
            "security_exception",
            "search requires a superuser",
        )));
    }
    let path = uri.path().to_owned();
    let mut catalog = state.catalog.lock_owned().await;
    let task = tokio::task::spawn_blocking(move || {
        if !(state.standalone)() {
            return Err(error(
                503,
                "unavailable_shards_exception",
                "search requires standalone mode",
            ));
        }
        catalog.dispatch(method.as_str(), &path, &params, &body)
    });
    response(task.await.unwrap_or_else(|e| Err(internal(e))))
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
    fn resolve(&self, name: &str) -> Result<String> {
        self.indexes
            .iter()
            .find(|(n, i)| *n == name || i.meta.aliases.contains(name))
            .map(|(n, _)| n.clone())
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
        for (key, value) in p {
            let supported = match (method, parts.last().copied(), key.as_str()) {
                (_, Some("_field_caps"), "fields") => true,
                (_, Some("_search" | "_count"), "q" | "sort" | "size" | "from") => true,
                ("GET" | "HEAD", _, "_source_includes" | "_source") => true,
                ("PUT" | "POST" | "DELETE", _, "refresh") => {
                    matches!(value.as_str(), "true" | "false" | "wait_for")
                }
                ("PUT" | "POST" | "DELETE", _, "if_seq_no" | "if_primary_term") => {
                    parts.len() == 3 && matches!(parts[1], "_doc" | "_update" | "_create")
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
            ("GET" | "HEAD", [""]) => {
                return ok(json!({"name":"ferrosa","version":{"number":env!("CARGO_PKG_VERSION")}}))
            }
            ("GET", ["_cluster", "health"]) => {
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
        let name = parts[0];
        let tail = &parts[1..];
        if method == "POST" && tail == ["_msearch"] {
            return self.multi_search(name, bytes);
        }
        let body = if bytes.is_empty() {
            json!({})
        } else {
            decode(bytes)?
        };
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
                mapping: json!({"properties":{}}),
                ..Meta::default()
            };
            if let Some(m) = body.get("mappings") {
                meta.extend(m)?;
            }
            self.save_meta(name, meta)?;
            return ok(json!({"acknowledged":true,"shards_acknowledged":true,"index":name}));
        }
        let resolved = self.resolve(name)?;
        if resolved != name && method == "DELETE" && tail.is_empty() {
            return Err(bad("cannot delete an index through an alias"));
        }
        let name = resolved;
        let name = name.as_str();
        let idx = &self.indexes[name];
        match (method, tail) {
            ("HEAD", []) => ok(json!({})),
            ("GET", []) => ok(
                json!({name:{"mappings":idx.meta.mapping,"aliases":idx.meta.aliases.iter().map(|a|(a,json!({}))).collect::<BTreeMap<_,_>>()}}),
            ),
            ("DELETE", []) => {
                let mut changes = vec![("", None)];
                changes.extend(idx.docs.keys().map(|id| (id.as_str(), None)));
                self.store.save(name, changes)?;
                self.indexes.remove(name);
                ok(json!({"acknowledged":true}))
            }
            ("GET", ["_mapping"]) => ok(json!({name:{"mappings":idx.meta.mapping}})),
            ("PUT", ["_mapping"]) => {
                let mut meta = idx.meta.clone();
                meta.extend(&body)?;
                self.save_meta(name, meta)?;
                ok(json!({"acknowledged":true}))
            }
            ("GET", ["_alias", alias]) if idx.meta.aliases.contains(*alias) => {
                ok(json!({name:{"aliases":{*alias:{}}}}))
            }
            ("PUT" | "DELETE", ["_alias", alias]) => {
                valid_name(alias)?;
                let mut meta = idx.meta.clone();
                if method == "PUT" {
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
            ("POST", ["_refresh"]) => ok(json!({"_shards":shards()})),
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
    let size = serde_json::to_vec(item).map_err(internal)?.len();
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
