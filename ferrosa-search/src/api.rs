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

//! HTTP route variants and catalog inspection. These handlers borrow the request snapshot.
use super::*;

pub(super) fn unregistered(method: &str, path: &str, segments: usize) -> Failure {
    let (status, reason) = if segments == 2 && method != "POST" {
        (
            405,
            format!(
                "Incorrect HTTP method for uri [{path}] and method [{method}], allowed: [POST]"
            ),
        )
    } else {
        (
            400,
            format!("no handler found for uri [{path}] and method [{method}]"),
        )
    };
    Failure(status, Box::new(V::String(reason)))
}

pub(super) fn settings(name: &str, key: &str) -> Reply {
    let mut values = json!({});
    for (field, value) in [("number_of_replicas", "0"), ("number_of_shards", "1")] {
        if key.strip_prefix("index.").unwrap_or(key) == field {
            values[field] = value.into();
        }
    }
    let mut reply = json!({});
    reply[name]["settings"]["index"] = values;
    ok(reply)
}

pub(super) fn check_settings(body: &V) -> Reply {
    let (field, value) = single(body)?;
    let (key, value) = if field == "index" {
        single(value)?
    } else {
        (field.strip_prefix("index.").unwrap_or(field), value)
    };
    if key != "number_of_replicas" || (value != 0 && value != "0") {
        return Err(bad("only zero logical replicas are supported"));
    }
    ok(json!({"acknowledged":true}))
}

impl Catalog {
    pub(super) fn cat(&self, kind: &str, target: &str) -> Reply {
        let name = self.resolve(target)?;
        let idx = &self.indexes[&name];
        let name = name.as_ref();
        let count = idx.docs.values().filter(|d| d.source.is_some()).count();
        match kind {
            "shards" => ok(
                json!([{"index":name,"shard":"0","prirep":"p","state":"STARTED","docs":count.to_string()}]),
            ),
            "count" => ok(json!([{"count":count.to_string()}])),
            "indices" => ok(
                json!([{"index":name,"status":"open","pri":"1","rep":"0","docs.count":count.to_string(),"docs.deleted":(idx.docs.len()-count).to_string()}]),
            ),
            "aliases" if idx.meta.aliases.contains(target) => ok(
                json!([{"alias":target,"index":name,"filter":"-","routing.index":"-","routing.search":"-"}]),
            ),
            _ => Err(error(
                404,
                "resource_not_found_exception",
                "unknown CAT resource",
            )),
        }
    }
}

impl Index {
    pub(super) fn field_mapping(&self, name: &str, fields: &str) -> Reply {
        let mut result = json!({});
        result[name]["mappings"] = json!({});
        for key in fields.split(',') {
            if let Some(spec) = self.meta.mapping["properties"].get(key) {
                result[name]["mappings"][key] = json!({"full_name":key,"mapping":{key:spec}});
            }
        }
        ok(result)
    }

    pub(super) fn template(&self, name: &str, body: V) -> Reply {
        let (key, value) = single(&body)?;
        if key != "source" {
            return Err(bad("expected inline source"));
        }
        let source = required(value)?;
        if source.contains("{{") {
            return Err(bad("template variables are unsupported"));
        }
        self.search(name, decode(source.as_bytes())?, &Params::default(), false)
    }
}

impl Catalog {
    pub(super) fn resolve_target(&self, kind: &str, target: &str) -> Reply {
        let name = self.resolve(target)?;
        let idx = &self.indexes[&name];
        let name = name.as_ref();
        if kind == "cluster" {
            return ok(
                json!({"(local)":{"connected":true,"matching_indices":true,"version":{"number":env!("CARGO_PKG_VERSION")}}}),
            );
        }
        if name == target {
            ok(
                json!({"indices":[{"name":name,"aliases":idx.meta.aliases,"attributes":["open"]}],"aliases":[],"data_streams":[]}),
            )
        } else {
            ok(json!({"indices":[],"aliases":[{"name":target,"indices":[name]}],"data_streams":[]}))
        }
    }
}
impl Index {
    pub(super) fn stats(&self, name: &str) -> Reply {
        let count = self
            .docs
            .values()
            .filter(|doc| doc.source.is_some())
            .count();
        let docs = json!({"count":count,"deleted":self.docs.len()-count});
        let stats = json!({"primaries":{"docs":docs},"total":{"docs":docs}});
        ok(json!({"_shards":shards(),"_all":stats,"indices":{name:stats}}))
    }
}

// Integer projections have no table source. Any other grammar must fail
// before an expression can be mistaken for a column alias.
pub(super) fn literal_projection(body: &V, esql: bool) -> Reply {
    let start = std::time::Instant::now();
    let ("query", value) = single(body)? else {
        return Err(bad("query required"));
    };
    let (verb, expressions) = required(value)?
        .trim()
        .split_once(char::is_whitespace)
        .ok_or_else(|| bad("missing expression"))?;
    if !verb.eq_ignore_ascii_case(if esql { "row" } else { "select" }) {
        return Err(bad("unsupported projection"));
    }
    let mut columns = Vec::new();
    let mut values = Vec::new();
    for expr in expressions.split(',') {
        let (name, literal) = if esql {
            expr.split_once('=')
                .ok_or_else(|| bad("expected name = integer"))?
        } else {
            let mut words = expr.split_whitespace();
            let (Some(literal), Some(keyword), Some(alias), None) =
                (words.next(), words.next(), words.next(), words.next())
            else {
                return Err(bad("expected integer AS name"));
            };
            if !keyword.eq_ignore_ascii_case("AS") {
                return Err(bad("expected AS"));
            }
            (alias, literal)
        };
        let name = name.trim();
        if name.is_empty()
            || !name.bytes().all(|c| c == b'_' || c.is_ascii_alphanumeric())
            || columns.len() >= 1024
        {
            return Err(bad("invalid column or too many projections"));
        }
        let value = literal
            .trim()
            .parse::<i64>()
            .map_err(|_| bad("expected integer"))?;
        columns.push(
            json!({"name":name,"type":if i32::try_from(value).is_ok(){"integer"}else{"long"}}),
        );
        values.push(value.into());
    }
    let mut result = if esql {
        json!({"documents_found":0,"values_loaded":0,"is_partial":false,"took":start.elapsed().as_millis()})
    } else {
        json!({})
    };
    result["columns"] = V::Array(columns);
    result[if esql { "values" } else { "rows" }] = V::Array(vec![V::Array(values)]);
    ok(result)
}

// These read only the immutable node configuration, after HTTP authorization.
// No schema transaction or catalog snapshot is needed.
pub(super) fn local(node: &ferrosa_schema::NodeConfig, route: &str) -> Option<Response> {
    let id = node.host_id;
    let addr = node.broadcast_address;
    let body=match route {
        "_cat"=>return Some("=^.=\n/_cat/aliases/{alias}\n/_cat/count/{index}\n/_cat/indices/{index}\n/_cat/health\n/_cat/nodeattrs\n/_cat/shards/{index}\n".into_response()),
        "_cat/nodeattrs"=>json!([{"node":id,"ip":addr,"attr":"rack","value":node.rack},{"node":id,"ip":addr,"attr":"data_center","value":node.data_center}]),
        "_nodes/_local/_all"|"_nodes/_local"=>{
            let mut result=json!({"_nodes":shards(),"cluster_name":node.cluster_name});
            result["nodes"][id.to_string()]=json!({"name":id,"ip":addr,"version":env!("CARGO_PKG_VERSION"),"attributes":{"rack":node.rack,"data_center":node.data_center},"transport_address":format!("{addr}:{}",node.broadcast_port)});
            result
        }
        _=>return None,
    };
    Some(Json(body).into_response())
}
