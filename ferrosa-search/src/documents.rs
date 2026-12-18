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

use super::*;
use std::time::Instant;

impl Meta {
    pub fn extend(&mut self, update: &V) -> Result<()> {
        for key in object(update)?.keys() {
            if !matches!(key.as_str(), "properties" | "dynamic") {
                return Err(bad("unsupported mapping option"));
            }
        }
        if let Some(dynamic) = update.get("dynamic") {
            if !dynamic.is_boolean() && dynamic != "strict" {
                return Err(bad("unsupported dynamic mode"));
            }
            self.mapping["dynamic"] = dynamic.clone();
        }
        if let Some(props) = update.get("properties") {
            for (field, spec) in object(props)? {
                let kind = required(&spec["type"])?;
                if field.is_empty()
                    || object(spec)?.len() != 1
                    || !matches!(
                        kind,
                        "text"
                            | "keyword"
                            | "integer"
                            | "long"
                            | "boolean"
                            | "date"
                            | "float"
                            | "double"
                    )
                {
                    return Err(bad("unsupported field mapping"));
                }
                let old = &self.mapping["properties"][field];
                if !old.is_null() && old != spec {
                    return Err(bad("field type cannot change"));
                }
                self.mapping["properties"][field] = spec.clone();
            }
        }
        Ok(())
    }

    fn check(&mut self, source: &V) -> Result<()> {
        for (field, value) in object(source)? {
            if value.is_null() {
                continue;
            }
            let mapped = self.mapping["properties"][field]["type"].as_str();
            if mapped.is_none() {
                if self.mapping["dynamic"] == "strict" {
                    return Err(error(
                        400,
                        "strict_dynamic_mapping_exception",
                        "unknown field in strict mapping",
                    ));
                }
                if self.mapping["dynamic"] == false {
                    continue;
                }
                let kind = match value {
                    V::Bool(_) => "boolean",
                    V::String(_) => "text",
                    V::Number(n) if n.is_i64() => "long",
                    V::Number(_) => "double",
                    _ => return Err(bad("nested documents are unsupported")),
                };
                self.mapping["properties"][field] = json!({"type":kind});
            } else {
                let valid = match mapped {
                    Some("boolean") => value.is_boolean(),
                    Some("integer") => value.as_i64().is_some_and(|n| i32::try_from(n).is_ok()),
                    Some("long") => value.is_i64(),
                    Some("float" | "double") => value.is_number(),
                    _ => value.is_string(),
                };
                if !valid {
                    return Err(error(
                        400,
                        "document_parsing_exception",
                        "field type mismatch",
                    ));
                }
            }
        }
        Ok(())
    }
}

pub fn project(source: &V, fields: &V) -> Result<V> {
    let Some(fields) = fields.as_array() else {
        if !fields.is_null() && !fields.is_boolean() {
            return Err(bad("unsupported source filter"));
        }
        return Ok(source.clone());
    };
    let mut result = json!({});
    for field in fields {
        let name = required(field)?;
        if let Some(value) = source.get(name) {
            result[name] = value.clone()
        }
    }
    Ok(result)
}

impl Index {
    pub fn get(&self, name: &str, id: &str, p: &Params, source_only: bool) -> Reply {
        let Some(doc) = self.docs.get(id).filter(|d| d.source.is_some()) else {
            return Ok((404, json!({"_index":name,"_id":id,"found":false})));
        };
        let fields = p
            .get("_source_includes")
            .map(|s| json!(s.split(',').collect::<Vec<_>>()))
            .unwrap_or_default();
        let source = project(
            doc.source
                .as_ref()
                .ok_or_else(|| internal("missing source"))?,
            &fields,
        )?;
        if source_only {
            return ok(source);
        }
        let mut out = json!({"_index":name,"_id":id,"found":true,"_version":doc.version,"_seq_no":doc.seq,"_primary_term":1});
        if !p.get("_source").is_some_and(|v| v == "false") {
            out["_source"] = source
        }
        ok(out)
    }
}

impl Catalog {
    pub fn write(&mut self, name: &str, id: &str, action: &str, body: V, p: &Params) -> Reply {
        if id.is_empty() || id.len() > 512 {
            return Err(bad("invalid document id"));
        }
        let idx = self
            .indexes
            .get_mut(name)
            .ok_or_else(|| bad("index missing"))?;
        let old = idx.docs.get(id);
        let live = old.and_then(|d| d.source.as_ref());
        let conflict = || {
            error(
                409,
                "version_conflict_engine_exception",
                "document version conflict",
            )
        };
        if action == "create" && live.is_some() {
            return Err(conflict());
        }
        match (p.get("if_seq_no"), p.get("if_primary_term")) {
            (None, None) => {}
            (Some(seq), Some(term)) => {
                let seq = seq
                    .parse::<u64>()
                    .map_err(|_| bad("invalid sequence number"))?;
                if term != "1" || live.is_none() || old.map(|d| d.seq) != Some(seq) {
                    return Err(conflict());
                }
            }
            _ => return Err(bad("supply both sequence number and primary term")),
        }
        let mut result = if live.is_none() { "created" } else { "updated" };
        let source = match action {
            "create" | "index" => Some(body),
            "delete" => {
                result = if live.is_some() {
                    "deleted"
                } else {
                    "not_found"
                };
                None
            }
            "update" => {
                if object(&body)?.keys().any(|k| {
                    !matches!(
                        k.as_str(),
                        "doc" | "upsert" | "doc_as_upsert" | "detect_noop"
                    )
                }) {
                    return Err(bad("unsupported update option"));
                }
                let patch = object(&body["doc"])?;
                if let Some(current) = live {
                    let mut data = object(current)?.clone();
                    data.extend(patch.clone());
                    let updated = V::Object(data);
                    if body["detect_noop"] != false && *current == updated {
                        result = "noop"
                    }
                    Some(updated)
                } else if let Some(upsert) = body.get("upsert") {
                    Some(upsert.clone())
                } else if body["doc_as_upsert"] == true {
                    Some(body["doc"].clone())
                } else {
                    return Err(error(404, "document_missing_exception", "document missing"));
                }
            }
            _ => return Err(bad("unknown write action")),
        };
        let noop = result == "noop";
        let version = old.map_or(0, |d| d.version) + u64::from(!noop);
        let seq = if noop {
            old.map_or(0, |d| d.seq)
        } else {
            idx.next
        };
        if !noop {
            let mut meta = idx.meta.clone();
            if let Some(data) = &source {
                meta.check(data)?;
            }
            let doc = Doc {
                source,
                seq,
                version,
            };
            let mut changes = vec![(id, Some(serde_json::to_vec(&doc).map_err(internal)?))];
            if meta.mapping != idx.meta.mapping {
                changes.push(("", Some(serde_json::to_vec(&meta).map_err(internal)?)))
            }
            self.store.save(name, changes)?;
            idx.meta = meta;
            idx.docs.insert(id.into(), doc);
            idx.next += 1;
        }
        let mut out = json!({"_index":name,"_id":id,"_version":version,"_seq_no":seq,"_primary_term":1,"result":result,"_shards":shards()});
        if noop {
            out["_shards"] = json!({"total":0,"successful":0,"failed":0})
        } else if p.get("refresh").is_some_and(|v| v == "true") {
            out["forced_refresh"] = json!(true)
        }
        Ok((
            match result {
                "created" => 201,
                "not_found" => 404,
                _ => 200,
            },
            out,
        ))
    }

    pub fn mget(&self, default: Option<&str>, body: &V) -> Reply {
        let mut docs = Vec::new();
        let mut budget = REPLY_LIMIT;
        let entries = body.get("ids").unwrap_or(&body["docs"]);
        for entry in array(entries)? {
            let id = entry
                .as_str()
                .or_else(|| entry["_id"].as_str())
                .ok_or_else(|| bad("missing id"))?;
            let index = entry["_index"]
                .as_str()
                .or(default)
                .ok_or_else(|| bad("missing index"))?;
            let name = self.resolve(index)?;
            let doc = self.indexes[&name].get(&name, id, &Params::new(), false)?.1;
            charge(&mut budget, &doc)?;
            docs.push(doc);
        }
        ok(json!({"docs":docs}))
    }

    pub fn bulk(&mut self, default: Option<&str>, p: &Params, data: &[u8]) -> Reply {
        let start = Instant::now();
        let mut lines = lines(data)?.into_iter();
        let mut ops = Vec::new();
        while let Some(header) = lines.next() {
            let (action, meta) = single(&header)?;
            if !matches!(action, "index" | "create" | "delete" | "update") {
                return Err(bad("invalid bulk action"));
            }
            let name = meta["_index"]
                .as_str()
                .or(default)
                .ok_or_else(|| bad("missing index"))?;
            let id = match meta["_id"].as_str() {
                Some(id) => id.into(),
                None if matches!(action, "create" | "index") => {
                    uuid::Uuid::new_v4().simple().to_string()
                }
                None => return Err(bad("missing id")),
            };
            let payload = if action == "delete" {
                V::Null
            } else {
                lines.next().ok_or_else(|| bad("missing payload"))?
            };
            let mut opts = p.clone();
            for (key, v) in object(meta)? {
                match key.as_str() {
                    "_index" | "_id" => {}
                    "if_seq_no" | "if_primary_term" => {
                        opts.insert(key.into(), v.to_string());
                    }
                    _ => return Err(bad("unsupported bulk metadata")),
                }
            }
            ops.push((name.to_string(), id, action.to_string(), payload, opts));
        }
        let mut items = Vec::new();
        let mut errors = false;
        for (name, id, action, payload, opts) in ops {
            let result = self
                .resolve(&name)
                .and_then(|n| self.write(&n, &id, &action, payload, &opts));
            let (status, mut item) = result.unwrap_or_else(|Failure(code, err)| {
                errors = true;
                (code, json!({"_index":name,"_id":id,"error":err}))
            });
            item["status"] = json!(status);
            items.push(json!({action:item}));
        }
        ok(json!({"took":start.elapsed().as_millis(),"errors":errors,"items":items}))
    }

    pub fn multi_search(&self, default: &str, data: &[u8]) -> Reply {
        let start = Instant::now();
        let lines = lines(data)?;
        let (pairs, remainder) = lines.as_chunks::<2>();
        if !remainder.is_empty() {
            return Err(bad("missing search body"));
        }
        let mut responses = Vec::new();
        let mut budget = REPLY_LIMIT;
        for pair in pairs {
            if object(&pair[0])?.keys().any(|k| k != "index") {
                return Err(bad("unsupported multi-search option"));
            }
            let name = pair[0]["index"].as_str().unwrap_or(default);
            let (code, mut item) = self
                .resolve(name)
                .and_then(|n| self.indexes[&n].search(&n, pair[1].clone(), &Params::new(), false))
                .unwrap_or_else(|Failure(code, err)| (code, json!({"error":err})));
            item["status"] = json!(code);
            charge(&mut budget, &item)?;
            responses.push(item);
        }
        ok(json!({"took":start.elapsed().as_millis(),"responses":responses}))
    }
}

fn lines(data: &[u8]) -> Result<Vec<V>> {
    if !data.ends_with(b"\n") {
        return Err(bad("NDJSON must end with a newline"));
    }
    let text = std::str::from_utf8(data).map_err(|_| bad("invalid UTF-8"))?;
    let mut out = Vec::new();
    for line in text.lines() {
        if out.len() >= 1024 {
            return Err(bad("too many operations"));
        }
        out.push(decode(line.as_bytes())?);
    }
    Ok(out)
}
