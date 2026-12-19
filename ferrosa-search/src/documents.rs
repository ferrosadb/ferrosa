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

//! Document writes and incremental NDJSON decoding. A failed request discards staged writes.

use super::*;
use std::time::Instant;

impl Meta {
    pub fn extend(&mut self, mut update: V) -> Result<()> {
        for key in object(&update)?.keys() {
            if !matches!(key.as_str(), "properties" | "dynamic") {
                return Err(bad("unsupported mapping option"));
            }
        }
        if let Some(dynamic) = update.get_mut("dynamic") {
            if !dynamic.is_boolean() && dynamic != "strict" {
                return Err(bad("unsupported dynamic mode"));
            }
            self.mapping["dynamic"] = dynamic.take();
        }
        if let Some(props) = update.get_mut("properties") {
            let V::Object(properties) = props.take() else {
                return Err(parse("expected properties object"));
            };
            for (field, spec) in properties {
                let kind = required(&spec["type"])?;
                if field.is_empty()
                    || object(&spec)?.len() != 1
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
                let old = &self.mapping["properties"][&field];
                if !old.is_null() && old != &spec {
                    return Err(bad("field type cannot change"));
                }
                self.mapping["properties"]
                    .as_object_mut()
                    .ok_or_else(|| bad("invalid mapping"))?
                    .insert(field, spec);
            }
        }
        Ok(())
    }

    // Only newly inferred fields need rollback if storage rejects the item.
    fn additions<'a>(&self, source: &'a V) -> Result<Vec<(&'a str, &'static str)>> {
        let mut additions = Vec::new();
        for (field, value) in object(source)? {
            let value = if let Some(items) = value.as_array() {
                let mut values = items.iter().filter(|v| !v.is_null());
                let Some(first) = values.next() else { continue };
                if !first.is_string() || values.any(|v| !v.is_string()) {
                    return Err(error(
                        400,
                        "document_parsing_exception",
                        "expected an array of strings",
                    ));
                }
                first
            } else if value.is_null() {
                continue;
            } else {
                value
            };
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
                additions.push((field.as_str(), kind));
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
        Ok(additions)
    }
}

// Serialize a partial update directly into its storage cell. The catalog
// changes only after staging the item and its inferred mapping.
struct Patch<'a> {
    current: &'a V,
    changes: &'a V,
}
impl Serialize for Patch<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut out = serializer.serialize_map(None)?;
        let changes = self.changes.as_object().expect("validated patch");
        for (key, value) in self.current.as_object().expect("validated document") {
            if !changes.contains_key(key) {
                out.serialize_entry(key, value)?;
            }
        }
        for (key, value) in changes {
            out.serialize_entry(key, value)?;
        }
        out.end()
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

// The storage reader transfers ownership. Only an in-request overlay
// has to preserve its source for another operation.
pub(super) fn project_owned(mut source: V, fields: &V) -> Result<V> {
    let Some(fields) = fields.as_array() else {
        if !fields.is_null() && !fields.is_boolean() {
            return Err(bad("unsupported source filter"));
        }
        return Ok(source);
    };
    let mut out = json!({});
    for field in fields {
        let key = required(field)?;
        if let Some((name, value)) = source.as_object_mut().and_then(|map| map.remove_entry(key)) {
            out.as_object_mut()
                .expect("projection object")
                .insert(name, value);
        }
    }
    Ok(out)
}

impl Index {
    pub fn get(&self, name: &str, id: &str, p: &Params, source_only: bool) -> Reply {
        let loaded = self.fetch(id)?;
        let Some(doc) = self
            .docs
            .get(id)
            .or(loaded.as_ref())
            .filter(|d| d.source.is_some())
        else {
            return Ok((404, json!({"_index":name,"_id":id,"found":false})));
        };
        let fields = p
            .get("_source_includes")
            .map(|s| json!(s.split(',').collect::<Vec<_>>()))
            .unwrap_or_default();
        let (version, seq) = (doc.version, doc.seq);
        let source = match loaded {
            Some(doc) => project_owned(
                doc.source.ok_or_else(|| internal("missing source"))?,
                &fields,
            )?,
            None => project(
                doc.source
                    .as_ref()
                    .ok_or_else(|| internal("missing source"))?,
                &fields,
            )?,
        };
        if source_only {
            return ok(source);
        }
        let mut out = json!({"_index":name,"_id":id,"found":true,"_version":version,"_seq_no":seq,"_primary_term":1});
        if !p.get("_source").is_some_and(|v| v == "false") {
            out["_source"] = source
        }
        ok(out)
    }
}

impl Catalog {
    pub fn write(&mut self, name: &str, id: &str, action: &str, body: V, p: &Params) -> Reply {
        self.write_item(name, id, action, body, p, &V::Null)
    }

    fn write_item(
        &mut self,
        name: &str,
        id: &str,
        action: &str,
        mut body: V,
        p: &Params,
        meta: &V,
    ) -> Reply {
        if let Some(pipeline) = &self.services.pipeline {
            if matches!(action, "index" | "create") {
                pipeline.run(&mut body)?
            } else {
                return Err(bad("pipeline requires index or create"));
            }
        }
        if id.is_empty() || id.len() > 512 {
            return Err(bad("invalid document id"));
        }
        let idx = self
            .indexes
            .get_mut(name)
            .ok_or_else(|| bad("index missing"))?;
        if idx.meta.sequence.is_none() {
            idx.meta.sequence = Some(idx.checkpoint()?);
        }
        if let Some(doc) = idx.fetch(id)? {
            idx.docs.insert(id.into(), doc);
        }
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
        let seq = meta.get("if_seq_no").map(V::to_string);
        let term = meta.get("if_primary_term").map(V::to_string);
        match (
            seq.as_ref().or_else(|| p.get("if_seq_no")),
            term.as_ref().or_else(|| p.get("if_primary_term")),
        ) {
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
                    let data = object(current)?;
                    if body["detect_noop"] != false
                        && patch.iter().all(|(k, v)| data.get(k) == Some(v))
                    {
                        result = "noop";
                    }
                    Some(body["doc"].take())
                } else if let Some(upsert) = body.get_mut("upsert") {
                    Some(upsert.take())
                } else if body["doc_as_upsert"] == true {
                    Some(body["doc"].take())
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
            idx.meta.sequence.expect("checkpoint loaded")
        };
        if !noop {
            let patch = action == "update" && live.is_some();
            let additions = source
                .as_ref()
                .map(|data| idx.meta.additions(data))
                .transpose()?
                .unwrap_or_default();
            let bytes =
                if let (true, Some(current), Some(changes)) = (patch, live, source.as_ref()) {
                    serde_json::to_vec(&Doc {
                        source: Some(Patch { current, changes }),
                        seq,
                        version,
                    })
                } else {
                    serde_json::to_vec(&Doc {
                        source: source.as_ref(),
                        seq,
                        version,
                    })
                }
                .map_err(internal)?;
            let mut changes = vec![(id, Some(bytes))];
            for &(field, kind) in &additions {
                idx.meta.mapping["properties"][field] = json!({"type":kind});
            }
            if !additions.is_empty() {
                changes.push(("", Some(serde_json::to_vec(&idx.meta).map_err(internal)?)));
            }
            if let Err(err) = self.store.save(name, changes) {
                for (field, _) in additions {
                    idx.meta.mapping["properties"]
                        .as_object_mut()
                        .expect("properties")
                        .remove(field);
                }
                return Err(err);
            }
            if patch {
                let current = idx.docs.get_mut(id).expect("live document");
                let Some(V::Object(delta)) = source else {
                    unreachable!("validated patch")
                };
                current
                    .source
                    .as_mut()
                    .and_then(V::as_object_mut)
                    .expect("validated document")
                    .extend(delta);
                current.version = version;
                current.seq = seq;
            } else {
                idx.docs.insert(
                    id.into(),
                    Doc {
                        source,
                        seq,
                        version,
                    },
                );
            }
            idx.meta.sequence = Some(seq + 1);
            idx.dirty = true;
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
        let mut result = json!({});
        result["docs"] = V::Array(docs);
        ok(result)
    }

    pub fn bulk(&mut self, default: Option<&str>, p: &Params, data: &[u8]) -> Reply {
        let start = Instant::now();
        let mut lines = lines(data)?;
        let mut items = Vec::new();
        let mut errors = false;
        let mut budget = REPLY_LIMIT;
        while let Some(header) = lines.next() {
            let header = header?;
            let (action, meta) = single(&header)?;
            if !matches!(action, "index" | "create" | "delete" | "update") {
                return Err(bad("invalid bulk action"));
            }
            let name = meta["_index"]
                .as_str()
                .or(default)
                .ok_or_else(|| bad("missing index"))?;
            let generated;
            let id = match meta["_id"].as_str() {
                Some(id) => id,
                None if matches!(action, "create" | "index") => {
                    generated = uuid::Uuid::new_v4().simple().to_string();
                    &generated
                }
                None => return Err(bad("missing id")),
            };
            let payload = if action == "delete" {
                V::Null
            } else {
                lines.next().ok_or_else(|| bad("missing payload"))??
            };
            if object(meta)?.keys().any(|key| {
                !matches!(
                    key.as_str(),
                    "_index" | "_id" | "if_seq_no" | "if_primary_term"
                )
            }) {
                return Err(bad("unsupported bulk metadata"));
            }
            let result = self
                .resolve(name)
                .and_then(|n| self.write_item(&n, id, action, payload, p, meta));
            let (status, mut item) = result.unwrap_or_else(|Failure(code, err)| {
                errors = true;
                (code, json!({"_index":name,"_id":id,"error":err}))
            });
            item["status"] = json!(status);
            let mut entry = json!({});
            entry[action] = item;
            charge(&mut budget, &entry)?;
            items.push(entry);
        }
        let mut reply = json!({"took":start.elapsed().as_millis(),"errors":errors});
        reply["items"] = V::Array(items);
        ok(reply)
    }

    pub fn multi_search(&self, default: &str, data: &[u8]) -> Reply {
        let start = Instant::now();
        let mut lines = lines(data)?;
        let mut responses = Vec::new();
        let mut budget = REPLY_LIMIT;
        while let Some(header) = lines.next() {
            let header = header?;
            let body = lines.next().ok_or_else(|| bad("missing search body"))??;
            if object(&header)?.keys().any(|k| k != "index") {
                return Err(bad("unsupported multi-search option"));
            }
            let name = header["index"].as_str().unwrap_or(default);
            let (code, mut item) = self
                .resolve(name)
                .and_then(|n| self.indexes[&n].search(&n, body, &Params::new(), false))
                .unwrap_or_else(|Failure(code, err)| (code, json!({"error":err})));
            item["status"] = json!(code);
            charge(&mut budget, &item)?;
            responses.push(item);
        }
        let mut reply = json!({"took":start.elapsed().as_millis()});
        reply["responses"] = V::Array(responses);
        ok(reply)
    }
}

fn lines(data: &[u8]) -> Result<impl Iterator<Item = Result<V>> + '_> {
    if !data.ends_with(b"\n") {
        return Err(bad("NDJSON must end with a newline"));
    }
    let text = std::str::from_utf8(data).map_err(|_| bad("invalid UTF-8"))?;
    Ok(text.lines().enumerate().map(|(n, line)| {
        if n >= 1024 {
            return Err(bad("too many operations"));
        }
        decode(line.as_bytes())
    }))
}

#[cfg(test)]
mod stream_tests {
    use super::*;

    #[test]
    fn ndjson_decodes_on_demand_and_bounds_each_request() {
        assert!(lines(b"{}").is_err());
        let mut stream = lines(b"{}\r\ninvalid\n").unwrap();
        assert_eq!(stream.next().unwrap().unwrap(), json!({}));
        assert!(stream.next().unwrap().is_err());
        let input = b"{}\n".repeat(1025);
        let mut stream = lines(&input).unwrap();
        assert!(stream.by_ref().take(1024).all(|item| item.is_ok()));
        assert!(stream.next().unwrap().is_err());
    }
}
