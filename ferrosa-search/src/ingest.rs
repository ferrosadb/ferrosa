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

//! Validate processors before publication. One compiled chain serves the whole bulk request.
use super::*;
use regex::Regex;
use std::sync::LazyLock;

const WORD: &str = r"\b\w+\b";
const INT: &str = r"[+-]?[0-9]+";
enum Processor {
    Lowercase,
    Uppercase,
    Remove,
    Capture(&'static LazyLock<Regex>, Box<str>),
}
static WORD_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(WORD).expect("constant word pattern"));
static INT_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(INT).expect("constant integer pattern"));

pub(super) struct Pipeline(Vec<(Box<str>, Processor)>);
fn field(s: &str) -> Result<&str> {
    if s.is_empty()
        || s.len() > 128
        || s.starts_with('_')
        || !s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(bad("expected flat field name"));
    }
    Ok(s)
}
fn capture(config: &V) -> Result<Processor> {
    let [pattern] = array(&config["patterns"])?.as_slice() else {
        return Err(bad("expected one grok pattern"));
    };
    let (kind, dest) = required(pattern)?
        .strip_prefix("%{")
        .and_then(|p| p.strip_suffix('}'))
        .and_then(|p| p.split_once(':'))
        .ok_or_else(|| bad("expected one named grok capture"))?;
    let re = match kind {
        "WORD" => &WORD_RE,
        "INT" => &INT_RE,
        _ => return Err(bad("unknown grok pattern")),
    };
    Ok(Processor::Capture(re, field(dest)?.into()))
}
impl Pipeline {
    fn compile(body: &V) -> Result<Self> {
        if object(body)?
            .keys()
            .any(|k| !matches!(k.as_str(), "processors" | "description"))
        {
            return Err(bad("unsupported pipeline option"));
        }
        if let Some(desc) = body.get("description") {
            required(desc)?;
        }
        let stages = array(&body["processors"])?;
        if stages.len() > 32 {
            return Err(bad("too many processors"));
        }
        let mut ops = Vec::with_capacity(stages.len());
        for stage in stages {
            let (kind, config) = single(stage)?;
            if object(config)?
                .keys()
                .any(|k| k != "field" && !(kind == "grok" && k == "patterns"))
            {
                return Err(bad("unsupported processor option"));
            }
            let input = field(required(&config["field"])?)?;
            let processor = match kind {
                "lowercase" => Processor::Lowercase,
                "uppercase" => Processor::Uppercase,
                "remove" => Processor::Remove,
                "grok" => capture(config)?,
                _ => return Err(bad("unknown processor")),
            };
            ops.push((input.into(), processor));
        }
        Ok(Self(ops))
    }
    pub(super) fn run(&self, doc: &mut V) -> Result<()> {
        let fields = doc
            .as_object_mut()
            .ok_or_else(|| bad("expected document"))?;
        let mut budget = 1024 * 1024usize;
        for (key, op) in &self.0 {
            if matches!(op, Processor::Remove) {
                fields
                    .remove(key.as_ref())
                    .ok_or_else(|| bad("missing processor input"))?;
                continue;
            }
            let input = fields
                .get_mut(key.as_ref())
                .ok_or_else(|| bad("missing processor input"))?;
            let text = required(input)?;
            // Bound cumulative output even when many captures copy the same field.
            budget = budget
                .checked_sub(text.len().saturating_mul(3))
                .ok_or_else(|| bad("processor byte budget exceeded"))?;
            match op {
                Processor::Lowercase => *input = V::String(text.to_lowercase()),
                Processor::Uppercase => *input = V::String(text.to_uppercase()),
                Processor::Capture(re, target) => {
                    let value = re
                        .find(text)
                        .ok_or_else(|| bad("grok pattern did not match"))?
                        .as_str()
                        .to_owned();
                    fields.insert(target.to_string(), V::String(value));
                }
                Processor::Remove => unreachable!(),
            }
        }
        Ok(())
    }
}
impl Catalog {
    pub(super) fn pipeline(&self, id: &str) -> Result<Pipeline> {
        Pipeline::compile(self.owned(&format!("p:{}", field(id)?))?)
    }
    pub(super) fn ingest(&mut self, method: &str, path: &[&str], bytes: &[u8]) -> Reply {
        match (method, path) {
            ("GET", ["processor", "grok"]) if bytes.is_empty() => {
                ok(json!({"patterns":{"WORD":WORD,"INT":INT}}))
            }
            ("PUT", ["pipeline", id]) => {
                let body = decode(bytes)?;
                Pipeline::compile(&body)?;
                self.persist(format!("p:{}", field(id)?), body)?;
                ok(json!({"acknowledged":true}))
            }
            ("GET", ["pipeline", id]) if bytes.is_empty() => {
                match self.owned(&format!("p:{}", field(id)?)) {
                    Ok(body) => ok(json!({(*id):body})),
                    Err(_) => Ok((404, json!({}))),
                }
            }
            ("DELETE", ["pipeline", id]) if bytes.is_empty() => {
                self.remove_service(&format!("p:{}", field(id)?))
            }
            ("POST", ["pipeline", id, "_simulate"]) => {
                let program = self.pipeline(id)?;
                let mut body = decode(bytes)?;
                if single(&body)?.0 != "docs" {
                    return Err(bad("expected docs"));
                }
                let V::Array(docs) = &mut body["docs"] else {
                    return Err(bad("expected docs"));
                };
                if docs.len() > 100 || bytes.len() > 65536 {
                    return Err(bad("simulation too large"));
                }
                for doc in docs {
                    if !doc["_source"].is_object() {
                        return Err(bad("expected document source"));
                    }
                    let mut entry = doc.take();
                    *doc = match program.run(&mut entry["_source"]) {
                        Ok(()) => {
                            let mut result = json!({});
                            result["doc"] = entry;
                            result
                        }
                        Err(Failure(_, e)) => json!({"error":*e}),
                    }
                }
                ok(body)
            }
            _ => Err(error(
                404,
                "resource_not_found_exception",
                "unknown ingest resource",
            )),
        }
    }
}
