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

//! Compile filters once, then score the matching documents with Ferrosa's BM25.
use super::*;
use ferrosa_index::fulltext::{
    analyzer::Analyzer,
    scoring::{bm25_score, Bm25Params},
};
use regex::Regex;
use std::{cmp::Ordering, time::Instant};

fn tokens(s: &str) -> Vec<String> {
    Analyzer::standard_with_stop_words([]).analyze(s)
}

pub fn analyze(body: &V) -> Reply {
    if body.get("analyzer").is_some_and(|v| v != "standard") {
        return Err(bad("unsupported analyzer"));
    }
    let text = required(&body["text"])?;
    let mut offset = 0;
    let mut start = 0;
    let mut word = String::new();
    let mut out = Vec::new();
    for c in text.chars().chain([' ']) {
        if c.is_alphanumeric() {
            if word.is_empty() {
                start = offset;
            }
            word.extend(c.to_lowercase());
        } else if !word.is_empty() {
            let kind = if word.chars().all(|c| c.is_numeric()) {
                "<NUM>"
            } else {
                "<ALPHANUM>"
            };
            out.push(json!({"token":word,"start_offset":start,"end_offset":offset,"type":kind,"position":out.len()}));
            word.clear();
        }
        offset += c.len_utf16();
    }
    ok(json!({"tokens":out}))
}

fn cmp(a: &V, b: &V) -> Ordering {
    if a.is_null() || b.is_null() {
        return a.is_null().cmp(&b.is_null());
    }
    match (a.as_i64(), b.as_i64()) {
        (Some(x), Some(y)) => x.cmp(&y),
        _ => match (a.as_f64(), b.as_f64()) {
            (Some(x), Some(y)) => x.total_cmp(&y),
            _ => a
                .as_str()
                .cmp(&b.as_str())
                .then(a.as_bool().cmp(&b.as_bool())),
        },
    }
}

type Predicate = Box<dyn Fn(&str, &V) -> Option<f64>>;
fn filter(f: impl Fn(&str, &V) -> bool + 'static) -> Predicate {
    Box::new(move |id, s| f(id, s).then_some(1.0))
}
fn clauses(v: &V) -> &[V] {
    match v {
        V::Null => &[],
        V::Array(a) => a,
        _ => std::slice::from_ref(v),
    }
}

fn string_query(s: &str, fields: Vec<String>) -> Result<V> {
    if s.matches(" AND ").count() + s.matches(" +").count() >= 64 {
        return Err(bad("too many query terms"));
    }
    let mut must = Vec::new();
    for clause in s.split(" AND ") {
        if let Some((field, q)) = clause.split_once(':') {
            if let Some(range) = q.strip_prefix('[').and_then(|r| r.strip_suffix(']')) {
                let (lo, hi) = range
                    .split_once(" TO ")
                    .ok_or_else(|| parse("invalid inclusive range"))?;
                let value = |s: &str| serde_json::from_str::<V>(s).unwrap_or_else(|_| json!(s));
                must.push(json!({"range":{field:{"gte":value(lo),"lte":value(hi)}}}));
            } else {
                must.push(json!({"match":{field:q}}));
            }
        } else {
            for part in clause.split(" +") {
                must.push(json!({"multi_match":{"fields":fields,"query":part}}))
            }
        }
    }
    Ok(json!({"bool":{"must":must}}))
}

struct Compiler<'a> {
    index: &'a Index,
    highlights: BTreeMap<String, BTreeSet<String>>,
    remaining: usize,
}
impl<'a> Compiler<'a> {
    fn new(index: &'a Index) -> Self {
        Self {
            index,
            highlights: BTreeMap::new(),
            remaining: 128,
        }
    }
    fn compile(&mut self, q: &V) -> Result<Predicate> {
        self.remaining = self
            .remaining
            .checked_sub(1)
            .ok_or_else(|| bad("too many clauses"))?;
        let (kind, arg) = single(q)?;
        match kind {
            "match_all" => return Ok(filter(|_, _| true)),
            "match_none" => return Ok(filter(|_, _| false)),
            "bool" => {
                let mut group = |k: &str| {
                    clauses(&arg[k])
                        .iter()
                        .map(|c| self.compile(c))
                        .collect::<Result<Vec<_>>>()
                };
                let must = group("must")?;
                let filters = group("filter")?;
                let excluded = group("must_not")?;
                let should = group("should")?;
                let minimum = match arg.get("minimum_should_match") {
                    Some(x) => x
                        .as_u64()
                        .ok_or_else(|| bad("minimum_should_match must be a number"))?
                        as usize,
                    None => {
                        usize::from(!should.is_empty() && must.is_empty() && filters.is_empty())
                    }
                };
                for field in object(arg)?.keys() {
                    if !matches!(
                        field.as_str(),
                        "must" | "filter" | "must_not" | "should" | "minimum_should_match"
                    ) {
                        return Err(parse("unknown bool clause"));
                    }
                }
                return Ok(Box::new(move |id, s| {
                    if excluded.iter().any(|f| f(id, s).is_some())
                        || filters.iter().any(|f| f(id, s).is_none())
                    {
                        return None;
                    }
                    let mut score = 0.;
                    for f in &must {
                        score += f(id, s)?;
                    }
                    let mut count = 0;
                    for f in &should {
                        if let Some(x) = f(id, s) {
                            count += 1;
                            score += x
                        }
                    }
                    (count >= minimum).then_some(score)
                }));
            }
            "ids" => {
                let ids = array(&arg["values"])?
                    .iter()
                    .map(|v| required(v).map(str::to_owned))
                    .collect::<Result<BTreeSet<_>>>()?;
                return Ok(filter(move |id, _| ids.contains(id)));
            }
            "exists" => {
                let f = required(&arg["field"])?.to_owned();
                return Ok(filter(move |_, s| !s[&f].is_null()));
            }
            "multi_match" | "query_string" | "simple_query_string" => {
                let fields = if let Some(fields) = arg.get("fields") {
                    array(fields)?
                        .iter()
                        .map(|v| required(v).map(str::to_owned))
                        .collect::<Result<Vec<_>>>()?
                } else {
                    object(&self.index.meta.mapping["properties"])?
                        .keys()
                        .cloned()
                        .collect()
                };
                let text = required(&arg["query"])?;
                if fields.len() > 64 || text.len() > 4096 {
                    return Err(bad("too many fields or query too long"));
                }
                if kind != "multi_match" {
                    return self.compile(&string_query(text, fields)?);
                }
                let queries = fields
                    .iter()
                    .map(|f| json!({"match":{f:text}}))
                    .collect::<Vec<_>>();
                return self.compile(&json!({"bool":{"should":queries,"minimum_should_match":1}}));
            }
            _ => {}
        }
        let (field, value) = single(arg)?;
        let field = field.to_owned();
        let text_field = self.index.meta.mapping["properties"][&field]["type"] == "text";
        match kind {
            "match" | "match_phrase" | "match_phrase_prefix" => {
                let text = required(value.get("query").unwrap_or(value))?;
                if !text_field {
                    let text = text.to_owned();
                    return Ok(filter(move |_, s| s[&field] == text));
                }
                let words = tokens(text);
                if words.is_empty() {
                    return Ok(filter(|_, _| false));
                }
                if words.len() > 64 {
                    return Err(bad("too many search terms"));
                }
                self.highlights
                    .entry(field.clone())
                    .or_default()
                    .extend(words.iter().cloned());
                let phrase = kind != "match";
                let prefix = kind == "match_phrase_prefix";
                let all = match value.get("operator").and_then(V::as_str) {
                    Some("AND" | "and") => true,
                    Some("OR" | "or") | None => false,
                    _ => return Err(bad("unsupported match operator")),
                };
                let mut df = vec![0u64; words.len()];
                let (mut n, mut length) = (0u64, 0usize);
                for d in self.index.docs.values().filter_map(|d| d.source.as_ref()) {
                    if let Some(raw) = d[&field].as_str() {
                        let terms = tokens(raw);
                        n += 1;
                        length += terms.len();
                        for (i, w) in words.iter().enumerate() {
                            df[i] += u64::from(terms.contains(w))
                        }
                    }
                }
                let avg = length as f64 / n.max(1) as f64;
                Ok(Box::new(move |_, s| {
                    let terms = tokens(s[&field].as_str()?);
                    if phrase
                        && !terms.windows(words.len()).any(|window| {
                            window.iter().zip(&words).enumerate().all(|(i, (v, w))| {
                                if prefix && i + 1 == words.len() {
                                    v.starts_with(w)
                                } else {
                                    v == w
                                }
                            })
                        })
                    {
                        return None;
                    }
                    let mut score = 0.;
                    for (i, w) in words.iter().enumerate() {
                        let tf = terms.iter().filter(|t| *t == w).count() as u32;
                        if tf == 0 && all {
                            return None;
                        }
                        score += bm25_score(
                            tf,
                            df[i],
                            n,
                            terms.len() as u32,
                            avg,
                            &Bm25Params::default(),
                        );
                    }
                    (score > 0. || phrase).then_some(score)
                }))
            }
            "term" | "terms" | "prefix" | "wildcard" => {
                let wanted = if kind == "terms" {
                    array(value)?.clone()
                } else {
                    vec![value.get("value").unwrap_or(value).clone()]
                };
                let pattern = if matches!(kind, "wildcard" | "prefix") {
                    let s = required(&wanted[0])?;
                    let pat = if kind == "prefix" {
                        format!("^{}", regex::escape(s))
                    } else {
                        format!(
                            "^{}$",
                            regex::escape(s).replace(r"\*", ".*").replace(r"\?", ".")
                        )
                    };
                    Some(Regex::new(&pat).map_err(|_| parse("invalid pattern"))?)
                } else {
                    None
                };
                Ok(filter(move |_, s| {
                    let v = &s[&field];
                    let test = |v: &V| {
                        if let Some(r) = &pattern {
                            v.as_str().is_some_and(|s| r.is_match(s))
                        } else {
                            wanted.contains(v)
                        }
                    };
                    if text_field {
                        v.as_str()
                            .is_some_and(|t| tokens(t).iter().any(|word| test(&json!(word))))
                    } else {
                        !v.is_null() && test(v)
                    }
                }))
            }
            "range" => {
                let bounds = object(value)?.clone();
                if bounds
                    .keys()
                    .any(|op| !matches!(op.as_str(), "lt" | "lte" | "gt" | "gte"))
                {
                    return Err(parse("unknown range bound"));
                }
                Ok(filter(move |_, s| {
                    let v = &s[&field];
                    !v.is_null()
                        && bounds.iter().all(|(op, b)| {
                            let order = cmp(v, b);
                            match op.as_str() {
                                "lt" => order.is_lt(),
                                "lte" => order.is_le(),
                                "gt" => order.is_gt(),
                                _ => order.is_ge(),
                            }
                        })
                }))
            }
            _ => Err(parse("unknown query")),
        }
    }
}

impl Index {
    pub fn validate(&self, query: &V) -> Result<()> {
        Compiler::new(self).compile(query).map(drop)
    }
}

struct Hit<'a> {
    id: &'a str,
    source: &'a V,
    score: f64,
}

fn aggregate(specs: &V, docs: &[Hit<'_>]) -> Result<V> {
    let mut out = json!({});
    for (name, spec) in object(specs)? {
        let (kind, opts) = single(spec)?;
        let field = required(&opts["field"])?;
        let mut values = docs
            .iter()
            .filter_map(|d| d.source.get(field))
            .filter(|v| !v.is_null());
        out[name] = match kind {
            "terms" => {
                let mut counts = BTreeMap::new();
                for v in values {
                    counts.entry(v.to_string()).or_insert((v, 0usize)).1 += 1
                }
                let mut buckets = counts.into_values().collect::<Vec<_>>();
                buckets.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| cmp(a.0, b.0)));
                let size = opts["size"].as_u64().unwrap_or(10) as usize;
                let other: usize = buckets.iter().skip(size).map(|x| x.1).sum();
                let items = buckets
                    .into_iter()
                    .take(size)
                    .map(|(v, n)| json!({"key":v,"doc_count":n}))
                    .collect::<Vec<_>>();
                json!({"buckets":items,"doc_count_error_upper_bound":0,"sum_other_doc_count":other})
            }
            "avg" | "stats" | "min" | "max" | "sum" => {
                let mut sum = 0.;
                let mut count = 0;
                let (mut min, mut max) = (f64::INFINITY, f64::NEG_INFINITY);
                for v in values.by_ref() {
                    let x = v
                        .as_f64()
                        .ok_or_else(|| bad("expected numeric aggregation field"))?;
                    min = min.min(x);
                    max = max.max(x);
                    count += 1;
                    sum += x;
                }
                let avg = sum / count as f64;
                if kind == "stats" {
                    json!({"count":count,"min":min,"max":max,"sum":sum,"avg":avg})
                } else {
                    json!({"value":match kind{"min"=>min,"max"=>max,"sum"=>sum,_=>avg}})
                }
            }
            _ => return Err(bad("unsupported aggregation")),
        }
    }
    Ok(out)
}

fn sort_field(spec: &V) -> Result<Option<(String, bool)>> {
    if spec.is_null() {
        return Ok(None);
    }
    let field = if let Some(s) = spec.as_str() {
        s.to_string()
    } else {
        let entries = array(spec)?;
        if entries.len() != 1 {
            return Err(bad("expected a single sort field"));
        }
        if let Some(field) = entries[0].as_str() {
            field.into()
        } else {
            let (name, opts) = single(&entries[0])?;
            let direction = required(opts.get("order").unwrap_or(opts))?;
            format!("{name}:{direction}")
        }
    };
    let (field, order) = field.split_once(':').unwrap_or((&field, "asc"));
    if !matches!(order, "asc" | "desc") {
        return Err(bad("invalid sort order"));
    }
    Ok(Some((field.to_owned(), order == "desc")))
}

fn page(v: &V, key: &str, p: &Params, default: usize) -> Result<usize> {
    if let Some(n) = p.get(key) {
        return n.parse().map_err(|_| bad("invalid page parameter"));
    }
    if let Some(n) = v.get(key) {
        return n
            .as_u64()
            .map(|x| x as usize)
            .ok_or_else(|| bad("invalid page parameter"));
    }
    Ok(default)
}

impl Index {
    pub fn search(&self, name: &str, mut body: V, p: &Params, count: bool) -> Reply {
        let start = Instant::now();
        for option in object(&body)?.keys() {
            if !matches!(
                option.as_str(),
                "query"
                    | "from"
                    | "size"
                    | "sort"
                    | "_source"
                    | "search_after"
                    | "highlight"
                    | "aggs"
                    | "aggregations"
            ) {
                return Err(bad("unsupported search option"));
            }
        }
        if let Some(q) = p.get("q") {
            body["query"] = json!({"query_string":{"query":q}})
        }
        if let Some(sort) = p.get("sort") {
            body["sort"] = json!(sort)
        }
        let mut compiler = Compiler::new(self);
        let predicate = compiler.compile(body.get("query").unwrap_or(&json!({"match_all":{}})))?;
        let mut hits = Vec::new();
        for (id, doc) in &self.docs {
            let Some(source) = &doc.source else { continue };
            if let Some(score) = predicate(id, source) {
                hits.push(Hit { id, source, score })
            }
        }
        let total = hits.len();
        let mut shards = shards();
        shards["skipped"] = json!(0);
        if count {
            return ok(json!({"count":total,"_shards":shards}));
        }
        let mut result = json!({"_shards":shards,"timed_out":false});
        if let Some(spec) = body.get("aggs").or_else(|| body.get("aggregations")) {
            result["aggregations"] = aggregate(spec, &hits)?
        }
        let sort = sort_field(&body["sort"])?;
        let from = page(&body, "from", p, 0)?;
        let size = page(&body, "size", p, 10)?;
        if from.saturating_add(size) > 10000 {
            return Err(bad("result window exceeds 10000"));
        }
        if let Some((field, desc)) = &sort {
            let compare = |a: &V, b: &V| if *desc { cmp(b, a) } else { cmp(a, b) };
            hits.sort_by(|a, b| compare(&a.source[field], &b.source[field]).then(a.id.cmp(b.id)));
            if let Some(after) = body.get("search_after") {
                if array(after)?.len() != 1 || from != 0 {
                    return Err(bad("expected one search_after value and no offset"));
                }
                hits.retain(|h| compare(&h.source[field], &after[0]).is_gt());
            }
        } else {
            if body.get("search_after").is_some() {
                return Err(bad("search_after requires a sort field"));
            }
            hits.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.id.cmp(b.id)));
        }
        let max = if sort.is_some() || size == 0 {
            V::Null
        } else {
            json!(hits.first().map(|h| h.score))
        };
        let mut highlights = BTreeMap::new();
        if let Some(spec) = body.get("highlight") {
            for field in object(&spec["fields"])?.keys() {
                if let Some(words) = compiler.highlights.get(field) {
                    let pattern = words
                        .iter()
                        .map(|s| regex::escape(s))
                        .collect::<Vec<_>>()
                        .join("|");
                    let re = Regex::new(&format!(r"(?i)\b({pattern})\b"))
                        .map_err(|_| bad("invalid highlight pattern"))?;
                    highlights.insert(field, re);
                }
            }
        }
        let mut items = Vec::new();
        let mut budget = REPLY_LIMIT;
        for hit in hits.into_iter().skip(from).take(size) {
            let mut item = json!({"_index":name,"_id":hit.id,"_score":null});
            if let Some((field, _)) = &sort {
                item["sort"] = json!([hit.source[field]])
            } else {
                item["_score"] = json!(hit.score)
            }
            if body["_source"] != false {
                item["_source"] = documents::project(hit.source, &body["_source"])?
            }
            for (field, re) in &highlights {
                if let Some(raw) = hit.source[*field].as_str().filter(|s| re.is_match(s)) {
                    item["highlight"][*field] = json!([re.replace_all(raw, "<em>$1</em>")]);
                }
            }
            charge(&mut budget, &item)?;
            items.push(item);
        }
        result["hits"] =
            json!({"total":{"value":total,"relation":"eq"},"max_score":max,"hits":items});
        result["took"] = json!(start.elapsed().as_millis());
        ok(result)
    }
}
