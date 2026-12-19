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

pub(super) fn cmp(a: &V, b: &V) -> Ordering {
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
    if s.contains(" OR ") {
        if s.matches(" OR ").count() >= 64 {
            return Err(bad("too many query terms"));
        }
        let choices = s
            .split(" OR ")
            .map(|part| conjunction(part, &fields))
            .collect::<Result<Vec<_>>>()?;
        return Ok(json!({"bool":{"should":choices}}));
    }
    conjunction(s, &fields)
}

fn conjunction(s: &str, fields: &[String]) -> Result<V> {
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

// Resolve once per query. A negative percentage subtracts the rounded-down
// number of allowed misses, so -25% and 75% differ for five clauses.
fn minimum_should_match(spec: Option<&V>, count: usize) -> Result<usize> {
    let invalid = || parse("invalid minimum_should_match");
    let Some(spec) = spec else { return Ok(0) };
    let count = count as i64;
    let apply = |n: i32, percent: bool| {
        let n = i64::from(n);
        let amount = if percent { count * n / 100 } else { n };
        (if n < 0 { count + amount } else { amount }).max(0) as usize
    };
    if let Some(n) = spec.as_i64() {
        return Ok(apply(i32::try_from(n).map_err(|_| invalid())?, false));
    }
    let text = required(spec)?.trim();
    let threshold = |rule: &str| -> Result<usize> {
        let raw = rule.strip_suffix('%');
        let n = raw.unwrap_or(rule).parse::<i32>().map_err(|_| invalid())?;
        Ok(apply(n, raw.is_some()))
    };
    if !text.contains('<') {
        return threshold(text);
    }
    let mut minimum = count as usize;
    for condition in text.split_whitespace() {
        let (limit, rule) = condition.split_once('<').ok_or_else(invalid)?;
        let limit = limit.parse::<u32>().map_err(|_| invalid())?;
        let target = threshold(rule)?;
        if count > i64::from(limit) {
            minimum = target;
        }
    }
    Ok(minimum)
}

// Translate wildcard syntax once. Backslashes quote the next character,
// and a question mark consumes one Unicode scalar, including a newline.
fn term_pattern(kind: &str, input: &str, insensitive: bool) -> Result<Regex> {
    let mut pattern = String::from(r"\A");
    let mut chars = input.chars();
    while let Some(c) = chars.next() {
        let literal = match (kind, c) {
            ("wildcard", '*') => {
                pattern.push_str(".*");
                continue;
            }
            ("wildcard", '?') => {
                pattern.push('.');
                continue;
            }
            ("wildcard", '\\') => chars.next().unwrap_or('\\'),
            _ => c,
        };
        if insensitive && literal.is_ascii_alphabetic() {
            pattern.extend([
                '[',
                literal.to_ascii_lowercase(),
                literal.to_ascii_uppercase(),
                ']',
            ]);
        } else {
            if r"\.+*?()|[]{}^$".contains(literal) {
                pattern.push('\\');
            }
            pattern.push(literal);
        }
    }
    if kind != "prefix" {
        pattern.push_str(r"\z");
    }
    regex::RegexBuilder::new(&pattern)
        .dot_matches_new_line(true)
        .build()
        .map_err(|_| parse("invalid pattern"))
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
            "constant_score" => {
                if object(arg)?
                    .keys()
                    .any(|k| !matches!(k.as_str(), "filter" | "boost"))
                {
                    return Err(parse("unknown constant_score option"));
                }
                let boost = match arg.get("boost") {
                    None => 1.0,
                    Some(n) => n
                        .as_f64()
                        .filter(|v| *v >= 0.0 && *v <= f64::from(f32::MAX))
                        .ok_or_else(|| parse("invalid constant_score boost"))?,
                };
                let predicate = self.compile(&arg["filter"])?;
                return Ok(Box::new(move |id, source| {
                    predicate(id, source).map(|_| boost)
                }));
            }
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
                let pure = !should.is_empty() && must.is_empty() && filters.is_empty();
                let minimum = minimum_should_match(arg.get("minimum_should_match"), should.len())?
                    .max(usize::from(pure));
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
                return Ok(filter(move |_, s| {
                    clauses(&s[&f]).iter().any(|v| !v.is_null())
                }));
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
                    return Ok(filter(move |_, s| {
                        clauses(&s[&field]).iter().any(|v| *v == text)
                    }));
                }
                let match_empty = match value.get("zero_terms_query") {
                    None => false,
                    Some(v) if v == "none" => false,
                    Some(v) if v == "all" => true,
                    _ => return Err(parse("invalid zero_terms_query")),
                };
                let words = tokens(text);
                if words.is_empty() {
                    return Ok(filter(move |_, _| match_empty));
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
                // A single analyzed token is a term, with no optional clauses.
                let minimum = if phrase || all || words.len() == 1 {
                    words.len()
                } else {
                    minimum_should_match(value.get("minimum_should_match"), words.len())?.max(1)
                };
                let mut df = vec![0u64; words.len()];
                let (mut n, mut length) = (0u64, 0usize);
                for entry in self.index.rows() {
                    let entry = entry?;
                    let Some(d) = entry.doc().source.as_ref() else {
                        continue;
                    };
                    // Count each term once per document regardless of how many
                    // values contain it. The compiler caps queries at 64 tokens.
                    let mut seen = 0u64;
                    let mut present = false;
                    for raw in clauses(&d[&field]).iter().filter_map(V::as_str) {
                        let terms = tokens(raw);
                        present = true;
                        length += terms.len();
                        for (i, w) in words.iter().enumerate() {
                            let bit = 1u64 << i;
                            if seen & bit == 0 && terms.contains(w) {
                                df[i] += 1;
                                seen |= bit;
                            }
                        }
                    }
                    n += u64::from(present);
                }
                let avg = length as f64 / n.max(1) as f64;
                Ok(Box::new(move |_, s| {
                    let mut frequencies = [0u32; 64];
                    let mut field_len = 0;
                    let mut phrase_found = false;
                    for raw in clauses(&s[&field]).iter().filter_map(V::as_str) {
                        let terms = tokens(raw);
                        field_len += terms.len() as u32;
                        for (i, w) in words.iter().enumerate() {
                            frequencies[i] += terms.iter().filter(|t| *t == w).count() as u32;
                        }
                        // A phrase cannot cross from one ingredient to another.
                        if phrase
                            && terms.windows(words.len()).any(|window| {
                                window.iter().zip(&words).enumerate().all(|(i, (v, w))| {
                                    if prefix && i + 1 == words.len() {
                                        v.starts_with(w)
                                    } else {
                                        v == w
                                    }
                                })
                            })
                        {
                            phrase_found = true;
                        }
                    }
                    if phrase && !phrase_found {
                        return None;
                    }
                    let mut score = 0.;
                    let mut matched = 0;
                    for (&tf, &frequency) in frequencies.iter().zip(&df) {
                        matched += usize::from(tf > 0);
                        score +=
                            bm25_score(tf, frequency, n, field_len, avg, &Bm25Params::default());
                    }
                    (matched >= minimum || phrase).then_some(score)
                }))
            }
            "term" | "terms" | "prefix" | "wildcard" => {
                let insensitive = value
                    .get("case_insensitive")
                    .map(|flag| {
                        flag.as_bool()
                            .ok_or_else(|| parse("case_insensitive must be boolean"))
                    })
                    .transpose()?
                    .unwrap_or(false);
                let pattern =
                    if matches!(kind, "wildcard" | "prefix") || (kind == "term" && insensitive) {
                        let input = value
                            .get("value")
                            .or_else(|| value.get(kind))
                            .unwrap_or(value);
                        Some(term_pattern(kind, required(input)?, insensitive)?)
                    } else {
                        None
                    };
                let wanted = if pattern.is_some() {
                    Vec::new()
                } else if kind == "terms" {
                    array(value)?.clone()
                } else {
                    vec![value.get("value").unwrap_or(value).clone()]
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
                    clauses(v).iter().any(|v| {
                        if text_field {
                            v.as_str()
                                .is_some_and(|t| tokens(t).iter().any(|word| test(&json!(word))))
                        } else {
                            !v.is_null() && test(v)
                        }
                    })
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
                    clauses(&s[&field]).iter().any(|v| {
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

// The heap root is the worst retained candidate. A cursor uses the same
// comparison as admission, including the tie breaker for equal sort values.
struct Hit<'a> {
    ordinal: usize,
    row: scan::Entry<'a>,
    score: f64,
    sort: Option<(&'a str, bool)>,
    by_doc: Option<bool>,
}
impl Hit<'_> {
    fn source(&self) -> &V {
        self.row.doc().source.as_ref().expect("live hit")
    }
}
impl PartialEq for Hit<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Hit<'_> {}
impl PartialOrd for Hit<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Hit<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        if let Some(desc) = self.by_doc {
            return if desc {
                other.ordinal.cmp(&self.ordinal)
            } else {
                self.ordinal.cmp(&other.ordinal)
            };
        }
        match self.sort {
            Some((field, true)) => cmp(&other.source()[field], &self.source()[field]),
            Some((field, false)) => cmp(&self.source()[field], &other.source()[field]),
            None => other.score.total_cmp(&self.score),
        }
        .then_with(|| self.row.id().cmp(other.row.id()))
    }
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
        self.search_view(name, &mut body, p, count, false)
    }

    pub(super) fn search_view(
        &self,
        name: &str,
        body: &mut V,
        p: &Params,
        count: bool,
        pinned: bool,
    ) -> Reply {
        let start = Instant::now();
        for option in object(body)?.keys() {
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
                    | "track_total_hits"
            ) {
                return Err(bad("unsupported search option"));
            }
        }
        let track_total = match body.get("track_total_hits") {
            None => true,
            Some(V::Bool(enabled)) if !count => *enabled,
            _ => return Err(bad("track_total_hits requires a boolean on search")),
        };
        if let Some(q) = p.get("q") {
            body["query"] = json!({"query_string":{"query":q}})
        }
        if let Some(sort) = p.get("sort") {
            body["sort"] = json!(sort)
        }
        let mut compiler = Compiler::new(self);
        let predicate = compiler.compile(body.get("query").unwrap_or(&json!({"match_all":{}})))?;
        let mut sort = sort_field(&body["sort"])?;
        let by_doc = if pinned
            && sort
                .as_ref()
                .is_some_and(|(field, _)| field == "_shard_doc")
        {
            sort.take().map(|(_, desc)| desc)
        } else {
            None
        };
        let from = page(body, "from", p, 0)?;
        let size = page(body, "size", p, 10)?;
        let window = from.saturating_add(size);
        if window > 10000 {
            return Err(bad("result window exceeds 10000"));
        }
        let order = sort.as_ref().map(|(field, desc)| (field.as_str(), *desc));
        fn candidate<'a>(
            ordinal: usize,
            row: scan::Entry<'a>,
            predicate: &Predicate,
            sort: Option<(&'a str, bool)>,
            by_doc: Option<bool>,
        ) -> Option<Hit<'a>> {
            let score = predicate(row.id(), row.doc().source.as_ref()?)?;
            Some(Hit {
                ordinal,
                row,
                score,
                sort,
                by_doc,
            })
        }
        let after = body.get("search_after").map(array).transpose()?;
        let boundary = if let Some(values) = after {
            if from != 0 {
                return Err(bad("search_after with offset"));
            }
            if pinned {
                if values.len() != 1 + usize::from(sort.is_some()) {
                    return Err(bad("invalid point-in-time cursor"));
                }
                let ordinal = values
                    .last()
                    .and_then(V::as_u64)
                    .ok_or_else(|| bad("missing shard document"))?;
                let mut cursor = None;
                for (i, row) in self.rows().enumerate() {
                    let row = row?;
                    if i as u64 == ordinal {
                        cursor = candidate(i, row, &predicate, order, by_doc).filter(|h| {
                            order.is_none_or(|(field, _)| h.source()[field] == values[0])
                        });
                        break;
                    }
                }
                Some(cursor.ok_or_else(|| bad("cursor outside this result"))?)
            } else {
                if values.len() != 1 || sort.is_none() {
                    return Err(bad("expected one search_after value and a sort field"));
                }
                None
            }
        } else {
            None
        };
        let mut aggs =
            aggregation::Plan::compile(body.get("aggs").or_else(|| body.get("aggregations")))?;
        let mut total = 0_u64;
        let mut hits = std::collections::BinaryHeap::new();
        let mut peak = None::<f64>;
        for (ordinal, row) in self.rows().enumerate() {
            let Some(hit) = candidate(ordinal, row?, &predicate, order, by_doc) else {
                continue;
            };
            if track_total {
                total += 1;
            }
            if count {
                continue;
            }
            if order.is_some_and(|(field, _)| hit.source()[field].is_array()) {
                return Err(bad("sorting on a multi-valued field is unsupported"));
            }
            aggs.observe(hit.source())?;
            if size == 0 {
                continue;
            }
            peak = Some(peak.map_or(hit.score, |s| s.max(hit.score)));
            if boundary.as_ref().is_some_and(|b| hit <= *b) {
                continue;
            }
            if let (false, Some(values), Some((field, desc))) = (pinned, after, order) {
                let ord = cmp(&hit.source()[field], &values[0]);
                if !(if desc { ord.is_lt() } else { ord.is_gt() }) {
                    continue;
                }
            }
            if hits.len() < window {
                hits.push(hit)
            } else if let Some(mut last) = hits.peek_mut() {
                if hit < *last {
                    *last = hit
                }
            }
        }
        let mut shards = shards();
        shards["skipped"] = json!(0);
        if count {
            return ok(json!({"count":total,"_shards":shards}));
        }
        let mut result = json!({"_shards":shards,"timed_out":false});
        if let Some(values) = aggs.finish()? {
            result["aggregations"] = values;
        }
        let hits = hits.into_sorted_vec();
        let skip = from;
        let max = if sort.is_some() {
            V::Null
        } else if by_doc.is_some() {
            json!(hits.first().map(|h| h.score))
        } else {
            json!(peak)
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
        for hit in hits.into_iter().skip(skip).take(size) {
            let mut item = json!({"_index":name,"_id":hit.row.id(),"_score":null});
            if let Some((field, _)) = &sort {
                item["sort"] = json!([hit.source()[field]])
            } else {
                item["_score"] = json!(hit.score)
            }
            if pinned {
                if let Some(values) = item["sort"].as_array_mut() {
                    values.push(json!(hit.ordinal));
                } else {
                    item["sort"] = json!([hit.ordinal]);
                }
            }
            for (field, re) in &highlights {
                if let Some(raw) = hit.source()[*field].as_str().filter(|s| re.is_match(s)) {
                    item["highlight"][*field] = json!([re.replace_all(raw, "<em>$1</em>")]);
                }
            }
            if body["_source"] != false {
                item["_source"] = match hit.row {
                    scan::Entry::Stored(_, doc) => {
                        documents::project_owned(doc.source.expect("live hit"), &body["_source"])?
                    }
                    scan::Entry::Local(_, doc) => documents::project(
                        doc.source.as_ref().expect("live hit"),
                        &body["_source"],
                    )?,
                };
            }
            charge(&mut budget, &item)?;
            items.push(item);
        }
        result["hits"] = json!({"max_score":max});
        if track_total {
            result["hits"]["total"] = json!({"value":total,"relation":"eq"});
        }
        result["hits"]["hits"] = V::Array(items);
        result["took"] = json!(start.elapsed().as_millis());
        ok(result)
    }
}

impl Index {
    pub(super) fn explain(&self, name: &str, id: &str, query: &V) -> Reply {
        let predicate = Compiler::new(self).compile(query)?;
        let loaded = self.fetch(id)?;
        let doc = self
            .docs
            .get(id)
            .or(loaded.as_ref())
            .and_then(|doc| doc.source.as_ref())
            .ok_or_else(|| error(404, "document_missing_exception", "document missing"))?;
        let score = predicate(id, doc);
        ok(
            json!({"_index":name,"_id":id,"matched":score.is_some(),"explanation":{"value":score.unwrap_or_default(),"description":single(query)?.0,"details":[]}}),
        )
    }
}

// The catalog lives for one request. Only the staged SSTable rows cross
// the commit boundary, so reindex can serialize directly from borrowed sources.
impl Catalog {
    pub(super) fn reindex_targets<'a>(&self, body: &'a V) -> Result<(Arc<str>, &'a str)> {
        if object(body)?.len() != 2
            || single(&body["source"])?.0 != "index"
            || single(&body["dest"])?.0 != "index"
        {
            return Err(bad("expected only source.index and dest.index"));
        }
        let source = self.resolve(required(&body["source"]["index"])?)?;
        let dest = required(&body["dest"]["index"])?;
        valid_name(dest)?;
        if self.resolve(dest).is_ok() {
            return Err(bad("reindex requires a new destination"));
        }
        Ok((source, dest))
    }
    pub(super) fn reindex(&mut self, body: &V) -> Reply {
        let start = Instant::now();
        let (source, dest) = self.reindex_targets(body)?;
        let idx = &self.indexes[&source];
        // Serialize the borrowed mapping once, without carrying aliases to the destination.
        #[derive(Serialize)]
        struct Destination<'a> {
            mapping: &'a V,
            aliases: [String; 0],
            sequence: u64,
            bucket: Option<String>,
        }
        let bucket = self.store.begin_generation(dest);
        let mut n = 0;
        for entry in idx.rows() {
            let entry = entry?;
            let (id, row) = (entry.id(), entry.doc());
            let Some(src) = row.source.as_ref() else {
                continue;
            };
            let doc = Doc {
                source: Some(src),
                version: 1,
                seq: n,
            };
            self.store
                .stage(dest, id, serde_json::to_vec(&doc).map_err(internal)?)?;
            n += 1;
        }
        self.store.finish_generation()?;
        let mapping = Destination {
            mapping: &idx.meta.mapping,
            aliases: [],
            sequence: n,
            bucket,
        };
        self.store.save(
            dest,
            vec![("", Some(serde_json::to_vec(&mapping).map_err(internal)?))],
        )?;
        let mut result = batch_stats(start, n, false);
        result["created"] = n.into();
        ok(result)
    }

    pub(super) fn mutate_matching(&mut self, name: &str, body: &V, delete: bool) -> Reply {
        let start = Instant::now();
        let (key, query) = single(body)?;
        if key != "query" {
            return Err(bad("an explicit query is required"));
        }
        let idx = self
            .indexes
            .get_mut(name)
            .ok_or_else(|| bad("index missing"))?;
        let matches = Compiler::new(idx).compile(query)?;
        let mut n = 0;
        let mut next = idx.checkpoint()?;
        if let Some(source) = &idx.reader {
            let bucket = self.store.begin_generation(name);

            for entry in source.iter() {
                let scan::Entry::Stored(id, mut row) = entry? else {
                    unreachable!()
                };
                if row
                    .source
                    .as_ref()
                    .is_some_and(|v| matches(&id, v).is_some())
                {
                    if delete {
                        row.source = None;
                    }
                    row.version += 1;
                    row.seq = next;
                    next += 1;

                    n += 1;
                }
                self.store
                    .stage(name, &id, serde_json::to_vec(&row).map_err(internal)?)?;
            }
            self.store.finish_generation()?;
            let old = idx.meta.bucket.take().unwrap_or_else(|| name.into());
            self.store.retired = Some(store::Retired {
                name: name.into(),
                bucket: old,
                source: Arc::clone(source),
            });
            idx.meta.bucket = bucket;
        }
        for (id, row) in &mut idx.docs {
            let Some(source) = row.source.as_ref() else {
                continue;
            };
            if matches(id, source).is_none() {
                continue;
            }
            if delete {
                row.source = None;
            }
            row.version += 1;
            row.seq = next;
            next += 1;
            self.store.save(
                name,
                vec![(id, Some(serde_json::to_vec(row).map_err(internal)?))],
            )?;
            n += 1;
        }
        idx.meta.sequence = Some(next);
        idx.dirty = n > 0 || idx.reader.is_some();
        let mut result = batch_stats(start, n, delete);
        if !delete {
            result["updated"] = n.into();
        }
        ok(result)
    }
}

fn batch_stats(start: Instant, n: u64, delete: bool) -> V {
    let mut result = json!({"took":start.elapsed().as_millis(),"timed_out":false,"total":n,"deleted":if delete {n}else{0},"batches":u64::from(n>0),"version_conflicts":0,"noops":0,"retries":{"bulk":0,"search":0},"throttled_millis":0,"requests_per_second":-1.0,"throttled_until_millis":0,"failures":[]});
    if !delete {
        result["updated"] = 0.into();
    }
    result
}

impl Index {
    pub(super) fn completed_search(&self, name: &str, body: V) -> Reply {
        let start = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(internal)?
            .as_millis();
        let elapsed = Instant::now();
        let (_, response) = self.search(name, body, &Params::default(), false)?;
        let mut result = json!({"start_time_in_millis":start,"completion_time_in_millis":start+elapsed.elapsed().as_millis(),"expiration_time_in_millis":start+432000000,"is_partial":false,"is_running":false});
        result["response"] = response;
        ok(result)
    }

    pub(super) fn terms(&self, body: &V) -> Reply {
        if object(body)?
            .keys()
            .any(|key| !matches!(key.as_str(), "field" | "string" | "size"))
        {
            return Err(bad("unsupported terms option"));
        }
        let field = required(&body["field"])?;
        let prefix = body.get("string").map(required).transpose()?.unwrap_or("");
        let limit = body
            .get("size")
            .map(|v| {
                v.as_u64()
                    .filter(|n| *n <= 10000)
                    .ok_or_else(|| bad("invalid terms size"))
            })
            .transpose()?
            .unwrap_or(10) as usize;
        let mut terms = BTreeSet::default();
        if self.meta.mapping["properties"][field]["type"] == "keyword" {
            for row in self.rows() {
                let row = row?;
                let Some(value) = row
                    .doc()
                    .source
                    .as_ref()
                    .and_then(|v| v.get(field))
                    .and_then(V::as_str)
                else {
                    continue;
                };
                if value.starts_with(prefix) {
                    terms.insert(value.to_owned());
                    if terms.len() > limit {
                        terms.pop_last();
                    }
                }
            }
        }
        ok(json!({"_shards":shards(),"complete":true,"terms":terms}))
    }

    pub(super) fn vectors(&self, name: &str, id: &str) -> Reply {
        let start = Instant::now();
        let mut result = json!({"_index":name,"_id":id,"found":false});
        let loaded = self.fetch(id)?;
        if let Some(doc) = self
            .docs
            .get(id)
            .or(loaded.as_ref())
            .filter(|d| d.source.is_some())
        {
            let mut fields = json!({});
            let mut budget = REPLY_LIMIT;
            for (field, value) in object(doc.source.as_ref().expect("live document"))? {
                let Some(text) = value.as_str() else { continue };
                let mut terms = json!({});
                let mut add = |word: &str| -> Result<()> {
                    let freq = &mut terms[word]["term_freq"];
                    *freq = (freq.as_u64().unwrap_or(0) + 1).into();
                    Ok(())
                };
                match self.meta.mapping["properties"][field]["type"].as_str() {
                    Some("keyword") => add(text)?,
                    Some("text") => {
                        for word in tokens(text) {
                            add(&word)?
                        }
                    }
                    _ => continue,
                }
                charge(&mut budget, &terms)?;
                fields[field]["terms"] = terms;
            }
            result["term_vectors"] = fields;
            result["_version"] = doc.version.into();
            result["found"] = true.into();
        }
        result["took"] = json!(start.elapsed().as_millis());
        ok(result)
    }

    pub(super) fn multi_vectors(&self, name: &str, body: &V) -> Reply {
        if single(body)?.0 != "ids" {
            return Err(bad("expected ids"));
        }
        let mut result = json!({"docs":[]});
        let mut budget = REPLY_LIMIT;
        for id in array(&body["ids"])? {
            let (_, doc) = self.vectors(name, required(id)?)?;
            charge(&mut budget, &doc)?;
            result["docs"].as_array_mut().expect("docs array").push(doc);
        }
        ok(result)
    }
}
