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

//! Numeric reductions keep one accumulator per field. Terms are counted
//! exactly in sorted runs, merging equal keys before choosing top buckets.
use super::*;
use std::fs::File;
use std::io::{BufReader, BufWriter, Seek, Write};

type Pair = (String, u64);
type Run = Box<dyn Iterator<Item = Result<Pair>>>;
fn read_run(mut file: File) -> Result<Run> {
    file.rewind().map_err(internal)?;
    Ok(Box::new(
        serde_json::Deserializer::from_reader(BufReader::new(file))
            .into_iter::<Pair>()
            .map(|r| r.map_err(internal)),
    ))
}
fn write_run(items: impl Iterator<Item = Result<Pair>>) -> Result<File> {
    let mut out = BufWriter::new(tempfile::tempfile().map_err(internal)?);
    for pair in items {
        serde_json::to_writer(&mut out, &pair?).map_err(internal)?;
        out.write_all(b"\n").map_err(internal)?;
    }
    out.into_inner().map_err(internal)
}
fn merge(mut a: Run, mut b: Run) -> Result<File> {
    let mut left = a.next().transpose()?;
    let mut right = b.next().transpose()?;
    write_run(std::iter::from_fn(move || {
        let take_left = match (&left, &right) {
            (None, None) => return None,
            (Some((x, _)), Some((y, _))) => x <= y,
            _ => left.is_some(),
        };
        Some((|| {
            let (slot, run) = if take_left {
                (&mut left, &mut a)
            } else {
                (&mut right, &mut b)
            };
            let mut item = slot.take().expect("chosen run");
            *slot = run.next().transpose()?;
            if take_left && right.as_ref().is_some_and(|(k, _)| *k == item.0) {
                item.1 += right.take().expect("equal key").1;
                right = b.next().transpose()?;
            }
            Ok(item)
        })())
    }))
}

#[derive(Default)]
struct Terms {
    map: BTreeMap<String, u64>,
    bytes: usize,
    levels: Vec<Option<File>>,
}
impl Terms {
    fn push(&mut self, v: &V) -> Result<()> {
        let key = v.to_string();
        self.bytes += key.len();
        *self.map.entry(key).or_default() += 1;
        if self.map.len() >= 4096 || self.bytes >= 1024 * 1024 {
            let mut file = write_run(std::mem::take(&mut self.map).into_iter().map(Ok))?;
            self.bytes = 0;
            for level in &mut self.levels {
                match level.take() {
                    Some(old) => file = merge(read_run(old)?, read_run(file)?)?,
                    None => {
                        *level = Some(file);
                        return Ok(());
                    }
                }
            }
            self.levels.push(Some(file));
        }
        Ok(())
    }
    fn finish(self, size: usize) -> Result<V> {
        let mut items: Run = Box::new(self.map.into_iter().map(Ok));
        for file in self.levels.into_iter().flatten() {
            items = read_run(merge(items, read_run(file)?)?)?;
        }
        let mut buckets = Vec::new();
        let mut total = 0;
        let order = |a: &(V, u64), b: &(V, u64)| b.1.cmp(&a.1).then_with(|| query::cmp(&a.0, &b.0));
        for pair in items {
            let (key, n) = pair?;
            total += n;
            buckets.push((serde_json::from_str(&key).map_err(internal)?, n));
            if buckets.len() > 2 * size {
                buckets.select_nth_unstable_by(size, order);
                buckets.truncate(size);
            }
        }
        buckets.sort_by(order);
        let items = buckets
            .into_iter()
            .take(size)
            .map(|(v, n)| {
                total -= n;
                json!({"key":v,"doc_count":n})
            })
            .collect::<Vec<_>>();
        Ok(json!({"buckets":items,"doc_count_error_upper_bound":0,"sum_other_doc_count":total}))
    }
}
struct Reduction<'a> {
    name: &'a str,
    field: &'a str,
    kind: &'a str,
    size: usize,
    terms: Terms,
    count: u64,
    min: f64,
    max: f64,
    sum: f64,
}
pub(super) struct Plan<'a>(Option<Vec<Reduction<'a>>>);
impl<'a> Plan<'a> {
    pub fn compile(spec: Option<&'a V>) -> Result<Self> {
        let Some(spec) = spec else {
            return Ok(Self(None));
        };
        let mut fields = Vec::new();
        for (name, entry) in object(spec)? {
            let (kind, opts) = single(entry)?;
            if !matches!(kind, "terms" | "avg" | "stats" | "max" | "min" | "sum") {
                return Err(bad("unsupported aggregation"));
            }
            let size = opts["size"].as_u64().unwrap_or(10);
            if size > 10000 {
                return Err(bad("aggregation window exceeds 10000"));
            }
            fields.push(Reduction {
                name,
                field: required(&opts["field"])?,
                kind,
                size: size as usize,
                terms: Terms::default(),
                count: 0,
                min: f64::INFINITY,
                max: f64::NEG_INFINITY,
                sum: 0.,
            });
        }
        Ok(Self(Some(fields)))
    }
    pub fn observe(&mut self, doc: &V) -> Result<()> {
        for r in self.0.iter_mut().flatten() {
            let v = &doc[r.field];
            if v.is_null() {
                continue;
            }
            if r.kind == "terms" {
                if let Some(values) = v.as_array() {
                    // Bucket counts are per document. Borrow keys for this row only.
                    let mut seen = BTreeSet::new();
                    for item in values {
                        if item.as_str().is_some_and(|text| seen.insert(text)) {
                            r.terms.push(item)?;
                        }
                    }
                } else {
                    r.terms.push(v)?;
                }
                continue;
            }
            let x = v
                .as_f64()
                .ok_or_else(|| bad("expected numeric aggregation field"))?;
            r.count += 1;
            r.min = r.min.min(x);
            r.max = r.max.max(x);
            r.sum += x;
        }
        Ok(())
    }
    pub fn finish(self) -> Result<Option<V>> {
        let Some(fields) = self.0 else {
            return Ok(None);
        };
        let mut out = json!({});
        for r in fields {
            let avg = r.sum / r.count as f64;
            out[r.name] = match r.kind {
                "terms" => r.terms.finish(r.size)?,
                "stats" => json!({"count":r.count,"min":r.min,"max":r.max,"sum":r.sum,"avg":avg}),
                _ => json!({"value":match r.kind{"min"=>r.min,"max"=>r.max,"sum"=>r.sum,_=>avg}}),
            };
        }
        Ok(Some(out))
    }
}
