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

fn books() -> Index {
    let mut idx = Index::default();
    idx.meta.mapping = json!({"properties":{"name":{"type":"text"},"price":{"type":"long"}}});
    for (seq, (name, price)) in [("one two", 100), ("one", 20), ("two", 80)]
        .into_iter()
        .enumerate()
    {
        idx.docs.insert(
            seq.to_string(),
            Doc {
                source: Some(json!({"name":name,"price":price})),
                version: 1,
                seq: seq as u64,
            },
        );
    }
    idx
}

#[test]
fn score_and_filter_use_real_documents() {
    let idx = books();
    let (_,body)=idx.search("books",json!({"query":{"bool":{"must":{"match":{"name":"ONE two"}},"filter":{"range":{"price":{"gt":30}}}}}}),&Params::new(),false).unwrap();
    let hits = &body["hits"]["hits"];
    assert_eq!(body["hits"]["total"]["value"], 2);
    assert_eq!(hits[0]["_id"], "0");
    assert!(hits[0]["_score"].as_f64().unwrap() > hits[1]["_score"].as_f64().unwrap());
}

#[test]
fn page_keeps_total_and_aggregate_over_all_matches() {
    let (_,body)=books().search("books",json!({"sort":[{"price":"desc"}],"search_after":[100],"size":1,"aggs":{"s":{"sum":{"field":"price"}}}}),&Params::new(),false).unwrap();
    assert_eq!(body["hits"]["total"]["value"], 3);
    assert_eq!(body["hits"]["hits"][0]["_id"], "2");
    assert_eq!(body["aggregations"]["s"]["value"], 200.);
}

#[test]
fn unsupported_queries_fail_even_without_documents() {
    let idx = Index::default();
    for q in [
        json!({"unsupported":{}}),
        json!({"bool":{"filter":{"bad":{}}}}),
        json!({"range":{"n":{"typo":1}}}),
        json!({"term":{}}),
    ] {
        assert_eq!(idx.validate(&q).unwrap_err().0, 400);
    }
}

#[test]
fn analyzer_offsets_count_utf16_units() {
    let (_, body) = query::analyze(&json!({"text":"🦀 One 二"})).unwrap();
    assert_eq!(body["tokens"][0]["start_offset"], 3);
    assert_eq!(body["tokens"][1]["end_offset"], 8);
}

#[test]
fn missing_source_projection_and_metadata() {
    let (code, body) = books()
        .get(
            "books",
            "1",
            &Params::from([("_source_includes".into(), "price".into())]),
            false,
        )
        .unwrap();
    assert_eq!(code, 200);
    assert_eq!(body["_source"], json!({"price":20}));
    assert_eq!(
        books()
            .get("books", "missing", &Params::new(), false)
            .unwrap()
            .0,
        404
    );
}

#[test]
fn names_and_limits_are_enforced() {
    for name in ["", "_private", "..", "a/b", "UpperCase"] {
        assert!(valid_name(name).is_err())
    }
    let mut remaining = 3;
    charge(&mut remaining, &json!("x")).unwrap();
    assert_eq!(charge(&mut remaining, &V::Null).unwrap_err().0, 413);
}
