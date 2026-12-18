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

fn library() -> Catalog {
    let mut cat = store::Store::load(None).unwrap();
    cat.indexes.insert("library".into(), books());
    cat
}

#[test]
fn alternate_alias_and_refresh_routes() {
    let mut cat = library();
    let p = Params::default();
    cat.dispatch("POST", "/library/_aliases/reading", &p, b"")
        .unwrap();
    cat.dispatch("HEAD", "/library/_alias/reading", &p, b"")
        .unwrap();
    assert_eq!(
        cat.dispatch("GET", "/reading/_refresh", &p, b"").unwrap().1["_shards"]["successful"],
        1
    );
    cat.dispatch("DELETE", "/library/_aliases/reading", &p, b"")
        .unwrap();
    assert!(cat.resolve("reading").is_err());
}

#[test]
fn mapping_fields_and_fixed_settings() {
    let mut cat = library();
    let p = Params::default();
    cat.dispatch(
        "POST",
        "/library/_mapping",
        &p,
        br#"{"properties":{"year":{"type":"integer"}}}"#,
    )
    .unwrap();
    let field = cat
        .dispatch("GET", "/library/_mapping/field/year", &p, b"")
        .unwrap()
        .1;
    assert_eq!(
        field["library"]["mappings"]["year"]["mapping"]["year"]["type"],
        "integer"
    );
    let settings = cat
        .dispatch("GET", "/library/_settings/index.number_of_shards", &p, b"")
        .unwrap()
        .1;
    assert_eq!(
        settings["library"]["settings"]["index"],
        json!({"number_of_shards":"1"})
    );
    assert!(cat
        .dispatch(
            "PUT",
            "/library/_settings",
            &p,
            br#"{"index":{"number_of_replicas":1}}"#
        )
        .is_err());
    cat.dispatch(
        "PUT",
        "/library/_settings",
        &p,
        br#"{"index":{"number_of_replicas":0}}"#,
    )
    .unwrap();
}

#[test]
fn disabled_features_use_http_routing_errors() {
    for (method, path, status) in [
        ("POST", "/_security/user/jane", 400),
        ("GET", "/_ssl/certificates", 405),
        ("GET", "/_cat/ml/jobs", 400),
        ("GET", "/_ml/info", 405),
    ] {
        let error = library()
            .dispatch(method, path, &Params::default(), b"")
            .unwrap_err();
        assert_eq!(error.0, status);
        assert!(error.1.as_str().unwrap().contains(path));
    }
}

#[test]
fn explain_and_literal_template_use_index_predicates() {
    let mut cat = library();
    let p = Params::default();
    for (id, matched) in [("1", true), ("2", false)] {
        let reply = cat
            .dispatch(
                "POST",
                &format!("/library/_explain/{id}"),
                &p,
                br#"{"query":{"term":{"price":20}}}"#,
            )
            .unwrap()
            .1;
        assert_eq!(reply["matched"], matched);
    }
    let reply = cat
        .dispatch(
            "POST",
            "/library/_search/template",
            &p,
            br#"{"source":"{\"query\":{\"match_all\":{}}}"}"#,
        )
        .unwrap()
        .1;
    assert_eq!(reply["hits"]["total"]["value"], 3);
}

#[test]
fn cat_counts_and_aliases_derive_from_documents() {
    let mut cat = library();
    let p = Params::from([("format".into(), "json".into())]);
    cat.dispatch("DELETE", "/library/_doc/1", &Params::default(), b"")
        .unwrap();
    let count = cat
        .dispatch("GET", "/_cat/count/library", &p, b"")
        .unwrap()
        .1;
    assert_eq!(count[0]["count"], "2");
    let info = cat
        .dispatch("GET", "/_cat/indices/library", &p, b"")
        .unwrap()
        .1;
    assert_eq!(info[0]["docs.count"], "2");
    assert_eq!(info[0]["docs.deleted"], "1");
}

#[test]
fn required_bodies_precede_resource_lookups() {
    for (method, path) in [
        ("PUT", "/_connector/x/_configuration"),
        ("POST", "/_aliases"),
        ("GET", "/_sql/translate"),
        ("PUT", "/_snapshot/store"),
        ("POST", "/library/_rank_eval"),
        ("POST", "/_ingest/pipeline/test/_simulate"),
    ] {
        let Failure(status, err) = library()
            .dispatch(method, path, &Params::default(), b"")
            .unwrap_err();
        assert_eq!(
            (status, err["type"].as_str()),
            (400, Some("parse_exception")),
            "{path}"
        );
        assert_ne!(
            library()
                .dispatch(method, path, &Params::default(), b"{}")
                .unwrap_err()
                .1["type"],
            "parse_exception"
        );
    }
}

#[test]
fn reserved_resources_never_fall_through_to_document_indexes() {
    for (method, path, status, kind) in [
        (
            "GET",
            "/_snapshot/backup/snap",
            404,
            "repository_missing_exception",
        ),
        (
            "DELETE",
            "/_index_template/log",
            404,
            "index_template_missing_exception",
        ),
        (
            "GET",
            "/_transform/rollups",
            404,
            "resource_not_found_exception",
        ),
        (
            "PUT",
            "/_inference/unrecognized/model",
            400,
            "status_exception",
        ),
        (
            "POST",
            "/_inference/completion/model",
            400,
            "parse_exception",
        ),
        (
            "GET",
            "/_application/search_application/news",
            403,
            "security_exception",
        ),
        ("GET", "/_async_search/1", 400, "illegal_argument_exception"),
        (
            "POST",
            "/library/_field_caps",
            400,
            "action_request_validation_exception",
        ),
        (
            "GET",
            "/_data_stream/library",
            400,
            "illegal_argument_exception",
        ),
        ("GET", "/absent", 404, "index_not_found_exception"),
    ] {
        let Failure(code, err) = library()
            .dispatch(method, path, &Params::default(), b"")
            .unwrap_err();
        assert_eq!((code, err["type"].as_str()), (status, Some(kind)), "{path}");
    }
}

#[test]
fn rejected_admin_requests_do_not_stage_mutations() {
    let mut cat = library();
    for path in [
        "/_snapshot/abc",
        "/_aliases",
        "/_transform/test",
        "/_scripts/get",
    ] {
        assert!(cat
            .dispatch("PUT", path, &Params::default(), br#"{"type":"fs"}"#)
            .is_err());
    }
    assert!(cat.store.pending.is_empty());
    assert_eq!(cat.indexes.len(), 1);
}

#[test]
fn administrative_input_order_and_missing_resources() {
    for (method, path, kind) in [
        (
            "POST",
            "/_search/scroll/garbage_cursor",
            "illegal_argument_exception",
        ),
        ("PUT", "/_cluster/settings", "parse_exception"),
        (
            "PUT",
            "/_connector/_sync_job/job/_cancel",
            "resource_not_found_exception",
        ),
        (
            "PUT",
            "/_connector/_sync_job/job/_check_in",
            "resource_not_found_exception",
        ),
        ("POST", "/library/_downsample/daily", "parse_exception"),
        ("POST", "/_migration/reindex", "parse_exception"),
        (
            "POST",
            "/_index_template/_simulate/unknown",
            "illegal_argument_exception",
        ),
        (
            "GET",
            "/_nodes/_local/stats/jvm/docs",
            "illegal_argument_exception",
        ),
        (
            "GET",
            "/library/_mvt/name/0/0/0",
            "search_phase_execution_exception",
        ),
        ("PUT", "/_nodes/_local/shutdown", "parse_exception"),
        (
            "PUT",
            "/_slm/policy/daily/_execute",
            "illegal_argument_exception",
        ),
        (
            "PUT",
            "/_snapshot/store/base/_clone/other",
            "parse_exception",
        ),
        ("POST", "/_snapshot/store", "parse_exception"),
        ("PUT", "/_watcher/settings", "parse_exception"),
    ] {
        let err = library()
            .dispatch(method, path, &Params::default(), b"")
            .unwrap_err();
        assert_eq!(err.1["type"], kind, "{path}");
    }
}

#[test]
fn query_mutations_visit_only_matching_live_rows() {
    let mut cat = library();
    let params = Params::default();
    let reply = cat
        .dispatch(
            "POST",
            "/library/_update_by_query",
            &params,
            br#"{"query":{"term":{"price":100}}}"#,
        )
        .unwrap()
        .1;
    assert_eq!(reply["updated"], 1);
    assert_eq!(cat.indexes["library"].docs["0"].version, 2);
    assert_eq!(cat.indexes["library"].docs["1"].version, 1);
    let reply = cat
        .dispatch(
            "POST",
            "/library/_delete_by_query",
            &params,
            br#"{"query":{"range":{"price":{"gt":50}}}}"#,
        )
        .unwrap()
        .1;
    assert_eq!(reply["deleted"], 2);
    assert!(cat.indexes["library"].docs["1"].source.is_some());
    assert!(cat.indexes["library"].docs["0"].source.is_none());
    assert!(cat
        .dispatch("POST", "/library/_delete_by_query", &params, b"{}")
        .is_err());
    assert!(cat
        .dispatch(
            "POST",
            "/library/_update_by_query",
            &params,
            br#"{"script":"x"}"#
        )
        .is_err());
}

#[test]
fn reindex_stages_independent_destination_rows() {
    let mut cat = library();
    let reply = cat
        .dispatch(
            "POST",
            "/_reindex",
            &Params::default(),
            br#"{"source":{"index":"library"},"dest":{"index":"copy"}}"#,
        )
        .unwrap()
        .1;
    assert_eq!(reply["created"], 3);
    let copy = &cat.store.pending[&cluster::routing_key(Some("copy"))];
    assert_eq!(copy.len(), 3);
    let row = copy.values().next().unwrap();
    let doc: Doc =
        serde_json::from_slice(row.cells[0].1.value.as_ref().unwrap().as_slice()).unwrap();
    assert_eq!(doc.source.unwrap()["name"], "one two");
    assert_eq!(cat.indexes["library"].docs.len(), 3);
    assert!(cat
        .dispatch(
            "POST",
            "/_reindex",
            &Params::default(),
            br#"{"source":{"index":"library"},"dest":{"index":"library"}}"#
        )
        .is_err());
}

#[test]
fn terms_and_completed_search_use_live_fields() {
    let mut cat = library();
    let params = Params::default();
    cat.indexes.get_mut("library").unwrap().meta.mapping["properties"]["name"]["type"] =
        json!("keyword");
    let terms = cat
        .dispatch(
            "POST",
            "/library/_terms_enum",
            &params,
            br#"{"field":"name","string":"on"}"#,
        )
        .unwrap()
        .1;
    assert_eq!(terms["terms"], json!(["one", "one two"]));
    let result = cat
        .dispatch(
            "POST",
            "/library/_async_search",
            &params,
            br#"{"query":{"term":{"price":80}}}"#,
        )
        .unwrap()
        .1;
    assert_eq!(result["is_running"], false);
    assert_eq!(result["response"]["hits"]["total"]["value"], 1);
    let result = cat
        .dispatch(
            "POST",
            "/library/_mtermvectors",
            &params,
            br#"{"ids":["0","missing"]}"#,
        )
        .unwrap()
        .1;
    assert_eq!(
        result["docs"][0]["term_vectors"]["name"]["terms"]["one two"]["term_freq"],
        1
    );
    assert_eq!(result["docs"][1]["found"], false);
}

#[test]
fn index_inspection_uses_alias_target_and_live_counts() {
    let mut cat = library();
    let p = Params::default();
    cat.dispatch("PUT", "/library/_alias/public", &p, b"")
        .unwrap();
    let names = cat
        .dispatch("GET", "/_resolve/index/public", &p, b"")
        .unwrap()
        .1;
    assert_eq!(
        names["aliases"][0],
        json!({"name":"public","indices":["library"]})
    );
    let indices = cat
        .dispatch("GET", "/_resolve/index/library", &p, b"")
        .unwrap()
        .1;
    assert_eq!(indices["indices"][0]["aliases"], json!(["public"]));
    cat.dispatch("DELETE", "/library/_doc/1", &p, b"").unwrap();
    let stats = cat
        .dispatch("GET", "/public/_stats/_all", &p, b"")
        .unwrap()
        .1;
    assert_eq!(
        stats["indices"]["library"]["total"]["docs"],
        json!({"count":2,"deleted":1})
    );
    let health = cat
        .dispatch("GET", "/_cluster/health/public", &p, b"")
        .unwrap()
        .1;
    assert_eq!(health["active_shards"], 1);
    assert!(cat
        .dispatch("GET", "/_cluster/health/missing", &p, b"")
        .is_err());
}

#[test]
fn literal_columns_are_evaluated_and_unsupported_sql_fails() {
    for (route, stmt, key) in [
        ("/_sql", "SELECT -28 AS price, 9 AS quantity", "rows"),
        ("/_query", "ROW price = -28, quantity = 9", "values"),
    ] {
        let body = json!({"query":stmt});
        let result = library()
            .dispatch(
                "GET",
                route,
                &Params::default(),
                &serde_json::to_vec(&body).unwrap(),
            )
            .unwrap()
            .1;
        assert_eq!(result[key], json!([[-28, 9]]));
        assert_eq!(result["columns"][0]["name"], "price");
    }
    assert!(library()
        .dispatch(
            "GET",
            "/_sql",
            &Params::default(),
            br#"{"query":"SELECT 1 AS price FROM inventory"}"#
        )
        .is_err());
}

#[test]
fn aggregate_search_is_bounded_and_tombstones_stay_deleted() {
    let mut cat = library();
    let p = Params::default();
    cat.dispatch("DELETE", "/library/_doc/1", &p, b"").unwrap();
    let result = cat
        .dispatch(
            "POST",
            "/library/_rollup_search",
            &p,
            br#"{"size":0,"aggs":{"total":{"sum":{"field":"price"}}}}"#,
        )
        .unwrap()
        .1;
    assert_eq!(result["aggregations"]["total"]["value"], 180.0);
    assert!(cat
        .dispatch("POST", "/library/_rollup_search", &p, br#"{"size":4}"#)
        .is_err());
}

#[test]
fn index_lifecycle_describes_only_real_open_indices() {
    let mut cat = library();
    let p = Params::default();
    for path in ["_ilm/explain", "_lifecycle/explain"] {
        let data = cat
            .dispatch("GET", &format!("/library/{path}"), &p, b"")
            .unwrap()
            .1;
        assert_eq!(data["indices"]["library"]["managed"], false);
    }
    assert_eq!(
        cat.dispatch("POST", "/library/_open", &p, b"").unwrap().1["acknowledged"],
        true
    );
    assert!(cat.dispatch("POST", "/absent/_open", &p, b"").is_err());
    assert!(cat
        .dispatch("POST", "/library/_open", &p, br#"{"unexpected":true}"#)
        .is_err());
}

#[test]
fn cat_shards_uses_catalog_counts() {
    let mut cat = library();
    let p = Params::from([("format".into(), "json".into())]);
    let shards = cat
        .dispatch("GET", "/_cat/shards/library", &p, b"")
        .unwrap()
        .1;
    assert_eq!(shards[0]["docs"], "3");
    assert_eq!(shards[0]["index"], "library");
    let allocation = cat
        .dispatch("GET", "/_cat/allocation/_local", &p, b"")
        .unwrap()
        .1;
    assert_eq!(allocation[0]["shards"], "1");
}

#[test]
fn default_rollup_query_returns_live_hits() {
    let result = library()
        .dispatch("POST", "/library/_rollup_search", &Params::default(), b"")
        .unwrap()
        .1;
    assert_eq!(result["hits"]["hits"].as_array().unwrap().len(), 3);
}

#[test]
fn failed_bulk_patch_preserves_prior_fields_and_mapping() {
    let mut cat = library();
    let result=cat.dispatch("POST","/library/_bulk",&Params::default(),b"{\"update\":{\"_id\":\"1\"}}\n{\"doc\":{\"price\":\"invalid\",\"author\":\"Tom\"}}\n{\"update\":{\"_id\":\"1\"}}\n{\"doc\":{\"name\":\"new\"}}\n").unwrap().1;
    assert_eq!(result["items"][0]["update"]["status"], 400);
    assert_eq!(result["items"][1]["update"]["status"], 200);
    let idx = &cat.indexes["library"];
    assert_eq!(
        idx.docs["1"].source.as_ref().unwrap(),
        &json!({"price":20,"name":"new"})
    );
    assert!(idx.meta.mapping["properties"].get("author").is_none());
}

#[test]
fn preflight_denies_before_storage() {
    let mut auth = AuthContext {
        role: "a".into(),
        is_superuser: false,
        must_change_password: false,
    };
    let mut calls = 0;
    let mut attempt = |user: &AuthContext, path: &str| preflight(user, path).map(|_| calls += 1);
    assert_eq!(attempt(&auth, "/books/_pit").unwrap_err().0, 403);
    auth.is_superuser = true;
    auth.must_change_password = true;
    assert!(attempt(&auth, "/_cat/nodes").is_err());
    auth.must_change_password = false;
    for path in [
        "/_flush",
        "/books/_forcemerge",
        "/books,private/_refresh",
        "/%2A/_refresh",
        "/books/%5Fflush",
    ] {
        assert!(attempt(&auth, path).is_err(), "{path}");
    }
    assert_eq!(calls, 0);
    assert!(preflight(&auth, "/books/_refresh").is_ok());
    assert!(preflight(&auth, "/books/_doc/_flush").is_ok());
}

#[test]
fn pit_ties_keep_a_stable_cursor() {
    let mut index = Index::default();
    for seq in 0..41 {
        index.docs.insert(
            format!("{seq:02}"),
            Doc {
                source: Some(json!({"price":9})),
                version: 1,
                seq,
            },
        );
    }
    let snapshot = serde_json::to_vec(&index).unwrap();
    index.docs.remove("10");
    for sort in [json!(["price"]), json!(["_shard_doc"]), V::Null] {
        let view: Index = serde_json::from_slice(&snapshot).unwrap();
        let mut body = json!({"size":7,"sort":sort});
        let mut ids = Vec::new();
        for _ in 0..7 {
            let (_, mut result) = view
                .search_view("books", &mut body, &Params::new(), false, true)
                .unwrap();
            let hits = result["hits"]["hits"].as_array_mut().unwrap();
            assert_eq!(hits.len(), 7.min(41 - ids.len()));
            let Some(last) = hits.last_mut() else { break };
            body["search_after"] = last["sort"].take();
            ids.extend(hits.iter_mut().map(|hit| hit["_id"].take()));
        }
        assert_eq!(
            ids,
            (0..41)
                .map(|i| json!(format!("{i:02}")))
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn pit_expiry_is_bounded() {
    for invalid in ["-1", "0s", "301s", "1h", "9999999999999999999m", "1", ""] {
        assert!(cluster::lifetime(invalid).is_err());
    }
    assert_eq!(cluster::lifetime("5m").unwrap().as_secs(), 300);
    assert_eq!(cluster::lifetime("100ms").unwrap().as_millis(), 100);
}

#[test]
fn pool_projection_filters_real_names_and_never_reports_waits_as_rejections() {
    use ferrosa_common::task_pool::configure_blocking_capacity;
    let node = ferrosa_schema::NodeConfig::default();
    configure_blocking_capacity("search-probe", 3.try_into().unwrap()).unwrap();
    for name in ["search-probe", "missing,search-pro*", "search-prob%2A"] {
        let (_, v) = usage::pools(&node, name).unwrap();
        assert_eq!(v.as_array().unwrap().len(), 1);
        assert_eq!(v[0]["name"], "search-probe");
        assert_eq!(v[0]["size"], "3");
        assert_eq!(v[0]["queue"], "0");
        assert!(v[0].get("rejected").is_none());
    }
    assert_eq!(usage::pools(&node, "absent-pool").unwrap().1, json!([]));
    assert!(usage::pools(&node, "a,,b").is_err());
}

#[test]
fn local_usage_never_retains_a_document_or_index_label() {
    let node = ferrosa_schema::NodeConfig::default();
    let stats = usage::Usage::default();
    stats.record(&Method::POST, "/secret-books/_search");
    stats.record(&Method::GET, "/other/_search");
    stats.record(&Method::GET, "/secret-books/_doc/private-id");
    let (_, v) = stats.report(&node, "_all").unwrap();
    let counts = &v["nodes"][node.host_id.to_string()]["rest_actions"];
    assert_eq!(counts["search_action"], 2);
    assert_eq!(counts["get_action"], 1);
    assert!(!v.to_string().contains("secret-books"));
    assert!(!v.to_string().contains("private-id"));
    assert!(stats.report(&node, "bogus").is_err());
}

#[tokio::test]
async fn pool_waiter_is_visible_and_cancellation_clears_queue() {
    use ferrosa_common::task_pool::{configure_blocking_capacity, TaskPool};
    const NAME: &str = "test-search-pressure";
    configure_blocking_capacity(NAME, 1.try_into().unwrap()).unwrap();
    let node = ferrosa_schema::NodeConfig::default();
    let pool = TaskPool::current(NAME);
    let (release, blocked) = tokio::sync::oneshot::channel::<()>();
    let job = pool.spawn_blocking(move || blocked.blocking_recv()).await;
    {
        let mut waiting = std::pin::pin!(pool.spawn_blocking(|| {}));
        std::future::poll_fn(|cx| {
            use std::future::Future;
            assert!(waiting.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let (_, rows) = usage::pools(&node, NAME).unwrap();
        assert_eq!(rows[0]["queue"], pool.blocking_stats().waiting.to_string());
        assert_eq!(rows[0]["queue"], "1");
        assert_eq!(rows[0]["active"], "1");
    }
    release.send(()).unwrap();
    job.await.unwrap().unwrap();
    let (_, rows) = usage::pools(&node, NAME).unwrap();
    assert_eq!(rows[0]["queue"], "0");
    assert_eq!(rows[0]["active"], "0");
}
