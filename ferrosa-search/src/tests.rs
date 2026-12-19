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
fn transaction_history_can_omit_totals_without_changing_hits_or_reductions() {
    let idx = books();
    for track in [false, true] {
        let (_, reply) = idx
            .search(
                "books",
                json!({
                    "track_total_hits": track, "size": 1, "sort": [{"price":"desc"}],
                    "aggs": {"sales":{"sum":{"field":"price"}}}
                }),
                &Params::new(),
                false,
            )
            .unwrap();
        assert_eq!(reply["hits"]["hits"][0]["_source"]["price"], 100);
        assert_eq!(reply["aggregations"]["sales"]["value"], 200.);
        assert_eq!(reply["hits"].get("total").is_some(), track);
        if track {
            assert_eq!(reply["hits"]["total"], json!({"value":3,"relation":"eq"}));
        }
    }
    assert!(idx
        .search(
            "books",
            json!({"track_total_hits":"never"}),
            &Params::new(),
            false
        )
        .is_err());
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

#[test]
fn connector_lifecycle_and_job_fencing() {
    let mut cat = library();
    let mut call =
        |m: &str, path: &str, body: &str| cat.dispatch(m, path, &Params::new(), body.as_bytes());
    let path = "/_connector/feed";
    assert_eq!(
        call("PUT", path, r#"{"name":"orders","index_name":"books"}"#)
            .unwrap()
            .0,
        201
    );
    assert_eq!(call("GET", path, "").unwrap().1["name"], "orders");
    assert_eq!(call("GET", "/_connector", "").unwrap().1["count"], 1);
    let jobs = "/_connector/_sync_job";
    let (_, job) = call("POST", jobs, r#"{"id":"feed","job_type":"full"}"#).unwrap();
    let url = format!("{jobs}/{}", job["id"].as_str().unwrap());
    let claim = format!("{url}/_claim");
    assert_eq!(
        call("PUT", &claim, r#"{"worker_hostname":"w"}"#).unwrap().0,
        200
    );
    assert_eq!(
        call("PUT", &claim, r#"{"worker_hostname":"other"}"#)
            .unwrap_err()
            .0,
        409
    );
    assert_eq!(call("DELETE", path, "").unwrap_err().0, 409);
    assert_eq!(call("GET", jobs, "").unwrap().1["count"], 1);
    call("PUT", &format!("{url}/_cancel"), "").unwrap();
    assert_eq!(call("GET", &url, "").unwrap().1["status"], "canceling");
    call("PUT", &format!("{url}/_error"), r#"{"error":"aborted"}"#).unwrap();
    call("DELETE", &url, "").unwrap();
    call("DELETE", path, "").unwrap();
    assert_eq!(call("GET", path, "").unwrap_err().0, 404);
    assert_eq!(call("POST", "/_connector", "").unwrap().0, 201);
    assert_eq!(
        call("PUT", path, r#"{"password":"unsafe"}"#).unwrap_err().0,
        400
    );
}

#[test]
fn reload_private_jobs_from_coordinator_rows() {
    use ferrosa_common::key::{DecoratedKey, PartitionKey};
    use ferrosa_sstable::types::{DeletionTime, Partition};
    let mut cat = library();
    cat.services.principal = "alice".into();
    let p = Params::new();
    cat.dispatch("PUT", "/_connector/feed", &p, b"").unwrap();
    cat.dispatch("POST", "/_connector/_sync_job", &p, br#"{"id":"feed"}"#)
        .unwrap();
    let key = cluster::routing_key(Some(connectors::PARTITION));
    let rows = cat
        .store
        .pending
        .remove(&key)
        .unwrap()
        .into_values()
        .collect();
    assert!(cat.store.pending.is_empty());
    let mut reload = store::Store::load(None).unwrap();
    reload
        .load_services(Partition {
            key: DecoratedKey::new(PartitionKey::new(key)),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows,
        })
        .unwrap();
    for (role, count) in [("alice", 1), ("bob", 0)] {
        reload.services.principal = role.into();
        for path in ["/_connector", "/_connector/_sync_job"] {
            assert_eq!(
                reload.dispatch("GET", path, &p, b"").unwrap().1["count"],
                count
            );
        }
    }
    assert_eq!(
        reload
            .dispatch("DELETE", "/_connector/feed", &p, b"")
            .unwrap_err()
            .0,
        404
    );
    assert!(reload.store.pending.is_empty());
}

#[test]
fn ingest_runs_the_same_processors_on_simulation_index_and_bulk() {
    let mut cat = library();
    let p = Params::new();
    let path = "/_ingest/pipeline/normalize";
    let definition=br#"{"processors":[{"grok":{"field":"line","patterns":["%{WORD:name}"]}},{"lowercase":{"field":"name"}},{"remove":{"field":"line"}}]}"#;
    let patterns = cat
        .dispatch("GET", "/_ingest/processor/grok", &p, b"")
        .unwrap()
        .1;
    assert!(patterns["patterns"]["WORD"].is_string());
    cat.dispatch("PUT", path, &p, definition).unwrap();
    assert_eq!(
        cat.dispatch("GET", path, &p, b"").unwrap().1["normalize"],
        decode(definition).unwrap()
    );
    let result = cat
        .dispatch(
            "POST",
            "/_ingest/pipeline/normalize/_simulate",
            &p,
            br#"{"docs":[{"_source":{"line":"HELLO"}}]}"#,
        )
        .unwrap()
        .1;
    assert_eq!(result["docs"][0]["doc"]["_source"], json!({"name":"hello"}));
    let args = Params::from([("pipeline".into(), "normalize".into())]);
    cat.dispatch("PUT", "/library/_doc/a", &args, br#"{"line":"HELLO"}"#)
        .unwrap();
    cat.dispatch(
        "POST",
        "/library/_bulk",
        &args,
        b"{\"index\":{\"_id\":\"b\"}}\n{\"line\":\"HELLO\"}\n",
    )
    .unwrap();
    for id in ["a", "b"] {
        assert_eq!(
            cat.indexes["library"].docs[id].source.as_ref(),
            Some(&json!({"name":"hello"}))
        )
    }
    assert!(cat
        .dispatch("PUT", "/library/_doc/missing", &args, b"{}")
        .is_err());
    assert!(!cat.indexes["library"].docs.contains_key("missing"));
    cat.dispatch("DELETE", path, &p, b"").unwrap();
    assert!(cat
        .dispatch("PUT", "/library/_doc/c", &args, b"{}")
        .is_err());
}

#[test]
fn pipeline_ownership_and_rejected_edits() {
    let mut cat = library();
    let path = "/_ingest/pipeline/cleanup";
    let p = Params::new();
    cat.services.principal = "alice".into();
    cat.dispatch("PUT", path, &p, br#"{"processors":[]}"#)
        .unwrap();
    cat.store.pending.clear();
    cat.services.principal = "bob".into();
    assert_eq!(cat.dispatch("GET", path, &p, b"").unwrap().0, 404);
    assert_eq!(
        cat.dispatch("PUT", path, &p, br#"{"processors":[]}"#)
            .unwrap_err()
            .0,
        404
    );
    assert!(cat.dispatch("DELETE", path, &p, b"").is_err());
    cat.services.principal = "alice".into();
    assert!(cat
        .dispatch(
            "PUT",
            path,
            &p,
            br#"{"processors":[{"script":{"field":"foo"}}]}"#
        )
        .is_err());
    assert!(cat.store.pending.is_empty());
}

#[test]
fn reindex_wait_parameter_selects_execution_without_changing_the_operation() {
    let body = br#"{"source":{"index":"library"},"dest":{"index":"copy"}}"#;
    let mut cat = library();
    let mut p = Params::from([("wait_for_completion".into(), "true".into())]);
    assert_eq!(
        cat.dispatch("POST", "/_reindex", &p, body).unwrap().1["created"],
        3
    );
    p.insert("wait_for_completion".into(), "sometimes".into());
    assert!(library().dispatch("POST", "/_reindex", &p, body).is_err());
    p.insert("wait_for_completion".into(), "false".into());
    let mut async_cat = library();
    let queued = async_cat.dispatch("POST", "/_reindex", &p, body).unwrap().1;
    assert!(!async_cat.indexes.contains_key("copy"));
    let task = format!("/_tasks/{}", queued["task"].as_str().unwrap());
    assert_eq!(
        async_cat
            .dispatch("GET", &task, &Params::new(), b"")
            .unwrap()
            .1["completed"],
        false
    );
}

#[test]
fn one_off_result_and_active_list_share_the_task_row() {
    let mut cat = library();
    let args = Params::from([("wait_for_completion".into(), "false".into())]);
    let empty = Params::new();
    let task = cat
        .dispatch(
            "POST",
            "/_reindex",
            &args,
            br#"{"source":{"index":"library"},"dest":{"index":"saved"}}"#,
        )
        .unwrap()
        .1;
    let id = task["task"].as_str().unwrap();
    let url = format!("/_tasks/{id}");
    let list = cat.dispatch("GET", "/_tasks", &empty, b"").unwrap().1;
    assert_eq!(
        list["nodes"][uuid::Uuid::nil().to_string()]["tasks"][id]["status"]["state"],
        "pending"
    );
    cat.run_once(id, None).unwrap();
    let result = cat.dispatch("GET", &url, &empty, b"").unwrap().1;
    assert_eq!(result["completed"], true);
    assert_eq!(result["response"]["created"], 3);
    assert_eq!(
        cat.dispatch("GET", "/_tasks", &empty, b"").unwrap().1["nodes"],
        json!({})
    );
    cat.services.principal = "other".into();
    assert_eq!(cat.dispatch("GET", &url, &empty, b"").unwrap_err().0, 404);
    cat.services.principal = "".into();
    cat.dispatch("DELETE", &url, &empty, b"").unwrap();
    assert!(cat.run_once(id, None).is_err());
}

#[test]
fn cancel_before_claim_or_fail_on_changed_destination() {
    for cancel in [false, true] {
        let mut cat = library();
        let queued = cat
            .queue_reindex(json!({"source":{"index":"library"},"dest":{"index":"target"}}))
            .unwrap()
            .1;
        let id = queued["task"].as_str().unwrap();
        let url = format!("/_tasks/{id}");
        if cancel {
            cat.dispatch("POST", &format!("{url}/_cancel"), &Params::new(), b"")
                .unwrap();
            assert!(cat.run_once(id, None).is_err());
        } else {
            cat.indexes.insert("target".into(), books());
            cat.run_once(id, None).unwrap();
        }
        let task = cat.dispatch("GET", &url, &Params::new(), b"").unwrap().1;
        assert_eq!(task["completed"], true);
        assert!(task["error"].is_object());
        assert!(!cat
            .store
            .pending
            .contains_key(&cluster::routing_key(Some("target"))));
    }
}

#[test]
fn wasm_one_off_requires_owner_and_returns_a_batch() {
    let mut cat = library();
    let p = Params::new();
    let bytes = wat::parse_str(
        r#"(module
      (memory (export "memory") 1)
      (func (export "alloc") (param i32) (result i32) i32.const 0)
      (func (export "run") (param i32 i32) (result i32 i32) local.get 0 local.get 1))"#,
    )
    .unwrap();
    let mut body =
        json!({"wasm":hex::encode(bytes),"records":[{"name":"hello"}],"connector":"missing"});
    assert!(cat
        .dispatch(
            "POST",
            "/_jobs/_run",
            &p,
            &serde_json::to_vec(&body).unwrap()
        )
        .is_err());
    body.as_object_mut().unwrap().remove("connector");
    let task = cat
        .dispatch(
            "POST",
            "/_jobs/_run",
            &p,
            &serde_json::to_vec(&body).unwrap(),
        )
        .unwrap()
        .1;
    let id = task["task"].as_str().unwrap();
    let executor = ferrosa_udf::UdfExecutor::new(Default::default()).unwrap();
    cat.run_once(id, Some(&executor)).unwrap();
    let result = cat
        .dispatch("GET", &format!("/_tasks/{id}"), &p, b"")
        .unwrap()
        .1;
    assert_eq!(result["response"]["records"], body["records"]);
    assert!(result.get("input").is_none());
}

#[test]
fn cron_submission_coalesces_and_respects_existing_claims() {
    let mut cat = library();
    let p = Params::new();
    cat.services.principal = "owner".into();
    cat.dispatch("PUT", "/_connector/feed", &p, b"").unwrap();
    let path = "/_connector/feed/_scheduling";
    assert_eq!(
        cat.dispatch(
            "PUT",
            path,
            &p,
            br#"{"scheduling":{"full":{"enabled":true,"interval":"0 * * * * ?"}}}"#
        )
        .unwrap_err()
        .0,
        403
    );
    cat.services.can_schedule = true;
    assert!(cat
        .dispatch(
            "PUT",
            path,
            &p,
            br#"{"scheduling":{"full":{"enabled":true,"interval":"unsupported"}}}"#
        )
        .is_err());
    cat.dispatch(
        "PUT",
        path,
        &p,
        br#"{"scheduling":{"full":{"enabled":true,"interval":"0 */5 * * * ?"}}}"#,
    )
    .unwrap();
    let minute = time::OffsetDateTime::now_utc().unix_timestamp() as u64 / 60 + 30;
    cat.tick(minute, |_| false).unwrap();
    assert_eq!(
        cat.dispatch("GET", "/_connector/_sync_job", &p, b"")
            .unwrap()
            .1["count"],
        0
    );
    for t in [minute, minute, minute + 10] {
        cat.tick(t, |role| role == "owner").unwrap();
    }
    let jobs = cat
        .dispatch("GET", "/_connector/_sync_job", &p, b"")
        .unwrap()
        .1;
    assert_eq!(jobs["count"], 1);
    assert_eq!(jobs["results"][0]["trigger_method"], "scheduled");
    let id = jobs["results"][0]["id"].as_str().unwrap();
    cat.dispatch(
        "PUT",
        &format!("/_connector/_sync_job/{id}/_cancel"),
        &p,
        b"",
    )
    .unwrap();
    cat.tick(minute, |_| true).unwrap();
    assert_eq!(
        cat.dispatch("GET", "/_connector/_sync_job", &p, b"")
            .unwrap()
            .1["count"],
        1
    );
    cat.tick(minute + 10, |_| true).unwrap();
    assert_eq!(
        cat.dispatch("GET", "/_connector/_sync_job", &p, b"")
            .unwrap()
            .1["count"],
        2
    );
    cat.dispatch(
        "PUT",
        path,
        &p,
        br#"{"scheduling":{"full":{"enabled":false,"interval":"0 */5 * * * ?"}}}"#,
    )
    .unwrap();
    cat.tick(minute + 60, |_| true).unwrap();
    assert_eq!(
        cat.dispatch("GET", "/_connector/_sync_job", &p, b"")
            .unwrap()
            .1["count"],
        2
    );
}

#[test]
fn large_terms_are_merged_before_top_k_and_point_in_time_is_stable() {
    let mut index = Index::default();
    for i in 0..16400 {
        index.docs.insert(
            format!("{i:05}"),
            Doc {
                source: Some(json!({"n":if i % 4096 == 0 {0} else {i}})),
                version: 1,
                seq: i,
            },
        );
    }
    let view = index.freeze().unwrap();
    assert!(view.docs.is_empty(), "PIT retained live sources");
    let mut body = json!({"size":2,"sort":[{"n":"desc"}],"aggs":{"terms":{"terms":{"field":"n","size":1}},"stats":{"stats":{"field":"n"}}}});
    let result = view
        .search_view("idx", &mut body, &Params::new(), false, true)
        .unwrap()
        .1;
    assert_eq!(result["hits"]["hits"][0]["_source"]["n"], 16399);
    assert_eq!(result["aggregations"]["stats"]["count"], 16400);
    assert_eq!(
        result["aggregations"]["terms"]["buckets"],
        json!([{"key":0,"doc_count":5}])
    );
    assert_eq!(
        result["aggregations"]["terms"]["sum_other_doc_count"],
        16395
    );
    assert_eq!(view.checkpoint().unwrap(), 16400);
}

#[test]
fn projection_moves_the_selected_string_storage() {
    let doc = json!({"keep":"a large stored value","omit":42});
    let ptr = doc["keep"].as_str().unwrap().as_ptr();
    let selected = documents::project_owned(doc, &json!(["keep", "keep", "missing"])).unwrap();
    assert_eq!(selected, json!({"keep":"a large stored value"}));
    assert_eq!(selected["keep"].as_str().unwrap().as_ptr(), ptr);
}

#[test]
fn elastic_edge_minimum() {
    let index = books();
    for (query, total) in [
        (
            json!({"bool":{"should":{"term":{"name":"absent"}},"minimum_should_match":0}}),
            0,
        ),
        (
            json!({"bool":{"filter":{"match_all":{}},"should":{"term":{"name":"absent"}},"minimum_should_match":0}}),
            3,
        ),
        (
            json!({"bool":{"should":[{"term":{"name":"one"}},{"term":{"name":"two"}}],"minimum_should_match":"2<-25% 9<-3"}}),
            1,
        ),
        (
            json!({"match":{"name":{"query":"one two","minimum_should_match":"-25%"}}}),
            1,
        ),
        (
            json!({"match":{"name":{"query":"one two","minimum_should_match":"75%"}}}),
            3,
        ),
        (
            json!({"match":{"name":{"query":"one two","minimum_should_match":2}}}),
            1,
        ),
    ] {
        let (_, result) = index
            .search("books", json!({"query":query}), &Params::new(), false)
            .unwrap();
        assert_eq!(result["hits"]["total"]["value"], total, "{query}");
    }
    for invalid in ["1<", "?", "9999999999999999999999", "1<2<3", "3%4"] {
        assert!(index
            .validate(&json!({"bool":{"should":{"match_all":{}},"minimum_should_match":invalid}}))
            .is_err());
    }
}

#[test]
fn elastic_edge_patterns() {
    let mut index = books();
    index.meta.mapping["properties"]["name"]["type"] = json!("keyword");
    index.docs.get_mut("0").unwrap().source = Some(json!({"name":"OnE*"}));
    for (query, total) in [
        (json!({"wildcard":{"name":r"OnE\*"}}), 1),
        (
            json!({"wildcard":{"name":{"wildcard":"ONE?","case_insensitive":true}}}),
            1,
        ),
        (
            json!({"prefix":{"name":{"value":"ON","case_insensitive":true}}}),
            2,
        ),
        (
            json!({"term":{"name":{"value":"ONE","case_insensitive":true}}}),
            1,
        ),
    ] {
        let (_, result) = index
            .search("books", json!({"query":query}), &Params::new(), false)
            .unwrap();
        assert_eq!(result["hits"]["total"]["value"], total, "{query}");
    }
}

#[test]
fn elastic_edge_constant_scores_and_empty_tokens() {
    let index = books();
    for boost in [0.0, 2.5] {
        let q = json!({"constant_score":{"filter":{"bool":{"must":{"match":{"name":"one"}},"should":{"term":{"name":"never"}}}},"boost":boost}});
        let (_, result) = index
            .search("books", json!({"query":q}), &Params::new(), false)
            .unwrap();
        assert_eq!(result["hits"]["total"]["value"], 2);
        for hit in result["hits"]["hits"].as_array().unwrap() {
            assert_eq!(hit["_score"].as_f64(), Some(boost));
        }
    }
    for kind in ["match", "match_phrase", "match_phrase_prefix"] {
        for (zero, total) in [("all", 3), ("none", 0)] {
            let (_, result) = index
                .search(
                    "books",
                    json!({"query":{kind:{"name":{"query":"!!!","zero_terms_query":zero}}}}),
                    &Params::new(),
                    false,
                )
                .unwrap();
            assert_eq!(result["hits"]["total"]["value"], total);
        }
    }
}

#[test]
fn example_multivalue_text_preserves_boundaries_and_tags() {
    let mut cat = library();
    let p = Params::new();
    cat.dispatch(
        "PUT",
        "/library/_mapping",
        &p,
        br#"{"properties":{"tags":{"type":"keyword"}}}"#,
    )
    .unwrap();
    cat.dispatch(
        "PUT",
        "/library/_doc/r",
        &p,
        br#"{"name":["green","peas"],"tags":["vegan","quick","quick"],"steps":[null,"simmer"]}"#,
    )
    .unwrap();
    let index = &cat.indexes["library"];
    for (q, total) in [
        (
            json!({"match":{"name":{"query":"green peas","operator":"and"}}}),
            1,
        ),
        (json!({"match_phrase":{"name":"green peas"}}), 0),
        (json!({"term":{"tags":"vegan"}}), 1),
        (json!({"match":{"steps":"simmer"}}), 1),
    ] {
        let (_, r) = index
            .search("library", json!({"query":q}), &p, false)
            .unwrap();
        assert_eq!(r["hits"]["total"]["value"], total, "{q}");
    }
    let (_, r) = index
        .search(
            "library",
            json!({"aggs":{"by_tag":{"terms":{"field":"tags"}}}}),
            &p,
            false,
        )
        .unwrap();
    assert_eq!(r["aggregations"]["by_tag"]["buckets"][0]["doc_count"], 1);
    assert!(index
        .search("library", json!({"sort":[{"tags":"asc"}]}), &p, false)
        .is_err());
    let (_, r) = index
        .search(
            "library",
            json!({"query":{"range":{"tags":{"gte":"v","lt":"w"}}}}),
            &p,
            false,
        )
        .unwrap();
    assert_eq!(r["hits"]["total"]["value"], 1);
    assert!(cat
        .dispatch("PUT", "/library/_doc/r", &p, br#"{"tags":["ok",1]}"#)
        .is_err());
}

#[test]
fn example_log_query_disjunction_includes_either_branch() {
    let index = books();
    let (_, r) = index
        .search(
            "books",
            json!({"query":{"query_string":{"query":"one OR name:two"}}}),
            &Params::new(),
            false,
        )
        .unwrap();
    assert_eq!(r["hits"]["total"]["value"], 3);
}
