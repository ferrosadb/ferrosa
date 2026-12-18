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

//! Validate protocol inputs before looking up an index. Reserved namespaces
//! cannot be user indexes. A valid request for an unavailable feature still fails.
use super::*;

fn needs_body(method: &str, path: &[&str]) -> bool {
    match (method, path) {
        ("GET", ["_sql", "translate"]) | ("DELETE", ["_pit"]) => true,
        (
            "PUT",
            ["_cluster" | "_watcher", "settings"]
            | ["_nodes", _, "shutdown"]
            | ["_snapshot", _, _, "_clone", _],
        )
        | ("POST", ["_snapshot", _] | ["_migration", "reindex"] | [_, "_downsample", _]) => true,
        ("PUT", ["_connector", _, ..]) => {
            !matches!(
                path.last().copied(),
                Some("_check_in" | "_cancel" | "_activate")
            ) && path.len() > 2
        }
        ("PUT", ["_snapshot" | "_transform", _])
        | (
            "PUT",
            ["_autoscaling" | "_ccr" | "_enrich" | "_ilm" | "_slm" | "_rollup" | "_logstash", _, _],
        )
        | ("PUT", ["_data_stream", _, "_lifecycle" | "_options" | "_settings"])
        | ("PUT", [_, "_ccr", "follow"])
        | ("PUT", ["_ingest", ..]) => true,
        ("POST", ["_aliases"])
        | (
            "POST",
            ["_component_template" | "_template" | "_index_template" | "_text_structure", _],
        )
        | (
            "POST",
            ["_connector", "_sync_job"]
            | ["_query", "async"]
            | ["_data_stream", "_modify"]
            | ["_sql", "close"],
        )
        | ("POST", ["_snapshot", _, _, "_mount"] | ["_snapshot", _, _, "_clone", _])
        | (
            "POST",
            ["_transform", _, "_update"] | ["_ilm", "move", _] | ["_render", "template", _],
        )
        | ("POST", ["_scripts", _, _] | ["_ingest", .., "_simulate"])
        | (
            "POST",
            [_, "_eql", "search"]
            | [_, "_graph", "explore"]
            | [_, "_fleet", "_fleet_msearch"]
            | [_, "_msearch", "template"]
            | [_, "_ccr", "forget_follower"]
            | [_, "_rank_eval"],
        ) => true,
        _ => false,
    }
}

fn invalid(reason: &str) -> Failure {
    error(400, "action_request_validation_exception", reason)
}

pub(super) fn validate(method: &str, parts: &[&str], empty: bool, params: &Params) -> Result<()> {
    let missing = || error(400, "parse_exception", "request body is required");
    if empty && needs_body(method, parts) {
        return Err(missing());
    }
    match (method, parts) {
        (_, ["_inference", task, _, ..]) => {
            if !matches!(
                *task,
                "completion"
                    | "chat_completion"
                    | "rerank"
                    | "sparse_embedding"
                    | "text_embedding"
                    | "any"
            ) {
                return Err(error(
                    400,
                    "status_exception",
                    "unknown inference task type",
                ));
            }
            if empty && matches!(method, "PUT" | "POST") {
                return Err(missing());
            }
        }
        (_, [_, "_field_caps"]) if empty && !params.contains_key("fields") => {
            return Err(invalid("fields are required"))
        }
        ("GET", ["_text_structure", "find_field_structure"]) if !params.contains_key("field") => {
            return Err(invalid("field is required"))
        }
        ("POST", ["_watcher", "watch", _]) if empty => {
            return Err(invalid("watch definition required"))
        }
        ("PUT", ["_synonyms", ..]) if empty => return Err(bad("synonym rules required")),
        ("POST", [_, "_knn_search"]) if empty => return Err(bad("knn query required")),
        ("POST", [_, "_disk_usage"]) if !params.contains_key("run_expensive_tasks") => {
            return Err(bad("disk analysis requires explicit opt-in"))
        }
        ("POST" | "DELETE", ["_dangling", _]) if !params.contains_key("accept_data_loss") => {
            return Err(bad("accept_data_loss is required"))
        }
        ("POST", ["_reindex" | "_delete_by_query" | "_update_by_query", _, "_rethrottle"])
            if !params.contains_key("requests_per_second") =>
        {
            return Err(bad("requests_per_second is required"))
        }
        ("GET", ["_nodes", _, "stats", metric, _])
            if !metric.split(',').any(|m| m == "indices") =>
        {
            return Err(bad("index metrics require indices stats"))
        }
        ("POST", ["_index_template", "_simulate", _]) if empty => {
            return Err(bad("no stored template to simulate"))
        }
        ("PUT", ["_slm", "policy", _, "_execute"]) => {
            return Err(bad("no such snapshot lifecycle policy"))
        }
        (_, ["_search", "scroll", _]) => return Err(bad("cannot parse scroll ID")),
        ("DELETE", ["_nodes", _, "_repositories_metering", version])
            if version.parse::<u64>().is_err() =>
        {
            return Err(bad("invalid archive version"))
        }
        (
            _,
            ["_async_search", .., id]
            | ["_eql", "search", .., id]
            | ["_query" | "_sql", "async", .., id],
        ) if id.len() < 8 => return Err(bad("invalid cursor or asynchronous request ID")),
        ("POST", ["_query", "async", id, "stop"]) if id.len() < 8 => {
            return Err(bad("invalid asynchronous request ID"))
        }
        ("GET", ["_info", target])
            if !matches!(
                *target,
                "_all" | "http" | "ingest" | "thread_pool" | "script"
            ) =>
        {
            return Err(bad("unknown info target"))
        }
        _ => {}
    }
    Ok(())
}

impl Catalog {
    pub(super) fn reserved(&self, method: &str, path: &[&str]) -> Option<Reply> {
        let failure = match (method, path) {
            (_, ["_data_stream", "_migrate", name] | ["_data_stream", name, ..])
                if self.resolve(name).is_ok() =>
            {
                bad("index or alias is not a data stream")
            }
            ("DELETE", ["_logstash", "pipeline", _]) => return Some(Ok((404, V::Null))),
            ("GET", ["_scripts", id]) => return Some(Ok((404, json!({"_id":id,"found":false})))),
            ("GET", ["_template", _] | ["_ingest" | "_logstash", "pipeline", _]) => {
                return Some(Ok((404, json!({}))))
            }
            ("DELETE", ["_template" | "_index_template", _]) => error(
                404,
                "index_template_missing_exception",
                "index template missing",
            ),
            (_, ["_snapshot", _, ..] | ["_cat", "snapshots", _]) => error(
                404,
                "repository_missing_exception",
                "no snapshot repository configured",
            ),
            ("PUT", ["_connector", _, "_check_in"]) => {
                error(404, "document_missing_exception", "connector missing")
            }
            ("POST", [_, "_ilm", "retry"] | [_, "_ccr", "pause_follow" | "unfollow"]) => {
                bad("index has no managed lifecycle or follower")
            }
            (
                _,
                ["_query_rules" | "_application", ..]
                | [_, "_ccr", "stats" | "resume_follow"]
                | ["_ccr", "stats"],
            )
            | ("GET", ["_autoscaling", ..])
            | ("GET" | "POST", ["_watcher", "watch", _, ..]) => {
                error(403, "security_exception", "feature disabled on this server")
            }
            (
                _,
                ["_autoscaling"
                | "_ccr"
                | "_component_template"
                | "_connector"
                | "_scripts"
                | "_enrich"
                | "_health_report"
                | "_ilm"
                | "_migration"
                | "_index_template"
                | "_data_stream"
                | "_ingest"
                | "_rollup"
                | "_slm"
                | "_synonyms"
                | "_tasks"
                | "_transform"
                | "_inference"
                | "_cat", ..],
            ) => error(
                404,
                "resource_not_found_exception",
                "requested resource unavailable",
            ),
            _ => return None,
        };
        Some(Err(failure))
    }
}
