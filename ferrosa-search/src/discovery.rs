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

//! Authorized membership and replica projections.
// The coordinator supplies authorized membership and placement in one epoch.
// Member { id: Uuid, live: bool }. Project master, nodes and shards from
// borrowed members. Keep reachability separate from placement.
use super::*;
use uuid::Uuid;

pub(super) struct Member {
    pub id: Uuid,
    pub live: bool,
}

// CAT rows: the UUID is the only node identity; reachability is its own field, no addresses.
fn cat_rows(members: &[Member], leader: Option<Uuid>) -> V {
    V::Array(
        members
            .iter()
            .map(|m| {
                let id = m.id.to_string();
                let star = leader == Some(m.id) && m.live;
                json!({ "id": id, "node": id, "node.role": "d",
                    "master": if star { "*" } else { "-" }, "reachable": m.live })
            })
            .collect(),
    )
}

pub(super) fn master(members: &[Member], leader: Option<Uuid>) -> Reply {
    let leader = members
        .iter()
        .find(|m| m.live && Some(m.id) == leader)
        .ok_or_else(|| cluster::unavailable("no live leader"))?;
    ok(json!([{"id":leader.id,"node":leader.id}]))
}

pub(super) fn nodes(members: &[Member], leader: Option<Uuid>) -> Reply {
    ok(cat_rows(members, leader))
}

pub(super) fn shards(members: &[Member], index: &str, copies: &[Uuid]) -> Reply {
    if copies.is_empty() {
        return Err(cluster::unavailable("shard has no replicas"));
    }
    for (i, id) in copies.iter().enumerate() {
        if copies[..i].contains(id) {
            return Err(cluster::unavailable("duplicate replica for shard"));
        }
    }
    let mut entries = Vec::with_capacity(copies.len());
    let mut nodes = serde_json::Map::new();
    for (i, id) in copies.iter().enumerate() {
        let member = match members.iter().find(|m| m.id == *id) {
            Some(m) => m,
            None => return Err(cluster::unavailable("replica is not a cluster member")),
        };
        if !member.live {
            return Err(cluster::unavailable("replica node unreachable"));
        }
        // Each JSON slot owns its text: map key, node name, shard entry node.
        nodes.insert(id.to_string(), json!({ "name": id }));
        entries.push(json!({ "state": "STARTED", "primary": i == 0,
            "node": id, "relocating_node": null, "shard": 0, "index": index }));
    }
    // Move the completed arrays into their response slots.
    let mut result = json!({"indices":{(index):{}}});
    result["nodes"] = V::Object(nodes);
    result["shards"] = V::Array(vec![V::Array(entries)]);
    ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(n: u128, live: bool) -> Member {
        Member {
            id: Uuid::from_u128(n),
            live,
        }
    }

    fn body(r: Reply) -> V {
        r.expect("expected ok").1
    }

    #[test]
    fn cat_master_stars_only_a_live_leader() {
        let members = [member(1, true), member(2, true), member(3, false)];
        let v = body(nodes(&members, Some(Uuid::from_u128(2))));
        let rows = v.as_array().expect("rows");
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[1]["id"], "00000000-0000-0000-0000-000000000002");
        assert_eq!(rows[1]["node"], rows[1]["id"]);
        assert_eq!(rows[1]["node.role"], "d");
        assert_eq!(rows[1]["master"], "*");
        assert_eq!(rows[0]["master"], "-");
        assert_eq!(rows[1]["reachable"], true);
        assert_eq!(rows[2]["reachable"], false);
        assert!(rows[0].get("ip").is_none() && rows[0].get("host").is_none());
        assert!(master(&members, Some(Uuid::from_u128(3))).is_err());
        let v = body(master(&members, Some(Uuid::from_u128(2))));
        assert_eq!(v.as_array().unwrap().len(), 1);
        assert_eq!(v[0]["id"], rows[1]["id"]);
    }

    #[test]
    fn cat_master_without_leader_is_err_but_nodes_still_lists() {
        let members = [member(1, true), member(2, false)];
        assert!(master(&members, None).is_err());
        let v = body(nodes(&members, None));
        assert_eq!(v.as_array().expect("rows").len(), 2);
        assert_eq!(v[0]["master"], "-");
        assert_eq!(v[1]["reachable"], false);
    }

    #[test]
    fn shards_standalone_copy_is_primary_with_no_addresses() {
        let members = [member(7, true)];
        let v = body(shards(&members, "logs", &[Uuid::from_u128(7)]));
        let shards = v["shards"].as_array().expect("shards");
        assert_eq!(shards.len(), 1);
        let copies = shards[0].as_array().expect("copies");
        assert_eq!(copies[0]["primary"], true);
        assert_eq!(copies[0]["state"], "STARTED");
        assert_eq!(copies[0]["node"], "00000000-0000-0000-0000-000000000007");
        assert_eq!(copies[0]["index"], "logs");
        let node = &v["nodes"]["00000000-0000-0000-0000-000000000007"];
        assert_eq!(node["name"], "00000000-0000-0000-0000-000000000007");
        assert!(node.get("ip").is_none() && node.get("host").is_none());
        assert!(v["indices"]["logs"].is_object());
    }

    #[test]
    fn shards_first_natural_copy_is_primary_not_lowest_uuid() {
        let members = [member(1, true), member(2, true)];
        let v = body(shards(
            &members,
            "logs",
            &[Uuid::from_u128(2), Uuid::from_u128(1)],
        ));
        let copies = v["shards"][0].as_array().expect("copies");
        assert_eq!(copies.len(), 2);
        assert_eq!(copies[0]["primary"], true);
        assert_eq!(copies[0]["node"], "00000000-0000-0000-0000-000000000002");
        assert_eq!(copies[1]["primary"], false);
        assert_eq!(copies[1]["node"], "00000000-0000-0000-0000-000000000001");
    }

    #[test]
    fn shards_reject_empty_duplicate_missing_and_unreachable_copies() {
        let members = [member(1, true), member(2, false)];
        assert!(shards(&members, "logs", &[]).is_err());
        assert!(shards(&members, "logs", &[Uuid::from_u128(1), Uuid::from_u128(1)]).is_err());
        assert!(shards(&members, "logs", &[Uuid::from_u128(9)]).is_err());
        assert!(shards(&members, "logs", &[Uuid::from_u128(2)]).is_err());
        assert!(shards(&members, "logs", &[Uuid::from_u128(1)]).is_ok());
    }
}
