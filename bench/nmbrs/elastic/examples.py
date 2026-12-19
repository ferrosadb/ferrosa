# Copyright (C) 2026, Ferrosa, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Replay v8 equivalents of Elastic's Java/PHP recipe searches and log alert."""

import sys

import contract

REFERENCE = contract.ROOT / "examples.jsonl"


def requests():
    root = "/nmbrs-recipes"
    fields = dict(
        title="text",
        description="text",
        ingredients="text",
        directions="text",
        tags="keyword",
        prep_time_min="integer",
        cook_time_min="integer",
        servings="integer",
    )
    rows = [
        (
            "a",
            "Lemon soup",
            ["green peas", "fresh lemon"],
            ["simmer", "add lemon"],
            ["quick", "vegan", "quick"],
            10,
            20,
            4,
        ),
        (
            "b",
            "Summer pasta",
            ["green peas", "basil"],
            ["boil pasta", "add peas"],
            ["vegan"],
            20,
            15,
            4,
        ),
        (
            "c",
            "Lemon pasta",
            ["lemon zest", "pasta"],
            ["boil pasta", "add zest"],
            ["quick"],
            5,
            10,
            2,
        ),
        (
            "d",
            "Pea salad",
            ["green", "peas"],
            ["combine"],
            ["quick", "vegan"],
            10,
            0,
            4,
        ),
        ("e", "Toast", [], ["toast bread"], [], 3, 4, 1),
        ("f", "Rice", [None, "brown rice"], ["simmer rice"], [None], 12, 25, 4),
    ]

    def create(properties):
        return {
            "settings": {"number_of_shards": 1, "number_of_replicas": 0},
            "mappings": {"properties": {k: {"type": v} for k, v in properties.items()}},
        }

    yield "recipes-create", "PUT", root, create(fields)
    yield "recipes-before", "HEAD", root + "/_doc/a", None
    for key, title, ingredients, directions, tags, prep, cook, servings in rows:
        yield (
            "recipes-add-" + key,
            "PUT",
            root + "/_doc/" + key,
            dict(
                title=title,
                description="Plant based",
                ingredients=ingredients,
                directions=directions,
                tags=tags,
                prep_time_min=prep,
                cook_time_min=cook,
                servings=servings,
            ),
        )
    yield "recipes-refresh", "POST", root + "/_refresh", None
    yield "recipes-after", "HEAD", root + "/_doc/a", None
    yield "recipes-view", "GET", root + "/_doc/a", None
    for name, q in [
        ("title", {"match": {"title": "lemon"}}),
        ("ingredients", {"match": {"ingredients": "peas"}}),
        ("directions", {"match": {"directions": "simmer"}}),
        (
            "both",
            {"match": {"ingredients": {"query": "green lemon", "operator": "and"}}},
        ),
        ("phrase", {"match_phrase": {"ingredients": "green peas"}}),
        ("tag", {"term": {"tags": "vegan"}}),
        ("any-tag", {"terms": {"tags": ["quick", "vegan"]}}),
        (
            "both-tags",
            {"bool": {"must": [{"term": {"tags": x}} for x in ("vegan", "quick")]}},
        ),
        ("exists", {"exists": {"field": "tags"}}),
        ("absent", {"bool": {"must_not": {"exists": {"field": "ingredients"}}}}),
        (
            "advanced",
            {
                "bool": {
                    "must": [
                        {"match": {"ingredients": "peas"}},
                        {"match": {"directions": "lemon"}},
                    ],
                    "filter": [
                        {"range": {"prep_time_min": {"lte": 10}}},
                        {"range": {"cook_time_min": {"gte": 10, "lte": 20}}},
                        {"term": {"servings": 4}},
                    ],
                }
            },
        ),
        (
            "simple",
            {
                "simple_query_string": {
                    "query": "lemon",
                    "fields": ["title", "ingredients", "directions"],
                }
            },
        ),
        (
            "simple-and",
            {
                "simple_query_string": {
                    "query": "peas +lemon",
                    "fields": ["title", "ingredients", "directions"],
                }
            },
        ),
        (
            "simple-or",
            {
                "simple_query_string": {
                    "query": "rice | toast",
                    "fields": ["title", "ingredients"],
                }
            },
        ),
    ]:
        yield "recipes-query-" + name, "POST", root + "/_search", {"query": q}
    for offset in (0, 1, 2):
        yield (
            f"recipes-page-{offset}",
            "POST",
            root + "/_search",
            {
                "query": {
                    "simple_query_string": {
                        "query": "lemon",
                        "fields": ["title", "ingredients"],
                    }
                },
                "sort": [{"prep_time_min": "asc"}],
                "size": 1,
                "from": offset,
            },
        )
    root = "/nmbrs-example-logs"
    yield (
        "logs-create",
        "PUT",
        root,
        create({"message": "text", "loglevel": "keyword", "@timestamp": "date"}),
    )
    for i, (timestamp, level, msg) in enumerate(
        [
            ("11:58:59", "ERROR", "expired error"),
            ("11:59:00", "WARN", "disk error"),
            ("11:59:20", "INFO", "ok"),
            ("11:59:40", "ERROR", "offline"),
            ("11:59:58", "ERROR", "write error"),
        ]
    ):
        yield (
            f"logs-write-{i}",
            "PUT",
            root + "/_doc/" + str(i),
            {
                "@timestamp": "2026-01-01T" + timestamp + "Z",
                "loglevel": level,
                "message": msg,
            },
        )
    yield "logs-refresh", "POST", root + "/_refresh", None
    for n, cutoff in enumerate(("11:59:00", "11:59:01", "12:00:00")):
        yield (
            f"logs-query-{n}",
            "POST",
            root + "/_search",
            {
                "query": {
                    "bool": {
                        "must": [
                            {"query_string": {"query": "error OR loglevel:ERROR"}},
                            {
                                "range": {
                                    "@timestamp": {"gte": "2026-01-01T" + cutoff + "Z"}
                                }
                            },
                        ]
                    }
                },
                "_source": ["message"],
                "sort": [{"@timestamp": {"order": "desc"}}],
            },
        )


def project(op, body):
    if "-query-" in op or "-page-" in op:
        hits = body["hits"]
        result = {
            "total": hits["total"],
            "docs": {h["_id"]: h["_source"] for h in hits["hits"]},
        }
        if len(result["docs"]) != len(hits["hits"]):
            raise ValueError("duplicate hit")
        if op.startswith("logs-"):
            result["order"] = [h["_id"] for h in hits["hits"]]
        return result
    return contract.project(op, body)


if __name__ == "__main__":
    port = int(sys.argv[1])
    contract.check_node(port)
    for index in ("/nmbrs-recipes", "/nmbrs-example-logs"):
        if contract.send(port, "HEAD", index)[0] != 404:
            raise ValueError("Expected fresh example indexes")
    for op, method, uri, data in requests():
        row = dict(id=op, method=method, uri=uri)
        if data is not None:
            row["body"] = contract.compact(data)
        status, body = contract.send(port, method, uri, row.get("body"))
        if status != (
            404
            if op == "recipes-before"
            else 201
            if "-add-" in op or "-write-" in op
            else 200
        ):
            raise ValueError((op, status, body))
        print(contract.compact(dict(row, status=status, expect=project(op, body))))
