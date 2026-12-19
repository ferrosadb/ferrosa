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

"""Record public Elastic application and analytics workflows on Elasticsearch 8.19."""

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

    yield from public_data()
    yield from event_data()


def dataset(name, schema, rows, searches):
    """Create a single-shard fixture and check each bulk item before searching."""
    root = "/nmbrs-example-" + name
    mapping = {field: {"type": kind} for field, kind in schema.items()}
    yield (
        name + "-create",
        "PUT",
        root,
        {
            "settings": {"number_of_shards": 1, "number_of_replicas": 0},
            "mappings": {"properties": mapping},
        },
    )
    lines = []
    for number, row in enumerate(rows, 1):
        lines.append(contract.compact({"index": {"_id": str(number)}}))
        lines.append(contract.compact(dict(zip(schema, row, strict=True))))
    yield name + "-bulk", "POST", root + "/_bulk?refresh=true", "\n".join(lines) + "\n"
    for label, body in searches.items():
        yield name + "-query-" + label, "POST", root + "/_search", body


def metric(kind, field, **options):
    return {kind: {"field": field, **options}}


def report(query, **aggs):
    return {"size": 0, "query": query, "aggs": aggs}


def filtered(*conditions):
    return {"bool": {"filter": list(conditions)}}


def public_data():
    all_rows = {"match_all": {}}
    yield from dataset(
        "cdc",
        dict(state="keyword", indicator="keyword", rate="double"),
        [
            ("OR", "exercise", 21.5),
            ("WA", "exercise", 24.5),
            ("OR", "nutrition", 18),
            ("CA", "exercise", None),
        ],
        {
            "rates": report(
                {"term": {"indicator": "exercise"}}, rates=metric("stats", "rate")
            ),
            "missing": {
                "query": {"bool": {"must_not": [{"exists": {"field": "rate"}}]}}
            },
        },
    )
    yield from dataset(
        "donorschoose",
        dict(subjects="keyword", funded="boolean", cost="integer"),
        [
            (["math", "art", "art"], True, 110),
            (["art"], False, 300),
            (["math"], True, 90),
        ],
        {
            "subjects": report(all_rows, subjects=metric("terms", "subjects")),
            "funded": report({"term": {"funded": True}}, cost=metric("sum", "cost")),
        },
    )
    yield from dataset(
        "earthquakes",
        dict(place="text", magnitude="double", depth="integer"),
        [("North ridge", 4.9, 1), ("South ridge", 5, 10), ("Sea", 6, 50)],
        {
            "shallow": {
                "query": filtered(
                    {"range": {"magnitude": {"gte": 5}}},
                    {"range": {"depth": {"lt": 50}}},
                )
            },
            "largest": {
                "query": all_rows,
                "sort": [{"magnitude": "desc"}],
                "size": 2,
                "_source": ["place", "magnitude"],
            },
        },
    )
    yield from dataset(
        "nhl",
        dict(team="keyword", event="keyword", x="integer", y="integer"),
        [("home", "shot", -5, 2), ("home", "goal", 10, 1), ("away", "goal", -12, 3)],
        {
            "goals": report({"term": {"event": "goal"}}, teams=metric("terms", "team")),
            "zone": {"query": {"range": {"x": {"lt": 0}}}, "_source": ["x", "y"]},
        },
    )
    yield from dataset(
        "restaurants",
        dict(borough="keyword", cuisine="keyword", grade="keyword", score="integer"),
        [
            ("Queens", "Thai", "A", 10),
            ("Queens", "Thai", "B", 19),
            ("Bronx", "Thai", "A", 12),
            ("Queens", "Greek", "A", 9),
        ],
        {
            "inspections": {
                "query": filtered(
                    {"term": {"borough": "Queens"}}, {"term": {"grade": "A"}}
                ),
                "sort": [{"score": "asc"}],
            },
            "cuisines": report(
                {"term": {"borough": "Queens"}},
                popular=metric("terms", "cuisine", size=1),
            ),
        },
    )
    yield from dataset(
        "traffic",
        dict(borough="keyword", injured="integer", factor="keyword"),
        [("Queens", 0, "visibility"), ("Queens", 1, "speed"), ("Bronx", 2, "speed")],
        {
            "injuries": report(
                {"range": {"injured": {"gt": 0}}},
                factors=metric("terms", "factor"),
                people=metric("sum", "injured"),
            ),
            "none": {"query": {"range": {"injured": {"gt": 2}}}},
        },
    )
    yield from dataset(
        "usfec",
        dict(candidate="keyword", state="keyword", amount="double"),
        [("A", "CA", 100.25), ("A", "WA", -25.25), ("B", "CA", 200)],
        {
            "net": report({"term": {"candidate": "A"}}, net=metric("sum", "amount")),
            "refunds": {"query": {"range": {"amount": {"lt": 0}}}},
        },
    )
    yield from dataset(
        "transactions",
        dict(
            account_id="keyword",
            description="text",
            currency="keyword",
            amount="double",
            timestamp="date",
        ),
        [
            ("abc", "John Smith", "USD", 10, "2026-01-01"),
            ("abc", "John Smith", "USD", 20, "2026-01-02"),
            ("def", "John Smith", "EUR", 20, "2026-01-02"),
            ("abc", "Joan", "EUR", 25, "2026-01-03"),
        ],
        {
            "history": {
                "query": {
                    "bool": {
                        "must": [
                            {"match": {"account_id": "abc"}},
                            {"match": {"description": "john"}},
                        ],
                        "filter": [{"range": {"amount": {"gte": 10, "lte": 20}}}],
                    }
                },
                "sort": [{"timestamp": "desc"}],
            },
            "dated": {
                "query": {
                    "bool": {
                        "must": [
                            {"match": {"account_id": "abc"}},
                            {"match": {"description": "john"}},
                        ],
                        "filter": {"range": {"timestamp": {"gte": "2026-01-02"}}},
                    }
                },
                "sort": [{"timestamp": {"order": "desc"}}],
            },
            "filtered": {
                "query": {
                    "bool": {
                        "must": [{"match": {"description": "john"}}],
                        "filter": [
                            {"range": {"timestamp": {"gte": "2026-01-02"}}},
                            {"term": {"account_id": "abc"}},
                        ],
                    }
                },
                "sort": [{"timestamp": "desc"}],
            },
            "lean": {
                "query": {"term": {"account_id": "abc"}},
                "sort": [{"timestamp": "desc"}],
                "size": 10,
                "track_total_hits": False,
            },
            "counted": {
                "query": {"term": {"account_id": "abc"}},
                "sort": [{"timestamp": "desc"}],
                "size": 1,
                "track_total_hits": True,
            },
            "currency": report(
                {"term": {"account_id": "abc"}}, currencies=metric("terms", "currency")
            ),
            "daily": report(
                filtered(
                    {"term": {"account_id": "abc"}},
                    {"term": {"currency": "USD"}},
                    {"range": {"timestamp": {"gte": "2026-01-01", "lt": "2026-01-02"}}},
                ),
                volume=metric("sum", "amount"),
            ),
        },
    )
    yield from dataset(
        "ama",
        dict(topics="keyword", business_group="keyword"),
        [
            (["search", "logs"], "Training"),
            (["search"], "Engineering"),
            ([], "Training"),
        ],
        {
            "all": {"query": all_rows},
            "topics": report(
                {"term": {"business_group": "Training"}},
                topics=metric("terms", "topics"),
            ),
        },
    )
    yield from dataset(
        "coffee",
        dict(beverageClass="keyword", beverage="keyword", quadId="integer"),
        [("hot", "Mocha", 1), ("hot", "Tea", 2), ("cold", "Tea", 1)],
        {
            "all": {"query": all_rows},
            "hot": report(
                {"term": {"beverageClass": "hot"}}, drinks=metric("terms", "beverage")
            ),
        },
    )


def event_data():
    window = {
        "range": {"at": {"gte": "2026-01-01T11:59:00Z", "lt": "2026-01-01T12:00:00Z"}}
    }
    before, start, end, after = (
        "2026-01-01T" + t + "Z"
        for t in ("11:58:59", "11:59:00", "11:59:59", "12:00:00")
    )
    yield from dataset(
        "web",
        dict(
            format="keyword",
            status="integer",
            path="keyword",
            bytes="integer",
            at="date",
        ),
        [
            ("apache", 404, "/missing", 20, start),
            ("nginx", 502, "/api", 30, end),
            ("nginx_json", 200, "/api", 40, end),
            ("nginx_plus", 503, "/api", 70, after),
            ("apache", 500, "/api", 20, before),
        ],
        {
            "errors": report(
                filtered(window, {"range": {"status": {"gte": 400}}}),
                paths=metric("terms", "path"),
                traffic=metric("sum", "bytes"),
            ),
            "upstream": {
                "query": filtered(
                    {"terms": {"format": ["nginx", "nginx_json", "nginx_plus"]}},
                    {"range": {"status": {"gte": 500}}},
                )
            },
            "access": {
                "query": {"term": {"format": "apache"}},
                "sort": [{"at": "desc"}],
                "_source": ["path", "status"],
            },
        },
    )
    yield from dataset(
        "twitter",
        dict(text="text", tags="keyword", at="date"),
        [
            ("search now", ["rust", "db"], start),
            ("search later", ["db"], end),
            ("search today", ["old"], before),
            ("news", ["rust"], end),
        ],
        {
            "trends": report(
                filtered(window, {"query_string": {"query": "text:search"}}),
                tags=metric("terms", "tags"),
            ),
            "fresh": {"query": window, "_source": ["text"]},
        },
    )
    yield from dataset(
        "hosts",
        dict(hostname="keyword", used_p="double", iowait="integer", at="date"),
        [
            ("alpha", 0.75, 2, before),
            ("alpha", 0.875, 5, start),
            ("alpha", 0.5, 12, end),
            ("beta", 0.25, 1, before),
            ("gamma", 0.125, 0, end),
        ],
        {
            "filesystem": report(
                filtered(window, {"term": {"hostname": "alpha"}}),
                disk_usage=metric("max", "used_p"),
            ),
            "iowait": report(
                filtered(window, {"term": {"hostname": "alpha"}}),
                cpu=metric("stats", "iowait"),
            ),
            "history": report(
                {"range": {"at": {"lt": start}}}, hosts=metric("terms", "hostname")
            ),
            "recent": report(window, hosts=metric("terms", "hostname")),
            "silent": {"query": filtered(window, {"term": {"hostname": "beta"}})},
        },
    )
    yield from dataset(
        "cef",
        dict(
            sourceAddress="keyword",
            categoryBehaviour="keyword",
            user="keyword",
            at="date",
        ),
        [
            ("192.0.2.1", "failure", "lee", start),
            ("192.0.2.1", "failure", "sam", end),
            ("192.0.2.1", "success", "sam", end),
            ("internal", "success", "lee", start),
            ("192.0.2.2", "failure", "kim", before),
        ],
        {
            "failed": report(
                filtered(window, {"term": {"categoryBehaviour": "failure"}}),
                sources=metric("terms", "sourceAddress"),
                users=metric("terms", "user"),
            ),
            "external": {
                "query": {
                    "bool": {
                        "filter": [window, {"term": {"categoryBehaviour": "success"}}],
                        "must_not": [{"term": {"sourceAddress": "internal"}}],
                    }
                }
            },
            "indicator": {
                "query": {"terms": {"sourceAddress": ["192.0.2.2", "192.0.2.9"]}}
            },
        },
    )
    yield from dataset(
        "connections",
        dict(source_dest="keyword", port="integer", domain="keyword", at="date"),
        [
            ("a-b", 80, "one.example", start),
            ("a-b", 80, "one.example", end),
            ("a-b", 443, "two.example", end),
            ("b-a", 53, "excluded.example", start),
            ("a-b", 22, "old.example", before),
        ],
        {
            "ports": report(
                filtered(window, {"term": {"source_dest": "a-b"}}),
                ports=metric("terms", "port"),
            ),
            "domains": report(
                {
                    "bool": {
                        "filter": [window],
                        "must_not": [{"terms": {"domain": ["excluded.example"]}}],
                    }
                },
                hostnames=metric("terms", "domain"),
            ),
        },
    )
    yield from dataset(
        "audit",
        dict(
            user="keyword",
            event_type="keyword",
            process="keyword",
            host="keyword",
            at="date",
        ),
        [
            ("al", "start", "reader", "one", before),
            ("al", "start", "reader", "two", start),
            ("al", "start", "editor", "one", end),
            ("bo", "add", None, "two", end),
            ("bo", "remove", None, "one", start),
        ],
        {
            "started": report(
                filtered(window, {"term": {"event_type": "start"}}),
                processes=metric("terms", "process"),
            ),
            "baseline": report(
                {"range": {"at": {"lt": start}}}, processes=metric("terms", "process")
            ),
            "new": {
                "query": {
                    "bool": {
                        "filter": [window, {"exists": {"field": "process"}}],
                        "must_not": [{"term": {"process": "reader"}}],
                    }
                }
            },
            "hosts": report({"term": {"user": "al"}}, hosts=metric("terms", "host")),
            "accounts": report(
                filtered(window, {"terms": {"event_type": ["add", "remove"]}}),
                types=metric("terms", "event_type"),
                users=metric("terms", "user"),
            ),
        },
    )
    yield from dataset(
        "maps",
        dict(
            feature="keyword", latitude="double", longitude="double", region="keyword"
        ),
        [
            ("airport", 42.36, -71.0, "east"),
            ("lightning", 42.42, -71.1, "east"),
            ("flight", 44.81, -68.82, "north"),
        ],
        {
            "viewport": {
                "query": filtered(
                    {"range": {"latitude": {"gte": 42, "lt": 43}}},
                    {"range": {"longitude": {"gte": -72, "lte": -71}}},
                )
            },
            "regions": report({"match_all": {}}, regions=metric("terms", "region")),
        },
    )

    yield from dataset(
        "indicators",
        dict(kind="keyword", value="keyword", family="keyword", at="date"),
        [
            ("domain", "first.example", "red", before),
            ("domain", "second.example", "red", start),
            ("ip", "198.51.100.3", "blue", end),
            ("ip", "198.51.100.3", "blue", after),
        ],
        {
            "observed": report(window, families=metric("terms", "family")),
            "recent": {
                "query": filtered(window, {"term": {"kind": "ip"}}),
                "_source": ["value", "family"],
            },
            "related": {
                "query": {"terms": {"value": ["first.example", "second.example"]}},
                "sort": [{"at": "desc"}],
            },
        },
    )


def encode(data):
    return data if isinstance(data, str) else contract.compact(data)


def project(op, body):
    if op.endswith("-bulk"):
        return contract.project("bulk", body)
    if "-query-" in op or "-page-" in op:
        hits = body["hits"]
        result = {
            **({"total": hits["total"]} if "total" in hits else {"total_absent": True}),
            "docs": {h["_id"]: h["_source"] for h in hits["hits"]},
        }
        if len(result["docs"]) != len(hits["hits"]):
            raise ValueError("duplicate hit")
        if "aggregations" in body:
            result["aggregations"] = body["aggregations"]
        if op.startswith("logs-") or any("sort" in h for h in hits["hits"]):
            result["order"] = [h["_id"] for h in hits["hits"]]
        return result
    return contract.project(op, body)


if __name__ == "__main__":
    port = int(sys.argv[1])
    contract.check_node(port)
    for name, method, index, _ in requests():
        if not name.endswith("-create"):
            continue
        if contract.send(port, "HEAD", index)[0] != 404:
            raise ValueError("Expected fresh example indexes")
    for op, method, uri, data in requests():
        row = dict(id=op, method=method, uri=uri)
        if data is not None:
            row["body"] = encode(data)
        status, body = contract.send(
            port, method, uri, row.get("body"), contract.content_type(row)
        )
        if status != (
            404
            if op == "recipes-before"
            else 201
            if "-add-" in op or "-write-" in op
            else 200
        ):
            raise ValueError((op, status, body))
        if op.endswith("-bulk") and body["errors"]:
            raise ValueError((op, body))
        print(contract.compact(dict(row, status=status, expect=project(op, body))))
