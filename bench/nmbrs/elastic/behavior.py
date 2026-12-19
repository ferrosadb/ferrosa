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

"""Record query regressions against a disposable Elasticsearch 8.19.0 node."""

import sys

import contract

INDEX = "/nmbrs-edge"
REFERENCE = contract.ROOT / "behavior.jsonl"


def requests():
    fields = {"label": "keyword", "words": "text", "group": "keyword"}
    props = {k: {"type": v} for k, v in fields.items()}
    yield (
        "edge-create",
        "PUT",
        INDEX,
        {
            "settings": {"number_of_replicas": 0, "number_of_shards": 1},
            "mappings": {"properties": props},
        },
    )
    labels = [
        "ABC",
        "abc",
        "Abc*",
        "Abc?",
        "AbcX",
        "AbcXY",
        "Abc.",
        "é",
        "A+B",
        "A[B]",
        "Abc\\",
        "Abc🙂",
    ]
    words = "red green blue gold pink white black grey cyan orange".split()
    for i, label in enumerate(labels):
        yield (
            f"edge-index-{i}",
            "PUT",
            f"{INDEX}/_doc/{i}",
            {
                "label": label,
                "words": " ".join(words[:i]) or "empty",
                "group": "odd" if i % 2 else "even",
            },
        )
    yield "edge-refresh", "POST", INDEX + "/_refresh", None
    for name, query in queries(words):
        yield (
            "edge-query-" + name,
            "POST",
            INDEX + "/_search",
            {"size": 20, "query": query},
        )


def queries(words):
    even = {"term": {"group": "even"}}
    missing = {"term": {"label": "never"}}
    red = {"match": {"words": "red"}}
    for name, body in [
        ("pure-zero", {"should": [missing], "minimum_should_match": 0}),
        ("negative-only", {"must_not": even}),
        (
            "exclude-zero",
            {"must_not": even, "should": [missing], "minimum_should_match": 0},
        ),
        ("optional", {"filter": even, "should": missing}),
        ("required", {"filter": even, "should": missing, "minimum_should_match": 1}),
        ("nested", {"filter": {"bool": {"must": red, "should": missing}}}),
        (
            "nested-required",
            {
                "filter": {
                    "bool": {"must": red, "should": missing, "minimum_should_match": 1}
                }
            },
        ),
        ("nested-pure", {"must": even, "filter": {"bool": {"should": [missing]}}}),
    ]:
        yield name, {"bool": body}
    for name, inner in [
        ("optional", {"must": red, "should": missing}),
        ("required", {"must": red, "should": missing, "minimum_should_match": 1}),
        ("exclude", {"filter": even, "must_not": red}),
        ("negative", {"must_not": even}),
        ("nested", {"filter": {"bool": {"should": [even, missing]}}, "must": red}),
    ]:
        for boost in (0, 2.5):
            yield (
                f"constant-{name}-{int(boost)}",
                {"constant_score": {"filter": {"bool": inner}, "boost": boost}},
            )
    for kind in ("match", "match_phrase", "match_phrase_prefix"):
        for zero in ("all", "none"):
            for name, text in [
                ("punctuation", "!!!"),
                ("empty", ""),
                ("nonempty", "red"),
            ]:
                yield (
                    f"zero-{kind.replace('_', '-')}-{zero}-{name}",
                    {kind: {"words": {"query": text, "zero_terms_query": zero}}},
                )
    for count in (1, 2, 3, 5, 9, 10):
        selected = words[:count]
        clauses = [{"term": {"words": w}} for w in selected]
        for name, threshold in [
            ("positive", 2),
            ("string", "2"),
            ("negative", -2),
            ("positive-percent", "75%"),
            ("negative-percent", "-25%"),
            ("conditional", "2<-25% 9<-3"),
            ("zero", "0%"),
        ]:
            suffix = f"{count}-{name}"
            yield (
                "bool-" + suffix,
                {"bool": {"should": clauses, "minimum_should_match": threshold}},
            )
            yield (
                "match-" + suffix,
                {
                    "match": {
                        "words": {
                            "query": " ".join(selected),
                            "minimum_should_match": threshold,
                        }
                    }
                },
            )
    for kind, pattern in [("term", "AbC"), ("prefix", "AB"), ("wildcard", "AB*")]:
        for flag in [False, True]:
            yield (
                f"{kind}-fold-{int(flag)}",
                {kind: {"label": {"value": pattern, "case_insensitive": flag}}},
            )
    for name, pattern in [
        ("star", r"Abc\*"),
        ("question", r"Abc\?"),
        ("slash", r"Abc\\"),
        ("single", "Abc?"),
        ("dot", "Abc."),
        ("plus", "A+B"),
        ("brackets", "A[B]"),
        ("unicode", "Abc🙂"),
        ("width", "?"),
        ("literal-prefix", r"Abc\**"),
    ]:
        yield "wildcard-" + name, {"wildcard": {"label": pattern}}
    yield "wildcard-text", {"wildcard": {"words": "RE*"}}
    yield "wildcard-alias", {"wildcard": {"label": {"wildcard": "Abc*"}}}


def project(op, body):
    if not op.startswith("edge-query-"):
        return contract.project(op, body)
    hits = body["hits"]
    result = {"total": hits["total"], "ids": sorted(hit["_id"] for hit in hits["hits"])}
    if op.startswith("edge-query-constant-"):
        result["scores"] = {hit["_id"]: hit["_score"] for hit in hits["hits"]}
    return result


def record(port):
    contract.check_node(port)
    if contract.send(port, "HEAD", INDEX)[0] != 404:
        raise ValueError("Use a fresh reference index")
    for op, method, uri, data in requests():
        row = dict(id=op, method=method, uri=uri)
        if data is not None:
            row["body"] = contract.compact(data)
        status, body = contract.send(port, method, uri, row.get("body"))
        if not 200 <= status < 300:
            raise ValueError((op, status, body))
        print(contract.compact(dict(row, status=status, expect=project(op, body))))


if __name__ == "__main__":
    record(int(sys.argv[1]))
