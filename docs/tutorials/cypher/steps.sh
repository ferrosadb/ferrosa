#!/usr/bin/env bash
# Every command shown in cypher.adoc, in page order.
# scripts/docs/README.md describes the format.

# tag::terminal[]
source ~/ferrosa-clients/bin/activate
# end::terminal[]

# tag::tables[]
cqlsh -u ferrosa_admin -p ferrosa_admin 127.0.0.1 <<'CQL'
CREATE KEYSPACE social WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE social.people (name text PRIMARY KEY, city text, age int)
  WITH extensions = {'graph.type': 'vertex', 'graph.label': 'Person'};

CREATE TABLE social.follows (follower text, followed text, since int, PRIMARY KEY (follower, followed))
  WITH extensions = {
    'graph.type': 'edge', 'graph.label': 'FOLLOWS',
    'graph.source': 'follower', 'graph.source_label': 'Person',
    'graph.target': 'followed', 'graph.target_label': 'Person'};
CQL
# end::tables[]

# tag::rows[]
cqlsh -u ferrosa_admin -p ferrosa_admin 127.0.0.1 <<'CQL'
INSERT INTO social.people (name, city, age) VALUES ('ana', 'Oslo', 34);
INSERT INTO social.people (name, city, age) VALUES ('ben', 'Lima', 29);
INSERT INTO social.people (name, city, age) VALUES ('caro', 'Oslo', 41);
INSERT INTO social.follows (follower, followed, since) VALUES ('ana', 'ben', 2021);
INSERT INTO social.follows (follower, followed, since) VALUES ('ben', 'caro', 2023);
CQL
# end::rows[]

# tag::first-query[]
curl -sS -u ferrosa_admin -w '\n' http://127.0.0.1:7474/graph/query \
  -H 'Content-Type: application/json' \
  -d '{"keyspace": "social", "query": "MATCH (a:Person)-[:FOLLOWS]->(b:Person) RETURN a.name, b.name ORDER BY a.name"}' |
  python3 -m json.tool
# end::first-query[]

# tag::helper[]
cat > ~/ask-graph.py <<'EOF'
"""Send one Cypher query to Ferrosa and print the rows of the answer."""
import base64, json, sys, urllib.error, urllib.request

body = json.dumps({"keyspace": "social", "query": sys.argv[1]}).encode()
login = base64.b64encode(b"ferrosa_admin:ferrosa_admin").decode()
request = urllib.request.Request("http://127.0.0.1:7474/graph/query", body, {
    "Content-Type": "application/json", "Authorization": "Basic " + login})
try:
    with urllib.request.urlopen(request) as reply:
        for row in json.load(reply)["rows"]:
            print(*row, sep=" | ")
except urllib.error.HTTPError as problem:
    sys.exit(f"{problem.code}: {json.load(problem)['error']}")
EOF
# end::helper[]

# tag::nodes[]
python3 ~/ask-graph.py "MATCH (n:Person) RETURN n.name, n.city, n.age ORDER BY n.age"
# end::nodes[]

# tag::one-node[]
python3 ~/ask-graph.py "MATCH (n:Person {name: 'ana'}) RETURN n.city"
# end::one-node[]

# tag::two-hops[]
python3 ~/ask-graph.py "MATCH (a:Person {name: 'ana'})-[:FOLLOWS]->(b:Person)-[:FOLLOWS]->(c:Person) RETURN b.name, c.name"
# end::two-hops[]

# tag::since[]
python3 ~/ask-graph.py "MATCH (a:Person)-[f:FOLLOWS]->(b:Person) RETURN a.name, f.since, b.name ORDER BY f.since"
# end::since[]

# tag::backwards[]
python3 ~/ask-graph.py "MATCH (a:Person {name: 'caro'})<-[:FOLLOWS]-(b:Person) RETURN b.name"
# end::backwards[]

# tag::either-way[]
python3 ~/ask-graph.py "MATCH (a:Person {name: 'ben'})-[:FOLLOWS]-(b:Person) RETURN b.name ORDER BY b.name"
# end::either-way[]

# tag::optional[]
python3 ~/ask-graph.py "MATCH (a:Person) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:Person) RETURN a.name, b.name ORDER BY a.name"
# end::optional[]

# tag::where[]
python3 ~/ask-graph.py "MATCH (n:Person) WHERE n.city = 'Oslo' AND NOT n.age > 40 RETURN n.name"
python3 ~/ask-graph.py "MATCH (a:Person)-[f:FOLLOWS]->(b:Person) WHERE f.since >= 2022 RETURN a.name, b.name"
# end::where[]

# tag::count[]
python3 ~/ask-graph.py "MATCH (n:Person) RETURN n.city AS city, count(n) AS people, max(n.age) AS oldest ORDER BY city"
# end::count[]

# tag::create[]
python3 ~/ask-graph.py "CREATE (n:Person {name: 'dan', city: 'Rome', age: 50})"
python3 ~/ask-graph.py "MATCH (a:Person {name: 'dan'}), (b:Person {name: 'ana'}) CREATE (a)-[:FOLLOWS]->(b)"
python3 ~/ask-graph.py "MATCH (n:Person {name: 'dan'}) SET n.age = 51"
# end::create[]

# tag::created[]
python3 ~/ask-graph.py "MATCH (a:Person {name: 'dan'})-[:FOLLOWS]->(b:Person) RETURN a.age, b.name"
# end::created[]

# tag::same-rows[]
cqlsh -u ferrosa_admin -p ferrosa_admin 127.0.0.1 <<'CQL'
SELECT name, city, age FROM social.people WHERE name = 'dan';
CQL
# end::same-rows[]

# tag::delete-refused[]
python3 ~/ask-graph.py "MATCH (n:Person {name: 'dan'}) DELETE n"
# end::delete-refused[]

# tag::delete[]
python3 ~/ask-graph.py "MATCH (n:Person {name: 'dan'}) DETACH DELETE n"
python3 ~/ask-graph.py "MATCH (n:Person) RETURN count(n)"
# end::delete[]

# tag::explain[]
curl -sS -u ferrosa_admin http://127.0.0.1:7474/graph/explain \
  -H 'Content-Type: application/json' \
  -d '{"keyspace": "social", "query": "MATCH (a:Person)-[:FOLLOWS]->(b:Person) RETURN b.name"}' |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["plan"])'
# end::explain[]

# tag::bolt[]
pip install -q neo4j
cat > ~/graph.py <<'EOF'
from neo4j import GraphDatabase

login = ("ferrosa_admin", "ferrosa_admin")
with GraphDatabase.driver("bolt://127.0.0.1:7687", auth=login) as driver:
    records, _, _ = driver.execute_query(
        "MATCH (a:Person {name: $name})-[:FOLLOWS]->(b:Person) RETURN b.name AS follows",
        name="ana", database_="social")
    for record in records:
        print("ana follows", record["follows"])
EOF
python ~/graph.py
# end::bolt[]

# tag::unsupported[]
python3 ~/ask-graph.py "MATCH (n) RETURN n.name"
# end::unsupported[]

# tag::clean[]
cqlsh -u ferrosa_admin -p ferrosa_admin 127.0.0.1 -e "DROP KEYSPACE social"
rm ~/ask-graph.py ~/graph.py
# end::clean[]
