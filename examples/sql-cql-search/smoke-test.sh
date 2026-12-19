#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
base=${SEARCH_URL:-http://127.0.0.1:7474}
http=(curl -fsS)
if [[ -n "${SEARCH_USER:-}" ]]; then
  http+=(-u "$SEARCH_USER:${SEARCH_PASSWORD:?set SEARCH_PASSWORD}")
fi
psql -X -w -v ON_ERROR_STOP=1 -f insert.sql
cqlsh "${FERROSA_HOST:-127.0.0.1}" "${FERROSA_CQL_PORT:-9042}" -f read.cql |
  grep -E '^[[:space:]]*4[[:space:]]*\|[[:space:]]*north[[:space:]]*\|[[:space:]]*23[[:space:]]*$'
"${http[@]}" -X PUT "$base/weather-demo" --json @mapping.json
psql -X -w -v ON_ERROR_STOP=1 --csv -f export.sql |
  python3 document.py |
  "${http[@]}" -X PUT "$base/weather-demo/_doc/4" --json @-
"${http[@]}" "$base/weather-demo/_search" --json @search.json |
  python3 -c '
import json, sys
hit, = json.load(sys.stdin)["hits"]["hits"]
if hit["_id"] != "4" or hit["_source"] != {"id": 4, "station": "north", "temperature": 23}:
    raise SystemExit(f"Unexpected search result: {hit}")
print(hit["_source"])
'
