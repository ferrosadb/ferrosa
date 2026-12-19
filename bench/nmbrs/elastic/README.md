# Elasticsearch reference capture

The [nmbrs harness](../README.md#elasticsearch-v8-api-inventory) runs three
native YAML workloads from the pinned fork. These Python tools reproduce
the fixtures and report differences for Ferrosa CI. The fork also ships
a Rust checker for standalone use.

Set `NMBRS_SOURCE` to the absolute path of the pinned nmbrs checkout.
From this directory run `python3 -m unittest discover` to check the workloads,
recorded operations and generated YAML. Use a fresh disposable Elasticsearch
8.19.0 data directory for each recording. The inventory changes indexes,
connectors and cluster resources.

```sh
"$ES_HOME/bin/elasticsearch" -Ediscovery.type=single-node \
  -Enetwork.host=127.0.0.1 -Ehttp.port=19219 -Etransport.port=19319 \
  -Expack.security.enabled=false -Expack.ml.enabled=false \
  -Eingest.geoip.downloader.enabled=false -Epath.data="$(mktemp -d)" \
  -Ecluster.name=nmbrs-es819-isolated -Enode.name=nmbrs-es819
```

From a second terminal run one recording command per instance.

```sh
curl -fsSL https://www.elastic.co/docs/api/doc/elasticsearch/v8.json -o /tmp/elastic-v8.json
python3 contract.py --record /tmp/elastic-v8.json
python3 behavior.py 19219 > /tmp/behavior.jsonl
python3 examples.py 19219 > /tmp/examples.jsonl
```

The inventory recorder checks the OpenAPI digest and writes `v8.jsonl` in
the checkout. Review both temporary JSONL files before replacing the query and example references.
Regenerate the native YAML after a reviewed fixture change.

```sh
python3 - <<'PY'
import behavior, contract, examples
for ref in (contract.REFERENCE, behavior.REFERENCE, examples.REFERENCE):
    contract.workload(ref.with_suffix(".yaml"), f"{ref.stem}-results.jsonl", 19219, ref)
PY
```

Replay each workload with the fork’s Rust checker against a fresh reference
node before pinning the new commit. Each recorded status and selected response
field must match.
