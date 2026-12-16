# Protocol checks with nmbrs

The public [CI workflow](../../.github/workflows/ci.yml) runs **nmbrs protocol conformance** for pull requests, merge groups and pushes to main. It checks that the Linux release binary and the fixtures have the same Ferrosa revision, builds the pinned [nmbrs fork](https://github.com/ferrosadb/nmbrs), then starts one isolated node. Each operation and cycle must be present exactly once and match the reference. The job needs no cloud credentials or live reference databases.

## Local run

From the Ferrosa repository root, use Python 3.11 or later, a Rust toolchain and the normal Ferrosa build dependencies. The driver needs zlib and a C toolchain. The Linux build uses clang.

```sh
python3 -m venv target/nmbrs-venv
. target/nmbrs-venv/bin/activate
python -m pip install PyYAML==6.0.3
git clone --no-checkout https://github.com/ferrosadb/nmbrs.git target/nmbrs-source
git -C target/nmbrs-source checkout --detach 0782913952d6decbd095e366eabedc3a90747a89
(
  cd target/nmbrs-source
  RUSTFLAGS="-C force-frame-pointers=yes -C link-arg=-lz" cargo build --locked -p nmbrs --bin nmbrs
)
cargo build --locked -p ferrosa --bin ferrosa
```

Run the following with the virtual environment active. If you set `CARGO_TARGET_DIR`, substitute your actual binary paths.

```sh
(cd bench/nmbrs && python -m unittest -v test_gate)
python bench/nmbrs/gate.py \
  --ferrosa-bin target/debug/ferrosa \
  --nmbrs-bin target/nmbrs-source/target/debug/nmbrs \
  --offset 17500
```

Append `--protocols cql`, `--protocols pg`, `--protocols bolt` or `--protocols sparql` to select one protocol. Change the offset if local ports are busy. Each run creates a fresh temporary data directory and password and removes both on exit. Work from `bench/nmbrs` when adding a case.

## Add a case

1. Add a unique operation to a phase of the appropriate YAML under `workloads/`. Use the existing adapter request shape. For mutations add a follow-up read that checks their effect. Keep independent tests in separate reset scopes.
2. Run the same workload on the reference with concurrency one and write its JSONL result into `references/<protocol>.jsonl`. Keep setup and cycle order identical. The original recordings were made on 2026-12-15 using PostgreSQL 17 with pgvector, Neo4j 5, Oxigraph 0.4.11 and Cassandra 5.0. Review the query, response, and changes to other cycles. Never copy the candidate response into a reference.
3. For documented dialect differences use an independently reviewed assertion in `expected.json`, with an explicit reason. Do not turn an implementation error into an expected failure. Run `python3 manifest.py > fixtures.json` only after review. The manifest detects accidental fixture drift.
4. Run the new case with the affected protocol and then run all four. Check that the old reference cases still run. Keep real credentials, generated node directories and diagnostic logs out of git.

The comparison uses a fixed reference, not a live database on each PR. Refresh it when changing workload semantics or reference versions. This checks query behavior. It does not check throughput, durability under faults, distributed races or subscription delivery. A prior-phase setup error can explain many subsequent differences. The current comparison treats two query refusals as matching and does not verify identical error codes.

### Bolt order

The original Neo4j capture is retained unmodified. Two unordered projections compare the nested property keys and director names as multisets. Missing values, extra duplicates, other properties and ordered lists remain significant. For the movie round trip the workload now sorts the unwound titles before taking three rows. The existing capture returned Movies 01–03, also the first three titles in lexical order in this fixture. The original query sliced an unspecified traversal order first. Re-record that query against Neo4j on the next reference refresh.

### Protocol differences

The SPARQL update must report one insertion and one deletion. Its subsequent
readback is compared independently. The CQL schema inventory includes the
UCS table that the pinned Cassandra version refused to create. Ordinary SQL
and CQL IDs are compared, including generated serial IDs.

The CQL comparison checks the non-frozen UDT field update and the entire
row read back, including both address columns. There are no UDT exclusions.
