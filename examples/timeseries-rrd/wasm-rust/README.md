---
title: "Rust WASM RRD Aggregates"
executive_summary:
  purpose: >-
    These guests compute statistics as readings arrive.
  critical_items:
    - >-
      Each bucket needs independent aggregate state.
---

# Rust WASM RRD Aggregates

[Ferrosa internals](../../../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## An aggregate with no row buffer

Take readings 3 and 4. Their root mean square is the square root of 12.5. Once
you have accumulated 25 and a count of two, you can discard both inputs. The
[RMS guest](rms/src/lib.rs) shows why a long time bucket need not imply a large
guest heap.

```mermaid
flowchart TD
    N0["Sample"] --> N1["Update"] --> N2["Running state"] --> N3["Finalize"] --> N4["Bucket value"]
    N2 --> N1
```

Feed both guests a bucket of constant 4s. The RMS should be 4 and the
[standard deviation](stddev/src/lib.rs) should be zero. Repeat after a
bucket of varying readings to detect state leaking across buckets.

These guests export core Wasm functions. The [scalar example](../../advanced-aggregation/guest/README.md)
uses the Component Model.

## Aggregate exports

These examples show Rust-authored streaming aggregate functions for time-series
rollups. Each crate keeps bounded scalar state, consumes one sensor value per
`update(value: f64)` call, and returns one `f64` from `finalize()`.

Build-check the core WASM examples:

```bash
rustup target add wasm32-unknown-unknown
cargo check --target wasm32-unknown-unknown --manifest-path stddev/Cargo.toml
cargo check --target wasm32-unknown-unknown --manifest-path rms/Cargo.toml
```

Compile a release artifact:

```bash
cargo build --release --target wasm32-unknown-unknown --manifest-path stddev/Cargo.toml
cargo build --release --target wasm32-unknown-unknown --manifest-path rms/Cargo.toml
```

Ferrosa stores and executes Component Model WASM. These crates intentionally
show the allocation-free Rust aggregate logic as core WASM exports; package the
compiled core module as a component before loading it. In production, prefer a
`cargo-component`/`wit-bindgen` build that exports a world with `init`,
`update`, and `finalize`. For simple core modules, the packaging step starts
with:

```bash
wasm-tools component new \
  stddev/target/wasm32-unknown-unknown/release/ferrosa_rrd_stddev.wasm \
  -o stddev.wasm
```

Then load the vetted artifact through the admin-only CQL file form:

```sql
CREATE OR REPLACE FUNCTION plant.stddev(value double)
  CALLED ON NULL INPUT
  RETURNS double
  LANGUAGE wasm
  AS FILE '/secure/udf/stddev.wasm';
```

Use `stddev` for vibration volatility and `rms` for vibration energy. RMS is a
good fit for rotating-equipment sensors because it tracks sustained oscillation
amplitude better than a single peak sample.

---

Previous · [Two calls through one export](../../advanced-aggregation/guest/README.md)

Next · [Diagnosing a failed CQL connection](../../../ferrosa-ctl/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../../../LICENSE). See [NOTICE](../../../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
