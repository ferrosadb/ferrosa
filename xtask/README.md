---
title: "xtask"
executive_summary:
  purpose: >-
    The workspace audit flags code that may hold too much query data in memory.
  critical_items:
    - >-
      A syntax match needs an explanation of how much input can reach it.
---

# xtask

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Spotting a scan that collects everything

A scan that returns one row at a time can still hide a full-table allocation if
an intermediate step collects the iterator. The [syntax audit](src/oom_audit.rs)
finds code shapes that deserve a closer look. It cannot infer the cardinality of
every input.

```mermaid
flowchart LR
    N0["Rust source"] --> N1["Syntax tree"] --> N2["Findings"] --> N3["Allowlist check"]
```

Inspect the caller before accepting a finding. A vector of column names grows
with schema width. A vector of every selected row grows with the query. The
[allocator helper](../tools/alloc-count/README.md) can test a concrete case when
the syntax alone leaves that distinction open.

The [command tests](tests/oom_audit_cli.rs) check how a finding affects the exit
status. Review the
[allowlist](../verification/p0-oom-guard/oom-audit-allow.toml) when local and CI
results disagree.

## Workspace connections

This package stands alone in the workspace.

[Cargo manifest](Cargo.toml) · [Source](src/)

## `p0-oom-audit`

The static AST audit (Layer 1) of the P0 OOM guard — see
[implementation](src/oom_audit.rs). It parses
every audited crate's `src/` with `syn` and reports read-path materialization
shapes (`Vec<Partition>`/`Vec<Row>` returns, `.collect::<Vec<..>>()` over a scan,
`read_range(None, None, ..)`, row-data clones, hardcoded result caps, …). It is
**AST-based on purpose**: a source-grep test is what certified the original OOM.
See the module header of [`src/oom_audit.rs`](src/oom_audit.rs) and decision D2
in the blueprint.

```bash
# Advisory run against this checkout (prints findings, always exits 0).
cargo run -p xtask --all-features -- p0-oom-audit

# The enforced gate, as CI runs it. An expired allow entry fails this.
cargo run -p xtask --all-features -- p0-oom-audit --enforce --today "$(date -u +%F)"
```

| Flag | Meaning |
|---|---|
| `--enforce` | Exit 1 when any non-whitelisted finding remains. Without it the audit is advisory and always exits 0. |
| `--today YYYY-MM-DD` | The date the expiry check is evaluated against. The CLI passes the run date; lib code never reads the clock, so results are reproducible. |
| `--warn-within DAYS` | Warn-ahead window, default `21`. See below. |
| `--root PATH` | Audit another checkout (e.g. a feature-branch worktree). |

### What the audit reports

* **Findings** (`rule::*`) — decide the verdict. `--enforce` exits 1 on any of them.
* **Warnings** (`warning::*`) — advisory only, never affect the exit code:
  * `expiring-allow-entry` — an allowlist entry whose `expires` is inside the
    warn-ahead window (or is today). The message names the owner, rule, path,
    expiry and days remaining. This exists because an allow entry is silently
    fine until the instant it blocks every PR: on 2026-10-01 nine entries dated
    2026-09-30 expired at once and turned `main` red on the next push. A warning
    is the advance notice that keeps that from being a surprise.
  * `unparseable-allow-expiry` — an `expires` that is not a valid `YYYY-MM-DD`
    date. Such an entry can neither warn ahead nor (reliably) expire, so it is
    reported rather than silently skipped.

An already-expired entry is a **finding**, never also a warning. The two halves
of the contract are separate and are covered by
[`tests/oom_audit_cli.rs`](tests/oom_audit_cli.rs) (the process-boundary
invariants) and the unit tests in `src/oom_audit.rs` (including a check that the
lexicographic expiry compare agrees with real calendar arithmetic on every
shipped entry).

### Where it runs

* `ci.yml` — the `clippy` job's audit step, per PR / push to main / merge queue.
* `.github/workflows/oom-audit-daily.yml` — **daily**, so a date-triggered
  failure is seen on `main` first instead of ambushing whichever PR runs next.
  Pinned by `tests/ci/test_oom_audit_daily_workflow.py`.
* `.pre-commit-config.yaml` — the `p0-oom-audit-prepush` hook, same command.

---

Previous · [Tracking unverified claims](../red-ledger/README.md)

Next · [How many bytes did this call request?](../tools/alloc-count/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
