---
title: "red-ledger"
executive_summary:
  purpose: >-
    This crate connects formal claims to implementation evidence without
    importing the server.
  critical_items:
    - >-
      Generated rows change when the corresponding Lean claims change.
---

# red-ledger

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Tracking unverified claims

An open claim needs to stay visible even when there is no Rust test for it yet.
This crate stores the outstanding items as data. Compare [the exported
rows](src/reds.rs) with [the test](tests/reds.rs) that pins the count.

```mermaid
flowchart LR
    N0["Lean ledger"] --> N1["Export"] --> N2["Generated rows"] --> N3["Rust test"]
```

To close a claim, first add the regression test where the behavior lives. Mark
the corresponding Lean item as met and regenerate the table with [the
generator](../scripts/red_ledger.py). Review the missing row and the count
change together. Hand editing the generated table would lose the connection to
the model.

[Met claims](src/met.rs) sit alongside outstanding claims. Run `cargo test -p
red-ledger` to check the Rust side. Regeneration also requires the [Lean
export](../verification/lean4/README.md).

## Workspace connections

This package stands alone in the workspace.

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Matching proof assumptions to code](../verification/lean4/README.md)

Next · [Spotting a scan that collects everything](../xtask/README.md)
