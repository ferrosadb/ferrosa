# CLAUDE.md

Guidance for Claude Code working in this repository.

## STOP: memory-public is NOT TO BE USED

**`ferrosadb/ferrosa-memory` (memory-public) is old and must never be used.** <!-- memory-public-ok: the rule itself -->
Use **`ferrosadb/ferrosa-memory-private`** for every build, clone, CI checkout,
version pin, submodule, release download and doc link.

The public repo is a filtered mirror of private. They share tag names but not
code: on 2026-09-11 the mirror was at schema v64 and private at v66. Anything
built, cloned, pinned or downloaded from the mirror silently downgrades schemas
and breaks installs. Its release workflows are disabled, so its releases are
stale forever.

Check this repo with `scripts/guard-no-memory-public.sh` (CI runs it). A line
that must name the public repo, such as this rule's own text, carries the
marker `memory-public-ok: <reason>`.

End-user install scripts in this repo still download from memory-public,
because anonymous users get a 404 from the private repo. Each such line is a
KNOWN VIOLATION tracked by forge task t_03a95aa5 (move end-user downloads to
downloads.ferrosa.ai). List them with `git grep -n 'KNOWN VIOLATION t_03a95aa5'`.

## Project Overview

Ferrosa is a developer-preview database in Rust with Cassandra-compatible
client protocols and optional object storage. See the [internals guide](README.md)
for query paths, cluster coordination, file formats and verification. Use the
[workspace manifest](Cargo.toml) for the current set of crates.

Public user documentation lives in the separate Ferrosa Docs repository.
Packaging scripts live in `install/`, examples in `examples/`, and vendored
upstream CQL examples in [cassandra](cassandra/README.md).

## Development Process

### Use `/tdd` for all implementation work

Every new feature and bug fix must follow the `/tdd` skill (red-green-refactor). Write the failing test first, make it pass, then refactor. No code lands without a test that exercises it.

### Use Rust skills and knowledge

Always apply Rust idioms and best practices. Use the language's type system to prevent bugs at compile time. Prefer `Result` over panics, ownership over reference counting, iterators over manual loops, and exhaustive matches over wildcards.

### Hygiene checklist (every change)

1. `cargo fmt` — format before anything else
2. `cargo clippy --all-targets` — zero warnings, no suppressions without justification
3. `cargo test -p <crate>` — affected crate tests pass
4. `cargo build --all-targets` — full workspace compiles clean
5. Feature branch — never commit to main directly
6. **Update the modified crate's docs** — see the rule below.

### Per-crate docs are part of "done"

Update a crate’s README when its behavior, public API, dependencies or known
limitations change. Explain what it does, how to trace an operation and which
other crates use it. Keep the [reading guide](README.md#contents) in sync.

Keep design documents in the private coordination repository. Executable
models and CI fixtures live in [verification](verification/lean4/README.md).
The cluster failure table and its ID baseline are [test inputs](ferrosa-cluster/verification/).

The `crate-docs-reminder` hook warns about staged Rust source changes without
a matching README update. Set `FERROSA_CRATE_DOCS_STRICT=1` to make it block.

### CI must pass before pushing

Before pushing, run `cargo fmt --check` and `cargo clippy --all-targets` on the workspace, and `cargo test` on the crates you changed. The pre-push hook does this; do not skip it. CI runs the whole workspace's tests on every PR, so don't run them locally for a push. Do not push and hope.

## Releases

- **Do not bump `[workspace.package] version` in a PR**, and never by hand. After every merge the `ferrosa-release-bot` App bumps main (`scripts/semver-bump --release` in `.github/workflows/semver.yml`) and tags it `semver-v<version>`. See "Versioning" in [CONTRIBUTING.md](CONTRIBUTING.md). **Main leads:** nightly (`<version>-nightly`) and stable (`vX.Y.Z`) releases take main's version as-is and refuse to release below the latest stable tag.
- Give the PR a **Conventional Commit title** (`feat:`, `fix:`, `feat!:`) — it sets the bump, and the `Semver` check refuses anything else. Commit subjects are conventional too (the commit-msg hook).
- Releases are **tag-only** (the `main` ruleset forbids direct pushes). Nightly cuts are GitHub **prereleases** (nightly channel); a maintainer **promotes** one to **stable** via the *Promote Release to Stable* workflow.

## Test Policy

Non-negotiable rules for all agents:

- **No `#[ignore]`** — Zero legitimately ignored tests in this codebase.
- **Slow tests** — behind the crate feature `slow-tests` inside a `mod slow`; PR CI skips `::slow::`; `nightly-slow-tests.yml` runs them. Never `#[ignore]` a test for being slow.
- **No silent returns** — Never `if condition { return; }` in a test body.
- **Live-infra opt-in target** — Tests requiring Firecracker/Docker/cluster must be behind the crate feature `live-infra-tests`, so default verifier commands do not report missing-infra test bodies as passed.
- **Panic on missing infrastructure** — Once `live-infra-tests` is enabled, tests requiring Firecracker/Docker/cluster must `panic!` with setup instructions when the matching environment prerequisite is absent.
- **Infrastructure env vars**:
  - `FERROSA_TEST_FIRECRACKER=1` — Firecracker VMs
  - `FERROSA_TEST_CLUSTER_NODES=<addr>` — pre-provisioned cluster
  - `FERROSA_TEST_CONTAINERS=1` — Docker/Podman compose (MinIO + Cassandra compat)
- **Container runtime** — Use `container_runtime()` helper, not hardcoded `"docker"`.
- **Goal**: `cargo test` with full infrastructure = zero failures, zero ignored.
- **Local live-infra form**: enable the feature and the matching env var together, e.g. `FERROSA_TEST_CONTAINERS=1 cargo test -p ferrosa-storage --features live-infra-tests compaction_end_to_end_pipeline -- --nocapture`.
