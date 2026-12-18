# AGENTS.md

Guidance for AI agents working in this repository. This complements
[`CLAUDE.md`](CLAUDE.md) — read that for the full project overview, workspace
layout, design decisions, and test policy. This file highlights the rules an
agent most often gets wrong.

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

## Per-crate docs are part of the definition of done

Update a crate’s README when its behavior, public API, dependencies or known
limitations change. Explain what it does, how to trace an operation and which
other crates use it. Keep the [reading guide](README.md#contents) in sync.

Keep design documents in the private coordination repository. Executable
models and CI fixtures live in [verification](verification/lean4/README.md).
The cluster failure table and its ID baseline are [test inputs](ferrosa-cluster/verification/).

The `crate-docs-reminder` hook warns about staged Rust source changes without
a matching README update. Set `FERROSA_CRATE_DOCS_STRICT=1` to make it block.

## Other rules agents must follow

- **TDD** — every feature/fix follows red-green-refactor (`/tdd`). No code lands
  without a test exercising it.
- **Hygiene before pushing** — `cargo fmt --check` and `cargo clippy --all-targets`
  (zero warnings) on the workspace, and `cargo test` and `cargo doc` with
  `-D warnings` on the crates you changed, must pass locally. Do not push and
  hope. The pre-push hook tests only the changed crates; CI tests the whole
  workspace, and the `main` merge queue gates on it.
- **Never commit to `main`** — feature branch + PR. Tag-only releases.
- **Do not bump the version in a PR** (and never by hand): the release bot
  bumps `main` after every merge. See "Versioning" in
  [`CONTRIBUTING.md`](CONTRIBUTING.md).
- **Conventional Commits** — the **PR title** sets the bump
  (`feat:`/`fix:`/`feat!:`) and the `Semver` CI check refuses a title that is
  not one; the commit-msg hook refuses non-conventional commit headers.
- **Fail loud, never fake** — prefer a clear error over a silent fallback that
  returns wrong/empty results.

## Mermaid in docs

GitHub's Mermaid renderer treats `<Type>` in diagram text as an HTML tag and
breaks the diagram. In any Mermaid block, escape generic/placeholder angle
brackets as `&lt;`/`&gt;` (e.g. `Vec&lt;Row&gt;`). `<br/>` and `<<choice>>` are
valid and fine.
