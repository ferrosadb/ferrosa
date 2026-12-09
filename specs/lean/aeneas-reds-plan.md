# Eliminating the Lean elaboration reds

Status: in progress. Measured 2026-10-31 with aeneas `9b1eec9` (branch
`fix/unsupported-sig-is-not-fatal`, merged as ferrosadb/aeneas#1 at
`90110883`), charon `7b462d9159db2ed3015162352183906a30bfafc6`. Re-baselined 2026-11-01
under aeneas `80b690a9` when the ratchet was installed -- see "The ratchet, and the pin CI
builds" below.

Source of the numbers: `ferrosa/specs/lean/gaps/*.json`, produced by
`scripts/lean_gap_inventory.py` (charon -> aeneas -> `lake env lean`). 1057 reds — that
figure is the sum of `lean_errors` over every record file, including the per-module rows
for `ferrosa-net` (294 of them). A crate row now supersedes its module rows, so the same
inventory reports **763 reds across the 25 crates that concluded**; compare it with that,
not with 1057.

## The ratchet, and the pin CI builds

The inventory is no longer refreshed by hand. `scripts/lean_gap_ratchet.py` compares the
records in `specs/lean/gaps/` against the committed `baseline.json` and fails when any
error class grew -- a class that appeared counts as growth from zero, and a crate that
used to elaborate and now crashes or times out is a coverage regression, not a fix.
Shrinking always passes and is recorded with `lean_gap_ratchet.py update`, which refuses
to raise a count. `.github/workflows/lean-gap-ratchet.yml` rebuilds the pinned toolchain,
re-measures the gated crates and runs that check weekly.

The pin is a commit on `ferrosadb/aeneas` -- **aeneas `0d04b2ae`**, charon
`7b462d9` (from that checkout's `charon-pin`), Lean 4.35.0 from the Aeneas backend's
`lean-toolchain`. It has to be a fetchable commit: the identity recorded before this was
`d8480a0e`, which is on no remote ref (it was replaced by the merged noncomputable-section
change), so a CI job pinning it could never reproduce the numbers it was comparing. The
records were re-measured under `80b690a9`; no Lean error class moved, and the only count
that changed was `red-ledger`'s sorry holes (0 -> 3).

`0d04b2ae` is `80b690a9` plus three commits (ferrosadb/aeneas#6):

- a model of `Arc<T>` as `T`, the way `Box<T>` is modelled, with `try_unwrap` taking an opaque
  uniqueness choice;
- a fix to the check on a builtin's trait-clause filter, which the `Arc` model's `clone` needed;
- a model of the futures slice a lazy stream goes through: `Poll`, a value-free `Context`,
  `futures_core::stream::Stream`, `FnOnce1`/`FnMut1`, and `StreamExt::map`'s `Map` with a real
  `Stream` impl. `Pin<P>` becomes `P`.

Storage partitions hold `Vec<Arc<Row>>` so rows are shared, not copied, and the graph executor
streams through `StreamExt::map`. Without these models every crate naming `Arc` gained an opaque
`sorry` per type and per method, and the lazy `map` cost graph an opaque `Map` and a `{ sorry }`
impl.

Re-measured under `0d04b2ae`:

- 9 reds closed: the opaque `Context` in eight crates, and graph's `Map` impl.
- `ferrosa-graph`, `ferrosa-sql` and `ferrosa-sstable` now conclude instead of crashing (also
  true on the old pin), so their rows are real ceilings.
- **One accepted growth** (`update --accept-growth`): `ferrosa-graph` `lean.unknownIdentifier`
  46 -> 48. With `Context` and `Pin` modelled, axum's `Json` `IntoResponse` impl no longer fails
  as a `{ sorry }` instance. It now extracts far enough to name serde's `Serialize`, which never
  elaborates (Step 3), so one synth failure became two unknown identifiers. The class grew
  because more of the code elaborates; it is not new code.

PR #667 (the OOM burndown) records one more accepted growth on this pin: `ferrosa-graph`
`lean.unknownIdentifier` 48 -> 49. DETACH DELETE now spills its entry records to disk, and their
`Vec<u8>` fields need serde's `u8` instances, which name `Serialize`/`Deserialize` (Step 3 again).
The same PR closes 427 reds, sparql alone 422.

PR #675 (the red-ledger audit) records one more accepted growth on this pin: `red-ledger`
`sorry.declaration` 3 -> 4. That crate is a pure data table — a `&'static str` constant per ledger
row — and the audit made the discharged side machine-readable for the first time, so the table grew
from 113 rows to 465. No proof weakened and no red was added: the extra hole is Aeneas's accounting
for a larger static table in a crate that has no generics, no `unsafe` and no proof obligations. The
alternative was to leave the 352 `.met` rows unexported, which is what let a stale model survive
undetected, so the ceiling is raised deliberately here rather than silently.

PR #715 (deterministic scored fulltext) records a baseline correction, not a proof regression.
On the pinned `0d04b2ae` toolchain, clean `main` at `bcc4dcdd` and the PR's exact merge revision
both measure `ferrosa-graph` at `sorry.declaration` 613 -> 615 and `lean.synthInstanceFailed`
30 -> 31. The scored-fulltext functions are not reachable from the graph extraction, so the two
new ceilings record obligations that already exist on main; the PR does not create them. The
`lean.unknownIdentifier` ceiling stays at 49, matching the PR's CI measurement.

Step 3's opaque cut was implemented and measured before this pin (aeneas branch
`feat/trait-group-cut`, `b8e5e200`, not pinned). Cutting the format-side serde traits and
emitting the rest in dependency order removes the unknown identifiers, but costs a hole per cut
trait and per impl. Opaque impls also hit the `{ sorry }` printer bug (t_0f78d03f) and become
synth failures. Net, over the gated crates: sql +88, sparql +82, sim +35, graph +25,
postgres +7, jsonb +2, session -11. The cut does not pay for serde's consumers. Revisit it
only after the printer prints opaque impls as `:= sorry`.

The ceiling covers 451 of the 763 reds, over 19 crates. Five crates are measured but not
gated, because one measurement of them does not fit a hosted runner;
`specs/lean/gaps/ratchet-scope.txt` names each one and why.

## What the reds actually are

Grouped by mechanism, not by Lean error kind:

| count | share | mechanism | owner |
|---|---|---|---|
| 414 | 39% | foreign trait declared inside a `mutual` block whose members have different parameter lists | aeneas printer (design) |
| 251 | 24% | reference to `<Type>.Insts.<Trait>…` with no matching declaration (242 crate-local, 195 of them `ferrosa-net`) | aeneas naming |
| 242 | 23% | `synthInstanceFailed`, mostly echoes of the two above | downstream |
| 89 | 8% | `noncomputable` missing on definitions that use `*.ctorElim` (all `ferrosa-net`) | aeneas header |
| 40 | 4% | crate-local structure field missing | aeneas / model |
| 13 | 1% | `Aeneas.Std` field missing (`write_u8`, `write_usize`, `Limits`, `record_fault`) | Lean std library |
| 8 | 1% | crate-local name missing | aeneas |

The serde case is the clearest instance of the first row. Lean rejects the group
outright:

```
error: Invalid mutually inductive types: `B` has 3 parameter(s), but the previous ...
Note: All inductive types declared in the same `mutual` block must have the same parameters
```

and a serde group has members with 1, 10 and 3 parameters, so the block never
elaborates and every later reference to any member reports `Unknown identifier`.
One fault, hundreds of reds.

## Step 1 — `noncomputable` (89 reds) — DONE (PR #2)

Root cause: the machinery existed and was unreachable. `Translate.ml` emitted

```ocaml
if fi.noncomputable then Printf.fprintf out "... noncomputable section\n";
```

but `fi.noncomputable` was hardcoded `false` at four construction sites and
`has_opaque && not all_computable` at two others — and `Config.all_computable`,
the flag whose help text promises exactly this section, was only half read.

Fix: the section is controlled by `-all-computable` alone, everywhere.

Two bugs surfaced on the way, both worth keeping in mind for the rest:

- The section was **never closed**. The footer only emitted `end <namespace>`,
  so any file that received the section was left with an unclosed section. It
  had never been noticed because the section was only emitted under
  `has_opaque`, which no test crate satisfied. The footer now emits `end`.
- Regenerating `tests/lean` from a binary that has a change is not enough: the
  source change must be in the same commit, or CI regenerates the fixtures with
  the old generator and diffs them against your new ones. That is exactly how
  the first attempt failed.

Acceptance: the generated header contains `noncomputable section` unless
`-all-computable`, and a crate that previously failed to elaborate for want of the
section elaborates.

Measured, and this is the correction worth reading before trusting the counts:
`ferrosa-net`'s `tls` module does **not** drop its 89 `lean.dependsOnNoncomputable`
reds. All 89 point at one line — `inductive rustls.enums.CipherSuite` — and they
survive with and without the section (89 errors either way on the same `llbc`). The
underlying message is

```
tag for constructor 'ferrosa_net.rustls.enums.CipherSuite.Unknown' is too big,
this is a limitation of the current compilation scheme
```

so the enum cannot be compiled at all, and every reference then reports a
`noncomputable` dependency on the generated `CipherSuite.ctorElim` that Lean would
have built. The inventory labels these `lean.dependsOnNoncomputable` because of the
wording, which is why they looked like this step's business. They are not: Rust
discriminants in the thousands (`0x1301` and up) exceed Lean's constructor tag limit.
That is its own fault, and it needs `discriminant` values or a different model for
wide enums — not a section.

## Step 2 — instance naming (251 reds, plus echoes)

Two conventions for the same instance name: the reference uses Charon's raw
item name (`ferrosa_net.bytes.bytes.Bytes.Insts.BytesBufBuf_implBuf`), the
declaration uses `ExtractBase.ctx_compute_trait_impl_name_raw`
(`<self type><Trait><Args>`). One name function, used by both sides, is the fix;
then re-measure. `ferrosa-net` carries 195 of the 251 and is the cheapest
target.

Acceptance: for every generated file, every referenced `.Insts.` name has a
matching declaration. Checkable by parsing the emitted file, no Lean needed.

Measured on `ferrosa_net`'s `tls` module, and this supersedes an earlier reading of the
same file: a regex over `.Insts.` names reports 8 undeclared references, but every one of
them **is** declared — `impl_def` sits on the line above the name, and the signature wraps
across lines, so a pattern that expects `def <name> :` on one line misses them. The five
that looked like foreign-type gaps (`PrivateKeyDerStatic…PemPemObject`,
`CertificateDerStatic…PemPemObjectFilter`, `pem.ReadIter…`,
`tokio_rustls.server.TlsAcceptor…`, `tracing_core.metadata.Level…`) all resolve. Lean's
own error list agrees: after the external-type holes are given declarations, that module
has **no** instance-naming red left.

So the acceptance test cannot be a text scan of the shape `def X.Insts.Y :`. Parse the
declaration keywords the printer actually emits (`implemented_impl`, `impl_def`, `def`,
`instance`, `axiom`, `opaque`, allowing the name to sit at the end of a wrapped line), or
— cheaper and authoritative — take the reds from `lake env lean` and look only for
`unknownIdentifier` naming a `.Insts.` path.

Instrumenting the stub pass on that module shows the machinery working: 75 impls visited,
55 with a translated trait, 17 classified builtin, 3 emitting a `def … := sorry` stub. The
one real defect the probe exposed is in the classifier, not the printer:
`trait_impl_is_builtin` matches on the trait *name and generics* only, so
`tracing_core::metadata::Level: PartialOrd<LevelFilter>` is classified `builtin` and never
stubbed even though the library has no instance for it. That misclassification is the
shape to fix, and it is checkable by Lean, not by grep.

## Step 2b — wide enums: the 245-constructor ceiling (dominant red in `ferrosa_net`)

Measured on Lean 4.35, by generating inductives directly (one payload constructor so
the scalar and boxed representations are both covered):

```
244 constructors  ok
245 constructors  error: tag for constructor 'Wide.c244' is too big,
                  this is a limitation of the current runtime
```

The runtime reserves the top of the scalar tag space, so an inductive carries at most
244 constructors. `rustls::enums::CipherSuite` has **377**, which is why the whole
enum fails to compile and every later mention reports a phantom dependency on the
`CipherSuite.ctorElim` Lean would have generated — 94 of the 101 elaboration errors in
`ferrosa_net`'s `tls` module are that one cascade.

No printer change can fix this: the construct cannot be represented as an inductive at
all. The options are (a) a non-inductive model — a tag field over `Std.U16` plus
constructor `def`s, which changes what pattern matching compiles to; (b) `opaque` with
axioms for its operations, losing constructors; (c) `--opaque`/`--exclude` for such enums
at charon, which is user-side and leaves the type unmodelled. Choosing is a design
decision, not a bug fix, and (a) has the widest blast radius because `Discriminant` and
every `match` over the enum are generated from the inductive shape.

Chosen: (a). Priced by hand-editing the emitted file before touching OCaml — replacing the
`inductive` with

```
structure rustls.enums.CipherSuite where
  disc : Std.U16
  unknownPayload : Option Std.U16 := none
def rustls.enums.CipherSuite.Unknown (x : Std.U16) : rustls.enums.CipherSuite :=
  { disc := UScalar.ofNatCore 375 (by decide), unknownPayload := some x }
```

and the other 375 constructors as nullary `def`s carrying their index. Result on the same
module: **101 elaboration errors → 40, with the entire 94-error cascade gone**. What
remains is not about the enum: 21 `Unknown identifier rustls.error.Error` (the
external-type holes of the next section), four `unexpected token '/--'` (a doc comment
printed inside a `def` body — previously hidden behind `maxErrors` truncation that stopped
at the enum at line 1246), two each of `map`/`collect` not a field of `Iterator` (Step 3),
and two type mismatches.

Two practical constraints the hand-edit established, both needed by the real emitter: the
attribute line (`@[discriminant isize, rust_type …]`) must stay attached to the
declaration, so a doc comment cannot be inserted between them; and numerals need
`UScalar.ofNatCore n (by decide)` — there is no `OfNat U16`, so `{ disc := 3 }` fails to
synthesize.

Still to build for (a): the constructor `def`s are the easy half. Every `match` over a
tagged enum is printed by the inductive-shape path today, so the printer must emit tag
comparisons and `Option` unwrapping instead, and `Discriminant`/`read_discriminant` must be
generated from the tag rather than from constructor indices.

Built, in aeneas branch `wide-enum-integration` (merge of `ab342d17` type emission and
`eb0f90b7` match/discriminant, deduplicated onto one predicate `src/extract/WideEnum.ml`).
Measured on the same `llbc`, end to end: **101 → 39 errors, no error mentions the enum**.
The 39 are the other classes this plan already tracks (21 `rustls.error.Error` holes, 4
doc-comment-in-`def` parse errors, 3 constructor-field holes, 2 type mismatches, 2 `map`
not a field of `Iterator`, 2 unresolved instances).

Two facts from the implementation that the next reader needs:

- `Option.get` is not usable — Lean 4.35 requires a proof of `isSome`. Payload projection
  emits `Option.get!`, which needs `Inhabited` on the payload types. `CipherSuite` is fine
  (`Std.U16` is inhabited, and its payload variant is never projected in this crate), but a
  wide enum whose payloads are not inhabited cannot be matched.
- A branch chain of ~600 nested `if`s — a derived `PartialEq` over a 300-variant enum —
  exceeds the emitted `maxRecDepth 2048`; elaboration then needs `-max-recdepth 16384`.
  A single match over `CipherSuite` stays under the default.

Open decision, recorded rather than decided: the emitted `@[discriminant isize]` on a wide
enum's structure is degenerate — a structure is a single-constructor inductive, so the
attribute's `read_discriminant` always yields `0`. Nothing depends on it today (aeneas
substitutes `self.disc` for `Discriminant` calls), but an attribute that silently returns
the wrong discriminant is the kind of quiet lie the repo's own rules forbid. Either drop it
for wide enums or take the degenerate case into account.

## Step 3 — the trait model (414 reds)

Decision: a trait is a **record of methods parameterised by its associated
types**, not an inductive family. `mutual` stays for RecGroups of data types and
is removed for trait groups.

Recursion between traits is interface recursion — `Serialize::serialize` takes
a `Serializer`, whose parent clauses name `SerializeSeq`, whose
`serialize_element` is generic over `Serialize`. Lean requires uniform
parameters for a mutual block precisely because it models one indexed family, so
the construct cannot accept a family whose parameters are by definition
non-uniform. Two candidate resolutions:

1. **Parameterise the sibling reference** (correct model): turn the forward
   reference inside the cycle into a parameter supplied at each use site, so the
   declarations become acyclic. Cost: every instantiation and impl gains an
   argument.
2. **Opaque cut** (triage): declare the cut member `def … := sorry`, keep the
   rest real, count the hole. Cost: every impl of the cut trait becomes `…
   := sorry` — the holes scale with impl count, not method count.

Do 1 where it is affordable, 2 elsewhere, and record which was used per group in
the generated file.

Acceptance: no `mutual` block contains members with differing parameter counts
(parseable check), and the serde crate drops its 343 reds.

## Step 4 — field and instance models (53 reds)

Crate-local fields (40) are emission bugs; `Aeneas.Std` fields (13) are library
gaps of the same shape as the deferred `t_6b9baa8a` (`core::str::pattern`).

## Blocking hole: the other backends

`Translate.ml` emits boundary stubs as Lean text (`def X … : Type := sorry`)
for **every** backend. A Coq run of `jsonb.llbc` produced a 20724-line file
containing 31 Lean-syntax lines — Coq cannot parse them.

The obvious repair, making the Coq registration of `Prop`-inductive eliminators a
fatal error so the offending definitions are skipped, is worse than the disease: the
same input then produced an 11-line file, an empty module, because the abort takes the
rest of the crate with it. Two independent variants — aborting at the registration
site, and recording the eliminator before aborting — both produced the same 11 lines.
The Lean-syntax leak has to be fixed at emission, not by refusing the input.

Gating the printing is not a small change: the same block is what registers the
trait and instance names in the extraction context, and the rest of the
extraction resolves them through it. Measured, deterministically:

```
unmodified binary   : 20724 lines      (twice)
trait block gated   :    41 lines
impl block gated    :    11 lines
both gated          :    11 lines
```

So the fix is to separate *registration* from *printing* — register
unconditionally, print per backend — not to guard the block. Until that is
done, any trait work risks silently emptying the Coq, F* and HOL4 output while
`dune build` stays green.

## Verification recipe

```bash
# one crate
python3 scripts/lean_gap_inventory.py --only ferrosa-net        # ferrosa repo
# one llbc, no toolchain
~/src/aeneas/src/_build/default/main.exe -backend lean -dest /tmp/x ./foo.llbc
# cross-backend regression (must not be empty, must not contain `def `)
~/src/aeneas/src/_build/default/main.exe -backend coq  -dest /tmp/y ./foo.llbc
```

CI: `ferrosadb/aeneas` now runs workflows (run 41248564230). `lean`,
`diff_lean_files`, `charon-pin-*`, `userdocs`, `select-runner` pass; `nix` fails
on `aeneas-check-tidiness` from formatting drift in files untouched by this
work (`dune build @fmt` reports `Config.ml`, `interp/InterpExpressions.mli`,
`llbc/TypesAnalysis.ml` and six more). Pinned formatter is 0.27.0.
