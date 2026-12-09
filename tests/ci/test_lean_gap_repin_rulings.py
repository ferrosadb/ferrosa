"""The three gate rulings of 2026-12-08, made at the re-pin to fork main (aeneas fe2b3f37d).

1. Translation errors are counted. aeneas reports each item it could not translate as an
   `[Error]` line (ANSI-coloured). Until this change the report dropped every line starting
   with `[` before matching, so the class was always 0. At a re-pin its ceiling is the count
   measured under the OLD pin on the same tree; after it, the class ratchets like any other.
2. A `sorry` stub for an item of ANOTHER crate (a library or dependency function the measured
   code calls) is an `external.stub`: its own class, with its own per-crate ceiling, never
   counted as proven. The measured crate's own `sorry` names still may not grow at a re-pin.
3. A boundary model that replaces a Lean error (the model's name appeared in an old-pin error)
   counts like an error that became a `sorry`: earned, not "unearned".

Each class has a test that fails when it grows; the sabotage notes say what breaks each test.
"""
from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))

import lean_gap_boundary as boundary  # noqa: E402
import lean_gap_ratchet as ratchet  # noqa: E402
import lean_gap_report as report  # noqa: E402
from tests.ci.test_lean_gap_boundary import NEW_PIN, OLD_PIN, with_names  # noqa: E402
from tests.ci.test_lean_gap_ratchet import Fixture, record  # noqa: E402

RED = "\x1b[91m"
YELLOW = "\x1b[93m"
RESET = "\x1b[39m"

AENEAS_OUT = "\n".join([
    f"[{RED}Error{RESET}] Dynamic trait types are not supported yet",
    "Source: 'ferrosa-udf/src/plpgsql.rs', lines 46:0-55:1",
    f"[{YELLOW}Warn{RESET} ] Could not translate type decl 'ferrosa_udf::plpgsql::CallState",
    f"[{RED}Error{RESET}] Unimplemented: found an occurrence of a lifetime constraint relating",
    "         a higher-ranked lifetime to a free lifetime.",
    "Source: 'ferrosa-udf/src/executor.rs', lines 939:0-1051:1",
    "[Error] Could not find: type name: wasmtime::UpdateDeadline",
    "[Info ] Generated the partial file (because of 3 errors, including 3 unique errors): "
    "/tmp/x/FerrosaUdf.lean",
])


class TranslationCountTest(unittest.TestCase):
    """Ruling 1, the measurement. Sabotage: filter `[`-lines before matching (the old code), or
    drop the ANSI strip -- either makes the count 0 again."""

    def test_counts_every_error_line_including_coloured_ones(self):
        msgs, unique = report.aeneas_errors(AENEAS_OUT)
        self.assertEqual(len(msgs), 3)
        self.assertEqual(unique, 3)
        self.assertTrue(msgs[0].startswith("Dynamic trait types are not supported yet"))
        self.assertIn("plpgsql.rs", msgs[0])          # the source line names the item

    def test_warnings_and_info_are_not_errors(self):
        msgs, _ = report.aeneas_errors(f"[{YELLOW}Warn{RESET} ] x\n[Info ] y\n")
        self.assertEqual(msgs, [])


LEAN = "\n".join([
    "/-- [ferrosa_udf::executor::run]:",                       # 1
    "    Source: 'ferrosa-udf/src/executor.rs', lines 1:0-2:1 -/",
    "def executor.run (x : U32) : Result U32 := do",           # 3
    "  sorry",                                                 # 4
    "",
    "/-- [core::option::{core::option::Option<@T>}::map_or]:",  # 6
    "    Name pattern: [core::option::{core::option::Option<@T>}::map_or] -/",
    "@[rust_fun \"core::option::{core::option::Option<@T>}::map_or\"]",
    "def core.option.Option.map_or : U32 := sorry",            # 9
    "",
    "/-- Trait implementation: [ferrosa_sql::{impl Foo for Bar}]",   # 11
    "    Source: 'ferrosa-sql/src/lib.rs', lines 1:0-1:1 -/",
    "def ferrosa_sql.Bar.Insts.Foo : U32 := sorry",            # 13
    "",
    "@[reducible]",
    "def P.Insts.CoreOpsFunctionFnOnce : U32 := sorry",        # 16
])
LEAN_OUT = "\n".join(f"FerrosaUdf.lean:{n}:4: warning: declaration uses `sorry`"
                     for n in (3, 9, 13, 16))


class ExternalStubSplitTest(unittest.TestCase):
    """Ruling 2, the measurement. Sabotage: classify by name prefix instead of the doc comment,
    or treat a declaration without a doc comment as external -- the own count changes."""

    def test_split_by_the_rust_path_in_the_doc_comment(self):
        own, external = boundary.split_sorry_owners(LEAN, LEAN_OUT, "ferrosa_udf")
        self.assertEqual(own, ["executor.run", "P.Insts.CoreOpsFunctionFnOnce"])
        self.assertEqual(external, ["core.option.Option.map_or", "ferrosa_sql.Bar.Insts.Foo"])

    def test_classes_count_external_stubs_apart_from_sorry(self):
        rec = {**record(lean_errors=0), "sorry_declarations": 1, "sorry_names": ["a.f"],
               "external_stubs": ["core.x", "core.y"]}
        counts, where = ratchet.classes_of(rec)
        self.assertEqual(counts[ratchet.SORRY], 1)
        self.assertEqual(counts[ratchet.EXTERNAL], 2)
        self.assertEqual(where[ratchet.EXTERNAL], ["core.x", "core.y"])


MUTUAL_OUT = "\n".join([
    "/w/FerrosaGraph.lean:4:0: error: Invalid mutually inductive types: `DeserializeSeed` has 2 "
    "parameter(s), but the preceding type `Deserialize` has 1",
    "",
    "Note: All inductive types declared in the same `mutual` block must have the same parameters",
    "/w/FerrosaGraph.lean:9:20: error(lean.unknownIdentifier): Unknown identifier "
    "`serde_core.de.Deserialize`",
    "/w/FerrosaGraph.lean:13:4: warning: declaration uses `sorry`",
])


class UntaggedLeanErrorTest(unittest.TestCase):
    """Lean prints some errors with no `(lean.kind)` tag: an invalid `mutual` block is one. The
    report used to match only tagged lines, so the error that broke serde's traits was never
    counted, and only its knock-on `Unknown identifier` errors were. Sabotage: require the tag
    again -- the count drops to 1 and the unparsed-line check fires."""

    def test_an_untagged_error_is_counted_under_its_own_kind(self):
        errors = report.lean_errors(MUTUAL_OUT, ["x"] * 20)
        self.assertEqual([e["kind"] for e in errors],
                         [report.UNTAGGED, "lean.unknownIdentifier"])
        self.assertEqual(errors[0]["location"], "FerrosaGraph.lean:4:0")
        self.assertIn("Invalid mutually inductive types", errors[0]["message"])

    def test_an_error_line_the_parser_cannot_read_fails_loud(self):
        with self.assertRaises(ValueError):
            report.lean_errors("/w/F.lean:3: error: no column\n", ["x"] * 5)


class UncappedElaborationTest(unittest.TestCase):
    """Ruling 4 (Ben, 2026-12-08): Lean stops at 100 errors by default, so a large crate was
    measured only up to its hundredth error (ferrosa-graph: line 12,774 of 162,126). The report
    elaborates uncapped, and output that says the cap was hit fails the record. Sabotage: drop
    `-DmaxErrors=0` from the command, or the cap check -- a test below fails."""

    def test_the_command_lifts_the_error_cap(self):
        self.assertIn("-DmaxErrors=0", report.lean_command(Path("F.lean")))

    def test_output_that_hit_the_cap_fails_loud(self):
        capped = "\n".join(
            [f"/w/F.lean:{n}:0: error: Type mismatch" for n in range(1, 101)]
            + ["/w/F.lean:101:0: error: maximum number of errors (100; from option "
               "`maxErrors`) reached, exiting"])
        with self.assertRaises(ValueError):
            report.lean_errors(capped, ["x"] * 200)

    def test_every_error_past_the_hundredth_is_counted(self):
        out = "\n".join(f"/w/F.lean:{n}:0: error: Type mismatch" for n in range(1, 151))
        self.assertEqual(len(report.lean_errors(out, ["x"] * 200)), 150)


class EveryErrorIsClassifiedTest(unittest.TestCase):
    """The record kept only the first 200 Lean errors, and the classes are counted from that
    list. ferrosa-graph has 768 errors under the old pin, so 568 were in no class. The rescue
    that should have counted them as `lean.unclassified` compared the Lean error count with the
    sum of EVERY class, sorry and translation errors included, and those were larger, so it
    never fired. Each Lean class therefore had a ceiling of at most 200, and growth past it went
    unseen. Sabotage: truncate `errors` in elaborate() again, or compare against all classes in
    read_records(). A test below fails."""

    def test_the_record_keeps_every_lean_error(self):
        out = "\n".join(f"/w/F.lean:{n}:0: error: Type mismatch" for n in range(1, 301))
        with tempfile.TemporaryDirectory() as tmp:
            lean_file = Path(tmp) / "F.lean"
            lean_file.write_text("\n".join(["x"] * 400))
            done = type("Done", (), {"returncode": 1, "stdout": out, "stderr": ""})()
            saved = report.run, report.LEAN_PKG
            report.run = lambda *a, **k: done
            report.LEAN_PKG = tmp
            try:
                rec = report.elaborate(lean_file, "ferrosa_x")
            finally:
                report.run, report.LEAN_PKG = saved
        self.assertEqual(rec["lean_errors"], 300)
        self.assertEqual(len(rec["errors"]), 300)

    def test_a_short_error_list_is_rescued_even_beside_large_other_classes(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = Fixture(Path(tmp))
            rec = {**record(lean_errors=2), "translation_errors": 50,
                   "sorry_declarations": 40, "sorry_names": [f"a.f{i}" for i in range(40)]}
            fx.write({"ferrosa-cdc": rec})
            detail = json.loads((fx.inventory / "ferrosa-cdc.json").read_text())
            state = json.loads(fx.state.read_text())
            state["crates"]["ferrosa-cdc"]["measurement"]["lean_errors"] = 7
            detail["lean_errors"] = 7          # same run: the detail list holds only 2 of 7
            fx.state.write_text(json.dumps(state))
            (fx.inventory / "ferrosa-cdc.json").write_text(json.dumps(detail))
            entry = ratchet.read_records(fx.inventory)["ferrosa-cdc"]
        lean = sum(n for k, n in entry["classes"].items() if k.startswith("lean."))
        self.assertEqual(lean, 7)
        self.assertEqual(entry["classes"]["lean.unclassified"], 5)


SOURCED_LEAN = "\n".join([
    "/-- [ferrosa_sparql::aggregate::count_expression]:",            # 1
    "    Source: 'ferrosa-sparql/src/aggregate.rs', lines 40:0-61:1",
    "    Visibility: public -/",
    "def aggregate.count_expression : U32 → Result U32 := sorry",     # 4
    "",
    "def P.Insts.CoreOpsFunctionFnOnce : U32 := sorry",               # 6
])
SOURCED_OUT = "\n".join(f"FerrosaSparql.lean:{n}:4: warning: declaration uses `sorry`"
                        for n in (4, 6))


class TranslationErrorBecameSorryTest(unittest.TestCase):
    """A translation error (ruling 1) is an error like a Lean error. When the new pin prints the
    item it failed on as a `sorry` hole, that is an error that became a `sorry`, the move
    unit_moves already allows for a Lean error. measure7 had hundreds of these: ferrosa-sparql's
    `aggregate.count_expression` failed to translate under the old pin and is a hole under the
    new one. The match is by Rust source span: the old error's `Source:` lies inside the span
    in the hole's doc comment. Sabotage: drop the span match -- the re-pin test fails ("new:").
    Truncating `translation_messages` again fails the count test."""

    def test_sorry_sources_come_from_the_doc_comment(self):
        self.assertEqual(boundary.sorry_sources(SOURCED_LEAN, SOURCED_OUT),
                         {"aggregate.count_expression": "ferrosa-sparql/src/aggregate.rs:40-61"})

    def test_every_translation_message_is_kept(self):
        raw = "\n".join(f"[Error] e{i}\nSource: 'x/src/a.rs', lines {i}:0-{i}:1"
                        for i in range(1, 301))
        fields = report.translation_fields(raw)
        self.assertEqual(fields["translation_errors"], 300)
        self.assertEqual(len(fields["translation_messages"]), 300)

    def _repin(self, old_span: str):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fx = Fixture(root)
            (root / "old").mkdir()
            old = Fixture(root / "old")
            base = with_names(record(lean_errors=1), ["ferrosa.f"])
            fx.write({"ferrosa-cdc": base}, OLD_PIN)
            done = fx.run("update", "--no-verify-build")
            self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
            old.write({"ferrosa-cdc": with_translation(
                base, [f"Dynamic trait types are not supported yet | Source: {old_span}"])},
                OLD_PIN)
            new = {**with_names(record(lean_errors=1),
                                ["ferrosa.f", "aggregate.count_expression"]),
                   "sorry_sources": {"aggregate.count_expression":
                                     "ferrosa-sparql/src/aggregate.rs:40-61"}}
            fx.write({"ferrosa-cdc": new}, NEW_PIN)
            return fx.run("update", "--no-verify-build",
                          "--old-pin-inventory", str(old.inventory))

    def test_a_hole_where_the_old_pin_had_a_translation_error_is_accounted(self):
        done = self._repin("'ferrosa-sparql/src/aggregate.rs', lines 45:8-47:9")
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("translation error -> sorry  aggregate.count_expression", done.stdout)

    def test_a_hole_inside_an_item_the_old_pin_failed_on_is_accounted(self):
        # ferrosa-flight: the old pin failed on all of `record_batch_rows` (lines 203-225); the
        # new pin translates it and prints only its loop body (207-225) as a hole. The hole is a
        # piece of the item that failed.
        done = self._repin("'ferrosa-sparql/src/aggregate.rs', lines 38:0-61:1")
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("translation error -> sorry  aggregate.count_expression", done.stdout)

    def test_a_hole_with_no_old_error_inside_it_is_still_new(self):
        done = self._repin("'ferrosa-sparql/src/aggregate.rs', lines 70:0-71:1")
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("new: aggregate.count_expression", done.stdout)

    def test_an_error_that_only_overlaps_the_hole_does_not_account_for_it(self):
        done = self._repin("'ferrosa-sparql/src/aggregate.rs', lines 55:0-70:1")
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("new: aggregate.count_expression", done.stdout)


DEPENDENT_LEAN = "\n".join([
    "def aggregate.Partial.Insts.Serde_coreSerSerialize : serde_core.ser.Serialize P := {",  # 1
    "  serialize := x }",
    "",
    "def aggregate.Partial.Insts.Ferrosa_storageExternal_sortSpillRow :",                     # 4
    "  SpillRow aggregate.Partial := {",
    "  serializeInst := aggregate.Partial.Insts.Serde_coreSerSerialize",
    "  retained_bytes := aggregate.Partial.retained_bytes }",
    "",
    "def aggregate.Partial.retained_bytes (p : P) : Result Usize := ok 0",                   # 9
])


def with_error_at(rec: dict, decl: str) -> dict:
    errors = [{**e, "decl": decl} for e in rec["errors"]]
    return {**rec, "errors": errors}


class ErrorDependencyBecameSorryTest(unittest.TestCase):
    """ferrosa-sparql's `aggregate.Partial` SpillRow instance. Under the old pin the instance it
    names, `Partial.Insts.Serde_coreSerSerialize`, failed (serde's traits had no Lean form), and
    Lean kept going with an error value in its place, so the SpillRow instance elaborated on top
    of it with no error and no `sorry` of its own. The new pin prints serde's recursive traits as
    holes, and the instances built on them as `sorry`. The SpillRow instance is not a new hole:
    it stood on a failed declaration before. It is accounted when (a) its old-pin body named a
    declaration that had an old-pin error, and (b) that error is gone under the new pin.
    Sabotage: drop `error_dependents` from the report, or the (b) check -- a test below fails."""

    def test_the_report_names_declarations_built_on_a_failed_one(self):
        deps = boundary.error_dependents(DEPENDENT_LEAN,
                                         {"aggregate.Partial.Insts.Serde_coreSerSerialize"})
        self.assertEqual(deps, {"aggregate.Partial.Insts.Ferrosa_storageExternal_sortSpillRow":
                                ["aggregate.Partial.Insts.Serde_coreSerSerialize"]})

    def _repin(self, new_errors_at: str | None):
        dep = "aggregate.Partial.Insts.Serde_coreSerSerialize"
        inst = "aggregate.Partial.Insts.Ferrosa_storageExternal_sortSpillRow"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fx = Fixture(root)
            (root / "old").mkdir()
            old = Fixture(root / "old")
            base = {**with_error_at(with_names(record(lean_errors=1), ["ferrosa.f"]), dep),
                    "error_dependents": {inst: [dep]}}
            fx.write({"ferrosa-cdc": base}, OLD_PIN)
            done = fx.run("update", "--no-verify-build")
            self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
            old.write({"ferrosa-cdc": base}, OLD_PIN)
            if new_errors_at is None:
                new = with_names(record(lean_errors=0), ["ferrosa.f", dep, inst])
            else:
                new = with_error_at(with_names(record(lean_errors=1), ["ferrosa.f", inst]),
                                    new_errors_at)
            fx.write({"ferrosa-cdc": new}, NEW_PIN)
            return fx.run("update", "--no-verify-build",
                          "--old-pin-inventory", str(old.inventory))

    def test_a_hole_built_on_a_failed_declaration_is_accounted(self):
        done = self._repin(None)
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("error dependency -> sorry  "
                      "aggregate.Partial.Insts.Ferrosa_storageExternal_sortSpillRow "
                      "(on aggregate.Partial.Insts.Serde_coreSerSerialize)", done.stdout)

    def test_it_is_still_new_while_the_failed_declaration_keeps_its_error(self):
        done = self._repin("aggregate.Partial.Insts.Serde_coreSerSerialize")
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("new: aggregate.Partial.Insts.Ferrosa_storageExternal_sortSpillRow",
                      done.stdout)


class SorryOwnerNameTest(unittest.TestCase):
    """A `sorry` whose owner the report cannot name is recorded as `?line<n>`. That differs
    between pins, so at a re-pin it always reads as a new `sorry`. aeneas writes a recursive trait
    impl as `impl_def NAME :` (fork 886f8ba18), which the header pattern did not know. Sabotage:
    drop `impl_def` from RE_DECL -- this test fails."""

    def test_an_impl_def_is_named(self):
        lines = ["impl_def bolt.codec.PackValue.Insts.CoreCmpPartialEqPackValue :",
                 "  core.cmp.PartialEq bolt.codec.PackValue bolt.codec.PackValue := {"]
        self.assertEqual(boundary.owner(lines, 1),
                         "bolt.codec.PackValue.Insts.CoreCmpPartialEqPackValue")

    def test_an_error_that_names_its_declaration_is_owned_by_it(self):
        # ferrosa-sparql under the old pin: Lean reported this at the start of the next
        # declaration (a closure instance), so the position gave the wrong owner, and the
        # new pin's `spill.term_key` hole read as new. The message names the declaration.
        lines = ["def spill.term_key (t : Term) : Result Key := do",
                 "  sorry",
                 "def spill.term_key.closure.Insts.CoreOpsFunctionFnOnce : U32 := 0"]
        out = ("/w/FerrosaSparql.lean:3:0: error: declaration `ferrosa_sparql.spill.term_key` "
               "contains universe level metavariables at the expression")
        errors = report.lean_errors(out, lines, crate_lib="ferrosa_sparql")
        self.assertEqual(errors[0]["decl"], "spill.term_key")


class TraitImplMethodFilterTest(unittest.TestCase):
    """A Rust impl of a standard trait may define methods the Lean model of that trait has no
    field for (`impl Iterator for array::IntoIter` defines `count`, `fold`, `nth`; the model's
    `Iterator` has `next`, `step_by`, `enumerate`, `take`). Without `-filter-trait-methods`
    aeneas writes them as fields anyway, and Lean rejects every one: ferrosa-sparql measured
    183 "`count` is not a field of structure `core.iter.traits.iterator.Iterator`" errors.
    The method bodies are still extracted and elaborated as their own definitions; only the
    field that cannot exist is left out. Traits with no model keep all their methods.
    Sabotage: drop the flag from the command -- this test fails."""

    def test_the_command_filters_methods_absent_from_the_trait_model(self):
        cmd = report.aeneas_command(Path("c.llbc"), Path("out"))
        self.assertIn("-filter-trait-methods", cmd)
        self.assertEqual(cmd[-1], "c.llbc")


def with_external(rec: dict, external: list[str]) -> dict:
    return {**rec, "external_stubs": external}


def with_translation(rec: dict, messages: list[str]) -> dict:
    return {**rec, "translation_errors": len(messages), "translation_messages": messages}


class RepinRulingsTest(unittest.TestCase):
    """The gate side of all three rulings, through `update` as an operator runs it."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.fx = Fixture(root)
        (root / "old").mkdir()
        self.old = Fixture(root / "old")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def ceilings(self, rec: dict) -> None:
        self.fx.write({"ferrosa-cdc": rec}, OLD_PIN)
        done = self.fx.run("update", "--no-verify-build")
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)

    def repin(self, old_rec: dict, new_rec: dict):
        self.old.write({"ferrosa-cdc": old_rec}, OLD_PIN)
        self.fx.write({"ferrosa-cdc": new_rec}, NEW_PIN)
        return self.fx.run("update", "--no-verify-build",
                           "--old-pin-inventory", str(self.old.inventory))

    def entry(self) -> dict:
        return json.loads(self.fx.baseline.read_text())["crates"]["ferrosa-cdc"]

    # ------------------------------------------------------------ ruling 1

    def test_translation_ceiling_is_the_old_pin_count_not_the_baseline(self):
        # Sabotage: hold translation.error to the baseline (0) -- this re-pin then fails.
        self.ceilings(with_names(record(lean_errors=1), ["ferrosa.f"]))
        done = self.repin(with_translation(with_names(record(lean_errors=1), ["ferrosa.f"]),
                                           ["a", "b"]),
                          with_translation(with_names(record(lean_errors=1), ["ferrosa.f"]),
                                           ["a"]))
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual(self.entry()["classes"][ratchet.TRANSLATION], 1)

    def test_translation_growth_over_the_old_pin_fails_the_repin(self):
        # Sabotage: exempt translation.error from the old-pin comparison too.
        self.ceilings(with_names(record(lean_errors=1), ["ferrosa.f"]))
        done = self.repin(with_translation(with_names(record(lean_errors=1), ["ferrosa.f"]),
                                           ["a"]),
                          with_translation(with_names(record(lean_errors=1), ["ferrosa.f"]),
                                           ["a", "b"]))
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn(f"{ratchet.TRANSLATION} 1 -> 2", done.stdout)

    def test_translation_growth_fails_check_after_the_repin(self):
        self.ceilings(with_translation(with_names(record(lean_errors=1), ["ferrosa.f"]), ["a"]))
        self.fx.write({"ferrosa-cdc": with_translation(
            with_names(record(lean_errors=1), ["ferrosa.f"]), ["a", "b"])}, OLD_PIN)
        done = self.fx.run("check", "--no-verify-build")
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn(f"FAIL growth: ferrosa-cdc {ratchet.TRANSLATION} 1 -> 2", done.stdout)

    # ------------------------------------------------------------ ruling 2

    def test_external_stubs_get_their_own_ceiling_at_the_repin(self):
        # Sabotage: count an external stub as an appeared `sorry` name -- the re-pin fails.
        self.ceilings(with_names(record(lean_errors=1), ["ferrosa.f"]))
        done = self.repin(with_names(record(lean_errors=1), ["ferrosa.f"]),
                          with_external(with_names(record(lean_errors=1), ["ferrosa.f"]),
                                        ["core.option.Option.map_or"]))
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual(self.entry()["classes"][ratchet.EXTERNAL], 1)
        self.assertEqual(self.entry()["classes"][ratchet.SORRY], 1)

    def test_own_sorry_names_still_cannot_grow_beside_external_ones(self):
        self.ceilings(with_names(record(lean_errors=1), ["ferrosa.f"]))
        done = self.repin(with_names(record(lean_errors=1), ["ferrosa.f"]),
                          with_external(with_names(record(lean_errors=1),
                                                   ["ferrosa.f", "ferrosa.g"]), ["core.x"]))
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("new: ferrosa.g", done.stdout)

    def test_external_stub_growth_fails_check_after_the_repin(self):
        # Sabotage: leave external.stub out of class_diffs -- this check passes.
        self.ceilings(with_external(with_names(record(lean_errors=1), ["ferrosa.f"]), ["core.x"]))
        self.fx.write({"ferrosa-cdc": with_external(
            with_names(record(lean_errors=1), ["ferrosa.f"]), ["core.x", "core.y"])}, OLD_PIN)
        done = self.fx.run("check", "--no-verify-build")
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn(f"FAIL growth: ferrosa-cdc {ratchet.EXTERNAL} 1 -> 2", done.stdout)
        self.assertIn("new at core.y", done.stdout)

    # ------------------------------------------------------------ ruling 3

    def test_a_boundary_model_that_replaced_an_error_is_earned(self):
        # Sabotage: drop the error-identifier exemption -- "were not sorry under the old pin".
        old = record(lean_errors=1)
        old["errors"][0]["message"] = f"Unknown identifier `{MODEL}`"
        new = record(lean_errors=0)
        self.ceilings(with_names(old, ["ferrosa.f"]))
        done = self.repin(with_names(old, ["ferrosa.f"]), with_names(new, ["ferrosa.f"], [MODEL]))
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn(f"error -> boundary  {MODEL}", done.stdout)

    def test_a_boundary_model_that_replaced_an_external_stub_is_a_move(self):
        # An external stub is a `sorry` hole for another crate's item (ruling 2). A boundary model
        # that takes it over is the same move as one that takes over an own `sorry`: still
        # unproven, opaque on purpose. measure5 found this for every new model (core.sync.atomic,
        # OsStr, arc_swap ...). Sabotage: drop the external-stub exemption -- "were not sorry".
        model = "core.sync.atomic.Atomic"
        old = with_external(with_names(record(lean_errors=1), ["ferrosa.f"]), [model, "core.x"])
        new = with_external(with_names(record(lean_errors=1), ["ferrosa.f"], [model]), ["core.x"])
        self.ceilings(with_names(record(lean_errors=1), ["ferrosa.f"]))
        done = self.repin(old, new)
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn(f"external -> boundary  {model}", done.stdout)

    def test_a_boundary_model_with_no_old_sorry_or_error_is_still_unearned(self):
        self.ceilings(with_names(record(lean_errors=1), ["ferrosa.f"]))
        done = self.repin(with_names(record(lean_errors=1), ["ferrosa.f"]),
                          with_names(record(lean_errors=1), ["ferrosa.f"], [MODEL]))
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("were not sorry under the old pin", done.stdout)


MODEL = "serde_core.de.Deserialize"


if __name__ == "__main__":
    unittest.main()
