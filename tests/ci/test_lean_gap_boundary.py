"""Boundary models are counted as their own class, and a re-pin accounts for every `sorry`.

A boundary model (an opaque model of `Mutex`, an atomic, ...) removes the `sorry` stub aeneas
would otherwise emit for that item without proving anything. These tests hold the line that
such a model never shows up as a closed `sorry`:

* the report reads the fork's manifest, counts the boundary models an extraction references,
  and names each `sorry` declaration;
* the ratchet gates `boundary.model` like any other class;
* across a re-pin, `update` shows each `sorry` -> boundary move by name, and refuses a re-pin
  that grows a class, lowers `sorry` without names, or adds a boundary model that was not a
  `sorry` under the old pin.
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
from tests.ci.test_lean_gap_ratchet import Fixture, record  # noqa: E402

MUTEX = "std.sync.poison.mutex.Mutex"
LOCK = "std.sync.poison.mutex.Mutex.lock"
GUARD = "std.sync.poison.mutex.MutexGuard"
LOAD = "core.sync.atomic.AtomicU64Align8U64.load"
POISON = "std.sync.poison.PoisonError"
DEREF = "std.sync.poison.mutex.MutexGuard.Insts.CoreOpsDerefDeref.deref"
DEREF_INST = "std.sync.poison.mutex.MutexGuard.Insts.CoreOpsDerefDeref"
BLANKET = "arc_swap.strategy.Strategy.Blanket"

# The shape of the fork's Aeneas/Std/BoundaryManifest.lean: each entry is a name and the
# boundary models its type mentions, wrapped the way the fork wraps a long entry.
MANIFEST = f'''module
public section
/-- Names as extracted code writes them. -/
meta def boundaryModels : List (String × List String) := [
  -- std::sync
  ("{MUTEX}", []),
  ("{LOCK}",
    ["{POISON}",
     "{MUTEX}",
     "{GUARD}"]),
  ("{GUARD}", []),
  ("{POISON}", []),
  ("{DEREF}", ["{GUARD}"]),
  ("{LOAD}", [])
]

meta def boundaryUsers : List (String × List String) := [
  ("{BLANKET}", ["{DEREF_INST}"]),
  ("{DEREF_INST}",
    ["{GUARD}",
     "{DEREF}"])
]

run_cmd do
  pure ()
'''
MODELS = {MUTEX: [], LOCK: [POISON, MUTEX, GUARD], GUARD: [], POISON: [], DEREF: [GUARD],
          LOAD: []}
USERS = {BLANKET: [DEREF_INST], DEREF_INST: [GUARD, DEREF]}
GRAPH = boundary.Manifest(MODELS, USERS)

OLD_PIN = {"charon": "7b462d9159db2ed3015162352183906a30bfafc6",
           "aeneas": "0d04b2ae12b7dab9970e88cca8af07430a529da7",
           "lean": "Lean (version 4.35.0, x86_64-unknown-linux-gnu,"
                   " commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)"}
NEW_PIN = {**OLD_PIN, "aeneas": "1111111111111111111111111111111111111111"}


def with_names(rec: dict, sorry: list[str], models: list[str] | None = None) -> dict:
    rec = {**rec, "sorry_declarations": len(sorry), "sorry_names": sorry}
    if models is not None:
        rec["boundary_models"] = models
    return rec


class ManifestTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.pkg = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def write(self, text: str) -> None:
        path = self.pkg / boundary.MANIFEST
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def test_each_entry_is_a_name_and_its_edges(self):
        self.write(MANIFEST)
        self.assertEqual(boundary.load_manifest(self.pkg), GRAPH)

    def test_a_manifest_without_users_fails_loud(self):
        start = MANIFEST.index("meta def boundaryUsers")
        self.write(MANIFEST[:start] + MANIFEST[MANIFEST.index("run_cmd"):])
        with self.assertRaisesRegex(ValueError, "boundaryUsers"):
            boundary.load_manifest(self.pkg)

    def test_a_user_edge_to_an_unlisted_name_fails_loud(self):
        self.write(MANIFEST.replace(f'("{BLANKET}", ["{DEREF_INST}"])',
                                    f'("{BLANKET}", ["arc_swap.Nowhere"])'))
        with self.assertRaisesRegex(ValueError, "user edges to unlisted names"):
            boundary.load_manifest(self.pkg)

    def test_a_name_both_model_and_user_fails_loud(self):
        self.write(MANIFEST.replace(f'("{BLANKET}", ["{DEREF_INST}"])', f'("{LOAD}", [])'))
        with self.assertRaisesRegex(ValueError, "both a model and a user"):
            boundary.load_manifest(self.pkg)

    def test_an_edge_to_an_unlisted_model_fails_loud(self):
        self.write(MANIFEST.replace(f'  ("{POISON}", []),\n', ""))
        with self.assertRaisesRegex(ValueError, "model edges to unlisted models"):
            boundary.load_manifest(self.pkg)

    def test_an_entry_that_does_not_parse_fails_loud(self):
        self.write(MANIFEST.replace(f'("{LOAD}", [])', f'"{LOAD}"'))
        with self.assertRaisesRegex(ValueError, "could not parse"):
            boundary.load_manifest(self.pkg)

    def test_an_aeneas_without_a_manifest_has_no_boundary_models(self):
        self.assertIsNone(boundary.load_manifest(self.pkg))

    def test_a_manifest_without_the_list_fails_loud(self):
        self.write("module\nmeta def somethingElse : List (String × List String) := [\n]\n")
        with self.assertRaisesRegex(ValueError, "boundaryModels"):
            boundary.load_manifest(self.pkg)

    def test_an_empty_list_fails_loud(self):
        self.write("meta def boundaryModels : List (String × List String) := [\n"
                   "  -- nothing yet\n]\n")
        with self.assertRaisesRegex(ValueError, "lists nothing"):
            boundary.load_manifest(self.pkg)


class ReferencedTest(unittest.TestCase):
    NAMES = boundary.Manifest({MUTEX: [], LOCK: [], GUARD: [], LOAD: []})

    def test_a_model_mentioned_by_a_used_model_is_used(self):
        text = f"def f := {LOCK} m"
        self.assertEqual(boundary.referenced(text, GRAPH), sorted([LOCK, POISON, MUTEX, GUARD]))

    def test_a_model_reached_through_a_named_instance_is_used(self):
        # The caller names the instance, never the method it holds.
        text = f"def f (g : Nat) := ({DEREF_INST} U32).deref g"
        self.assertEqual(boundary.referenced(text, GRAPH), sorted([DEREF, GUARD]))

    def test_users_are_followed_through_other_users_and_never_counted(self):
        text = f"def f := {BLANKET} x"
        self.assertEqual(boundary.referenced(text, GRAPH), sorted([DEREF, GUARD]))

    def test_a_method_is_not_a_use_of_its_type(self):
        text = f"def f (g : {GUARD} U32) := {LOCK} x"
        self.assertEqual(boundary.referenced(text, self.NAMES), sorted([GUARD, LOCK]))

    def test_the_type_counts_where_it_is_written(self):
        text = f"def f (m : {MUTEX} U32) : Result Unit := do\n  let _ ← {LOCK} m"
        self.assertEqual(boundary.referenced(text, self.NAMES), sorted([MUTEX, LOCK]))

    def test_a_longer_identifier_is_not_a_use(self):
        text = f"def x := my.{MUTEX}\ndef y := {LOAD}Extra"
        self.assertEqual(boundary.referenced(text, self.NAMES), [])

    def test_rust_paths_in_doc_comments_are_not_uses(self):
        text = "/-- [std::sync::poison::mutex::Mutex::lock] -/\ndef f := 0"
        self.assertEqual(boundary.referenced(text, self.NAMES), [])


class SorryOwnersTest(unittest.TestCase):
    LEAN = "\n".join([
        "@[rust_fun \"a::b\"]",                       # 1
        "def ferrosa_sstable.io.open_file",            # 2
        "  (p : Path) : Result Unit :=",               # 3
        "  sorry",                                     # 4
        "",                                            # 5
        "def",                                         # 6
        "  ferrosa_sstable.io.FdCache.with_capacity",  # 7
        "  : Result Unit := sorry",                    # 8
    ])

    def test_each_warning_is_named_by_its_declaration(self):
        out = ("F.lean:2:4: warning: declaration uses `sorry`\n"
               "F.lean:7:2: warning: declaration uses `sorry`\n"
               "F.lean:9:9: error: something else\n")
        self.assertEqual(boundary.sorry_owners(self.LEAN, out),
                         ["ferrosa_sstable.io.open_file",
                          "ferrosa_sstable.io.FdCache.with_capacity"])

    def test_colour_codes_do_not_hide_a_warning(self):
        out = "\x1b[33mF.lean:2:4: warning: declaration uses `sorry`\x1b[0m\n"
        self.assertEqual(boundary.sorry_owners(self.LEAN, out), ["ferrosa_sstable.io.open_file"])

    def test_an_unattributed_warning_keeps_its_place(self):
        out = "F.lean:40:0: warning: declaration uses `sorry`\n"
        self.assertEqual(boundary.sorry_owners(self.LEAN, out), ["?line40"])


class LongBodyOwnerTest(unittest.TestCase):
    """An error deep in a long body belongs to that body's declaration.

    ferrosa-udf's derived `PartialEq::eq` for a 30-variant enum is 600 lines. Its errors 500
    lines down were owned by `?line4683` and the like, so when the new pin printed the function
    as a hole the re-pin could not see that the hole replaced those errors.
    """
    BODY = 600
    LEAN = "\n".join([
        "namespace ferrosa_udf",                                  # 1
        "def convert.WitCqlValue.Insts.CoreCmpPartialEqWitCqlValue.eq",  # 2
        "  (self other : convert.WitCqlValue) : Result Bool := do",       # 3
        *["  ok true" for _ in range(BODY)],                     # 4 .. 603
        "end ferrosa_udf",                                       # 604
        "",                                                      # 605
        "  stray",                                               # 606
    ])

    def test_an_error_far_into_a_body_is_owned_by_its_declaration(self):
        lines = self.LEAN.splitlines()
        self.assertEqual(boundary.owner(lines, 500),
                         "convert.WitCqlValue.Insts.CoreCmpPartialEqWitCqlValue.eq")

    def test_a_line_after_the_namespace_ends_has_no_owner(self):
        lines = self.LEAN.splitlines()
        self.assertEqual(boundary.owner(lines, 606), "?line606")


class ClassesTest(unittest.TestCase):
    def test_boundary_models_are_their_own_class_with_names(self):
        rec = with_names(record(lean_errors=0), ["a", "b"], [LOCK, MUTEX])
        counts, where = ratchet.classes_of(rec)
        self.assertEqual(counts["boundary.model"], 2)
        self.assertEqual(counts["sorry.declaration"], 2)
        self.assertEqual(where["boundary.model"], [LOCK, MUTEX])
        self.assertEqual(where["sorry.declaration"], ["a", "b"])

    def test_boundary_models_are_not_reds_or_holes_in_the_headline(self):
        base = {"crates": {"c": {"classes": {"boundary.model": 3, "sorry.declaration": 2,
                                             "lean.unknownIdentifier": 1}}}}
        self.assertEqual(ratchet.headline(base),
                         "1 reds across 1 crates, 2 sorry holes, 3 boundary models")


class UnitMovesTest(unittest.TestCase):
    """`unit_moves` on its own: where each `sorry` went across a re-pin."""

    def entry(self, sorry: list[str], models: list[str] = ()) -> dict:
        classes = {"sorry.declaration": len(sorry)} if sorry else {}
        inst = {"sorry.declaration": list(sorry)} if sorry else {}
        if models:
            classes["boundary.model"] = len(models)
            inst["boundary.model"] = list(models)
        return {"classes": classes, "instances": inst}

    def test_a_sorry_taken_over_by_a_boundary_model_is_a_move_not_a_close(self):
        base = self.entry([LOCK, MUTEX, "ferrosa.f", "std.collections.hash.map.HashMap.get"])
        now = self.entry(["ferrosa.f"], [LOCK, MUTEX])
        report, fail = ratchet.unit_moves("sstable::io", base, now)
        self.assertEqual(fail, [])
        self.assertEqual(report[0], "sstable::io: sorry 4 -> 1: 2 moved to boundary, 1 closed, 0 were errors")
        self.assertIn(f"    -> boundary  {LOCK}", report)
        self.assertIn(f"    -> boundary  {MUTEX}", report)
        self.assertIn("    -> closed    std.collections.hash.map.HashMap.get", report)

    def test_a_boundary_model_that_was_not_a_sorry_fails(self):
        base = self.entry(["ferrosa.f"])
        now = self.entry(["ferrosa.f"], [LOAD])
        _, fail = ratchet.unit_moves("sstable::io", base, now)
        self.assertEqual(len(fail), 1)
        self.assertIn("were not sorry under the old pin", fail[0])
        self.assertIn(LOAD, fail[0])

    def test_a_new_sorry_fails_even_when_the_count_falls(self):
        base = self.entry([LOCK, MUTEX])
        now = self.entry(["ferrosa.g"], [LOCK, MUTEX])
        _, fail = ratchet.unit_moves("sstable::io", base, now)
        self.assertEqual(len(fail), 1)
        self.assertIn("new: ferrosa.g", fail[0])

    def test_an_error_that_became_a_sorry_is_reported_not_failed(self):
        base = self.entry([LOCK])
        base["instances"]["error.owner"] = ["Box.Insts.CoreConvertFromString"]
        now = self.entry(["Box.Insts.CoreConvertFromString"], [LOCK])
        report, fail = ratchet.unit_moves("sstable::io", base, now)
        self.assertEqual(fail, [])
        self.assertIn("    error -> sorry  Box.Insts.CoreConvertFromString", report)

    def test_a_sorry_beside_an_error_that_stayed_is_growth(self):
        base = self.entry([LOCK])
        base["instances"]["error.owner"] = ["ferrosa.g"]
        now = self.entry(["ferrosa.g"], [LOCK])
        now["instances"]["error.owner"] = ["ferrosa.g"]
        _, fail = ratchet.unit_moves("sstable::io", base, now)
        self.assertEqual(len(fail), 1)
        self.assertIn("new: ferrosa.g", fail[0])

    def test_error_owners_are_recorded_beside_the_classes(self):
        rec = record(lean_errors=0)
        rec["errors"] = [{"location": "F.lean:9:2", "kind": "lean.synthInstanceFailed",
                          "message": "x", "decl": "Box.Insts.CoreConvertFromString"}]
        counts, where = ratchet.classes_of(rec)
        self.assertNotIn("error.owner", counts)
        self.assertEqual(where["error.owner"], ["Box.Insts.CoreConvertFromString"])

    def test_a_baseline_without_sorry_names_cannot_be_re_pinned(self):
        base = {"classes": {"sorry.declaration": 3}, "instances": {}}
        now = self.entry(["ferrosa.f"], [LOCK])
        _, fail = ratchet.unit_moves("sstable::io", base, now)
        self.assertEqual(len(fail), 1)
        self.assertIn("no names", fail[0])

    def test_nothing_moved_reports_nothing(self):
        e = self.entry(["ferrosa.f"])
        self.assertEqual(ratchet.unit_moves("x", e, e), ([], []))


class RepinUpdateTest(unittest.TestCase):
    """`update` across a pin change, run as a subprocess the way an operator runs it.

    The baseline holds the ceilings (and, recorded before names existed, no names). The moves are
    accounted between two measurements of the same code: one under the baseline's pin, passed
    as --old-pin-inventory, and the records under the new pin.
    """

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

    def repin(self, old_rec: dict, new_rec: dict, old_pin: dict = OLD_PIN, *extra: str):
        self.old.write({"ferrosa-cdc": old_rec}, old_pin)
        self.fx.write({"ferrosa-cdc": new_rec}, NEW_PIN)
        return self.fx.run("update", "--no-verify-build",
                           "--old-pin-inventory", str(self.old.inventory), *extra)

    def test_repin_shows_moves_by_name_and_records_the_boundary_class(self):
        self.ceilings(record(lean_errors=1, sorry=3))          # no names: recorded before them
        done = self.repin(with_names(record(lean_errors=1), [LOCK, MUTEX, "ferrosa.f"]),
                          with_names(record(lean_errors=1), ["ferrosa.f"], [LOCK, MUTEX]))
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("ferrosa-cdc: sorry 3 -> 1: 2 moved to boundary, 0 closed, 0 were errors",
                      done.stdout)
        self.assertIn(f"-> boundary  {LOCK}", done.stdout)
        entry = json.loads(self.fx.baseline.read_text())["crates"]["ferrosa-cdc"]
        self.assertEqual(entry["classes"]["boundary.model"], 2)
        self.assertEqual(entry["classes"]["sorry.declaration"], 1)

    def test_repin_refuses_a_boundary_model_that_was_not_a_sorry(self):
        self.ceilings(with_names(record(lean_errors=1), ["ferrosa.f"]))
        before = self.fx.baseline.read_text()
        done = self.repin(with_names(record(lean_errors=1), ["ferrosa.f"]),
                          with_names(record(lean_errors=1), ["ferrosa.f"], [LOAD]))
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("were not sorry under the old pin", done.stdout)
        self.assertEqual(self.fx.baseline.read_text(), before)

    def test_repin_refuses_growth_in_any_other_class(self):
        self.ceilings(with_names(record(lean_errors=1), [LOCK]))
        done = self.repin(with_names(record(lean_errors=1), [LOCK]),
                          with_names(record(lean_errors=2), [], [LOCK]))
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("FAIL growth: ferrosa-cdc lean.unknownIdentifier 1 -> 2", done.stdout)

    def test_repin_refuses_old_pin_records_without_names(self):
        self.ceilings(record(lean_errors=1, sorry=2))
        done = self.repin(record(lean_errors=1, sorry=2),
                          with_names(record(lean_errors=1), [], [LOCK]))
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("re-record it under the old pin", done.stdout)

    def test_repin_refuses_without_old_pin_records(self):
        self.ceilings(with_names(record(lean_errors=1), [LOCK]))
        self.fx.write({"ferrosa-cdc": with_names(record(lean_errors=1), [], [LOCK])}, NEW_PIN)
        done = self.fx.run("update", "--no-verify-build")
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("--old-pin-inventory", done.stdout)

    def test_repin_refuses_old_pin_records_from_another_pin(self):
        self.ceilings(with_names(record(lean_errors=1), [LOCK]))
        done = self.repin(with_names(record(lean_errors=1), [LOCK]),
                          with_names(record(lean_errors=1), [], [LOCK]), NEW_PIN)
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("was not measured under the baseline's pin", done.stdout)

    def test_repin_ceilings_are_the_old_pin_counts_not_the_baseline(self):
        # Ruling 4 (Ben, 2026-12-08): the baseline was measured with Lean's 100-error cap, so
        # its counts are not ceilings. At a re-pin every class's ceiling is the old pin's
        # uncapped count on the same tree: 1 -> 2 against the baseline is not a failure when
        # the old pin measured 3 and every sorry is accounted for.
        self.ceilings(with_names(record(lean_errors=1), ["ferrosa.f"]))
        done = self.repin(with_names(record(lean_errors=4), [LOCK, "ferrosa.f", "ferrosa.g"]),
                          with_names(record(lean_errors=4), ["ferrosa.f", "ferrosa.g"], [LOCK]))
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertNotIn("against the baseline's ceiling", done.stdout)
        entry = json.loads(self.fx.baseline.read_text())["crates"]["ferrosa-cdc"]
        self.assertEqual(entry["classes"]["sorry.declaration"], 2)

    def test_repin_fails_growth_over_the_old_pin_in_every_class(self):
        self.ceilings(with_names(record(lean_errors=9), ["ferrosa.f"]))
        done = self.repin(with_names(record(lean_errors=4), ["ferrosa.f"]),
                          with_names(record(lean_errors=5), ["ferrosa.f"]))
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("FAIL growth: ferrosa-cdc lean.unknownIdentifier 4 -> 5", done.stdout)

    def test_same_pin_boundary_growth_fails_check(self):
        self.ceilings(with_names(record(lean_errors=1), ["ferrosa.f"], [LOCK]))
        self.fx.write({"ferrosa-cdc": with_names(record(lean_errors=1), ["ferrosa.f"],
                                                 [LOCK, MUTEX])}, OLD_PIN)
        done = self.fx.run("check", "--no-verify-build")
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("FAIL growth: ferrosa-cdc boundary.model 1 -> 2 (+1)", done.stdout)
        self.assertIn(f"new at {MUTEX}", done.stdout)


if __name__ == "__main__":
    unittest.main()
