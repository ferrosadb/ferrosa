"""Tests for what scripts/lean_gap_report.py keeps of a failed charon run.

A failed run used to record the last 4000 characters of charon's output. charon prints the
rustc command line after the error, and that line alone is longer than 4000 characters, so
the record kept the command and dropped the reason. A `--start-from` pattern written with
one colon (`crate:module`) failed exactly that way: charon warned that it could not parse
the pattern, and the record showed only a rustc invocation.
"""

import importlib.util
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "lean_gap_report.py"


def load_report():
    spec = importlib.util.spec_from_file_location("lean_gap_report", SCRIPT)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {SCRIPT} as a module")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


rep = load_report()

PATTERN_WARNING = "warning: failed to parse pattern `ferrosa_sstable:reader` (error Eof at: :reader)"
COMMAND_LINE = "Caused by: process didn't exit successfully: `rustc " + "--extern x=/y " * 600 + "`"


class CharonLogTest(unittest.TestCase):
    def test_the_reason_survives_a_long_command_line(self):
        out = "\n".join([
            "   Compiling ferrosa-sstable v0.40.1",
            PATTERN_WARNING,
            "ERROR Code failed to compile",
            COMMAND_LINE,
        ])
        log = rep.charon_log(out, "")
        self.assertLessEqual(len(log), 4000)
        self.assertIn(PATTERN_WARNING, log)
        self.assertIn("ERROR Code failed to compile", log)

    def test_compiler_errors_are_kept_with_the_tail(self):
        out = "error[E0412]: cannot find type `Foo`\n" + "noise\n" * 2000 + "final line"
        log = rep.charon_log("", out)
        self.assertIn("error[E0412]: cannot find type `Foo`", log)
        self.assertTrue(log.endswith("final line"))
        self.assertLessEqual(len(log), 4000)

    def test_a_short_log_is_kept_whole(self):
        self.assertEqual(rep.charon_log("a\n", "b"), "a\nb")


class StartFromPatternTest(unittest.TestCase):
    def test_a_single_colon_path_is_rejected_before_charon_runs(self):
        with self.assertRaises(ValueError) as ctx:
            rep.check_start_from("ferrosa_sstable:reader")
        self.assertIn("ferrosa_sstable::reader", str(ctx.exception))

    def test_rust_paths_and_globs_are_accepted(self):
        for pattern in ("ferrosa_sstable::reader", "ferrosa_sstable::*", "crate::a::b"):
            rep.check_start_from(pattern)


if __name__ == "__main__":
    unittest.main()
