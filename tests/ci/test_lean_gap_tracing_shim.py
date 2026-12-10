"""Tests for scripts/lean_gap_tracing_shim.py: the no-op tracing shim never outlives one charon run.

Two promises are under test:
- Cargo.lock comes back byte-for-byte after the run, however it ends: success, an exception,
  SIGTERM, or a SIGKILL that the next run repairs.
- A shim that cannot be applied stops the run by name. It never measures with real tracing.
"""

import importlib.util
import io
import os
import signal
import subprocess
import sys
import tarfile
import tempfile
import textwrap
import time
import tomllib
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "lean_gap_tracing_shim.py"


def load_shim():
    spec = importlib.util.spec_from_file_location("lean_gap_tracing_shim", SCRIPT)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {SCRIPT} as a module")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


shim = load_shim()

REGISTRY = 'source = "registry+https://github.com/rust-lang/crates.io-index"'
LOCK = textwrap.dedent(f"""\
    version = 4

    [[package]]
    name = "tracing"
    version = "0.1.44"
    {REGISTRY}

    [[package]]
    name = "zstd"
    version = "0.13.0"
    {REGISTRY}
    """)
PATCHED_LOCK = LOCK + textwrap.dedent("""
    [[package]]
    name = "tracing"
    version = "0.1.44+lean-shim"
    """)
REAL_MANIFEST = textwrap.dedent("""\
    [package]
    name = "tracing"
    version = "0.1.44"

    [dependencies.log]
    version = "0.4"
    optional = true

    [dependencies.tracing-core]
    version = "0.1.36"

    [features]
    default = ["std", "attributes"]
    std = ["tracing-core/std"]
    attributes = ["tracing-attributes"]
    max_level_off = []
    """)

# Holds the lock patched until it is signalled. Prints "patched" once it is.
HOLDER = textwrap.dedent("""\
    import sys, time
    sys.path.insert(0, sys.argv[1])
    import lean_gap_tracing_shim as shim
    from pathlib import Path
    lock = Path(sys.argv[2])
    with shim.lock_restored(lock):
        lock.write_text("patched\\n")
        print("patched", flush=True)
        time.sleep(60)
    """)


class LockRestoredTest(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.lock = self.dir / "Cargo.lock"
        self.lock.write_text(LOCK)
        self.backup = self.dir / ("Cargo.lock" + shim.BACKUP_SUFFIX)

    def test_success_puts_the_lock_back(self):
        with shim.lock_restored(self.lock):
            self.lock.write_text(PATCHED_LOCK)
        self.assertEqual(self.lock.read_text(), LOCK)
        self.assertFalse(self.backup.exists())

    def test_an_exception_puts_the_lock_back(self):
        with self.assertRaises(RuntimeError):
            with shim.lock_restored(self.lock):
                self.lock.write_text(PATCHED_LOCK)
                raise RuntimeError("charon failed")
        self.assertEqual(self.lock.read_text(), LOCK)
        self.assertFalse(self.backup.exists())

    def hold(self):
        proc = subprocess.Popen([sys.executable, "-c", HOLDER, str(SCRIPT.parent), str(self.lock)],
                                stdout=subprocess.PIPE, text=True)
        self.assertEqual(proc.stdout.readline().strip(), "patched")
        self.assertEqual(self.lock.read_text(), "patched\n")
        return proc

    def test_sigterm_puts_the_lock_back(self):
        proc = self.hold()
        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=30)
        self.assertEqual(self.lock.read_text(), LOCK)
        self.assertFalse(self.backup.exists())

    def test_the_next_run_repairs_a_sigkill(self):
        proc = self.hold()
        proc.kill()
        proc.wait(timeout=30)
        # Nothing can run on SIGKILL: the lock is left patched, with the copy beside it.
        self.assertEqual(self.lock.read_text(), "patched\n")
        self.assertTrue(self.backup.exists())
        with shim.lock_restored(self.lock):
            self.assertEqual(self.lock.read_text(), LOCK)
        self.assertEqual(self.lock.read_text(), LOCK)
        self.assertFalse(self.backup.exists())


class FailsLoudTest(unittest.TestCase):
    def test_no_crates_io_tracing_in_the_lock(self):
        with self.assertRaisesRegex(shim.ShimError, "found none"):
            shim.locked_tracing_version('version = 4\n')

    def test_two_tracing_versions_in_the_lock(self):
        two = LOCK + f'\n[[package]]\nname = "tracing"\nversion = "0.1.40"\n{REGISTRY}\n'
        with self.assertRaisesRegex(shim.ShimError, "0.1.40"):
            shim.locked_tracing_version(two)

    def test_the_locked_version_is_found(self):
        self.assertEqual(shim.locked_tracing_version(LOCK), "0.1.44")

    def test_an_unused_patch_is_refused(self):
        with self.assertRaisesRegex(shim.ShimError, "did not use the patch"):
            shim.check_applied(LOCK, "0.1.44")

    def test_a_used_patch_passes(self):
        shim.check_applied(PATCHED_LOCK, "0.1.44")

    def test_a_patch_for_another_version_is_refused(self):
        with self.assertRaises(shim.ShimError):
            shim.check_applied(PATCHED_LOCK, "0.1.45")

    def test_a_path_that_cannot_be_quoted_is_refused(self):
        with self.assertRaises(shim.ShimError):
            shim.safe_path(Path('/tmp/a"b'))


class RealSourceTest(unittest.TestCase):
    def setUp(self):
        self.home = Path(tempfile.mkdtemp())
        self.work = Path(tempfile.mkdtemp())

    def test_nothing_fetched_is_none(self):
        self.assertIsNone(shim.real_tracing_dir("0.1.44", self.work, self.home))

    def test_an_unpacked_source_is_used_in_place(self):
        src = self.home / "registry/src/index-x/tracing-0.1.44"
        src.mkdir(parents=True)
        (src / "Cargo.toml").write_text(REAL_MANIFEST)
        self.assertEqual(shim.real_tracing_dir("0.1.44", self.work, self.home), src)

    def test_a_downloaded_archive_is_unpacked_into_work(self):
        cache = self.home / "registry/cache/index-x"
        cache.mkdir(parents=True)
        data = REAL_MANIFEST.encode()
        with tarfile.open(cache / "tracing-0.1.44.crate", "w:gz") as archive:
            info = tarfile.TarInfo("tracing-0.1.44/Cargo.toml")
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
        found = shim.real_tracing_dir("0.1.44", self.work, self.home)
        self.assertEqual(found, self.work / "tracing-0.1.44")
        self.assertEqual((found / "Cargo.toml").read_text(), REAL_MANIFEST)


class WriteShimTest(unittest.TestCase):
    def test_manifest_answers_to_the_version_and_forwards_every_feature(self):
        real = Path(tempfile.mkdtemp())
        (real / "Cargo.toml").write_text(REAL_MANIFEST)
        dest = shim.write_shim(Path(tempfile.mkdtemp()) / "shim", "0.1.44", real)
        manifest = tomllib.loads((dest / "Cargo.toml").read_text())
        self.assertEqual(manifest["package"]["name"], "tracing")
        self.assertEqual(manifest["package"]["version"], "0.1.44+lean-shim")
        dep = manifest["dependencies"]["tracing_real"]
        self.assertEqual((dep["package"], dep["path"]), ("tracing", str(real)))
        for feature in ("default", "std", "attributes", "max_level_off", "log"):
            self.assertIn(feature, manifest["features"], feature)
        self.assertEqual(manifest["features"]["std"], ["tracing_real/std"])
        self.assertEqual((dest / "src/lib.rs").read_text(),
                         (REPO / "specs/lean/shims/tracing/src/lib.rs").read_text())

    def test_the_relock_moves_only_tracing(self):
        cmd = shim.update_cmd(Path("/s"), "0.1.44")
        self.assertEqual(cmd[:3], ["cargo", "update", "--offline"])
        self.assertEqual(cmd[-2:], ["-p", "tracing@0.1.44"])
        self.assertIn('patch.crates-io.tracing.path="/s"', cmd)


class TemplateTest(unittest.TestCase):
    """Every macro that registers a callsite is replaced, and nothing else is defined."""

    def test_the_replaced_macros(self):
        text = (REPO / "specs/lean/shims/tracing/src/lib.rs").read_text()
        import re
        defined = set(re.findall(r"macro_rules! (\w+)", text))
        self.assertEqual(defined, {
            "event", "trace", "debug", "info", "warn", "error",
            "span", "trace_span", "debug_span", "info_span", "warn_span", "error_span",
            "enabled", "event_enabled", "span_enabled",
        })
        self.assertIn("pub use tracing_real::*;", text)


if __name__ == "__main__":
    unittest.main()
