"""install/install.sh against a running server and an existing install.

The installer runs with a private HOME, a tarball made here, and stand-ins for
systemctl and loginctl that record how they are called.
"""

import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
UNIT = Path(".config/systemd/user/ferrosa.service")


class InstallScript(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory(prefix="ferrosa-install-")
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.home = self.folder / "home"
        self.home.mkdir()
        self.calls = self.folder / "calls"
        self.calls.write_text("")
        self.fakes = self.folder / "fakes"
        self.fakes.mkdir()
        self.fake("uname", 'case "$1" in -s) echo Linux ;; *) echo x86_64 ;; esac')
        for name in ("systemctl", "loginctl"):
            self.fake(name, f'echo "{name} $*" >> "{self.calls}"')
        self.tarball = self.make_tarball()

    def fake(self, name, body):
        path = self.fakes / name
        path.write_text(f"#!/bin/sh\n{body}\n")
        path.chmod(0o755)

    def make_server(self):
        """A program that stays running. macOS refuses to run a copy of its own
        `sleep`, so it gets a compiled one."""
        if sys.platform != "darwin":
            return os.path.realpath(shutil.which("sleep"))
        source, program = self.folder / "server.c", self.folder / "server"
        source.write_text("#include <unistd.h>\nint main(void) { return (int)sleep(300); }\n")
        subprocess.run(["cc", "-o", str(program), str(source)], check=True)
        return program

    def make_tarball(self):
        tarball = self.folder / "ferrosa.tar.gz"
        with tarfile.open(tarball, "w:gz") as archive:
            archive.add(self.make_server(), "ferrosa")
            archive.add(os.path.realpath(shutil.which("true")), "ferrosa-ctl")
            for name in ("config/ferrosa.example.toml", "systemd/ferrosa.service"):
                archive.add(ROOT / name, name)
        return tarball

    def install(self, *flags):
        env = {
            "HOME": str(self.home),
            "USER": "someone",
            "PATH": f"{self.fakes}:{os.environ['PATH']}",
            "FERROSA_INSTALL_TARBALL": str(self.tarball),
        }
        done = subprocess.run(
            ["bash", str(ROOT / "install/install.sh"), "--no-password", *flags],
            env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL, check=False,
        )
        self.assertEqual(done.returncode, 0, done.stderr)
        return done.stderr

    def test_upgrade_while_the_server_runs(self):
        self.install("--version", "v1.0.0", "--no-service")
        binary = self.home / ".ferrosa/bin/ferrosa"
        server = subprocess.Popen([str(binary), "300"])
        self.addCleanup(server.wait)
        self.addCleanup(server.kill)
        time.sleep(0.2)  # let the new process load the file
        before = binary.stat().st_ino
        self.install("--version", "v1.1.0", "--no-service")
        self.assertNotEqual(binary.stat().st_ino, before, "the file was overwritten in place")
        self.assertIsNone(server.poll(), "the running server died")
        self.assertEqual(sorted(p.name for p in binary.parent.iterdir()), ["ferrosa", "ferrosa-ctl"])

    def test_upgrade_with_service_restarts_it(self):
        self.install("--version", "v1.0.0", "--service")
        self.calls.write_text("")
        self.install("--version", "v1.1.0", "--service")
        self.assertIn("systemctl --user restart ferrosa.service", self.calls.read_text())

    def test_service_can_be_added_to_the_same_version(self):
        self.install("--version", "v1.0.0", "--no-service")
        self.assertFalse((self.home / UNIT).exists())
        self.assertIn("registering the service", self.install("--version", "v1.0.0", "--service"))
        self.assertTrue((self.home / UNIT).exists())
        self.assertIn("systemctl --user restart ferrosa.service", self.calls.read_text())

    def test_same_version_with_service_changes_nothing(self):
        self.install("--version", "v1.0.0", "--service")
        self.calls.write_text("")
        self.assertIn("already installed (up to date)", self.install("--version", "v1.0.0", "--service"))
        self.assertEqual(self.calls.read_text(), "")

    def test_failed_restart_is_reported(self):
        self.install("--version", "v1.0.0", "--service")
        self.fake("systemctl", "echo no bus >&2; exit 1")
        self.assertIn("WARNING: could not restart ferrosa.service", self.install("--version", "v1.1.0"))


if __name__ == "__main__":
    unittest.main()
