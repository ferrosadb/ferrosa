# Copyright (C) 2026, Ferrosa, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The .deb carries the glibc build and declares the glibc it needs.

glibc builds run 15-20% faster than musl, and a Debian/Ubuntu host always has
glibc, so the .deb packages the glibc binary. Its control file declares
`Depends: libc6 (>= X)`, with X read from the packaged binary itself, so apt
refuses an install on a host whose glibc is too old instead of the binary
failing at start. The release builds glibc on Ubuntu 22.04 so that X stays at
or below 2.35, and build-deb.sh refuses a binary whose requirement is above
the floor it is given: Ubuntu 22.04 must stay installable.
"""

import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / ".github" / "scripts" / "build-deb.sh"
# A real dynamically linked glibc ELF, standing in for the ferrosa binaries.
GLIBC_ELF = shutil.which("true")


def deb_tooling_available():
    """Whether this host can build and inspect a .deb at all.

    The script shells out to `dpkg-deb --build --root-owner-group`, and the tests
    read the result back with `dpkg-deb -f` and `-c`. Those are Debian tooling: a
    macOS host has neither, and the script's own output is "dpkg-deb: command not
    found" rather than a verdict about the packaging logic.

    Probed, not assumed, following `scripts/lean_gap_report.scope_available`: the
    tests above stay meaningful on the Linux runner CI uses, and this host skips
    them with a reason rather than reporting a red that says nothing about the
    code. `objdump` is required too -- the script reads the GLIBC_ requirement
    from the binaries with it.
    """
    return all(shutil.which(tool) for tool in ("dpkg-deb", "objdump"))


def glibc_requirement(path):
    out = subprocess.run(["objdump", "-T", path], capture_output=True, text=True, check=True).stdout
    versions = set(re.findall(r"GLIBC_(\d+\.\d+)", out))
    return max(versions, key=lambda v: tuple(int(p) for p in v.split(".")))


def build(max_glibc, version="9.9.9"):
    work = Path(tempfile.mkdtemp())
    bins = work / "bin"
    bins.mkdir()
    for name in ("ferrosa", "ferrosa-ctl"):
        shutil.copy(GLIBC_ELF, bins / name)
    proc = subprocess.run(
        ["bash", str(SCRIPT), "amd64", str(bins), version, max_glibc, str(work / "dist")],
        capture_output=True, text=True, cwd=REPO_ROOT,
    )
    return proc, work / "dist" / f"ferrosa_{version}_amd64.deb"


def field(deb, name):
    return subprocess.run(["dpkg-deb", "-f", str(deb), name], capture_output=True, text=True, check=True).stdout.strip()


@unittest.skipUnless(
    deb_tooling_available(),
    "needs dpkg-deb and objdump; this host builds no .deb, so the packaging logic "
    "is untested here rather than broken",
)
class BuildDeb(unittest.TestCase):
    def test_the_deb_depends_on_the_glibc_its_binary_needs(self):
        proc, deb = build("99.0")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        required = glibc_requirement(GLIBC_ELF)
        self.assertEqual(field(deb, "Depends"), f"ca-certificates, libc6 (>= {required})")
        self.assertEqual(field(deb, "Architecture"), "amd64")
        self.assertEqual(field(deb, "Version"), "1:9.9.9")

    def test_a_stable_deb_upgrades_every_calver_deb_already_installed(self):
        """Linux nodes run CalVer nightlies (ferrosa-ai 0.8.5 installed
        2026.12.04.0256). apt compares 0.41.9 as older than that and would keep
        the nightly without a word, so stables carry the epoch `1:`."""
        _, nightly = build("99.0", "2026.12.04.0256")
        proc, stable = build("99.0", "0.41.9")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(field(nightly, "Version"), "2026.12.04.0256")
        self.assertEqual(field(stable, "Version"), "1:0.41.9")
        newer = subprocess.run(
            ["dpkg", "--compare-versions", field(stable, "Version"), "gt", field(nightly, "Version")]
        )
        self.assertEqual(newer.returncode, 0, "apt would keep the installed nightly")

    def test_branch_builds_get_no_epoch(self):
        """A dispatched branch build must not sort above a stable release."""
        proc, deb = build("99.0", "0.0.0-main.7")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(field(deb, "Version"), "0.0.0-main.7")

    def test_the_deb_ships_the_given_binaries_and_the_service(self):
        proc, deb = build("99.0")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        listing = subprocess.run(["dpkg-deb", "-c", str(deb)], capture_output=True, text=True, check=True).stdout
        for path in ("./usr/bin/ferrosa", "./usr/bin/ferrosa-ctl", "./lib/systemd/system/ferrosa.service"):
            self.assertIn(path, listing)

    def test_a_binary_needing_more_than_the_floor_is_refused(self):
        proc, deb = build("2.0")
        self.assertNotEqual(proc.returncode, 0)
        self.assertFalse(deb.exists())
        self.assertIn("newer than 2.0", proc.stderr)


if __name__ == "__main__":
    unittest.main()
