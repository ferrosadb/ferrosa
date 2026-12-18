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

"""Every test binary that asserts a wall-clock budget owns a nextest group.

`leadership_handoff` failed on PR #711 with
`hand_off_retries_when_the_old_leader_still_leads` while 11,448 other tests
passed. It is not a raft regression: #711 changes no raft file, the binary is
green in isolation, green under 24 CPU burners, and green in the full 2,141-test
cluster run in parallel. It fails only on a runner that clamps QoS mid-transfer.

`.config/nextest.toml` already has the mechanism for that class
(`timing-sensitive = { max-threads = 1 }`), and every comparable binary uses it -
`sidecar_memory_bound`, `accord::perf`, `bulk_write_stability` (all runner
slots), `adjacency_deploy_heal`. `leadership_handoff` was added without one, so
it ran wide on the one runner shape where a 6s stall is reachable.

Without a guard the next budgeted binary is added the same way: green on a
developer's machine, green standalone, red on the runner that schedules the real
workload - and the failure names a raft assertion while the cause is the
scheduler, which is what costs a cycle to attribute.

The guard also catches the silent version of the same mistake: an override that
names a `test-group` no `[test-groups]` entry defines, which is a typo inside a
string and therefore not a nextest config error.
"""

from __future__ import annotations

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NEXTEST = ROOT / ".config" / "nextest.toml"

# Binaries that assert an absolute wall-clock, latency or poll budget, and so
# measure the runner rather than the code when run wide. Each name is what a
# nextest override filters on with `binary(...)`: the test target's file stem.
BUDGETED_BINARIES = [
    # 8.4s hand-off budget; measured 6s unpolled under a QoS clamp (2026-12-05).
    "leadership_handoff",
    # 10s election deadlines (`Instant::now() + Duration::from_secs(10)`) waiting
    # for a follower to reach Candidate. Named in t_214006d9 as one of the four
    # leader-election tests that fail ~1 per full-suite run, a different one each
    # time -- the same stall class, and it had no group either.
    "ddl_leader_wait",
    "sidecar_memory_bound",
    "bulk_write_stability",
    "adjacency_deploy_heal",
    # The advisory-lock fence: renew 20 ms, fence_after 100 ms (production is
    # 5 s). A renewal that misses the 100 ms deadline fences the node by
    # design, so a runner stall is indistinguishable from the mechanism under
    # test. Reproduced by SIGSTOPping the process 150 ms (20/20 fail at
    # advisory_cluster.rs:162); never fails in isolation or under CPU load.
    # Ejected #776 from the merge queue (run 50180072129, 2026-12-17 23:20).
    "advisory_cluster",
]


def overrides(text: str) -> list[str]:
    """Every `[[profile.*.overrides]]` block's body, in order."""
    blocks: list[str] = []
    current: list[str] | None = None
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("[[profile.") and "overrides" in stripped:
            if current is not None:
                blocks.append("\n".join(current))
            current = []
        elif current is not None:
            if stripped.startswith("[") and not stripped.startswith("#"):
                blocks.append("\n".join(current))
                current = None
            else:
                current.append(line)
    if current is not None:
        blocks.append("\n".join(current))
    return blocks


def binary_filtered(block: str) -> str | None:
    """The `binary(...)` a block's `filter =` names, if it names one."""
    for line in block.splitlines():
        match = re.search(r'^\s*filter\s*=\s*"([^"]+)"', line)
        if match and "binary(" in match.group(1):
            inner = re.search(r"binary\(([^)]+)\)", match.group(1))
            return inner.group(1) if inner else None
    return None


def serializing(block: str) -> bool:
    """Whether a block stops its binary running wide."""
    return "test-group" in block or "threads-required" in block


def defined_groups(text: str) -> set[str]:
    """Group names declared under `[test-groups]`."""
    return set(re.findall(r"^(\w[\w-]*)\s*=\s*\{[^}]*max-threads", text, re.M))


def problems(text: str) -> list[str]:
    """Every budgeted binary or group reference that is wrong, in readable form."""
    found: list[str] = []
    blocks = overrides(text)
    for binary in BUDGETED_BINARIES:
        matching = [b for b in blocks if binary_filtered(b) == binary]
        if not matching:
            found.append(
                f"{binary}: asserts a wall-clock budget but has no "
                f"[[profile.default.overrides]] for binary({binary})"
            )
        elif not any(serializing(b) for b in matching):
            found.append(
                f"{binary}: its override sets neither test-group nor "
                f"threads-required, so it still runs wide and measures the runner"
            )
    groups = defined_groups(text)
    for block in blocks:
        match = re.search(r'test-group\s*=\s*"([^"]+)"', block)
        if match and match.group(1) not in groups:
            found.append(
                f'test-group = "{match.group(1)}" in an override, but no '
                f"[test-groups] entry of that name exists"
            )
    return found


class TheNextestGroupsMatchTheBinariesThatNeedThem(unittest.TestCase):
    def test_every_budgeted_binary_owns_a_serializing_override(self) -> None:
        text = NEXTEST.read_text(encoding="utf-8")
        found = problems(text)
        self.assertEqual(found, [], "\n".join(found))

    def test_the_check_can_fail(self) -> None:
        # A guard that cannot go red documents nothing. Both failure shapes are
        # driven here against synthetic config text, so the real file is never
        # mutated to prove it.
        text = NEXTEST.read_text(encoding="utf-8")
        without_override = re.sub(
            r'\[\[profile\.default\.overrides\]\]\n'
            r'filter = "binary\(leadership_handoff\)"\n'
            r'test-group = "timing-sensitive"\n',
            "",
            text,
        )
        self.assertNotEqual(without_override, text, "the fixture must remove the override")
        self.assertTrue(
            any("leadership_handoff" in p for p in problems(without_override)),
            "removing the override must be reported",
        )
        typo = text.replace(
            'filter = "binary(leadership_handoff)"\ntest-group = "timing-sensitive"',
            'filter = "binary(leadership_handoff)"\ntest-group = "timing-sensitiv"',
        )
        self.assertNotEqual(typo, text, "the fixture must change the group name")
        self.assertTrue(
            any("timing-sensitiv" in p for p in problems(typo)),
            "an undefined group name must be reported",
        )


if __name__ == "__main__":
    unittest.main()
