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

"""The macOS LaunchAgent template must restart a node that exits on failure.

ferrosa fails loud: an unrecoverable startup error exits with status 1. With
KeepAlive {Crashed: true} launchd restarts only on a signal, so such a node
stayed down until someone noticed. node3 of a local cluster stayed down for
35 hours on 2026-10-06 after a commit-log stall during startup replay.
"""

import plistlib
import unittest
from pathlib import Path

TEMPLATE = Path(__file__).resolve().parents[2] / "launchd" / "com.ferrosadb.ferrosa.plist"


def load_template() -> dict:
    return plistlib.loads(TEMPLATE.read_bytes().replace(b"__HOME__", b"/Users/test"))


class LaunchdTemplateTest(unittest.TestCase):
    def test_a_node_that_exits_non_zero_is_restarted(self):
        keep_alive = load_template()["KeepAlive"]
        self.assertIsInstance(keep_alive, dict, "KeepAlive must be conditional, not always-on")
        # SuccessfulExit = false: restart on any non-zero exit or signal, never
        # on exit 0. `launchctl bootout` removes the job whatever KeepAlive says.
        self.assertIs(keep_alive.get("SuccessfulExit"), False, keep_alive)

    def test_the_inline_memory_server_plist_is_an_interactive_job(self):
        # setup-memory.sh writes this plist itself when the tarball has no
        # template. Without ProcessType launchd applies its throttling
        # defaults (throttled CPU and I/O).
        script = (TEMPLATE.parents[1] / "install" / "setup-memory.sh").read_text()
        start = script.index("cat > \"$out\" <<PLIST")
        inline = script[start : script.index("\nPLIST\n", start)]
        self.assertIn("<key>ProcessType</key>\n  <string>Interactive</string>", inline)

    def test_restarts_are_throttled(self):
        # A node that fails at every start must not spin: launchd waits at
        # least this long between launches.
        self.assertGreaterEqual(load_template().get("ThrottleInterval", 0), 10)


if __name__ == "__main__":
    unittest.main()
