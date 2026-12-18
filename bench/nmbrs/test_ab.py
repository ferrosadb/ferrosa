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

import struct
import tempfile
import unittest
from pathlib import Path

import ab
import ab_host


class Measurements(unittest.TestCase):
    def test_process_costs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # comm can contain spaces and closing parentheses.
            (root / "stat").write_text("42 (db ) worker) S " + "0 " * 10 + "240 60 5 6")
            (root / "io").write_text(
                "rchar: 999\nread_bytes: 4096\nwrite_bytes: 8192\n"
            )
            end = ab_host.process_sample(root)
            self.assertEqual(end, (300, 4096, 8192))
            events = ab_host.process_events((100, 1024, 8192), end, 100)
            row = {"events": events, "window_s": 4}
            values = ab.window_counts([row, row], 1000, 4)
            self.assertEqual(values["cpu_us"], 4000)
            self.assertEqual(values["storage_read_B"], 6.144)
            self.assertEqual(values["storage_write_B"], 0)
            self.assertIsNone(ab.window_counts([row], 1000, 3)["cpu_us"])
            row["window_s"] = 6
            row["process_window_s"] = 4
            events["cycles"] = {"count": 300}
            split = ab.window_counts([row], 1000, 4)
            self.assertEqual(split["cpu_us"], 2000)
            self.assertIsNone(split["cycles"])
            (root / "io").unlink()
            missing = ab_host.process_events(end, ab_host.process_sample(root), 100)
            self.assertIsNone(missing["storage_read_B"]["count"])
            self.assertIsNone(missing["cpu_us"]["count"])
            self.assertIsNone(
                ab_host.process_events(end, (301, 0, 0), 100)["storage_write_B"][
                    "count"
                ]
            )

    @unittest.skipUnless(Path("/proc/self/stat").exists(), "requires Linux procfs")
    def test_linux_process_clock(self):
        import os
        import time

        root = Path("/proc/self")
        begin = ab_host.process_sample(root)
        start = time.process_time()
        while time.process_time() - start < 0.12:
            pass
        end = ab_host.process_sample(root)
        ticks = os.sysconf("SC_CLK_TCK")
        self.assertAlmostEqual(
            (end[0] - begin[0]) / ticks, time.process_time() - start, delta=3 / ticks
        )

    def test_counter_scaling_and_missing(self):
        result = ab_host.parse_perf(
            "1200;;cycles;100;99.00;;\n<not supported>;;cache-misses;0;0;;\n"
        )
        self.assertEqual(result["cycles"]["count"], 1200)
        self.assertIsNone(result["cache-misses"]["count"])
        self.assertIsNone(
            ab_host.parse_perf("90;;cycles;100;32.1;;")["cycles"]["count"]
        )
        hosts = [{"events": result}, {"events": result}]
        self.assertEqual(ab.per_op(hosts, 100)["cycles"], 24)
        self.assertIsNone(ab.per_op(hosts, 100)["cache-misses"])
        self.assertIsNone(ab.per_op(hosts + [{"events": {}}], 100)["cycles"])

    def test_compression_metadata_and_weighted_ratio(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertIsNone(ab_host.storage(root)["ratio"])
            for i, size in enumerate([30, 70]):
                (root / f"da-{i}-bti-Data.db").write_bytes(bytes(size))
                (root / f"da-{i}-bti-CompressionInfo.db").write_bytes(
                    b"\x00\x0dLZ4Compressor"
                    + struct.pack(">iiiQIQ", 0, 4096, 4096, 200, 1, 0)
                )
            self.assertEqual(ab_host.storage(root)["ratio"], 4)
            (root / "da-0-bti-CompressionInfo.db").write_bytes(b"short")
            with self.assertRaises(ValueError):
                ab_host.storage(root)

    def test_paired_order_and_incompatible_hardware(self):
        self.assertEqual(
            list(ab.schedule(3)),
            [(0, "A"), (0, "B"), (1, "B"), (1, "A"), (2, "A"), (2, "B")],
        )
        row = dict(rate=100, ok=True, hardware=["x"], workload="w", cycles=20)
        self.assertEqual(ab.delta(row, dict(row, rate=120))["throughput_pct"], 20)
        for bad in (
            dict(ok=False),
            dict(hardware=["y"]),
            dict(cycles=19),
            dict(workload="v"),
        ):
            self.assertFalse(ab.delta(row, dict(row, **bad))["valid"])

    def test_recall_penalizes_missing_and_rejects_duplicates(self):
        self.assertEqual(ab.recall([3, 4, 5], [5, 3]), 2 / 3)
        with self.assertRaises(ValueError):
            ab.recall([3, 4, 5], [3, 3, 3])

    def test_exact_neighbors(self):
        self.assertEqual(
            ab.neighbors([[0, 1], [1, 0], [4, 1]], [3, 0], "l2", 2), [2, 1]
        )
        self.assertEqual(
            ab.neighbors([[0, 1], [1, 0], [4, 1]], [3, 0], "cosine", 2), [1, 2]
        )

    def test_only_new_sstables_count(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "1-Data.db").write_bytes(bytes(200))
            before = ab_host.inventory(root)
            (root / "2-Data.db").write_bytes(bytes(32))
            self.assertEqual(ab_host.storage(root, before)["logical"], 32)

    def test_refuses_silent_codec_fallback(self):
        samples = [
            dict(after=dict(codecs=dict(LZ4Compressor={}), logical=120, stored=40))
        ]
        self.assertEqual(ab.compression(samples, "lz4"), (120, 40, 3))
        with self.assertRaises(ValueError):
            ab.compression(samples, "zstd")
        self.assertEqual(
            ab.compression([dict(after=dict(codecs={}, logical=0, stored=0))], "lz4"),
            (0, 0, None),
        )

    def test_missing_counts_for_short_windows(self):
        sample = dict(events={"cycles": {"count": 100}}, window_s=12)
        self.assertIsNone(ab.window_counts([sample], 100, 10)["cycles"])
        sample["window_s"] = 10.1
        self.assertEqual(ab.window_counts([sample], 100, 10)["cycles"], 1)

    def test_no_host_duplicates(self):
        host = dict(ssh="user@database", pid=99, data_dir="/data")
        with self.assertRaises(ValueError):
            ab.check_hosts([host, host])

    def test_vector_generator(self):
        import yaml

        spec = yaml.safe_load((ab.load.ROOT / "pg_vector_knn.yaml").read_text())
        ab.vector_workload(spec, 768, 10)
        self.assertEqual(len(ab.vector(5, 768)), 768)
        self.assertIn(
            "vector(768)", spec["phases"]["schema"]["ops"]["create_table"]["simple"]
        )
        self.assertIn("{q767}", spec["phases"]["main"]["ops"]["knn_l2"]["simple"])

    def test_capabilities(self):
        x = ab_host.features({"avx_vnni", "cx16", "rdrand", "avx2"})
        self.assertTrue(x["vnni"] and x["cmpxchg16b"] and x["rdrand"])
        self.assertFalse(x["lse"])
        arm = ab_host.features({"atomics", "asimddp"})
        self.assertTrue(arm["lse"] and arm["dotprod"])

    def test_report_does_not_export_credentials(self):
        import ab_report

        report = ab_report.render(
            dict(complete=False, trials=[], stats={}, pairs=[]),
            dict(
                arms={
                    "A": {
                        "sha256": "abc",
                        "codec": "lz4",
                        "password_file": "/private/secret",
                    }
                },
                reps=1,
            ),
        )
        self.assertNotIn("secret", report)
        self.assertIn("Incomplete", report)

    def test_real_perf_control_protocol_with_stub(self):
        from unittest.mock import patch
        import os

        with tempfile.TemporaryDirectory() as tmp:
            stub = Path(tmp) / "perf"
            stub.write_text("""#!/usr/bin/env python3
import os,signal,sys
r,w=map(int,sys.argv[sys.argv.index('--control')+1].split(':')[1].split(','))
signal.signal(signal.SIGINT,lambda *_: sys.exit(0))
with os.fdopen(r) as commands:
    assert commands.readline().strip()=='enable'
    os.write(w,b'ack\\n')
    assert commands.readline().strip()=='disable'
    print('124;;cycles;100;100.0;;',file=sys.stderr,flush=True)
    os.write(w,b'ack\\n')
    signal.pause()
""")
            stub.chmod(0o700)
            with (
                patch.object(ab_host.sys, "platform", "linux"),
                patch.dict(os.environ, PATH=tmp + os.pathsep + os.environ["PATH"]),
            ):
                perf = ab_host.Perf(os.getpid(), ["cycles"])
                perf.command("enable")
                perf.command("disable")
                self.assertEqual(perf.close()["cycles"]["count"], 124)

    def test_perf_user_scope_and_invalid_zero(self):
        parsed = ab_host.parse_perf(
            "742;;cycles:u;90342;100.00;;\n0;;instructions:u;430;100.00;;\n0;;branch-misses:u;100;100.00;;"
        )
        self.assertEqual(parsed["cycles"]["count"], 742)
        self.assertEqual(parsed["cycles"]["scope"], "u")
        self.assertIsNone(parsed["instructions"]["count"])
        self.assertEqual(parsed["branch-misses"]["count"], 0)
        mixed = [
            {"events": parsed},
            {"events": ab_host.parse_perf("741;;cycles;100;99;;")},
        ]
        self.assertIsNone(ab.per_op(mixed, 2)["cycles"])
