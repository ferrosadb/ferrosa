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

import unittest
from dashboard import frame, samples
import sqlite3


class DashboardTests(unittest.TestCase):
    def test_counts_and_nanoseconds(self):
        payload = frame(120, 2, 12_500_000)
        self.assertIn("cycles_total 120\n", payload)
        self.assertIn("errors_total 2\n", payload)
        self.assertIn('response_seconds{quantile="0.99"} 0.0125', payload)

    def test_missing_percentile_is_not_zero(self):
        self.assertNotIn("response_seconds", frame(2, 0, None))

    def test_only_response_samples_in_time_order(self):
        with sqlite3.connect(":memory:") as db:
            db.executescript("""
                CREATE TABLE metric_family(id, name);
                CREATE TABLE metric_instance(id, family_id);
                CREATE TABLE sample_value(instance_id, timestamp_ms, interval_ms, count, p50, p95, p99, p999);
                INSERT INTO metric_family VALUES(1, 'cycles_responsetime'),(2, 'cycles_waittime');
                INSERT INTO metric_instance VALUES(3,1),(4,2);
                INSERT INTO sample_value VALUES(3,2000,1000,3,4,5,6,7),(4,1000,1000,3,8,9,10,11),(3,1000,1000,1,1,2,3,4);
            """)
            rows = list(samples(db))
            self.assertEqual([s["p99_ns"] for s in rows], [3, 6])


class LoadReviewTests(unittest.TestCase):
    def test_each_interval_only_counts_new_cycles_and_excludes_setup(self):
        import json
        from pathlib import Path
        import tempfile
        from review_load import report

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            case = root / "r0-keyvalue"
            data = case / "sessions/latest"
            data.mkdir(parents=True)
            config = dict(
                local=True,
                cases=["keyvalue"],
                reps=1,
                concurrency=4,
                rf=1,
                rows=20,
                seconds=5,
            )
            (root / "run.json").write_text(json.dumps(config))
            outcome = dict(
                name="keyvalue",
                rep=0,
                ok=True,
                errors=0,
                phases=[
                    dict(phase="rampup", duration_s=1),
                    dict(phase="main", duration_s=6),
                ],
            )
            (case / "outcome.json").write_text(json.dumps(outcome))
            with sqlite3.connect(data / "metrics.db") as db:
                db.executescript("""
                    CREATE TABLE metric_family(id,name);
                    CREATE TABLE metric_instance(id,family_id,spec);
                    CREATE TABLE sample_value(instance_id,timestamp_ms,interval_ms,count,p50,p95,p99,p999);
                    INSERT INTO metric_family VALUES (1,'cycles_responsetime');
                    INSERT INTO metric_instance VALUES (2,1,'phase="main"'), (3,1,'phase="rampup"');
                    INSERT INTO sample_value VALUES (3,1000,1000,999,1,1,999,1),
                        (2,4000,3000,10,1,1,8,1),(2,7000,3000,30,1,1,5,1);
                """)
            dest = root / "review"
            self.assertTrue(report(root, dest))
            stats = json.loads((dest / "summary.json").read_text())["results"][0]
            self.assertEqual(stats["cycles"], 30)
            self.assertEqual(stats["rate"], 5)
            self.assertEqual(stats["worst_window_ms"][2], 8e-6)
            lines = (dest / "intervals.jsonl").read_text().splitlines()
            self.assertEqual(
                [json.loads(line)["cycles"] for line in lines], [999, 10, 20]
            )
            outcome["ok"] = False
            (case / "outcome.json").write_text(json.dumps(outcome))
            self.assertFalse(report(root, dest))
            self.assertIsNone(
                json.loads((dest / "summary.json").read_text())["results"][0]["rate"]
            )

    def test_fixed_cycle_templates_have_no_unused_time_parameters(self):
        from load_test import fixed_workload
        from pathlib import Path
        import tempfile
        import yaml

        with tempfile.TemporaryDirectory() as tmp:
            for name in ("keyvalue", "pg_vector_knn", "benchrow_graph"):
                path = fixed_workload(name, Path(tmp), 100, None)
                spec = yaml.safe_load(path.read_text())
                self.assertEqual(set(spec["scenarios"]), {"default"})
                self.assertIn("range(0, 100)", spec["phases"]["main"]["bindings"])
                self.assertFalse({"main_ms", "main_chunk"} & spec["params"].keys())
