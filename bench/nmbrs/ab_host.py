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

"""Standalone read-only probe. Runs on each database host over stdin/SSH."""

import hashlib
import json
import math
import os
from pathlib import Path
import platform
import select
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import time

EVENTS = (
    "cycles",
    "instructions",
    "cache-references",
    "cache-misses",
    "L1-dcache-load-misses",
    "branch-misses",
    "context-switches",
    "cpu-migrations",
    "page-faults",
)


def parse_perf(text):
    result = {}
    for line in text.splitlines():
        fields = line.strip().split(";")
        if len(fields) < 5 or not fields[2]:
            continue
        try:
            count = float(fields[0])
            pct = float(fields[4].rstrip("%"))
            if not math.isfinite(count) or count < 0 or not 90 <= pct <= 100:
                count = None
        except ValueError:
            count, pct = None, None
        name, _, scope = fields[2].strip().partition(":")
        if name in ("cycles", "instructions") and not count:
            count = None
        result[name] = dict(count=count, running_pct=pct, scope=scope or "default")
    return result


def read(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return ""


def features(flags):
    aliases = dict(
        vnni={"avx512_vnni", "avx_vnni", "avxvnni", "avx512vnni", "avx_vnni_int8"},
        dotprod={"asimddp", "dotprod"},
        lse={"atomics", "lse"},
        cmpxchg16b={"cx16", "cmpxchg16b"},
        avx2={"avx2"},
        neon={"asimd", "neon"},
        rdrand={"rdrand"},
        rdseed={"rdseed"},
        rndr={"rng", "rndr"},
    )
    return {name: bool(flags & candidates) for name, candidates in aliases.items()}


def hardware():
    flags = set()
    cpu = {}
    for line in read("/proc/cpuinfo").splitlines():
        key, _, value = line.partition(":")
        if key.strip() in ("flags", "Features"):
            flags.update(value.split())
        if key.strip() in ("model name", "CPU part", "microcode", "CPU implementer"):
            cpu[key.strip()] = value.strip()
    if sys.platform == "darwin":

        def sysctl(key):
            return subprocess.run(
                ["sysctl", "-n", key], capture_output=True, text=True
            ).stdout.strip()

        cpu["model"] = sysctl("machdep.cpu.brand_string")
        flags.update(sysctl("machdep.cpu.features").lower().split())
        for key in ("DotProd", "LSE", "AES", "SHA256", "RDM", "CRC32"):
            if sysctl("hw.optional.arm.FEAT_" + key) == "1":
                flags.add(key.lower())
    return dict(
        arch=platform.machine(),
        os=platform.system(),
        kernel=platform.release(),
        model=cpu,
        cores=os.cpu_count(),
        features=features(flags),
        accelerator_drivers=sorted(
            p.name
            for p in Path("/sys/bus/pci/drivers").glob("*")
            if p.name.startswith(("qat", "idxd")) and any(p.glob("????:??:*"))
        ),
        flags=sorted(flags),
        memory=read("/proc/meminfo").splitlines()[0]
        if Path("/proc/meminfo").exists()
        else None,
        cpu_quota=read("/sys/fs/cgroup/cpu.max"),
        memory_limit=read("/sys/fs/cgroup/memory.max"),
        perf=shutil.which("perf"),
        event_sources=sorted(
            p.name for p in Path("/sys/bus/event_source/devices").glob("*")
        )
        if sys.platform == "linux"
        else [],
        perf_paranoid=read("/proc/sys/kernel/perf_event_paranoid"),
        devices=sorted(
            str(p)
            for kind in ("dsa", "iax", "qat")
            for p in Path("/dev").glob(kind + "*")
        ),
        dsa_queues=sorted(
            str(p) for p in Path("/dev/dsa").glob("wq*") if os.access(p, os.W_OK)
        ),
    )


def metadata(path):
    # Current BTI CompressionInfo.db. Read the bounded header, never Data.db.
    with path.open("rb") as f:

        def take(n):
            data = f.read(n)
            if len(data) != n:
                raise ValueError("truncated compression metadata")
            return data

        def field():
            return take(int.from_bytes(take(2), "big"))

        codec = field().decode().split(".")[-1]
        options = int.from_bytes(take(4), "big")
        if options > 128:
            raise ValueError("invalid compression options")
        for _ in range(2 * options):
            field()
        chunk, limit, size, n = struct.unpack(">iiqi", take(20))
        if (
            chunk <= 0
            or limit < 0
            or size < 0
            or n != (size + chunk - 1) // chunk
            or os.fstat(f.fileno()).st_size != f.tell() + 8 * n
        ):
            raise ValueError("unexpected BTI compression layout")
        return codec, size


def inventory(root):
    if not root.is_dir():
        raise ValueError("missing data directory")
    return {
        data.relative_to(root)
        for data in root.rglob("*-Data.db")
        if not {"snapshots", "backups", "tmp"}.intersection(
            data.relative_to(root).parts
        )
    }


def storage(root, exclude=frozenset()):
    totals = {}
    for path in inventory(root) - exclude:
        data = root / path
        info = data.with_name(data.name[:-7] + "CompressionInfo.db")
        size = data.stat().st_size
        codec, raw = metadata(info) if info.exists() else ("uncompressed", size)
        group = totals.setdefault(codec, dict(stored=0, logical=0, files=0))
        group["stored"] += size
        group["logical"] += raw
        group["files"] += 1
    stored = sum(x["stored"] for x in totals.values())
    logical = sum(x["logical"] for x in totals.values())
    return dict(
        codecs=totals,
        stored=stored,
        logical=logical,
        ratio=logical / stored if stored else None,
    )


class Perf:
    def __init__(self, pid, events):
        self.out = tempfile.TemporaryFile()
        self.proc = None
        self.events = events
        self.reason = None
        if sys.platform != "linux" or not shutil.which("perf"):
            self.reason = "Linux perf unavailable"
            return
        r, self.w = os.pipe()
        self.ack, w = os.pipe()
        try:
            self.proc = subprocess.Popen(
                [
                    "perf",
                    "stat",
                    "-x",
                    ";",
                    "--no-big-num",
                    "-e",
                    ",".join(events),
                    "-p",
                    str(pid),
                    "--delay=-1",
                    "--control",
                    f"fd:{r},{w}",
                ],
                env=dict(os.environ, LC_ALL="C"),
                pass_fds=(r, w),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=self.out,
            )
        finally:
            os.close(r)
            os.close(w)

    def command(self, command):
        if self.proc and not self.reason:
            try:
                os.write(self.w, (command + "\n").encode())
                if not select.select([self.ack], [], [], 5)[0] or not os.read(
                    self.ack, 32
                ).startswith(b"ack"):
                    self.reason = "perf control failed"
            except OSError:
                self.reason = "perf unavailable or permission denied"

    def close(self):
        result = {}
        if self.proc:
            self.proc.send_signal(signal.SIGINT)
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
                self.reason = "perf timeout"
            os.close(self.w)
            os.close(self.ack)
            self.out.seek(0)
            text = self.out.read().decode(errors="replace")
            if not self.reason:
                result = parse_perf(text)
            if not result:
                self.reason = (self.reason or "no perf events") + ": " + text[:300]
        self.out.close()
        return {
            e: result.get(e, dict(count=None, running_pct=None)) for e in self.events
        }


def process_sample(root):
    # Fields 14 and 15, excluding child CPU. Parse after the last ')' in comm.
    fields = read(root / "stat").rsplit(")", 1)[-1].split()
    ticks = int(fields[11]) + int(fields[12])
    io = dict(line.split(": ", 1) for line in read(root / "io").splitlines())
    return ticks, *(
        int(io[k]) if k in io else None for k in ("read_bytes", "write_bytes")
    )


def process_events(begin, end, hz):
    result = {}
    for name, start, stop in zip(
        ("cpu_us", "storage_read_B", "storage_write_B"), begin, end, strict=True
    ):
        value = None
        if start is not None and stop is not None and stop >= start:
            value = stop - start
            if name == "cpu_us":
                # Two tick-granularity clocks make short samples unreliable.
                value = value * 1_000_000 / hz if value >= 100 else None
        result[name] = dict(count=value, scope="process")
    return result


def probe():
    spec = json.loads(input())
    pid = int(spec["pid"])
    if pid <= 0:
        raise ValueError("invalid database pid")
    os.kill(pid, 0)
    exe = Path(f"/proc/{pid}/exe")
    hw = hardware()
    if sys.platform == "linux":
        with exe.open("rb") as f:
            digest = hashlib.file_digest(f, "sha256").hexdigest()
        if digest != spec["sha256"]:
            raise ValueError("running DB differs from manifest")
        process_id = read(f"/proc/{pid}/stat").rsplit(")", 1)[1].split()[19]
        hw["affinity"] = sorted(os.sched_getaffinity(pid))
    elif spec.get("ssh"):
        raise ValueError("remote measurement requires Linux")
    root = Path(spec["data_dir"])
    before = inventory(root)
    print(json.dumps(dict(hardware=hw, prior_files=len(before))), flush=True)
    if input() != "ready":
        raise ValueError("missing measurement handshake")
    perf = Perf(pid, spec.get("events", EVENTS))
    try:
        print("ready", flush=True)
        if input() != "start":
            raise ValueError("start required")
        counter_start = time.monotonic()
        perf.command("enable")
        proc_root = Path(f"/proc/{pid}")
        begin = process_sample(proc_root) if sys.platform == "linux" else None
        start = time.monotonic()
        print("started", flush=True)
        if input() != "stop":
            raise ValueError("stop required")
        elapsed = time.monotonic() - start
        end = process_sample(proc_root) if begin else None
        perf.command("disable")
        counter_window = time.monotonic() - counter_start
    finally:
        events = perf.close()
    if begin:
        events.update(process_events(begin, end, os.sysconf("SC_CLK_TCK")))
    os.kill(pid, 0)
    if (
        sys.platform == "linux"
        and process_id != read(f"/proc/{pid}/stat").rsplit(")", 1)[1].split()[19]
    ):
        raise ValueError("database process changed during measurement")
    print(
        json.dumps(
            dict(
                events=events,
                reason=perf.reason,
                window_s=counter_window,
                process_window_s=elapsed,
                after=storage(root, before),
            )
        ),
        flush=True,
    )


if __name__ == "__main__":
    probe()
