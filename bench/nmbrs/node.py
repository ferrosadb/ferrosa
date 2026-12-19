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

"""Isolated node and workload helpers adapted from lab-nb d9340db23."""

from __future__ import annotations
import json
import os
import re
import secrets
import signal
import socket
import sqlite3
import subprocess
import time
import urllib.request
from pathlib import Path

PORTS = {
    "cql": 29042,
    "pg": 25432,
    "web": 29090,
    "internode": 27000,
    "graph": 27474,
    "bolt": 27687,
    "sparql": 28080,
    "flight": 28815,
}
RUN_TIMEOUT_S = 900
ADMIN_USER = "ferrosa_admin"  # ferrosa-schema SEED_ADMIN_USER


class HarnessError(Exception):
    """The smoke itself could not run (not a ferrosa result)."""


class Interrupted(Exception):
    pass


def _raise_interrupt(signum, _frame):
    raise Interrupted(f"signal {signum}")


def log(msg: str) -> None:
    print(f"[local-smoke {time.strftime('%H:%M:%S')}] {msg}", flush=True)


# --- processes --------------------------------------------------------------


def port_free(port: int) -> bool:
    with socket.socket() as s:
        try:
            # SO_REUSEADDR, as the server's own listener sets it, so a
            # TIME_WAIT left by a previous run does not read as "in use".
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind(("127.0.0.1", port))
            return True
        except OSError:
            return False


def cluster_offset(requested: int | None, preferred: int, count: int) -> int:
    """Check every future listener before the first node opens outbound sockets."""
    if requested is not None:
        return requested
    # Linux defaults to ephemeral ports 32768 and up. Keep the whole
    # cluster below that boundary, including the last node's highest port.
    last = 32768 - max(PORTS.values()) - count
    for offset in range(preferred, last + 1, count):
        if all(
            port_free(base + offset + i)
            for base in PORTS.values()
            for i in range(count)
        ):
            return offset
    raise HarnessError(f"no free listener range below 32768 for {count} nodes")


def render_config(root: Path, auth: bool | None, endpoints_in_toml: bool = True) -> str:
    """The node's TOML: private binds, auth as given (None: no
    `auth_enabled` line, so the environment decides)."""
    auth_line = [] if auth is None else [f"auth_enabled = {str(auth).lower()}"]
    return "\n".join(
        [
            "[cql]",
            f'bind = "127.0.0.1:{PORTS["cql"]}"',
            *auth_line,
            "",
            "[internode]",
            f'bind = "127.0.0.1:{PORTS["internode"]}"',
            'cluster_name = "nmbrs-local-smoke"',
            "",
            "[storage]",
            f'data_dir = "{root / "data"}"',
            "",
            *(
                ["[graph]", "enabled = true", "", "[sparql]", "enabled = true", ""]
                if endpoints_in_toml
                else []
            ),
            "[postgres]",
            f'bind = "127.0.0.1:{PORTS["pg"]}"',
            "",
            "[flight]",
            f'bind = "127.0.0.1:{PORTS["flight"]}"',
            "",
            "[web]",
            f'bind = "127.0.0.1:{PORTS["web"]}"',
            "",
        ]
    )


class Node:
    """One ferrosa child process; this object is the only handle to it."""

    def __init__(
        self,
        binary: Path,
        root: Path,
        admin_password: str | None = None,
        extra_env: dict[str, str] | None = None,
        toml_auth: bool | None | str = "default",
        endpoints_in_toml: bool = True,
    ):
        """`admin_password` set: auth on, the seeded admin gets it (passed
        to the child by environment only). None: auth off. `extra_env` is
        added to the child's environment; `toml_auth` overrides the TOML
        `auth_enabled` line (None leaves it out)."""
        self.binary, self.root, self.admin_password = binary, root, admin_password
        self.extra_env = extra_env or {}
        # False: no [graph]/[sparql] `enabled` lines, so the environment
        # decides (a TOML value wins over the environment).
        self.endpoints_in_toml = endpoints_in_toml
        self.toml_auth = (
            (admin_password is not None) if toml_auth == "default" else toml_auth
        )
        self.proc: subprocess.Popen | None = None

    def start(self, expect_exit: bool = False) -> int | None:
        """Start the node and wait for /readyz. With `expect_exit`, wait
        instead for the process to exit (a refused startup) and return its
        exit code, or None if it came up (it is then running)."""
        busy = [f"{k}={p}" for k, p in PORTS.items() if not port_free(p)]
        if busy:
            raise HarnessError(f"ports in use, refusing to start: {busy}")
        for d in ("data", "store", "log"):
            (self.root / d).mkdir(parents=True, exist_ok=True)
        config = self.root / "ferrosa.toml"
        config.write_text(
            render_config(self.root, self.toml_auth, self.endpoints_in_toml)
        )
        # Only these variables reach the node: nothing from the caller's
        # environment (a stray FERROSA_* there would change what is tested).
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(self.root),
            "RUST_LOG": "info",
            "FERROSA_CONFIG": str(config),
            "FERROSA_LOCAL_STORE_PATH": str(self.root / "store"),
            "FERROSA_GRAPH_ENABLED": "true",
            "FERROSA_GRAPH_BIND": f"127.0.0.1:{PORTS['graph']}",
            "FERROSA_BOLT_PORT": str(PORTS["bolt"]),
            "FERROSA_SPARQL_ENABLED": "true",
            "FERROSA_SPARQL_BIND": f"127.0.0.1:{PORTS['sparql']}",
        }
        if self.admin_password is not None:
            env["FERROSA_SEED_ADMIN_PASSWORD"] = self.admin_password
        env.update(self.extra_env)
        out = (self.root / "ferrosa.out").open("a")
        self.proc = subprocess.Popen(
            [str(self.binary)],
            env=env,
            cwd=self.root,
            stdout=out,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
        log(f"ferrosa pid {self.proc.pid} ({self.binary})")
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                if expect_exit:
                    log(f"ferrosa exited with {self.proc.returncode} (expected)")
                    return self.proc.returncode
                raise HarnessError(
                    f"ferrosa exited with {self.proc.returncode}; see {self.root}/ferrosa.out"
                )
            try:
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{PORTS['web']}/readyz", timeout=2
                ) as r:
                    if json.loads(r.read()).get("ready") is True:
                        log("ferrosa ready")
                        return None
            except (OSError, ValueError):
                pass
            time.sleep(0.5)
        raise HarnessError("ferrosa did not report ready within 120 s")

    def stop(self) -> None:
        if self.proc is None or self.proc.poll() is not None:
            return
        self.proc.send_signal(signal.SIGTERM)
        try:
            self.proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            log(f"ferrosa pid {self.proc.pid} ignored SIGTERM for 60 s; killing it")
            self.proc.kill()
            self.proc.wait(timeout=30)
        log(f"ferrosa stopped (exit {self.proc.returncode})")


def nmbrs(binary: Path, cwd: Path, args: list[str]) -> dict:
    """One `nmbrs run`; its phase outcomes and errors from the session db."""
    cwd.mkdir(parents=True, exist_ok=True)
    started = time.time()
    with (cwd / "nmbrs.log").open("a") as out:
        out.write(f"\n$ nmbrs run {' '.join(args)}\n")
        out.flush()
        try:
            p = subprocess.run(
                [str(binary), "run", *args],
                cwd=cwd,
                capture_output=True,
                text=True,
                stdin=subprocess.DEVNULL,
                timeout=RUN_TIMEOUT_S,
            )
            exit_code, text = p.returncode, p.stdout + p.stderr
        except subprocess.TimeoutExpired as e:
            exit_code = "timeout"
            text = (
                (e.stdout or b"").decode(errors="replace")
                if isinstance(e.stdout, bytes)
                else (e.stdout or "")
            )
        out.write(text)
    db = cwd / "sessions" / "latest" / "metrics.db"
    phases, errors = [], []
    if db.exists():
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        try:
            ex = con.execute(
                "SELECT session, max(exec_id) FROM phase_outcomes "
                "WHERE started_at_nanos >= ? GROUP BY session ORDER BY max(started_at_nanos) DESC LIMIT 1",
                (int((started - 1) * 1e9),),
            ).fetchone()
            if ex:
                phases = [
                    dict(zip(("phase", "status", "reason", "duration_s"), r))
                    for r in con.execute(
                        "SELECT phase_name, status, reason_class, duration_secs FROM phase_outcomes "
                        "WHERE session=? AND exec_id=? ORDER BY started_at_nanos",
                        ex,
                    )
                ]
                errors = [
                    dict(zip(("phase", "op", "class", "message", "cycle"), r))
                    for r in con.execute(
                        "SELECT phase_name, op_name, class, message, cycle FROM phase_errors "
                        "WHERE session=? AND exec_id=? ORDER BY seq",
                        ex,
                    )
                ]
        finally:
            con.close()
    return {
        "args": [a for a in args if not a.startswith("password")],
        "exit": exit_code,
        "phases": phases,
        "errors": errors,
        "log_errors": log_errors(text),
    }


GENERIC = ("stopped by error handler",)


def log_errors(text: str) -> list[str]:
    """`error:` lines nmbrs printed (a refusal at prepare time reaches only
    the console, not phase_errors), each with its indented continuation."""
    found: list[str] = []
    for line in text.splitlines():
        body = line.split("│", 1)[1].strip() if "│" in line else line.strip()
        if body.startswith("error:"):
            found.append(body[len("error:") :].strip())
        elif found and line.startswith("  ") and "│" not in line:
            found[-1] += " " + line.strip()
    return found


def make_password_file(path: Path) -> Path:
    """A fresh random password in a new 0600 file (never printed)."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(secrets.token_urlsafe(24))
    return path


RECORD_LINE = '  record_file: ""\n'


def with_record_file(wl_file: Path, record: Path, dest: Path) -> Path:
    """A copy of the workload whose `record_file` param names `record`.
    nmbrs does not carry a command-line `record_file=` into the ops of a
    phased workload (they keep the workload default), so the path is
    written into the copy instead."""
    text = wl_file.read_text()
    if text.count(RECORD_LINE) != 1:
        raise HarnessError(
            f'{wl_file} must declare exactly one `record_file: ""` param line'
        )
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(
        text.replace(RECORD_LINE, f"  record_file: {json.dumps(str(record))}\n")
    )
    return dest


def phases_of(wl_file: Path) -> list[str]:
    """The default scenario's phases, in order."""
    import yaml

    doc = yaml.safe_load(wl_file.read_text())
    phases = doc.get("scenarios", {}).get("default")
    if not phases or not all(isinstance(p, str) for p in phases):
        raise HarnessError(
            f"{wl_file}: the default scenario must be a plain list of phase names"
        )
    return phases


MAP_OP_RE = re.compile(
    r"adapter\.map_op failed for '([^']+)': (.*?)(?: \[!!\]|$)", re.S
)
MAX_PREPARE_REFUSALS = 40


def drop_op(text: str, op: str) -> str:
    """The workload text without op `op` (an op key at six spaces of
    indentation and its more-indented body)."""
    lines, out, skipping, found = text.split("\n"), [], False, False
    for line in lines:
        if line == f"      {op}:":
            skipping, found = True, True
            continue
        if skipping and (not line.strip() or line.startswith("        ")):
            continue
        skipping = False
        out.append(line)
    if not found:
        raise HarnessError(f"cannot find op {op} to drop from the workload copy")
    return "\n".join(out)


def run_phases(a, cwd: Path, wl: Path, args: list[str], record: Path) -> dict:
    """The default scenario one phase per nmbrs run. Server state carries
    over from phase to phase as in one run.

    An op the server refuses to prepare never executes, so it leaves no
    record, and nmbrs stops the whole phase before any op runs. Each such
    refusal is written to the record file as that op's error answer
    (scope "prepare") and the phase is run again without it, so one
    refused statement costs one op, not a phase."""
    text = wl.read_text()
    phases = phases_of(wl)
    if text.count("\nscenarios:\n") != 1:
        raise HarnessError(f"{wl}: expected one top-level `scenarios:` block")
    extra = "".join(f"  only__{p}:\n    - {p}\n" for p in phases)
    text = text.replace("\nscenarios:\n", "\nscenarios:\n" + extra, 1)
    exits, errors, refused = [], [], []
    for phase in phases:
        for attempt in range(MAX_PREPARE_REFUSALS):
            wl.write_text(text)
            # A distinct session name per run: two runs of one phase inside
            # the same second would otherwise share a session directory,
            # and nmbrs refuses one that already holds artifacts.
            run = nmbrs(
                a.nmbrs_bin,
                cwd,
                [
                    "--session-name",
                    f"only__{phase}__{attempt}",
                    f"workload={wl}",
                    f"scenario=only__{phase}",
                    *args,
                ],
            )
            hits = [m for e in run["log_errors"] for m in MAP_OP_RE.finditer(e)]
            if a.report and not hits:
                a.report.phase(cwd.name, phase, attempt, cwd, record)
            if not hits:
                exits.append(run["exit"])
                errors += run["log_errors"]
                break
            op, msg = hits[0].group(1), " ".join(hits[0].group(2).split())
            refused.append(op)
            with record.open("a") as f:
                f.write(
                    json.dumps(
                        {
                            "op": op,
                            "cycle": 0,
                            "status": "error",
                            "scope": "prepare",
                            "error_name": "PrepareRefused",
                            "message": msg[:2000],
                            "fields": {},
                        }
                    )
                    + "\n"
                )
            if a.report:
                a.report.phase(cwd.name, phase, attempt, cwd, record)
            text = drop_op(text, op)
        else:
            raise HarnessError(
                f"phase {phase}: more than {MAX_PREPARE_REFUSALS} prepare refusals"
            )
    return {"exit": exits, "log_errors": errors[:20], "prepare_refused": refused}
