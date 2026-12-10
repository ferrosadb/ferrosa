#!/usr/bin/env python3
"""Extract one Ferrosa crate to Lean and report what stands between it and elaboration.

Closing gaps by hand does not scale past a couple of crates: the interesting numbers --
translation errors, elaboration errors, and axioms -- are spread across three tools that
each print them differently, and the counts drift whenever charon or aeneas is bumped.
This turns that into one record per crate, written to specs/lean/gaps/<crate>.json, plus a
markdown summary that a scheduler can diff to see gaps appearing or closing.

Usage:  scripts/lean_gap_report.py ferrosa-sstable [--prefix ferrosa_sstable::]
        (run from the repo root; all paths overridable by environment variables)

Environment:
  CHARON      charon binary            (default ~/src/aeneas/charon/bin/charon)
  AENEAS      aeneas binary            (default ~/src/aeneas/src/_build/default/main.exe)
  LEAN_PKG    Aeneas Lean library      (default ~/.local/aeneas/backends/lean)
  CARGO_TARGET_DIR                     (default ~/.local/share/cargo-target)
  LEAN_GAP_LOCK                        extraction lock file
                                       (default ~/.cache/ferrosa-lean-extract/lean-gap-report.lock)
  LEAN_GAP_LOCK_TIMEOUT                seconds to wait for that lock; 0 waits forever (default)
  LEAN_GAP_MEM_MAX                     memory ceiling for one extraction (default: 60% of RAM);
                                       0/none/off runs each child unbounded
  LEAN_GAP_MEM_SWAP_MAX                swap ceiling beside it (default 1G)

Two separate ceilings, because they stop two different ways of taking the host down:

* The lock stops concurrent extractions. Charon and Aeneas' Lean backend are the two things that
  exhaust this machine, and three concurrent `aeneas -backend lean` runs took a 30 GB host to a
  global OOM that killed an unrelated CI rustc.
* The memory ceiling stops one extraction from doing it alone. Every child this script starts --
  charon, aeneas, the elaborator -- runs inside its own user cgroup scope with `MemoryMax`, so a
  runaway is killed inside that scope and recorded as `oom`. This process stays outside the scope
  and therefore survives to write the record; a launcher that bounds itself (a systemd unit with
  its own limits) is then a belt on top of braces rather than the only thing standing between the
  scan and the session.

  Where no scope can be created -- a GitHub runner has no delegated cgroup tree -- the ceilings are
  only requests, the child runs unbounded, and the host's own limit is what kills it. That kill is
  recorded as `killed`, naming the requested ceiling and saying it was never applied, because a
  record that calls it "the 9G ceiling" sends the reader to a knob nobody connected.

Exit status is 0 when the crate extracts and elaborates, 1 otherwise: this is meant to run
in CI where the exit code is the signal and the JSON is the diagnosis.
"""
from __future__ import annotations

import argparse
import contextlib
import fcntl
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lean_gap_boundary as boundary  # noqa: E402  (a sibling script, not an installed package)
import lean_gap_tracing_shim as shim  # noqa: E402  (a sibling script, not an installed package)

REPO = Path(__file__).resolve().parent.parent
CHARON = os.environ.get("CHARON", str(Path.home() / "src/aeneas/charon/bin/charon"))
AENEAS = os.environ.get("AENEAS", str(Path.home() / "src/aeneas/src/_build/default/main.exe"))
LEAN_PKG = os.environ.get("LEAN_PKG", str(Path.home() / ".local/aeneas/backends/lean"))
GAPS = REPO / "specs/lean/gaps"
# Generated items each crate carries, excluded from extraction (see exclusions()).
EXCLUDES = Path(os.environ.get("LEAN_GAP_EXCLUDES", str(REPO / "specs/lean/excludes.txt")))

# aeneas reports each item it could not translate ("Dynamic trait types are not supported yet",
# "Could not find: type name: X", ...) on a line starting `[Error]`, coloured with ANSI escapes.
RE_ANSI = re.compile(r"\x1b\[[0-9;]*m")
RE_TRANSLATION = re.compile(r"^\[Error\s*\]\s*(.*)$")
RE_ERRORS_TOTAL = re.compile(r"Generated the partial file \(because of (\d+) errors, including (\d+) unique")
# The `(lean.kind)` tag is optional: Lean prints some errors untagged (an invalid `mutual`
# block, for one). Requiring it dropped those errors from every count.
RE_LEAN_ERROR = re.compile(r"^(.*?):(\d+):(\d+): error(?:\(([^)]+)\))?: (.*)$")
RE_ANY_LEAN_ERROR = re.compile(r"^\S.*?: error(?:\([^)]*\))?: ")
UNTAGGED = "lean.untagged"
# Lean stops at 100 errors unless told otherwise. Ruling 4 (Ben, 2026-12-08): measure uncapped,
# and treat output that still says the cap was hit as a failed measurement, not a count.
RE_ERROR_CAP = re.compile(r"maximum number of errors \(\d+; from option `maxErrors`\) reached")


def aeneas_command(llbc_path: Path, dest: Path) -> list[str]:
    """`-filter-trait-methods`: an impl of a standard trait whose Lean model lacks some of its
    methods (`Iterator` models `next`, `step_by`, `enumerate`, `take`) keeps only the modelled
    ones as fields. Without it each extra method is a field that cannot exist, one Lean error
    apiece. The method bodies are still extracted as definitions of their own and elaborated;
    a trait with no model keeps every method."""
    return [AENEAS, "-backend", "lean", "-filter-trait-methods", "-dest", str(dest),
            str(llbc_path)]


def lean_command(lean_file: Path) -> list[str]:
    """The elaboration command: uncapped, so every error in the file is reported."""
    return ["lake", "env", "lean", "-DmaxErrors=0", str(lean_file.resolve())]


# Charon drives its own nightly miri sysroot, so it must not share a target directory with
# ordinary cargo builds: stale artifacts from another toolchain make rustc fail with
# "found possibly newer version of crate `core`".
CHARON_TARGET = Path(os.environ.get("CHARON_TARGET_DIR",
                                    Path.home() / ".cache/ferrosa-lean-extract/target"))

_SCOPE_OK: bool | None = None
_WARNED_UNBOUNDED = False


def mem_cap() -> str | None:
    """The memory ceiling for one child process, as a systemd size string, or None.

    A single whole-crate charon run has reached 24.4 GB resident on this suite. Sixty percent of
    RAM leaves the desktop, the local cluster and the MCP server a working set instead of trading
    them for an extraction that was going to time out anyway. The cap is per child rather than on
    this process, so an over-cap charon dies alone and the parent records why.
    """
    raw = os.environ.get("LEAN_GAP_MEM_MAX")
    if raw is not None:
        return None if raw.strip().lower() in ("", "0", "none", "off") else raw.strip()
    try:
        total_kb = next(int(line.split()[1]) for line in
                        Path("/proc/meminfo").read_text().splitlines()
                        if line.startswith("MemTotal:"))
    except (OSError, StopIteration, ValueError):
        return None
    return f"{max(total_kb * 6 // 10 // (1024 * 1024), 1)}G"


def mem_swap_cap() -> str:
    return os.environ.get("LEAN_GAP_MEM_SWAP_MAX", "1G")


def ceiling_in_force() -> str | None:
    """The ceiling a child actually runs under, or None when none could be applied.

    `mem_cap()` is a *request*. `bounded()` can only honour it inside a user cgroup scope, and
    a GitHub runner has no delegated cgroup tree, so there it runs children unbounded. Reading
    the requested size back as if it had been enforced records a kill under a constraint that
    did not exist.
    """
    cap = mem_cap()
    return cap if cap and scope_available() else None



def scope_available() -> bool:
    """Whether a child can be put in a memory-limited user scope on this host.

    Probed rather than assumed, once per process: `systemd-run --user` needs a user manager and a
    delegated cgroup tree, which CI containers do not have. Guessing either way loses a measurement
    -- too optimistic loses the run, too pessimistic loses the ceiling.
    """
    global _SCOPE_OK
    if _SCOPE_OK is None:
        cap = mem_cap()
        try:
            _SCOPE_OK = subprocess.run(
                ["systemd-run", "--user", "--scope", "--quiet",
                 "-p", f"MemoryMax={cap or '1G'}", "--", "true"],
                capture_output=True, timeout=30).returncode == 0
        except (OSError, subprocess.TimeoutExpired):
            _SCOPE_OK = False
    return _SCOPE_OK


def killed_by_cap(returncode: int, cap: str | None) -> bool:
    """Whether a child was killed for exceeding the ceiling rather than failing on its own.

    `bounded()` sets OOMPolicy=kill, so an over-cap scope SIGKILLs its whole tree and the direct
    child here is the killed `systemd-run`; no error text survives. Without that policy only the
    largest process dies, and a parent that outlives it (charon over its rustc driver, lake over
    lean) exits with its own error code, which reads as a translator failure. 137 is the only signal left, and it only means this
    when a ceiling was actually in force.
    """
    return bool(cap) and returncode in (137, -9)


def death_stage(what: str, returncode: int, applied: str | None,
                configured: str | None) -> tuple[str | None, str | None]:
    """`(stage, reason)` when a child died of memory, else `(None, None)`.

    `applied` is the ceiling the child actually ran under and `configured` is what the
    environment asked for. They differ on a host with no delegated cgroup, which is every CI
    runner: there `bounded()` leaves the command alone and the kernel's own limit is what kills
    it. Recording that as "killed at the 9G memory ceiling" sends the reader to a knob that was
    never connected, so the two cases get different stages and different sentences. Neither is a
    measurement, so neither may conclude a crate.
    """
    if killed_by_cap(returncode, applied):
        return "oom", f"{what} killed at the {applied} memory ceiling"
    if returncode in (137, -9) and configured:
        return "killed", (f"{what} killed by signal {abs(returncode)}: no cgroup ceiling was in "
                          f"force (LEAN_GAP_MEM_MAX={configured} was requested, not applied), so "
                          f"the host's own memory limit killed it")
    return None, None



def bounded(cmd: list[str]) -> list[str]:
    """Wrap a child in a memory-limited scope when one can be created."""
    cap = mem_cap()
    if not cap:
        return cmd
    if not scope_available():
        global _WARNED_UNBOUNDED
        if not _WARNED_UNBOUNDED:
            print(f"lean_gap_report: no user cgroup scope available, running children unbounded "
                  f"(the {cap} ceiling is not in force; set LEAN_GAP_MEM_MAX=0 to silence)",
                  file=sys.stderr, flush=True)
            _WARNED_UNBOUNDED = True
        return cmd
    # OOMPolicy=kill: the kernel's cgroup OOM killer takes one process, the largest. For charon
    # that is the rustc driver two levels down. Under a scope's default policy (`stop`) the
    # survivors then get SIGTERM, or exit on their own first, so the direct child ends in 143 or
    # its own error code -- "no .llbc produced", recorded as a charon failure, which concludes the
    # crate and skips the module sweep an `oom` gets. ferrosa-storage was misread that way on
    # 2026-12-07. With kill, systemd SIGKILLs the whole scope on the first OOM kill, so the direct
    # child ends in 137 and `killed_by_cap` attributes it.
    return ["systemd-run", "--user", "--scope", "--quiet",
            "-p", f"MemoryMax={cap}",
            "-p", f"MemorySwapMax={mem_swap_cap()}",
            "-p", "OOMPolicy=kill",
            "--", *cmd]


def lock_path() -> Path:
    return Path(os.environ.get("LEAN_GAP_LOCK",
                               Path.home() / ".cache/ferrosa-lean-extract/lean-gap-report.lock"))


@contextlib.contextmanager
def single_extraction():
    """Hold the machine-wide extraction lock for one crate.

    Charon and Aeneas' Lean backend are the two things that exhaust this host: charon reached
    21.5 GB and 24.4 GB of resident memory on ferrosa-common, and on 2026-10-30 three concurrent
    `aeneas main.exe -backend lean` runs took a 30 GB machine to a global OOM that killed an
    unrelated CI rustc. So one crate extracts at a time.

    The lock is machine-wide rather than per checkout or per worktree, because the contended
    resource is host memory, not a directory. It is flock, so the kernel drops it when the
    holder dies -- a killed charon leaves no stale lock to clear by hand.
    """
    path = lock_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    timeout = float(os.environ.get("LEAN_GAP_LOCK_TIMEOUT") or 0)
    with open(path, "a+", encoding="utf-8") as fh:
        started = time.monotonic()
        announced = False
        while True:
            try:
                fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                waited = time.monotonic() - started
                # A timeout here loses a measurement, so it must fail loudly rather than
                # record the crate as unmeasured-but-fine.
                if timeout and waited >= timeout:
                    raise SystemExit(
                        # "gave up waiting for the extraction lock" is the sentinel the batch
                        # drivers (lean_gap_sweep.sh, lean_gap_sample.sh, lean_gap_inventory.py)
                        # match to report `locked` instead of a phantom measurement.
                        f"lean_gap_report: gave up waiting for the extraction lock after "
                        f"{waited:.0f}s at {path} (held by pid {read_holder(fh) or '?'}); "
                        f"LEAN_GAP_LOCK_TIMEOUT={timeout:g}")
                if not announced:
                    print(f"lean_gap_report: waiting for the extraction lock at {path} "
                          f"(pid {read_holder(fh) or '?'})", file=sys.stderr, flush=True)
                    announced = True
                time.sleep(0.5)
        try:
            fh.seek(0)
            fh.truncate()
            fh.write(f"{os.getpid()}\n")
            fh.flush()
            if announced:
                print(f"lean_gap_report: acquired the extraction lock after "
                      f"{time.monotonic() - started:.0f}s", file=sys.stderr, flush=True)
            yield
        finally:
            fh.seek(0)
            fh.truncate()
            fh.flush()
            fcntl.flock(fh, fcntl.LOCK_UN)


def read_holder(fh) -> str:
    """The pid the current holder wrote, for the waiting message; empty if unreadable."""
    try:
        fh.seek(0)
        return fh.read().strip()
    except OSError:
        return ""


def run(cmd: list[str], cwd: Path | None = None, timeout: int = 3600,
        env: dict | None = None) -> subprocess.CompletedProcess:
    full_env = {**os.environ, **(env or {})}
    return subprocess.run(bounded(cmd), cwd=cwd, capture_output=True, text=True,
                          timeout=timeout, env=full_env)


_CRATE_DIRS: dict[str, Path] | None = None


def crate_dir_for(crate: str) -> Path | None:
    """Resolve a package to its directory through cargo metadata.

    Guessing `REPO/<crate>` misses members that live in a nested directory, which reports as a
    harness fault ("no crate directory") rather than as anything about the crate.
    """
    global _CRATE_DIRS
    if _CRATE_DIRS is None:
        proc = run(["cargo", "metadata", "--no-deps", "--format-version", "1"], cwd=REPO)
        if proc.returncode != 0:
            raise RuntimeError(f"cargo metadata failed (exit {proc.returncode}): "
                               f"{proc.stderr.strip()[-400:]}")
        meta = json.loads(proc.stdout)
        _CRATE_DIRS = {p["name"]: Path(p["manifest_path"]).parent for p in meta["packages"]}
    found = _CRATE_DIRS.get(crate)
    if found is not None and found.is_dir():
        return found
    for candidate in (REPO / "crates" / crate, REPO / crate):
        if candidate.is_dir():
            return candidate
    return None


def exclusions(crate: str, path: Path | None = None) -> list[str]:
    """Generated items this crate carries, as charon name patterns.

    aeneas on `ferrosa_net.llbc` emitted 13,295 internal errors in five minutes, 11,147 of them
    from `envelope_capnp` -- 31k lines that a build script writes into OUT_DIR and the crate
    `include!`s. Schema output is not product code, and translating it is what pushed the run past
    22 GiB. The list lives beside the records rather than on one invocation's command line,
    because it is a fact about the crate's build that the next sweep must also know.
    """
    path = path or EXCLUDES
    try:
        text = path.read_text()
    except FileNotFoundError:
        return []
    found = []
    for lineno, raw in enumerate(text.splitlines(), 1):
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        parts = line.split()
        if len(parts) != 2:
            # Fail loud: a typo'd exclusion silently translates the generated code again, which is
            # exactly the 22 GiB run this file exists to prevent.
            raise SystemExit(f"{path}:{lineno}: expected '<crate> <charon name pattern>', "
                             f"got {raw.strip()!r}")
        owner, pattern = parts
        if owner == crate:
            found.append(pattern)
    return found


CHARON_LOG_LIMIT = 4000
# Lines that say why charon failed. They come before the rustc command line charon prints
# on failure, and that one line can be longer than the whole limit.
CHARON_REASON = re.compile(r"error|failed to parse|panicked", re.IGNORECASE)


def charon_log(stdout: str, stderr: str) -> str:
    """What a failed charon run's record keeps: the lines naming the failure, then the tail.

    The last CHARON_LOG_LIMIT characters alone are usually the rustc command line, which
    names no reason at all.
    """
    full = "\n".join(part for part in (stdout.rstrip("\n"), stderr) if part)
    if len(full) <= CHARON_LOG_LIMIT:
        return full
    reasons = "\n".join(line[:500] for line in full.splitlines() if CHARON_REASON.search(line))
    reasons = reasons[:CHARON_LOG_LIMIT // 2]
    tail_room = CHARON_LOG_LIMIT - len(reasons) - len("\n...\n")
    return f"{reasons}\n...\n{full[-tail_room:]}"


def check_start_from(prefix: str) -> None:
    """Reject a `--start-from` pattern charon cannot parse, before running it.

    charon only warns about an unparsable pattern and then fails to compile, which the record
    would report as a charon failure with no reason. A Rust path separates with `::`.
    """
    if re.search(r"(?<!:):(?!:)", prefix):
        raise ValueError(f"--prefix {prefix!r} is not a Rust path; write "
                         f"{re.sub(r'(?<!:):(?!:)', '::', prefix)!r}")


def charon_cmd(crate: str, prefix: str, exclude: list[str]) -> list[str]:
    cmd = [CHARON, "cargo", "--preset=aeneas", "--start-from", prefix]
    for pattern in exclude:
        cmd += ["--exclude", pattern]
    return cmd + ["--", "--lib"]


def extract(crate: str, prefix: str, work: Path) -> dict:
    """charon -> .llbc -> aeneas -> .lean, inside a scratch copy of the crate's own tree."""
    crate_dir = crate_dir_for(crate)
    if crate_dir is None:
        return {"stage": "locate", "error": f"no crate directory for {crate}"}
    # Asked once, before any child runs: whether a ceiling can be applied is a property of this
    # host, and a kill has to be attributed to the ceiling that was in force, not to the one that
    # was requested.
    applied, configured = ceiling_in_force(), mem_cap()

    lock = REPO / "Cargo.lock"
    try:
        tracing = shim.locked_tracing_version(lock.read_text())
        real = shim.real_tracing_dir(tracing, work)
        if real is None:
            fetched = run(shim.fetch_cmd(), cwd=REPO)
            if fetched.returncode != 0:
                return {"stage": "tracing-shim", "error": "cargo fetch failed",
                        "log": charon_log(fetched.stdout or "", fetched.stderr or "")}
            real = shim.real_tracing_dir(tracing, work)
        if real is None:
            raise shim.ShimError(f"tracing shim: cargo fetch left no source for tracing {tracing}")
        real = shim.safe_path(real)
        shim_dir = shim.safe_path(shim.write_shim(work / "tracing-shim", tracing, real))
    except shim.ShimError as err:
        return {"stage": "tracing-shim", "error": str(err)}

    CHARON_TARGET.mkdir(parents=True, exist_ok=True)
    started = time.time()
    # The shim is patched in for this one charon run and the lock put back after it, however
    # the run ends. See scripts/lean_gap_tracing_shim.py.
    with shim.lock_restored(lock):
        relock = run(shim.update_cmd(shim_dir, tracing), cwd=REPO)
        if relock.returncode != 0:
            return {"stage": "tracing-shim", "error": "cargo could not lock tracing to the shim",
                    "log": charon_log(relock.stdout or "", relock.stderr or "")}
        charon = run(charon_cmd(crate, prefix, exclusions(crate)) + shim.cargo_args(shim_dir),
                     cwd=crate_dir, env={"CARGO_TARGET_DIR": str(CHARON_TARGET)})
        try:
            shim.check_applied(lock.read_text(), tracing)
            unpatched = None
        except shim.ShimError as err:
            unpatched = str(err)
    stage, why = death_stage("charon", charon.returncode, applied, configured)
    if stage:
        # charon died of memory. That is not a translator error and not a timeout: it is this
        # crate being too large for one whole-crate run, which is exactly the case the module
        # coverage exists for.
        return {"stage": stage, "memory_max": configured, "memory_in_force": applied,
                "error": why}

    # charon writes the .llbc at the workspace root, which is not the crate directory when the
    # crate is a workspace member -- look in both, and only accept files this run produced.
    llbc_path = None
    newest = started - 1
    for base in (crate_dir, REPO):
        for cand in base.glob("*.llbc"):
            m = cand.stat().st_mtime
            if m > newest:
                llbc_path, newest = cand, m
    if llbc_path is None:
        return {"stage": "charon", "error": "no .llbc produced",
                "log": charon_log(charon.stdout or "", charon.stderr or "")}
    if unpatched:
        # An llbc built against real tracing measures different code. Never record it.
        return {"stage": "tracing-shim", "error": unpatched,
                "log": charon_log(charon.stdout or "", charon.stderr or "")}

    t_aeneas = time.time() - 1
    aeneas = run(aeneas_command(llbc_path, work), cwd=crate_dir)
    stage, why = death_stage("aeneas", aeneas.returncode, applied, configured)
    if stage:
        return {"stage": stage, "memory_max": configured, "memory_in_force": applied,
                "llbc": str(llbc_path), "error": why}
    raw = (aeneas.stdout or "") + (aeneas.stderr or "")

    # A crash is not a translation error: aeneas dies with an uncaught exception and writes
    # nothing, usually a tool bug rather than an unsupported construct. Keep the frames.
    if "Fatal error: exception" in raw:
        lines = raw.splitlines()
        idx = next(i for i, line in enumerate(lines) if "Fatal error: exception" in line)
        return {"stage": "aeneas-crash",
                "error": lines[idx].strip(),
                "trace": [line.strip() for line in lines[idx:idx + 8]][:8],
                "llbc": str(llbc_path),
                "log": "\n".join(lines[-40:])}

    # aeneas writes next to the llbc or into -dest depending on the version; accept either,
    # but only a file this run produced.
    lean_files = [f for base in (work, crate_dir, REPO)
                  for f in base.glob("*.lean") if f.stat().st_mtime > t_aeneas]
    if not lean_files:
        return {"stage": "aeneas", "error": "no .lean produced",
                "log": "\n".join(raw.splitlines()[-40:])}
    lean_files.sort(key=lambda f: f.stat().st_mtime)

    return {
        "stage": "aeneas",
        "llbc": str(llbc_path),
        "lean": str(lean_files[0]),
        **translation_fields(raw),
        "aeneas_exit": aeneas.returncode,
        "tracing_shim": shim.describe(tracing),
    }


def translation_fields(raw: str) -> dict:
    """The record's translation-error fields. Every message is kept: a re-pin matches each one's
    `Source:` against the holes the new pin prints, so a truncated list would turn accounted
    holes into new ones."""
    translation, unique = aeneas_errors(raw)
    return {"translation_errors": len(translation),
            "translation_unique_reported": unique,
            "translation_messages": translation}


def aeneas_errors(raw: str) -> tuple[list[str], int | None]:
    """(one message per `[Error]` line, aeneas's own count of unique errors) from its output.

    Each message carries the `Source:` line that follows it, which names the Rust item. Until
    2026-12-08 every line starting with `[` was filtered out *before* this match, and the
    lines are ANSI-coloured besides, so the class read 0 on every crate (t_e182afd6).
    """
    lines = [RE_ANSI.sub("", line) for line in raw.splitlines()]
    messages: list[str] = []
    for i, line in enumerate(lines):
        m = RE_TRANSLATION.match(line)
        if not m:
            continue
        source = next((nxt.strip() for nxt in lines[i + 1:i + 4]
                       if nxt.strip().startswith("Source:")), "")
        messages.append(f"{m.group(1).strip()} | {source}" if source else m.group(1).strip())
    totals = RE_ERRORS_TOTAL.search("\n".join(lines))
    return messages, int(totals.group(2)) if totals else None


RE_NAMED_DECL = re.compile(r"^declaration `([^`]+)`")


def error_owner(message: str, lines: list[str], line: int, crate_lib: str | None) -> str:
    """The declaration an error belongs to. Lean names it in some messages ("declaration `X`
    contains universe level metavariables"), and reports those at a position that may already
    be the next declaration's; the name wins over the position."""
    m = RE_NAMED_DECL.match(message)
    if m:
        name = m.group(1)
        prefix = f"{crate_lib}." if crate_lib else ""
        return name[len(prefix):] if prefix and name.startswith(prefix) else name
    return boundary.owner(lines, line)


def lean_errors(out: str, lines: list[str], crate_lib: str | None = None) -> list[dict]:
    """Every error in Lean's output, tagged or not. `lines` is the Lean source, for `decl`;
    `crate_lib`, the namespace Lean prefixes to the crate's own names.

    Raises ValueError on an error line this parser cannot read: a format change must not turn
    into a lower count."""
    if RE_ERROR_CAP.search(out):
        raise ValueError("Lean stopped at its error cap; the counts would be truncated")
    errors = []
    for line in out.splitlines():
        m = RE_LEAN_ERROR.match(line)
        if not m:
            if RE_ANY_LEAN_ERROR.match(line):
                raise ValueError(f"unparsed Lean error line: {line[:200]}")
            continue
        # `decl` lets a re-pin see that an error became a `sorry` in the same declaration.
        errors.append({"location": f"{Path(m.group(1)).name}:{m.group(2)}:{m.group(3)}",
                       "kind": m.group(4) or UNTAGGED, "message": m.group(5)[:300],
                       "decl": error_owner(m.group(5), lines, int(m.group(2)), crate_lib)})
    return errors


def elaborate(lean_file: Path, crate_lib: str) -> dict:
    """Compile the generated module against the Aeneas Lean library.

    `crate_lib` is the measured crate's Rust name: a `sorry` stub for any other crate's item is
    an `external_stubs` entry, not one of the crate's own `sorry_names` (ruling 2, 2026-12-08).
    """
    res = run(lean_command(lean_file), cwd=Path(LEAN_PKG),
              timeout=1800)
    stage, why = death_stage("elaboration", res.returncode, ceiling_in_force(), mem_cap())
    if stage:
        return {"stage": stage, "memory_max": mem_cap(), "lean_errors": None,
                "sorry_declarations": None, "compiled": False, "error": why}
    out = (res.stdout or "") + (res.stderr or "")
    lines = lean_file.read_text().splitlines()
    try:
        errors = lean_errors(out, lines, crate_lib)
    except ValueError as err:
        return {"stage": "elaboration", "lean_errors": None, "sorry_declarations": None,
                "compiled": False, "error": str(err)}
    warns = out.count("declaration uses `sorry`")
    text = lean_file.read_text()
    # Names, not only counts: a re-pin has to show which `sorry` became a boundary model
    # and which was closed (see scripts/lean_gap_boundary.py).
    sorry_names, external = boundary.split_sorry_owners(text, out, crate_lib)
    if len(sorry_names) + len(external) != warns:
        return {"stage": "elaboration", "lean_errors": None, "sorry_declarations": None,
                "compiled": False,
                "error": f"{warns} sorry warnings but {len(sorry_names) + len(external)} were "
                         f"attributed; "
                         f"the warning format changed"}
    try:
        manifest = boundary.load_manifest(Path(LEAN_PKG))
    except ValueError as err:
        return {"stage": "boundary-manifest", "lean_errors": None, "sorry_declarations": None,
                "compiled": False, "error": str(err)}
    # [lake] exits non-zero on warnings in some configurations; the errors themselves are the
    # verdict, so do not let the exit status override a clean parse.
    # Every error, not the first 200: the ratchet's classes are counted from this list, so a
    # truncated list gave every Lean class a ceiling it could grow past unseen.
    return {"lean_errors": len(errors), "errors": errors,
            "sorry_declarations": len(sorry_names), "sorry_names": sorry_names,
            "sorry_sources": boundary.sorry_sources(text, out),
            "error_dependents": boundary.error_dependents(
                text, {str(e["decl"]) for e in errors}),
            "external_stubs": external,
            "boundary_models": boundary.referenced(text, manifest) if manifest else [],
            # None says this Aeneas declares no boundary models, so zero is the real count.
            "boundary_manifest": str(Path(LEAN_PKG) / boundary.MANIFEST) if manifest else None,
            "compiled": not errors}


def remove_work(work: Path, keep: bool) -> None:
    """Remove the work directory, or say where it was kept. A failed removal is reported, not
    raised: the measurement is already done, and only disk space is lost."""
    if keep:
        print(f"kept {work}", file=sys.stderr)
        return

    def report(path: str, exc: BaseException) -> None:
        print(f"warning: could not remove {path}: {exc}", file=sys.stderr)

    if sys.version_info >= (3, 12):
        shutil.rmtree(work, onexc=lambda _f, path, exc: report(path, exc))
    else:   # onexc is 3.12+; onerror is deprecated there
        shutil.rmtree(work, onerror=lambda _f, path, info: report(path, info[1]))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("crate")
    ap.add_argument("--prefix", default=None, help="--start-from pattern; defaults to crate::*")
    ap.add_argument("--out", default=None,
                    help="record path (default specs/lean/gaps/<crate>.json); a per-module run "
                         "passes its own path so sibling modules do not overwrite each other")
    ap.add_argument("--keep", action="store_true",
                    help="keep the work directory (llbc and Lean output) and print its path")
    args = ap.parse_args()

    crate = args.crate
    prefix = args.prefix or crate.replace("-", "_") + "::*"
    try:
        check_start_from(prefix)
    except ValueError as err:
        ap.error(str(err))
    work = Path(tempfile.mkdtemp(prefix=f"leangap-{crate}-"))
    started = datetime.now(timezone.utc).isoformat(timespec="seconds")
    try:
        # Serializing here is the whole point: extract() runs charon and then aeneas, and both
        # scale with crate size, not with how many sessions decided to measure one at once.
        with single_extraction():
            rec = extract(crate, prefix, work)
            if rec.get("lean"):
                rec.update(elaborate(Path(rec["lean"]), crate.replace("-", "_")))
            elif "error" not in rec:
                rec["error"] = "no Lean file to elaborate"
    finally:
        remove_work(work, args.keep)

    rec.update({"crate": crate, "prefix": prefix, "generated_at": started,
                "memory_max": mem_cap(),
                "toolchain": {"charon": CHARON, "aeneas": AENEAS, "lean_pkg": LEAN_PKG}})
    GAPS.mkdir(parents=True, exist_ok=True)
    out = Path(args.out) if args.out else GAPS / f"{crate}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(rec, indent=2) + "\n")

    ok = rec.get("compiled", False)
    print(f"{crate}: translation_errors={rec.get('translation_errors', '?')} "
          f"lean_errors={rec.get('lean_errors', '?')} sorry={rec.get('sorry_declarations', '?')} "
          f"boundary={len(rec['boundary_models']) if 'boundary_models' in rec else '?'} "
          f"-> {'OK' if ok else 'GAPS'}  ({out})")
    if rec.get("error"):
        print("  " + str(rec["error"])[:400])
    for e in rec.get("errors", [])[:5]:
        print(f"  {e['location']}: {e['kind']}: {e['message'][:120]}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
