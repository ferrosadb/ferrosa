"""Patch `tracing` to the no-op shim for the length of one charon run, then put the tree back.

Every `tracing` event macro expands to two statics that refer to each other, plus `&dyn`
casts. Aeneas translates neither, so every function that logs extracted as `sorry`, along
with everything downstream of it. specs/lean/shims/tracing re-exports the real crate and
replaces only the macros that register a callsite. Its module comment says what the
extraction then proves.

The patch goes in through cargo's `--config patch.crates-io.tracing.path=...`, so Cargo.toml
is never edited. Cargo still rewrites Cargo.lock for the patched graph, so the lock is copied
aside first and moved back afterwards, whatever happens:
- On success or an exception, a `finally` restores it.
- On SIGTERM or SIGHUP, the handler raises, so the `finally` still runs.
- On SIGKILL nothing can run. The copy stays on disk, and the next run restores it, says so,
  and only then starts.

The patch fails loud. If the lock names no single crates.io `tracing`, if the registry has no
source for that version, or if cargo did not use the patch, the run stops with ShimError.
It never measures with real tracing.
"""
from __future__ import annotations

import contextlib
import os
import re
import shutil
import signal
import sys
import tarfile
import tomllib
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SHIM_TEMPLATE = REPO / "specs/lean/shims/tracing"
BACKUP_SUFFIX = ".lean-gap-backup"
SHIM_BUILD = "lean-shim"


class ShimError(RuntimeError):
    """The shim could not be applied, so the run must not measure."""


def lock_packages(lock_text: str) -> list[dict]:
    try:
        return tomllib.loads(lock_text).get("package", [])
    except tomllib.TOMLDecodeError as err:
        raise ShimError(f"Cargo.lock does not parse: {err}") from err


def locked_tracing_version(lock_text: str) -> str:
    """The one crates.io `tracing` version the lock resolves."""
    versions = sorted({p["version"] for p in lock_packages(lock_text)
                       if p.get("name") == "tracing"
                       and str(p.get("source", "")).startswith("registry+")})
    if len(versions) != 1:
        raise ShimError(f"tracing shim: expected exactly one crates.io tracing in Cargo.lock, "
                        f"found {versions or 'none'}")
    return versions[0]


def real_tracing_dir(version: str, work: Path, cargo_home: Path | None = None) -> Path | None:
    """The real crate's source, which the shim re-exports; None when cargo has not fetched it.

    A build unpacks it under registry/src. A fresh CI runner has only the downloaded archive
    under registry/cache after `cargo fetch`, so that is unpacked into `work`.
    """
    home = cargo_home or Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo"))
    unpacked = sorted(home.glob(f"registry/src/*/tracing-{version}/Cargo.toml"))
    if unpacked:
        return unpacked[0].parent
    archives = sorted(home.glob(f"registry/cache/*/tracing-{version}.crate"))
    if not archives:
        return None
    with tarfile.open(archives[0], "r:gz") as archive:
        archive.extractall(work, filter="data")
    source = work / f"tracing-{version}"
    if not (source / "Cargo.toml").is_file():
        raise ShimError(f"tracing shim: {archives[0]} did not unpack to {source}")
    return source


def fetch_cmd() -> list[str]:
    """Download the locked dependencies, so the real crate's archive is on disk."""
    return ["cargo", "fetch", "--locked"]


def write_shim(dest: Path, version: str, real: Path) -> Path:
    """Write the shim crate: the template's source, plus a manifest naming this version.

    The patched crate must answer to the same version and offer every feature the graph asks
    of `tracing`, so each of the real crate's features is forwarded to it.
    """
    manifest = tomllib.loads((real / "Cargo.toml").read_text())
    features = {name: [f"tracing_real/{name}"] for name in manifest.get("features", {})}
    for name, dep in manifest.get("dependencies", {}).items():
        if isinstance(dep, dict) and dep.get("optional"):
            features.setdefault(name, [f"tracing_real/{name}"])
    features["default"] = ["tracing_real/default"]
    lines = [
        "[package]",
        'name = "tracing"',
        # Build metadata keeps the shim's package id apart from the real crate's in the lock,
        # which otherwise refuses two `tracing v{version}`, and still satisfies every
        # requirement the real version does.
        f'version = "{version}+{SHIM_BUILD}"',
        'edition = "2018"',
        "",
        "[lib]",
        'path = "src/lib.rs"',
        "",
        "[dependencies]",
        f'tracing_real = {{ package = "tracing", path = "{real}", default-features = false }}',
        "",
        "[features]",
    ]
    lines += [f"{name} = {sorted(deps)!r}".replace("'", '"') for name, deps in sorted(features.items())]
    (dest / "src").mkdir(parents=True, exist_ok=True)
    shutil.copyfile(SHIM_TEMPLATE / "src/lib.rs", dest / "src/lib.rs")
    (dest / "Cargo.toml").write_text("\n".join(lines) + "\n")
    return dest


def cargo_args(shim: Path) -> list[str]:
    return ["--config", f'patch.crates-io.tracing.path="{shim}"']


def update_cmd(shim: Path, version: str) -> list[str]:
    """Re-lock `tracing` alone onto the patch.

    A lock that already pins the registry crate keeps it, and cargo leaves the patch unused.
    Updating only `tracing` moves that one entry and leaves every other version as locked, so
    the measured graph differs from the real one by the shim alone.
    """
    return ["cargo", "update", "--offline", *cargo_args(shim), "-p", f"tracing@{version}"]


def check_applied(lock_text: str, version: str) -> None:
    """Fail unless cargo resolved `tracing` to the shim, a path crate with no source."""
    shimmed = f"{version}+{SHIM_BUILD}"
    if not any(p.get("name") == "tracing" and p.get("version") == shimmed and "source" not in p
               for p in lock_packages(lock_text)):
        raise ShimError(f"tracing shim: cargo did not use the patch for tracing {version}; "
                        f"refusing to measure with real tracing")


def recover_interrupted(lock: Path) -> bool:
    """Put back a lock a killed run left patched. True when there was one."""
    backup = lock.with_name(lock.name + BACKUP_SUFFIX)
    if not backup.exists():
        return False
    os.replace(backup, lock)
    print(f"lean_gap_tracing_shim: restored {lock} from {backup}, left by a run that was killed "
          f"while patched", file=sys.stderr, flush=True)
    return True


class _Terminated(BaseException):
    """Raised from a signal handler so the restoring `finally` runs."""


@contextlib.contextmanager
def lock_restored(lock: Path):
    """Keep `lock` byte-for-byte as it was, however the body ends short of SIGKILL."""
    recover_interrupted(lock)
    backup = lock.with_name(lock.name + BACKUP_SUFFIX)
    shutil.copy2(lock, backup)

    def terminate(signum, _frame):
        raise _Terminated(f"signal {signum}")

    previous = {sig: signal.signal(sig, terminate) for sig in (signal.SIGTERM, signal.SIGHUP)}
    try:
        yield
    finally:
        os.replace(backup, lock)
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def describe(version: str) -> dict:
    """What the record says about the shim, so a reader knows what was measured."""
    return {"crate": "tracing", "version": version, "applied": True,
            "proves": "the path with logging disabled; macro field arguments are not extracted"}


_SAFE_PATH = re.compile(r'^[^"\\\n]+$')


def safe_path(path: Path) -> Path:
    """A path that can sit inside a quoted TOML string in a --config argument."""
    if not _SAFE_PATH.match(str(path)):
        raise ShimError(f"tracing shim: path {path} cannot be quoted for cargo --config")
    return path
