#!/usr/bin/env python3
"""core_mem — say WHAT is resident in a coordinator's address space, by class.

WHY THIS PROGRAM EXISTS
-----------------------
`MEASUREMENT-peak2.md` records a ~4.7 GB RSS peak for the coordinator on a
1.1 M-row transactional COPY+COMMIT, of which the `alloc-probe` live-heap
number accounts for ~3.45 GiB — leaving a ~1.58 GB "non-malloc" term that the
note GUESSES is "the spill file's mapped pages". A guess is not good enough,
because the two candidate explanations demand opposite fixes:

  * If that term is the read-only `mmap` of the write-set spill
    (`<TMPDIR>/ferrosa-write-set-spill/stage-*/write-set.bin`), the fix is to
    stop keeping the whole mapping resident — bounded `pread`s instead of one
    whole-file map, or `MADV_DONTNEED`/`MADV_FREE` over the consumed prefix.
  * If it is ANONYMOUS RW memory — allocator arena retention (`jemalloc`
    dirty pages that were freed but not returned) — the fix is in the
    allocator/drop discipline and touching the spill mapping would not help.

So the question is a CLASS question, and a class question needs a class
measurement. This program does that from two inputs:

  1. A **Mach-O core** (`MH_CORE`, filetype 4). Every `LC_SEGMENT_64` is one
     VM region: `vmaddr`/`vmsize` are the region's address range, `fileoff`
     points at the captured bytes and `filesize` is how many bytes of that
     region were resident and captured, `initprot` is the region's protection.
     A core alone carries no file paths, so classes are inferred from
     protection; if a sidecar `*.regions` inventory sits beside the core
     (same stem) its paths are joined back in by address.
  2. A **region inventory** written by `mempeek.dylib` (see `mempeek.c`): one
     line per region with protection, the kernel `user_tag`, resident /
     dirtied / swapped page counts and the backing file path from
     `proc_regionfilename`. This is the richer of the two and is what the
     host actually permits (see NOTES below).

MEMORY CLASSES
--------------
Resident bytes are always `pages_resident * 16 KiB` (the page size on this
arm64 host). Each region is put in exactly one class:

  spill-file        file-backed, path contains `ferrosa-write-set-spill`
                    (the staged write-set payloads, mapped read-only)
  mapped-image      file-backed, an executable / dylib / framework (the
                    ferrosa binary itself is in this class)
  mapped-other      file-backed, any other path (data files, sstables, ...)
  anon-heap         anonymous writable, `user_tag` is a MALLOC_* / SBRK /
                    JEMALLOC tag — the allocator's arenas
  anon-writable     anonymous writable, any other tag (thread-local storage,
                    anonymous data, ...)
  thread-stack      `user_tag == VM_MEMORY_STACK` (30)
  anon-ro           anonymous read-only
  guard/no-data     nothing resident (reserved address space, guard pages)
  other             anything unclassified

`anon-heap` + parts of `anon-writable` are what the `alloc-probe` live-heap
number should roughly track; `spill-file` + `mapped-*` are the "non-malloc"
side. Reading the output: the class with the largest `resident` is the term
to attack. `dirtied` (anonymous classes) is the part that cannot be reclaimed
without allocator action; clean file-backed pages are reclaimable under
pressure but still count in RSS.

USAGE
-----
    core_mem.py CORE_OR_INVENTORY [more...] [--json] [--top N] [--min-bytes B]

    # The peak inventory is the one with the largest number in its name:
    core_mem.py /path/peak.4687MB.regions

Exit status is 0 on success, 2 if no input could be parsed.

NOTES / HONESTY
---------------
* On the capture host `task_for_pid` returns KERN_FAILURE (developer mode is
  off, no sudo), so `vmmap`, `heap`, `leaks`, `sample` and `lldb` cannot see
  another process, and `kern.corefile` points at a root-owned `/cores` that a
  non-root crash cannot write. The core this program parses is therefore a
  self-captured `MH_CORE` snapshot written by `mempeek.dylib` while the
  process inspects its OWN map (which needs no permission). It is a real
  Mach-O core with real `LC_SEGMENT_64` records; it is not kernel-generated.
* Summing `pages_resident` over all regions slightly OVERSTATES the process
  RSS, because pages shared between regions are counted once per region. The
  header line's `task_resident_bytes` (from `task_info`) is the authoritative
  process RSS; the class totals will read a little high.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import struct
import sys
from dataclasses import dataclass, field, asdict

PAGE = 16384  # arm64 macOS page size on this host

# vm_statistics.h user_tag values we can name.
USER_TAGS = {
    1: "MALLOC", 2: "MALLOC_SMALL", 3: "MALLOC_LARGE", 4: "MALLOC_HUGE",
    5: "SBRK", 6: "REALLOC", 7: "MALLOC_TINY", 8: "MALLOC_LARGE_REUSABLE",
    9: "MALLOC_LARGE_REUSED", 11: "MALLOC_NANO", 12: "MALLOC_MEDIUM",
    15: "IOKIT", 30: "STACK", 33: "SHARED_PMAP", 34: "DYLIB",
    37: "UNSHARED_PMAP", 40: "TCMALLOC", 41: "COREGRAPHICS_GLES2",
    54: "DYLD", 55: "DYLD_MALLOC", 60: "JAVA", 63: "LIBPTHREAD",
    66: "MALLOC_PROBABILISTIC", 67: "TIMESPENT", 68: "STACKSHOT",
    70: "JEMALLOC",
}
# Tags that mean "this is allocator memory".
HEAP_TAGS = {t for t in USER_TAGS if USER_TAGS[t].startswith(("MALLOC", "SBRK",
             "REALLOC", "TCMALLOC", "JEMALLOC"))}

SPILL_MARK = "ferrosa-write-set-spill"
IMAGE_EXT = (".dylib", ".so", ".bundle")


@dataclass
class Region:
    addr: int
    size: int
    prot: int
    tag: int = 0
    share: int = 0
    ext: int = 0
    ref: int = 0
    resident_pg: int = 0
    dirtied_pg: int = 0
    sharedpriv_pg: int = 0
    swapped_pg: int = 0
    reusable_pg: int = 0
    path: str = ""
    source: str = ""
    # For a core: filesize is the captured (resident) byte count.
    captured: int = 0

    @property
    def resident_bytes(self) -> int:
        if self.source == "core":
            return self.captured
        return self.resident_pg * PAGE

    @property
    def dirtied_bytes(self) -> int:
        return self.dirtied_pg * PAGE

    @property
    def writable(self) -> bool:
        return bool(self.prot & 2)

    @property
    def readable(self) -> bool:
        return bool(self.prot & 1)

    @property
    def executable(self) -> bool:
        return bool(self.prot & 4)


def classify(r: Region) -> str:
    if r.resident_bytes == 0 and r.path == "":
        return "guard/no-data"
    if r.path:
        if SPILL_MARK in r.path:
            return "spill-file"
        if r.path.endswith(IMAGE_EXT) or "/Frameworks/" in r.path \
           or "/lib/" in r.path or r.path.startswith(("/usr/lib", "/System")):
            return "mapped-image"
        # A bare executable path with no extension is the process binary.
        if re.search(r"/(bin|sbin)/", r.path) or r.path.endswith("/ferrosa"):
            return "mapped-image"
        return "mapped-other"
    if r.tag == 30:
        return "thread-stack"
    if r.writable:
        return "anon-heap" if r.tag in HEAP_TAGS else "anon-writable"
    if r.readable:
        return "anon-ro"
    return "other"


# --------------------------------------------------------------------------
# Mach-O core parsing
# --------------------------------------------------------------------------
MH_MAGIC_64 = 0xFEEDFACF
LC_SEGMENT_64 = 0x19
CPU_ABI64 = 0x01000000


def parse_macho_core(path: str) -> tuple[dict, list[Region]]:
    with open(path, "rb") as fh:
        head = fh.read(32)
    if len(head) < 32:
        raise ValueError("too short to be a Mach-O")
    magic, cputype, cpusubtype, filetype, ncmds, sizeofcmds, flags, _res = \
        struct.unpack("<IIIIIIII", head)
    if magic != MH_MAGIC_64:
        raise ValueError(f"not a 64-bit Mach-O (magic=0x{magic:08x})")
    if filetype != 4:
        raise ValueError(f"Mach-O filetype {filetype} is not MH_CORE (4)")
    with open(path, "rb") as fh:
        fh.seek(32)
        cmds = fh.read(sizeofcmds)
    hdr = {"path": path, "cputype": cputype, "filetype": filetype,
           "ncmds": ncmds, "sizeofcmds": sizeofcmds, "flags": flags}
    regions: list[Region] = []
    off = 0
    for _ in range(ncmds):
        if off + 8 > len(cmds):
            break
        cmd, cmdsize = struct.unpack_from("<II", cmds, off)
        if cmd == LC_SEGMENT_64 and cmdsize >= 72:
            (segname, vmaddr, vmsize, foff, fsize, maxprot, initprot,
             nsects, sflags) = struct.unpack_from("<16sQQQQiiII", cmds, off + 8)
            regions.append(Region(
                addr=vmaddr, size=vmsize, prot=initprot,
                path="", source="core", captured=fsize))
        off += cmdsize
    return hdr, regions


def sidecar_inventory(core_path: str) -> str | None:
    """A core named foo.4650MB.core may have foo.4650MB.regions beside it."""
    stem = core_path[:-5] if core_path.endswith(".core") else core_path
    cand = stem + ".regions"
    return cand if os.path.exists(cand) else None


def join_paths(regions: list[Region], inv_path: str) -> int:
    """Copy file paths/tags from an inventory onto core regions by address."""
    _hdr, inv = parse_regions(inv_path)
    by_addr = {r.addr: r for r in inv}
    joined = 0
    for r in regions:
        src = by_addr.get(r.addr)
        if src is not None:
            r.path = src.path
            r.tag = src.tag
            r.resident_pg = src.resident_pg
            r.dirtied_pg = src.dirtied_pg
            joined += 1
    return joined


# --------------------------------------------------------------------------
# Region-inventory parsing (mempeek.dylib output)
# --------------------------------------------------------------------------
_LINE = re.compile(
    r"^0x([0-9a-f]+)\s+0x([0-9a-f]+)\s+"
    r"prot=(-?\d+)\s+tag=(-?\d+)\s+share=(-?\d+)\s+ext=(-?\d+)\s+ref=(-?\d+)\s+"
    r"resident=(\d+)\s+dirtied=(\d+)\s+sharedpriv=(\d+)\s+swapped=(\d+)\s+"
    r"reusable=(\d+)\s+path=(.*)$")


def parse_regions(path: str) -> tuple[dict, list[Region]]:
    hdr = {"path": path, "kind": "inventory", "comments": []}
    regions: list[Region] = []
    with open(path, "r", errors="replace") as fh:
        for line in fh:
            line = line.rstrip("\n")
            if line.startswith("#"):
                hdr["comments"].append(line)
                m = re.search(r"task_resident_bytes=(\d+)\s+task_virtual_bytes=(\d+)", line)
                if m:
                    hdr["task_resident_bytes"] = int(m.group(1))
                    hdr["task_virtual_bytes"] = int(m.group(2))
                m = re.search(r"why=(\S+)", line)
                if m:
                    hdr["why"] = m.group(1)
                continue
            m = _LINE.match(line)
            if not m:
                continue
            g = m.groups()
            regions.append(Region(
                addr=int(g[0], 16), size=int(g[1], 16), prot=int(g[2]),
                tag=int(g[3]), share=int(g[4]), ext=int(g[5]), ref=int(g[6]),
                resident_pg=int(g[7]), dirtied_pg=int(g[8]),
                sharedpriv_pg=int(g[9]), swapped_pg=int(g[10]),
                reusable_pg=int(g[11]), path=g[12], source="inventory"))
    return hdr, regions


# --------------------------------------------------------------------------
# Reporting
# --------------------------------------------------------------------------
def summarize(regions: list[Region]) -> dict:
    classes: dict[str, dict] = {}
    for r in regions:
        if r.resident_bytes == 0:
            continue
        c = classify(r)
        d = classes.setdefault(c, {"class": c, "regions": 0, "resident": 0,
                                   "dirtied": 0, "swapped": 0})
        d["regions"] += 1
        d["resident"] += r.resident_bytes
        d["dirtied"] += r.dirtied_bytes
        d["swapped"] += r.swapped_pg * PAGE
    total = sum(d["resident"] for d in classes.values())
    for d in classes.values():
        d["pct"] = (100.0 * d["resident"] / total) if total else 0.0
    ordered = sorted(classes.values(), key=lambda d: d["resident"], reverse=True)
    return {"total_resident": total, "classes": ordered}


def fmt(n: int) -> str:
    return f"{n / (1024 * 1024):9.1f} MiB"


def report(path: str, top: int, min_bytes: int, as_json: bool) -> dict:
    if path.endswith(".core") or is_macho(path):
        hdr, regions = parse_macho_core(path)
        hdr["kind"] = "macho-core"
        sc = sidecar_inventory(path)
        if sc:
            n = join_paths(regions, sc)
            hdr["joined_inventory"] = sc
            hdr["joined_regions"] = n
    else:
        hdr, regions = parse_regions(path)

    out: dict = {"input": hdr, "summary": summarize(regions)}

    big = sorted((r for r in regions if r.resident_bytes >= min_bytes),
                 key=lambda r: r.resident_bytes, reverse=True)[:top]
    out["largest_regions"] = [
        {"addr": hex(r.addr), "size": r.size, "prot": r.prot,
         "class": classify(r), "resident": r.resident_bytes,
         "dirtied": r.dirtied_bytes, "tag": USER_TAGS.get(r.tag, r.tag),
         "source": r.source, "path": r.path} for r in big]

    if as_json:
        print(json.dumps(out, indent=2))
        return out

    print(f"=== {path}")
    if hdr.get("kind") == "macho-core":
        print(f"    Mach-O core: cputype=0x{hdr['cputype']:08x} ncmds={hdr['ncmds']}"
              f" sizeofcmds={hdr['sizeofcmds']}")
        if hdr.get("joined_inventory"):
            print(f"    joined {hdr['joined_regions']} regions' paths from "
                  f"{hdr['joined_inventory']}")
    else:
        for c in hdr.get("comments", [])[:4]:
            print("    " + c)
    if "task_resident_bytes" in hdr:
        print(f"    task_info resident = {fmt(hdr['task_resident_bytes'])}"
              f"  (authoritative process RSS)")
    s = out["summary"]
    print(f"    summed region residency = {fmt(s['total_resident'])}"
          f"  (over-counts shared pages)")
    print()
    print(f"    {'class':<16}{'resident':>14}{'dirtied':>14}{'regions':>9}{'%':>7}")
    for d in s["classes"]:
        print(f"    {d['class']:<16}{fmt(d['resident']):>14}"
              f"{fmt(d['dirtied']):>14}{d['regions']:>9}{d['pct']:>6.1f}%")
    print()
    print(f"    largest regions (>= {min_bytes/1048576:.0f} MiB resident):")
    for r in out["largest_regions"]:
        tag = f" tag={r['tag']}" if not isinstance(r["tag"], int) or r["tag"] else ""
        tail = f"  {r['path']}" if r["path"] else ""
        print(f"      {fmt(r['resident'])}  {r['addr']}  {r['class']:<16}{tag}{tail}")
    return out


def is_macho(path: str) -> bool:
    try:
        with open(path, "rb") as fh:
            return struct.unpack("<I", fh.read(4))[0] == MH_MAGIC_64
    except Exception:
        return False


def main() -> int:
    ap = argparse.ArgumentParser(description=((__doc__ or "").split("\n")[0] or "core_mem"))
    ap.add_argument("inputs", nargs="+", help="core file or *.regions inventory")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--top", type=int, default=15)
    ap.add_argument("--min-bytes", type=int, default=8 * 1024 * 1024)
    args = ap.parse_args()
    ok = 0
    for p in args.inputs:
        try:
            report(p, args.top, args.min_bytes, args.json)
            ok += 1
        except Exception as e:  # fail loud per input, keep going
            print(f"!! {p}: {type(e).__name__}: {e}", file=sys.stderr)
    return 0 if ok else 2


if __name__ == "__main__":
    raise SystemExit(main())
