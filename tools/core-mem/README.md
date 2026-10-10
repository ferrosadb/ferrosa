# core-mem — measuring what is actually resident in the coordinator

Two pieces, one question: **at the peak of a large `COMMIT`, which memory class
holds the bytes — anonymous allocator arenas, or the read-only `mmap` of the
write-set spill file?** `MEASUREMENT-peak2.md` records a ~4.7 GB RSS peak with
a ~1.58 GB term it labels "non-malloc (the spill file's mapped pages)" — a
guess. The two candidate explanations demand opposite fixes, so the class has
to be measured.

## Files

| file | what it is |
|---|---|
| `core_mem.py` | the analyser: classifies resident memory from a **Mach-O core** or from a `mempeek` **region inventory**, by memory class and size |
| `mempeek.c` | `mempeek.dylib` — an in-process VM-region inspector injected with `DYLD_INSERT_LIBRARIES`; on `SIGUSR1` (or at an automatic resident plateau) it walks the process's **own** VM map and writes the inventory, and optionally a Mach-O (`MH_CORE`) snapshot |
| `build.sh` | builds `mempeek.dylib` |

## Why an in-process probe and not `vmmap` / `lldb` / a kernel core

On this host `task_for_pid` returns `KERN_FAILURE` (developer mode is disabled
and there is no sudo to enable it). Consequently:

* `vmmap`, `heap`, `leaks`, `sample` and `lldb process attach` are refused or
  hang — they cannot see another process;
* `kern.corefile` is `/cores/core.%P`, but `/cores` is `root:wheel 0755` and a
  non-root crash cannot create the file, so `kill -ABRT` produces **no** core;
* `lldb process launch` spawns the inferior but never returns from the stop
  event, so `process save-core` is unreachable.

A process may always inspect **itself** (`mach_task_self()` needs no
permission). `mempeek.dylib` therefore runs inside the node and reports the
regions `vmmap -summary` would have reported. The core it can write is a real
Mach-O `MH_CORE` with real `LC_SEGMENT_64` records, but it is written by the
process itself, not by the kernel.

## Building and running

```sh
./build.sh                       # -> mempeek.dylib  (needs Xcode clang)

# Inject into a node (env is read at load time):
export DYLD_INSERT_LIBRARIES=$PWD/mempeek.dylib
export FERROSA_MEMDUMP_PATH=/tmp/node1        # writes /tmp/node1.<rss>MB.regions
export FERROSA_MEMDUMP_CORE=/tmp/node1        # optional: /tmp/node1.<rss>MB.core
export FERROSA_MEMDUMP_AUTO_MB=4000           # optional: self-dump at a >=4000 MiB plateau
# kill -USR1 <pid>                            # or trigger by hand

# Analyse (the file name carries the resident size at capture, so the largest
# number is the peak):
python3 core_mem.py /tmp/node1.4687MB.core
python3 core_mem.py /tmp/node1.4687MB.regions --json
```

`core_mem.py` also accepts a plain `*.regions` inventory; give it a core and it
will join a same-stem `.regions` file's file paths back onto the core's
segments by address.

## How to read the output

Resident bytes are `pages_resident * 16 KiB`. Each region lands in one class:

| class | meaning |
|---|---|
| `spill-file` | file-backed, path contains `ferrosa-write-set-spill` — the staged write-set payloads, mapped **read-only** (`write_set_spill.rs`) |
| `mapped-image` | file-backed executable / dylib / framework (includes the ferrosa binary) |
| `mapped-other` | any other file-backed path |
| `anon-heap` | anonymous writable with a `MALLOC_*`/`SBRK`/`JEMALLOC` user tag — the allocator's arenas |
| `anon-writable` | anonymous writable with any other tag |
| `thread-stack` | `user_tag == VM_MEMORY_STACK` |
| `anon-ro`, `other`, `guard/no-data` | the rest |

Read `dirtied` as well as `resident`: dirty anonymous pages cannot be reclaimed
without allocator action, whereas clean file-backed pages are reclaimable under
pressure but still count in RSS.

## Caveats

* Summing `pages_resident` over regions slightly **overstates** process RSS
  (pages shared between regions are counted once per region). The inventory's
  header carries `task_info`'s `resident_size`, which is the authoritative RSS.
* In a core written by `mempeek`, a segment's `filesize` is that region's true
  resident byte count (pages selected with `mincore`), so the class totals are
  residency-exact — but the snapshot is not address-exact the way a kernel core
  is.
* `heap`-style per-allocation breakdowns are not attempted; the malloc zone
  layout is only introspectable when the system allocator is in use.
