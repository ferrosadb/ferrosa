// mempeek.dylib — in-process VM-region inspector for macOS.
//
// WHY THIS EXISTS
// ---------------
// On this host `task_for_pid` returns KERN_FAILURE (developer mode is disabled
// and there is no sudo to enable it), so `vmmap`, `heap`, `sample`, `leaks` and
// `lldb process attach` are refused or hang, and a signal-triggered kernel core
// cannot be written either (`kern.corefile` points at /cores, which is
// root-owned and not writable). A process CAN however always inspect ITSELF:
// `mach_task_self()` needs no permission. This dylib is injected with
// `DYLD_INSERT_LIBRARIES` and, on demand, walks the process's own VM map.
//
// WHAT IT REPORTS
// ---------------
// For every VM region: base, size, current protection, the kernel's `user_tag`
// (which distinguishes malloc / stack / other), and — critically — resident,
// dirtied, swapped and shared-now-private PAGE COUNTS from
// `vm_region_extended_info`, plus the backing file path from
// `proc_regionfilename`. That is the exact evidence needed to decide whether a
// resident term is an ANONYMOUS RW region (allocator / heap / stack) or a
// FILE-BACKED MAPPING (a .dylib, the executable, or ferrosa's read-only
// write-set spill `write-set.bin`).
//
// HOW TO TRIGGER
// --------------
//   FERROSA_MEMDUMP_PATH=/path/prefix   (required; enables the probe)
//   kill -USR1 <pid>                    -> writes <prefix>.regions
//   FERROSA_MEMDUMP_AUTO_MB=<n>         -> also self-trigger at the first
//                                          resident plateau at or above n MiB
//                                          (i.e. the run's high-water mark)
//   FERROSA_MEMDUMP_CORE=<path>         -> additionally write a Mach-O (MH_CORE)
//                                          snapshot of the address space
//   FERROSA_MEMDUMP_CORE_BUDGET_MB=<n>  -> cap the bytes written into that core
//
// It changes no behaviour: with the env vars unset the constructor returns
// immediately.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <pthread.h>
#include <fcntl.h>
#include <time.h>
#include <mach/mach.h>
#include <mach/mach_vm.h>
#include <mach/vm_region.h>
#include <libproc.h>
#include <sys/mman.h>

#define PAGE 16384ULL

/* ---- Mach-O 64 core constants (only for the optional core snapshot) ---- */
#define MH_MAGIC_64 0xfeedfacf
#define MH_CORE 4
#define LC_SEGMENT_64 0x19

struct mach_header_64_ {
    uint32_t magic, cputype, cpusubtype, filetype;
    uint32_t ncmds, sizeofcmds, flags, reserved;
};
struct segment_command_64_ {
    uint32_t cmd, cmdsize;
    char segname[16];
    uint64_t vmaddr, vmsize, fileoff, filesize;
    int32_t maxprot, initprot;
    uint32_t nsects, flags;
};

static volatile sig_atomic_t g_want = 0;
static char g_prefix[1024];
static char g_core[1024];
static int g_enabled = 0;
static uint64_t g_core_budget = 0;
static uint64_t g_auto_mb = 0;
static pthread_mutex_t g_dump_lock = PTHREAD_MUTEX_INITIALIZER;

static void on_usr1(int sig) { (void)sig; g_want = 1; }

static uint64_t resident_bytes_self(void) {
    mach_task_basic_info_data_t info;
    mach_msg_type_number_t cnt = MACH_TASK_BASIC_INFO_COUNT;
    if (task_info(mach_task_self(), MACH_TASK_BASIC_INFO,
                  (task_info_t)&info, &cnt) != KERN_SUCCESS)
        return 0;
    return (uint64_t)info.resident_size;
}

typedef struct {
    uint64_t addr, size;
    int prot, user_tag, share_mode, external_pager, ref_count;
    unsigned resident, shared_now_private, swapped_out, dirtied, reusable;
    char path[4096];
} region_t;

static int next_region(uint64_t *addr, region_t *r) {
    vm_region_extended_info_data_t info;
    mach_msg_type_number_t cnt = VM_REGION_EXTENDED_INFO_COUNT;
    mach_port_t obj = MACH_PORT_NULL;
    uint64_t size = 0;
    kern_return_t kr = mach_vm_region(mach_task_self(), addr, &size,
                                      VM_REGION_EXTENDED_INFO,
                                      (vm_region_info_t)&info, &cnt, &obj);
    if (obj != MACH_PORT_NULL) mach_port_deallocate(mach_task_self(), obj);
    if (kr != KERN_SUCCESS || size == 0) return 0;

    r->addr = *addr; r->size = size;
    r->prot = (int)info.protection;
    r->user_tag = (int)info.user_tag;
    r->share_mode = (int)info.share_mode;
    r->external_pager = (int)info.external_pager;
    r->ref_count = (int)info.ref_count;
    r->resident = info.pages_resident;
    r->shared_now_private = info.pages_shared_now_private;
    r->swapped_out = info.pages_swapped_out;
    r->dirtied = info.pages_dirtied;
    r->reusable = info.pages_reusable;
    r->path[0] = 0;
    if (proc_regionfilename(getpid(), *addr, r->path, sizeof(r->path)) <= 0) r->path[0] = 0;
    *addr += size;
    return 1;
}

static void collect(region_t **out, int *nout, uint64_t *res_total, uint64_t *virt_total) {
    int cap = 0, n = 0;
    region_t *regs = NULL;
    uint64_t addr = 0, rt = 0, vt = 0;
    region_t r;
    while (next_region(&addr, &r)) {
        rt += (uint64_t)r.resident * PAGE;
        vt += r.size;
        if (n >= cap) { cap = cap ? cap * 2 : 4096; regs = realloc(regs, (size_t)cap * sizeof(region_t)); }
        regs[n++] = r;
    }
    *out = regs; *nout = n; *res_total = rt; *virt_total = vt;
}

static void write_core(const char *path) {
    int out = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (out < 0) return;
    region_t *regs = NULL; int n = 0; uint64_t rt = 0, vt = 0;
    collect(&regs, &n, &rt, &vt);

    struct mach_header_64_ hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic = MH_MAGIC_64; hdr.cputype = CPU_TYPE_ARM64; hdr.filetype = MH_CORE;
    hdr.ncmds = (uint32_t)n;
    hdr.sizeofcmds = (uint32_t)((uint64_t)n * sizeof(struct segment_command_64_));
    if (pwrite(out, &hdr, sizeof(hdr), 0) != (ssize_t)sizeof(hdr)) { close(out); free(regs); return; }

    uint64_t fileoff = sizeof(hdr) + (uint64_t)n * sizeof(struct segment_command_64_);
    uint64_t written = 0;
    unsigned char *buf = malloc(1u << 20);
    for (int i = 0; i < n; i++) {
        struct segment_command_64_ seg;
        memset(&seg, 0, sizeof(seg));
        seg.cmd = LC_SEGMENT_64; seg.cmdsize = sizeof(seg);
        snprintf(seg.segname, sizeof(seg.segname), "reg-%06x", (unsigned)(regs[i].addr >> 24));
        seg.vmaddr = regs[i].addr; seg.vmsize = regs[i].size;
        seg.maxprot = seg.initprot = regs[i].prot;
        uint64_t dsize = 0;
        /* Only regions that actually hold resident pages carry data: the vast
         * majority of the VM size (reserved-but-untouched allocator address
         * space and guard regions) has pages_resident == 0 and would otherwise
         * make the core impossibly large. Within a region we use mincore() to
         * write ONLY the pages that are really resident, packed sequentially;
         * `filesize` is then that region's true resident byte count, which is
         * what makes the analyser's class totals meaningful. (The kernel's own
         * cores are address-exact; this snapshot is residency-exact instead.) */
        if (buf && regs[i].resident > 0 && (regs[i].prot & VM_PROT_READ)
            && (g_core_budget == 0 || written < g_core_budget)) {
            uint64_t npages = regs[i].size / PAGE;
            if (npages > (16u << 20)) npages = 0; /* refuse absurd vectors */
            unsigned char *vec = npages ? malloc((size_t)npages) : NULL;
            if (vec && mincore((void *)(uintptr_t)regs[i].addr,
                               (size_t)regs[i].size, (char *)vec) == 0) {
                uint64_t pg = 0;
                while (pg < npages) {
                    if (!(vec[pg] & 1)) { pg++; continue; }
                    uint64_t run = pg;
                    while (run < npages && (vec[run] & 1)) run++;
                    uint64_t bytes = (run - pg) * PAGE;
                    uint64_t base = regs[i].addr + pg * PAGE;
                    for (uint64_t off = 0; off < bytes; ) {
                        if (g_core_budget && written >= g_core_budget) break;
                        uint64_t chunk = bytes - off;
                        if (chunk > (1u << 20)) chunk = 1u << 20;
                        mach_vm_size_t got = 0;
                        if (mach_vm_read_overwrite(mach_task_self(), base + off, chunk,
                                                   (mach_vm_address_t)buf, &got) != KERN_SUCCESS) {
                            memset(buf, 0, (size_t)chunk);
                            got = chunk;
                        }
                        if (pwrite(out, buf, (size_t)got,
                                   (off_t)(fileoff + dsize)) != (ssize_t)got) break;
                        dsize += got; written += got; off += got;
                    }
                    pg = run;
                }
            } else {
                /* Fall back to a straight ordered read if mincore is unusable. */
                for (uint64_t off = 0; off < regs[i].size; ) {
                    uint64_t chunk = regs[i].size - off;
                    if (chunk > (1u << 20)) chunk = 1u << 20;
                    mach_vm_size_t got = 0;
                    if (mach_vm_read_overwrite(mach_task_self(), regs[i].addr + off, chunk,
                                               (mach_vm_address_t)buf, &got) != KERN_SUCCESS)
                        break;
                    if (pwrite(out, buf, (size_t)got,
                               (off_t)(fileoff + dsize)) != (ssize_t)got) break;
                    dsize += got; written += got; off += got;
                }
            }
            free(vec);
        }
        seg.fileoff = fileoff; seg.filesize = dsize;
        pwrite(out, &seg, sizeof(seg),
               (off_t)(sizeof(hdr) + (uint64_t)i * sizeof(struct segment_command_64_)));
        fileoff += dsize;
    }
    free(buf); free(regs);
    fsync(out); close(out);
}

static void do_dump(const char *why) {
    pthread_mutex_lock(&g_dump_lock);
    uint64_t rss = resident_bytes_self();
    unsigned rss_mb = (unsigned)(rss >> 20);
    char p[1200];
    /* Keep every plateau: the file name carries the resident size at capture,
     * so the highest one is unmistakably the peak. */
    snprintf(p, sizeof(p), "%s.%uMB.regions", g_prefix, rss_mb);

    mach_task_basic_info_data_t bi;
    mach_msg_type_number_t bc = MACH_TASK_BASIC_INFO_COUNT;
    task_info(mach_task_self(), MACH_TASK_BASIC_INFO, (task_info_t)&bi, &bc);

    FILE *f = fopen(p, "w");
    if (f) {
        fprintf(f, "# mempeek region inventory\n");
        fprintf(f, "# pid=%d when=%ld why=%s\n", getpid(), (long)time(NULL), why);
        fprintf(f, "# task_resident_bytes=%llu task_virtual_bytes=%llu resident_peak_bytes=%llu\n",
                (unsigned long long)bi.resident_size, (unsigned long long)bi.virtual_size,
                (unsigned long long)bi.resident_size_max);
        fprintf(f, "# columns: addr size prot tag share ext ref resident_pg dirtied_pg "
                   "sharedpriv_pg swapped_pg reusable_pg path\n");
        fclose(f);
    }
    int fd = open(p, O_WRONLY | O_APPEND);
    if (fd >= 0) {
        region_t *regs = NULL; int n = 0; uint64_t rt = 0, vt = 0;
        collect(&regs, &n, &rt, &vt);
        for (int i = 0; i < n; i++) {
            const region_t *r = &regs[i];
            dprintf(fd,
                    "0x%016llx 0x%016llx prot=%d tag=%d share=%d ext=%d ref=%d "
                    "resident=%u dirtied=%u sharedpriv=%u swapped=%u reusable=%u path=%s\n",
                    (unsigned long long)r->addr, (unsigned long long)r->size,
                    r->prot, r->user_tag, r->share_mode, r->external_pager, r->ref_count,
                    r->resident, r->dirtied, r->shared_now_private, r->swapped_out,
                    r->reusable, r->path);
        }
        dprintf(fd, "# totals regions=%d resident_bytes=%llu virtual_bytes=%llu\n",
                n, (unsigned long long)rt, (unsigned long long)vt);
        free(regs);
        fsync(fd); close(fd);
    }
    if (g_core[0]) {
        char c[1200];
        snprintf(c, sizeof(c), "%s.%uMB.core", g_core, rss_mb);
        write_core(c);
    }
    pthread_mutex_unlock(&g_dump_lock);
}

static void *watcher(void *arg) {
    (void)arg;
    uint64_t max = 0, last_dump_max = 0;
    struct timespec last_growth;
    clock_gettime(CLOCK_MONOTONIC, &last_growth);
    for (;;) {
        struct timespec ts = {0, 50L * 1000 * 1000};
        nanosleep(&ts, NULL);
        if (g_want) { g_want = 0; max = resident_bytes_self(); do_dump("SIGUSR1"); last_dump_max = max; continue; }
        if (!g_auto_mb) continue;
        uint64_t r = resident_bytes_self();
        if (r > max) { max = r; clock_gettime(CLOCK_MONOTONIC, &last_growth); }
        else {
            struct timespec now; clock_gettime(CLOCK_MONOTONIC, &now);
            long flat_ms = (now.tv_sec - last_growth.tv_sec) * 1000
                         + (now.tv_nsec - last_growth.tv_nsec) / 1000000;
            if (flat_ms >= 800 && max >= g_auto_mb * 1024ULL * 1024ULL
                && max > last_dump_max + 512ULL * 1024 * 1024) {
                do_dump("auto-plateau");
                last_dump_max = max;
            }
        }
    }
    return NULL;
}

__attribute__((constructor)) static void mempeek_init(void) {
    const char *prefix = getenv("FERROSA_MEMDUMP_PATH");
    if (!prefix || !*prefix) return;
    snprintf(g_prefix, sizeof(g_prefix), "%s", prefix);
    const char *core = getenv("FERROSA_MEMDUMP_CORE");
    if (core && *core) snprintf(g_core, sizeof(g_core), "%s", core);
    const char *b = getenv("FERROSA_MEMDUMP_CORE_BUDGET_MB");
    if (b && *b) g_core_budget = (uint64_t)strtoull(b, NULL, 10) * 1024ULL * 1024ULL;
    const char *a = getenv("FERROSA_MEMDUMP_AUTO_MB");
    if (a && *a) g_auto_mb = strtoull(a, NULL, 10);

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_usr1;
    sigaction(SIGUSR1, &sa, NULL);

    g_enabled = 1;
    pthread_t t;
    pthread_create(&t, NULL, watcher, NULL);
    fprintf(stderr, "[mempeek] armed pid=%d prefix=%s auto_mb=%llu core=%s\n",
            getpid(), g_prefix, (unsigned long long)g_auto_mb, g_core[0] ? g_core : "(none)");
}
