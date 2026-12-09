//** Checks the user read/write counters against the reads and writes this program makes.
//** min_direct is set to 1 MiB so the big write and read go direct.  Run it with partial pages on and with the
//** direct cache type to cover those paths too.
//** usage: user_test LIO_COMMON_OPTIONS path

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include "lio.h"
#include "cache.h"

#define BIG (3*1024*1024)

static int fails = 0;
static ex_off_t wbytes = 0, wcount = 0, rbytes = 0, rcount = 0;

static void do_write(lio_fd_t *fd, char *buf, ex_off_t n, ex_off_t off)
{
    if (lio_write(fd, buf, n, off, NULL) != n) { printf("  write failed off=%" PRId64 "\n", off); fails++; }
    wbytes += n; wcount++;
}

static void do_read(lio_fd_t *fd, char *buf, char *want, ex_off_t n, ex_off_t off)
{
    if (lio_read(fd, buf, n, off, NULL) != n) { printf("  read failed off=%" PRId64 "\n", off); fails++; }
    if (memcmp(buf, want + off, n) != 0) { printf("  read data mismatch off=%" PRId64 "\n", off); fails++; }
    rbytes += n; rcount++;
}

#define OPS(i) tbx_atomic_get(lio_gc->cache->stats.op_stats.op[i].submitted), tbx_atomic_get(lio_gc->cache->stats.op_stats.op[i].finished), tbx_atomic_get(lio_gc->cache->stats.op_stats.op[i].errors)

static void cmp(const char *what, ex_off_t got, ex_off_t want)
{
    printf("  %-30s got=%-10" PRId64 " want=%-10" PRId64 " %s\n", what, got, want, (got == want) ? "OK" : "WRONG");
    if (got != want) fails++;
}

int main(int argc, char **argv)
{
    lio_fd_t *fd = NULL;
    lio_path_tuple_t t;
    lio_cache_stats_get_t a, b;
    char *data, *rbuf;
    ex_off_t off, size;
    int i;

    lio_init(&argc, &argv);
    if (argc < 2) { fprintf(stderr, "usage: user_test LIO_COMMON_OPTIONS path\n"); return(1); }
    t = lio_path_resolve(lio_gc->auto_translate, argv[argc-1]);
    printf("cache type=%s n_ppages=%d\n", lio_gc->cache->type, lio_gc->cache->n_ppages);
    lio_gc->cache->min_direct = 1024*1024;

    size = 64*1000 + 300*1024 + BIG;
    data = malloc(size); rbuf = malloc(size);
    for (i=0; i<size; i++) data[i] = 'a' + (i % 26);

    lio_cache_stats_get(lio_gc->cache, &a);
    int64_t rs0, rf0, re0, ws0, wf0, we0, rs1, rf1, re1, ws1, wf1, we1;
    { int64_t v[6] = { OPS(CACHE_OP_SLOT_READ_OP), OPS(CACHE_OP_SLOT_WRITE_OP) }; rs0=v[0]; rf0=v[1]; re0=v[2]; ws0=v[3]; wf0=v[4]; we0=v[5]; }

    //** Small sequential writes, one unaligned multi-page write, and one that goes direct
    gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags("w+"), NULL, &fd, 60));
    if (fd == NULL) { printf("open failed\n"); return(1); }
    for (off=0; off<64*1000; off += 1000) do_write(fd, data + off, 1000, off);
    do_write(fd, data + off, 300*1024, off);
    off += 300*1024;
    do_write(fd, data + off, BIG, off);
    gop_sync_exec(lio_close_gop(fd));

    //** Reopen and read: one read that goes direct and a small one
    fd = NULL;
    gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags("r"), NULL, &fd, 60));
    if (fd == NULL) { printf("reopen failed\n"); return(1); }
    do_read(fd, rbuf, data, 2*1024*1024, 512*1024);
    do_read(fd, rbuf, data, 10000, 0);
    gop_sync_exec(lio_close_gop(fd));

    lio_cache_stats_get(lio_gc->cache, &b);
    { int64_t v[6] = { OPS(CACHE_OP_SLOT_READ_OP), OPS(CACHE_OP_SLOT_WRITE_OP) }; rs1=v[0]; rf1=v[1]; re1=v[2]; ws1=v[3]; wf1=v[4]; we1=v[5]; }
    if (strcmp(lio_gc->cache->type, "direct") != 0) {  //** The direct cache type uses its own op slots
        cmp("read ops started vs finished", rf1 - rf0, rs1 - rs0);
        cmp("write ops started vs finished", wf1 - wf0, ws1 - ws0);
        cmp("read op errors", re1 - re0, 0);
        cmp("write op errors", we1 - we0, 0);
    }
    printf("  write ops    %" PRId64 " for %" PRId64 " lio_write() calls (LIO merges small sequential writes so these needn't match)\n", b.user.write_count - a.user.write_count, wcount);
    cmp("write bytes", b.user.write_bytes - a.user.write_bytes, wbytes);
    printf("  read ops     %" PRId64 " for %" PRId64 " lio_read() calls\n", b.user.read_count - a.user.read_count, rcount);
    cmp("read bytes", b.user.read_bytes - a.user.read_bytes, rbytes);
    printf("  (direct read=%" PRId64 " write=%" PRId64 "  hits=%" PRId64 " misses=%" PRId64 ")\n",
        b.direct.read_bytes - a.direct.read_bytes, b.direct.write_bytes - a.direct.write_bytes,
        b.hit_bytes - a.hit_bytes, b.miss_bytes - a.miss_bytes);

    lio_path_release(&t);
    free(data); free(rbuf);
    printf("RESULT: %s\n", (fails == 0) ? "PASS" : "FAIL");
    lio_shutdown();
    return(fails ? 1 : 0);
}
