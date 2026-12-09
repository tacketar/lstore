//** Checks the partial page (ppages) stats.  Run with ppages turned on, e.g. --ini-hint-replace cache-amp-cluster/ppages=16
//** usage: ppage_test LIO_COMMON_OPTIONS path

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include "lio.h"
#include "cache.h"
#include <signal.h>
#include <tbx/siginfo.h>

static int fails = 0;
static char *data, *rbuf;

#define OP(i) (lio_gc->cache->stats.op_stats.op[i])
typedef struct { int64_t rops, rbytes, wops, wbytes, rtime, wtime, fops, fbytes, ftime, errs; lio_cache_counters_t sum; ex_off_t uw; } snap_t;

static void snap(snap_t *x)
{
    lio_cache_stats_get_t cs;
    lio_cache_stats_get(lio_gc->cache, &cs);
    x->sum = cs.ppages;
    x->uw = cs.user.write_bytes;
    x->rops = tbx_atomic_get(OP(CACHE_OP_SLOT_PPAGES_READ_OP).finished);
    x->rbytes = tbx_atomic_get(OP(CACHE_OP_SLOT_PPAGES_READ_BYTES).finished);
    x->wops = tbx_atomic_get(OP(CACHE_OP_SLOT_PPAGES_WRITE_OP).finished);
    x->wbytes = tbx_atomic_get(OP(CACHE_OP_SLOT_PPAGES_WRITE_BYTES).finished);
    x->rtime = tbx_atomic_get(OP(CACHE_OP_SLOT_PPAGES_IO_DT).submitted);
    x->wtime = tbx_atomic_get(OP(CACHE_OP_SLOT_PPAGES_IO_DT).finished);
    x->fops = tbx_atomic_get(OP(CACHE_OP_SLOT_PPAGES_FLUSH_OP).finished);
    x->fbytes = tbx_atomic_get(OP(CACHE_OP_SLOT_PPAGES_FLUSH_BYTES).finished);
    x->ftime = tbx_atomic_get(OP(CACHE_OP_SLOT_PPAGES_FLUSH_DT).submitted);
    x->errs = tbx_atomic_get(OP(CACHE_OP_SLOT_PPAGES_READ_OP).errors) + tbx_atomic_get(OP(CACHE_OP_SLOT_PPAGES_WRITE_OP).errors) + tbx_atomic_get(OP(CACHE_OP_SLOT_PPAGES_FLUSH_OP).errors);
}

static void cmp(const char *what, int64_t got, int64_t want)
{
    printf("    %-34s got=%-9" PRId64 " want=%-9" PRId64 " %s\n", what, got, want, (got == want) ? "OK" : "WRONG");
    if (got != want) fails++;
}

static void positive(const char *what, int64_t got)
{
    printf("    %-34s got=%-9" PRId64 " want>0    %s\n", what, got, (got > 0) ? "OK" : "WRONG");
    if (got <= 0) fails++;
}

//** Checks one step: the ppage reads/writes it should add, and that the summary counters agree with the op slots
static void step(const char *label, snap_t *a, int64_t rops, int64_t rbytes, int64_t wops, int64_t wbytes)
{
    snap_t b;
    snap(&b);
    printf("%s\n", label);
    cmp("ppage read ops", b.rops - a->rops, rops);
    cmp("ppage read bytes", b.rbytes - a->rbytes, rbytes);
    cmp("ppage write ops", b.wops - a->wops, wops);
    cmp("ppage write bytes", b.wbytes - a->wbytes, wbytes);
    cmp("summary read ops = op slot", b.sum.read_count - a->sum.read_count, b.rops - a->rops);
    cmp("summary read bytes = op slot", b.sum.read_bytes - a->sum.read_bytes, b.rbytes - a->rbytes);
    cmp("summary write ops = op slot", b.sum.write_count - a->sum.write_count, b.wops - a->wops);
    cmp("summary write bytes = op slot", b.sum.write_bytes - a->sum.write_bytes, b.wbytes - a->wbytes);
    if (rops) positive("ppage read time (us)", b.rtime - a->rtime);
    if (wops) positive("ppage write time (us)", b.wtime - a->wtime);
    printf("    (user write bytes this step: %" PRId64 ")\n", b.uw - a->uw);
    *a = b;
}

//** Goes straight to the file's cache segment.  lio_write()/lio_read() go through LIO's stream buffer first, which holds
//** small writes and serves reads from them, so what reaches the cache wouldn't line up with the steps.
static int seg_io(lio_fd_t *fd, int is_write, char *buf, ex_off_t off, ex_off_t n)
{
    ex_tbx_iovec_t iov;
    tbx_tbuf_t tb;
    ex_iovec_single(&iov, off, n);
    tbx_tbuf_single(&tb, n, buf);
    if (is_write) return(gop_sync_exec(segment_write(fd->fh->seg, lio_gc->da, NULL, 1, &iov, &tb, 0, 60)));
    return(gop_sync_exec(segment_read(fd->fh->seg, lio_gc->da, NULL, 1, &iov, &tb, 0, 60)));
}

static void wr(lio_fd_t *fd, ex_off_t off, ex_off_t n)
{
    if (seg_io(fd, 1, data + off, off, n) != OP_STATE_SUCCESS) { printf("  write failed off=%" PRId64 "\n", off); fails++; }
}

static void rd(lio_fd_t *fd, ex_off_t off, ex_off_t n)
{
    memset(rbuf, 0, n);
    if (seg_io(fd, 0, rbuf, off, n) != OP_STATE_SUCCESS) { printf("  read failed off=%" PRId64 "\n", off); fails++; }
    if (memcmp(rbuf, data + off, n) != 0) { printf("  read data mismatch off=%" PRId64 " len=%" PRId64 "\n", off, n); fails++; }
}

int main(int argc, char **argv)
{
    lio_fd_t *fd = NULL;
    lio_path_tuple_t t;
    snap_t a, start;
    ex_off_t ps, size, i, written;

    lio_init(&argc, &argv);
    if (argc < 2) { fprintf(stderr, "usage: ppage_test LIO_COMMON_OPTIONS path\n"); return(1); }
    t = lio_path_resolve(lio_gc->auto_translate, argv[argc-1]);
    if (lio_gc->cache->n_ppages == 0) { printf("ppages are off.  Turn them on with --ini-hint-replace\n"); return(1); }

    gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags("w+"), NULL, &fd, 60));
    if (fd == NULL) { printf("open failed\n"); return(1); }
    ps = ((lio_cache_segment_t *)fd->fh->seg->priv)->page_size;
    printf("n_ppages=%d page_size=%" PRId64 "\n", lio_gc->cache->n_ppages, ps);
    size = 40*ps;
    data = malloc(size); rbuf = malloc(size);
    for (i=0; i<size; i++) data[i] = 'a' + (i % 26);

    snap(&a); start = a;

    wr(fd, 10*ps + 100, 1000);
    step("1. 1000 byte write inside one new page", &a, 0, 0, 1, 1000);
    rd(fd, 10*ps + 100, 1000);
    step("2. read the same 1000 bytes back", &a, 1, 1000, 0, 0);
    wr(fd, 20*ps - 100, 200);
    step("3. 200 byte write across 2 new pages", &a, 0, 0, 1, 200);
    wr(fd, 30*ps + 500, 3*ps);
    step("4. 3 page write starting mid page (ends go to ppages)", &a, 0, 0, 1, ps);
    written = 1000 + 200 + 3*ps;

    gop_sync_exec(lio_close_gop(fd));
    snap(&a);
    printf("5. close flushes the ppages\n");
    positive("flush ops", a.fops - start.fops);
    cmp("flush bytes = ppage write bytes", a.fbytes - start.fbytes, 1000 + 200 + ps);
    positive("flush time (us)", a.ftime - start.ftime);
    cmp("ppage errors", a.errs - start.errs, 0);
    cmp("user write bytes", a.uw - start.uw, written);

    //** Reopen and check the data made it out
    fd = NULL;
    gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags("r"), NULL, &fd, 60));
    if (fd == NULL) { printf("reopen failed\n"); return(1); }
    rd(fd, 10*ps + 100, 1000);
    rd(fd, 20*ps - 100, 200);
    rd(fd, 30*ps + 500, 3*ps);
    gop_sync_exec(lio_close_gop(fd));
    printf("6. data read back after reopen: %s\n", fails ? "see above" : "OK");

    { char sf[4200]; const char *w = getenv("HT_WORK"); snprintf(sf, sizeof(sf), "%s/ppage_siginfo.txt", (w && w[0]) ? w : "."); tbx_siginfo_trigger(SIGUSR1, sf); }  //** Dump the op stats with their labels
    lio_path_release(&t);
    free(data); free(rbuf);
    printf("RESULT: %s (%d wrong)\n", (fails == 0) ? "PASS" : "FAIL", fails);
    lio_shutdown();
    return(fails ? 1 : 0);
}
