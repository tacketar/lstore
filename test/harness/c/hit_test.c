//** Checks the cache hit/miss counters.  Each step prints what it added to the counters and the expected result.
//** usage: hit_test LIO_COMMON_OPTIONS path

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <apr_time.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include "lio.h"
#include "cache.h"

#define FSIZE (4*1024*1024)

static lio_cache_stats_get_t prev;
static int fails = 0;
static char *data, *rbuf;

//** tmode: 'h' all the time should go to hits, 'm' all to misses, '-' either
static void step(const char *label, ex_off_t want_hit, ex_off_t want_miss, char tmode)
{
    lio_cache_stats_get_t cs;
    ex_off_t h, m;
    double ht, mt;
    int ok;

    lio_cache_stats_get(lio_gc->cache, &cs);
    h = cs.hit_bytes - prev.hit_bytes;  m = cs.miss_bytes - prev.miss_bytes;
    ht = (cs.hit_time - prev.hit_time)/1e6;  mt = (cs.miss_time - prev.miss_time)/1e6;
    ok = ((want_hit < 0) || (h == want_hit)) && ((want_miss < 0) || (m == want_miss)) && (ht >= 0) && (ht < 600) && (mt >= 0) && (mt < 600);
    if ((tmode == 'h') && (mt != 0)) ok = 0;
    if ((tmode == 'm') && (ht != 0)) ok = 0;
    printf("%-52s hits=%-8" PRId64 " misses=%-8" PRId64 " hit_time=%.4fs miss_time=%.4fs  expect hits=%" PRId64 " misses=%" PRId64 " time=%c  %s\n",
        label, h, m, ht, mt, want_hit, want_miss, tmode, ok ? "OK" : "WRONG");
    if (!ok) fails++;
    prev = cs;
}

static lio_fd_t *fopen_it(lio_path_tuple_t *t, char *mode)
{
    lio_fd_t *fd = NULL;
    gop_sync_exec(lio_open_gop(t->lc, t->creds, t->path, lio_fopen_flags(mode), NULL, &fd, 60));
    if (fd == NULL) { printf("open failed\n"); exit(1); }
    return(fd);
}

static void check(int got, int want, const char *what)
{
    if (got != want) { printf("  %s returned %d, wanted %d\n", what, got, want); fails++; }
}

int main(int argc, char **argv)
{
    lio_fd_t *fd;
    lio_path_tuple_t t;
    ex_tbx_iovec_t iov[2];
    tbx_tbuf_t tb;
    ex_off_t ps, off, n, L;
    int i;

    lio_init(&argc, &argv);
    if (argc < 2) { fprintf(stderr, "usage: hit_test LIO_COMMON_OPTIONS path\n"); return(1); }
    t = lio_path_resolve(lio_gc->auto_translate, argv[argc-1]);

    data = malloc(FSIZE); rbuf = malloc(FSIZE);
    for (i=0; i<FSIZE; i++) data[i] = 'a' + (i % 26);
    lio_cache_stats_get(lio_gc->cache, &prev);

    //** 1. Sequential write of a new file in odd sized chunks so most writes end mid page past EOF
    fd = fopen_it(&t, "w+");
    ps = ((lio_cache_segment_t *)fd->fh->seg->priv)->page_size;
    printf("page_size=%" PRId64 "\n", ps);
    for (off=0; off<FSIZE; off += n) {
        n = 10000;
        if (off + n > FSIZE) n = FSIZE - off;
        check(lio_write(fd, data + off, n, off, NULL), n, "write");
    }
    step("1. sequential write, new file, 10000 byte chunks", FSIZE, 0, 'h');

    //** 2. Read it back twice.  It's all in the cache.
    check(lio_read(fd, rbuf, FSIZE, 0, NULL), FSIZE, "read");
    if (memcmp(rbuf, data, FSIZE)) { printf("  data mismatch\n"); fails++; }
    step("2. read whole file, all cached", FSIZE, 0, 'h');
    check(lio_read(fd, rbuf, FSIZE, 0, NULL), FSIZE, "read");
    step("   read it again", FSIZE, 0, 'h');
    gop_sync_exec(lio_close_gop(fd));
    step("   close (flushes and drops the pages)", 0, 0, '-');

    //** 3. Reopen so nothing is cached and write into existing data before any read can prefetch it.
    //**    Stay off the file's last page since the segment keeps a copy of it.
    fd = fopen_it(&t, "r+");
    L = ((FSIZE-1)/ps)*ps;                                     //** Start of the last page
    off = L - 6*ps;
    check(lio_write(fd, data + off, 2*ps, off, NULL), 2*ps, "write");
    step("3. overwrite 2 whole uncached pages", 2*ps, 0, 'h');
    off = L - 4*ps + 100;
    check(lio_write(fd, data + off, 50, off, NULL), 50, "write");
    step("   overwrite 50 bytes inside an uncached page", 0, 50, 'm');
    check(lio_write(fd, data + off, 50, off, NULL), 50, "write");
    step("   same 50 bytes again, page now cached", 50, 0, 'h');
    off = L - 2*ps - 100;
    check(lio_write(fd, data + off, 200, off, NULL), 200, "write");
    step("   200 bytes across 2 uncached pages", 0, 200, 'm');

    //** 4. Cold read then warm read of the first 1 MiB
    check(lio_read(fd, rbuf, 1024*1024, 0, NULL), 1024*1024, "read");
    if (memcmp(rbuf, data, 1024*1024)) { printf("  data mismatch\n"); fails++; }
    step("4. cold read of 1 MiB (no expectation)", -1, -1, '-');
    check(lio_read(fd, rbuf, 1024*1024, 0, NULL), 1024*1024, "read");
    step("   warm read of the same 1 MiB", 1024*1024, 0, 'h');

    //** 5. One call with a cached range and a range that goes direct
    lio_gc->cache->min_direct = 1024*1024;
    iov[0].offset = 0;           iov[0].len = 64*1024;          //** cached from step 3
    iov[1].offset = 1024*1024;   iov[1].len = 2*1024*1024;      //** goes direct
    tbx_tbuf_single(&tb, iov[0].len + iov[1].len, rbuf);
    check(lio_read_ex(fd, 2, iov, &tb, 0, NULL), iov[0].len + iov[1].len, "read_ex");
    if (memcmp(rbuf, data, iov[0].len) || memcmp(rbuf + iov[0].len, data + iov[1].offset, iov[1].len)) { printf("  data mismatch\n"); fails++; }
    step("5. one read: 64 KiB cached + 2 MiB direct", 64*1024, 0, 'h');
    lio_gc->cache->min_direct = -1;

    gop_sync_exec(lio_close_gop(fd));
    lio_path_release(&t);
    free(data); free(rbuf);
    printf("RESULT: %s (%d wrong)\n", (fails == 0) ? "PASS" : "FAIL", fails);
    lio_shutdown();
    return(fails ? 1 : 0);
}
