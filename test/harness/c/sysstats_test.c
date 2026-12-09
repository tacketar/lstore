//** Checks the cache's "system" counters: writing and closing a file should count each page flushed once, and reading
//** it back cold should count each page loaded once.
//** usage: sysstats_test LIO_COMMON_OPTIONS lio_file

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <gop/gop.h>
#include <lio/cache.h>
#include <lio/lio.h>
#include "cache.h"
#include "lio.h"     //** Internal: lio_fd_t and lio_file_handle_t

#define FSIZE 3000000   //** Above dev2's 1 MiB small file limit so it lives in the segment, and well under the 20 MiB cache

static int bad = 0;

static void delta(const char *label, lio_cache_stats_get_t *a, lio_cache_stats_get_t *b, ex_off_t want_rbytes, ex_off_t want_wbytes)
{
    ex_off_t rc = b->system.read_count - a->system.read_count, rb = b->system.read_bytes - a->system.read_bytes;
    ex_off_t wc = b->system.write_count - a->system.write_count, wb = b->system.write_bytes - a->system.write_bytes;
    ex_off_t ub = (b->user.read_bytes - a->user.read_bytes) + (b->user.write_bytes - a->user.write_bytes);
    int ok = (rb == want_rbytes) && (wb == want_wbytes);
    printf("  %-22s system read: %" PRId64 " ops %" PRId64 " bytes (want %" PRId64 ")  system write: %" PRId64 " ops %" PRId64 " bytes (want %" PRId64 ")  user bytes: %" PRId64 "  %s\n",
        label, rc, rb, want_rbytes, wc, wb, want_wbytes, ub, (ok) ? "ok" : "BAD");
    if (!ok) bad++;
}

int main(int argc, char **argv)
{
    lio_path_tuple_t tuple;
    lio_fd_t *fd = NULL;
    lio_cache_stats_get_t s0, s1, s2;
    ex_off_t page_size, pages_bytes, i;
    char *data, *buf;

    lio_init(&argc, &argv);
    if (argc < 2) { fprintf(stderr, "usage: sysstats_test LIO_COMMON_OPTIONS lio_file\n"); return(1); }
    tuple = lio_path_resolve(lio_gc->auto_translate, argv[argc-1]);

    data = malloc(FSIZE); buf = malloc(FSIZE);
    for (i=0; i<FSIZE; i++) data[i] = (i*7) % 253;

    //** Write it and close, which flushes every page once
    lio_cache_stats_get(lio_gc->cache, &s0);
    gop_sync_exec(lio_open_gop(tuple.lc, tuple.creds, tuple.path, lio_fopen_flags("w+"), NULL, &fd, 60));
    if (fd == NULL) { fprintf(stderr, "open failed\n"); return(2); }
    page_size = ((lio_cache_segment_t *)fd->fh->seg->priv)->page_size;
    pages_bytes = ((FSIZE + page_size - 1) / page_size) * page_size;
    printf("  page_size=%" PRId64 " file=%d bytes = %" PRId64 " bytes of pages\n", page_size, FSIZE, pages_bytes);
    if (lio_write(fd, data, FSIZE, 0, NULL) != FSIZE) { printf("  write FAILED\n"); bad++; }
    if (gop_sync_exec(lio_close_gop(fd)) != OP_STATE_SUCCESS) { printf("  close FAILED\n"); bad++; }
    lio_cache_stats_get(lio_gc->cache, &s1);
    delta("write + close:", &s0, &s1, 0, pages_bytes);

    //** Read it back.  The segment was destroyed at close, so every page comes from the child
    fd = NULL;
    gop_sync_exec(lio_open_gop(tuple.lc, tuple.creds, tuple.path, lio_fopen_flags("r"), NULL, &fd, 60));
    if (fd == NULL) { fprintf(stderr, "reopen failed\n"); return(2); }
    if (lio_read(fd, buf, FSIZE, 0, NULL) != FSIZE) { printf("  read FAILED\n"); bad++; }
    if (memcmp(buf, data, FSIZE) != 0) { printf("  data MISMATCH\n"); bad++; }
    gop_sync_exec(lio_close_gop(fd));
    lio_cache_stats_get(lio_gc->cache, &s2);
    delta("cold read + close:", &s1, &s2, pages_bytes, 0);

    printf("RESULT: %s\n", (bad == 0) ? "PASS" : "FAIL");
    free(data); free(buf);
    lio_path_release(&tuple);
    lio_shutdown();
    return((bad == 0) ? 0 : 1);
}
