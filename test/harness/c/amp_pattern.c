//** Measures how the amp cache handles different read patterns.
//** usage: amp_pattern LIO_COMMON_OPTIONS path create size
//**        amp_pattern LIO_COMMON_OPTIONS path seq    reqsize
//**        amp_pattern LIO_COMMON_OPTIONS path rand   reqsize total_bytes
//**        amp_pattern LIO_COMMON_OPTIONS path multi  reqsize nstreams      (each stream reads its own slice sequentially)
//**        amp_pattern LIO_COMMON_OPTIONS path interleave reqsize nstreams  (one thread round-robins nstreams sequential cursors)
//** Each read run opens the file fresh, so it starts with nothing cached.

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <apr_time.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include "lio.h"
#include "cache.h"
#include "cache/amp.h"

static lio_fd_t *gfd;
static ex_off_t gsize, greq;
static int gerr = 0;

typedef struct { ex_off_t lo, hi; } slice_t;

static void *stream_fn(void *arg)
{
    slice_t *sl = (slice_t *)arg;
    char *buf = malloc(greq);
    ex_off_t off, n;
    for (off=sl->lo; off<sl->hi; off += greq) {
        n = (off + greq > sl->hi) ? sl->hi - off : greq;
        if (lio_read(gfd, buf, n, off, NULL) != n) __sync_fetch_and_add(&gerr, 1);
    }
    free(buf);
    return(NULL);
}

int main(int argc, char **argv)
{
    lio_path_tuple_t t;
    lio_cache_stats_get_t a, b;
    lio_cache_amp_t *cp;
    char *mode, *buf;
    ex_off_t off, n, total, i, nstreams, ur, sr, h, m, unused;
    apr_time_t start;
    double dt;
    pthread_t th[64];
    slice_t sl[64];
    ex_off_t cur[64];
    ex_off_t psize;

    lio_init(&argc, &argv);
    if (argc < 4) { fprintf(stderr, "see the usage at the top of amp_pattern.c\n"); return(1); }
    t = lio_path_resolve(lio_gc->auto_translate, argv[1]);
    mode = argv[2];
    greq = atoll(argv[3]);

    if (strcmp(mode, "create") == 0) {
        total = greq;
        buf = malloc(1024*1024);
        for (i=0; i<1024*1024; i++) buf[i] = 'a' + (i % 26);
        gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags("w+"), NULL, &gfd, 60));
        if (!gfd) { printf("open failed\n"); return(1); }
        for (off=0; off<total; off += 1024*1024) if (lio_write(gfd, buf, 1024*1024, off, NULL) != 1024*1024) gerr++;
        gop_sync_exec(lio_close_gop(gfd));
        printf("created %" PRId64 " bytes errors=%d\n", total, gerr);
        free(buf); lio_path_release(&t); lio_shutdown();
        return(gerr);
    }

    cp = (lio_cache_amp_t *)lio_gc->cache->fn.priv;
    gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags("r"), NULL, &gfd, 60));
    if (!gfd) { printf("open failed\n"); return(1); }
    gsize = lio_size(gfd);
    psize = ((lio_cache_segment_t *)gfd->fh->seg->priv)->page_size;

    lio_cache_stats_get(lio_gc->cache, &a);
    start = apr_time_now();
    total = 0;
    if (strcmp(mode, "seq") == 0) {
        sl[0].lo = 0; sl[0].hi = gsize;
        stream_fn(&sl[0]);
        total = gsize;
    } else if (strcmp(mode, "rand") == 0) {
        total = atoll(argv[4]);
        buf = malloc(greq);
        srandom(12345);
        for (i=0; i<total; i += greq) {
            off = ((ex_off_t)random() * 7919 + random()) % (gsize / greq);
            off *= greq;
            if (lio_read(gfd, buf, greq, off, NULL) != greq) gerr++;
        }
        free(buf);
    } else if (strcmp(mode, "multi") == 0) {
        nstreams = atoll(argv[4]);
        for (i=0; i<nstreams; i++) {
            sl[i].lo = (gsize / nstreams) * i; sl[i].hi = (i == nstreams-1) ? gsize : (gsize / nstreams) * (i+1);
            pthread_create(&th[i], NULL, stream_fn, &sl[i]);
        }
        for (i=0; i<nstreams; i++) pthread_join(th[i], NULL);
        total = gsize;
    } else if (strcmp(mode, "interleave") == 0) {
        nstreams = atoll(argv[4]);
        buf = malloc(greq);
        for (i=0; i<nstreams; i++) cur[i] = (gsize / nstreams) * i;
        for (off=0; off < gsize; ) {
            for (i=0; i<nstreams; i++) {
                ex_off_t end = (i == nstreams-1) ? gsize : (gsize / nstreams) * (i+1);
                if (cur[i] >= end) continue;
                n = (cur[i] + greq > end) ? end - cur[i] : greq;
                if (lio_read(gfd, buf, n, cur[i], NULL) != n) gerr++;
                cur[i] += n; off += n;
            }
        }
        free(buf);
        total = gsize;
    }
    dt = (apr_time_now() - start) / 1e6;
    lio_cache_stats_get(lio_gc->cache, &b);
    gop_sync_exec(lio_close_gop(gfd));

    ur = b.user.read_bytes - a.user.read_bytes;
    sr = b.system.read_bytes - a.system.read_bytes;
    h = b.hit_bytes - a.hit_bytes;
    m = b.miss_bytes - a.miss_bytes;
    unused = b.unused_bytes - a.unused_bytes;
    printf("%-10s req=%-8" PRId64 " %s  user_read=%6.1fMi backend_read=%6.1fMi (x%.2f)  hits=%5.1f%%  unused=%6.1fMi  %5.1fs %6.1fMi/s  miss_time=%.1fs errors=%d\n",
        mode, greq, (argc > 4) ? argv[4] : "", ur/1048576.0, sr/1048576.0, (ur > 0) ? (double)sr/ur : 0, (h+m > 0) ? 100.0*h/(h+m) : 0, unused/1048576.0,
        dt, ur/1048576.0/dt, (b.miss_time - a.miss_time)/1e6, gerr);
    printf("           config: max_bytes=%" PRId64 " max_streams=%d async_prefetch_threshold=%" PRId64 " min_prefetch=%" PRId64 " max_fetch_size=%" PRId64 " page_size=%" PRId64 "\n",
        cp->max_bytes, cp->max_streams, cp->async_prefetch_threshold, cp->min_prefetch_size, lio_gc->cache->max_fetch_size, psize);
    lio_path_release(&t);
    lio_shutdown();
    return(gerr);
}
