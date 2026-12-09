//** Writers keep writing and closing files (each close destroys the file's cache segment) while a poller reads the
//** cache-wide totals and counts every time one goes down.  The totals only ever grow, so any drop is the stats dip.
//** usage: stats_test LIO_COMMON_OPTIONS nwriters seconds path_prefix

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <apr_time.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include "lio.h"
#include "cache.h"

#define FSIZE (2*1024*1024)

static volatile int done = 0;
static char *prefix;
static int bad_io = 0;

static void *writer(void *arg)
{
    int id = (int)(long)arg, k = 0;
    char path[4096], *data = malloc(FSIZE);
    memset(data, 'a' + id, FSIZE);
    while (!done) {
        snprintf(path, sizeof(path), "%s%d.tmp", prefix, id);
        lio_path_tuple_t t = lio_path_resolve(lio_gc->auto_translate, path);
        lio_fd_t *fd = NULL;
        gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags("w+"), NULL, &fd, 60));
        if (fd == NULL) { __sync_fetch_and_add(&bad_io, 1); lio_path_release(&t); break; }
        if (lio_write(fd, data, FSIZE, 0, NULL) != FSIZE) __sync_fetch_and_add(&bad_io, 1);
        if (gop_sync_exec(lio_close_gop(fd)) != OP_STATE_SUCCESS) __sync_fetch_and_add(&bad_io, 1);
        lio_path_release(&t);
        k++;
    }
    free(data);
    return((void *)(long)k);
}

int main(int argc, char **argv)
{
    int n, i, secs, files = 0;
    long polls = 0, dips = 0;
    ex_off_t prev_wb = 0, prev_wc = 0, max_drop = 0;
    lio_cache_stats_get_t cs;
    pthread_t *th;
    apr_time_t end;
    void *ret;

    lio_init(&argc, &argv);
    if (argc < 4) { fprintf(stderr, "usage: stats_test LIO_COMMON_OPTIONS nwriters seconds path_prefix\n"); return(1); }
    n = atoi(argv[argc-3]);
    secs = atoi(argv[argc-2]);
    prefix = argv[argc-1];

    th = calloc(n, sizeof(pthread_t));
    for (i=0; i<n; i++) pthread_create(&th[i], NULL, writer, (void *)(long)i);

    end = apr_time_now() + apr_time_from_sec(secs);
    while (apr_time_now() < end) {
        lio_cache_stats_get(lio_gc->cache, &cs);
        polls++;
        if ((cs.user.write_bytes < prev_wb) || (cs.user.write_count < prev_wc)) {
            dips++;
            if ((prev_wb - cs.user.write_bytes) > max_drop) max_drop = prev_wb - cs.user.write_bytes;
        }
        prev_wb = cs.user.write_bytes;
        prev_wc = cs.user.write_count;
    }
    done = 1;
    for (i=0; i<n; i++) { pthread_join(th[i], &ret); files += (int)(long)ret; }

    lio_cache_stats_get(lio_gc->cache, &cs);
    printf("  final user write total=%" PRId64 " expected=%" PRId64 " (%s)\n", cs.user.write_bytes, (ex_off_t)files*FSIZE, (cs.user.write_bytes == (ex_off_t)files*FSIZE) ? "match" : "MISMATCH");
    if (cs.user.write_bytes != (ex_off_t)files*FSIZE) bad_io++;
    printf("  %d files written and closed, %ld polls, %ld drops in the totals (largest %" PRId64 " bytes), io errors=%d\n", files, polls, dips, max_drop, bad_io);
    printf("RESULT: %s\n", ((dips == 0) && (bad_io == 0)) ? "PASS" : "FAIL");
    free(th);
    lio_shutdown();
    return(((dips == 0) && (bad_io == 0)) ? 0 : 1);
}
