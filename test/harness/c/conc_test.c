//** Several threads each write their own file, bigger than the cache together, at the same time so they end up
//** waiting on each other for cache space.  Then each file is read back and checked.
//** usage: conc_test LIO_COMMON_OPTIONS nthreads path_prefix

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <apr_time.h>
#include <gop/gop.h>
#include <lio/lio.h>

#define FSIZE (16*1024*1024)
#define CHUNK (256*1024)

typedef struct {
    int id;
    char path[4096];
    char *data;
    double dt;
    int bad;
} job_t;

static void fill(char *buf, ex_off_t n, unsigned seed)
{
    ex_off_t i;
    unsigned s = seed;
    for (i=0; i<n; i++) { s = s*1103515245 + 12345; buf[i] = ((s >> 16) % 255) + 1; }
}

static void *writer(void *arg)
{
    job_t *j = (job_t *)arg;
    lio_path_tuple_t t = lio_path_resolve(lio_gc->auto_translate, j->path);
    lio_fd_t *fd = NULL;
    ex_off_t off;
    apr_time_t start = apr_time_now();

    gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags("w+"), NULL, &fd, 60));
    if (fd == NULL) { j->bad++; lio_path_release(&t); return(NULL); }
    for (off=0; off<FSIZE; off+=CHUNK) {
        if (lio_write(fd, j->data+off, CHUNK, off, NULL) != CHUNK) { j->bad++; break; }
    }
    if (gop_sync_exec(lio_close_gop(fd)) != OP_STATE_SUCCESS) j->bad++;
    j->dt = apr_time_as_msec(apr_time_now() - start) / 1000.0;
    lio_path_release(&t);
    return(NULL);
}

int main(int argc, char **argv)
{
    int n, i, bad = 0;
    job_t *jobs;
    pthread_t *th;
    char *buf;
    apr_time_t start;

    lio_init(&argc, &argv);
    if (argc < 3) { fprintf(stderr, "usage: conc_test LIO_COMMON_OPTIONS nthreads path_prefix\n"); return(1); }
    n = atoi(argv[argc-2]);
    jobs = calloc(n, sizeof(job_t));
    th = calloc(n, sizeof(pthread_t));
    for (i=0; i<n; i++) {
        jobs[i].id = i;
        snprintf(jobs[i].path, sizeof(jobs[i].path), "%s%d.tmp", argv[argc-1], i);
        jobs[i].data = malloc(FSIZE);
        fill(jobs[i].data, FSIZE, 500+i);
    }

    start = apr_time_now();
    for (i=0; i<n; i++) pthread_create(&th[i], NULL, writer, &jobs[i]);
    for (i=0; i<n; i++) pthread_join(th[i], NULL);
    printf("  %d writers done in %.1fs (slowest %.1fs)\n", n, apr_time_as_msec(apr_time_now() - start) / 1000.0,
        ({ double m = 0; for (i=0; i<n; i++) if (jobs[i].dt > m) m = jobs[i].dt; m; }));

    buf = malloc(FSIZE);
    for (i=0; i<n; i++) {
        lio_path_tuple_t t = lio_path_resolve(lio_gc->auto_translate, jobs[i].path);
        lio_fd_t *fd = NULL;
        gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags("r"), NULL, &fd, 60));
        memset(buf, 0, FSIZE);
        if ((fd == NULL) || (lio_size(fd) != FSIZE) || (lio_read(fd, buf, FSIZE, 0, NULL) != FSIZE) || (memcmp(buf, jobs[i].data, FSIZE) != 0)) jobs[i].bad++;
        if (fd) gop_sync_exec(lio_close_gop(fd));
        lio_path_release(&t);
        if (jobs[i].bad) { printf("  file %d BAD\n", i); bad++; }
        free(jobs[i].data);
    }
    printf("  read back %d files: %s\n", n, (bad == 0) ? "all ok" : "BAD");
    printf("RESULT: %s\n", (bad == 0) ? "PASS" : "FAIL");
    free(buf); free(jobs); free(th);
    lio_shutdown();
    return((bad == 0) ? 0 : 1);
}
