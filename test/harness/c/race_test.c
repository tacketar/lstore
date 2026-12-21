//** Reproduces suspected races in lio_base_rw.c and lio_core_io.c
//** usage: race_test LIO_COMMON_OPTIONS path mode [n]
#define LSTORE_HACK_EXPORT   //** Like liblio, so the skiplist structs are there.  dupseg walks the cache's list of segments
#include <stdio.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>
#include <dlfcn.h>
#include <apr_time.h>
#include <gop/gop.h>
#include <gop/opque.h>
#include <lio/lio.h>
#include "lio.h"
#include "cache.h"

static const char *ht_env(const char *k, const char *def) { const char *v = getenv(k); return((v && v[0]) ? v : def); }   //** Harness settings from env.sh
static lio_path_tuple_t t;
#define KI 1024LL
#define MI (1024LL*1024)

//** Interposes gop_mark_completed().  When wq_delay is set the WQ thread sleeps right after it completes an op, which
//** is what being descheduled there would look like.  Only calls that come from liblio are delayed.
static int wq_delay = 0;
void gop_mark_completed(gop_op_generic_t *gop, gop_op_status_t status)
{
    static void (*real)(gop_op_generic_t *, gop_op_status_t) = NULL;
    Dl_info info;
    if (!real) real = dlsym(RTLD_NEXT, "gop_mark_completed");
    real(gop, status);
    if (wq_delay && dladdr(__builtin_return_address(0), &info) && info.dli_fname && strstr(info.dli_fname, "liblio")) usleep(wq_delay);
}

static lio_fd_t *fopen_lio(const char *mode)
{
    lio_fd_t *fd = NULL;
    gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags(mode), NULL, &fd, 60));
    if (!fd) { printf("open(%s) failed\n", mode); exit(1); }
    return(fd);
}
static int fclose_lio(lio_fd_t *fd) { return(gop_sync_exec(lio_close_gop(fd))); }
static lio_fd_t *open_at(const char *path, int flags)   //** Like fopen_lio but any path and the full LIO flags
{
    lio_fd_t *fd = NULL;
    gop_sync_exec(lio_open_gop(t.lc, t.creds, (char *)path, flags, NULL, &fd, 60));
    if (!fd) { printf("open(%s) failed\n", path); exit(1); }
    return(fd);
}

static void fill(char c, ex_off_t size)   //** Makes a fresh file
{
    char *b = malloc(size);
    lio_fd_t *fd = fopen_lio("w+");
    memset(b, c, size);
    if (lio_write(fd, b, size, 0, NULL) != size) printf("fill write failed\n");
    fclose_lio(fd);
    free(b);
}

//** --- 1. write vs flush on a file kept in metadata
static apr_time_t flush_dt = 0;
static void *flush_thread(void *arg) { apr_time_t s = apr_time_now(); long e = gop_sync_exec(lio_flush_gop((lio_fd_t *)arg, 0, -1)); flush_dt += apr_time_now() - s; return((void *)e); }

static int wait_us = 3000;
static void flush_test(int n, int overlap)
{
    char want[32], got[32];
    int i, lost = 0, errs = 0, other = 0;
    void *fe;
    pthread_t th;
    lio_fd_t *fd;
    fill('x', 1000);
    for (i=0; i<n; i++) {
        fd = fopen_lio("r+");
        snprintf(want, sizeof(want), "base%011d", i);
        if (lio_write(fd, want, 16, 0, NULL) != 16) errs++;
        pthread_create(&th, NULL, flush_thread, fd);
        if (!overlap) pthread_join(th, &fe);      //** Control: same calls, but the flush has finished first
        usleep(random() % wait_us);
        snprintf(want, sizeof(want), "NEW %011d", i);
        if (lio_write(fd, want, 16, 0, NULL) != 16) errs++;
        if (overlap) pthread_join(th, &fe);
        if ((long)fe != OP_STATE_SUCCESS) errs++;
        if (gop_sync_exec(lio_flush_gop(fd, 0, -1)) != OP_STATE_SUCCESS) errs++;   //** fsync() after the write
        if (fclose_lio(fd) != OP_STATE_SUCCESS) errs++;
        fd = fopen_lio("r");
        memset(got, 0, sizeof(got));
        if (lio_read(fd, got, 16, 0, NULL) != 16) errs++;
        fclose_lio(fd);
        if (memcmp(got, want, 16) != 0) { if (strncmp(got, "base", 4) == 0) lost++; else other++; }
    }
    printf("(average flush took %.2f ms) ", flush_dt/1000.0/n); flush_dt = 0;
    printf("write/flush %-12s: %d of %d acknowledged writes LOST after fsync+close (other mismatch=%d, calls that returned an error=%d)\n", overlap ? "overlapping" : "control", lost, n, other, errs);
}

//** --- 2. stream buffer
static ex_off_t count_bad(char *b, ex_off_t lo, ex_off_t hi, char c, ex_off_t *first)
{
    ex_off_t i, bad = 0;
    *first = -1;
    for (i=lo; i<hi; i++) if (b[i] != c) { if (*first < 0) *first = i; bad++; }
    return(bad);
}

static void stream_seq()
{
    char *b = malloc(8*MI), *w = malloc(2*MI);
    ex_off_t bad, first;
    lio_fd_t *fd;
    fill('A', 8*MI);
    fd = fopen_lio("r+");
    printf("stream buffer: %s", fd->fh->stream ? "on" : "OFF"); if (fd->fh->stream) printf(" max_size=" XOT, fd->fh->stream->max_size); printf("\n");
    lio_read(fd, b, 4*KI, 0, NULL);
    memset(w, 'B', 2*MI);
    lio_write(fd, w, 2*MI, 512*KI, NULL);
    lio_read(fd, b, 4*KI, 512*KI, NULL);
    bad = count_bad(b, 0, 4*KI, 'B', &first);
    printf("stream 1 thread: read 4K after writing it: %" PRId64 " of 4096 bytes stale%s\n", bad, bad ? " (got the old 'A')" : "");
    memset(w, 'C', 4*KI);
    lio_write(fd, w, 4*KI, 0, NULL);
    fclose_lio(fd);
    fd = fopen_lio("r");
    lio_read(fd, b, 8*MI, 0, NULL);
    bad = count_bad(b, 512*KI, 2560*KI, 'B', &first);
    printf("stream 1 thread: after close, %" PRId64 " of 2097152 bytes of the big write are wrong, first at %" PRId64 "%s\n", bad, first, bad ? " <-- CORRUPT" : "");
    fclose_lio(fd);
    free(b); free(w);
}

static pthread_barrier_t bar;
static lio_fd_t *sfd;
static void *small_writer(void *arg)
{
    char b[4096]; int i;
    memset(b, 'C', sizeof(b));
    pthread_barrier_wait(&bar);
    for (i=0; i<64; i++) if (lio_write(sfd, b, 4096, i*4096, NULL) != 4096) printf("small write failed\n");
    return(NULL);
}
static void *big_writer(void *arg)
{
    char *b = malloc(2*MI);
    memset(b, 'B', 2*MI);
    pthread_barrier_wait(&bar);
    if (lio_write(sfd, b, 2*MI, 512*KI, NULL) != 2*MI) printf("big write failed\n");
    free(b);
    return(NULL);
}
static void stream_conc(int n)
{
    char *b = malloc(8*MI);
    ex_off_t bad, first; int i, nbad = 0;
    pthread_t a, c;
    for (i=0; i<n; i++) {
        fill('A', 4*MI);
        sfd = fopen_lio("r+");
        lio_read(sfd, b, 4*KI, 0, NULL);
        pthread_barrier_init(&bar, NULL, 2);
        pthread_create(&a, NULL, small_writer, NULL); pthread_create(&c, NULL, big_writer, NULL);
        pthread_join(a, NULL); pthread_join(c, NULL);
        fclose_lio(sfd);
        sfd = fopen_lio("r");
        lio_read(sfd, b, 4*MI, 0, NULL);
        bad = count_bad(b, 512*KI, 2560*KI, 'B', &first);
        if (bad) nbad++;
        fclose_lio(sfd);
    }
    printf("stream 2 threads, ranges don't overlap: %d of %d runs corrupted the other thread's data\n", nbad, n);
    free(b);
}

//** --- 3. WQ
static void wq_close(int n, int delay)
{
    lio_fd_t *fd; char b[4096]; int i;
    fill('A', 4*MI);
    wq_delay = delay;
    for (i=0; i<n; i++) {
        fd = fopen_lio("r"); lio_wq_enable(fd, 64);
        if (lio_read(fd, b, 4096, 0, NULL) != 4096) printf("read failed\n");
        fclose_lio(fd);
    }
    wq_delay = 0;
    usleep(2*delay);
    printf("WQ read then close x%d delay=%d: finished without a fault\n", n, delay);
}

//** --- 4. append
static void *append_thread(void *arg)
{
    lio_fd_t *fd = fopen_lio("a+"); char b[1000]; int i; (void)arg;
    memset(b, 'a', sizeof(b));
    pthread_barrier_wait(&bar);
    for (i=0; i<100; i++) if (lio_write(fd, b, 1000, 0, NULL) != 1000) printf("append failed\n");
    fclose_lio(fd);
    return(NULL);
}
static void append_test(int nt)
{
    pthread_t th[16]; int i; lio_fd_t *fd;
    fd = fopen_lio("w+"); fclose_lio(fd);
    pthread_barrier_init(&bar, NULL, nt);
    for (i=0; i<nt; i++) pthread_create(&th[i], NULL, append_thread, NULL);
    for (i=0; i<nt; i++) pthread_join(th[i], NULL);
    fd = fopen_lio("r");
    printf("append with %d threads: %d bytes acknowledged, file is %" PRId64 " bytes\n", nt, nt*100*1000, lio_size(fd));
    fclose_lio(fd);
}

//** --- 5. concurrent shrinking truncates vs I/O
static int stop = 0;
static long n_trunc[16], n_io, n_iobad; static apr_time_t max_trunc[16];
static void *trunc_thread(void *arg)
{
    long me = (long)arg;
    while (!__atomic_load_n(&stop, __ATOMIC_RELAXED)) { apr_time_t s0 = apr_time_now(); gop_sync_exec(lio_truncate_gop(sfd, 100000)); s0 = apr_time_now() - s0; if (s0 > max_trunc[me]) max_trunc[me] = s0; __sync_fetch_and_add(&n_trunc[me], 1); }
    return(NULL);
}
static void *io_thread(void *arg)
{
    char *b = malloc(256*KI); unsigned s = (long)arg;
    memset(b, 'w', 256*KI);
    while (!__atomic_load_n(&stop, __ATOMIC_RELAXED)) { if (lio_write(sfd, b, 256*KI, 1*MI + (rand_r(&s) % 12)*256*KI, NULL) != 256*KI) __sync_fetch_and_add(&n_iobad, 1); __sync_fetch_and_add(&n_io, 1); }
    return(NULL);
}
static void trunc_test(int secs, int nt)
{
    pthread_t th[16], io[8]; long i; int s, nstuck;
    fill('A', 4*MI);
    sfd = fopen_lio("r+");
    for (i=0; i<4; i++) pthread_create(&io[i], NULL, io_thread, (void *)(i+1));
    for (i=0; i<nt; i++) pthread_create(&th[i], NULL, trunc_thread, (void *)i);
    sleep(secs);
    __atomic_store_n(&stop, 1, __ATOMIC_RELAXED);   //** Everyone finishes the op they're on and leaves.  Anyone who can't is hung
    for (s=0; s<40; s++) {
        sleep(1);
        nstuck = 0;
        for (i=0; i<nt; i++) if (th[i] && pthread_tryjoin_np(th[i], NULL) == 0) th[i] = 0;
        int all = 1; for (i=0; i<nt; i++) if (th[i]) all = 0;
        if (all) break;
    }
    nstuck = 0; for (i=0; i<nt; i++) if (th[i]) nstuck++;
    printf("truncate with %d threads: truncates done:", nt); for (i=0; i<nt; i++) printf(" %ld", n_trunc[i]);
    printf("  writes=%ld failed=%ld\n   %d truncate threads still stuck 40s after everything stopped. fh: adjust_tier_pending=%d in_flight=%d data_size=" XOT "\n", n_io, n_iobad, nstuck, sfd->fh->adjust_tier_pending, sfd->fh->in_flight, sfd->fh->data_size);
    { apr_time_t mx = 0; for (i=0; i<nt; i++) if (max_trunc[i] > mx) mx = max_trunc[i]; printf("   longest truncate that finished: %.2fs\n", mx/1000000.0); }
    fflush(stdout);
    if (nstuck) { char c[4400]; snprintf(c, sizeof(c), "gdb -p %d -batch -ex 'thread apply all bt 12' > %s/trunc_bt.txt 2>/dev/null", getpid(), ht_env("HT_WORK", ".")); if (system(c)) {} _exit(3); }
    for (i=0; i<4; i++) pthread_join(io[i], NULL);
    fclose_lio(sfd);
}

//** --- 6. The other ways data changes underneath the stream buffer
static int nfail = 0;
static void check(const char *what, int ok, const char *fmt, ...)
{
    va_list ap; va_start(ap, fmt);
    printf("  %-58s %s  ", what, ok ? "OK   " : "WRONG"); vprintf(fmt, ap); printf("\n"); va_end(ap);
    if (!ok) nfail++;
}
static void check_bytes(const char *what, lio_fd_t *fd, ex_off_t off, ex_off_t len, char c)
{
    char *b = calloc(1, len); ex_off_t first, bad; int n = lio_read(fd, b, len, off, NULL);
    bad = count_bad(b, 0, len, c, &first);
    check(what, (bad == 0) && (n == len), "read=%d bad=%" PRId64 " want='%c' got='%c'", n, bad, c ? c : '0', (bad && b[first]) ? b[first] : (bad ? '0' : (c ? c : '0')));
    free(b);
}
static void pw(lio_fd_t *fd, char c, ex_off_t len, ex_off_t off)
{
    char *b = malloc(len); memset(b, c, len);
    if (lio_write(fd, b, len, off, NULL) != len) { printf("  write failed off=%" PRId64 "\n", off); nfail++; }
    free(b);
}
static void stream_paths()
{
    lio_fd_t *fd, *sfd2; char b[4096], *big = malloc(4*MI); ex_tbx_iovec_t iov[2]; tbx_tbuf_t tb; ex_off_t first, bad;
    lio_path_tuple_t t0 = t; char p2[1024]; int e;

    fill('A', 8*MI); fd = fopen_lio("r+");
    printf("stream buffer is %s\n", fd->fh->stream ? "on" : "off");
    lio_read(fd, b, 4096, 0, NULL); pw(fd, 'B', 2*MI, 512*KI);
    check_bytes("large write, then read it", fd, 512*KI, 4096, 'B');
    pw(fd, 'C', 4096, 0); fclose_lio(fd); fd = fopen_lio("r");
    check_bytes("large write, small write next to it, close", fd, 512*KI, 2*MI, 'B'); fclose_lio(fd);

    fill('A', 8*MI); fd = fopen_lio("r+"); lio_read(fd, b, 4096, 6*MI, NULL); gop_sync_exec(lio_truncate_gop(fd, 3*MI));
    check("truncate with the buffer past the new end: size", lio_size(fd) == 3*MI, "size=%" PRId64, lio_size(fd));
    fclose_lio(fd); fd = fopen_lio("r"); check("   size after reopen", lio_size(fd) == 3*MI, "size=%" PRId64, lio_size(fd)); fclose_lio(fd);

    fill('A', 8*MI); fd = fopen_lio("r+"); pw(fd, 'D', 4096, 6*MI); gop_sync_exec(lio_truncate_gop(fd, 3*MI));
    check("truncate with dirty data past the new end: size", lio_size(fd) == 3*MI, "size=%" PRId64, lio_size(fd));
    fclose_lio(fd); fd = fopen_lio("r"); check("   size after reopen", lio_size(fd) == 3*MI, "size=%" PRId64, lio_size(fd)); fclose_lio(fd);

    fill('A', 8*MI); fd = fopen_lio("r+"); lio_read(fd, b, 4096, 0, NULL); gop_sync_exec(lio_truncate_gop(fd, 500*KI));
    pw(fd, 'B', 100*KI, 0); pw(fd, 'C', 2*MI, 1*MI);
    check_bytes("shrink to metadata, rewrite, grow back: read", fd, 0, 4096, 'B');
    pw(fd, 'D', 4096, 200*KI); fclose_lio(fd); fd = fopen_lio("r"); check_bytes("   after close", fd, 0, 100*KI, 'B'); fclose_lio(fd);

    fill('A', 8*MI); fd = fopen_lio("r"); lio_read(fd, b, 4096, 7*MI+1, NULL);
    check("read that ends the buffer at EOF: size", lio_size(fd) == 8*MI, "size=%" PRId64, lio_size(fd)); fclose_lio(fd);

    fill('A', 8*MI); fd = fopen_lio("r+"); pw(fd, 'D', 4096, 0);
    tbx_tbuf_single(&tb, 4096+2*MI, big); ex_iovec_single(&iov[0], 0, 4096); ex_iovec_single(&iov[1], 2*MI, 2*MI); memset(big, 0, 4*MI);
    e = gop_sync_exec(lio_read_ex_gop(fd, 2, iov, &tb, 0, NULL)); bad = count_bad(big, 0, 4096, 'D', &first);
    check("2 range read, small (dirty) then large", (e == OP_STATE_SUCCESS) && (bad == 0), "bad=%" PRId64, bad);
    memset(big, 'E', 4*MI); ex_iovec_single(&iov[0], 2*MI, 2*MI); ex_iovec_single(&iov[1], 0, 4096); pw(fd, 'D', 4096, 0);
    e = gop_sync_exec(lio_write_ex_gop(fd, 2, iov, &tb, 0, NULL)); fclose_lio(fd); fd = fopen_lio("r");
    check_bytes("2 range write, large then small (over dirty)", fd, 0, 4096, 'E'); fclose_lio(fd);

    //** Copies.  The 2nd file is the other end
    snprintf(p2, sizeof(p2), "%s.2", t.path);
    fill('A', 8*MI); t.path = p2; fill('S', 8*MI); sfd2 = fopen_lio("r"); t = t0;
    fd = fopen_lio("r+"); lio_read(fd, b, 4096, 0, NULL);
    e = gop_sync_exec(lio_cp_lio2lio_gop(sfd2, fd, 0, NULL, 0, 0, 4*MI, LIO_COPY_INDIRECT, NULL));
    if (e != OP_STATE_SUCCESS) { printf("  copy failed\n"); nfail++; }
    check_bytes("copy over data in the buffer: read", fd, 0, 4096, 'S'); pw(fd, 'C', 4096, 0);
    fclose_lio(fd); fclose_lio(sfd2); fd = fopen_lio("r"); check_bytes("   after a small write and close", fd, 4096, 1*MI, 'S'); fclose_lio(fd);

    fill('A', 8*MI); fd = fopen_lio("r+"); pw(fd, 'D', 4096, 0); t.path = p2; sfd2 = fopen_lio("r+"); t = t0;
    e = gop_sync_exec(lio_cp_lio2lio_gop(fd, sfd2, 0, NULL, 0, 0, 4*MI, LIO_COPY_INDIRECT, NULL));
    if (e != OP_STATE_SUCCESS) { printf("  copy failed\n"); nfail++; }
    check_bytes("copy from data still dirty in the buffer", sfd2, 0, 4096, 'D'); fclose_lio(fd); fclose_lio(sfd2);

    fill('A', 8*MI); fd = fopen_lio("r+"); pw(fd, 'D', 4096, 12*MI);   //** Leaves a hole from 8M to 12M with the new end still in the buffer
    memset(big, 'x', 2*MI); e = lio_read(fd, big, 2*MI, 9*MI, NULL); bad = count_bad(big, 0, 2*MI, 0, &first);
    check("large read of a hole in front of dirty data", (e == 2*MI) && (bad == 0), "read=%d bad=%" PRId64, e, bad); fclose_lio(fd);
    { FILE *fp = tmpfile(); char *lb = calloc(1, 4*MI);
    fill('A', 8*MI); fd = fopen_lio("r+"); pw(fd, 'D', 4096, 0);
    gop_sync_exec(lio_cp_lio2local_gop(fd, fp, 0, NULL, 0, 4*MI, 0, NULL)); fflush(fp); rewind(fp);
    if (fread(lb, 1, 4*MI, fp) != (size_t)(4*MI)) printf("  short local file\n");
    bad = count_bad(lb, 0, 4096, 'D', &first); check("copy dirty data to a local file", bad == 0, "bad=%" PRId64, bad); fclose_lio(fd); fclose(fp);
    fp = tmpfile(); memset(lb, 'L', 4*MI); fwrite(lb, 1, 4*MI, fp); fflush(fp); rewind(fp);
    fill('A', 8*MI); fd = fopen_lio("r+"); lio_read(fd, b, 4096, 0, NULL);
    gop_sync_exec(lio_cp_local2lio_gop(fp, fd, 0, NULL, 0, -1, 0, 0, NULL)); check_bytes("copy a local file over data in the buffer: read", fd, 0, 4096, 'L');
    pw(fd, 'C', 4096, 0); fclose_lio(fd); fd = fopen_lio("r"); check_bytes("   after a small write and close", fd, 4096, 1*MI, 'L'); fclose_lio(fd); fclose(fp); free(lb); }
    free(big);
    printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail);
}

//** --- 7. Stress. [256K small area][1.25M large area] x 8.  Each 4K slot in the small areas belongs to 1 small thread and each large area
//** to 1 large thread, so nobody ever writes anybody else's bytes.  Owners check what they read against what they last wrote.
#define ST_UNIT (1536*KI)
#define ST_N 8
#define ST_SMALL 3
#define ST_BIG 3
static char st_slot[ST_N][64], st_big[ST_N];
static long st_bad, st_ops;
static void st_check(const char *b, ex_off_t len, char c) { ex_off_t i; for (i=0; i<len; i++) if (b[i] != c) { __sync_fetch_and_add(&st_bad, 1); return; } }
static void *st_small(void *arg)
{
    long me = (long)arg; unsigned r = me*77+1; char b[4096]; int u, sl; char c;
    while (!__atomic_load_n(&stop, __ATOMIC_RELAXED)) {
        u = rand_r(&r) % ST_N; sl = (rand_r(&r) % 21)*ST_SMALL + me;
        if (rand_r(&r) % 2) { c = 'a' + rand_r(&r)%26; memset(b, c, 4096); if (lio_write(sfd, b, 4096, u*ST_UNIT + sl*4096, NULL) == 4096) st_slot[u][sl] = c; else __sync_fetch_and_add(&st_bad, 1); }
        else { if (lio_read(sfd, b, 4096, u*ST_UNIT + sl*4096, NULL) != 4096) __sync_fetch_and_add(&st_bad, 1); st_check(b, 4096, st_slot[u][sl]); }
        __sync_fetch_and_add(&st_ops, 1);
    }
    return(NULL);
}
static void *st_large(void *arg)
{
    long me = (long)arg; unsigned r = me*99+5; char *b = malloc(ST_UNIT), s[4096]; int u; char c; ex_off_t len = 1280*KI, o;
    while (!__atomic_load_n(&stop, __ATOMIC_RELAXED)) {
        u = rand_r(&r) % ST_N; if ((u % ST_BIG) != me) continue;
        switch (rand_r(&r) % 3) {
        case 0: c = 'A' + rand_r(&r)%26; memset(b, c, len); if (lio_write(sfd, b, len, u*ST_UNIT + 256*KI, NULL) == len) st_big[u] = c; else __sync_fetch_and_add(&st_bad, 1); break;
        case 1: if (lio_read(sfd, b, len, u*ST_UNIT + 256*KI, NULL) != len) __sync_fetch_and_add(&st_bad, 1); st_check(b, len, st_big[u]); break;
        default: o = (rand_r(&r) % 320)*4096; if (lio_read(sfd, s, 4096, u*ST_UNIT + 256*KI + o, NULL) != 4096) __sync_fetch_and_add(&st_bad, 1); st_check(s, 4096, st_big[u]);
        }
        __sync_fetch_and_add(&st_ops, 1);
    }
    free(b);
    return(NULL);
}
static void stream_stress(int secs)
{
    pthread_t th[ST_SMALL+ST_BIG]; long i; int u, sl; char *b = malloc(ST_UNIT*ST_N); long bad_live, bad_end = 0; ex_off_t first;
    fill('0', ST_UNIT*ST_N); memset(st_slot, '0', sizeof(st_slot)); memset(st_big, '0', sizeof(st_big));
    sfd = fopen_lio("r+");
    for (i=0; i<ST_SMALL; i++) pthread_create(&th[i], NULL, st_small, (void *)i);
    for (i=0; i<ST_BIG; i++) pthread_create(&th[ST_SMALL+i], NULL, st_large, (void *)i);
    sleep(secs); __atomic_store_n(&stop, 1, __ATOMIC_RELAXED);
    for (i=0; i<ST_SMALL+ST_BIG; i++) pthread_join(th[i], NULL);
    bad_live = st_bad;
    printf("stream %s: ", sfd->fh->stream ? "on " : "off");
    fclose_lio(sfd); sfd = fopen_lio("r");
    if (lio_read(sfd, b, ST_UNIT*ST_N, 0, NULL) != ST_UNIT*ST_N) bad_end++;
    for (u=0; u<ST_N; u++) { for (sl=0; sl<64; sl++) if (count_bad(b, u*ST_UNIT + sl*4096, u*ST_UNIT + (sl+1)*4096, st_slot[u][sl], &first)) bad_end++;
        if (count_bad(b, u*ST_UNIT + 256*KI, (u+1)*ST_UNIT, st_big[u], &first)) bad_end++; }
    fclose_lio(sfd);
    printf("stress %ds ops=%ld  wrong reads while running=%ld  blocks wrong after close=%ld of %d\n", secs, st_ops, bad_live, bad_end, ST_N*65);
    free(b);
}

//** Empty file: flush vs a write that's too big for the metadata
static void flush_empty(int n)
{
    char *b = malloc(2*MI), *r = malloc(2*MI); int i, lost = 0, errs = 0; void *fe; pthread_t th; lio_fd_t *fd;
    for (i=0; i<n; i++) {
        memset(b, 'a' + i%26, 2*MI);
        fd = fopen_lio("w+"); fclose_lio(fd); fd = fopen_lio("r+");   //** Now it's an empty file stored as metadata
        gop_sync_exec(lio_truncate_gop(fd, 0));  //** and this flags it as modified
        if (fd->fh->data_size != 0) errs++;
        pthread_create(&th, NULL, flush_thread, fd);
        usleep(random() % 3000);
        if (lio_write(fd, b, 2*MI, 0, NULL) != 2*MI) errs++;
        pthread_join(th, &fe); if ((long)fe != OP_STATE_SUCCESS) errs++;
        if (fclose_lio(fd) != OP_STATE_SUCCESS) errs++;
        fd = fopen_lio("r"); memset(r, 0, 2*MI); lio_read(fd, r, 2*MI, 0, NULL); fclose_lio(fd);
        if (memcmp(r, b, 2*MI) != 0) lost++;
    }
    printf("empty file, 2 MiB write overlapping a flush: %d of %d LOST (errors=%d)\n", lost, n, errs);
    free(b); free(r);
}

//** Reads racing truncates.  The reads can come up short or fail but they have to survive and not return anything but what was written
static long tr_reads, tr_short, tr_bad;
static void *tr_reader(void *arg)
{
    unsigned r = (long)arg; char b[4096]; int n, i;
    while (!__atomic_load_n(&stop, __ATOMIC_RELAXED)) {
        n = lio_read(sfd, b, 4096, (rand_r(&r) % 2000)*4096LL, NULL);
        if (n != 4096) __sync_fetch_and_add(&tr_short, 1);
        else for (i=0; i<n; i++) if ((b[i] != 'A') && (b[i] != 0)) { __sync_fetch_and_add(&tr_bad, 1); break; }
        __sync_fetch_and_add(&tr_reads, 1);
    }
    return(NULL);
}
static void trunc_read(int secs)
{
    pthread_t th[4]; long i, n = 0, wrong = 0; apr_time_t end; ex_off_t sz;
    fill('A', 8*MI); sfd = fopen_lio("r+");
    for (i=0; i<4; i++) pthread_create(&th[i], NULL, tr_reader, (void *)(i+1));
    end = apr_time_now() + secs*1000000LL;
    while (apr_time_now() < end) { sz = (n & 1) ? 8*MI : 2*MI + (random() % 1000)*1000; if (gop_sync_exec(lio_truncate_gop(sfd, sz)) != OP_STATE_SUCCESS) wrong++; if (lio_size(sfd) != sz) wrong++; n++; }
    stop = 1; for (i=0; i<4; i++) pthread_join(th[i], NULL);
    printf("stream %s reads vs truncates: truncates=%ld (wrong size or failed=%ld) reads=%ld short/failed=%ld bad data=%ld\n", sfd->fh->stream ? "on " : "off", n, wrong, tr_reads, tr_short, tr_bad);
    fclose_lio(sfd);
}

//** --- 9. Failed writes.  The segment's write() and the OS's set attribute calls are wrapped so they can be told to fail
#include <lio/os.h>
#include <lio/segment.h>
static volatile int fail_once = 0, soft_err = 0, fail_writes = 0, fail_attrs = 0, fail_truncs = 0, n_inj = 0;
static void (*write_hook)(void) = NULL;
static const lio_segment_vtable_t *real_vt = NULL;
static lio_segment_vtable_t my_vt;
static lio_os_set_multiple_attrs_fn_t real_sma; static lio_os_set_multiple_attrs_immediate_fn_t real_smai;
static gop_op_generic_t *bad_write(lio_segment_t *seg, data_attr_t *da, lio_segment_rw_hints_t *hints, int n_iov, ex_tbx_iovec_t *iov, tbx_tbuf_t *buffer, ex_off_t boff, int timeout)
{
    if (write_hook) { void (*f)(void) = write_hook; write_hook = NULL; f(); gop_op_generic_t *g = real_vt->write(seg, da, hints, n_iov, iov, buffer, boff, timeout); return(g); }
    if (fail_writes || (fail_once > 0)) { if (fail_once > 0) fail_once--; n_inj++; return(gop_dummy(gop_failure_status)); }
    return(real_vt->write(seg, da, hints, n_iov, iov, buffer, boff, timeout));
}
static gop_op_generic_t *bad_sma(lio_object_service_fn_t *os, lio_creds_t *c, os_fd_t *fd, char **k, void **v, int *vs, int n)
{
    if (fail_attrs) { n_inj++; return(gop_dummy(gop_failure_status)); }
    return(real_sma(os, c, fd, k, v, vs, n));
}
static gop_op_generic_t *bad_smai(lio_object_service_fn_t *os, lio_creds_t *c, char *path, char **k, void **v, int *vs, int n)
{
    if (fail_attrs) { n_inj++; return(gop_dummy(gop_failure_status)); }
    return(real_smai(os, c, path, k, v, vs, n));
}
static gop_op_generic_t *bad_inspect(lio_segment_t *seg, data_attr_t *da, tbx_log_fd_t *fd, int mode, ex_off_t buffer_size, lio_inspect_args_t *args, int timeout)
{
    gop_op_status_t st = gop_success_status;
    if (soft_err && (mode == INSPECT_SOFT_ERRORS)) { st.error_code = 1; return(gop_dummy(st)); }
    return(real_vt->inspect(seg, da, fd, mode, buffer_size, args, timeout));
}
static gop_op_generic_t *bad_truncate(lio_segment_t *seg, data_attr_t *da, ex_off_t new_size, int timeout)   //** Fails without changing anything
{
    if (fail_truncs) { n_inj++; return(gop_dummy(gop_failure_status)); }
    return(real_vt->truncate(seg, da, new_size, timeout));
}
static lio_fd_t *fopen_bad(const char *mode)   //** Opens the file so that its segment writes and truncates can be failed
{
    lio_fd_t *fd = fopen_lio(mode);
    const lio_segment_vtable_t *vt = (const lio_segment_vtable_t *)fd->fh->seg->obj.vtable;
    if (vt != &my_vt) { real_vt = vt; my_vt = *vt; my_vt.write = bad_write; my_vt.inspect = bad_inspect; my_vt.truncate = bad_truncate; fd->fh->seg->obj.vtable = (tbx_vtable_t *)&my_vt; }
    return(fd);
}
static int wr(lio_fd_t *fd, char c, ex_off_t len, ex_off_t off) { char *b = malloc(len); memset(b, c, len); int n = lio_write(fd, b, len, off, NULL); free(b); return(n); }
static int rd1(lio_fd_t *fd, ex_off_t len, ex_off_t off) { char *b = malloc(len); int n = lio_read(fd, b, len, off, NULL); free(b); return(n); }
static int sync_lio(lio_fd_t *fd) { return(gop_sync_exec(lio_flush_gop(fd, 0, -1))); }
#define OKST(e) ((e) == OP_STATE_SUCCESS)
#define CLOSE_OK(what, fd) do { int _e = fclose_lio(fd); check(what, OKST(_e), "status=%d", _e); } while (0)
static lio_fd_t *hfd;
static void hook_small_write(void) { char b[4096]; lio_read(hfd, b, 4096, 1*MI, NULL); wr(hfd, 'S', 4096, 1*MI + 300*KI); fail_writes = 1; }
static void rm_file() { gop_sync_exec(lio_remove_gop(t.lc, t.creds, t.path, NULL, 0)); }

static void fail_stream()
{
    lio_fd_t *fd, *fd2; int e, n; lio_path_tuple_t t0 = t; char p2[1024]; char *hv = NULL; int hs;
    fill('A', 8*MI); fd = fopen_bad("r+");
    if (!fd->fh->stream) { printf("stream buffer is off\n"); fclose_lio(fd); return; }
    printf("stream buffer is on\n");

    wr(fd, 'B', 4096, 100*KI); fail_writes = 1; e = sync_lio(fd);
    check("fsync when the buffer can't be written", !OKST(e), "status=%d", e);
    check_bytes("   the data can still be read", fd, 100*KI, 4096, 'B');
    e = sync_lio(fd); check("   a second fsync fails too", !OKST(e), "status=%d", e);
    fail_writes = 0; e = sync_lio(fd); check("   fsync once it's working again", OKST(e), "status=%d", e);
    CLOSE_OK("   close", fd); fd = fopen_lio("r"); check_bytes("   after reopening", fd, 100*KI, 4096, 'B'); fclose_lio(fd);

    fill('A', 8*MI); fd = fopen_bad("r+"); wr(fd, 'B', 4096, 100*KI); fail_writes = 1; sync_lio(fd); fail_writes = 0;
    CLOSE_OK("failed fsync, then a close that works", fd); fd = fopen_lio("r"); check_bytes("   close saved it", fd, 100*KI, 4096, 'B'); fclose_lio(fd);

    fill('A', 8*MI); fd = fopen_bad("r+"); wr(fd, 'B', 4096, 8*MI); fail_writes = 1; e = fclose_lio(fd); fail_writes = 0;
    check("close when the buffer can't be written", !OKST(e), "status=%d", e);
    hs = -t.lc->max_attr; lio_getattr(t.lc, t.creds, t.path, NULL, "system.hard_errors", (void **)&hv, &hs);
    check("   it's recorded in system.hard_errors", hv && (atoi(hv) > 0), "hard_errors=%s", hv ? hv : "(none)");
    fd = fopen_lio("r"); check("   size doesn't count what was lost", lio_size(fd) == 8*MI, "size=%" PRId64, lio_size(fd)); check_bytes("   the rest is fine", fd, 0, 8*MI, 'A'); fclose_lio(fd); rm_file();

    fill('A', 8*MI); fd = fopen_bad("r+"); wr(fd, 'B', 4096, 0); fail_writes = 1; n = wr(fd, 'C', 4096, 4*MI);
    check("small write that needs the buffer emptied", n < 0, "write=%d", n);
    check_bytes("   the 1st write can still be read", fd, 0, 4096, 'B'); fail_writes = 0;
    CLOSE_OK("   close", fd); fd = fopen_lio("r"); check_bytes("   1st write is there", fd, 0, 4096, 'B'); check_bytes("   the failed one isn't", fd, 4*MI, 4096, 'A'); fclose_lio(fd);

    fill('A', 8*MI); fd = fopen_bad("r+"); rd1(fd, 4096, 0); wr(fd, 'B', 4096, 0); fail_writes = 1; n = wr(fd, 'C', 4096, 100*KI);
    check("small write that doesn't touch the dirty range", n < 0, "write=%d", n); fail_writes = 0;
    CLOSE_OK("   close", fd); fd = fopen_lio("r"); check_bytes("   1st write is there", fd, 0, 4096, 'B'); check_bytes("   the failed one isn't", fd, 100*KI, 4096, 'A'); fclose_lio(fd);

    fill('A', 8*MI); fd = fopen_bad("r+"); wr(fd, 'B', 4096, 0); fail_writes = 1; n = wr(fd, 'B', 4096, 4096);
    check("small write that fits in the buffer is still taken", n == 4096, "write=%d", n); fail_writes = 0;
    CLOSE_OK("   close", fd); fd = fopen_lio("r"); check_bytes("   both writes are there", fd, 0, 8192, 'B'); fclose_lio(fd);

    fill('A', 8*MI); fd = fopen_bad("r+"); wr(fd, 'B', 4096, 1*MI); fail_writes = 1; n_inj = 0; n = wr(fd, 'C', 2*MI, 512*KI);
    check("large write over dirty data", (n < 0) && (n_inj == 1), "write=%d segment writes tried=%d", n, n_inj); fail_writes = 0;
    CLOSE_OK("   close", fd); fd = fopen_lio("r"); check_bytes("   the small write is there", fd, 1*MI, 4096, 'B'); check_bytes("   the large one isn't", fd, 2*MI, 4096, 'A'); fclose_lio(fd);

    fill('A', 8*MI); fd = fopen_bad("r+"); rd1(fd, 4096, 0); wr(fd, 'B', 4096, 100*KI); fail_writes = 1;
    check_bytes("small read somewhere else", fd, 6*MI, 4096, 'A'); check_bytes("   large read somewhere else", fd, 4*MI, 2*MI, 'A');
    check_bytes("   of the clean data right after it", fd, 104*KI, 1*MI, 'A');
    n = rd1(fd, 1*MI, 102*KI); check("   partly over the unwritten data", n < 0, "read=%d", n);
    n = rd1(fd, 2*MI, 0); check("   large read over it", n < 0, "read=%d", n);
    check_bytes("   just the unwritten data", fd, 100*KI, 4096, 'B'); fail_writes = 0;
    check_bytes("   partly over it once it's working", fd, 103*KI, 1*KI, 'B'); CLOSE_OK("   close", fd); fd = fopen_lio("r"); check_bytes("   after reopening", fd, 100*KI, 4096, 'B'); check_bytes("   and next to it", fd, 104*KI, 1*MI, 'A'); fclose_lio(fd);

    fill('A', 8*MI); fd = fopen_bad("r+"); wr(fd, 'B', 4096, 0); fail_writes = 1; e = gop_sync_exec(lio_truncate_gop(fd, 3*MI));
    check("truncate", !OKST(e), "status=%d", e); check("   size is unchanged", lio_size(fd) == 8*MI, "size=%" PRId64, lio_size(fd)); fail_writes = 0;
    e = gop_sync_exec(lio_truncate_gop(fd, 3*MI)); check("   truncate once it's working", OKST(e) && (lio_size(fd) == 3*MI), "status=%d size=%" PRId64, e, lio_size(fd));
    CLOSE_OK("   close", fd); fd = fopen_lio("r"); check_bytes("   after reopening", fd, 0, 4096, 'B'); fclose_lio(fd);

    fill('A', 8*MI); fd = fopen_bad("r+"); wr(fd, 'B', 4096, 0); fail_writes = 1; e = gop_sync_exec(lio_truncate_gop(fd, 500*KI));
    check("truncate to a size kept in metadata", !OKST(e), "status=%d", e); check("   size is unchanged", lio_size(fd) == 8*MI, "size=%" PRId64, lio_size(fd)); check_bytes("   the data can still be read", fd, 0, 4096, 'B'); fail_writes = 0;
    e = gop_sync_exec(lio_truncate_gop(fd, 500*KI)); check("   truncate once it's working", OKST(e) && (lio_size(fd) == 500*KI), "status=%d size=%" PRId64, e, lio_size(fd));
    CLOSE_OK("   close", fd); fd = fopen_lio("r"); check_bytes("   after reopening", fd, 0, 4096, 'B'); check_bytes("   and past it", fd, 4096, 400*KI, 'A'); fclose_lio(fd);

    //** A small write lands in the buffer, on top of old data, while a large write is running and then can't be written
    fill('A', 8*MI); fd = fopen_bad("r+"); hfd = fd; write_hook = hook_small_write; n = wr(fd, 'C', 2*MI, 1*MI);
    check("large write with a small one behind it that fails", n == 2*MI, "write=%d", n);
    check_bytes("   no old data in front of it", fd, 1*MI, 300*KI, 'C'); check_bytes("   the small write", fd, 1*MI+300*KI, 4096, 'S'); check_bytes("   no old data behind it", fd, 1*MI+304*KI, 100*KI, 'C');
    fail_writes = 0; CLOSE_OK("   close", fd); fd = fopen_lio("r"); check_bytes("   after reopening, in front", fd, 1*MI, 300*KI, 'C'); check_bytes("   the small write", fd, 1*MI+300*KI, 4096, 'S'); check_bytes("   behind", fd, 1*MI+304*KI, 2*MI-304*KI, 'C'); fclose_lio(fd);

    snprintf(p2, sizeof(p2), "%s.2", t0.path);
    fill('X', 8*MI); t.path = p2; fill('Y', 8*MI); t = t0;
    fd = fopen_bad("r+"); wr(fd, 'B', 4096, 0); t.path = p2; fd2 = fopen_lio("r+"); t = t0; fail_writes = 1;
    e = gop_sync_exec(lio_cp_lio2lio_gop(fd, fd2, 0, NULL, 0, 0, -1, LIO_COPY_INDIRECT, NULL)); check("copy from a file with unwritten data", !OKST(e), "status=%d", e);
    { FILE *fp = tmpfile(); e = gop_sync_exec(lio_cp_lio2local_gop(fd, fp, 0, NULL, 0, -1, 0, NULL)); check("   to a local file", !OKST(e), "status=%d", e); fclose(fp); }
    e = gop_sync_exec(lio_cp_lio2lio_gop(fd2, fd, 0, NULL, 0, 0, -1, LIO_COPY_INDIRECT, NULL)); check("copy to a file with unwritten data", !OKST(e), "status=%d", e);
    { FILE *fp = tmpfile(); char *lb = malloc(2*MI); memset(lb, 'L', 2*MI); if (fwrite(lb, 1, 2*MI, fp) != 2*MI) printf("fwrite failed\n"); rewind(fp);
      e = gop_sync_exec(lio_cp_local2lio_gop(fp, fd, 0, NULL, 0, -1, 0, 0, NULL)); check("   from a local file", !OKST(e), "status=%d", e); fclose(fp); free(lb); }
    fail_writes = 0; fclose_lio(fd2); CLOSE_OK("   close", fd); fd = fopen_lio("r"); check_bytes("   the unwritten data made it", fd, 0, 4096, 'B'); check_bytes("   and nothing got copied on it", fd, 4096, 4*MI, 'X'); fclose_lio(fd);
}

static void fail_meta()
{
    lio_fd_t *fd; int e;
    real_sma = t.lc->os->set_multiple_attrs; t.lc->os->set_multiple_attrs = bad_sma;
    real_smai = t.lc->os->set_multiple_attrs_immediate; t.lc->os->set_multiple_attrs_immediate = bad_smai;
    printf("small file kept in the metadata\n");

    fill('A', 1000); fd = fopen_lio("r+"); wr(fd, 'B', 1000, 0);
    check("data is in the metadata", fd->fh->data_size == 1000, "data_size=" XOT, fd->fh->data_size);
    fail_attrs = 1; n_inj = 0; e = sync_lio(fd); check("fsync when the metadata can't be updated", !OKST(e) && n_inj, "status=%d updates failed=%d", e, n_inj); fail_attrs = 0;
    CLOSE_OK("   close that works", fd); fd = fopen_lio("r"); check_bytes("   close saved it", fd, 0, 1000, 'B'); fclose_lio(fd);

    fill('A', 1000); fd = fopen_lio("r+"); wr(fd, 'B', 1000, 0); fail_attrs = 1; sync_lio(fd); fail_attrs = 0; n_inj = 0; e = sync_lio(fd);
    check("failed fsync, then one that works", OKST(e), "status=%d", e);
    { lio_fd_t *fd2; char *v = NULL; int vs = -t.lc->max_attr; (void)fd2; lio_getattr(t.lc, t.creds, t.path, NULL, "system.exnode.data", (void **)&v, &vs); ex_off_t first; check("   it's on the server before closing", (vs == 1000) && v && (count_bad(v, 0, 1000, 'B', &first) == 0), "size=%d 1st byte='%c'", vs, v ? v[0] : '?'); }
    CLOSE_OK("   close", fd);

    fill('A', 1000); fd = fopen_lio("r+"); wr(fd, 'B', 1000, 0); fail_attrs = 1; e = fclose_lio(fd); fail_attrs = 0;
    check("close when the metadata can't be updated", !OKST(e), "status=%d", e);

    fill('A', 1000); fd = fopen_lio("r+"); wr(fd, 'B', 1000, 0); fail_attrs = 1; sync_lio(fd); e = fclose_lio(fd); fail_attrs = 0;
    check("failed fsync and then a failed close", !OKST(e), "status=%d", e);

    fill('A', 8*MI); fd = fopen_lio("r+"); wr(fd, 'B', 4*MI, 8*MI); fail_attrs = 1; e = fclose_lio(fd); fail_attrs = 0;
    check("close of a large file, metadata can't be updated", !OKST(e), "status=%d", e);

    fill('A', 1000); fd = fopen_lio("r+"); wr(fd, 'B', 1000, 0); e = sync_lio(fd); n_inj = 0; fail_attrs = 1; e = OKST(e) ? fclose_lio(fd) : -1; fail_attrs = 0;
    check("nothing to do at close after a good fsync", OKST(e) && (n_inj == 0), "status=%d updates tried=%d", e, n_inj);

    fill('A', 1000); fd = fopen_lio("r"); rd1(fd, 1000, 0); fail_attrs = 1; e = fclose_lio(fd); fail_attrs = 0; check("close of a file that was just read", OKST(e), "status=%d", e);
    t.lc->os->set_multiple_attrs = real_sma; t.lc->os->set_multiple_attrs_immediate = real_smai;
}

//** Nothing injected here: the file is deleted by someone else while it's open
static void fail_deleted()
{
    lio_fd_t *fd; int e, i; char c[1024];
    for (i=0; i<2; i++) {
        fill('A', (i == 0) ? 1000 : 8*MI); fd = fopen_lio("r+"); wr(fd, 'B', 1000, 0);
        snprintf(c, sizeof(c), "ASAN_OPTIONS=detect_leaks=0 %s/lio_rm -c %s @:%s > /dev/null 2>&1", ht_env("HT_LIO_BIN", "."), ht_env("HT_CFG", "@@default"), t.path); if (system(c)) printf("  lio_rm failed\n");
        e = sync_lio(fd); printf("  %s file deleted by another client: fsync status=%d", (i == 0) ? "small" : "large", e);
        e = fclose_lio(fd); printf(" close status=%d (10=ok 20=failed)\n", e);
    }
}
#define BREAK() do { n_inj = 0; if (how == 0) fail_attrs = 1; else fail_once = 1; } while (0)
#define FIX() do { fail_attrs = 0; fail_once = 0; } while (0)
static void same_A(const char *what, lio_fd_t *fd)   //** The file should be just like it was: 1000 bytes of A in the metadata
{
    char m[128]; snprintf(m, sizeof(m), "   %s", what);
    check(m, (lio_size(fd) == 1000) && (fd->fh->data_size == 1000) && (fd->fh->in_flight == 0) && (fd->fh->adjust_tier_pending == 0), "size=%" PRId64 " data_size=" XOT " in_flight=%d pending=%d", lio_size(fd), fd->fh->data_size, fd->fh->in_flight, fd->fh->adjust_tier_pending);
    check_bytes("   the data is unchanged", fd, 0, 1000, 'A');
}
static void fail_tier()
{
    lio_fd_t *fd, *fd2; int e, n, how; lio_path_tuple_t t0 = t; char p2[1024]; FILE *fp; char *lb = malloc(2*MI);
    snprintf(p2, sizeof(p2), "%s.2", t0.path);
    real_sma = t.lc->os->set_multiple_attrs; t.lc->os->set_multiple_attrs = bad_sma;
    real_smai = t.lc->os->set_multiple_attrs_immediate; t.lc->os->set_multiple_attrs_immediate = bad_smai;
    for (how=0; how<2; how++) {
        printf("small file that has to move to the segment, %s fails\n", (how == 0) ? "the metadata update" : "the segment write");
        fill('A', 1000); fd = fopen_bad("r+"); BREAK(); n = wr(fd, 'B', 2*MI, 0); FIX();
        check("large write", (n < 0) && n_inj, "write=%d injected=%d", n, n_inj); same_A("file is as it was", fd);
        n = wr(fd, 'B', 2*MI, 0); check("   write once it's working", n == 2*MI, "write=%d", n); CLOSE_OK("   close", fd);
        fd = fopen_lio("r"); check("   size after reopening", lio_size(fd) == 2*MI, "size=%" PRId64, lio_size(fd)); check_bytes("   data", fd, 0, 2*MI, 'B'); fclose_lio(fd);

        fill('A', 1000); fd = fopen_bad("r+"); BREAK(); n = wr(fd, 'B', 4096, 2*MI); FIX();
        check("small write past the limit", (n < 0) && n_inj, "write=%d", n); same_A("file is as it was", fd); CLOSE_OK("   close", fd);
        fd = fopen_lio("r"); same_A("after reopening", fd); fclose_lio(fd);

        fill('A', 1000); fd = fopen_bad("r+"); BREAK(); e = gop_sync_exec(lio_truncate_gop(fd, 8*MI)); FIX();
        check("growing truncate", !OKST(e) && n_inj, "status=%d", e); same_A("file is as it was", fd);
        e = gop_sync_exec(lio_truncate_gop(fd, 8*MI)); check("   truncate once it's working", OKST(e) && (lio_size(fd) == 8*MI), "status=%d size=%" PRId64, e, lio_size(fd)); CLOSE_OK("   close", fd);
        fd = fopen_lio("r"); check_bytes("   data", fd, 0, 1000, 'A'); check_bytes("   and zeros past it", fd, 1000, 1*MI, 0); fclose_lio(fd);

        fill('A', 500*KI); fd = fopen_bad("r+"); BREAK(); n = wr(fd, 'B', 4096, 2*MI); FIX(); check("failed move, shrink it, then one that works", n < 0, "write=%d", n);
        gop_sync_exec(lio_truncate_gop(fd, 1000)); n = wr(fd, 'B', 4096, 2*MI); check("   write", n == 4096, "write=%d", n);
        check_bytes("   the start", fd, 0, 1000, 'A'); check_bytes("   nothing left over from the failed move", fd, 1000, 2*MI-1000, 0); check_bytes("   the write", fd, 2*MI, 4096, 'B'); CLOSE_OK("   close", fd);
        fd = fopen_lio("r"); check_bytes("   the hole after reopening", fd, 1000, 2*MI-1000, 0); fclose_lio(fd);

        t.path = p2; fill('Y', 8*MI); t = t0; fill('A', 1000); fd = fopen_bad("r+"); t.path = p2; fd2 = fopen_lio("r"); t = t0; BREAK();
        e = gop_sync_exec(lio_cp_lio2lio_gop(fd2, fd, 0, NULL, 0, 0, -1, LIO_COPY_INDIRECT, NULL)); FIX();
        check("copy a large file to it", !OKST(e) && n_inj, "status=%d", e); same_A("file is as it was", fd); fclose_lio(fd2); CLOSE_OK("   close", fd);

        t.path = p2; fill('Y', 900*KI); t = t0; fill('A', 1000); fd = fopen_bad("r+"); t.path = p2; fd2 = fopen_lio("r"); t = t0; BREAK();
        e = gop_sync_exec(lio_cp_lio2lio_gop(fd2, fd, 0, NULL, 0, 500*KI, -1, LIO_COPY_INDIRECT, NULL)); FIX();
        check("copy a small file onto its end", !OKST(e) && n_inj, "status=%d", e); same_A("file is as it was", fd); fclose_lio(fd2); CLOSE_OK("   close", fd);

        memset(lb, 'L', 2*MI); fp = tmpfile(); if (fwrite(lb, 1, 2*MI, fp) != 2*MI) printf("fwrite failed\n"); rewind(fp);
        fill('A', 1000); fd = fopen_bad("r+"); BREAK(); e = gop_sync_exec(lio_cp_local2lio_gop(fp, fd, 0, NULL, 0, -1, 0, 0, NULL)); FIX();
        check("copy a large local file to it", !OKST(e) && n_inj, "status=%d", e); same_A("file is as it was", fd); CLOSE_OK("   close", fd); fclose(fp);

        fp = popen("head -c 2097152 /dev/zero | tr '\\0' L", "r");   //** With a pipe the size isn't known up front
        fill('A', 1000); fd = fopen_bad("r+"); BREAK(); e = gop_sync_exec(lio_cp_local2lio_gop(fp, fd, 0, NULL, 0, -1, 0, 0, NULL)); FIX();
        check("copy a pipe to it", !OKST(e) && n_inj, "status=%d", e); same_A("file is as it was", fd); CLOSE_OK("   close", fd); pclose(fp);
    }

    printf("large file that has to move to the metadata\n");
    memset(lb, 'L', 2*MI); fp = tmpfile(); if (fwrite(lb, 1, 1000, fp) != 1000) printf("fwrite failed\n"); rewind(fp);
    fill('A', 8*MI); fd = fopen_bad("r+"); n_inj = 0; fail_attrs = 1; e = gop_sync_exec(lio_cp_local2lio_gop(fp, fd, 0, NULL, 0, -1, 1, 0, NULL)); fail_attrs = 0;
    check("copy a small local file over it", !OKST(e) && n_inj, "status=%d", e); check("   size is unchanged", lio_size(fd) == 8*MI, "size=%" PRId64, lio_size(fd)); check_bytes("   the data is unchanged", fd, 0, 8*MI, 'A');
    rewind(fp); e = gop_sync_exec(lio_cp_local2lio_gop(fp, fd, 0, NULL, 0, -1, 1, 0, NULL)); check("   copy once it's working", OKST(e), "status=%d", e); CLOSE_OK("   close", fd); fclose(fp);
    fd = fopen_lio("r"); check("   size after reopening", lio_size(fd) == 1000, "size=%" PRId64, lio_size(fd)); check_bytes("   data", fd, 0, 1000, 'L'); fclose_lio(fd);

    printf("moving to the segment when it has a soft error, which doesn't keep anything from being stored\n");
    fill('A', 1000); fd = fopen_bad("r+"); soft_err = 1; n = wr(fd, 'B', 2*MI, 0); check("large write", n == 2*MI, "write=%d", n); check_bytes("   read it back", fd, 0, 2*MI, 'B'); soft_err = 0; CLOSE_OK("   close", fd);
    fd = fopen_lio("r"); check_bytes("   after reopening", fd, 0, 2*MI, 'B'); fclose_lio(fd); rm_file();
    t.lc->os->set_multiple_attrs = real_sma; t.lc->os->set_multiple_attrs_immediate = real_smai; free(lb);
}
//** --- The lio_fs_copy_* routines.  They set the exec bit after the copy and right before closing the destination, so that's where the updates are
//** told to start failing.  That breaks the close and nothing else.
#include <lio/fs.h>
static int break_close = 0, n_hook = 0;
static lio_os_object_exec_modify_fn_t real_xm;
static gop_op_generic_t *bad_xm(lio_object_service_fn_t *os, lio_creds_t *c, char *path, int type) { n_hook++; if (break_close) fail_attrs = 1; return(real_xm(os, c, path, type)); }
static void fail_copy()
{
    ex_off_t sizes[2] = { 1000, 8*MI }; int i, brk, e; lio_fs_t *fs; lio_fd_t *fd, *sfd; lio_path_tuple_t t0 = t; char p2[1024], m[128], local[4200]; FILE *fp; char *b = malloc(8*MI);
    snprintf(p2, sizeof(p2), "%s.2", t0.path); snprintf(local, sizeof(local), "%s/copy_src.dat", ht_env("HT_WORK", "."));
    real_sma = t.lc->os->set_multiple_attrs; t.lc->os->set_multiple_attrs = bad_sma;
    real_smai = t.lc->os->set_multiple_attrs_immediate; t.lc->os->set_multiple_attrs_immediate = bad_smai;
    real_xm = t.lc->os->exec_modify; t.lc->os->exec_modify = bad_xm;
    fs = lio_fs_create(t.lc->ifd, "lfs", t.lc, getuid(), getgid());
    printf("lio_fs_copy_*\n");
    for (i=0; i<2; i++) for (brk=0; brk<2; brk++) {
        const char *sz = i ? "8M" : "1000 byte", *how = brk ? "close fails" : "nothing fails";
        fp = fopen(local, "w"); memset(b, 'L', sizes[i]); if (fwrite(b, 1, sizes[i], fp) != (size_t)sizes[i]) printf("fwrite failed\n"); fclose(fp);
        rm_file(); break_close = brk; n_inj = n_hook = 0;
        e = lio_fs_copy_local2lio(fs, NULL, local, t.path, 0, NULL, 0, -1, 1, 0, NULL); fail_attrs = break_close = 0;
        snprintf(m, sizeof(m), "local2lio %s, %s", sz, how); check(m, brk ? ((e < 0) && n_inj) : (e == 0), "returned %d hook=%d injected=%d", e, n_hook, n_inj);
        if (!brk) { fd = fopen_lio("r"); check("   size", lio_size(fd) == sizes[i], "size=%" PRId64, lio_size(fd)); check_bytes("   data", fd, 0, sizes[i], 'L'); fclose_lio(fd); }

        t.path = p2; fill('S', sizes[i]); t = t0; rm_file(); break_close = brk; n_inj = n_hook = 0;
        e = lio_fs_copy_lio2lio(fs, NULL, p2, t.path, 0, NULL, 0, -1, LIO_COPY_INDIRECT, NULL); fail_attrs = break_close = 0;
        snprintf(m, sizeof(m), "lio2lio %s, %s", sz, how); check(m, brk ? ((e < 0) && n_inj) : (e == 0), "returned %d hook=%d injected=%d", e, n_hook, n_inj);
        if (!brk) { fd = fopen_lio("r"); check("   size", lio_size(fd) == sizes[i], "size=%" PRId64, lio_size(fd)); check_bytes("   data", fd, 0, sizes[i], 'S'); fclose_lio(fd); }
    }
    t.lc->os->set_multiple_attrs = real_sma; t.lc->os->set_multiple_attrs_immediate = real_smai; t.lc->os->exec_modify = real_xm;

    //** A put whose last truncate fails.  The data's written but the file keeps its old size, so it isn't what was asked for
    printf("lio_cp_local2lio_gop with truncate\n");
    fp = fopen(local, "w"); memset(b, 'L', 3*MI); if (fwrite(b, 1, 3*MI, fp) != (size_t)(3*MI)) printf("fwrite failed\n"); fclose(fp);
    fill('A', 8*MI); fd = fopen_bad("r+"); fp = fopen(local, "r"); n_inj = 0; fail_truncs = 1;
    e = gop_sync_exec(lio_cp_local2lio_gop(fp, fd, 0, NULL, 0, -1, 1, 0, NULL)); fail_truncs = 0; fclose(fp);
    check("3M put over 8M when the truncate fails", !OKST(e) && n_inj, "status=%d injected=%d size=%" PRId64, e, n_inj, lio_size(fd));
    CLOSE_OK("   close", fd);
    fill('A', 8*MI); fd = fopen_bad("r+"); fp = fopen(local, "r");
    e = gop_sync_exec(lio_cp_local2lio_gop(fp, fd, 0, NULL, 0, -1, 1, 0, NULL)); fclose(fp);
    check("3M put over 8M", OKST(e) && (lio_size(fd) == 3*MI), "status=%d size=%" PRId64, e, lio_size(fd));
    CLOSE_OK("   close", fd);
    fd = fopen_lio("r"); check("   size after reopening", lio_size(fd) == 3*MI, "size=%" PRId64, lio_size(fd)); check_bytes("   data", fd, 0, 3*MI, 'L'); fclose_lio(fd);

    //** The same for a segment copy.  When its last truncate fails the destination keeps its old size, so the copy failed
    printf("lio_segment_copy_gop with truncate\n");
    t.path = p2; fill('S', 3*MI); t = t0;
    for (brk=1; brk>=0; brk--) {
        fill('A', 8*MI); fd = fopen_bad("r+"); t.path = p2; sfd = fopen_lio("r"); t = t0; n_inj = 0; fail_truncs = brk;
        e = gop_sync_exec(lio_segment_copy_gop(t.lc->tpc_unlimited, t.lc->da, NULL, sfd->fh->seg, fd->fh->seg, 0, 0, 3*MI, 2*MI, b, 1, t.lc->timeout)); fail_truncs = 0;
        if (brk) {
            check("3M copy over 8M when the truncate fails", !OKST(e) && n_inj && (lio_size(fd) == 8*MI), "status=%d injected=%d size=%" PRId64, e, n_inj, lio_size(fd));
        } else {
            check("3M copy over 8M", OKST(e) && (lio_size(fd) == 3*MI), "status=%d size=%" PRId64, e, lio_size(fd)); check_bytes("   data", fd, 0, 3*MI, 'S');
        }
        tbx_atomic_set(fd->fh->modified, 1);  //** The copy went straight to the segment so make sure the exnode is stored
        fclose_lio(sfd); CLOSE_OK("   close", fd);
    }

    unlink(local); rm_file(); t.path = p2; rm_file(); t = t0; free(b);
    lio_fs_destroy(fs);
}
//** --- 1 truncate while n threads keep doing I/O.  How long does it take to get its turn?
static apr_time_t io_max[64]; static long io_cnt[64]; static int io_read = 0;
static void *steady_io(void *arg)
{
    long me = (long)arg; char *b = malloc(256*KI); unsigned s = me + 1; apr_time_t t0; int n;
    memset(b, 'w', 256*KI);
    while (!__atomic_load_n(&stop, __ATOMIC_RELAXED)) {
        ex_off_t off = 1*MI + (rand_r(&s) % 12)*256*KI;
        t0 = apr_time_now();
        n = io_read ? (lio_read(sfd, b, 256*KI, off, NULL), 256*KI) : lio_write(sfd, b, 256*KI, off, NULL);
        t0 = apr_time_now() - t0; if (t0 > io_max[me]) io_max[me] = t0;
        if (n != 256*KI) __sync_fetch_and_add(&n_iobad, 1);
        if (io_read && getenv("NOSPIN") && (lio_size(sfd) < 1*MI)) usleep(500);
        io_cnt[me]++;
    }
    free(b); return(NULL);
}
static volatile int tr_done = 0; static int tr_err = 0;
static void *one_trunc(void *arg) { tr_err = gop_sync_exec(lio_truncate_gop(sfd, 100000)); tr_done = 1; return(arg); }
static void starve(int n, int secs)
{
    pthread_t th[64], tt; long i, tot = 0; apr_time_t t0, mx = 0; int got;
    for (io_read=0; io_read<2; io_read++) {
        stop = 0; tr_done = 0; n_iobad = 0; tot = 0; mx = 0; memset(io_max, 0, sizeof(io_max)); memset(io_cnt, 0, sizeof(io_cnt));
        fill('A', 4*MI); sfd = fopen_lio("r+");
        for (i=0; i<n; i++) pthread_create(&th[i], NULL, steady_io, (void *)i);
        sleep(2); { apr_time_t m0 = 0; for (i=0; i<n; i++) if (io_max[i] > m0) m0 = io_max[i]; printf("   longest op before the truncate starts %.2fs\n", m0/1000000.0); }
        t0 = apr_time_now(); pthread_create(&tt, NULL, one_trunc, NULL);
        while (!tr_done && (apr_time_now() - t0 < secs*1000000LL)) usleep(1000);
        t0 = apr_time_now() - t0; got = tr_done;
        sleep(1); __atomic_store_n(&stop, 1, __ATOMIC_RELAXED);
        for (i=0; i<n; i++) { pthread_join(th[i], NULL); tot += io_cnt[i]; if (io_max[i] > mx) mx = io_max[i]; }
        pthread_join(tt, NULL);
        printf("%2d threads %s: truncate %s %.2fs (status=%d)   ops=%ld failed=%ld longest=%.2fs\n", n, io_read ? "reading" : "writing", got ? "took" : "NOT DONE after", t0/1000000.0, tr_err, tot, n_iobad, mx/1000000.0);
        fclose_lio(sfd);
    }
}
//** --- Copies, writes, reads, and truncates all at once on the same file.  Everyone should be able to finish.
static char cs_local[4200];
static long cs_n[4];
static void *cs_thread(void *arg)
{
    long me = (long)arg; int kind = me % 4; unsigned s = me + 1; char *b = malloc(256*KI); FILE *fp; memset(b, 'w', 256*KI);
    while (!__atomic_load_n(&stop, __ATOMIC_RELAXED)) {
        if (kind == 0) lio_write(sfd, b, 256*KI, 1*MI + (rand_r(&s) % 12)*256*KI, NULL);
        else if (kind == 1) lio_read(sfd, b, 256*KI, (rand_r(&s) % 12)*256*KI, NULL);
        else if (kind == 2) gop_sync_exec(lio_truncate_gop(sfd, 100000));
        else { fp = fopen(cs_local, "r"); gop_sync_exec(lio_cp_local2lio_gop(fp, sfd, 0, NULL, 0, -1, 0, 0, NULL)); fclose(fp); }
        __sync_fetch_and_add(&cs_n[kind], 1);
    }
    free(b); return(NULL);
}
static void copy_stress(int secs)
{
    pthread_t th[16]; long i; int s, nstuck = 16; char *b = malloc(2*MI); FILE *fp; snprintf(cs_local, sizeof(cs_local), "%s/copystress.dat", ht_env("HT_WORK", ".")); fp = fopen(cs_local, "w");
    memset(b, 'L', 2*MI); if (fwrite(b, 1, 2*MI, fp) != 2*MI) printf("fwrite failed\n"); fclose(fp);
    fill('A', 4*MI); sfd = fopen_lio("r+");
    for (i=0; i<16; i++) pthread_create(&th[i], NULL, cs_thread, (void *)i);
    sleep(secs); __atomic_store_n(&stop, 1, __ATOMIC_RELAXED);
    for (s=0; (s<40) && nstuck; s++) { sleep(1); nstuck = 0; for (i=0; i<16; i++) { if (th[i] && pthread_tryjoin_np(th[i], NULL) == 0) th[i] = 0; if (th[i]) nstuck++; } }
    printf("copy stress: writes=%ld reads=%ld truncates=%ld copies=%ld threads stuck=%d in_flight=%d pending=%d\n", cs_n[0], cs_n[1], cs_n[2], cs_n[3], nstuck, sfd->fh->in_flight, sfd->fh->adjust_tier_pending); fflush(stdout);
    unlink(cs_local); if (nstuck) _exit(3);
    fclose_lio(sfd); free(b);
}
//** --- Copies of small files while other threads keep moving the data of both files between the metadata and the
//** segment, with a write past the small file limit and then a truncate back down.  Each copier has its own part of the
//** destination, which it clears before each copy and checks after, so a copy that doesn't land shows.  The writes and
//** truncates stay out of those parts.  Copier 0 does local2lio, 1 and 3 lio2lio, and 2 lio2local.
#define CM_R (16*KI)
static char cm_src[1024], cm_local[4][4200];
static long cm_n[4], cm_bad[4], cm_err[4], cm_flips[2];
static void *cm_flipper(void *arg)
{
    long which = (long)arg; ex_off_t max = t.lc->small_files_in_metadata_max_size; char b[4096];
    lio_fd_t *fd = open_at(which ? cm_src : t.path, lio_fopen_flags("r+"));
    memset(b, 'x', sizeof(b));
    while (!__atomic_load_n(&stop, __ATOMIC_RELAXED)) {
        lio_write(fd, b, sizeof(b), max, NULL);
        gop_sync_exec(lio_truncate_gop(fd, 4*CM_R));
        cm_flips[which]++;
    }
    fclose_lio(fd); return(NULL);
}
static void *cm_copier(void *arg)
{
    long me = (long)arg; ex_off_t off = me*CM_R, n, bad, first; int e; char want; FILE *fp;
    char *b = malloc(CM_R), *z = malloc(CM_R);
    lio_fd_t *sfd = open_at(cm_src, lio_fopen_flags("r")), *dfd = open_at(t.path, lio_fopen_flags("r+"));
    memset(z, 'z', CM_R);
    while (!__atomic_load_n(&stop, __ATOMIC_RELAXED)) {
        memset(b, 0, CM_R); want = 'S';
        if (me == 2) {  //** lio2local
            fp = fopen(cm_local[me], "w+");
            e = gop_sync_exec(lio_cp_lio2local_gop(sfd, fp, 0, NULL, 0, CM_R, 0, NULL));
            fflush(fp); rewind(fp); n = fread(b, 1, CM_R, fp); fclose(fp);
        } else {
            lio_write(dfd, z, CM_R, off, NULL);
            if (me == 0) {  //** local2lio, which always goes to the start of the destination
                fp = fopen(cm_local[me], "r"); e = gop_sync_exec(lio_cp_local2lio_gop(fp, dfd, 0, NULL, 0, -1, 0, 0, NULL)); fclose(fp);
                want = 'L';
            } else {
                e = gop_sync_exec(lio_cp_lio2lio_gop(sfd, dfd, 0, NULL, (me == 3) ? CM_R : 0, off, CM_R, 0, NULL));
            }
            n = lio_read(dfd, b, CM_R, off, NULL);
        }
        bad = count_bad(b, 0, CM_R, want, &first);
        if (e != OP_STATE_SUCCESS) {
            if (cm_err[me]++ < 3) printf("  WRONG copier %ld: the copy failed\n", me);
        } else if ((n != CM_R) || bad) {
            if (cm_bad[me]++ < 3) printf("  WRONG copier %ld: read=%" PRId64 " bad=%" PRId64 " want='%c' got='%c'\n", me, n, bad, want, bad ? (b[first] ? b[first] : '0') : want);
        }
        cm_n[me]++;
    }
    fclose_lio(sfd); fclose_lio(dfd); free(b); free(z); return(NULL);
}
static void copy_md(int secs)
{
    pthread_t th[6]; long i; int s, nstuck = 6; lio_path_tuple_t t0 = t; char *b = malloc(4*CM_R); FILE *fp;
    snprintf(cm_src, sizeof(cm_src), "%s.2", t.path);
    for (i=0; i<4; i++) snprintf(cm_local[i], sizeof(cm_local[i]), "%s/copymd_%ld.dat", ht_env("HT_WORK", "."), i);
    fp = fopen(cm_local[0], "w"); memset(b, 'L', CM_R); if (fwrite(b, 1, CM_R, fp) != CM_R) printf("fwrite failed\n"); fclose(fp);
    fill('D', 4*CM_R); t.path = cm_src; fill('S', 4*CM_R); t = t0;
    stop = 0;
    for (i=0; i<4; i++) pthread_create(&th[i], NULL, cm_copier, (void *)i);
    for (i=0; i<2; i++) pthread_create(&th[4+i], NULL, cm_flipper, (void *)i);
    sleep(secs); __atomic_store_n(&stop, 1, __ATOMIC_RELAXED);
    for (s=0; (s<60) && nstuck; s++) { sleep(1); nstuck = 0; for (i=0; i<6; i++) { if (th[i] && pthread_tryjoin_np(th[i], NULL) == 0) th[i] = 0; if (th[i]) nstuck++; } }
    printf("copy md: local2lio=%ld lio2lio=%ld+%ld lio2local=%ld dest flips=%ld source flips=%ld threads stuck=%d\n", cm_n[0], cm_n[1], cm_n[3], cm_n[2], cm_flips[0], cm_flips[1], nstuck);
    if (nstuck) { printf("RESULT: FAIL (%d threads stuck)\n", nstuck); fflush(stdout); _exit(3); }
    for (i=0; i<4; i++) {
        check((i == 0) ? "local2lio" : ((i == 2) ? "lio2local" : "lio2lio"), (cm_n[i] > 0) && (cm_bad[i] == 0) && (cm_err[i] == 0), "copier %ld: copies=%ld wrong data=%ld failed=%ld", i, cm_n[i], cm_bad[i], cm_err[i]);
        unlink(cm_local[i]);
    }
    check("both files changed tiers", (cm_flips[0] > 0) && (cm_flips[1] > 0), "dest=%ld source=%ld", cm_flips[0], cm_flips[1]);
    rm_file(); t.path = cm_src; rm_file(); t = t0; free(b);
    printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail);
}
//** --- The write queue is shared by every handle on the file, and its own handle starts as a copy of the first one to
//** turn it on.  That one's os fd is gone once it's closed, but the others keep using the queue.  A write through the
//** queue that moves the data to the segment then stores the attributes.  Opening in tracking mode gives each handle an
//** os fd, like the FS layer's internal locks do.
static void wq_ofd()
{
    lio_fd_t *a, *b; ex_off_t big = t.lc->small_files_in_metadata_max_size + 4096; char w[1000]; int n;
    memset(w, 'B', sizeof(w));
    fill('A', 1000);
    a = open_at(t.path, lio_fopen_flags("r+") | LIO_ILOCK_TRACK_MODE); lio_wq_enable(a, 64);
    b = open_at(t.path, lio_fopen_flags("r+") | LIO_ILOCK_TRACK_MODE); lio_wq_enable(b, 64);
    check("both handles have an os fd", a->ofd && b->ofd, "a=%p b=%p", (void *)a->ofd, (void *)b->ofd);
    fclose_lio(a);
    n = lio_write(b, w, 1000, big, NULL); check("write through the queue that moves the data to the segment", n == 1000, "returned %d", n);
    check("   the data's in the segment", b->fh->data_size == -1, "data_size=" XOT, b->fh->data_size);
    fclose_lio(b);
    b = fopen_lio("r"); check("size afterwards", lio_size(b) == big+1000, "size=%" PRId64 " want %" PRId64, lio_size(b), big+1000);
    check_bytes("   the start is still there", b, 0, 1000, 'A'); check_bytes("   the gap is 0's", b, 1000, 4096, 0); check_bytes("   the write", b, big, 1000, 'B');
    fclose_lio(b); rm_file();
    printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail);
}
//** --- Reads racing a truncate.  The file's all A's, so anything a read says it returned has to be an A (or a 0 past the end).
//** The buffer is filled with Z's first so a Z is something the read claimed to return but never touched.
static long tz_n, tz_z, tz_other, tz_short, tz_err; static volatile int tz_gate = 0;
static void *tz_read(void *arg)
{
    unsigned s = (long)arg; char *b = malloc(256*KI); ex_off_t off; int n, i, bz, bo;
    while (!__atomic_load_n(&stop, __ATOMIC_RELAXED)) {
        memset(b, 'Z', 256*KI); off = (rand_r(&s) % 16)*256*KI;
        n = lio_read(sfd, b, 256*KI, off, NULL);
        for (i=0, bz=0, bo=0; i<n; i++) { if (b[i] == 'Z') bz++; else if ((b[i] != 'A') && b[i]) bo++; }
        __sync_fetch_and_add(&tz_n, 1); if (bz) __sync_fetch_and_add(&tz_z, 1); if (bo) __sync_fetch_and_add(&tz_other, 1);
        if (n < 0) __sync_fetch_and_add(&tz_err, 1); else if (n < 256*KI) __sync_fetch_and_add(&tz_short, 1);
    }
    free(b); return(NULL);
}
static void trunc_garbage(int nt)
{
    pthread_t th[64]; long i; int r, e = 0; apr_time_t t0, tt = 0;
    for (r=0; r<60; r++) {
        fill('A', 4*MI); sfd = fopen_lio("r+"); stop = 0;
        for (i=0; i<nt; i++) pthread_create(&th[i], NULL, tz_read, (void *)(i + r*100));
        usleep(100000); t0 = apr_time_now(); if (!OKST(gop_sync_exec(lio_truncate_gop(sfd, 100000)))) e++; tt += apr_time_now() - t0;
        usleep(20000); __atomic_store_n(&stop, 1, __ATOMIC_RELAXED);
        for (i=0; i<nt; i++) pthread_join(th[i], NULL);
        fclose_lio(sfd);
    }
    printf("%d reads racing 60 truncates (%d threads, truncate avg %.0f ms, failed %d): returned untouched buffer=%ld wrong data=%ld errors=%ld\n", (int)tz_n, nt, tt/60000.0, e, tz_z, tz_other, tz_err);
}
//** --- Appends racing a truncate.  Readers keep the truncate waiting a bit.  An append that lands at the old end puts the file right back to its old size.
static lio_fd_t *afd; static long at_n;
static void *at_append(void *arg) { char b[4096]; memset(b, 'a', sizeof(b)); (void)arg; while (!__atomic_load_n(&stop, __ATOMIC_RELAXED)) { if (lio_write(afd, b, 4096, 0, NULL) == 4096) __sync_fetch_and_add(&at_n, 1); usleep(200); } return(NULL); }
static void append_trunc(int nt)
{
    pthread_t a[4], r[16]; long i, j, undone = 0; ex_off_t sz; int e = 0;
    for (j=0; j<40; j++) {
        fill('A', 8*MI); sfd = fopen_lio("r+"); afd = fopen_lio("a+"); stop = 0;
        for (i=0; i<nt; i++) pthread_create(&r[i], NULL, tz_read, (void *)(i + j*100));
        for (i=0; i<4; i++) pthread_create(&a[i], NULL, at_append, NULL);
        usleep(50000); if (!OKST(gop_sync_exec(lio_truncate_gop(sfd, 100000)))) e++;
        usleep(20000); __atomic_store_n(&stop, 1, __ATOMIC_RELAXED);
        for (i=0; i<nt; i++) pthread_join(r[i], NULL);
        for (i=0; i<4; i++) pthread_join(a[i], NULL);
        sz = lio_size(sfd); if (sz > 4*MI) undone++;
        fclose_lio(afd); fclose_lio(sfd);
    }
    printf("%ld appends racing 40 truncates (%d readers, failed %d): truncates undone by an append=%ld\n", at_n, nt, e, undone);
}
//** --- Appends and truncates that fail have to give up their turn or everything behind them hangs
#include <signal.h>
static void hung(int sig) { (void)sig; printf("HUNG\nRESULT: FAIL (hung)\n"); fflush(stdout); _exit(3); }
static void *ap_one(void *arg) { long n = wr((lio_fd_t *)arg, 'q', 2*MI, 0); return((void *)n); }
static void append_fail()
{
    lio_fd_t *fd, *rw; int e, n, how; ex_off_t sz; pthread_t th[8]; long i; void *v; int good;
    signal(SIGALRM, hung); alarm(120);
    real_sma = t.lc->os->set_multiple_attrs; t.lc->os->set_multiple_attrs = bad_sma;
    real_smai = t.lc->os->set_multiple_attrs_immediate; t.lc->os->set_multiple_attrs_immediate = bad_smai;
    fill('A', 8*MI); fd = fopen_bad("a"); fail_writes = 1; n_inj = 0; n = wr(fd, 'B', 2*MI, 0); fail_writes = 0;
    check("append in the segment that fails", (n < 0) && n_inj, "write=%d", n);
    sz = lio_size(fd); n = wr(fd, 'C', 2*MI, 0); check("   the next one", (n == 2*MI) && (lio_size(fd) == sz+2*MI), "write=%d size=" XOT, n, lio_size(fd));
    e = gop_sync_exec(lio_truncate_gop(fd, 8*MI)); check("   truncate", OKST(e) && (lio_size(fd) == 8*MI), "status=%d", e);
    n = wr(fd, 'D', 4096, 0); check("   another", (n == 4096) && (lio_size(fd) == 8*MI+4096), "write=%d", n); CLOSE_OK("   close", fd);
    fd = fopen_lio("r"); check_bytes("   start of the file", fd, 0, 8*MI, 'A'); check_bytes("   the append", fd, 8*MI, 4096, 'D'); fclose_lio(fd); rm_file();

    fill('A', 8*MI); fd = fopen_bad("a"); fail_writes = 1; for (i=0; i<8; i++) pthread_create(&th[i], NULL, ap_one, fd);
    for (i=0, good=0; i<8; i++) { pthread_join(th[i], &v); if ((long)v < 0) good++; } fail_writes = 0; check("8 at once that all fail", good == 8, "failed=%d", good);
    for (i=0; i<8; i++) pthread_create(&th[i], NULL, ap_one, fd); for (i=0, good=0; i<8; i++) { pthread_join(th[i], &v); if ((long)v == 2*MI) good++; } check("   then 8 that don't", good == 8, "worked=%d", good); fclose_lio(fd); rm_file();

    for (how=0; how<2; how++) {
        fill('A', 1000); fd = fopen_bad("a"); BREAK(); n = wr(fd, 'B', 2*MI, 0); FIX(); check("append that has to move the file to the segment and can't", (n < 0) && n_inj && (lio_size(fd) == 1000), "write=%d size=" XOT, n, lio_size(fd));
        n = wr(fd, 'C', 2*MI, 0); check("   the next one", (n == 2*MI) && (lio_size(fd) == 2*MI+1000), "write=%d", n); CLOSE_OK("   close", fd);
        fd = fopen_lio("r"); check_bytes("   start of the file", fd, 0, 1000, 'A'); check_bytes("   the append", fd, 1000, 2*MI, 'C'); fclose_lio(fd); rm_file();

        fill('A', 1000); fd = fopen_bad("a"); rw = fopen_lio("r+"); BREAK(); e = gop_sync_exec(lio_truncate_gop(rw, 8*MI)); FIX(); check("growing truncate that fails", !OKST(e) && n_inj, "status=%d", e);
        n = wr(fd, 'C', 4096, 0); check("   append after it", (n == 4096) && (lio_size(fd) == 5096), "write=%d size=" XOT, n, lio_size(fd));
        e = gop_sync_exec(lio_truncate_gop(rw, 8*MI)); check("   truncate that works", OKST(e) && (lio_size(fd) == 8*MI), "status=%d", e); n = wr(fd, 'D', 4096, 0); check("   append after it", (n == 4096) && (lio_size(fd) == 8*MI+4096), "write=%d", n); fclose_lio(rw); fclose_lio(fd); rm_file();
    }
    fill('A', 8*MI); fd = fopen_bad("a");
    if (fd->fh->stream) {
        n = wr(fd, 'B', 4096, 0); fail_writes = 1; e = gop_sync_exec(lio_truncate_gop(fd, 4*MI)); check("truncate that can't flush the stream", (n == 4096) && !OKST(e), "write=%d status=%d", n, e);
        fail_writes = 0; n = wr(fd, 'C', 4096, 0); check("   append after it goes after what's in the stream", (n == 4096) && (lio_size(fd) == 8*MI+8192), "write=%d size=" XOT, n, lio_size(fd));
        e = gop_sync_exec(lio_truncate_gop(fd, 4*MI)); n = wr(fd, 'D', 4096, 0); check("   truncate that works and then an append", OKST(e) && (n == 4096) && (lio_size(fd) == 4*MI+4096), "status=%d write=%d size=" XOT, e, n, lio_size(fd));
    }
    fclose_lio(fd); rm_file(); alarm(0);
    printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail);
}
//** --- Reads past the end of data kept in the metadata, like a read that lost the race with a truncate: its size check
//** came before the truncate.  lio_read_ex() stops at the end now, like pread(), so these go straight to the handle's read
//** op the way lio_read_ex() did before it checked the size.  rexeof checks lio_read_ex() itself.
static void *lib_malloc(size_t n)   //** For what the library frees.  When it tracks its memory it has its own malloc
{
    static void *(*f)(size_t) = NULL;
    if (!f) { f = (void *(*)(size_t))dlsym(RTLD_DEFAULT, "_tm_malloc"); if (!f) f = malloc; }
    return(f(n));
}
static gop_op_generic_t *raw_read_ex_gop(lio_fd_t *fd, int n_iov, ex_tbx_iovec_t *iov, tbx_tbuf_t *tb, ex_off_t boff)
{
    lio_rw_op_t *op = lib_malloc(sizeof(lio_rw_op_t));
    memset(op, 0, sizeof(lio_rw_op_t)); op->fd = fd; op->n_iov = n_iov; op->iov = iov; op->buffer = tb; op->boff = boff;
    return(fd->read_gop(op));
}
static void past_end()
{
    lio_fd_t *fd; char *b = malloc(64*KI), *v; tbx_tbuf_t tb; ex_tbx_iovec_t iov[2]; struct iovec vec[3]; ex_off_t f; int e, w;
    fill('A', 10000);
    for (w=0; w<2; w++) {
        fd = fopen_lio("r+"); if (w) lio_wq_enable(fd, 64);
        check(w ? "data is in the metadata (WQ)" : "data is in the metadata", fd->fh->data_size == 10000, "data_size=" XOT, fd->fh->data_size);
#define RD(o, l) memset(b, 'Z', 64*KI); tbx_tbuf_single(&tb, l, b); ex_iovec_single(&iov[0], o, l); e = gop_sync_exec(raw_read_ex_gop(fd, 1, iov, &tb, 0))
        RD(0, 10000); check("   all of it", OKST(e) && !count_bad(b, 0, 10000, 'A', &f) && !count_bad(b, 10000, 64*KI, 'Z', &f), "status=%d", e);
        RD(5000, 5000); check("   up to the end", OKST(e) && !count_bad(b, 0, 5000, 'A', &f) && !count_bad(b, 5000, 64*KI, 'Z', &f), "status=%d", e);
        RD(8000, 8192); check("   over the end", OKST(e) && !count_bad(b, 0, 2000, 'A', &f) && !count_bad(b, 2000, 8192, 0, &f) && !count_bad(b, 8192, 64*KI, 'Z', &f), "status=%d", e);
        RD(10000, 4096); check("   at the end", OKST(e) && !count_bad(b, 0, 4096, 0, &f) && !count_bad(b, 4096, 64*KI, 'Z', &f), "status=%d", e);
        RD(1*MI, 4096); check("   way past the end", OKST(e) && !count_bad(b, 0, 4096, 0, &f) && !count_bad(b, 4096, 64*KI, 'Z', &f), "status=%d", e);
        memset(b, 'Z', 64*KI); tbx_tbuf_single(&tb, 4096, b); ex_iovec_single(&iov[0], 9000, 8192); e = w ? OP_STATE_SUCCESS : gop_sync_exec(raw_read_ex_gop(fd, 1, iov, &tb, 0));   //** Range is bigger than the buffer like a readahead
        check("   buffer smaller than the range", OKST(e) && (w || (!count_bad(b, 0, 1000, 'A', &f) && !count_bad(b, 1000, 4096, 0, &f))) && !count_bad(b, 4096, 64*KI, 'Z', &f), "status=%d", e);
        memset(b, 'Z', 64*KI); tbx_tbuf_single(&tb, 8192, b); ex_iovec_single(&iov[0], 9000, 4096); ex_iovec_single(&iov[1], 0, 4096); e = gop_sync_exec(raw_read_ex_gop(fd, 2, iov, &tb, 0));
        check("   2 ranges, over the end then the start", OKST(e) && !count_bad(b, 0, 1000, 'A', &f) && !count_bad(b, 1000, 4096, 0, &f) && !count_bad(b, 4096, 8192, 'A', &f) && !count_bad(b, 8192, 64*KI, 'Z', &f), "status=%d", e);
        v = malloc(6000); memset(v, 'Z', 6000); vec[0].iov_base = v; vec[0].iov_len = 1500; vec[1].iov_base = v+1500; vec[1].iov_len = 2500; vec[2].iov_base = v+4000; vec[2].iov_len = 2000;
        e = lio_readv(fd, vec, 3, 6000, 8000, NULL); check("   readv over the end", (e == 2000) && !count_bad(v, 0, 2000, 'A', &f) && !count_bad(v, 2000, 6000, 'Z', &f), "returned %d", e); free(v);
        fclose_lio(fd);
    }
    fd = fopen_lio("w+"); RD(0, 4096); check("empty file", OKST(e) && !count_bad(b, 0, 4096, 0, &f), "status=%d data_size=" XOT, e, fd->fh->data_size); fclose_lio(fd); free(b);
    printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail);
}
//** --- The same for data in the segment.  The segment fails a read past its end, so a read that lost the race failed
//** with EIO.  With the stream buffer the end was zeroed with tbx_tbuf_memset(), which does nothing if the range runs past
//** the buffer, like lio_read()'s readahead.  So the end of the buffer was left as it was and counted.  If the file ended
//** past the buffer it looped forever holding the file's lock.  Now what's past the end reads as 0's, like data in the
//** metadata, and just what fits in the buffer is stored.  Each read uses a new handle so the stream buffer's empty.
//** Run with and without the stream buffer.  spec says what the buffer should hold: runs of a count and 'A' for data,
//** 'z' for 0's.  The rest of it has to be untouched.
static int seg_bad(char *b, ex_off_t len, const char *spec)
{
    ex_off_t at = 0, n, first, bad = 0; char c; int k;
    while (sscanf(spec, "%" SCNd64 "%c%n", &n, &c, &k) == 2) { bad += count_bad(b, at, at+n, (c == 'z') ? 0 : c, &first); at += n; spec += k; }
    return(bad + count_bad(b, at, len, 'Z', &first));
}
static void past_seg()
{
    ex_off_t sz = 3*MI; lio_fd_t *fd; char b[400]; tbx_tbuf_t tb; ex_tbx_iovec_t ex[2]; gop_op_status_t s; int w, on;
    #define RS(what, n_iov, bsize, want, spec) do { fd = fopen_lio("r"); if (w) lio_wq_enable(fd, 64); memset(b, 'Z', sizeof(b)); tbx_tbuf_single(&tb, bsize, b); \
        s = gop_sync_exec_status(raw_read_ex_gop(fd, n_iov, ex, &tb, 0)); \
        check(what, (s.op_status == OP_STATE_SUCCESS) && (s.error_code == (want)) && !seg_bad(b, sizeof(b), spec), "status=%d count=%d want %d", s.op_status, s.error_code, (int)(want)); \
        fclose_lio(fd); } while (0)

    signal(SIGALRM, hung); alarm(120);
    fill('A', sz);
    fd = fopen_lio("r"); on = (fd->fh->stream != NULL); fclose_lio(fd);
    for (w=0; w<2; w++) {
        printf("  %s, stream buffer %s\n", w ? "work queue" : "no work queue", on ? "on" : "off");
        ex_iovec_single(&ex[0], sz-50, 100);
        RS("   100 bytes across the end into 100 bytes", 1, 100, 100, "50A50z");
        RS("   into 60 bytes", 1, 60, 60, "50A10z");
        RS("   into 40 bytes, the end is past the buffer", 1, 40, 40, "40A");
        ex_iovec_single(&ex[0], sz+1000, 100);
        RS("   100 bytes past the end", 1, 100, 100, "100z");
        ex_iovec_single(&ex[0], sz-50, 100); ex_iovec_single(&ex[1], 0, 100);
        RS("   2 ranges, across the end then the start", 2, 200, 200, "50A50z100A");
        ex_iovec_single(&ex[0], 0, 100); ex_iovec_single(&ex[1], sz-50, 100);
        RS("   2 ranges, the start then across the end past the buffer", 2, 120, 120, "120A");
        ex_iovec_single(&ex[0], sz-200, 100);
        RS("   all of it there still works", 1, 100, 100, "100A");
    }
    alarm(0); rm_file();
    printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail);
    #undef RS
}
//** --- lio_readv() and lio_writev() take an iovec list and the size to do.  A negative count is EINVAL, like readv(),
//** and so is a size bigger than the iovecs hold.  Before, a negative count made the op too small for what was stored in
//** it, and the I/O ran past the iovecs.  A handle that can't write gets EBADF first, like Linux.  None of them move the
//** position or change the file.  A size smaller than the iovecs is fine and just that much is done.  lio_write_ex()
//** with a negative number of ranges is EINVAL too, like lio_read_ex().  It returned 0.  So are reads and writes at a
//** negative offset or ending past EX_OFF_MAX, and seeks past it are ERANGE.  See below.
static void iov_bad()
{
    lio_fd_t *fd; char *b = malloc(10), c[20]; struct iovec v[2]; ex_off_t first, pos; int n; tbx_tbuf_t tb; ex_tbx_iovec_t ex;
    fill('A', 5000);
    fd = fopen_lio("r+");
    v[0].iov_base = b; v[0].iov_len = 10; memset(b, 'Z', 10);
    n = lio_readv(fd, v, -1, 10, -1, NULL); check("lio_readv() with -1 iovecs is EINVAL", n == -EINVAL, "returned %d", n);
    n = lio_readv(fd, v, -1, 0, -1, NULL); check("   with a size of 0 too, like readv()", n == -EINVAL, "returned %d", n);
    n = lio_readv(fd, v, 1, 100, -1, NULL); check("lio_readv() of 100 bytes into a 10 byte iovec is EINVAL", (n == -EINVAL) && !count_bad(b, 0, 10, 'Z', &first), "returned %d", n);
    n = lio_readv(fd, v, 0, 10, -1, NULL); check("lio_readv() of 10 bytes with no iovecs is EINVAL", n == -EINVAL, "returned %d", n);
    n = lio_writev(fd, v, -1, 10, -1, NULL); check("lio_writev() with -1 iovecs is EINVAL", n == -EINVAL, "returned %d", n);
    n = lio_writev(fd, v, -1, 0, -1, NULL); check("   with a size of 0 too", n == -EINVAL, "returned %d", n);
    n = lio_writev(fd, v, 1, 100, -1, NULL); check("lio_writev() of 100 bytes from a 10 byte iovec is EINVAL", n == -EINVAL, "returned %d", n);
    tbx_tbuf_single(&tb, 10, b); ex_iovec_single(&ex, 0, 10);
    n = lio_write_ex(fd, -1, &ex, &tb, 0, NULL); check("lio_write_ex() with -1 ranges is EINVAL, like pwritev()", n == -EINVAL, "returned %d", n);
    n = lio_read_ex(fd, -1, &ex, &tb, 0, NULL); check("   and lio_read_ex()", n == -EINVAL, "returned %d", n);
    check("   none of them moved the position", lio_tell(fd) == 0, "position=" XOT, lio_tell(fd));
    check_bytes("   or changed the file", fd, 0, 5000, 'A');
    n = lio_readv(fd, v, 1, 5, 0, NULL); check("lio_readv() of 5 bytes into a 10 byte iovec reads 5", (n == 5) && !count_bad(b, 0, 5, 'A', &first) && !count_bad(b, 5, 10, 'Z', &first), "returned %d", n);
    memset(c, 'B', sizeof(c)); v[0].iov_base = c; v[0].iov_len = 10; v[1].iov_base = c+10; v[1].iov_len = 10;
    n = lio_writev(fd, v, 2, 15, 0, NULL); check("lio_writev() of 15 bytes from 2 10 byte iovecs writes 15", n == 15, "returned %d", n);
    check_bytes("   the 15 written", fd, 0, 15, 'B'); check_bytes("   the rest", fd, 15, 4985, 'A');
    n = lio_readv(fd, v, 0, 0, 0, NULL); check("no iovecs and a size of 0 is 0", n == 0, "returned %d", n);
    fclose_lio(fd);

    fd = fopen_lio("r");
    v[0].iov_base = b; v[0].iov_len = 10;
    n = lio_writev(fd, v, -1, 10, -1, NULL); check("lio_writev() with -1 iovecs on a read only handle is EBADF", n == -EBADF, "returned %d", n);
    n = lio_writev(fd, v, -1, 0, -1, NULL); check("   with a size of 0 too", n == -EBADF, "returned %d", n);
    n = lio_writev(fd, v, 1, 100, 0, NULL); check("   of 100 bytes from a 10 byte iovec", n == -EBADF, "returned %d", n);
    n = lio_write_ex(fd, -1, &ex, &tb, 0, NULL); check("   lio_write_ex() with -1 ranges", n == -EBADF, "returned %d", n);
    check("   none of them moved the position", lio_tell(fd) == 0, "position=" XOT, lio_tell(fd));
    n = lio_write(fd, c, 10, EX_OFF_MAX-5, NULL); check("   lio_write() of 10 bytes at EX_OFF_MAX-5", n == -EBADF, "returned %d", n);
    fclose_lio(fd);

    //** Offsets.  A negative one, or a range ending past the biggest offset, is EINVAL, like pread() and pwrite().  Its end
    //** wrapped, so a write said it was done and wasn't, or grew the file with 0's, a read said it read what was left in its
    //** buffer, and the position went negative.  It's all on a small file so a library without the fix keeps it in the
    //** metadata.  A write ending at EX_OFF_MAX isn't tried since that one would move the data to the segment.
    fill('A', 5000); fd = fopen_lio("r+");
    if (fd->fh->data_size < 0) {
        check("the 5000 byte file's data is in the metadata", 0, "so the offsets aren't tried");
    } else {
        memset(c, 'B', sizeof(c)); tbx_tbuf_single(&tb, 20, c); v[0].iov_base = c; v[0].iov_len = 20;
        ex_iovec_single(&ex, -100, 10); n = lio_write_ex(fd, 1, &ex, &tb, 0, NULL); check("lio_write_ex() at -100 is EINVAL, like pwritev()", n == -EINVAL, "returned %d", n);
        ex_iovec_single(&ex, -10, 20); n = lio_write_ex(fd, 1, &ex, &tb, 0, NULL); check("   at -10 for 20 bytes, ending inside the file", n == -EINVAL, "returned %d", n);
        ex_iovec_single(&ex, EX_OFF_MAX-5, 10); n = lio_write_ex(fd, 1, &ex, &tb, 0, NULL); check("   10 bytes at EX_OFF_MAX-5", n == -EINVAL, "returned %d", n);
        memset(c, 'Z', sizeof(c));
        ex_iovec_single(&ex, -100, 10); n = lio_read_ex(fd, 1, &ex, &tb, 0, NULL); check("lio_read_ex() at -100 is EINVAL", n == -EINVAL, "returned %d", n);
        ex_iovec_single(&ex, EX_OFF_MAX-5, 10); n = lio_read_ex(fd, 1, &ex, &tb, 0, NULL); check("   10 bytes at EX_OFF_MAX-5", n == -EINVAL, "returned %d", n);
        check("   neither stored anything in the buffer", !count_bad(c, 0, 20, 'Z', &first), "1st byte='%c'", c[0] ? c[0] : '0');
        memset(c, 'B', sizeof(c));
        n = lio_write(fd, c, 10, EX_OFF_MAX-5, NULL); check("lio_write() of 10 bytes at EX_OFF_MAX-5 is EINVAL", n == -EINVAL, "returned %d", n);
        n = lio_writev(fd, v, 1, 10, EX_OFF_MAX-5, NULL); check("   lio_writev()", n == -EINVAL, "returned %d", n);
        n = lio_read(fd, c, 10, EX_OFF_MAX-5, NULL); check("   lio_read(), which returned 0", n == -EINVAL, "returned %d", n);
        n = lio_readv(fd, v, 1, 10, EX_OFF_MAX-5, NULL); check("   lio_readv()", n == -EINVAL, "returned %d", n);
        pos = lio_seek(fd, EX_OFF_MAX-5, SEEK_SET); check("seeking to EX_OFF_MAX-5 works", pos == EX_OFF_MAX-5, "returned " XOT, pos);
        n = lio_write(fd, c, 10, -1, NULL); check("   a write of 10 bytes there is EINVAL", n == -EINVAL, "returned %d", n);
        n = lio_writev(fd, v, 1, 10, -1, NULL); check("   lio_writev()", n == -EINVAL, "returned %d", n);
        n = lio_read(fd, c, 10, -1, NULL); check("   lio_read()", n == -EINVAL, "returned %d", n);
        n = lio_readv(fd, v, 1, 10, -1, NULL); check("   lio_readv()", n == -EINVAL, "returned %d", n);
        check("   none of them moved the position, which went negative", lio_tell(fd) == EX_OFF_MAX-5, "position=" XOT, lio_tell(fd));
        pos = lio_seek(fd, 10, SEEK_CUR); check("   seeking 10 more is ERANGE", (pos == -ERANGE) && (lio_tell(fd) == EX_OFF_MAX-5), "returned " XOT " position=" XOT, pos, lio_tell(fd));
        pos = lio_seek(fd, EX_OFF_MAX, SEEK_END); check("seeking EX_OFF_MAX from the end is ERANGE", pos == -ERANGE, "returned " XOT, pos);
        pos = lio_seek(fd, EX_OFF_MAX-5000, SEEK_END); check("   EX_OFF_MAX-5000 gets to EX_OFF_MAX", pos == EX_OFF_MAX, "returned " XOT, pos);
        check("none of them changed the file", lio_size(fd) == 5000, "size=" XOT, lio_size(fd)); check_bytes("   data", fd, 0, 5000, 'A');
    }
    fclose_lio(fd); rm_file(); free(b);
    printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail);
}
//** --- lio_read_ex() stops at the end of the file like pread().  Ranges are read in order until one reaches past the end,
//** which is cut off there, and the rest aren't read.  So the count is how much of the buffer has data, with nothing after
//** it, and the rest of the buffer is left alone.  Before, data in the metadata read 0's past the end and returned the full
//** count, and data in the segment failed with EIO.  The count leaves out what didn't fit in the buffer past boff, which it
//** used to count.  No ranges read nothing, where the work queue read the 1st anyway, or crashed with a NULL list.  A
//** negative number of ranges or a boff outside the buffer is EINVAL.  On a file in the metadata and one in the segment,
//** with and without the work queue.
static void read_ex_eof()
{
    ex_off_t sizes[] = { 10000, 3*MI }, sz; lio_fd_t *fd; char b[300]; tbx_tbuf_t tb; ex_tbx_iovec_t ex[2]; int i, w, n, ok;
    #define RX(what, n_iov, list, bsize, boff, want, a_lo, a_hi) do { memset(b, 'Z', sizeof(b)); tbx_tbuf_single(&tb, bsize, b); n = lio_read_ex(fd, n_iov, list, &tb, boff, NULL); \
        ok = (n == (want)) && !count_bad(b, 0, a_lo, 'Z', &first) && !count_bad(b, a_lo, a_hi, 'A', &first) && !count_bad(b, a_hi, sizeof(b), 'Z', &first); \
        check(what, ok, "returned %d want %d", n, (int)(want)); } while (0)
    ex_off_t first;

    for (i=0; i<2; i++) for (w=0; w<2; w++) {
        sz = sizes[i]; printf("  %" PRId64 " byte file, %s\n", sz, w ? "work queue" : "no work queue");
        fill('A', sz); fd = fopen_lio("r"); if (w) lio_wq_enable(fd, 64);
        ex_iovec_single(&ex[0], sz-50, 100);
        RX("   100 bytes across the end gets the 50 there", 1, ex, 100, 0, 50, 0, 50);
        ex_iovec_single(&ex[0], sz, 100);
        RX("   at the end is 0", 1, ex, 100, 0, 0, 0, 0);
        ex_iovec_single(&ex[0], sz+1000, 100);
        RX("   past the end is 0", 1, ex, 100, 0, 0, 0, 0);
        ex_iovec_single(&ex[0], 0, 100); ex_iovec_single(&ex[1], sz-50, 100);
        RX("   2 ranges, the 2nd across the end", 2, ex, 200, 0, 150, 0, 150);
        ex_iovec_single(&ex[0], sz-50, 100); ex_iovec_single(&ex[1], 0, 100);
        RX("   2 ranges, the 1st across the end so the 2nd isn't read", 2, ex, 200, 0, 50, 0, 50);
        ex_iovec_single(&ex[0], 0, 100); ex_iovec_single(&ex[1], sz+10, 100);
        RX("   2 ranges, the 2nd past the end", 2, ex, 200, 0, 100, 0, 100);
        ex_iovec_single(&ex[0], 0, 50);
        RX("   50 bytes into a 100 byte buffer at boff 60 gets the 40 that fit", 1, ex, 100, 60, 40, 60, 100);
        ex_iovec_single(&ex[0], 0, 200);
        RX("   200 bytes into a 100 byte buffer gets 100", 1, ex, 100, 0, 100, 0, 100);
        ex_iovec_single(&ex[0], 0, 100);
        RX("   no ranges reads nothing", 0, ex, 100, 0, 0, 0, 0);
        RX("   no ranges and no list", 0, NULL, 100, 0, 0, 0, 0);
        RX("   -1 ranges is EINVAL", -1, ex, 100, 0, -EINVAL, 0, 0);
        RX("   a boff past the buffer is EINVAL", 1, ex, 100, 101, -EINVAL, 0, 0);
        RX("   a negative boff is EINVAL", 1, ex, 100, -1, -EINVAL, 0, 0);
        ex_iovec_single(&ex[0], 0, 100);
        RX("   all of it there still works", 1, ex, 100, 0, 100, 0, 100);
        fclose_lio(fd);
    }
    printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail);
    #undef RX
}
//** --- The write queue is shared by every handle on the file.  Each handle's own open mode decides if it can write
static void wq_mode()
{
    ex_off_t sz[2] = { 5000, 4*MI }; lio_fd_t *r, *w; char b[1000], m[100]; int n, i;
    memset(b, 'B', sizeof(b));
    for (i=0; i<2; i++) {
        fill('A', sz[i]); printf(" %" PRId64 " byte file\n", sz[i]);
        w = fopen_lio("r+"); lio_wq_enable(w, 64);
        n = lio_write(w, b, 1000, 0, NULL); check("   writer alone: write", n == 1000, "returned %d", n);
        fclose_lio(w);
        r = fopen_lio("r");  lio_wq_enable(r, 64);
        w = fopen_lio("r+"); lio_wq_enable(w, 64);
        n = lio_write(w, b, 1000, 1000, NULL); check("   read only handle opened first, then a writer: write", n == 1000, "returned %d", n);
        fclose_lio(w); fclose_lio(r);
        w = fopen_lio("r+"); lio_wq_enable(w, 64);
        r = fopen_lio("r");  lio_wq_enable(r, 64);
        n = lio_write(r, b, 1000, 2000, NULL); check("   writer opened first: write on the read only handle fails", n != 1000, "returned %d", n);
        fclose_lio(r); fclose_lio(w);
        r = fopen_lio("r"); snprintf(m, sizeof(m), "   size afterwards"); check(m, lio_size(r) == sz[i], "size=%" PRId64, lio_size(r));
        check_bytes("   the 2 writes are there", r, 0, 2000, 'B'); check_bytes("   and nothing else changed", r, 2000, 1000, 'A'); fclose_lio(r);
    }
    printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail);
}

//** --- lio_seek from the end, then writing there.  Small files are kept in the metadata so their segment is empty
static void seek_end()
{
    ex_off_t sz[2] = { 5000, 3*MI }, p; lio_fd_t *fd; char b[100]; int n, i;
    memset(b, 'B', sizeof(b));
    for (i=0; i<2; i++) {
        fill('A', sz[i]); printf(" %" PRId64 " byte file\n", sz[i]);
        fd = fopen_lio("r+");
        p = lio_seek(fd, 0, SEEK_END); check("   seek(0, SEEK_END) is the size", p == sz[i], "got %" PRId64 " want %" PRId64, p, sz[i]);
        n = lio_write(fd, b, 100, -1, NULL); check("   write there", n == 100, "returned %d", n);
        p = lio_seek(fd, 0, SEEK_CUR); check("   position after the write", p == sz[i]+100, "got %" PRId64 " want %" PRId64, p, sz[i]+100);
        p = lio_seek(fd, -50, SEEK_END); check("   seek(-50, SEEK_END) counts what was just written", p == sz[i]+50, "got %" PRId64 " want %" PRId64, p, sz[i]+50);
        n = lio_write(fd, b, 10, -1, NULL); check("   write there", n == 10, "returned %d", n);
        p = lio_seek(fd, 20, SEEK_END); check("   seek(20, SEEK_END) goes past the end", p == sz[i]+120, "got %" PRId64 " want %" PRId64, p, sz[i]+120);
        fclose_lio(fd);
        fd = fopen_lio("r"); check("   size afterwards", lio_size(fd) == sz[i]+100, "size=%" PRId64 " want %" PRId64, lio_size(fd), sz[i]+100);
        check_bytes("   the start wasn't touched", fd, 0, sz[i], 'A'); check_bytes("   the writes are at the end", fd, sz[i], 100, 'B'); fclose_lio(fd);
    }
    printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail);
}

//** --- The write queue with a buffer offset (boff), and with buffers longer than the I/O.  Each task has to use only its
//** own bytes, starting at boff, even when the queue merges it with its neighbors.  Many are queued at once so they merge.
#define WB_N 64
#define WB_LEN 4096
static void wq_boff()
{
    ex_off_t sizes[2] = { 4*MI, 300*KI }, boff[WB_N], first, blen; lio_fd_t *fd; tbx_tbuf_t tb[WB_N], tb0; ex_tbx_iovec_t iov[WB_N], iov0;
    char *b[WB_N], *b0 = malloc(8192), *r = malloc(WB_N*WB_LEN); gop_opque_t *q; int i, s, e, n, bad;
    for (s=0; s<2; s++) {
        fill('A', sizes[s]); printf(" %" PRId64 " byte file\n", sizes[s]);
        fd = fopen_lio("r+"); lio_wq_enable(fd, 64);

        memset(b0, 'x', 4096); memset(b0+4096, 'B', 4096); tbx_tbuf_single(&tb0, 8192, b0); ex_iovec_single(&iov0, 0, 4096);
        e = lio_write_ex(fd, 1, &iov0, &tb0, 4096, NULL); check("   one write from the middle of its buffer", e == 4096, "returned %d", e);
        memset(b0, 0, 8192); n = lio_read(fd, b0, 4096, 0, NULL); check("      read back", (n == 4096) && (count_bad(b0, 0, 4096, 'B', &first) == 0), "read=%d", n);

        q = gop_opque_new();
        for (i=0; i<WB_N; i++) {
            boff[i] = (i%3) * 100; blen = boff[i] + WB_LEN + 500;
            b[i] = malloc(blen); memset(b[i], 'x', boff[i]); memset(b[i]+boff[i], 'a'+(i%26), WB_LEN); memset(b[i]+boff[i]+WB_LEN, 'y', 500);
            tbx_tbuf_single(&tb[i], blen, b[i]); ex_iovec_single(&iov[i], 8192 + i*WB_LEN, WB_LEN);
            gop_opque_add(q, lio_write_ex_gop(fd, 1, &iov[i], &tb[i], boff[i], NULL));
        }
        e = opque_waitall(q); gop_opque_free(q, OP_DESTROY);
        check("   64 writes at once, junk around each one's data", e == OP_STATE_SUCCESS, "status=%d", e);
        memset(r, 0, WB_N*WB_LEN); n = lio_read(fd, r, WB_N*WB_LEN, 8192, NULL);
        for (bad=0, i=0; i<WB_N; i++) if (count_bad(r, i*WB_LEN, (i+1)*WB_LEN, 'a'+(i%26), &first)) bad++;
        check("      read back", (n == WB_N*WB_LEN) && (bad == 0), "read=%d blocks wrong=%d", n, bad);

        q = gop_opque_new();
        for (i=0; i<WB_N; i++) { memset(b[i], 'x', boff[i] + WB_LEN + 500); gop_opque_add(q, lio_read_ex_gop(fd, 1, &iov[i], &tb[i], boff[i], NULL)); }
        e = opque_waitall(q); gop_opque_free(q, OP_DESTROY);
        for (bad=0, i=0; i<WB_N; i++) {
            if (count_bad(b[i], 0, boff[i], 'x', &first) || count_bad(b[i], boff[i], boff[i]+WB_LEN, 'a'+(i%26), &first) || count_bad(b[i], boff[i]+WB_LEN, boff[i]+WB_LEN+500, 'x', &first)) bad++;
        }
        check("   64 reads at once into the middle of longer buffers", (e == OP_STATE_SUCCESS) && (bad == 0), "status=%d buffers wrong=%d", e, bad);
        CLOSE_OK("   close", fd);

        fd = fopen_lio("r"); check_bytes("   after reopening, the first write", fd, 0, 4096, 'B');
        memset(r, 0, WB_N*WB_LEN); n = lio_read(fd, r, WB_N*WB_LEN, 8192, NULL);
        for (bad=0, i=0; i<WB_N; i++) if (count_bad(r, i*WB_LEN, (i+1)*WB_LEN, 'a'+(i%26), &first)) bad++;
        check("   after reopening, the 64 writes", (n == WB_N*WB_LEN) && (bad == 0), "read=%d blocks wrong=%d", n, bad);
        fclose_lio(fd);
        for (i=0; i<WB_N; i++) free(b[i]);
    }
    free(b0); free(r); rm_file();
    printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail);
}

//** --- How many files the write queue works on at once.  That's wq_n in the lio section, so with more files than that
//** waiting, no more than wq_n of them should have writes going.  A hook on the segment write counts the files with
//** one going and holds each write a little so they overlap.  Each wave starts with one file's write, which keeps the
//** queue busy until the others are all waiting, so the next round has more files than wq_n.
#define WL_MAX 64
static const lio_segment_vtable_t *wl_real = NULL; static lio_segment_vtable_t wl_vt;
static lio_segment_t *wl_seg[WL_MAX]; static int wl_going[WL_MAX+1], wl_nfiles, wl_now, wl_max;
static pthread_mutex_t wl_lock = PTHREAD_MUTEX_INITIALIZER;
static gop_op_generic_t *wl_write(lio_segment_t *seg, data_attr_t *da, lio_segment_rw_hints_t *hints, int n_iov, ex_tbx_iovec_t *iov, tbx_tbuf_t *buffer, ex_off_t boff, int timeout)
{
    int i;
    for (i=0; (i<wl_nfiles) && (wl_seg[i] != seg); i++) {}
    pthread_mutex_lock(&wl_lock); if (wl_going[i]++ == 0) wl_now++; if (wl_now > wl_max) wl_max = wl_now; pthread_mutex_unlock(&wl_lock);
    usleep(100000);
    pthread_mutex_lock(&wl_lock); if (--wl_going[i] == 0) wl_now--; pthread_mutex_unlock(&wl_lock);
    return(wl_real->write(seg, da, hints, n_iov, iov, buffer, boff, timeout));
}
static void wq_limit()
{
    int limit = tbx_inip_get_integer(lio_gc->ifd, lio_gc->section_name, "wq_n", 5), nf, i, w, e, bad; lio_path_tuple_t t0 = t;
    char p[WL_MAX][1024]; lio_fd_t *fd[WL_MAX]; tbx_tbuf_t tb[WL_MAX]; ex_tbx_iovec_t iov[WL_MAX]; char *b = malloc(256*KI); gop_opque_t *q; ex_off_t first;
    if (limit < 1) limit = 1;
    nf = limit + 3; if (nf > WL_MAX) nf = WL_MAX;
    printf(" wq_n=%d, %d files\n", limit, nf);
    for (i=0; i<nf; i++) {
        snprintf(p[i], sizeof(p[i]), "%s.wq%d", t0.path, i); t.path = p[i]; fill('A', 2*MI); fd[i] = fopen_lio("r+"); t = t0;
        lio_wq_enable(fd[i], 64);
        if (!wl_real) { wl_real = (const lio_segment_vtable_t *)fd[i]->fh->seg->obj.vtable; wl_vt = *wl_real; wl_vt.write = wl_write; }
        wl_seg[i] = fd[i]->fh->seg; fd[i]->fh->seg->obj.vtable = (tbx_vtable_t *)&wl_vt;
    }
    wl_nfiles = nf; wl_max = 0; wl_now = 0;
    memset(b, 'W', 64*KI);
    for (w=0; w<4; w++) {
        q = gop_opque_new();
        for (i=0; i<nf; i++) {
            tbx_tbuf_single(&tb[i], 64*KI, b); ex_iovec_single(&iov[i], w*64*KI, 64*KI);
            gop_opque_add(q, lio_write_ex_gop(fd[i], 1, &iov[i], &tb[i], 0, NULL));
            if (i == 0) usleep(20000);  //** The 1st one keeps the queue busy so the rest are all waiting together
        }
        e = opque_waitall(q); gop_opque_free(q, OP_DESTROY);
        if (e != OP_STATE_SUCCESS) check("   writes", 0, "wave %d status=%d", w, e);
    }
    check("most files with writes going at once", wl_max == ((nf < limit) ? nf : limit), "max=%d wq_n=%d files=%d", wl_max, limit, nf);
    for (bad=0, i=0; i<nf; i++) {
        fd[i]->fh->seg->obj.vtable = (tbx_vtable_t *)wl_real;
        memset(b, 0, 256*KI); if ((lio_read(fd[i], b, 256*KI, 0, NULL) != 256*KI) || count_bad(b, 0, 256*KI, 'W', &first)) bad++;
        if (!OKST(fclose_lio(fd[i]))) bad++;
        t.path = p[i]; rm_file(); t = t0;
    }
    check("   the writes landed and the files closed", bad == 0, "files wrong=%d", bad);
    free(b);
    printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail);
}

//** --- lio_segment_copy_gop() with nothing to copy: a range starting at or past the end of the source, or a length of 0.
//** The destination's left alone unless it's truncated, and then it ends at the destination offset.  skip_past skips the
//** start past the end, which loops reading past the end on a library without the fix.
static void copy_empty(int skip_past)
{
    struct { const char *what; ex_off_t soff, len, doff, size; int trunc; } c[] = {
        { "start at the end of the source", 3*MI, -1, 0, 3*MI, 0 },
        { "length 0", 0, 0, 0, 3*MI, 0 },
        { "start at the end, truncate at 2M", 3*MI, -1, 2*MI, 2*MI, 1 },
        { "length 0, truncate at 1M+5", 0, 0, 1*MI+5, 1*MI+5, 1 },
        { "start past the end", 5*MI, 1000, 0, 3*MI, 0 },
        { "a normal copy of 1M from 1M to 512K", 1*MI, 1*MI, 512*KI, 3*MI, 0 }
    };
    lio_path_tuple_t t0 = t; char p2[1024], m[256]; lio_fd_t *sfd, *dfd; char *buf = malloc(2*MI); int i, e;
    snprintf(p2, sizeof(p2), "%s.2", t0.path);
    t.path = p2; fill('S', 3*MI); t = t0;
    for (i=0; i<6; i++) {
        if (skip_past && (c[i].soff > 3*MI)) { printf("  (skipped: %s)\n", c[i].what); continue; }
        fill('A', 3*MI); dfd = fopen_lio("r+"); t.path = p2; sfd = fopen_lio("r"); t = t0;
        if ((sfd->fh->data_size != -1) || (dfd->fh->data_size != -1)) printf("  not in the segment: src=%" PRId64 " dest=%" PRId64 "\n", sfd->fh->data_size, dfd->fh->data_size);
        e = gop_sync_exec(lio_segment_copy_gop(t.lc->tpc_unlimited, t.lc->da, NULL, sfd->fh->seg, dfd->fh->seg, c[i].soff, c[i].doff, c[i].len, 2*MI, buf, c[i].trunc, t.lc->timeout));
        snprintf(m, sizeof(m), "%s", c[i].what); check(m, OKST(e) && (lio_size(dfd) == c[i].size), "status=%d size=%" PRId64 " want=%" PRId64, e, lio_size(dfd), c[i].size);
        if (i == 5) {
            check_bytes("   before the copy", dfd, 0, 512*KI, 'A'); check_bytes("   the copy", dfd, 512*KI, 1*MI, 'S'); check_bytes("   after the copy", dfd, 512*KI+1*MI, 3*MI-512*KI-1*MI, 'A');
        } else if (lio_size(dfd) > 0) {
            check_bytes("   data", dfd, 0, lio_size(dfd), 'A');
        }
        tbx_atomic_set(dfd->fh->modified, 1);  //** The copy went straight to the segment so make sure the exnode is stored
        fclose_lio(sfd); CLOSE_OK("   close", dfd);
    }
    rm_file(); t.path = p2; rm_file(); t = t0; free(buf);
    printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail);
}

//** --- lio_seek(SEEK_CUR) from many threads on one fd.  Each moves the position by 1 so none of the moves can be lost.
//** Then truncates, which like ftruncate() have to leave the position alone, so the next write goes where it was.
static lio_fd_t *sc_fd; static int sc_n;
static void *seek_cur_thread(void *a) { int i; (void)a; for (i=0; i<sc_n; i++) lio_seek(sc_fd, 1, SEEK_CUR); return(NULL); }
static void seek_cur(int nthreads)
{
    ex_off_t sz[2] = { 5000, 3*MI }, p, pos, want; lio_fd_t *fd; pthread_t th[64]; char b[100], m[128]; int i, n, use_fs; lio_fs_t *fs;
    if (nthreads > 64) nthreads = 64;
    fill('A', 5000); sc_fd = fopen_lio("r+"); sc_n = 20000;
    for (i=0; i<nthreads; i++) pthread_create(&th[i], NULL, seek_cur_thread, NULL);
    for (i=0; i<nthreads; i++) pthread_join(th[i], NULL);
    want = (ex_off_t)nthreads * sc_n; p = lio_tell(sc_fd);
    snprintf(m, sizeof(m), "%d threads each moving the position by 1 %d times", nthreads, sc_n); check(m, p == want, "position=%" PRId64 " want %" PRId64, p, want);
    p = lio_seek(sc_fd, -(want+1), SEEK_CUR); check("   SEEK_CUR before the start fails", p == -ERANGE, "returned %" PRId64, p);
    check("   and doesn't move it", lio_tell(sc_fd) == want, "position=%" PRId64, lio_tell(sc_fd));
    fclose_lio(sc_fd);

    memset(b, 'B', sizeof(b)); fs = lio_fs_create(t.lc->ifd, "lfs", t.lc, getuid(), getgid());
    for (i=0; i<2; i++) for (use_fs=0; use_fs<2; use_fs++) {
        //** The grow is on its own file, and the shrink stops just short of the position.  Growing a file past where it was
        //** shrunk, with a truncate or a write, can bring back the old data (the LUN regrow issue).  This is only about the position.
        printf(" %" PRId64 " byte file, %s\n", sz[i], use_fs ? "lio_fs_ftruncate and lio_fs_write" : "lio_truncate_gop and lio_write");
        fill('A', sz[i]); fd = fopen_lio("r+"); pos = sz[i] - 1000; lio_seek(fd, pos, SEEK_SET);
        n = use_fs ? lio_fs_ftruncate(fs, fd, sz[i]*2) : gop_sync_exec(lio_truncate_gop(fd, sz[i]*2)) - OP_STATE_SUCCESS;
        check("   grow", n == 0, "returned %d", n);
        check("   the position stays", lio_tell(fd) == pos, "position=%" PRId64 " want %" PRId64, lio_tell(fd), pos);
        fclose_lio(fd);
        fill('A', sz[i]); fd = fopen_lio("r+"); lio_seek(fd, pos, SEEK_SET);
        n = use_fs ? lio_fs_ftruncate(fs, fd, pos-500) : gop_sync_exec(lio_truncate_gop(fd, pos-500)) - OP_STATE_SUCCESS;
        check("   shrink below the position", n == 0, "returned %d", n);
        check("   the position stays", lio_tell(fd) == pos, "position=%" PRId64 " want %" PRId64, lio_tell(fd), pos);
        n = use_fs ? lio_fs_write(fs, fd, b, 100) : lio_write(fd, b, 100, -1, NULL);
        check("   write at the position", n == 100, "returned %d", n);
        check("   position after the write", lio_tell(fd) == pos+100, "position=%" PRId64 " want %" PRId64, lio_tell(fd), pos+100);
        fclose_lio(fd);
        fd = fopen_lio("r"); check("   size afterwards", lio_size(fd) == pos+100, "size=%" PRId64 " want %" PRId64, lio_size(fd), pos+100);
        check_bytes("   what was kept", fd, 0, pos-500, 'A'); check_bytes("   the gap is zeros", fd, pos-500, 500, 0); check_bytes("   the write", fd, pos, 100, 'B'); fclose_lio(fd);
    }
    lio_fs_destroy(fs); rm_file();
    printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail);
}

//** ---------------------------------------------------------------------------------------------------------------------
//** Local file helpers for the copy checks
#include <sys/mman.h>
#include <sys/stat.h>
#include <stdint.h>
#include <errno.h>
#include <tbx/que.h>
#include <tbx/io.h>
#define RESULT() printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail)
static int wr_local(const char *path, char c, ex_off_t len)   //** Makes a local file of len bytes of c
{
    FILE *fp = fopen(path, "w"); char *b; int ok;
    if (!fp) return(0);
    b = malloc(len+1); memset(b, c, len);
    ok = (fwrite(b, 1, len, fp) == (size_t)len);
    if (fclose(fp) != 0) ok = 0;
    free(b);
    return(ok);
}
static ex_off_t local_size(const char *path) { struct stat s; return((stat(path, &s) == 0) ? (ex_off_t)s.st_size : -1); }
static int local_is(const char *path, ex_off_t len, char c)   //** 1 if the local file is len bytes of c
{
    FILE *fp; char *b; ex_off_t first; int ok;
    if (local_size(path) != len) return(0);
    if ((fp = fopen(path, "r")) == NULL) return(0);
    b = malloc(len+1); ok = (fread(b, 1, len, fp) == (size_t)len) && (count_bad(b, 0, len, c, &first) == 0);
    fclose(fp); free(b);
    return(ok);
}
static int lio_is(const char *path, ex_off_t len, char c)   //** 1 if the LStore file is len bytes of c
{
    lio_fd_t *fd = NULL; char *b; ex_off_t first; int ok;
    gop_sync_exec(lio_open_gop(t.lc, t.creds, (char *)path, lio_fopen_flags("r"), NULL, &fd, 60));
    if (!fd) return(0);
    ok = (lio_size(fd) == len);
    if (ok && len) { b = malloc(len); ok = (lio_read(fd, b, len, 0, NULL) == len) && (count_bad(b, 0, len, c, &first) == 0); free(b); }
    fclose_lio(fd);
    return(ok);
}

//** --- lio_file_copy_op() when the source can't be opened.  The destination was opened first, which truncates it, so a
//** copy from a missing or unreadable source emptied it.  It has to be left alone, or not made at all.  Also when
//** closing a local destination fails, which was ignored.
static int cp_run(int src_lio, const char *src, int dest_lio, const char *dest)
{
    lio_cp_file_t c;
    memset(&c, 0, sizeof(c));
    c.src_tuple = t; c.src_tuple.path = (char *)src; c.src_tuple.is_lio = src_lio;
    c.dest_tuple = t; c.dest_tuple.path = (char *)dest; c.dest_tuple.is_lio = dest_lio;
    c.bufsize = 4*MI; c.enable_local = 1;
    return(lio_file_copy_op(&c, 0).op_status);
}
//** tbx_io_fclose() is swapped for one that fails for the copy's local destination, like a close on NFS reporting a
//** write error it put off.  The file's still closed.
static int (*cf_real)(FILE *) = NULL; static char cf_path[4200]; static int cf_n = 0;
static int cf_fclose(FILE *f)
{
    char p[64], l[4200]; ssize_t n;
    snprintf(p, sizeof(p), "/proc/self/fd/%d", fileno(f));
    n = readlink(p, l, sizeof(l)-1);
    if (n > 0) {
        l[n] = 0;
        if (strcmp(l, cf_path) == 0) { cf_real(f); cf_n++; errno = EIO; return(EOF); }
    }
    return(cf_real(f));
}
static void cf_set(const char *w, const char *name)
{
    char rw[4096];
    if (realpath(w, rw) == NULL) snprintf(rw, sizeof(rw), "%s", w);
    snprintf(cf_path, sizeof(cf_path), "%s/%s", rw, name);
    cf_n = 0;
}

static void cp_src()
{
    lio_path_tuple_t t0 = t; int e;
    char nosrc[1024], nodst[1024], src2[1024], lsrc[4200], lbad[4200], lnone[4200], ldst[4200], ldst2[4200];
    const char *w = ht_env("HT_WORK", ".");
    snprintf(nosrc, sizeof(nosrc), "%s.nosrc", t0.path); snprintf(nodst, sizeof(nodst), "%s.nodst", t0.path); snprintf(src2, sizeof(src2), "%s.2", t0.path);
    snprintf(lsrc, sizeof(lsrc), "%s/cpsrc_src.dat", w); snprintf(lbad, sizeof(lbad), "%s/cpsrc_noread.dat", w); snprintf(lnone, sizeof(lnone), "%s/cpsrc_missing.dat", w);
    snprintf(ldst, sizeof(ldst), "%s/cpsrc_dst.dat", w); snprintf(ldst2, sizeof(ldst2), "%s/cpsrc_dst2.dat", w);
    unlink(lnone); unlink(ldst2); t.path = nosrc; rm_file(); t.path = nodst; rm_file(); t = t0;
    wr_local(lsrc, 'L', 2*MI); wr_local(lbad, 'L', 2*MI); chmod(lbad, 0);
    t.path = src2; fill('S', 2*MI); t = t0;

    printf("the source can't be opened.  The destination has 3M of D\n");
    fill('D', 3*MI); e = cp_run(1, nosrc, 1, t0.path); check("lio to lio, source missing", !OKST(e) && lio_is(t0.path, 3*MI, 'D'), "status=%d", e);
    fill('D', 3*MI); e = cp_run(0, lnone, 1, t0.path); check("local to lio, source missing", !OKST(e) && lio_is(t0.path, 3*MI, 'D'), "status=%d", e);
    if (geteuid() != 0) { fill('D', 3*MI); e = cp_run(0, lbad, 1, t0.path); check("local to lio, source unreadable", !OKST(e) && lio_is(t0.path, 3*MI, 'D'), "status=%d", e); }
    wr_local(ldst, 'D', 3*MI); e = cp_run(1, nosrc, 0, ldst); check("lio to local, source missing", !OKST(e) && local_is(ldst, 3*MI, 'D'), "status=%d size=%" PRId64, e, local_size(ldst));
    wr_local(ldst, 'D', 3*MI); e = cp_run(0, lnone, 0, ldst); check("local to local, source missing", !OKST(e) && local_is(ldst, 3*MI, 'D'), "status=%d size=%" PRId64, e, local_size(ldst));
    printf("the source can't be opened and there's no destination\n");
    e = cp_run(1, nosrc, 0, ldst2); check("lio to local: nothing's made", !OKST(e) && (local_size(ldst2) < 0), "status=%d size=%" PRId64, e, local_size(ldst2));
    e = cp_run(0, lnone, 1, nodst); check("local to lio: nothing's made", !OKST(e) && (lio_exists(t.lc, t.creds, nodst) == 0), "status=%d type=%d", e, lio_exists(t.lc, t.creds, nodst));

    printf("sources that can be opened.  The destination has 3M of D\n");
    fill('D', 3*MI); e = cp_run(1, src2, 1, t0.path); check("lio to lio", OKST(e) && lio_is(t0.path, 2*MI, 'S'), "status=%d", e);
    fill('D', 3*MI); e = cp_run(0, lsrc, 1, t0.path); check("local to lio", OKST(e) && lio_is(t0.path, 2*MI, 'L'), "status=%d", e);
    wr_local(ldst, 'D', 3*MI); e = cp_run(1, src2, 0, ldst); check("lio to local", OKST(e) && local_is(ldst, 2*MI, 'S'), "status=%d size=%" PRId64, e, local_size(ldst));
    wr_local(ldst, 'D', 3*MI); e = cp_run(0, lsrc, 0, ldst); check("local to local", OKST(e) && local_is(ldst, 2*MI, 'L'), "status=%d size=%" PRId64, e, local_size(ldst));

    //** Closing a local destination can be where a write error shows up.  Before, it was ignored so the copy worked and
    //** a destination it made was kept.  Like cp it's an error, and one it made is removed.
    printf("closing the local destination fails, like NFS reporting a write error then\n");
    cf_real = tbx_io_fclose; tbx_io_fclose = cf_fclose;
    unlink(ldst2); cf_set(w, "cpsrc_dst2.dat"); e = cp_run(1, src2, 0, ldst2);
    check("lio to a new local file fails and it's removed", !OKST(e) && (cf_n == 1) && (local_size(ldst2) < 0), "status=%d closes failed=%d size=%" PRId64, e, cf_n, local_size(ldst2));
    unlink(ldst2); cf_set(w, "cpsrc_dst2.dat"); e = cp_run(0, lsrc, 0, ldst2);
    check("local to a new local file", !OKST(e) && (cf_n == 1) && (local_size(ldst2) < 0), "status=%d closes failed=%d size=%" PRId64, e, cf_n, local_size(ldst2));
    wr_local(ldst, 'D', 3*MI); cf_set(w, "cpsrc_dst.dat"); e = cp_run(1, src2, 0, ldst);
    check("lio over a local file fails", !OKST(e) && (cf_n == 1), "status=%d closes failed=%d", e, cf_n);
    wr_local(ldst, 'D', 3*MI); cf_set(w, "cpsrc_dst.dat"); e = cp_run(0, lsrc, 0, ldst);
    check("local over a local file fails", !OKST(e) && (cf_n == 1), "status=%d closes failed=%d", e, cf_n);
    tbx_io_fclose = cf_real; cf_path[0] = 0;

    chmod(lbad, 0600); unlink(lsrc); unlink(lbad); unlink(ldst); unlink(ldst2);
    rm_file(); t.path = src2; rm_file(); t.path = nodst; rm_file(); t = t0;
    RESULT();
}

//** --- lio_cp_local2local_gop() has to report a write that fails, or a read that fails part way through.  /dev/full fails
//** every write.  Reading /proc/self/mem fails when it gets past the end of a mapping, so the 1st block is read and written
//** and the 2nd read fails.  The 1st read is 12K with a 24K buffer when the source starts on a page.
static void l2l_err()
{
    const char *w = ht_env("HT_WORK", "."); char src[4200], dst[4200]; FILE *sf, *df; int e; char *m;
    snprintf(src, sizeof(src), "%s/l2l_src.dat", w); snprintf(dst, sizeof(dst), "%s/l2l_dst.dat", w);
    wr_local(src, 'L', 3*MI);

    sf = fopen(src, "r"); df = fopen("/dev/full", "w");
    e = gop_sync_exec(lio_cp_local2local_gop(sf, df, 0, NULL, 0, -1, -1, 0, 0, NULL, 0)); fclose(sf); fclose(df);
    check("3M to /dev/full, every write fails", !OKST(e), "status=%d", e);

    m = mmap(NULL, 32*KI, PROT_READ|PROT_WRITE, MAP_PRIVATE|MAP_ANONYMOUS, -1, 0); memset(m, 'M', 12*KI); munmap(m + 12*KI, 20*KI);
    sf = fopen("/proc/self/mem", "r"); df = fopen(dst, "w");
    if (sf == NULL) {
        check("open /proc/self/mem", 0, "errno=%d", errno);
    } else {
        e = gop_sync_exec(lio_cp_local2local_gop(sf, df, 24*KI, NULL, (ex_off_t)(uintptr_t)m, 0, -1, 0, 0, NULL, 0)); fclose(sf);
        check("read fails after the 1st block", !OKST(e) && local_is(dst, 12*KI, 'M'), "status=%d copied=%" PRId64, e, local_size(dst));
    }
    fclose(df); munmap(m, 12*KI);

    //** Truncating: a longer destination ends up the size of what's copied.  A device can't be truncated, which isn't an error
    wr_local(dst, 'Z', 5*MI); sf = fopen(src, "r"); df = fopen(dst, "r+");
    e = gop_sync_exec(lio_cp_local2local_gop(sf, df, 0, NULL, 0, 0, -1, 1, 0, NULL, 0)); fclose(sf); fclose(df);
    check("3M over 5M with truncate", OKST(e) && local_is(dst, 3*MI, 'L'), "status=%d size=%" PRId64, e, local_size(dst));
    sf = fopen(src, "r"); df = fopen("/dev/null", "w");
    e = gop_sync_exec(lio_cp_local2local_gop(sf, df, 0, NULL, 0, -1, -1, 1, 0, NULL, 0)); fclose(sf); fclose(df);
    check("3M to /dev/null with truncate", OKST(e), "status=%d", e);
    sf = fopen(src, "r"); df = fopen(dst, "w");
    e = gop_sync_exec(lio_cp_local2local_gop(sf, df, 0, NULL, 0, 0, -1, 0, 0, NULL, 0)); fclose(sf); fclose(df);
    check("3M to a new file", OKST(e) && local_is(dst, 3*MI, 'L'), "status=%d size=%" PRId64, e, local_size(dst));
    unlink(src); unlink(dst);
    RESULT();
}

//** --- lio_shutdown() with writes still queued.  When the write queue's stop marker came in along with other tasks, its
//** thread did them and then waited forever for more, so the shutdown hung.  One write is held in the segment so the
//** queue's thread is busy with it, a 2nd is queued behind it, and the held one is let go once the stop marker's queued
//** too.  tbx_que_put() is wrapped to see the stop marker, a (void *)1, go into the queue the writes went in.
static tbx_que_t *ws_q = NULL; static volatile int ws_learn = 0, ws_nlearn = 0, ws_stopq = 0, ws_hold = 0, ws_in = 0; static pthread_t ws_tid;
int tbx_que_put(tbx_que_t *q, void *object, apr_time_t dt)
{
    static int (*real)(tbx_que_t *, void *, apr_time_t) = NULL;
    int err;
    if (!real) real = dlsym(RTLD_NEXT, "tbx_que_put");
    if (ws_learn && pthread_equal(pthread_self(), ws_tid)) { ws_q = q; ws_nlearn++; }
    err = real(q, object, dt);
    if (ws_q && (q == ws_q) && (*(void **)object == (void *)1)) ws_stopq = 1;
    return(err);
}
static const lio_segment_vtable_t *ws_real; static lio_segment_vtable_t ws_vt;
//** The writes leave dirty data in the cache of a file that's still open at lio_shutdown().  That's checked on its own
//** by the shutdirty mode.
static gop_op_generic_t *ws_write(lio_segment_t *seg, data_attr_t *da, lio_segment_rw_hints_t *hints, int n_iov, ex_tbx_iovec_t *iov, tbx_tbuf_t *buffer, ex_off_t boff, int timeout)
{
    if (ws_hold) { ws_in = 1; while (ws_hold) usleep(1000); }
    return(ws_real->write(seg, da, hints, n_iov, iov, buffer, boff, timeout));
}
static void *ws_release(void *arg)
{
    int i;
    for (i=0; (i<3000) && !ws_stopq; i++) usleep(10000);   //** Up to 30s for the shutdown to queue its stop marker
    usleep(100000);
    ws_hold = 0;
    return(arg);
}
static void wq_shut()
{
    lio_fd_t *fd; gop_op_generic_t *g[2]; tbx_tbuf_t tb[2]; ex_tbx_iovec_t iov[2]; char *b = malloc(128*KI); int i; pthread_t th; gop_op_status_t s[2];
    fill('A', 2*MI); fd = fopen_lio("r+"); lio_wq_enable(fd, 64);
    ws_real = (const lio_segment_vtable_t *)fd->fh->seg->obj.vtable; ws_vt = *ws_real; ws_vt.write = ws_write; fd->fh->seg->obj.vtable = (tbx_vtable_t *)&ws_vt;
    memset(b, 'B', 64*KI); memset(b + 64*KI, 'C', 64*KI);
    for (i=0; i<2; i++) { tbx_tbuf_single(&tb[i], 64*KI, b + i*64*KI); ex_iovec_single(&iov[i], i*MI, 64*KI); }
    ws_hold = 1; ws_tid = pthread_self();
    g[0] = lio_write_ex_gop(fd, 1, &iov[0], &tb[0], 0, NULL);
    ws_learn = 1; gop_start_execution(g[0]); ws_learn = 0;
    for (i=0; (i<1000) && !ws_in; i++) usleep(10000);
    if (!ws_in || (ws_nlearn != 1)) {   //** Without a held write and the queue it went in there's nothing to test
        check("a queued write is held in the segment", 0, "held=%d puts=%d", ws_in, ws_nlearn);
        ws_hold = 0; gop_waitall(g[0]); gop_free(g[0], OP_DESTROY); fd->fh->seg->obj.vtable = (tbx_vtable_t *)ws_real; fclose_lio(fd); rm_file(); free(b);
        RESULT(); return;
    }
    g[1] = lio_write_ex_gop(fd, 1, &iov[1], &tb[1], 0, NULL); gop_start_execution(g[1]);
    pthread_create(&th, NULL, ws_release, NULL);
    signal(SIGALRM, hung); alarm(90);
    lio_path_release(&t);
    lio_shutdown();   //** The file's left open and in the harness's directory.  run_io.sh removes it
    alarm(0);
    pthread_join(th, NULL);
    s[0] = gop_get_status(g[0]); s[1] = gop_get_status(g[1]);
    check("lio_shutdown() returned with a write queued along with the stop marker", ws_stopq, "stop marker seen=%d", ws_stopq);
    check("   both writes finished", (s[0].op_status == OP_STATE_SUCCESS) && (s[1].op_status == OP_STATE_SUCCESS), "status=%d,%d", s[0].op_status, s[1].op_status);
    RESULT(); fflush(stdout);
    _exit(nfail ? 1 : 0);   //** Everything's shut down so there's nothing left to clean up
}

//** --- I/O over 2G in one call.  The byte count goes back in an int, so it used to wrap and look like an error.  Like
//** Linux, lio_read(), lio_write(), lio_readv() and lio_writev() now do at most 0x7ffff000 bytes and return the short
//** count.  The *_ex calls fail with EINVAL instead, since some of their callers only check the status.  The 1st checks
//** really read a small file kept in the metadata, which fills the rest of the buffer with 0s.  The rest fake the
//** segment's I/O and size so nothing's moved.  skip_md skips the 1st check, which loops forever on a library without
//** the fix: tbx_tbuf_copy() can't blank 2G at once.
#define BIO_MAX 0x7ffff000LL
#define BIO_BIG (3LL*1024*MI)
static const lio_segment_vtable_t *bi_real; static lio_segment_vtable_t bi_vt;
static gop_op_generic_t *bi_rw(lio_segment_t *seg, data_attr_t *da, lio_segment_rw_hints_t *hints, int n_iov, ex_tbx_iovec_t *iov, tbx_tbuf_t *buffer, ex_off_t boff, int timeout) { return(gop_dummy(gop_success_status)); }
static ex_off_t bi_size(lio_segment_t *seg) { return(BIO_BIG); }
static void big_io(int skip_md)
{
    lio_fd_t *fd; char *big, *small = malloc(MI); tbx_iovec_t v[3]; tbx_tbuf_t tb; ex_tbx_iovec_t ex[2]; int n, i; ex_off_t first;
    big = mmap(NULL, BIO_BIG, PROT_READ|PROT_WRITE, MAP_PRIVATE|MAP_ANONYMOUS|MAP_NORESERVE, -1, 0);
    if (big == MAP_FAILED) { check("mmap 3G", 0, "errno=%d", errno); RESULT(); return; }

    //** The 1st 1M goes in its own buffer and the rest in 1G that's used twice
    v[0].iov_base = small; v[0].iov_len = MI; v[1].iov_base = big; v[1].iov_len = 1024*MI; v[2].iov_base = big; v[2].iov_len = 1024*MI;
    if (!skip_md) {
    fill('A', 1000); fd = fopen_lio("r");
    tbx_tbuf_vec(&tb, MI + 2048*MI, 3, v); ex_iovec_single(&ex[0], 0, MI + 2048*MI); memset(small, 'x', MI);
    n = lio_read_ex(fd, 1, ex, &tb, 0, NULL);
    check("lio_read_ex of 2G+1M from a 1000 byte file", (n == -EINVAL) && (count_bad(small, 0, MI, 'x', &first) == 0), "returned %d", n);
    fclose_lio(fd);
    }
    fill('A', 1000); fd = fopen_lio("r");
    v[2].iov_len = BIO_MAX - MI - 1024*MI; tbx_tbuf_vec(&tb, BIO_MAX, 3, v); ex_iovec_single(&ex[0], 0, BIO_MAX); memset(small, 'x', MI);
    n = lio_read_ex(fd, 1, ex, &tb, 0, NULL);
    check("lio_read_ex of 0x7ffff000 from a 1000 byte file stops at the end", (n == 1000) && (count_bad(small, 0, 1000, 'A', &first) == 0) && (count_bad(small, 1000, MI, 'x', &first) == 0), "returned %d", n);
    fclose_lio(fd);

    fill('A', 2*MI); fd = fopen_lio("r+");
    bi_real = (const lio_segment_vtable_t *)fd->fh->seg->obj.vtable; bi_vt = *bi_real; bi_vt.read = bi_rw; bi_vt.write = bi_rw; bi_vt.size = bi_size;
    fd->fh->seg->obj.vtable = (tbx_vtable_t *)&bi_vt;
    for (i=0; i<3; i++) { v[i].iov_base = big; v[i].iov_len = 1024*MI; }
    n = lio_read(fd, big, BIO_BIG, 0, NULL); check("lio_read of 3G", n == BIO_MAX, "returned %d", n);
    n = lio_write(fd, big, BIO_BIG, 0, NULL); check("lio_write of 3G", n == BIO_MAX, "returned %d", n);
    n = lio_readv(fd, v, 3, BIO_BIG, 0, NULL); check("lio_readv of 3G", n == BIO_MAX, "returned %d", n);
    n = lio_writev(fd, v, 3, BIO_BIG, 0, NULL); check("lio_writev of 3G", n == BIO_MAX, "returned %d", n);
    tbx_tbuf_single(&tb, BIO_BIG, big); ex_iovec_single(&ex[0], 0, BIO_BIG);
    n = lio_read_ex(fd, 1, ex, &tb, 0, NULL); check("lio_read_ex of 3G", n == -EINVAL, "returned %d", n);
    n = lio_write_ex(fd, 1, ex, &tb, 0, NULL); check("lio_write_ex of 3G", n == -EINVAL, "returned %d", n);
    ex_iovec_single(&ex[0], 0, 2048*MI); ex_iovec_single(&ex[1], 2048*MI, 1024*MI);
    n = lio_read_ex(fd, 2, ex, &tb, 0, NULL); check("lio_read_ex of 2G and 1G", n == -EINVAL, "returned %d", n);
    n = lio_write_ex(fd, 2, ex, &tb, 0, NULL); check("lio_write_ex of 2G and 1G", n == -EINVAL, "returned %d", n);
    ex_iovec_single(&ex[0], 0, 1024*MI); ex_iovec_single(&ex[1], 2048*MI, BIO_MAX - 1024*MI);
    n = lio_read_ex(fd, 2, ex, &tb, 0, NULL); check("lio_read_ex of 1G and the rest of 0x7ffff000", n == BIO_MAX, "returned %d", n);
    n = lio_write_ex(fd, 2, ex, &tb, 0, NULL); check("lio_write_ex of 1G and the rest of 0x7ffff000", n == BIO_MAX, "returned %d", n);
    n = lio_read(fd, big, 1024*MI, 0, NULL); check("lio_read of 1G", n == 1024*MI, "returned %d", n);
    n = lio_write(fd, big, BIO_MAX, 0, NULL); check("lio_write of 0x7ffff000", n == BIO_MAX, "returned %d", n);
    lio_wq_enable(fd, 64);
    ex_iovec_single(&ex[0], 0, BIO_BIG);
    n = lio_read_ex(fd, 1, ex, &tb, 0, NULL); check("write queue: lio_read_ex of 3G", n == -EINVAL, "returned %d", n);
    n = lio_write_ex(fd, 1, ex, &tb, 0, NULL); check("write queue: lio_write_ex of 3G", n == -EINVAL, "returned %d", n);
    n = lio_read(fd, big, BIO_BIG, 0, NULL); check("write queue: lio_read of 3G", n == BIO_MAX, "returned %d", n);
    n = lio_write(fd, big, BIO_BIG, 0, NULL); check("write queue: lio_write of 3G", n == BIO_MAX, "returned %d", n);
    fd->fh->seg->obj.vtable = (tbx_vtable_t *)bi_real;
    CLOSE_OK("   close", fd);
    rm_file(); munmap(big, BIO_BIG); free(small);
    RESULT();
}

//** --- lio_segment_tool_gop() flags the file as changed when the tool changed something, so the new exnode's stored at
//** the close.  The check was backwards so only a dry run did it.  None of the segment tools change anything yet, so
//** the tool's faked to say how many things it changed.
static int st_n;
static gop_op_generic_t *st_tool(lio_segment_t *seg, data_attr_t *da, ex_id_t sid, const char *stype, const char *match, const char *args, tbx_inip_file_t *afd, int dryrun, int timeout)
{
    gop_op_status_t s = gop_success_status;
    s.error_code = st_n;
    return(gop_dummy(s));
}
static void seg_tool()
{
    struct { const char *what; int dryrun, changes, want; } c[] = {
        { "dry run that would change 2 things", 1, 2, 0 }, { "run that changes 2 things", 0, 2, 1 }, { "run that changes nothing", 0, 0, 0 } };
    const lio_segment_vtable_t *real; lio_segment_vtable_t vt; lio_fd_t *fd; gop_op_status_t s; int i, m;
    fill('A', 2*MI);
    for (i=0; i<3; i++) {
        fd = fopen_lio("r"); real = (const lio_segment_vtable_t *)fd->fh->seg->obj.vtable; vt = *real; vt.tool = st_tool; fd->fh->seg->obj.vtable = (tbx_vtable_t *)&vt;
        st_n = c[i].changes; tbx_atomic_set(fd->fh->modified, 0);
        s = gop_sync_exec_status(lio_segment_tool_gop(fd, 0, "test", NULL, NULL, NULL, c[i].dryrun, 60));
        m = tbx_atomic_get(fd->fh->modified); fd->fh->seg->obj.vtable = (tbx_vtable_t *)real;
        check(c[i].what, (s.op_status == OP_STATE_SUCCESS) && (s.error_code == c[i].changes) && (m == c[i].want), "status=%d changes=%d flagged as changed=%d", s.op_status, s.error_code, m);
        CLOSE_OK("   close", fd);
    }
    rm_file();
    RESULT();
}

//** --- A truncate that moves the data into the metadata has to empty the segment.  If it can't, the data stays in the
//** segment and the truncate fails.  It used to carry on: a file truncated to 0 still had its old size and got its data
//** back at the close, and a shorter one got the old data back past its end once it grew into the segment again.
static void tier_trunc()
{
    lio_fd_t *fd; int e, n; ex_off_t sz; char want;
    printf("the segment can't be truncated\n");
    fill('A', 3*MI); fd = fopen_bad("r+"); n_inj = 0; fail_truncs = 1; e = gop_sync_exec(lio_truncate_gop(fd, 0)); fail_truncs = 0; sz = lio_size(fd);
    check("truncate 3M to 0 fails and leaves it alone", !OKST(e) && n_inj && (sz == 3*MI), "status=%d injected=%d size=" XOT, e, n_inj, sz);
    CLOSE_OK("   close", fd);
    fd = fopen_lio("r"); check("   size after reopening", lio_size(fd) == 3*MI, "size=" XOT, lio_size(fd)); check_bytes("   data", fd, 0, 3*MI, 'A'); fclose_lio(fd);

    fill('A', 3*MI); fd = fopen_bad("r+"); n_inj = 0; fail_truncs = 1; e = gop_sync_exec(lio_truncate_gop(fd, 500*KI)); fail_truncs = 0; sz = lio_size(fd);
    check("truncate 3M to 500K fails and leaves it alone", !OKST(e) && n_inj && (sz == 3*MI), "status=%d injected=%d size=" XOT, e, n_inj, sz);
    want = OKST(e) ? 0 : 'A'; sz = OKST(e) ? 2*MI+1 : 3*MI;   //** What's past 500K depends on what the truncate said it did
    n = wr(fd, 'Z', 1, 2*MI);
    check("   write 1 byte at 2M", (n == 1) && (lio_size(fd) == sz), "write=%d size=" XOT " want " XOT, n, lio_size(fd), sz);
    check_bytes("   500K to 2M", fd, 500*KI, 2*MI - 500*KI, want);
    CLOSE_OK("   close", fd);
    fd = fopen_lio("r"); check("   size after reopening", lio_size(fd) == sz, "size=" XOT " want " XOT, lio_size(fd), sz); check_bytes("   500K to 2M", fd, 500*KI, 2*MI - 500*KI, want); fclose_lio(fd);

    printf("the segment can be truncated\n");
    fill('A', 3*MI); fd = fopen_lio("r+"); e = gop_sync_exec(lio_truncate_gop(fd, 0)); check("truncate 3M to 0", OKST(e) && (lio_size(fd) == 0), "status=%d size=" XOT, e, lio_size(fd));
    CLOSE_OK("   close", fd); fd = fopen_lio("r"); check("   size after reopening", lio_size(fd) == 0, "size=" XOT, lio_size(fd)); fclose_lio(fd);
    fill('A', 3*MI); fd = fopen_lio("r+"); e = gop_sync_exec(lio_truncate_gop(fd, 500*KI)); n = wr(fd, 'Z', 1, 2*MI);
    check("truncate 3M to 500K, write 1 byte at 2M", OKST(e) && (n == 1) && (lio_size(fd) == 2*MI+1), "status=%d write=%d size=" XOT, e, n, lio_size(fd));
    check_bytes("   500K to 2M", fd, 500*KI, 2*MI - 500*KI, 0);
    CLOSE_OK("   close", fd);
    fd = fopen_lio("r"); check_bytes("   start after reopening", fd, 0, 500*KI, 'A'); check_bytes("   500K to 2M after reopening", fd, 500*KI, 2*MI - 500*KI, 0); fclose_lio(fd);
    rm_file();
    RESULT();
}

//** --- The copies to and from an LStore file take an offset in it and a length, which is -1 for all of it.  A negative
//** offset, any other negative length, or a range past the biggest offset fails, like pread() and pwrite() with a
//** negative offset.  Before, a negative offset on a small file kept in the metadata copied from or into the memory in
//** front of its data (ASAN stops it), like lio_get or lio_put with -o.  Nothing's copied and the files are left alone.
//** The source and destination are small so their data's in the metadata.  The ranges past the biggest offset are only
//** tried on a copy to a local file, so a library without the fix can't send one to the depots.  lio_fs_copy_file_range()
//** returns EINVAL for a negative offset, even with nothing to copy, like copy_file_range().  It returned EIO, or 0.
//** It's EBADF first if the source isn't open for reading or the destination is read only or opened for appending.
//** Before, the copy was done anyway, so a read only handle's file was written.  The other copies with an LStore handle,
//** local2lio, lio2lio and lio2local, are EBADF the same way, except for appending since they take an offset.  They
//** didn't look either.
static void cp_bad()
{
    lio_path_tuple_t t0 = t; lio_fd_t *sfd, *dfd; FILE *fp; int e; char src[1024], lsrc[4200], ldst[4200]; lio_fs_t *fs; ex_off_t n; gop_op_status_t st;
    const char *w = ht_env("HT_WORK", ".");
    #define CPB(what, call) do { e = gop_sync_exec(call); check(what, !OKST(e), "status=%d", e); } while (0)
    #define CPBADF(what, call) do { st = gop_sync_exec_status(call); check(what, (st.op_status != OP_STATE_SUCCESS) && (st.error_code == -EBADF), "status=%d errno=%d", st.op_status, -st.error_code); } while (0)
    snprintf(src, sizeof(src), "%s.2", t0.path); snprintf(lsrc, sizeof(lsrc), "%s/cpbad_src.dat", w); snprintf(ldst, sizeof(ldst), "%s/cpbad_dst.dat", w);
    wr_local(lsrc, 'L', 110);
    t.path = src; fill('S', 1000); t = t0; fill('A', 1000);

    printf("lio2local from a 1000 byte file\n");
    sfd = open_at(src, lio_fopen_flags("r"));
    fp = fopen(ldst, "w+");
    CPB("offset -100 for 110 bytes fails", lio_cp_lio2local_gop(sfd, fp, 0, NULL, -100, 110, 0, NULL));
    CPB("offset -5 for 10 bytes fails", lio_cp_lio2local_gop(sfd, fp, 0, NULL, -5, 10, 0, NULL));
    CPB("a length of -2 fails", lio_cp_lio2local_gop(sfd, fp, 0, NULL, 0, -2, 0, NULL));
    fclose(fp); check("   nothing was copied", local_size(ldst) == 0, "size=%" PRId64, local_size(ldst));
    fp = fopen(ldst, "w+"); e = gop_sync_exec(lio_cp_lio2local_gop(sfd, fp, 0, NULL, 10, 20, 0, NULL)); fclose(fp);
    check("offset 10 for 20 bytes works", OKST(e) && local_is(ldst, 20, 'S'), "status=%d size=%" PRId64, e, local_size(ldst));

    printf("local2lio into a 1000 byte file\n");
    dfd = open_at(t0.path, lio_fopen_flags("r+"));
    fp = fopen(lsrc, "r"); CPB("offset -100 for 110 bytes fails", lio_cp_local2lio_gop(fp, dfd, 0, NULL, -100, 110, 0, 0, NULL)); fclose(fp);
    fp = fopen(lsrc, "r"); CPB("offset -5 for all of it fails", lio_cp_local2lio_gop(fp, dfd, 0, NULL, -5, -1, 1, 0, NULL)); fclose(fp);
    fp = fopen(lsrc, "r"); CPB("a length of -2 fails", lio_cp_local2lio_gop(fp, dfd, 0, NULL, 0, -2, 0, 0, NULL)); fclose(fp);
    check("   the file's still 1000 A's", lio_size(dfd) == 1000, "size=" XOT, lio_size(dfd)); check_bytes("   data", dfd, 0, 1000, 'A');
    fp = fopen(lsrc, "r"); e = gop_sync_exec(lio_cp_local2lio_gop(fp, dfd, 0, NULL, 100, 110, 0, 0, NULL)); fclose(fp);
    check("offset 100 for 110 bytes works", OKST(e) && (lio_size(dfd) == 1000), "status=%d size=" XOT, e, lio_size(dfd));
    check_bytes("   before it", dfd, 0, 100, 'A'); check_bytes("   the copy", dfd, 100, 110, 'L'); check_bytes("   after it", dfd, 210, 790, 'A');
    fclose_lio(dfd);

    printf("lio2lio between 1000 byte files\n");
    fill('A', 1000); dfd = open_at(t0.path, lio_fopen_flags("r+"));
    CPB("source offset -100 for 110 bytes fails", lio_cp_lio2lio_gop(sfd, dfd, 0, NULL, -100, 0, 110, 0, NULL));
    CPB("destination offset -100 for 110 bytes fails", lio_cp_lio2lio_gop(sfd, dfd, 0, NULL, 0, -100, 110, 0, NULL));
    CPB("a length of -2 fails", lio_cp_lio2lio_gop(sfd, dfd, 0, NULL, 0, 0, -2, 0, NULL));
    check("   the file's still 1000 A's", lio_size(dfd) == 1000, "size=" XOT, lio_size(dfd)); check_bytes("   data", dfd, 0, 1000, 'A');
    e = gop_sync_exec(lio_cp_lio2lio_gop(sfd, dfd, 0, NULL, 10, 100, 50, 0, NULL));
    check("source 10 to destination 100 for 50 bytes works", OKST(e) && (lio_size(dfd) == 1000), "status=%d size=" XOT, e, lio_size(dfd));
    check_bytes("   before it", dfd, 0, 100, 'A'); check_bytes("   the copy", dfd, 100, 50, 'S'); check_bytes("   after it", dfd, 150, 850, 'A');
    fclose_lio(dfd);

    printf("lio_fs_copy_file_range() between 1000 byte files\n");
    fs = lio_fs_create(t.lc->ifd, "lfs", t.lc, getuid(), getgid());
    fill('A', 1000); dfd = open_at(t0.path, lio_fopen_flags("r+"));
    n = lio_fs_copy_file_range(fs, sfd, -100, dfd, 0, 110); check("source offset -100 is EINVAL, like copy_file_range()", n == -EINVAL, "returned " XOT, n);
    n = lio_fs_copy_file_range(fs, sfd, 0, dfd, -100, 110); check("destination offset -100 is EINVAL", n == -EINVAL, "returned " XOT, n);
    n = lio_fs_copy_file_range(fs, sfd, -100, dfd, 0, 0); check("   even with nothing to copy", n == -EINVAL, "returned " XOT, n);
    check("   the file's still 1000 A's", lio_size(dfd) == 1000, "size=" XOT, lio_size(dfd)); check_bytes("   data", dfd, 0, 1000, 'A');
    n = lio_fs_copy_file_range(fs, sfd, 10, dfd, 100, 50); check("source 10 to destination 100 for 50 bytes copies 50", (n == 50) && (lio_size(dfd) == 1000), "returned " XOT " size=" XOT, n, lio_size(dfd));
    check_bytes("   before it", dfd, 0, 100, 'A'); check_bytes("   the copy", dfd, 100, 50, 'S'); check_bytes("   after it", dfd, 150, 850, 'A');
    n = lio_fs_copy_file_range(fs, sfd, 1000, dfd, 0, 50); check("at the end of the source it copies 0", n == 0, "returned " XOT, n);
    fclose_lio(dfd);
    fill('A', 1000);
    dfd = open_at(t0.path, LIO_READ_MODE);
    n = lio_fs_copy_file_range(fs, sfd, 0, dfd, 0, 50); check("to a read only handle is EBADF", n == -EBADF, "returned " XOT, n);
    n = lio_fs_copy_file_range(fs, sfd, -100, dfd, 0, 50); check("   before a negative offset is EINVAL, like Linux", n == -EBADF, "returned " XOT, n);
    fclose_lio(dfd);
    dfd = open_at(t0.path, LIO_WRITE_MODE|LIO_APPEND_MODE);
    n = lio_fs_copy_file_range(fs, sfd, 0, dfd, 0, 50); check("to a handle opened for appending is EBADF", n == -EBADF, "returned " XOT, n);
    fclose_lio(dfd);
    dfd = open_at(t0.path, LIO_RW_MODE); fclose_lio(sfd); sfd = open_at(src, LIO_WRITE_MODE);
    n = lio_fs_copy_file_range(fs, sfd, 0, dfd, 0, 50); check("from a write only handle is EBADF", n == -EBADF, "returned " XOT, n);
    fclose_lio(sfd); sfd = open_at(src, lio_fopen_flags("r"));
    check("   none of them changed the file", lio_size(dfd) == 1000, "size=" XOT, lio_size(dfd)); check_bytes("   data", dfd, 0, 1000, 'A');
    fclose_lio(dfd); lio_fs_destroy(fs);

    printf("the other copies with a handle that wasn't opened for it\n");
    dfd = open_at(t0.path, LIO_READ_MODE);
    fp = fopen(lsrc, "r"); CPBADF("local2lio into a read only handle is EBADF", lio_cp_local2lio_gop(fp, dfd, 0, NULL, 0, 110, 0, 0, NULL)); fclose(fp);
    fp = fopen(lsrc, "r"); CPBADF("   before a negative offset is EINVAL, like Linux", lio_cp_local2lio_gop(fp, dfd, 0, NULL, -100, 110, 0, 0, NULL)); fclose(fp);
    fp = fopen(lsrc, "r"); CPBADF("   all of it with truncate", lio_cp_local2lio_gop(fp, dfd, 0, NULL, 0, -1, 1, 0, NULL)); fclose(fp);
    CPBADF("lio2lio into a read only handle is EBADF", lio_cp_lio2lio_gop(sfd, dfd, 0, NULL, 0, 0, 50, 0, NULL));
    check("   none of them changed the file", lio_size(dfd) == 1000, "size=" XOT, lio_size(dfd)); check_bytes("   data", dfd, 0, 1000, 'A');
    fclose_lio(dfd);
    dfd = open_at(t0.path, LIO_RW_MODE); fclose_lio(sfd); sfd = open_at(src, LIO_WRITE_MODE);
    CPBADF("lio2lio from a write only handle is EBADF", lio_cp_lio2lio_gop(sfd, dfd, 0, NULL, 0, 0, 50, 0, NULL));
    fp = fopen(ldst, "w+"); CPBADF("lio2local from a write only handle is EBADF", lio_cp_lio2local_gop(sfd, fp, 0, NULL, 0, 50, 0, NULL)); fclose(fp);
    check("   nothing was copied", (local_size(ldst) == 0) && (lio_size(dfd) == 1000), "local size=%" PRId64 " size=" XOT, local_size(ldst), lio_size(dfd));
    check_bytes("   data", dfd, 0, 1000, 'A');
    fclose_lio(sfd); sfd = open_at(src, lio_fopen_flags("r"));
    fclose_lio(dfd);

    printf("ranges past the biggest offset, lio2local\n");
    fp = fopen(ldst, "w+");
    CPB("offset 10 for EX_OFF_MAX bytes fails", lio_cp_lio2local_gop(sfd, fp, 0, NULL, 10, EX_OFF_MAX, 0, NULL));
    CPB("offset EX_OFF_MAX for 10 bytes fails", lio_cp_lio2local_gop(sfd, fp, 0, NULL, EX_OFF_MAX, 10, 0, NULL));
    fclose(fp); check("   nothing was copied", local_size(ldst) == 0, "size=%" PRId64, local_size(ldst));
    fclose_lio(sfd);

    unlink(lsrc); unlink(ldst); rm_file(); t.path = src; rm_file(); t = t0;
    #undef CPB
    #undef CPBADF
    RESULT();
}

//** --- max_file_size in the lio section, the biggest a file can be, 1 PiB by default.  Like a file system's limit on
//** Linux, a write starting at or past it is EFBIG and one crossing it is cut short there.  So is lio_fs_copy_file_range().
//** lio_write_ex(), appends, truncates that grow a file past it, and copies past it are EFBIG, also lio2lio and
//** local2lio from a normal file copying all of it (-1), which only checked where they started.  A file that's already
//** bigger can still be cut down.  Before there wasn't one, so a write or truncate
//** far past the end made depot allocations for every row up to it, and near EX_OFF_MAX the segment's size went
//** negative.  With n it checks max_file_size is n and tries it out, so run it with --ini-hint-add lio/max_file_size=n.
//** n has to be small enough that the file's data stays in the metadata.  With no n it checks the default is used, and
//** with -1 that it's capped at EX_OFF_MAX/2.  The cap and the default are also what a bad value gets.
static void max_size(ex_off_t want)
{
    lio_path_tuple_t t0 = t; ex_off_t max = t.lc->max_file_size, pos, n; lio_fd_t *fd, *sfd, *afd; FILE *fp; int k;
    char b[100], src[1024], lsrc[4200]; struct iovec v[1]; tbx_tbuf_t tb; ex_tbx_iovec_t ex; lio_fs_t *fs; gop_op_status_t st;
    #define EFBIG_ST(what, call) do { st = gop_sync_exec_status(call); check(what, (st.op_status != OP_STATE_SUCCESS) && (st.error_code == -EFBIG), "status=%d errno=%d", st.op_status, -st.error_code); } while (0)

    if (want <= 0) {
        n = (want == 0) ? ((ex_off_t)1 << 50) : EX_OFF_MAX/2;
        check((want == 0) ? "max_file_size is the default, 1 PiB" : "max_file_size is capped at EX_OFF_MAX/2", max == n, "max_file_size=" XOT, max);
        RESULT(); return;
    }
    check("max_file_size is the config's", max == want, "max_file_size=" XOT " want " XOT, max, want);
    if ((max != want) || (max > 500*KI)) { printf("  It has to be the count and at most 500K so the file's in the metadata\n"); RESULT(); return; }

    memset(b, 'B', sizeof(b)); v[0].iov_base = b; v[0].iov_len = sizeof(b);
    fill('A', max - 100); fd = fopen_lio("r+");
    if (fd->fh->data_size < 0) { check("the file's data is in the metadata", 0, "so nothing's tried"); fclose_lio(fd); rm_file(); RESULT(); return; }

    printf("writes, max_file_size=" XOT "\n", max);
    k = lio_write(fd, b, 50, max - 20, NULL); check("lio_write() of 50 bytes, 20 before it, writes 20", (k == 20) && (lio_size(fd) == max), "returned %d size=" XOT, k, lio_size(fd));
    k = lio_write(fd, b, 10, max, NULL); check("   at it is EFBIG", k == -EFBIG, "returned %d", k);
    k = lio_write(fd, b, 10, max + 10, NULL); check("   past it", k == -EFBIG, "returned %d", k);
    k = lio_write(fd, b, 0, max + 10, NULL); check("   0 bytes past it is 0", k == 0, "returned %d", k);
    k = lio_writev(fd, v, 1, 50, max - 20, NULL); check("lio_writev() of 50 bytes 20 before it writes 20", k == 20, "returned %d", k);
    k = lio_writev(fd, v, 1, 10, max, NULL); check("   at it is EFBIG", k == -EFBIG, "returned %d", k);
    pos = lio_seek(fd, max - 5, SEEK_SET);
    k = lio_write(fd, b, 10, -1, NULL); check("10 bytes at the position, 5 before it, writes 5", (k == 5) && (lio_tell(fd) == max), "returned %d position=" XOT, k, lio_tell(fd));
    k = lio_write(fd, b, 10, -1, NULL); check("   the next is EFBIG and the position stays", (k == -EFBIG) && (lio_tell(fd) == max), "returned %d position=" XOT, k, lio_tell(fd));
    tbx_tbuf_single(&tb, 10, b);
    ex_iovec_single(&ex, max - 5, 10); k = lio_write_ex(fd, 1, &ex, &tb, 0, NULL); check("lio_write_ex() of 10 bytes 5 before it is EFBIG", k == -EFBIG, "returned %d", k);
    ex_iovec_single(&ex, max - 10, 10); k = lio_write_ex(fd, 1, &ex, &tb, 0, NULL); check("   10 bytes up to it works", k == 10, "returned %d", k);
    check("the file's max_file_size bytes", lio_size(fd) == max, "size=" XOT, lio_size(fd));
    check_bytes("   the A's", fd, 0, max - 100, 'A'); check_bytes("   then 0's", fd, max - 100, 80, 0); check_bytes("   then the B's", fd, max - 20, 20, 'B');

    printf("truncates\n");
    fs = lio_fs_create(t.lc->ifd, "lfs", t.lc, getuid(), getgid());
    EFBIG_ST("past it is EFBIG, like ftruncate()", lio_truncate_gop(fd, max + 1));
    k = lio_fs_ftruncate(fs, fd, max + 1); check("   and lio_fs_ftruncate(), where it was EIO", k == -EFBIG, "returned %d", k);
    check("   the size didn't change", lio_size(fd) == max, "size=" XOT, lio_size(fd));
    st = gop_sync_exec_status(lio_truncate_gop(fd, max - 5)); check("5 before it works", (st.op_status == OP_STATE_SUCCESS) && (lio_size(fd) == max - 5), "status=%d size=" XOT, st.op_status, lio_size(fd));

    //** A file that's already bigger, from a client with a bigger limit or before it was lowered.  Like ftruncate() only
    //** growing it past the limit is EFBIG.  Before, any size past it was, so it couldn't be cut down to a size still
    //** past it, and close's truncate to the file's own size failed.  That one's what frees what the segment has past the end.
    printf("truncates of a file bigger than it, from before it was lowered\n");
    fd->lc->max_file_size = max + 1000;
    st = gop_sync_exec_status(lio_truncate_gop(fd, max + 500)); fd->lc->max_file_size = max;
    check("grown to 500 past it with a bigger limit", (st.op_status == OP_STATE_SUCCESS) && (lio_size(fd) == max + 500), "status=%d size=" XOT, st.op_status, lio_size(fd));
    st = gop_sync_exec_status(lio_truncate_gop(fd, max + 500)); check("   to the size it is works", (st.op_status == OP_STATE_SUCCESS) && (lio_size(fd) == max + 500), "status=%d errno=%d size=" XOT, st.op_status, -st.error_code, lio_size(fd));
    st = gop_sync_exec_status(lio_truncate_gop(fd, max + 200)); check("   cut down to 200 past it works", (st.op_status == OP_STATE_SUCCESS) && (lio_size(fd) == max + 200), "status=%d errno=%d size=" XOT, st.op_status, -st.error_code, lio_size(fd));
    EFBIG_ST("   growing it to 300 past it is EFBIG", lio_truncate_gop(fd, max + 300));
    k = lio_fs_ftruncate(fs, fd, max + 100); check("   lio_fs_ftruncate() cuts it to 100 past it", (k == 0) && (lio_size(fd) == max + 100), "returned %d size=" XOT, k, lio_size(fd));
    k = lio_write(fd, b, 10, max + 10, NULL); check("   a write past it is still EFBIG", k == -EFBIG, "returned %d", k);
    st = gop_sync_exec_status(lio_truncate_gop(fd, max - 5)); check("   back to 5 before it", (st.op_status == OP_STATE_SUCCESS) && (lio_size(fd) == max - 5), "status=%d size=" XOT, st.op_status, lio_size(fd));

    printf("appends\n");
    afd = open_at(t.path, lio_fopen_flags("a"));
    k = lio_write(afd, b, 10, -1, NULL); check("10 bytes, 5 before it, is EFBIG", (k == -EFBIG) && (lio_size(fd) == max - 5), "returned %d size=" XOT, k, lio_size(fd));
    k = lio_write(afd, b, 5, -1, NULL); check("   5 bytes works", (k == 5) && (lio_size(fd) == max), "returned %d size=" XOT, k, lio_size(fd));
    fclose_lio(afd);

    printf("copies\n");
    fclose_lio(fd); fill('A', max - 100); fd = fopen_lio("r+");
    snprintf(src, sizeof(src), "%s.2", t0.path); snprintf(lsrc, sizeof(lsrc), "%s/maxsize_src.dat", ht_env("HT_WORK", "."));
    t.path = src; fill('S', 100); t = t0; wr_local(lsrc, 'L', 10);
    sfd = open_at(src, lio_fopen_flags("r"));
    EFBIG_ST("lio2lio of 10 bytes, 5 before it, is EFBIG", lio_cp_lio2lio_gop(sfd, fd, 0, NULL, 0, max - 5, 10, 0, NULL));
    fp = fopen(lsrc, "r"); EFBIG_ST("local2lio of 10 bytes, 5 before it, is EFBIG", lio_cp_local2lio_gop(fp, fd, 0, NULL, max - 5, 10, 0, 0, NULL)); fclose(fp);
    fp = fopen(lsrc, "r"); EFBIG_ST("   all of it, at it", lio_cp_local2lio_gop(fp, fd, 0, NULL, max, -1, 0, 0, NULL)); fclose(fp);
    EFBIG_ST("lio2lio of all 100 bytes (-1), 50 before it, is EFBIG", lio_cp_lio2lio_gop(sfd, fd, 0, NULL, 0, max - 50, -1, 0, NULL));
    fp = fopen(lsrc, "r"); EFBIG_ST("local2lio of all 10 bytes (-1), 5 before it, is EFBIG", lio_cp_local2lio_gop(fp, fd, 0, NULL, max - 5, -1, 0, 0, NULL)); fclose(fp);
    fp = fopen(lsrc, "r"); EFBIG_ST("   with truncate", lio_cp_local2lio_gop(fp, fd, 0, NULL, max - 5, -1, 1, 0, NULL)); fclose(fp);
    check("   none of them changed the file", lio_size(fd) == max - 100, "size=" XOT, lio_size(fd));
    st = gop_sync_exec_status(lio_cp_lio2lio_gop(sfd, fd, 0, NULL, 0, max - 100, -1, 0, NULL));
    check("lio2lio of all 100 bytes up to it works", (st.op_status == OP_STATE_SUCCESS) && (lio_size(fd) == max), "status=%d size=" XOT, st.op_status, lio_size(fd));
    n = lio_fs_copy_file_range(fs, sfd, 0, fd, max - 5, 10); check("lio_fs_copy_file_range() of 10, 5 before it, copies 5", (n == 5) && (lio_size(fd) == max), "returned " XOT " size=" XOT, n, lio_size(fd));
    n = lio_fs_copy_file_range(fs, sfd, 0, fd, max, 10); check("   at it is EFBIG", n == -EFBIG, "returned " XOT, n);
    n = lio_fs_copy_file_range(fs, sfd, 100, fd, max, 10); check("   even with nothing to copy, like copy_file_range()", n == -EFBIG, "returned " XOT, n);
    fp = fopen(lsrc, "r"); st = gop_sync_exec_status(lio_cp_local2lio_gop(fp, fd, 0, NULL, max - 10, 10, 0, 0, NULL)); fclose(fp);
    check("local2lio of 10 bytes up to it works", (st.op_status == OP_STATE_SUCCESS) && (lio_size(fd) == max), "status=%d size=" XOT, st.op_status, lio_size(fd));
    fp = fopen(lsrc, "r"); st = gop_sync_exec_status(lio_cp_local2lio_gop(fp, fd, 0, NULL, max - 10, -1, 0, 0, NULL)); fclose(fp);
    check("   and all 10 bytes (-1)", (st.op_status == OP_STATE_SUCCESS) && (lio_size(fd) == max), "status=%d size=" XOT, st.op_status, lio_size(fd));
    check_bytes("   the A's", fd, 0, max - 100, 'A'); check_bytes("   then the S's", fd, max - 100, 90, 'S'); check_bytes("   then the L's", fd, max - 10, 10, 'L');

    printf("lio_fs\n");
    n = lio_fs_pwrite(fs, fd, b, 10, max); check("lio_fs_pwrite() at it is EFBIG", n == -EFBIG, "returned " XOT, n);
    n = lio_fs_pwrite(fs, fd, b, 10, max - 5); check("   5 before it writes 5", n == 5, "returned " XOT, n);
    check("the file's still max_file_size bytes", lio_size(fd) == max, "size=" XOT, lio_size(fd));

    fclose_lio(sfd); fclose_lio(fd); lio_fs_destroy(fs); unlink(lsrc);
    rm_file(); t.path = src; rm_file(); t = t0;
    #undef EFBIG_ST
    RESULT();
}

//** --- Writes that move a small file's data to the segment while truncates and copies from a local file move it back to
//** the metadata.  A move into the metadata that found another one already under way waited for it and left the data
//** where it ended up.  If a write moved it back to the segment before it got the lock again, a local2lio copy with
//** truncate failed, and a truncate left the small file in the segment.  A move into the segment never waits, since
//** nothing's in flight while the data's in the metadata, so a write can't get there.  Each thread has its own handle.
//** The writes go past the small file limit, and the truncates and the copies, of 1000 A's, back to 1000 bytes.  None
//** of them should fail, and the 1st 1000 bytes stay A's.  This is a stress test.  The interleaving that failed is rare.
static long tf_n[3], tf_err[3];
static char tf_local[4200];
static void *tf_writer(void *arg)
{
    ex_off_t max = t.lc->small_files_in_metadata_max_size; char b[4096]; long n;
    lio_fd_t *fd = fopen_lio("r+");
    (void)arg; memset(b, 'x', sizeof(b));
    while (!__atomic_load_n(&stop, __ATOMIC_RELAXED)) {
        n = lio_write(fd, b, sizeof(b), max + 4096, NULL);
        if (n != (long)sizeof(b)) { if (__sync_fetch_and_add(&tf_err[0], 1) < 3) printf("  WRONG write returned %ld\n", n); }
        __sync_fetch_and_add(&tf_n[0], 1);
    }
    fclose_lio(fd); return(NULL);
}
static void *tf_trunc(void *arg)
{
    lio_fd_t *fd = fopen_lio("r+"); int e;
    (void)arg;
    while (!__atomic_load_n(&stop, __ATOMIC_RELAXED)) {
        e = gop_sync_exec(lio_truncate_gop(fd, 1000));
        if (!OKST(e)) { if (__sync_fetch_and_add(&tf_err[1], 1) < 3) printf("  WRONG truncate status=%d\n", e); }
        __sync_fetch_and_add(&tf_n[1], 1);
        usleep(1000);
    }
    fclose_lio(fd); return(NULL);
}
static void *tf_copier(void *arg)
{
    lio_fd_t *fd = fopen_lio("r+"); FILE *fp; int e;
    (void)arg;
    while (!__atomic_load_n(&stop, __ATOMIC_RELAXED)) {
        fp = fopen(tf_local, "r");
        e = gop_sync_exec(lio_cp_local2lio_gop(fp, fd, 0, NULL, 0, -1, 1, 0, NULL));
        fclose(fp);
        if (!OKST(e)) { if (__sync_fetch_and_add(&tf_err[2], 1) < 3) printf("  WRONG copy status=%d\n", e); }
        __sync_fetch_and_add(&tf_n[2], 1);
        usleep(1000);
    }
    fclose_lio(fd); return(NULL);
}
static void tier_flip(int secs)
{
    pthread_t th[8]; long i; int s, nstuck = 8, e; lio_fd_t *fd;
    snprintf(tf_local, sizeof(tf_local), "%s/tierflip_%d.dat", ht_env("HT_WORK", "."), (int)getpid());
    wr_local(tf_local, 'A', 1000);
    fill('A', 1000);
    stop = 0;
    for (i=0; i<4; i++) pthread_create(&th[i], NULL, tf_writer, (void *)i);
    for (i=0; i<2; i++) pthread_create(&th[4+i], NULL, tf_trunc, (void *)i);
    for (i=0; i<2; i++) pthread_create(&th[6+i], NULL, tf_copier, (void *)i);
    sleep(secs); __atomic_store_n(&stop, 1, __ATOMIC_RELAXED);
    for (s=0; (s<60) && nstuck; s++) { sleep(1); nstuck = 0; for (i=0; i<8; i++) { if (th[i] && pthread_tryjoin_np(th[i], NULL) == 0) th[i] = 0; if (th[i]) nstuck++; } }
    printf("tier flips: writes=%ld truncates=%ld copies=%ld threads stuck=%d\n", tf_n[0], tf_n[1], tf_n[2], nstuck);
    if (nstuck) { printf("RESULT: FAIL (%d threads stuck)\n", nstuck); fflush(stdout); _exit(3); }
    check("writes past the small file limit", (tf_n[0] > 0) && (tf_err[0] == 0), "writes=%ld failed=%ld", tf_n[0], tf_err[0]);
    check("truncates back to 1000 bytes", (tf_n[1] > 0) && (tf_err[1] == 0), "truncates=%ld failed=%ld", tf_n[1], tf_err[1]);
    check("local2lio copies with truncate of 1000 bytes", (tf_n[2] > 0) && (tf_err[2] == 0), "copies=%ld failed=%ld", tf_n[2], tf_err[2]);
    fd = fopen_lio("r+"); e = gop_sync_exec(lio_truncate_gop(fd, 1000));
    check("a last truncate to 1000 bytes", OKST(e) && (lio_size(fd) == 1000), "status=%d size=" XOT, e, lio_size(fd));
    check_bytes("   the 1st 1000 bytes", fd, 0, 1000, 'A');
    fclose_lio(fd); rm_file(); unlink(tf_local);
    RESULT();
}

//** --- The position of a FIFO.  A write leaves it alone but a read set it to 0.  It means nothing for a FIFO, but a read
//** shouldn't change it either.  The FIFO's local end goes where lio/special_file_prefix says and is removed at the end.
static void fifo_pos()
{
    char p[1024], sf[4200], b[8]; lio_fd_t *fd; int n, m; ex_off_t pos;
    snprintf(p, sizeof(p), "%s.fifo", t.path);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0));
    fd = open_at(p, LIO_RW_MODE|LIO_CREATE_MODE|LIO_FIFO_MODE);
    snprintf(sf, sizeof(sf), "%s" XIDT, t.lc->special_file_prefix, fd->fh->ino);
    n = lio_write(fd, "hello", 5, -1, NULL); lio_seek(fd, 7, SEEK_SET); memset(b, 0, sizeof(b)); m = lio_read(fd, b, 5, -1, NULL); pos = lio_tell(fd);
    check("write 5, seek to 7, read 5", (n == 5) && (m == 5) && (memcmp(b, "hello", 5) == 0) && (pos == 7), "write=%d read=%d got=%.5s position=" XOT, n, m, b, pos);
    fclose_lio(fd);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0)); unlink(sf);
    check("   removed", lio_exists(t.lc, t.creds, p) == 0, "type=%d", lio_exists(t.lc, t.creds, p));
    RESULT();
}

//** --- Copies that aren't given a buffer.  lio_cp_local2lio_gop() made its own but only freed it when the caller's was
//** too small, so every copy without one leaked 20M.  The heap's measured with ASAN's count of the bytes in use, or
//** mallinfo2() without ASAN.  The 1st copy's left out since it's when everything else gets set up.  lio to local is
//** checked the same way since it's the other copy a local file's used in.
#include <malloc.h>
#include <dirent.h>
#include <fcntl.h>
#include <signal.h>
#include <gop/tp.h>
#include "cache/amp.h"
#include "segment/cache.h"
size_t __sanitizer_get_current_allocated_bytes(void) __attribute__((weak));
static size_t heap_used()
{
    if (__sanitizer_get_current_allocated_bytes) return(__sanitizer_get_current_allocated_bytes());
    struct mallinfo2 m = mallinfo2();
    return(m.uordblks + m.hblkhd);
}
static void cp_leak(int n)
{
    const char *w = ht_env("HT_WORK", "."); char lsrc[4200], ldst[4200]; lio_fd_t *fd; FILE *fp; int i, e, nbad; size_t m0 = 0, m1; double grew;
    snprintf(lsrc, sizeof(lsrc), "%s/cpleak_src.dat", w); snprintf(ldst, sizeof(ldst), "%s/cpleak_dst.dat", w);
    wr_local(lsrc, 'L', 2*MI);

    fill('A', 2*MI); fd = fopen_lio("r+"); nbad = 0;
    for (i=0; i<=n; i++) {
        if (i == 1) m0 = heap_used();
        fp = fopen(lsrc, "r");
        e = gop_sync_exec(lio_cp_local2lio_gop(fp, fd, 0, NULL, 0, -1, 1, 0, NULL)); fclose(fp);
        if (!OKST(e)) nbad++;
    }
    m1 = heap_used(); grew = ((double)m1 - (double)m0) / MI;
    check("local to lio without a buffer, heap growth", (nbad == 0) && (grew < 8), "%d copies failed.  heap grew %.1fM over %d copies", nbad, grew, n);
    check_bytes("   data", fd, 0, 2*MI, 'L');
    CLOSE_OK("   close", fd);

    fd = fopen_lio("r"); nbad = 0;
    for (i=0; i<=n; i++) {
        if (i == 1) m0 = heap_used();
        fp = fopen(ldst, "w");
        e = gop_sync_exec(lio_cp_lio2local_gop(fd, fp, 0, NULL, 0, -1, 0, NULL)); fclose(fp);
        if (!OKST(e)) nbad++;
    }
    m1 = heap_used(); grew = ((double)m1 - (double)m0) / MI;
    check("lio to local without a buffer, heap growth", (nbad == 0) && (grew < 8) && local_is(ldst, 2*MI, 'L'), "%d copies failed.  heap grew %.1fM over %d copies", nbad, grew, n);
    fclose_lio(fd);

    //** A buffer with a size of 0 or less, or 1, can't be used so the copy makes its own.  Before, one with a size of 0
    //** or less was used as if it held 20M, and local2local with a size of 1 copied nothing and said it worked.  The
    //** buffer's filled with Z's, which have to still be there, and it's big enough that a library without the fix
    //** doesn't write past it.  The files are 2M so the data's in the segment, where the buffer's used.
    printf("copies given a buffer with a size of 0 or less, which they can't use\n");
    {
        const ex_off_t bsz = 24*MI; char *bb = malloc(bsz), src2[1024]; lio_fd_t *sfd; lio_path_tuple_t t0 = t; ex_off_t first; FILE *sf;
        #define BB_ZS() (count_bad(bb, 0, bsz, 'Z', &first) == 0)
        memset(bb, 'Z', bsz);
        snprintf(src2, sizeof(src2), "%s.2", t0.path); t.path = src2; fill('S', 2*MI); t = t0;

        fill('A', 2*MI); fd = fopen_lio("r+"); fp = fopen(lsrc, "r");
        e = gop_sync_exec(lio_cp_local2lio_gop(fp, fd, 0, bb, 0, -1, 1, 0, NULL)); fclose(fp);
        check("local2lio with a size of 0", OKST(e) && BB_ZS(), "status=%d buffer used=%d", e, !BB_ZS()); check_bytes("   data", fd, 0, 2*MI, 'L');
        fclose_lio(fd); memset(bb, 'Z', bsz);
        fill('A', 2*MI); fd = fopen_lio("r+"); fp = fopen(lsrc, "r");
        e = gop_sync_exec(lio_cp_local2lio_gop(fp, fd, -5, bb, 0, -1, 1, 0, NULL)); fclose(fp);
        check("   with a size of -5", OKST(e) && BB_ZS(), "status=%d buffer used=%d", e, !BB_ZS()); check_bytes("   data", fd, 0, 2*MI, 'L');
        fclose_lio(fd); memset(bb, 'Z', bsz);

        fd = fopen_lio("r"); fp = fopen(ldst, "w");
        e = gop_sync_exec(lio_cp_lio2local_gop(fd, fp, 0, bb, 0, -1, 0, NULL)); fclose(fp); fclose_lio(fd);
        check("lio2local with a size of 0", OKST(e) && BB_ZS() && local_is(ldst, 2*MI, 'L'), "status=%d buffer used=%d size=%" PRId64, e, !BB_ZS(), local_size(ldst));
        memset(bb, 'Z', bsz);

        sfd = open_at(src2, lio_fopen_flags("r")); fd = fopen_lio("r+");  //** At 100 so it isn't cloned, which doesn't use the buffer
        e = gop_sync_exec(lio_cp_lio2lio_gop(sfd, fd, 0, bb, 0, 100, -1, 0, NULL));
        check("lio2lio with a size of 0", OKST(e) && BB_ZS() && (lio_size(fd) == 2*MI+100), "status=%d buffer used=%d size=" XOT, e, !BB_ZS(), lio_size(fd));
        check_bytes("   before it", fd, 0, 100, 'L'); check_bytes("   the copy", fd, 100, 2*MI, 'S');
        fclose_lio(fd); fclose_lio(sfd); memset(bb, 'Z', bsz);

        sf = fopen(lsrc, "r"); fp = fopen(ldst, "w");
        e = gop_sync_exec(lio_cp_local2local_gop(sf, fp, 0, bb, 0, 0, -1, 1, 0, NULL, 0)); fclose(sf); fclose(fp);
        check("local2local with a size of 0", OKST(e) && BB_ZS() && local_is(ldst, 2*MI, 'L'), "status=%d buffer used=%d size=%" PRId64, e, !BB_ZS(), local_size(ldst));
        sf = fopen(lsrc, "r"); fp = fopen(ldst, "w");
        e = gop_sync_exec(lio_cp_local2local_gop(sf, fp, 1, NULL, 0, 0, -1, 1, 0, NULL, 0)); fclose(sf); fclose(fp);
        check("   without a buffer and a size of 1 it copies it all", OKST(e) && local_is(ldst, 2*MI, 'L'), "status=%d size=%" PRId64, e, local_size(ldst));

        free(bb); t.path = src2; rm_file(); t = t0;
        #undef BB_ZS
    }
    unlink(lsrc); unlink(ldst); rm_file();
    RESULT();
}

//** --- Copying from LStore over a local file sets or clears the local file's exec bits to match the source.  Clearing
//** them flipped the x bit of each r bit that was set, so it turned on the group's and other's when they could read
//** but not run it.  0744 became 0655.  A source that's executable sets x where there's an r.  The source's exec flag
//** is set after it's made, like lio_cp does, since creating it with the flag doesn't set it.
static void cp_exec()
{
    struct { const char *what; int src_exec; mode_t have, want; } c[] = {
        { "plain file over a 0744 file", 0, 0744, 0644 }, { "plain file over a 0711 file", 0, 0711, 0600 },
        { "plain file over a 0755 file", 0, 0755, 0644 }, { "plain file over a 0700 file", 0, 0700, 0600 },
        { "executable over a 0644 file", 1, 0644, 0755 }, { "executable over a 0640 file", 1, 0640, 0750 },
        { "executable over a 0755 file", 1, 0755, 0755 } };
    const char *w = ht_env("HT_WORK", "."); char ldst[4200]; struct stat s; int i, e, ftype, last = -1; lio_fd_t *fd;
    snprintf(ldst, sizeof(ldst), "%s/cpexec_dst.dat", w);
    for (i=0; i<(int)(sizeof(c)/sizeof(c[0])); i++) {
        if (c[i].src_exec != last) {   //** A fresh source each time it changes since a rewrite doesn't change the exec flag
            rm_file();
            fd = fopen_lio("w"); wr(fd, 'S', 1000, 0); fclose_lio(fd);
            if (c[i].src_exec) gop_sync_exec(os_object_exec_modify(t.lc->os, t.creds, t.path, 1));
            ftype = lio_exists(t.lc, t.creds, t.path); last = c[i].src_exec;
            check(c[i].src_exec ? "the source is executable" : "the source isn't executable", ((ftype & OS_OBJECT_EXEC_FLAG) != 0) == c[i].src_exec, "type=%d", ftype);
        }
        unlink(ldst); wr_local(ldst, 'D', 3000); chmod(ldst, c[i].have);
        e = cp_run(1, t.path, 0, ldst); memset(&s, 0, sizeof(s)); stat(ldst, &s);
        check(c[i].what, OKST(e) && ((s.st_mode & 07777) == c[i].want) && local_is(ldst, 1000, 'S'), "status=%d mode=%04o want %04o", e, s.st_mode & 07777, c[i].want);
    }

    //** Local to local.  An executable source gives the destination its mode.  A source that isn't left the destination's
    //** exec bits alone
    struct { const char *what; mode_t src, have, want; } l[] = {
        { "local to local: plain file over a 0755 file", 0644, 0755, 0644 }, { "local to local: plain file over a 0711 file", 0644, 0711, 0600 },
        { "local to local: executable over a 0644 file", 0755, 0644, 0755 } };
    char lsrc[4200]; snprintf(lsrc, sizeof(lsrc), "%s/cpexec_src.dat", w);
    for (i=0; i<(int)(sizeof(l)/sizeof(l[0])); i++) {
        unlink(lsrc); wr_local(lsrc, 'L', 2000); chmod(lsrc, l[i].src);
        unlink(ldst); wr_local(ldst, 'D', 3000); chmod(ldst, l[i].have);
        e = cp_run(0, lsrc, 0, ldst); memset(&s, 0, sizeof(s)); stat(ldst, &s);
        check(l[i].what, OKST(e) && ((s.st_mode & 07777) == l[i].want) && local_is(ldst, 2000, 'L'), "status=%d mode=%04o want %04o", e, s.st_mode & 07777, l[i].want);
    }
    unlink(lsrc); unlink(ldst); rm_file();
    RESULT();
}

//** --- Making a file with the exec flag.  The object service passed the file's type where it wanted a 1 to set the exec
//** bit so the file was never executable.  The flag's only used when the open makes the file.
static void mk_exec()
{
    struct { const char *what, *mode; int fresh, want; } c[] = {
        { "open \"w\" makes a plain file", "w", 1, 0 }, { "open \"W\" makes an executable", "W", 1, 1 },
        { "open \"a\" makes a plain file", "a", 1, 0 }, { "open \"A\" makes an executable", "A", 1, 1 },
        { "open \"W\" on a plain file that's there leaves it plain", "W", 0, 0 } };
    lio_fd_t *fd; int i, e, ftype;
    for (i=0; i<(int)(sizeof(c)/sizeof(c[0])); i++) {
        rm_file();
        if (!c[i].fresh) { fd = fopen_lio("w"); wr(fd, 'P', 100, 0); fclose_lio(fd); }
        fd = fopen_lio(c[i].mode); wr(fd, 'X', 100, 0); fclose_lio(fd);
        ftype = lio_exists(t.lc, t.creds, t.path);
        check(c[i].what, (ftype & OS_OBJECT_FILE_FLAG) && (((ftype & OS_OBJECT_EXEC_FLAG) != 0) == c[i].want), "type=%d", ftype);
    }
    rm_file();
    e = gop_sync_exec(lio_create_gop(t.lc, t.creds, t.path, OS_OBJECT_FILE_FLAG|OS_OBJECT_EXEC_FLAG, NULL, NULL, NULL, NULL, NULL, 0));
    ftype = lio_exists(t.lc, t.creds, t.path);
    check("lio_create_gop() of an executable", OKST(e) && (ftype & OS_OBJECT_FILE_FLAG) && (ftype & OS_OBJECT_EXEC_FLAG), "status=%d type=%d", e, ftype);
    rm_file();
    RESULT();
}

//** --- A FIFO read that fails has to say so.  It came back as 0 bytes read, which looks like the end of the file.  Only
//** a single range can be read from a FIFO so a read of 2 fails.  So does a read that's interrupted by a signal, which is
//** sent to a thread waiting on an empty FIFO.  The handler doesn't use SA_RESTART so the read's interrupted.
static volatile int fe_go = 0, fe_done = 0; static int fe_ret, fe_write; static lio_fd_t *fe_fd;
static void fe_sig(int sig) { (void)sig; }
static void *fe_thread(void *arg)   //** Reads or writes 5 bytes
{
    char b[8] = "hello";
    fe_go = 1;
    fe_ret = (fe_write) ? lio_write(fe_fd, b, 5, -1, NULL) : lio_read(fe_fd, b, 5, -1, NULL);
    fe_done = 1;
    return(arg);
}
static void fe_interrupt(const char *what, int want, void (*unblock)(lio_fd_t *fd))   //** Starts the thread and signals it until it's interrupted
{
    pthread_t th; int i;
    fe_go = fe_done = 0;
    pthread_create(&th, NULL, fe_thread, NULL);
    while (!fe_go) usleep(1000);
    for (i=0; (i<50) && !fe_done; i++) { usleep(100000); if (!fe_done) pthread_kill(th, SIGRTMIN+3); }  //** Until it's interrupted
    if (!fe_done) { unblock(fe_fd); printf("  it wasn't interrupted.  Unblocked it\n"); }
    pthread_join(th, NULL);
    check(what, fe_ret == want, "returned %d want %d", fe_ret, want);
}
static void fe_give(lio_fd_t *fd) { lio_write(fd, "xxxxx", 5, -1, NULL); }
static int fe_sfd_drain = -1;
static void fe_drain(lio_fd_t *fd) { char b[65536]; while (read(fe_sfd_drain, b, sizeof(b)) > 0) {} }
static void fifo_err()
{
    char p[1024], sf[4200], b[16], fill[65536]; lio_fd_t *fd; int n, m, wfd, rfd, nfill; ex_tbx_iovec_t ex[2]; tbx_tbuf_t tb; struct sigaction sa;
    snprintf(p, sizeof(p), "%s.fifo", t.path);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0));
    fd = open_at(p, LIO_RW_MODE|LIO_CREATE_MODE|LIO_FIFO_MODE);
    snprintf(sf, sizeof(sf), "%s" XIDT, t.lc->special_file_prefix, fd->fh->ino);

    n = lio_write(fd, "hello", 5, -1, NULL);
    tbx_tbuf_single(&tb, 10, b); ex_iovec_single(&ex[0], 0, 2); ex_iovec_single(&ex[1], 2, 3);
    m = lio_read_ex(fd, 2, ex, &tb, 0, NULL);
    check("read 2 ranges at once", m == -EINVAL, "returned %d want %d", m, -EINVAL);
    memset(b, 0, sizeof(b)); m = lio_read(fd, b, 5, -1, NULL);
    check("   then a plain read gets what was written", (n == 5) && (m == 5) && (memcmp(b, "hello", 5) == 0), "write=%d read=%d got=%.5s", n, m, b);

    memset(&sa, 0, sizeof(sa)); sa.sa_handler = fe_sig; sigemptyset(&sa.sa_mask); sa.sa_flags = 0;
    sigaction(SIGRTMIN+3, &sa, NULL);
    fe_fd = fd; fe_write = 0;
    fe_interrupt("read interrupted by a signal", -EINTR, fe_give);
    n = lio_write(fd, "world", 5, -1, NULL); memset(b, 0, sizeof(b)); m = lio_read(fd, b, 5, -1, NULL);
    check("   the FIFO still works", (n == 5) && (m == 5) && (memcmp(b, "world", 5) == 0), "write=%d read=%d got=%.5s", n, m, b);

    //** A FIFO has no size and nothing to write out, so a truncate and a flush are EINVAL like ftruncate() and fsync().  The
    //** truncate used to say it worked.  Opening one with truncate still works
    m = gop_sync_exec_status(lio_truncate_gop(fd, 0)).error_code;
    check("truncate is EINVAL", m == -EINVAL, "returned %d want %d", m, -EINVAL);
    m = gop_sync_exec_status(lio_flush_gop(fd, 0, -1)).error_code;
    check("flush is EINVAL", m == -EINVAL, "returned %d want %d", m, -EINVAL);
    {
        lio_fd_t *tfd = open_at(p, LIO_RW_MODE|LIO_TRUNCATE_MODE);
        check("   opening it with truncate works", tfd != NULL, "");
        if (tfd) CLOSE_OK("   close that", tfd);
    }
    n = lio_write(fd, "hello", 5, -1, NULL); memset(b, 0, sizeof(b)); m = lio_read(fd, b, 5, -1, NULL);
    check("   the FIFO still works", (n == 5) && (m == 5) && (memcmp(b, "hello", 5) == 0), "write=%d read=%d got=%.5s", n, m, b);

    //** Writes.  The FIFO's filled through its local end so the next write waits
    m = lio_write_ex(fd, 2, ex, &tb, 0, NULL);
    check("write 2 ranges at once", m == -EINVAL, "returned %d want %d", m, -EINVAL);
    wfd = open(sf, O_WRONLY|O_NONBLOCK); rfd = open(sf, O_RDONLY|O_NONBLOCK); memset(fill, 'f', sizeof(fill)); nfill = 0;
    if ((wfd < 0) || (rfd < 0)) {
        check("open the FIFO's local end", 0, "errno=%d", errno);
    } else {
        while ((n = write(wfd, fill, sizeof(fill))) > 0) nfill += n;
        fe_write = 1; fe_sfd_drain = rfd;
        fe_interrupt("write to a full FIFO interrupted by a signal", -EINTR, fe_drain);
        fe_drain(fd); fe_write = 0;
        n = lio_write(fd, "again", 5, -1, NULL); memset(b, 0, sizeof(b)); m = lio_read(fd, b, 5, -1, NULL);
        check("   the FIFO still works", (nfill > 0) && (n == 5) && (m == 5) && (memcmp(b, "again", 5) == 0), "filled=%d write=%d read=%d got=%.5s", nfill, n, m, b);
    }
    if (wfd >= 0) close(wfd);
    if (rfd >= 0) close(rfd);
    CLOSE_OK("   close", fd);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0)); unlink(sf);
    check("   removed", lio_exists(t.lc, t.creds, p) == 0, "type=%d", lio_exists(t.lc, t.creds, p));
    RESULT();
}

//** --- A FIFO whose local end can't be made.  The open's failure path logged the path after it freed it.  The prefix of
//** the local ends is pointed at a directory that isn't there.  The path's only printed when the client's notify log is
//** on, as it is in the harness's setup.
static char fb_prefix[] = "/nonexistent_lio_harness_dir/lfs_special.";
static void fifo_bad()
{
    char p[1024], sf[4200], b[8], *sp; lio_fd_t *fd = NULL; int e, n, m;
    snprintf(p, sizeof(p), "%s.fifo", t.path);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0));
    sp = t.lc->special_file_prefix; t.lc->special_file_prefix = fb_prefix;
    e = gop_sync_exec(lio_open_gop(t.lc, t.creds, p, LIO_RW_MODE|LIO_CREATE_MODE|LIO_FIFO_MODE, NULL, &fd, 60));
    t.lc->special_file_prefix = sp;
    check("open when its local end can't be made", !OKST(e) && (fd == NULL), "status=%d", e);
    if (fd) fclose_lio(fd);

    fd = NULL; e = gop_sync_exec(lio_open_gop(t.lc, t.creds, p, LIO_RW_MODE|LIO_CREATE_MODE|LIO_FIFO_MODE, NULL, &fd, 60));
    check("   it opens once it can be", OKST(e) && fd, "status=%d", e);
    if (fd) {
        snprintf(sf, sizeof(sf), "%s" XIDT, t.lc->special_file_prefix, fd->fh->ino);
        n = lio_write(fd, "hello", 5, -1, NULL); memset(b, 0, sizeof(b)); m = lio_read(fd, b, 5, -1, NULL);
        check("   and works", (n == 5) && (m == 5) && (memcmp(b, "hello", 5) == 0), "write=%d read=%d got=%.5s", n, m, b);
        fclose_lio(fd); unlink(sf);
    }
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0));
    check("   removed", lio_exists(t.lc, t.creds, p) == 0, "type=%d", lio_exists(t.lc, t.creds, p));
    RESULT();
}

//** --- A FIFO whose open fails after its local end's opened.  It wasn't closed, so each failed open left a descriptor
//** open.  The exnode's replaced to make the open fail and put back at the end.  The descriptors are counted by what
//** they point at in /proc/self/fd.
static int fds_on(const char *path)
{
    DIR *d = opendir("/proc/self/fd"); struct dirent *e; char l[4200], ln[4200]; ssize_t k; int n = 0;
    if (!d) return(-1);
    while ((e = readdir(d)) != NULL) {
        if (e->d_name[0] == '.') continue;
        snprintf(l, sizeof(l), "/proc/self/fd/%s", e->d_name);
        k = readlink(l, ln, sizeof(ln)-1); if (k <= 0) continue;
        ln[k] = 0;
        if (strcmp(ln, path) == 0) n++;
    }
    closedir(d);
    return(n);
}
static void lib_free(void *p)   //** Frees what the library allocated.  When it tracks its memory it has its own free
{
    static void (*f)(void *) = NULL;
    if (!f) { f = (void (*)(void *))dlsym(RTLD_DEFAULT, "_tm_free"); if (!f) f = free; }
    f(p);
}
static void fifo_open()
{
    struct { const char *what, *exnode; } c[] = {
        { "exnode without a default view", "garbage\n" }, { "exnode without the default view's segment", "[view]\ndefault=1234\n" } };
    char p[1024], sf[4200], *ex0 = NULL; lio_fd_t *fd; int i, j, e, v, n0, n1, nopen;
    snprintf(p, sizeof(p), "%s.fifo", t.path);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0));
    fd = open_at(p, LIO_RW_MODE|LIO_CREATE_MODE|LIO_FIFO_MODE);
    snprintf(sf, sizeof(sf), "%s" XIDT, t.lc->special_file_prefix, fd->fh->ino);
    fclose_lio(fd);
    v = -t.lc->max_attr; lio_getattr(t.lc, t.creds, p, NULL, "system.exnode", (void **)&ex0, &v);
    if (!ex0 || (v <= 0)) { check("get the FIFO's exnode", 0, "size=%d", v); goto done; }

    for (i=0; i<2; i++) {
        e = lio_setattr(t.lc, t.creds, p, NULL, "system.exnode", (void *)c[i].exnode, strlen(c[i].exnode));
        if (!OKST(e)) { check(c[i].what, 0, "replacing the exnode failed.  status=%d", e); continue; }
        n0 = fds_on(sf); nopen = 0;
        for (j=0; j<3; j++) {
            fd = NULL; gop_sync_exec(lio_open_gop(t.lc, t.creds, p, LIO_RW_MODE, NULL, &fd, 60));
            if (fd) { nopen++; fclose_lio(fd); }
        }
        n1 = fds_on(sf);
        check(c[i].what, (nopen == 0) && (n0 == 0) && (n1 == 0), "opens that worked=%d  descriptors left open on its local end=%d", nopen, n1 - n0);
    }

    e = lio_setattr(t.lc, t.creds, p, NULL, "system.exnode", ex0, v);
    fd = NULL; gop_sync_exec(lio_open_gop(t.lc, t.creds, p, LIO_RW_MODE, NULL, &fd, 60));
    check("the exnode's put back and it opens", OKST(e) && fd, "status=%d opened=%d", e, fd ? 1 : 0);
    if (fd) { n0 = fds_on(sf); fclose_lio(fd); n1 = fds_on(sf); check("   1 descriptor on its local end until it's closed", (n0 == 1) && (n1 == 0), "open=%d closed=%d", n0, n1); }
done:
    if (ex0) lib_free(ex0);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0)); unlink(sf);
    check("   removed", lio_exists(t.lc, t.creds, p) == 0, "type=%d", lio_exists(t.lc, t.creds, p));
    RESULT();
}

//** --- lio_shutdown() with dirty data in a file that's left open.  The cache's flush thread was only stopped when the
//** cache was destroyed, which is after lio_destroy() frees the thread pool its flushes use.  It flushes what's dirty
//** on its way out so it used the freed pool, as it did if it woke up in between.  gop_tp_context_destroy() is wrapped
//** so the thread's woken right after its pool's gone.  Now it's stopped 1st so there's nothing dirty left by then.
static gop_thread_pool_context_t *sd_tpc = NULL; static lio_cache_t *sd_cache = NULL; static lio_cache_segment_t *sd_seg = NULL;
static volatile int sd_poked = 0; static ex_off_t sd_dirty = -1;
void gop_tp_context_destroy(gop_thread_pool_context_t *tpc)
{
    static void (*real)(gop_thread_pool_context_t *) = NULL;
    lio_cache_amp_t *cp;
    if (!real) real = dlsym(RTLD_NEXT, "gop_tp_context_destroy");
    real(tpc);
    if (sd_tpc && (tpc == sd_tpc)) {
        cp = (lio_cache_amp_t *)sd_cache->fn.priv;
        sd_dirty = tbx_atomic_get(sd_seg->dirty_bytes);
        cache_lock(sd_cache); cp->flush_wanted = 1; apr_thread_cond_signal(cp->dirty_trigger); cache_unlock(sd_cache);
        sd_poked = 1;
        sleep(1);   //** Time for the thread to flush
    }
}
static void shut_dirty()
{
    lio_fd_t *fd; int n; ex_off_t d;
    fill('A', 4*MI); fd = fopen_lio("r+");
    if (strcmp(segment_type(fd->fh->seg), SEGMENT_TYPE_CACHE) != 0) { check("the file's cached", 0, "segment type=%s", segment_type(fd->fh->seg)); CLOSE_OK("   close", fd); rm_file(); RESULT(); return; }
    sd_seg = (lio_cache_segment_t *)fd->fh->seg->priv; sd_tpc = sd_seg->tpc_unlimited; sd_cache = sd_seg->c;
    if (strcmp(sd_cache->type, CACHE_TYPE_AMP) != 0) { check("the cache is AMP", 0, "type=%s", sd_cache->type); CLOSE_OK("   close", fd); rm_file(); RESULT(); return; }
    n = wr(fd, 'B', MI, 0); d = tbx_atomic_get(sd_seg->dirty_bytes);
    check("write 1M over a 4M file", (n == MI) && (d > 0), "write=%d dirty bytes=" XOT, n, d);
    signal(SIGALRM, hung); alarm(90);
    lio_path_release(&t);
    lio_shutdown();   //** The file's left open and in the harness's directory.  run_io.sh removes it
    alarm(0);
    check("lio_shutdown() with the file left open", sd_poked, "flush thread woken after its pool was freed=%d  dirty bytes left then=" XOT, sd_poked, sd_dirty);
    RESULT(); fflush(stdout);
    _exit(nfail ? 1 : 0);   //** Everything's shut down so there's nothing left to clean up
}

//** --- tbx_tbuf_next() and tbx_tbuf_copy() past 2G.  The offset into an element and the size of each piece copied were
//** ints.  An offset past 2G pointed before the element, and a piece of 2G or more went negative so the copy never
//** finished.  A 3G mapping that's never written to is read from without using any memory.  The copy over 2G goes into
//** 2049 1M elements that are all the same 1M, so it ends up with the last 1M that was copied.
static void tbuf_big()
{
    char *big = mmap(NULL, BIO_BIG, PROT_READ|PROT_WRITE, MAP_PRIVATE|MAP_ANONYMOUS|MAP_NORESERVE, -1, 0), *small = malloc(MI);
    tbx_tbuf_t ts, td; tbx_tbuf_var_t tv; tbx_iovec_t *v = malloc(2049*sizeof(tbx_iovec_t)); int i, ok, e; size_t at = 2560*MI;
    if (big == MAP_FAILED) { check("mmap 3G", 0, "errno=%d", errno); RESULT(); return; }
    tbx_tbuf_single(&ts, BIO_BIG, big);

    tbx_tbuf_var_init(&tv); tv.nbytes = 4096; e = tbx_tbuf_next(&ts, at, &tv);
    ok = (e == TBUFFER_OK) && (tv.n_iov == 1) && (tv.buffer[0].iov_base == big + at) && (tv.buffer[0].iov_len == 4096);
    check("tbx_tbuf_next() at 2.5G", ok, "status=%d pieces=%d at base%+" PRId64 " length=%zu", e, tv.n_iov, (int64_t)((char *)tv.buffer[0].iov_base - big), tv.buffer[0].iov_len);
    if (ok) {   //** It's safe to copy from there
        memset(big + at, 'Q', 100); memset(small, 0, MI); tbx_tbuf_single(&td, MI, small);
        e = tbx_tbuf_copy(&ts, at, &td, 0, MI, 0);
        check("   copy 1M from 2.5G", (e == 0) && (small[0] == 'Q') && (small[99] == 'Q') && (small[100] == 0), "returned %d got '%c' '%c'", e, small[0] ? small[0] : '0', small[100] ? small[100] : '0');
    }

    for (i=0; i<2049; i++) { v[i].iov_base = small; v[i].iov_len = MI; }
    tbx_tbuf_vec(&td, 2049*MI, 2049, v);
    memset(small, 0, MI); big[100] = 'P'; big[2048*MI + 100] = 'X'; big[2049*MI - 1] = 'Y';
    signal(SIGALRM, hung); alarm(60);
    e = tbx_tbuf_copy(&ts, 0, &td, 0, 2049*MI, 0);
    alarm(0);
    check("copy 2G+1M in one go", (e == 0) && (small[100] == 'X') && (small[MI-1] == 'Y'), "returned %d got '%c' '%c'", e, small[100] ? small[100] : '0', small[MI-1] ? small[MI-1] : '0');

    //** Positions of 4G or more in a buffer made of pieces.  Where the piece that was found starts is kept for the next
    //** call, and it was an int.  So the next call started at the wrong place.  The 5 pieces of 1G are all the same 1G.
    {
        char *p1, *p2;
        for (i=0; i<5; i++) { v[i].iov_base = big; v[i].iov_len = 1024*MI; }
        tbx_tbuf_vec(&td, 5*1024*MI, 5, v);
        tbx_tbuf_var_init(&tv); tv.nbytes = 4096; e = tbx_tbuf_next(&td, 4096*MI + 10, &tv); p1 = (e == TBUFFER_OK) ? tv.buffer[0].iov_base : NULL;
        tv.nbytes = 4096; e = tbx_tbuf_next(&td, 4096*MI + 20, &tv); p2 = (e == TBUFFER_OK) ? tv.buffer[0].iov_base : NULL;
        check("tbx_tbuf_next() at 4G+10 then 4G+20 of 1G pieces", (p1 == big + 10) && (p2 == big + 20), "at base%+" PRId64 " then base%+" PRId64, (int64_t)(p1 - big), (int64_t)(p2 - big));
    }
    munmap(big, BIO_BIG); free(small); free(v);
    RESULT();
}

//** --- tbx_tbuf_copy() returns how many bytes it skipped since a piece had no memory.  It returned only the last piece
//** skipped.  A count past 2G that's returned as an int is capped so it can't look like nothing was skipped.
static void tbuf_skip()
{
    char a[100], b[300], c[50], d[1050]; tbx_iovec_t v[5], vb[2]; tbx_tbuf_t ts, td; int e, bad; ex_off_t first;
    memset(a, 'A', sizeof(a)); memset(b, 'B', sizeof(b)); memset(c, 'C', sizeof(c));
    v[0].iov_base = a; v[0].iov_len = 100; v[1].iov_base = NULL; v[1].iov_len = 200; v[2].iov_base = b; v[2].iov_len = 300;
    v[3].iov_base = NULL; v[3].iov_len = 400; v[4].iov_base = c; v[4].iov_len = 50;
    tbx_tbuf_vec(&ts, 1050, 5, v); tbx_tbuf_single(&td, 1050, d);

    memset(d, 'x', sizeof(d)); e = tbx_tbuf_copy(&ts, 0, &td, 0, 1050, 1);
    bad = count_bad(d, 0, 100, 'A', &first) + count_bad(d, 100, 300, 0, &first) + count_bad(d, 300, 600, 'B', &first) + count_bad(d, 600, 1000, 0, &first) + count_bad(d, 1000, 1050, 'C', &first);
    check("copy 1050 bytes with 2 pieces missing, blanking them", (e == 600) && (bad == 0), "returned %d want 600.  bad bytes=%d", e, bad);
    memset(d, 'x', sizeof(d)); e = tbx_tbuf_copy(&ts, 0, &td, 0, 1050, 0);
    bad = count_bad(d, 0, 100, 'A', &first) + count_bad(d, 100, 300, 'x', &first) + count_bad(d, 300, 600, 'B', &first) + count_bad(d, 600, 1000, 'x', &first) + count_bad(d, 1000, 1050, 'C', &first);
    check("   without blanking them", (e == 600) && (bad == 0), "returned %d want 600.  bad bytes=%d", e, bad);
    e = tbx_tbuf_copy(&td, 0, &ts, 0, 1050, 0);
    check("   copying into it", e == 600, "returned %d want 600", e);

    vb[0].iov_base = NULL; vb[0].iov_len = 4096*MI; vb[1].iov_base = NULL; vb[1].iov_len = 4096*MI;
    tbx_tbuf_vec(&ts, 4096*MI, 1, &vb[0]); tbx_tbuf_vec(&td, 4096*MI, 1, &vb[1]);
    e = tbx_tbuf_copy(&ts, 0, &td, 0, 4096*MI, 0);
    check("4G skipped", e > 0, "returned %d", e);
    RESULT();
}

//** --- tbx_tbuf_memset().  A range running past the buffer sets nothing and returns -1.  One starting past the end
//** wrapped the size_t math so it looked like it fit, and then it looped forever.  It also set all of the last piece it
//** got, even past what was asked for, which the pieces can hold since they can be bigger than the buffer's size.
static void tbuf_set()
{
    char a[200]; tbx_tbuf_t tb; tbx_iovec_t v[3]; int e;
    #define TS(what, call, want, spec) do { memset(a, 'Z', sizeof(a)); e = call; check(what, (e == (want)) && !seg_bad(a, sizeof(a), spec), "returned %d want %d", e, want); } while (0)

    signal(SIGALRM, hung); alarm(60);
    tbx_tbuf_single(&tb, 100, a);
    TS("the last 50 of 100 bytes", tbx_tbuf_memset(&tb, 50, 0, 50), 0, "50Z50z");
    TS("   20 at 90 runs past the end, nothing's set", tbx_tbuf_memset(&tb, 90, 0, 20), -1, "");
    TS("   10 at 150 starts past the end, nothing's set", tbx_tbuf_memset(&tb, 150, 0, 10), -1, "");
    TS("   0 at the end", tbx_tbuf_memset(&tb, 100, 0, 0), 0, "");
    TS("   0 past the end", tbx_tbuf_memset(&tb, 101, 0, 0), -1, "");

    v[0].iov_base = a; v[0].iov_len = 30; v[1].iov_base = a+30; v[1].iov_len = 30; v[2].iov_base = a+60; v[2].iov_len = 40;
    tbx_tbuf_vec(&tb, 100, 3, v);
    TS("60 at 20 of 3 pieces", tbx_tbuf_memset(&tb, 20, 0, 60), 0, "20Z60z");
    TS("   all of them", tbx_tbuf_memset(&tb, 0, 0, 100), 0, "100z");
    v[1].iov_base = NULL;
    TS("   the middle one has no memory", tbx_tbuf_memset(&tb, 0, 0, 100), 0, "30z30Z40z");

    v[0].iov_base = a; v[0].iov_len = 60; v[1].iov_base = a+60; v[1].iov_len = 90;
    tbx_tbuf_vec(&tb, 100, 2, v);
    TS("all 100 bytes of pieces that hold 150", tbx_tbuf_memset(&tb, 0, 0, 100), 0, "100z");
    alarm(0);
    RESULT();
    #undef TS
}

//** --- tbx_tbuf_next() on a buffer made with tbx_tbuf_vec(), at its edges.  What it hands back has to hold exactly what
//** it says, which is at most what was asked for and never past the buffer's size.  A request starting at a piece and
//** running past the end was told it got more than its pieces held, so a copy walked off the end of the piece list.  The
//** end was found with pos+nbytes, which wraps for a huge length.  Past the pieces, if they hold less than the size, it
//** handed back the last piece again or memory past its end, and tbx_tbuf_memset() said it worked.  With no pieces it
//** read the 1st anyway.  When the pieces hold more than the size it handed back all of them, which readv() and
//** writev() fill or send.  tbx_tbuf_copy() looped forever on a next_block routine that hands back nothing, and walked
//** off the end of pieces that hold less than the routine says.  Each piece is its own malloc() so ASAN stops a library
//** without the fix.
static int tn_zero(tbx_tbuf_t *tb, size_t pos, tbx_tbuf_var_t *tbv)   //** Hands back nothing, like dio_next_block() at its end
{
    tbv->priv.single.iov_base = tb->arg; tbv->priv.single.iov_len = 0; tbv->buffer = &(tbv->priv.single); tbv->n_iov = 1; tbv->nbytes = 0;
    return(TBUFFER_OK);
}
static int tn_none(tbx_tbuf_t *tb, size_t pos, tbx_tbuf_var_t *tbv)   //** Says it has bytes but no pieces
{
    tbv->buffer = NULL; tbv->n_iov = 0;
    return(TBUFFER_OK);
}
static int tn_short(tbx_tbuf_t *tb, size_t pos, tbx_tbuf_var_t *tbv)  //** Says it has all that was asked for in a piece of 4
{
    tbv->priv.single.iov_base = (char *)tb->arg + pos; tbv->priv.single.iov_len = 4; tbv->buffer = &(tbv->priv.single); tbv->n_iov = 1;
    return(TBUFFER_OK);
}
static void tbuf_next()
{
    char *p0 = malloc(50), *p1 = malloc(50), d[300], src[100]; tbx_iovec_t *v = malloc(3*sizeof(tbx_iovec_t)); tbx_tbuf_t tb, tb2; tbx_tbuf_var_t tv;
    int e, i; size_t held, pos; ex_off_t first;
    #define RF() do { memset(p0, 'A', 50); memset(p1, 'B', 50); memset(d, 'Z', sizeof(d)); } while (0)
    #define NX(what, tbp, at, ask, want_n, want_at) do { tbx_tbuf_var_init(&tv); tv.nbytes = (ask); e = tbx_tbuf_next(tbp, at, &tv); \
        for (held=0, i=0; (e == TBUFFER_OK) && (i<tv.n_iov); i++) held += tv.buffer[i].iov_len; \
        check(what, ((want_n) < 0) ? (e == TBUFFER_OUTOFSPACE) : ((e == TBUFFER_OK) && (tv.nbytes == (size_t)(want_n)) && (held == tv.nbytes) && (tv.buffer[0].iov_base == (void *)(want_at))), \
            "status=%d bytes=%zu the pieces hold %zu", e, (e == TBUFFER_OK) ? tv.nbytes : (size_t)0, held); } while (0)
    #define CP(what, call, ok) do { e = call; check(what, (e == 0) && (ok), "returned %d", e); } while (0)

    signal(SIGALRM, hung); alarm(60);
    memset(src, 'S', sizeof(src));

    v[0].iov_base = p0; v[0].iov_len = 50; v[1].iov_base = p1; v[1].iov_len = 50;
    tbx_tbuf_vec(&tb, 100, 2, v); tbx_tbuf_single(&tb2, sizeof(d), d);
    RF(); NX("80 bytes at 50 of 2 pieces of 50", &tb, 50, 80, 50, p1);
    NX("   150 at 0", &tb, 0, 150, 100, p0);
    NX("   a huge length at 50, like -5 as a size_t", &tb, 50, (size_t)-5, 50, p1);
    RF(); CP("   copy 80 from 50, which copies the 50 there", tbx_tbuf_copy(&tb, 50, &tb2, 0, 80, 1), !seg_bad(d, sizeof(d), "50B"));
    RF(); memset(d, 'C', sizeof(d)); CP("   copy 80 into it at 50", tbx_tbuf_copy(&tb2, 0, &tb, 50, 80, 1), !count_bad(p0, 0, 50, 'A', &first) && !count_bad(p1, 0, 50, 'C', &first));
    RF(); CP("   copy a huge length from 50", tbx_tbuf_copy(&tb, 50, &tb2, 0, (size_t)-5, 1), !seg_bad(d, sizeof(d), "50B"));

    v[0].iov_len = 10; v[1].iov_len = 0; v[2].iov_base = p1; v[2].iov_len = 10;
    tbx_tbuf_vec(&tb, 20, 3, v);
    NX("20 at 0 of pieces of 10, 0 and 10", &tb, 0, 20, 20, p0);
    RF(); CP("   copy them", tbx_tbuf_copy(&tb, 0, &tb2, 0, 20, 1), !seg_bad(d, sizeof(d), "10A10B"));

    v[0].iov_len = 50;
    tbx_tbuf_vec(&tb, 200, 1, v);
    NX("20 at 50 of a piece of 50 in 200 bytes, past the piece", &tb, 50, 20, -1, NULL);
    NX("   at 150", &tb, 150, 20, -1, NULL);
    NX("   30 at 30 gets the 20 the piece has", &tb, 30, 30, 20, p0+30);
    RF(); e = tbx_tbuf_memset(&tb, 50, 0, 20); check("   tbx_tbuf_memset() 20 at 50", (e == -1) && !count_bad(p0, 0, 50, 'A', &first), "returned %d", e);
    RF(); e = tbx_tbuf_memset(&tb, 150, 0, 20); check("   tbx_tbuf_memset() 20 at 150", (e == -1) && !count_bad(p0, 0, 50, 'A', &first), "returned %d", e);
    RF(); CP("   copy 60 from 20, which copies the 30 there", tbx_tbuf_copy(&tb, 20, &tb2, 0, 60, 1), !seg_bad(d, sizeof(d), "30A"));
    RF(); memset(d, 'C', sizeof(d)); CP("   copy 20 into it at 150", tbx_tbuf_copy(&tb2, 0, &tb, 150, 20, 1), !count_bad(p0, 0, 50, 'A', &first));

    v[1].iov_len = 50;
    tbx_tbuf_vec(&tb, 70, 2, v);
    NX("20 at 50 of 2 pieces of 50 in 70 bytes", &tb, 50, 20, 20, p1);
    NX("   70 at 0", &tb, 0, 70, 50, p0);
    RF(); tbx_tbuf_var_init(&tv);   //** Fill what it hands back like readv() does
    for (pos=0, held=0, e=TBUFFER_OK; e == TBUFFER_OK; ) {
        tv.nbytes = 1000; e = tbx_tbuf_next(&tb, pos, &tv);
        for (i=0; (e == TBUFFER_OK) && (i<tv.n_iov); i++) { memset(tv.buffer[i].iov_base, 'w', tv.buffer[i].iov_len); held += tv.buffer[i].iov_len; }
        if (e == TBUFFER_OK) pos += tv.nbytes;
        if (held > 1000) break;
    }
    check("   fill all it hands back", (held == 70) && (pos == 70) && !count_bad(p0, 0, 50, 'w', &first) && !count_bad(p1, 0, 20, 'w', &first) && !count_bad(p1, 20, 50, 'B', &first), "filled %zu want 70", held);

    v[2].iov_base = p1; v[2].iov_len = 50;   //** One tbv on 2 buffers.  The 2nd has fewer pieces than where the 1st left off
    tbx_tbuf_vec(&tb, 150, 3, v); tbx_tbuf_var_init(&tv); tv.nbytes = 10; tbx_tbuf_next(&tb, 120, &tv);
    tv.nbytes = 10; e = tbx_tbuf_next(&tb2, 150, &tv);
    check("a tbv used on a buffer with fewer pieces", (e == TBUFFER_OK) && (tv.n_iov == 1) && (tv.buffer[0].iov_base == (void *)(d+150)) && (tv.nbytes == 10), "status=%d", e);

    tbx_tbuf_fn(&tb, 100, src, tn_zero);
    RF(); CP("copy from a next_block routine that hands back nothing", tbx_tbuf_copy(&tb, 0, &tb2, 0, 50, 1), !seg_bad(d, sizeof(d), ""));
    tbx_tbuf_fn(&tb, 100, src, tn_none);
    RF(); CP("   one that hands back no pieces", tbx_tbuf_copy(&tb, 0, &tb2, 0, 50, 1), !seg_bad(d, sizeof(d), ""));
    tbx_tbuf_fn(&tb, 100, src, tn_short);
    RF(); CP("   one whose piece holds less than it says", tbx_tbuf_copy(&tb, 0, &tb2, 0, 10, 1), !seg_bad(d, sizeof(d), "10S"));

    tbx_tbuf_vec(&tb, 100, 0, NULL);
    NX("no pieces", &tb, 0, 10, -1, NULL);

    alarm(0);
    free(p0); free(p1); free(v);
    RESULT();
    #undef RF
    #undef NX
    #undef CP
}

//** --- When a small file's data moves to the segment the new exnode's stored right away.  The size was stored with it, as
//** 0, but the data attribute's left as it was until the close.  Which tier the file's in comes from the data attribute,
//** so the size has to match it.  Until the close, or if it never happens, the file looked like the old data with a size
//** of 0.  Now neither is touched until they're stored together.
static int attr_get(const char *key, ex_off_t *n)   //** Returns the attribute's length, -1 if it's missing, and its value as a number
{
    char *v = NULL, s[64]; int vs = -t.lc->max_attr, len;
    lio_getattr(t.lc, t.creds, t.path, NULL, (char *)key, (void **)&v, &vs);
    len = (v && (vs >= 0)) ? vs : -1;
    if (n) { *n = -1; if ((len > 0) && (len < (int)sizeof(s))) { memcpy(s, v, len); s[len] = 0; *n = strtoll(s, NULL, 10); } }
    if (v) lib_free(v);
    return(len);
}
static void tier_attrs()
{
    struct { const char *what; int how; ex_off_t size; char c; } c[] = {
        { "100 byte file, write at 2M", 0, 2*MI+10, 'A' }, { "100 byte file, truncate to 3M", 1, 3*MI, 'A' },
        { "100 byte file, unstored write, then a write at 2M", 2, 2*MI+10, 'C' } };
    lio_fd_t *fd; ex_off_t sz; int i, e, dl;

    for (i=0; i<3; i++) {
        fill('A', 100); fd = fopen_lio("r+");
        if (c[i].how == 2) wr(fd, 'C', 200, 0);   //** Only in memory.  What's stored is still the 100 bytes
        if (c[i].how == 1) {
            e = gop_sync_exec(lio_truncate_gop(fd, 3*MI));
        } else {
            e = (wr(fd, 'B', 10, 2*MI) == 10) ? OP_STATE_SUCCESS : OP_STATE_FAILURE;
        }
        check(c[i].what, OKST(e) && (fd->fh->data_size == -1), "status=%d data_size=" XOT " (-1 is the segment)", e, fd->fh->data_size);
        dl = attr_get("system.exnode.data", NULL); attr_get("system.exnode.size", &sz);
        check("   while it's open the size and data attrs still match", (sz == 100) && (dl == 100), "system.exnode.size=" XOT " system.exnode.data is %d bytes", sz, dl);
        CLOSE_OK("   close", fd);
        dl = attr_get("system.exnode.data", NULL); attr_get("system.exnode.size", &sz);
        check("   after the close the size is stored and the data attr's gone", (sz == c[i].size) && (dl <= 0), "system.exnode.size=" XOT " want " XOT " system.exnode.data is %d bytes", sz, c[i].size, dl);
        fd = fopen_lio("r");
        check_bytes("   the data", fd, 0, 100, c[i].c);
        fclose_lio(fd);
    }
    RESULT();
}

//** --- A negative truncate fails with EINVAL.  It returned success after clearing a byte in front of the buffer holding a
//** small file's data, and left the file empty.  An empty file has no buffer so it crashed.  Only files in the metadata are
//** used.  On a library without the fix a file in the segment would send a negative truncate to the depots.
static void neg_trunc()
{
    lio_fd_t *fd; gop_op_status_t st;

    fill('A', 100); fd = fopen_lio("r+");
    st = gop_sync_exec_status(lio_truncate_gop(fd, -1));
    check("truncate a 100 byte file to -1 is EINVAL", !OKST(st.op_status) && (st.error_code == -EINVAL), "status=%d error=%d", st.op_status, st.error_code);
    check("   size", lio_size(fd) == 100, "size=" XOT, lio_size(fd));
    CLOSE_OK("   close", fd);
    fd = fopen_lio("r"); check("   size after the close", lio_size(fd) == 100, "size=" XOT, lio_size(fd)); check_bytes("   the data", fd, 0, 100, 'A'); fclose_lio(fd);

    fd = fopen_lio("w+");
    st = gop_sync_exec_status(lio_truncate_gop(fd, -1));
    check("truncate an empty file to -1 is EINVAL", !OKST(st.op_status) && (st.error_code == -EINVAL), "status=%d error=%d", st.op_status, st.error_code);
    check("   size", lio_size(fd) == 0, "size=" XOT, lio_size(fd));
    CLOSE_OK("   close", fd);
    RESULT();
}

//** --- A write of 0 bytes does nothing and returns 0, like write().  A small file kept in the metadata grew to the write's
//** offset, and one in the segment failed with EIO since the segment won't do a 0 byte write.
static void zero_write()
{
    struct { const char *what; ex_off_t size; } c[] = { { "100 byte file in the metadata", 100 }, { "2M file in the segment", 2*MI } };
    lio_fd_t *fd; char b[16]; tbx_iovec_t v[1]; ex_tbx_iovec_t ex; tbx_tbuf_t tb; gop_op_status_t st; ex_off_t want, sz; int i, n;

    memset(b, 'B', sizeof(b));
    for (i=0; i<2; i++) {
        want = c[i].size;
        printf("  %s\n", c[i].what);
        fill('A', want); fd = fopen_lio("r+");
        n = lio_write(fd, b, 0, want + 500, NULL); check("   lio_write() of 0 bytes past the end returns 0", n == 0, "returned %d", n);
        n = lio_write(fd, b, 0, -1, NULL); check("   at the current position", n == 0, "returned %d", n);
        v[0].iov_base = b; v[0].iov_len = 0; n = lio_writev(fd, v, 1, 0, want + 1000, NULL); check("   lio_writev()", n == 0, "returned %d", n);
        ex.offset = want + 2000; ex.len = 0; tbx_tbuf_single(&tb, 0, b);
        st = gop_sync_exec_status(lio_write_ex_gop(fd, 1, &ex, &tb, 0, NULL)); check("   lio_write_ex()", OKST(st.op_status) && (st.error_code == 0), "status=%d returned=%d", st.op_status, st.error_code);
        check("   size", lio_size(fd) == want, "size=" XOT " want " XOT, lio_size(fd), want);
        CLOSE_OK("   close", fd);
        attr_get("system.exnode.size", &sz); check("   stored size", sz == want, "system.exnode.size=" XOT " want " XOT, sz, want);
        fd = fopen_lio("r"); check_bytes("   the data", fd, 0, want, 'A'); fclose_lio(fd);
    }
    fill('A', 100); fd = fopen_lio("r"); n = lio_write(fd, b, 0, 0, NULL);
    check("0 bytes to a read only handle still fails", n < 0, "returned %d", n); fclose_lio(fd);
    RESULT();
}

//** --- Opening a file that isn't there only makes it with LIO_CREATE_MODE, like open() without O_CREAT.  Writing was
//** enough.  And for O_RDONLY lio_open_flags() kept just LIO_READ_MODE, dropping O_EXCL, O_TRUNC and O_APPEND.
static int open_st(const char *p, int flags, lio_fd_t **fd)   //** Returns 0 or the open's error
{
    gop_op_status_t st;
    *fd = NULL;
    st = gop_sync_exec_status(lio_open_gop(t.lc, t.creds, (char *)p, flags, NULL, fd, 60));
    return((*fd) ? 0 : st.error_code);
}
static void open_flags()
{
    struct { const char *what; int flags, err; } c[] = {
        { "LIO_READ_MODE", LIO_READ_MODE|LIO_FILE_MODE, -ENOENT },
        { "LIO_WRITE_MODE", LIO_WRITE_MODE|LIO_FILE_MODE, -ENOENT },
        { "LIO_RW_MODE", LIO_RW_MODE|LIO_FILE_MODE, -ENOENT },
        { "LIO_WRITE_MODE|LIO_EXCL_MODE", LIO_WRITE_MODE|LIO_EXCL_MODE|LIO_FILE_MODE, -ENOENT },
        { "lio_fopen_flags(r+)", lio_fopen_flags("r+"), -ENOENT },
        { "lio_open_flags(O_WRONLY)", lio_open_flags(O_WRONLY, 0), -ENOENT },
        { "lio_open_flags(O_RDWR|O_TRUNC)", lio_open_flags(O_RDWR|O_TRUNC, 0), -ENOENT },
        { "lio_fopen_flags(w)", lio_fopen_flags("w"), 0 },
        { "lio_fopen_flags(a)", lio_fopen_flags("a"), 0 },
        { "LIO_READ_MODE|LIO_CREATE_MODE", LIO_READ_MODE|LIO_CREATE_MODE|LIO_FILE_MODE, 0 },
        { "lio_open_flags(O_RDONLY|O_CREAT|O_EXCL)", lio_open_flags(O_RDONLY|O_CREAT|O_EXCL, 0644), 0 } };
    char p[1024]; lio_fd_t *fd; int i, e, ftype, f;

    snprintf(p, sizeof(p), "%s.nofile", t.path);
    printf("  opening a file that isn't there\n");
    for (i=0; i<(int)(sizeof(c)/sizeof(c[0])); i++) {
        gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0));
        e = open_st(p, c[i].flags, &fd);
        ftype = lio_exists(t.lc, t.creds, p);
        if (c[i].err) {
            check(c[i].what, (fd == NULL) && (e == c[i].err) && (ftype == 0), "error=%d want %d, made=%s", e, c[i].err, ftype ? "yes" : "no");
        } else {
            check(c[i].what, (fd != NULL) && (ftype != 0), "error=%d made=%s", e, ftype ? "yes" : "no");
        }
        if (fd) fclose_lio(fd);
    }
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0));

    printf("  lio_open_flags() with O_RDONLY\n");
    f = lio_open_flags(O_RDONLY|O_CREAT|O_EXCL, 0644);
    check("O_RDONLY|O_CREAT|O_EXCL keeps EXCL and CREATE", (f & LIO_EXCL_MODE) && (f & LIO_CREATE_MODE) && (f & LIO_READ_MODE) && !(f & LIO_WRITE_MODE), "flags=%d", f);
    f = lio_open_flags(O_RDONLY|O_TRUNC, 0); check("O_RDONLY|O_TRUNC keeps TRUNC", (f & LIO_TRUNCATE_MODE) && (f & LIO_READ_MODE), "flags=%d", f);
    f = lio_open_flags(O_RDONLY|O_APPEND, 0); check("O_RDONLY|O_APPEND keeps APPEND", (f & LIO_APPEND_MODE) && (f & LIO_READ_MODE), "flags=%d", f);
    fill('A', 100);
    e = open_st(t.path, lio_open_flags(O_RDONLY|O_CREAT|O_EXCL, 0644), &fd);
    check("O_RDONLY|O_CREAT|O_EXCL on a file that's there is EEXIST", (fd == NULL) && (e == -EEXIST), "error=%d", e);
    if (fd) fclose_lio(fd);

    //** O_RDONLY|O_CREAT opened it as a writer.  With the internal locks that's a write lock, held until the close, so
    //** another reader waited for it.  The 2nd open only waits 5s
    printf("  O_RDONLY|O_CREAT on a file that's there\n");
    e = open_st(t.path, lio_open_flags(O_RDONLY|O_CREAT, 0644), &fd);
    check("opens it read only", fd && (fd->rw_mode == LIO_READ_MODE) && (fd->fh->ref_write == 0), "error=%d rw_mode=%d writers=%d", e, fd ? fd->rw_mode : -1, fd ? fd->fh->ref_write : -1);
    if (fd) fclose_lio(fd);
    {
        lio_fd_t *fd2 = NULL; apr_time_t start; double dt;
        fd = NULL; gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_open_flags(O_RDONLY|O_CREAT, 0644)|LIO_ILOCK_MODE, NULL, &fd, 10));
        start = apr_time_now();
        gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, LIO_READ_MODE|LIO_ILOCK_MODE, NULL, &fd2, 5));
        dt = (double)(apr_time_now() - start) / APR_USEC_PER_SEC;
        check("   with the internal locks another reader opens it while it's open", fd && fd2 && (dt < 4), "1st=%d 2nd=%d after %.1fs", fd ? 1 : 0, fd2 ? 1 : 0, dt);
        if (fd2) fclose_lio(fd2);
        if (fd) fclose_lio(fd);
    }
    rm_file();
    RESULT();
}

//** --- A FIFO's reader and writer opened by 2 threads in this process.  Opening a FIFO for reading waits for a writer, and
//** it waited holding the open/close lock for the FIFO's inode.  The writer's open needed the same lock so neither finished,
//** and other files' opens and closes that used that lock waited too.  The harness also runs this with 1 lock so every file
//** shares it.  The 2nd pass removes the local end first so both opens make it.
static lio_fd_t *ft_rfd = NULL;
static void *ft_reader(void *arg) { gop_sync_exec(lio_open_gop(t.lc, t.creds, (char *)arg, LIO_READ_MODE, NULL, &ft_rfd, 60)); return(NULL); }
static void fifo_thread()
{
    char p[1024], sf[4200], b[8]; lio_fd_t *fd, *wfd, *ofd; pthread_t th; int i, k, n, m;
    snprintf(p, sizeof(p), "%s.fifo", t.path);
    printf("  open/close locks: %d\n", t.lc->open_close_lock_size);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0));
    fd = fopen_lio("w"); fclose_lio(fd);  //** The other file
    fd = open_at(p, LIO_RW_MODE|LIO_CREATE_MODE|LIO_FIFO_MODE);
    snprintf(sf, sizeof(sf), "%s" XIDT, t.lc->special_file_prefix, fd->fh->ino);
    fclose_lio(fd);

    signal(SIGALRM, hung); alarm(90);
    for (i=0; i<2; i++) {
        if (i == 1) unlink(sf);
        ft_rfd = wfd = ofd = NULL;
        pthread_create(&th, NULL, ft_reader, p);
        usleep(500000);  //** So the reader's waiting for a writer
        gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, LIO_READ_MODE, NULL, &ofd, 60));
        check(i ? "   another file opens while it waits" : "another file opens while the reader waits", ofd != NULL, "opened=%d", ofd ? 1 : 0);
        if (ofd) fclose_lio(ofd);
        gop_sync_exec(lio_open_gop(t.lc, t.creds, p, LIO_WRITE_MODE, NULL, &wfd, 60));
        if (wfd == NULL) { k = open(sf, O_WRONLY|O_NONBLOCK); if (k != -1) close(k); }  //** Let the reader go
        pthread_join(th, NULL);
        n = m = -1; memset(b, 0, sizeof(b));
        if (wfd && ft_rfd) { n = lio_write(wfd, "hello", 5, -1, NULL); m = lio_read(ft_rfd, b, 5, -1, NULL); }
        check(i ? "   again without the local end, both make it" : "   then the writer opens and the data gets through", wfd && ft_rfd && (n == 5) && (m == 5) && (memcmp(b, "hello", 5) == 0),
            "writer=%d reader=%d write=%d read=%d got=%.5s", wfd ? 1 : 0, ft_rfd ? 1 : 0, n, m, b);
        if (wfd) fclose_lio(wfd);
        if (ft_rfd) fclose_lio(ft_rfd);
    }
    alarm(0);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0)); unlink(sf); rm_file();
    check("   removed", lio_exists(t.lc, t.creds, p) == 0, "type=%d", lio_exists(t.lc, t.creds, p));
    RESULT();
}

//** --- lio_flock_abort_gop() before the lock starts, while it waits, and after it's done.  After it was done the abort
//** used the OS lock's gop, which had been freed.  Before it started the abort was lost, so the lock was still tried.
static void flock_abort()
{
    lio_fd_t *fd1, *fd2; gop_op_generic_t *g; gop_op_status_t s, a; apr_time_t start; double dt;
    fd1 = fopen_lio("w"); fd2 = fopen_lio("r+");
    signal(SIGALRM, hung); alarm(90);

    g = lio_flock_gop(fd2, OS_MODE_WRITE_BLOCKING, NULL, 30);  //** It's not locked so the lock works if it's tried
    a = gop_sync_exec_status(lio_flock_abort_gop(fd2, g));
    gop_waitall(g); s = gop_get_status(g); gop_free(g, OP_DESTROY);
    check("abort before the lock starts", OKST(a.op_status) && !OKST(s.op_status), "abort=%d lock=%d", a.op_status, s.op_status);

    g = lio_flock_gop(fd1, OS_MODE_WRITE_BLOCKING, NULL, 30);
    gop_waitall(g); s = gop_get_status(g);
    a = gop_sync_exec_status(lio_flock_abort_gop(fd1, g));
    gop_free(g, OP_DESTROY);
    check("lock it", OKST(s.op_status), "lock=%d", s.op_status);
    check("abort after it's locked fails, there's nothing to abort", !OKST(a.op_status), "abort=%d", a.op_status);

    g = lio_flock_gop(fd2, OS_MODE_WRITE_BLOCKING, NULL, 30);
    gop_start_execution(g); sleep(2);
    start = apr_time_now();
    a = gop_sync_exec_status(lio_flock_abort_gop(fd2, g));
    gop_waitall(g); s = gop_get_status(g); gop_free(g, OP_DESTROY);
    dt = (double)(apr_time_now() - start) / APR_USEC_PER_SEC;
    check("abort another handle's lock while it waits", OKST(a.op_status) && !OKST(s.op_status) && (dt < 10), "abort=%d lock=%d returned %.1fs after the abort, the timeout's 30s", a.op_status, s.op_status, dt);

    gop_sync_exec(lio_flock_gop(fd1, OS_MODE_UNLOCK, NULL, 30));
    s = gop_sync_exec_status(lio_flock_gop(fd2, OS_MODE_WRITE_BLOCKING, NULL, 30));
    check("   it gets the lock after the 1st unlocks", OKST(s.op_status), "lock=%d", s.op_status);
    gop_sync_exec(lio_flock_gop(fd2, OS_MODE_UNLOCK, NULL, 30));
    alarm(0);
    fclose_lio(fd2); fclose_lio(fd1); rm_file();
    RESULT();
}

//** --- O_NONBLOCK on a FIFO.  lio_open_flags() dropped it so a FIFO opened for reading waited for a writer, and one opened
//** for writing with no reader waited instead of failing with ENXIO.  lio_nonblock_enable() turns it on and off for an
//** open FIFO, like fcntl(F_SETFL).  On a library without the fix the 1st open waits until the alarm.
static void fifo_nonblock()
{
    char p[1024], sf[4200], b[8]; lio_fd_t *fd, *rfd, *wfd; int e, n, m;
    snprintf(p, sizeof(p), "%s.fifo", t.path);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0));
    fd = open_at(p, LIO_RW_MODE|LIO_CREATE_MODE|LIO_FIFO_MODE);
    snprintf(sf, sizeof(sf), "%s" XIDT, t.lc->special_file_prefix, fd->fh->ino);
    fclose_lio(fd);
    check("lio_open_flags(O_RDONLY|O_NONBLOCK) keeps it", lio_open_flags(O_RDONLY|O_NONBLOCK, 0) & LIO_NONBLOCK_MODE, "flags=%d", lio_open_flags(O_RDONLY|O_NONBLOCK, 0));

    signal(SIGALRM, hung); alarm(60);
    e = open_st(p, LIO_WRITE_MODE|LIO_NONBLOCK_MODE, &wfd);
    check("open for writing with no reader is ENXIO", (wfd == NULL) && (e == -ENXIO), "error=%d want %d", e, -ENXIO);
    if (wfd) fclose_lio(wfd);

    e = open_st(p, LIO_READ_MODE|LIO_NONBLOCK_MODE, &rfd);
    check("open for reading doesn't wait for a writer", rfd != NULL, "error=%d", e);
    e = open_st(p, LIO_WRITE_MODE|LIO_NONBLOCK_MODE, &wfd);
    check("   then one for writing opens", wfd != NULL, "error=%d", e);
    if (rfd && wfd) {
        n = lio_read(rfd, b, 5, -1, NULL);
        check("   reading it empty is EAGAIN", n == -EAGAIN, "returned %d want %d", n, -EAGAIN);
        n = lio_write(wfd, "hello", 5, -1, NULL); memset(b, 0, sizeof(b)); m = lio_read(rfd, b, 5, -1, NULL);
        check("   the data gets through", (n == 5) && (m == 5) && (memcmp(b, "hello", 5) == 0), "write=%d read=%d got=%.5s", n, m, b);
        e = lio_nonblock_enable(rfd, 0);
        n = lio_write(wfd, "again", 5, -1, NULL); memset(b, 0, sizeof(b)); m = lio_read(rfd, b, 5, -1, NULL);
        check("lio_nonblock_enable() off then a read", (e == 0) && !(rfd->mode & LIO_NONBLOCK_MODE) && (n == 5) && (m == 5) && (memcmp(b, "again", 5) == 0), "returned %d write=%d read=%d got=%.5s", e, n, m, b);
        e = lio_nonblock_enable(rfd, 1); n = lio_read(rfd, b, 5, -1, NULL);
        check("   back on, reading it empty is EAGAIN", (e == 0) && (rfd->mode & LIO_NONBLOCK_MODE) && (n == -EAGAIN), "returned %d read=%d", e, n);
    }
    if (wfd) CLOSE_OK("   close the writer", wfd);
    if (rfd) CLOSE_OK("   close the reader", rfd);

    e = open_st(p, LIO_RW_MODE, &fd);  //** O_RDWR doesn't wait.  On a regular file the flag does nothing
    check("lio_nonblock_enable() on a FIFO opened without it", fd && (lio_nonblock_enable(fd, 1) == 0) && (lio_read(fd, b, 5, -1, NULL) == -EAGAIN), "error=%d", e);
    if (fd) fclose_lio(fd);
    alarm(0);
    fill('A', 100); fd = fopen_lio("r");
    e = lio_nonblock_enable(fd, 1); n = lio_read(fd, b, 5, 0, NULL);
    check("   and on a regular file", (e == 0) && (n == 5), "returned %d read=%d", e, n);
    fclose_lio(fd); rm_file();

    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0)); unlink(sf);
    check("   removed", lio_exists(t.lc, t.creds, p) == 0, "type=%d", lio_exists(t.lc, t.creds, p));
    RESULT();
}

//** --- Renaming or removing a FIFO through lio_fs while its reader waits for a writer in the same process.  lio_fs_open()
//** held the path until the open returned, and a FIFO's reader only returns once a writer opens.  The rename or remove
//** waited for the path and new opens of it waited for them, so the writer never opened.  On a library without the fix
//** the rename waits until the alarm.
static lio_fs_t *ff_fs; static lio_fd_t *ff_rfd;
static void *ff_reader(void *arg) { ff_rfd = lio_fs_open(ff_fs, NULL, (char *)arg, LIO_READ_MODE); return(NULL); }
static void fifo_fs()
{
    char p[1024], p2[1024], sf[4200], b[8]; lio_fd_t *fd, *wfd; pthread_t th; int e, k, n, m;
    snprintf(p, sizeof(p), "%s.fifo", t.path); snprintf(p2, sizeof(p2), "%s.fifo2", t.path);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0)); gop_sync_exec(lio_remove_gop(t.lc, t.creds, p2, NULL, 0));
    fd = open_at(p, LIO_RW_MODE|LIO_CREATE_MODE|LIO_FIFO_MODE);
    snprintf(sf, sizeof(sf), "%s" XIDT, t.lc->special_file_prefix, fd->fh->ino);
    fclose_lio(fd);
    ff_fs = lio_fs_create(t.lc->ifd, "lfs", t.lc, getuid(), getgid());
    signal(SIGALRM, hung); alarm(90);

    ff_rfd = NULL; pthread_create(&th, NULL, ff_reader, p);
    usleep(500000);  //** So the reader's waiting for a writer
    e = lio_fs_rename(ff_fs, NULL, p, p2);
    check("rename it while the reader waits", e == 0, "returned %d", e);
    wfd = lio_fs_open(ff_fs, NULL, p2, LIO_WRITE_MODE);
    if (wfd == NULL) { k = open(sf, O_WRONLY|O_NONBLOCK); if (k != -1) close(k); }  //** Let the reader go
    pthread_join(th, NULL);
    n = m = -1; memset(b, 0, sizeof(b));
    if (wfd && ff_rfd) { n = lio_fs_write(ff_fs, wfd, "hello", 5); m = lio_fs_read(ff_fs, ff_rfd, b, 5); }
    check("   the writer opens the new name and the data gets through", wfd && ff_rfd && (n == 5) && (m == 5) && (memcmp(b, "hello", 5) == 0),
        "writer=%d reader=%d write=%d read=%d got=%.5s", wfd ? 1 : 0, ff_rfd ? 1 : 0, n, m, b);
    if (wfd) lio_fs_close(ff_fs, wfd);
    if (ff_rfd) lio_fs_close(ff_fs, ff_rfd);

    //** Like unlink() it's removed when the reader closes.  The reader's let go through the local end
    ff_rfd = NULL; pthread_create(&th, NULL, ff_reader, p2);
    usleep(500000);
    e = lio_fs_object_remove(ff_fs, NULL, p2, OS_OBJECT_FILE_FLAG);
    check("remove it while the reader waits", e == 0, "returned %d", e);
    for (n=0; ((k = open(sf, O_WRONLY|O_NONBLOCK)) == -1) && (n < 50); n++) usleep(100000);  //** ENXIO until the reader's waiting
    pthread_join(th, NULL);
    check("   the reader opens", ff_rfd != NULL, "reader=%d local end=%d", ff_rfd ? 1 : 0, k);
    if (k != -1) close(k);
    if (ff_rfd) lio_fs_close(ff_fs, ff_rfd);
    check("   it's gone once the reader closes", lio_exists(t.lc, t.creds, p2) == 0, "type=%d", lio_exists(t.lc, t.creds, p2));
    alarm(0);

    lio_fs_destroy(ff_fs);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0)); gop_sync_exec(lio_remove_gop(t.lc, t.creds, p2, NULL, 0)); unlink(sf);
    check("   removed", (lio_exists(t.lc, t.creds, p) == 0) && (lio_exists(t.lc, t.creds, p2) == 0), "types=%d %d", lio_exists(t.lc, t.creds, p), lio_exists(t.lc, t.creds, p2));
    RESULT();
}

//** --- A FIFO has no position, so through lio_fs a read or write with an offset, and a seek, fail with ESPIPE like a
//** pipe.  They used to ignore the offset.  Without one they work.  The native lio_read(), lio_write() and lio_seek()
//** still ignore it, see fifopos.  There's data in it so a read that gets through doesn't wait.
static void fifo_espipe()
{
    char p[1024], sf[4200], b[8]; lio_fs_t *fs; lio_fd_t *fd; struct iovec v; ssize_t n, m, k; off_t o, o2;
    snprintf(p, sizeof(p), "%s.fifo", t.path);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0));
    fd = open_at(p, LIO_RW_MODE|LIO_CREATE_MODE|LIO_FIFO_MODE);
    snprintf(sf, sizeof(sf), "%s" XIDT, t.lc->special_file_prefix, fd->fh->ino);
    fclose_lio(fd);
    fs = lio_fs_create(t.lc->ifd, "lfs", t.lc, getuid(), getgid());
    signal(SIGALRM, hung); alarm(60);
    fd = lio_fs_open(fs, NULL, p, LIO_RW_MODE);   //** O_RDWR doesn't wait for the other end
    check("open it", fd != NULL, "errno=%d", errno);
    if (fd) {
        n = lio_fs_write(fs, fd, "hello", 5); m = lio_fs_pread(fs, fd, b, 5, 0);
        check("lio_fs_pread() is ESPIPE", (n == 5) && (m == -ESPIPE), "write=%zd pread=%zd", n, m);
        m = lio_fs_pwrite(fs, fd, "XXXXX", 5, 0);
        check("lio_fs_pwrite() is ESPIPE", m == -ESPIPE, "returned %zd", m);
        v.iov_base = b; v.iov_len = 5; m = lio_fs_readv(fs, fd, &v, 1, 0);
        v.iov_base = "XXXXX"; k = lio_fs_writev(fs, fd, &v, 1, 0);
        check("lio_fs_readv() and lio_fs_writev() with an offset are ESPIPE", (m == -ESPIPE) && (k == -ESPIPE), "readv=%zd writev=%zd", m, k);
        o = lio_fs_seek(fs, fd, 0, SEEK_SET); o2 = lio_fs_seek(fs, fd, 0, SEEK_CUR);
        check("lio_fs_seek() is ESPIPE", (o == -ESPIPE) && (o2 == -ESPIPE), "SEEK_SET=%ld SEEK_CUR=%ld", (long)o, (long)o2);
        memset(b, 0, sizeof(b)); m = lio_fs_read(fs, fd, b, 5);
        check("   lio_fs_read() gets the data", (m == 5) && !memcmp(b, "hello", 5), "read=%zd got=%.5s", m, b);
        v.iov_base = "again"; k = lio_fs_writev(fs, fd, &v, 1, -1); memset(b, 0, sizeof(b)); v.iov_base = b; m = lio_fs_readv(fs, fd, &v, 1, -1);
        check("   lio_fs_writev() and lio_fs_readv() without one work", (k == 5) && (m == 5) && !memcmp(b, "again", 5), "writev=%zd readv=%zd got=%.5s", k, m, b);
        lio_fs_close(fs, fd);
    }
    alarm(0);
    lio_fs_destroy(fs);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0)); unlink(sf);
    check("   removed", lio_exists(t.lc, t.creds, p) == 0, "type=%d", lio_exists(t.lc, t.creds, p));
    RESULT();
}

//** --- O_CREAT on a file that's there.  lio_fs_open() only checked that a file could be made in the directory, so adding
//** O_CREAT opened a file the ACLs kept us from reading or writing.  Now if it's there its own access is checked, like
//** open().  The open's told which it is so a file someone else makes or removes in between can't slip through, which
//** the race at the end tries.  An lio_fs with a path ACL is made for this.  Our uid can read and write PATH.acl, but
//** PATH.acl/ro and PATH.acl/race are read only and we can't touch PATH.acl/none.  We can only read PATH.aclr.  Another
//** uid can write PATH.acl/race, for the race.  The rules and the lfs section using them are files in HT_WORK, merged
//** into the config.
//** Broken links are opened here too.  lio_fs_open() adds O_EXCL, which fails on a link, so it follows the link itself.
//** It's where the link points that's checked, so a link into PATH.aclr can't make a file there and one from there into
//** PATH.acl can.  brokenlink does them without path ACLs.  Links to files and directories we can't write are
//** opened, changed and removed through.  It was the link's own path ACL that was checked, so a link in PATH.acl let
//** us write PATH.acl/ro.  Now it's where it leads, but lstat() and readlink() on the link still check the link.
//** Those each use a new lio_fs so each starts with nothing cached.  The path ACL's cached answer is checked by doing
//** several opens with one lio_fs.  It kept what everyone else could do after a denial, so a read after a denied write
//** was EACCES.  And when that wasn't enough it allowed the open anyway if the path was the path ACL's own prefix, so
//** the 2nd O_RDWR on PATH.acl/ro opened it.  PATH.acl/mixd has our uid read only and our gid read and write, so it
//** was also wrong when what's kept was only what allowed the check before.  The cached answer's kept by uid, and it
//** kept the gid of the 1st check.  So another of our processes with a different gid, like one run with sg, got that
//** gid's answer.  PATH.acl/gidf can be written by a gid we're not in, and it's opened with each gid in both orders.
#include <tbx/iniparse.h>
static volatile int oa_stop; static lio_fs_t *oa_fs, *oa_fs0; static lio_os_authz_local_t *oa_ug; static char oa_race[1200];
static void *oa_remaker(void *arg)  //** As the other uid, keeps removing PATH.acl/race and making it again with data in it
{
    lio_fd_t *f; unsigned int s = getpid();
    while (!oa_stop) {
        lio_fs_object_remove(oa_fs, oa_ug, oa_race, OS_OBJECT_FILE_FLAG);
        f = lio_fs_open(oa_fs, oa_ug, oa_race, LIO_WRITE_MODE|LIO_CREATE_MODE|LIO_EXCL_MODE);
        if (f) { lio_fs_write(oa_fs, f, "theirs", 6); lio_fs_close(oa_fs, f); }
        usleep(rand_r(&s) % 3000);
    }
    return(NULL);
}
static void oa_mkfile(const char *p, const char *data)
{
    lio_fd_t *f = lio_fs_open(oa_fs0, NULL, p, LIO_WRITE_MODE|LIO_CREATE_MODE);
    if (!f) { printf("  making %s failed errno=%d\n", p, errno); nfail++; return; }
    lio_fs_write(oa_fs0, f, data, strlen(data)); lio_fs_close(oa_fs0, f);
}
static lio_fd_t *oa_open(lio_fs_t *fs, const char *p, int flags, int *err)  //** err gets the errno or 0
{
    lio_fd_t *f; errno = 0; f = lio_fs_open(fs, NULL, p, flags); *err = (f) ? 0 : errno; return(f);
}
static lio_fs_t *oa_new() { return(lio_fs_create(t.lc->ifd, "rt_openacl_lfs", t.lc, getuid(), getgid())); }  //** An lio_fs with the path ACLs
static void oa_get(const char *p, char *b, int n)  //** Puts what's in the file in b
{
    lio_fd_t *f = lio_fs_open(oa_fs0, NULL, p, LIO_READ_MODE);
    memset(b, 0, n);
    if (f) { lio_fs_read(oa_fs0, f, b, n-1); lio_fs_close(oa_fs0, f); }
}
static void open_acl()
{
    char d[1100], e[1100], p[1200], acl[4200], ini[4200], b[16]; FILE *fp; lio_fs_t *fs; lio_fd_t *f; pthread_t th;
    tbx_inip_hint_t *h; int i, err, uid = getuid(), viol, made, denied, spurious, other, last_other; apr_time_t end;
    const char *dfiles[] = { "ro", "none", "race", "new", "bl", "blt", "blx", "bln", "ble", "bldt", "lro", "lnone", "ldir", "mixd/f", "gidf" }, *efiles[] = { "f", "new", "bld", "blet" };

    snprintf(d, sizeof(d), "%s.acl", t.path); snprintf(e, sizeof(e), "%s.aclr", t.path); snprintf(oa_race, sizeof(oa_race), "%s/race", d);
    snprintf(acl, sizeof(acl), "%s/openacl_%d.acl", ht_env("HT_WORK", "."), getpid()); snprintf(ini, sizeof(ini), "%s/openacl_%d.ini", ht_env("HT_WORK", "."), getpid());
    fp = fopen(acl, "w");   //** Every rule needs an account.  It's one nobody has since we're checked by uid
    fprintf(fp, "[path_acl_default]\nother = rw\naccount = rt_openacl_nobody\n\n");
    fprintf(fp, "[path_acl]\nprefix = %s\naccount = rt_openacl_nobody\nuid(rw) = %d\nuid(rw) = %d\n\n", d, uid, uid+200000);
    fprintf(fp, "[path_acl]\nprefix = %s/ro\naccount = rt_openacl_nobody\nuid(r) = %d\n\n", d, uid);
    fprintf(fp, "[path_acl]\nprefix = %s/none\naccount = rt_openacl_nobody\nuid(r) = %d\n\n", d, uid+100000);
    fprintf(fp, "[path_acl]\nprefix = %s/race\naccount = rt_openacl_nobody\nuid(r) = %d\nuid(rw) = %d\n\n", d, uid, uid+200000);
    fprintf(fp, "[path_acl]\nprefix = %s/mixd\naccount = rt_openacl_nobody\nuid(r) = %d\ngid(rw) = %d\n\n", d, uid, (int)getgid());
    fprintf(fp, "[path_acl]\nprefix = %s/gidf\naccount = rt_openacl_nobody\nuid(r) = %d\ngid(rw) = %d\n\n", d, uid, (int)getgid() + 300000);
    fprintf(fp, "[path_acl]\nprefix = %s\naccount = rt_openacl_nobody\nuid(r) = %d\n", e, uid);
    fclose(fp);
    fp = fopen(ini, "w"); fprintf(fp, "[rt_openacl_lfs]\nauthz = rt_openacl_az\n\n[rt_openacl_az]\ntype = path_acl\nfile = %s\ncheck_interval = 600\n", acl); fclose(fp);
    h = tbx_inip_hint_new(TBX_INIP_HINT_MERGE, ini, 0, NULL, 0, NULL); tbx_inip_hint_apply(t.lc->ifd, h); tbx_inip_hint_destroy(h);

    //** Make what's used with an lio_fs that doesn't check anything.  It's only used while the other has nothing open,
    //** since a 2nd lio_fs removing a file the 1st has open loads a 2nd copy of it, which the cache can't handle
    oa_fs0 = lio_fs_create(t.lc->ifd, "lfs", t.lc, getuid(), getgid());
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, d, NULL, 0)); gop_sync_exec(lio_remove_gop(t.lc, t.creds, e, NULL, 0));
    lio_fs_mkdir(oa_fs0, NULL, d, 0700); lio_fs_mkdir(oa_fs0, NULL, e, 0700);
    snprintf(p, sizeof(p), "%s/ro", d); oa_mkfile(p, "ro data");
    snprintf(p, sizeof(p), "%s/none", d); oa_mkfile(p, "none data");
    snprintf(p, sizeof(p), "%s/f", e); oa_mkfile(p, "e data");
    snprintf(p, sizeof(p), "%s/sub", e); lio_fs_mkdir(oa_fs0, NULL, p, 0700);
    snprintf(p, sizeof(p), "%s/mixd", d); lio_fs_mkdir(oa_fs0, NULL, p, 0700);
    snprintf(p, sizeof(p), "%s/mixd/f", d); oa_mkfile(p, "mix data");
    snprintf(p, sizeof(p), "%s/gidf", d); oa_mkfile(p, "gid data");

    fs = oa_fs = lio_fs_create(t.lc->ifd, "rt_openacl_lfs", t.lc, getuid(), getgid());

    snprintf(p, sizeof(p), "%s/ro", d);
    f = oa_open(fs, p, LIO_RW_MODE|LIO_CREATE_MODE, &err);
    check("O_RDWR|O_CREAT on a file we can only read is EACCES", (f == NULL) && (err == EACCES), "opened=%d errno=%d", f ? 1 : 0, err);
    if (f) lio_fs_close(fs, f);
    f = oa_open(fs, p, LIO_READ_MODE|LIO_CREATE_MODE, &err); memset(b, 0, sizeof(b));
    check("   O_RDONLY|O_CREAT opens it", f && (lio_fs_read(fs, f, b, 7) == 7) && !strcmp(b, "ro data"), "opened=%d errno=%d got=%s", f ? 1 : 0, err, b);
    if (f) lio_fs_close(fs, f);
    snprintf(p, sizeof(p), "%s/none", d);
    f = oa_open(fs, p, LIO_READ_MODE|LIO_CREATE_MODE, &err);
    check("O_RDONLY|O_CREAT on a file we can't read is EACCES", (f == NULL) && (err == EACCES), "opened=%d errno=%d", f ? 1 : 0, err);
    if (f) lio_fs_close(fs, f);

    snprintf(p, sizeof(p), "%s/f", e);
    f = oa_open(fs, p, LIO_RW_MODE|LIO_CREATE_MODE, &err);
    check("O_RDWR|O_CREAT on a file we can read, in a directory we can't write", (f == NULL) && (err == EACCES), "opened=%d errno=%d", f ? 1 : 0, err);
    if (f) lio_fs_close(fs, f);
    snprintf(p, sizeof(p), "%s/new", e);
    f = oa_open(fs, p, LIO_RW_MODE|LIO_CREATE_MODE, &err);
    check("   making a file there is EACCES and nothing's made", (f == NULL) && (err == EACCES) && (lio_exists(t.lc, t.creds, p) == 0), "opened=%d errno=%d type=%d", f ? 1 : 0, err, lio_exists(t.lc, t.creds, p));
    if (f) lio_fs_close(fs, f);
    snprintf(p, sizeof(p), "%s/sub", e);
    f = oa_open(fs, p, LIO_READ_MODE|LIO_CREATE_MODE, &err);
    check("   O_RDONLY|O_CREAT on a directory there is EISDIR", (f == NULL) && (err == EISDIR), "opened=%d errno=%d", f ? 1 : 0, err);
    if (f) lio_fs_close(fs, f);

    snprintf(p, sizeof(p), "%s/new", d);
    f = oa_open(fs, p, LIO_RW_MODE|LIO_CREATE_MODE, &err);
    check("O_RDWR|O_CREAT makes a file where we can", f && (lio_fs_write(fs, f, "n", 1) == 1) && (lio_exists(t.lc, t.creds, p) & OS_OBJECT_FILE_FLAG), "opened=%d errno=%d", f ? 1 : 0, err);
    if (f) lio_fs_close(fs, f);
    f = oa_open(fs, p, LIO_RW_MODE|LIO_CREATE_MODE, &err);
    check("   and opens it once it's there", f && (lio_size(f) == 1), "opened=%d errno=%d size=" XOT, f ? 1 : 0, err, f ? lio_size(f) : -1);
    if (f) lio_fs_close(fs, f);
    f = oa_open(fs, p, LIO_RW_MODE|LIO_CREATE_MODE|LIO_EXCL_MODE, &err);
    check("   with O_EXCL it's EEXIST", (f == NULL) && (err == EEXIST), "opened=%d errno=%d", f ? 1 : 0, err);
    if (f) lio_fs_close(fs, f);

    //** Broken links.  They're made with the lio_fs that doesn't check anything
    { char l[1300], tg[1300]; const char *ln[][2] = { { "bl", "blt" }, { "blx", "blxt" }, { "bln", "blnt" } };
      for (i=0; i<3; i++) { snprintf(l, sizeof(l), "%s/%s", d, ln[i][0]); lio_fs_symlink(oa_fs0, NULL, ln[i][1], l); }
      snprintf(l, sizeof(l), "%s/ble", d); snprintf(tg, sizeof(tg), "%s/blet", e); lio_fs_symlink(oa_fs0, NULL, tg, l);
      snprintf(l, sizeof(l), "%s/bld", e); snprintf(tg, sizeof(tg), "%s/bldt", d); lio_fs_symlink(oa_fs0, NULL, tg, l);

      snprintf(p, sizeof(p), "%s/bl", d); snprintf(tg, sizeof(tg), "%s/blt", d);
      f = oa_open(fs, p, LIO_RW_MODE|LIO_CREATE_MODE, &err);
      check("O_RDWR|O_CREAT on a broken link makes what it points to", f && (lio_fs_write(fs, f, "bl", 2) == 2) && (lio_exists(t.lc, t.creds, tg) & OS_OBJECT_FILE_FLAG) && (lio_exists(t.lc, t.creds, p) & OS_OBJECT_SYMLINK_FLAG),
            "opened=%d errno=%d target type=%d", f ? 1 : 0, err, lio_exists(t.lc, t.creds, tg));
      if (f) lio_fs_close(fs, f);
      snprintf(p, sizeof(p), "%s/blx", d); snprintf(tg, sizeof(tg), "%s/blxt", d);
      f = oa_open(fs, p, LIO_RW_MODE|LIO_CREATE_MODE|LIO_EXCL_MODE, &err);
      check("   with O_EXCL it's EEXIST and nothing's made", (f == NULL) && (err == EEXIST) && (lio_exists(t.lc, t.creds, tg) == 0), "opened=%d errno=%d target type=%d", f ? 1 : 0, err, lio_exists(t.lc, t.creds, tg));
      if (f) lio_fs_close(fs, f);
      snprintf(p, sizeof(p), "%s/bln", d);
      f = oa_open(fs, p, LIO_RW_MODE, &err);
      check("   without O_CREAT it's ENOENT", (f == NULL) && (err == ENOENT), "opened=%d errno=%d", f ? 1 : 0, err);
      if (f) lio_fs_close(fs, f);
      snprintf(p, sizeof(p), "%s/ble", d); snprintf(tg, sizeof(tg), "%s/blet", e);
      f = oa_open(fs, p, LIO_RW_MODE|LIO_CREATE_MODE, &err);
      check("   one pointing into a directory we can't write is EACCES and nothing's made", (f == NULL) && (err == EACCES) && (lio_exists(t.lc, t.creds, tg) == 0), "opened=%d errno=%d target type=%d", f ? 1 : 0, err, lio_exists(t.lc, t.creds, tg));
      if (f) lio_fs_close(fs, f);
      snprintf(p, sizeof(p), "%s/bld", e); snprintf(tg, sizeof(tg), "%s/bldt", d);
      f = oa_open(fs, p, LIO_RW_MODE|LIO_CREATE_MODE, &err);
      check("   one in a directory we can't write, pointing into one we can, makes it", f && (lio_exists(t.lc, t.creds, tg) & OS_OBJECT_FILE_FLAG), "opened=%d errno=%d target type=%d", f ? 1 : 0, err, lio_exists(t.lc, t.creds, tg));
      if (f) lio_fs_close(fs, f);
    }

    //** Links to what we can't write
    { char l[1300], tg[1300], rb[64]; struct stat sb; lio_fs_t *fs2; int e2;
      snprintf(l, sizeof(l), "%s/lro", d); lio_fs_symlink(oa_fs0, NULL, "ro", l);
      snprintf(l, sizeof(l), "%s/lnone", d); lio_fs_symlink(oa_fs0, NULL, "none", l);
      snprintf(l, sizeof(l), "%s/ldir", d); lio_fs_symlink(oa_fs0, NULL, e, l);

      snprintf(p, sizeof(p), "%s/lro", d); snprintf(tg, sizeof(tg), "%s/ro", d);
      fs2 = oa_new(); f = oa_open(fs2, p, LIO_RW_MODE, &err);
      if (f) { lio_fs_write(fs2, f, "XX", 2); lio_fs_close(fs2, f); }
      lio_fs_destroy(fs2); oa_get(tg, b, sizeof(b));
      check("O_RDWR through a link to a file we can only read is EACCES", (f == NULL) && (err == EACCES) && !strcmp(b, "ro data"), "opened=%d errno=%d it has '%s'", f ? 1 : 0, err, b);
      fs2 = oa_new(); f = oa_open(fs2, p, LIO_READ_MODE, &err); memset(b, 0, sizeof(b));
      check("   O_RDONLY through it opens it", f && (lio_fs_read(fs2, f, b, 7) == 7) && !strcmp(b, "ro data"), "opened=%d errno=%d got=%s", f ? 1 : 0, err, b);
      if (f) lio_fs_close(fs2, f);
      lio_fs_destroy(fs2);
      fs2 = oa_new(); e2 = lio_fs_setxattr(fs2, NULL, p, "user.rt_openacl", "x", 1, 0); lio_fs_destroy(fs2);
      check("   setting an attribute through it is EACCES", e2 == -EACCES, "returned %d", e2);
      fs2 = oa_new(); e2 = lio_fs_object_remove(fs2, NULL, p, OS_OBJECT_FILE_FLAG); lio_fs_destroy(fs2);
      check("   the link itself can be removed and the file stays", (e2 == 0) && (lio_exists(t.lc, t.creds, p) == 0) && (lio_exists(t.lc, t.creds, tg) & OS_OBJECT_FILE_FLAG), "returned %d link type=%d file type=%d", e2, lio_exists(t.lc, t.creds, p), lio_exists(t.lc, t.creds, tg));

      snprintf(p, sizeof(p), "%s/lnone", d);
      fs2 = oa_new(); e2 = lio_fs_stat(fs2, NULL, p, &sb, NULL, 1, 0); lio_fs_destroy(fs2);
      check("lstat() on a link to a file we can't read works", e2 == 0, "returned %d", e2);
      fs2 = oa_new(); memset(rb, 0, sizeof(rb)); err = lio_fs_readlink(fs2, NULL, p, rb, sizeof(rb)); lio_fs_destroy(fs2);
      check("   so does readlink()", (err == 0) && !strcmp(rb, "none"), "returned %d got '%s'", err, rb);
      fs2 = oa_new(); e2 = lio_fs_stat(fs2, NULL, p, &sb, NULL, 0, 0); lio_fs_destroy(fs2);
      check("   stat() through it is EACCES", e2 == -EACCES, "returned %d", e2);

      snprintf(p, sizeof(p), "%s/ldir/f", d); snprintf(tg, sizeof(tg), "%s/f", e);
      fs2 = oa_new(); f = oa_open(fs2, p, LIO_RW_MODE, &err);
      if (f) lio_fs_close(fs2, f);
      lio_fs_destroy(fs2);
      check("O_RDWR on a file we can only read, through a link to its directory, is EACCES", (f == NULL) && (err == EACCES), "opened=%d errno=%d", f ? 1 : 0, err);
      fs2 = oa_new(); e2 = lio_fs_object_remove(fs2, NULL, p, OS_OBJECT_FILE_FLAG); lio_fs_destroy(fs2);
      check("   removing it that way is EACCES and it's still there", (e2 == -EACCES) && (lio_exists(t.lc, t.creds, tg) & OS_OBJECT_FILE_FLAG), "returned %d type=%d", e2, lio_exists(t.lc, t.creds, tg));
    }

    //** The path ACL's cached answer.  Each group of opens uses one lio_fs
    { lio_fs_t *fs2; int n_open;
      fs2 = oa_new(); snprintf(p, sizeof(p), "%s/ro", d); n_open = 0;
      for (i=0; i<3; i++) { f = oa_open(fs2, p, LIO_RW_MODE, &err); if (f) { n_open++; lio_fs_close(fs2, f); } }
      lio_fs_destroy(fs2);
      check("O_RDWR 3 times on a file we can only read is EACCES each time", n_open == 0, "opened %d times", n_open);
      fs2 = oa_new(); snprintf(p, sizeof(p), "%s/f", e);
      f = oa_open(fs2, p, LIO_RW_MODE, &err); if (f) lio_fs_close(fs2, f);
      f = oa_open(fs2, p, LIO_READ_MODE, &err); memset(b, 0, sizeof(b));
      check("   O_RDONLY on one we can read, after O_RDWR on it's EACCES, opens it", f && (lio_fs_read(fs2, f, b, 6) == 6) && !strcmp(b, "e data"), "opened=%d errno=%d got=%s", f ? 1 : 0, err, b);
      if (f) lio_fs_close(fs2, f);
      lio_fs_destroy(fs2);
      fs2 = oa_new(); f = oa_open(fs2, p, LIO_READ_MODE|LIO_CREATE_MODE, &err); memset(b, 0, sizeof(b));
      check("   O_RDONLY|O_CREAT on one we can read, in a directory we can't write, opens it", f && (lio_fs_read(fs2, f, b, 6) == 6) && !strcmp(b, "e data"), "opened=%d errno=%d got=%s", f ? 1 : 0, err, b);
      if (f) lio_fs_close(fs2, f);
      lio_fs_destroy(fs2);
      fs2 = oa_new(); snprintf(p, sizeof(p), "%s/mixd/f", d);
      f = oa_open(fs2, p, LIO_READ_MODE, &err); if (f) lio_fs_close(fs2, f);
      f = oa_open(fs2, p, LIO_RW_MODE, &err);
      check("   O_RDWR on one our gid can write, after O_RDONLY that our uid allows, opens it", f != NULL, "opened=%d errno=%d", f ? 1 : 0, err);
      if (f) lio_fs_close(fs2, f);
      lio_fs_destroy(fs2);

      //** Our uid with the gid that can write PATH.acl/gidf and with our own, which can't, 1st one then the other
      { lio_os_authz_local_t *ug; int k, j, g, gw = (int)getgid() + 300000, got[2], errs[2];
        snprintf(p, sizeof(p), "%s/gidf", d);
        for (k=0; k<2; k++) {
            fs2 = oa_new();
            for (j=0; j<2; j++) {
                g = ((j == 0) == (k == 0)) ? 1 : 0;   //** 1 is the gid that can write
                ug = lio_fs_new_os_authz_local(fs2, uid, g ? gw : (int)getgid());
                errno = 0; f = lio_fs_open(fs2, ug, p, LIO_RW_MODE); errs[g] = (f) ? 0 : errno; got[g] = (f) ? 1 : 0;
                if (f) lio_fs_close(fs2, f);
                lio_fs_hint_release(fs2, ug); lio_fs_destroy_os_authz_local(fs2, ug);
            }
            lio_fs_destroy(fs2);
            check((k == 0) ? "   O_RDWR with the gid that can write opens it, then with ours it's EACCES" : "   O_RDWR with our gid is EACCES, then with the gid that can write it opens",
                (got[1] == 1) && (got[0] == 0) && (errs[0] == EACCES), "gid that can write: opened=%d errno=%d  ours: opened=%d errno=%d", got[1], errs[1], got[0], errs[0]);
        }
      }
    }

    //** The race.  Opening it is EACCES when it's there, since it's read only, or makes a new empty one.  Opening theirs,
    //** with data in it, is wrong.  So's ENOENT or EEXIST, which O_CREAT without O_EXCL shouldn't give
    viol = made = denied = spurious = other = last_other = 0; oa_stop = 0;
    oa_ug = lio_fs_new_os_authz_local(fs, uid+200000, getgid());
    pthread_create(&th, NULL, oa_remaker, NULL);
    end = apr_time_now() + apr_time_from_sec(3);
    while (apr_time_now() < end) {
        f = oa_open(fs, oa_race, LIO_RW_MODE|LIO_CREATE_MODE, &err);
        if (f) {
            if (lio_size(f) > 0) { viol++; } else { made++; }
            lio_fs_close(fs, f);
        } else if (err == EACCES) {
            denied++;
        } else if ((err == ENOENT) || (err == EEXIST)) {
            spurious++; last_other = err;
        } else {
            other++; last_other = err;
        }
    }
    oa_stop = 1; pthread_join(th, NULL);
    lio_fs_hint_release(fs, oa_ug); lio_fs_destroy_os_authz_local(fs, oa_ug);
    printf("  race: denied=%d made=%d theirs opened=%d ENOENT or EEXIST=%d other errors=%d last errno=%d\n", denied, made, viol, spurious, other, last_other);
    check("O_RDWR|O_CREAT while it's being removed and made", (viol == 0) && (spurious == 0) && (denied > 0) && (made > 0), "theirs opened=%d ENOENT or EEXIST=%d", viol, spurious);

    lio_fs_destroy(fs);
    for (i=0; i<(int)(sizeof(dfiles)/sizeof(dfiles[0])); i++) { snprintf(p, sizeof(p), "%s/%s", d, dfiles[i]); gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0)); }
    for (i=0; i<(int)(sizeof(efiles)/sizeof(efiles[0])); i++) { snprintf(p, sizeof(p), "%s/%s", e, efiles[i]); gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0)); }
    snprintf(p, sizeof(p), "%s/sub", e); lio_fs_rmdir(oa_fs0, NULL, p);
    snprintf(p, sizeof(p), "%s/mixd", d); lio_fs_rmdir(oa_fs0, NULL, p);
    lio_fs_rmdir(oa_fs0, NULL, d); lio_fs_rmdir(oa_fs0, NULL, e);
    lio_fs_destroy(oa_fs0);
    unlink(acl); unlink(ini);
    check("   removed", (lio_exists(t.lc, t.creds, d) == 0) && (lio_exists(t.lc, t.creds, e) == 0), "types=%d %d", lio_exists(t.lc, t.creds, d), lio_exists(t.lc, t.creds, e));
    RESULT();
}

//** --- Opening a broken symlink.  The realpath of a broken link is the link itself, which the open took to mean the link
//** was being replaced, so it gave EIO.  Now it's like open().  O_CREAT makes what it points to, O_EXCL is EEXIST and
//** without O_CREAT it's ENOENT.  A link to another broken link is followed too, a loop is ELOOP and a link into a
//** directory that isn't there is ENOENT.  It's done with lio_open() and then through an lio_fs.  The harness doesn't use
//** path ACLs so the lio_fs open goes straight to lio_open().  openacl does it with them.
static int bl_open(lio_fs_t *fs, const char *p, int flags, const char *data)  //** Returns 0 or the errno.  data is written if given
{
    lio_fd_t *f = NULL; gop_op_status_t st;
    if (fs) {
        errno = 0; f = lio_fs_open(fs, NULL, p, flags); if (!f) return(errno ? errno : -1);
        if (data) lio_fs_write(fs, f, data, strlen(data));
        lio_fs_close(fs, f);
    } else {
        st = gop_sync_exec_status(lio_open_gop(t.lc, t.creds, (char *)p, flags, NULL, &f, 60)); if (!f) return(st.error_code ? -st.error_code : -1);
        if (data) lio_write(f, (char *)data, strlen(data), 0, NULL);
        fclose_lio(f);
    }
    return(0);
}
static void bl_read(const char *p, char *b, int n)  //** Puts what's in the file in b
{
    lio_fd_t *f = NULL;
    memset(b, 0, n);
    gop_sync_exec(lio_open_gop(t.lc, t.creds, (char *)p, LIO_READ_MODE, NULL, &f, 60));
    if (f) { lio_read(f, b, n-1, 0, NULL); fclose_lio(f); }
}
static void broken_link()
{
    char d[1100], l[1200], l2[1200], tg[1200], b[16], w[16]; lio_fs_t *fs0, *fs; int k, err, ty;
    const char *names[] = { "rel", "t_rel", "x", "t_x", "c1", "c2", "t_c", "la", "lb", "nd" };
    const char *how[2] = { "lio_open()", "lio_fs_open()" };

    snprintf(d, sizeof(d), "%s.bl", t.path);
    fs0 = lio_fs_create(t.lc->ifd, "lfs", t.lc, getuid(), getgid());
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, d, NULL, 0));
    lio_fs_mkdir(fs0, NULL, d, 0700);
    signal(SIGALRM, hung); alarm(120);
    for (k=0; k<2; k++) {
        fs = (k == 0) ? NULL : fs0;
        snprintf(w, sizeof(w), "made %d", k);
        printf("  with %s\n", how[k]);
        snprintf(l, sizeof(l), "%s/rel%d", d, k); lio_fs_symlink(fs0, NULL, (k == 0) ? "t_rel0" : "t_rel1", l);
        snprintf(tg, sizeof(tg), "%s/t_rel%d", d, k);
        err = bl_open(fs, l, LIO_READ_MODE, NULL);
        check("O_RDONLY on a broken link is ENOENT", err == ENOENT, "errno=%d", err);
        err = bl_open(fs, l, LIO_RW_MODE, NULL);
        check("   so's O_RDWR", (err == ENOENT) && (lio_exists(t.lc, t.creds, tg) == 0), "errno=%d target type=%d", err, lio_exists(t.lc, t.creds, tg));
        err = bl_open(fs, l, LIO_WRITE_MODE|LIO_CREATE_MODE, w); bl_read(tg, b, sizeof(b)); ty = lio_exists(t.lc, t.creds, l);
        check("   O_WRONLY|O_CREAT makes what it points to", (err == 0) && !strcmp(b, w) && (ty & OS_OBJECT_SYMLINK_FLAG) && !(ty & OS_OBJECT_BROKEN_LINK_FLAG), "errno=%d target has '%s' link type=%d", err, b, ty);
        memset(b, 0, sizeof(b));
        err = bl_open(fs, l, LIO_READ_MODE, NULL);
        check("   and it opens through the link after that", err == 0, "errno=%d", err);

        snprintf(l, sizeof(l), "%s/x%d", d, k); snprintf(tg, sizeof(tg), "%s/t_x%d", d, k); lio_fs_symlink(fs0, NULL, tg, l);
        err = bl_open(fs, l, LIO_WRITE_MODE|LIO_CREATE_MODE|LIO_EXCL_MODE, NULL);
        check("O_CREAT|O_EXCL on a broken link is EEXIST and nothing's made", (err == EEXIST) && (lio_exists(t.lc, t.creds, tg) == 0), "errno=%d target type=%d", err, lio_exists(t.lc, t.creds, tg));

        snprintf(l, sizeof(l), "%s/c1%d", d, k); snprintf(l2, sizeof(l2), "%s/c2%d", d, k); snprintf(tg, sizeof(tg), "%s/t_c%d", d, k);
        lio_fs_symlink(fs0, NULL, (k == 0) ? "c20" : "c21", l); lio_fs_symlink(fs0, NULL, tg, l2);
        err = bl_open(fs, l, LIO_WRITE_MODE|LIO_CREATE_MODE, w); bl_read(tg, b, sizeof(b));
        check("O_CREAT on a link to a broken link makes what that points to", (err == 0) && !strcmp(b, w), "errno=%d target has '%s'", err, b);

        snprintf(l, sizeof(l), "%s/la%d", d, k); snprintf(l2, sizeof(l2), "%s/lb%d", d, k);
        lio_fs_symlink(fs0, NULL, (k == 0) ? "lb0" : "lb1", l); lio_fs_symlink(fs0, NULL, (k == 0) ? "la0" : "la1", l2);
        err = bl_open(fs, l, LIO_WRITE_MODE|LIO_CREATE_MODE, NULL);
        check("O_CREAT on links that point at each other is ELOOP", err == ELOOP, "errno=%d", err);
        err = bl_open(fs, l, LIO_READ_MODE, NULL);
        check("   so's O_RDONLY", err == ELOOP, "errno=%d", err);

        snprintf(l, sizeof(l), "%s/nd%d", d, k); lio_fs_symlink(fs0, NULL, "nodir/x", l);
        err = bl_open(fs, l, LIO_WRITE_MODE|LIO_CREATE_MODE, NULL);
        check("O_CREAT on a link into a directory that's not there is ENOENT", err == ENOENT, "errno=%d", err);
    }
    alarm(0);

    for (k=0; k<2; k++) {
        for (err=0; err<(int)(sizeof(names)/sizeof(names[0])); err++) { snprintf(l, sizeof(l), "%s/%s%d", d, names[err], k); gop_sync_exec(lio_remove_gop(t.lc, t.creds, l, NULL, 0)); }
    }
    lio_fs_rmdir(fs0, NULL, d);
    lio_fs_destroy(fs0);
    check("   removed", lio_exists(t.lc, t.creds, d) == 0, "type=%d", lio_exists(t.lc, t.creds, d));
    RESULT();
}

//** --- Two segments with the same ID in the cache.  Loading the exnode of a file that's open, like a remove does, puts a
//** 2nd segment with its ID in the cache's list of segments.  The list didn't allow 2 with the same ID so the 2nd took
//** the 1st one's place, under a key that pointed at the 1st one's ID.  So the 1st wasn't in the list while the 2nd was
//** loaded, which kept the dirty flusher and prefetching from seeing it, and once it was closed the key pointed at freed
//** memory.  Here the file's open, its exnode's loaded twice more, and it's closed before the copies are dropped.
//** Each segment should be in the list exactly while it's loaded.
static int ds_listed(lio_segment_t *seg)  //** How many times seg is in the cache's list
{
    lio_cache_t *c = t.lc->cache; tbx_list_iter_t it; ex_id_t *id; lio_segment_t *s2; int n = 0;
    cache_lock(c);
    it = tbx_list_iter_search(c->segments, NULL, 0);
    for (;;) {
        tbx_list_next(&it, (tbx_list_key_t **)&id, (tbx_list_data_t **)&s2);
        if (id == NULL) break;
        if (s2 == seg) n++;
    }
    cache_unlock(c);
    return(n);
}
static int ds_id_count(ex_id_t sid)  //** How many entries have the ID
{
    lio_cache_t *c = t.lc->cache; tbx_list_iter_t it; ex_id_t *id; lio_segment_t *s2; int n = 0;
    cache_lock(c);
    it = tbx_list_iter_search(c->segments, NULL, 0);
    for (;;) {
        tbx_list_next(&it, (tbx_list_key_t **)&id, (tbx_list_data_t **)&s2);
        if (id == NULL) break;
        if (*id == sid) n++;
    }
    cache_unlock(c);
    return(n);
}
static lio_exnode_t *ds_load(const char *p)  //** Loads the file's exnode like a remove does
{
    char *v = NULL; int vs = -t.lc->max_attr; lio_exnode_exchange_t *exp; lio_exnode_t *ex;
    lio_getattr(t.lc, t.creds, p, NULL, "system.exnode", (void **)&v, &vs);
    if (!v || (vs <= 0)) { if (v) free(v); return(NULL); }
    exp = lio_exnode_exchange_text_parse(v);
    ex = lio_exnode_create();
    if (lio_exnode_deserialize(ex, exp, t.lc->ess) != 0) { lio_exnode_destroy(ex); ex = NULL; }
    lio_exnode_exchange_destroy(exp);
    return(ex);
}
static void dup_seg()
{
    char p[1100], *b; lio_fd_t *fd; lio_exnode_t *ex2, *ex3; lio_segment_t *sa, *sb, *sc; ex_id_t sid; lio_cache_stats_get_t cs; int na, nb, nc;

    snprintf(p, sizeof(p), "%s.dupseg", t.path);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0));
    b = malloc(2*MI); memset(b, 'D', 2*MI);    //** Past 1 MiB so the data's in the segment and not the metadata
    fd = open_at(p, LIO_WRITE_MODE|LIO_CREATE_MODE); lio_write(fd, b, 2*MI, 0, NULL); fclose_lio(fd);
    free(b);

    fd = open_at(p, LIO_RW_MODE);
    sa = fd->fh->seg; sid = segment_id(sa);
    check("the open file's segment is in the cache's list", ds_listed(sa) == 1, "listed %d times", ds_listed(sa));

    ex2 = ds_load(p); sb = (ex2) ? lio_exnode_default_get(ex2) : NULL;
    check("its exnode loads again with the same ID", sb && (segment_id(sb) == sid), "loaded=%d", sb ? 1 : 0);
    if (!sb) { fclose_lio(fd); goto done; }
    na = ds_listed(sa); nb = ds_listed(sb);
    check("   both are in the list", (na == 1) && (nb == 1), "open file's listed %d times, the copy %d", na, nb);

    fclose_lio(fd);
    nb = ds_listed(sb); na = ds_id_count(sid);
    check("closing the file leaves the copy", (nb == 1) && (na == 1), "copy listed %d times, %d with the ID", nb, na);
    ex3 = ds_load(p); sc = (ex3) ? lio_exnode_default_get(ex3) : NULL;   //** Before, adding this compared against the freed ID
    nb = ds_listed(sb); nc = (sc) ? ds_listed(sc) : -1;
    check("   loading it a 3rd time lists both copies", (nb == 1) && (nc == 1), "listed %d and %d times", nb, nc);
    lio_cache_stats_get(t.lc->cache, &cs);
    lio_exnode_destroy(ex2);
    nc = (sc) ? ds_listed(sc) : -1; na = ds_id_count(sid);
    check("   dropping the 1st copy leaves the 2nd", (nc == 1) && (na == 1), "2nd listed %d times, %d with the ID", nc, na);
    if (ex3) lio_exnode_destroy(ex3);
    na = ds_id_count(sid);
    check("   and none are left once it's dropped", na == 0, "%d with the ID", na);

done:
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0));
    check("   removed", lio_exists(t.lc, t.creds, p) == 0, "type=%d", lio_exists(t.lc, t.creds, p));
    RESULT();
}

//** --- A path ACL file that doesn't load.  Every rule needs an account line, and without one the file fails to load.
//** Nothing was loaded then, so lio_fs_create() crashed on its 1st check.  Now nothing's allowed until it loads.  The
//** file is fixed and once it's reloaded the file opens.  check_interval = 1 makes that quick.  The rules and the lfs
//** section using them are files in HT_WORK, merged into the config, like openacl.
static void ab_write(const char *acl, const char *d, int with_account)
{
    FILE *fp = fopen(acl, "w");
    fprintf(fp, "[path_acl_default]\nother = rw\naccount = rt_aclbad_nobody\n\n[path_acl]\nprefix = %s\n%suid(rw) = %d\n", d, (with_account) ? "account = rt_aclbad_nobody\n" : "", (int)getuid());
    fclose(fp);
}
static void acl_bad()
{
    char d[1100], p[1200], acl[4200], ini[4200], b[16]; FILE *fp; lio_fs_t *fs0, *fs; lio_fd_t *f; tbx_inip_hint_t *h; struct stat sb; int err, e2; apr_time_t end;

    snprintf(d, sizeof(d), "%s.aclbad", t.path); snprintf(p, sizeof(p), "%s/f", d);
    snprintf(acl, sizeof(acl), "%s/aclbad_%d.acl", ht_env("HT_WORK", "."), getpid()); snprintf(ini, sizeof(ini), "%s/aclbad_%d.ini", ht_env("HT_WORK", "."), getpid());
    ab_write(acl, d, 0);
    fp = fopen(ini, "w"); fprintf(fp, "[rt_aclbad_lfs]\nauthz = rt_aclbad_az\n\n[rt_aclbad_az]\ntype = path_acl\nfile = %s\ncheck_interval = 1\n", acl); fclose(fp);
    h = tbx_inip_hint_new(TBX_INIP_HINT_MERGE, ini, 0, NULL, 0, NULL); tbx_inip_hint_apply(t.lc->ifd, h); tbx_inip_hint_destroy(h);

    fs0 = lio_fs_create(t.lc->ifd, "lfs", t.lc, getuid(), getgid());   //** Doesn't check anything
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0)); gop_sync_exec(lio_remove_gop(t.lc, t.creds, d, NULL, 0));
    lio_fs_mkdir(fs0, NULL, d, 0700);
    f = lio_fs_open(fs0, NULL, p, LIO_WRITE_MODE|LIO_CREATE_MODE); if (f) { lio_fs_write(fs0, f, "data", 4); lio_fs_close(fs0, f); }

    printf("  making an lio_fs whose path ACL file has a rule without an account.  The error about it is expected\n");
    fs = lio_fs_create(t.lc->ifd, "rt_aclbad_lfs", t.lc, getuid(), getgid());
    check("lio_fs_create() works when the path ACL file doesn't load", fs != NULL, "fs=%p", fs);
    errno = 0; f = lio_fs_open(fs, NULL, p, LIO_READ_MODE); err = (f) ? 0 : errno;
    check("   opening a file is EACCES", (f == NULL) && (err == EACCES), "opened=%d errno=%d", f ? 1 : 0, err);
    if (f) lio_fs_close(fs, f);
    e2 = lio_fs_stat(fs, NULL, p, &sb, NULL, 0, 0);
    check("   so's stat()", e2 == -EACCES, "returned %d", e2);
    { char q[1300]; snprintf(q, sizeof(q), "%s/new", d);
      errno = 0; f = lio_fs_open(fs, NULL, q, LIO_WRITE_MODE|LIO_CREATE_MODE|LIO_EXCL_MODE); err = (f) ? 0 : errno;
      check("   so's making one and nothing's made", (f == NULL) && (err == EACCES) && (lio_exists(t.lc, t.creds, q) == 0), "opened=%d errno=%d type=%d", f ? 1 : 0, err, lio_exists(t.lc, t.creds, q));
      if (f) lio_fs_close(fs, f);
      gop_sync_exec(lio_remove_gop(t.lc, t.creds, q, NULL, 0));
    }

    usleep(1100000);  //** So the fixed file's modify time is different
    ab_write(acl, d, 1);
    end = apr_time_now() + apr_time_from_sec(15);
    do {
        usleep(200000);
        errno = 0; f = lio_fs_open(fs, NULL, p, LIO_READ_MODE); err = (f) ? 0 : errno;
    } while ((f == NULL) && (apr_time_now() < end));
    memset(b, 0, sizeof(b));
    check("once the file's fixed it's loaded and the file opens", f && (lio_fs_read(fs, f, b, 4) == 4) && !strcmp(b, "data"), "opened=%d errno=%d got=%s", f ? 1 : 0, err, b);
    if (f) lio_fs_close(fs, f);

    lio_fs_destroy(fs);
    lio_fs_object_remove(fs0, NULL, p, OS_OBJECT_FILE_FLAG); lio_fs_rmdir(fs0, NULL, d);
    lio_fs_destroy(fs0);
    unlink(acl); unlink(ini);
    check("   removed", lio_exists(t.lc, t.creds, d) == 0, "type=%d", lio_exists(t.lc, t.creds, d));
    RESULT();
}

//** --- Attributes that override the ACLs path ACLs make.  With posix_override and nfs4_override in a path's rule, the
//** <acl_namespace>.posix_acl_access and .nfs4_acl attributes are returned for system.posix_acl_access and
//** system.nfs4_acl.  They were never fetched, so the ACL made from the rule always came back.  Run with an ACL made from
//** the rules (lfs_temp set) and without.  The attributes are just text since nothing here parses them
static void acl_attr()
{
    char d[1100], p[3][1200], acl[4200], ini[4200], b[1024], msg[128]; const char *sect[2] = { "rt_aclattr_lfs", "rt_aclattr_lfs2" }; FILE *fp; lio_fs_t *fs0, *fs; lio_fd_t *f; tbx_inip_hint_t *h; int i, k, n, made;
    const char *px = "system.posix_acl_access", *nx = "system.nfs4_acl", *pv = "my posix ACL", *nv = "my NFSv4 ACL";

    snprintf(d, sizeof(d), "%s.aclattr", t.path);
    for (i=0; i<3; i++) snprintf(p[i], sizeof(p[i]), "%s/%s", d, (i == 0) ? "over" : (i == 1) ? "over.unset" : "plain");
    snprintf(acl, sizeof(acl), "%s/aclattr_%d.acl", ht_env("HT_WORK", "."), getpid()); snprintf(ini, sizeof(ini), "%s/aclattr_%d.ini", ht_env("HT_WORK", "."), getpid());
    fp = fopen(acl, "w"); fprintf(fp, "[path_acl_default]\nother = rw\naccount = rt_aclattr_nobody\n\n");
    for (i=0; i<3; i++) fprintf(fp, "[path_acl]\nprefix = %s\naccount = rt_aclattr_nobody\nuid(rw) = %d\n%s\n", p[i], (int)getuid(), (i < 2) ? "posix_override = 1\nnfs4_override = 1\n" : "");
    fclose(fp);
    fp = fopen(ini, "w");
    for (k=0; k<2; k++) fprintf(fp, "[%s]\nauthz = rt_aclattr_az%d\nenable_osaz_acl_mappings = 1\nenable_nfs4 = 1\n\n[rt_aclattr_az%d]\ntype = path_acl\nfile = %s\ncheck_interval = 600\nacl_namespace = user.rt\n%s%s\n\n",
        sect[k], k, k, acl, (k == 0) ? "lfs_temp = " : "", (k == 0) ? "/tmp/rt_aclattr" : "");
    fclose(fp);
    h = tbx_inip_hint_new(TBX_INIP_HINT_MERGE, ini, 0, NULL, 0, NULL); tbx_inip_hint_apply(t.lc->ifd, h); tbx_inip_hint_destroy(h);

    fs0 = lio_fs_create(t.lc->ifd, "lfs", t.lc, getuid(), getgid());   //** Doesn't check anything
    lio_fs_mkdir(fs0, NULL, d, 0700);
    for (i=0; i<3; i++) {
        f = lio_fs_open(fs0, NULL, p[i], LIO_WRITE_MODE|LIO_CREATE_MODE); if (f) lio_fs_close(fs0, f);
        if (i == 1) continue;
        lio_setattr(t.lc, t.creds, p[i], NULL, "user.rt.posix_acl_access", (void *)pv, strlen(pv));
        lio_setattr(t.lc, t.creds, p[i], NULL, "user.rt.nfs4_acl", (void *)nv, strlen(nv));
    }

    for (k=0; k<2; k++) {
        printf("  %s an ACL made from the rules\n", (k == 0) ? "with" : "without");
        fs = lio_fs_create(t.lc->ifd, (char *)sect[k], t.lc, getuid(), getgid());
        memset(b, 0, sizeof(b)); n = lio_fs_getxattr(fs, NULL, p[0], px, b, sizeof(b));
        check("the POSIX ACL is the attribute's", (n == (int)strlen(pv)) && !strcmp(b, pv), "n=%d", n);
        n = lio_fs_getxattr(fs, NULL, p[0], px, NULL, 0);
        check("   and so's its size", n == (int)strlen(pv), "n=%d", n);
        memset(b, 0, sizeof(b)); n = lio_fs_getxattr(fs, NULL, p[0], px, b, 3);
        check("   a buffer that's too small is ERANGE and isn't written to", (n == -ERANGE) && (b[0] == 0), "n=%d", n);
        memset(b, 0, sizeof(b)); n = lio_fs_getxattr(fs, NULL, p[0], px, b, strlen(pv));
        check("   one that just fits", (n == (int)strlen(pv)) && !strcmp(b, pv), "n=%d", n);
        memset(b, 0, sizeof(b)); n = lio_fs_getxattr(fs, NULL, p[0], nx, b, sizeof(b));
        check("the NFSv4 ACL is the attribute's", (n == (int)strlen(nv)) && !strcmp(b, nv), "n=%d", n);
        for (i=1; i<3; i++) {
            memset(b, 0, sizeof(b)); n = lio_fs_getxattr(fs, NULL, p[i], px, b, sizeof(b)); made = (n > 0) && (memcmp(b, pv, strlen(pv)) != 0);
            snprintf(msg, sizeof(msg), "%s gets the rule's, if there is one", (i == 1) ? "a file without the attributes" : "one whose rule doesn't have the overrides");
            check(msg, (k == 0) ? made : (n == -ENODATA), "n=%d", n);
            n = lio_fs_getxattr(fs, NULL, p[i], nx, b, sizeof(b));
            check("   it doesn't have an NFSv4 ACL", n == -ENODATA, "n=%d", n);
        }
        snprintf(b, sizeof(b), "%.1000s/none", d); n = lio_fs_getxattr(fs, NULL, b, px, msg, sizeof(msg));
        check("a missing file is ENODATA", n == -ENODATA, "n=%d", n);
        lio_fs_destroy(fs);
    }

    for (i=0; i<3; i++) lio_fs_object_remove(fs0, NULL, p[i], OS_OBJECT_FILE_FLAG);
    lio_fs_rmdir(fs0, NULL, d); lio_fs_destroy(fs0); unlink(acl); unlink(ini);
    check("   removed", lio_exists(t.lc, t.creds, d) == 0, "type=%d", lio_exists(t.lc, t.creds, d));
    RESULT();
}

//** --- The system.tape attribute and the locks taken for getting and setting attributes.  The tape attribute has the
//** file's owner and exnode, so it follows the exnode's rules: none of it without access, and no write or manage caps if the
//** file's read only.  The access check was backwards, so nobody could use it.  Setting it, or lfs.usr1, also kept the lock
//** rw_lock_attrs has it take, so the next set waited for internal_locks_max_wait and failed.  Caps are never printed.
static int fx_sizes(const char *b, int n)    //** Returns 1 if the sizes in the header add up to what's after it
{
    int a = -1, c = -1, used = 0;
    if (sscanf(b, "n_keys=2 system.owner=%d system.exnode=%d%n", &a, &c, &used) != 2) return(0);
    return((c > 0) && (used + 1 + a + c == n));
}
static void fs_xattr()
{
    char d[1100], p[4][1200], acl[4200], ini[4200], out[4200], *b, *b2, *q; const char *name[4] = { "f", "g", "ro", "none" }, *tape = "system.tape"; char *b3; int n3; FILE *fp; lio_fs_t *fs0, *fs; lio_fd_t *f;
    tbx_inip_hint_t *h; int i, n, n2, err, uid = getuid(), max = 1024*1024; apr_time_t dt;

    b = calloc(1, max+1); b2 = calloc(1, max+1);
    snprintf(d, sizeof(d), "%s.fsxattr", t.path); for (i=0; i<4; i++) snprintf(p[i], sizeof(p[i]), "%s/%s", d, name[i]);
    snprintf(acl, sizeof(acl), "%s/fsxattr_%d.acl", ht_env("HT_WORK", "."), getpid()); snprintf(ini, sizeof(ini), "%s/fsxattr_%d.ini", ht_env("HT_WORK", "."), getpid()); snprintf(out, sizeof(out), "%s/fsxattr_%d.usr1", ht_env("HT_WORK", "."), getpid());
    fp = fopen(acl, "w"); fprintf(fp, "[path_acl_default]\nother = rw\naccount = rt_fsxattr_nobody\n\n[path_acl]\nprefix = %s\naccount = rt_fsxattr_nobody\nuid(rw) = %d\n\n[path_acl]\nprefix = %s\naccount = rt_fsxattr_nobody\nuid(r) = %d\n\n[path_acl]\nprefix = %s\naccount = rt_fsxattr_nobody\nuid(r) = %d\n", d, uid, p[2], uid, p[3], uid+100000); fclose(fp);
    fp = fopen(ini, "w"); fprintf(fp, "[rt_fsxattr_lfs]\nauthz = rt_fsxattr_az\nenable_tape = 1\nxattr_error_for_hard_errors = 5\nenable_internal_lock_mode = 1\ninternal_locks_max_wait = 2\nrw_lock_attrs = glob:*\n\n[rt_fsxattr_az]\ntype = path_acl\nfile = %s\ncheck_interval = 600\n", acl); fclose(fp);
    h = tbx_inip_hint_new(TBX_INIP_HINT_MERGE, ini, 0, NULL, 0, NULL); tbx_inip_hint_apply(t.lc->ifd, h); tbx_inip_hint_destroy(h);

    fs0 = lio_fs_create(t.lc->ifd, "lfs", t.lc, getuid(), getgid());   //** Doesn't check anything
    lio_fs_mkdir(fs0, NULL, d, 0700); memset(b, 'x', max);
    for (i=0; i<4; i++) { f = lio_fs_open(fs0, NULL, p[i], LIO_WRITE_MODE|LIO_CREATE_MODE); if (!f) { nfail++; continue; } for (n=0; (n<2) && (i != 1); n++) lio_fs_write(fs0, f, b, max); lio_fs_close(fs0, f); }   //** Past 1 MiB so the exnodes have caps.  g is empty since its data would be lost
    memset(b, 0, max);
    fs = lio_fs_create(t.lc->ifd, "rt_fsxattr_lfs", t.lc, getuid(), getgid());

    lio_setattr(t.lc, t.creds, p[0], NULL, "user.x", "1", 1);
    f = lio_fs_open(fs, NULL, p[0], LIO_READ_MODE);   //** With xattr_error_for_hard_errors the open file's checked 1st
    n = lio_fs_getxattr(fs, NULL, p[0], "user.x", b, 8);
    check("getting an attribute of an open file", f && (n == 1) && (b[0] == '1'), "open=%d n=%d", f != NULL, n);
    if (f) lio_fs_close(fs, f);

    n = lio_fs_getxattr(fs, NULL, p[0], tape, b, max);
    check("a file we can write has the tape attribute", (n > 0) && (n <= max) && fx_sizes(b, n) && strstr(b, "write_cap") && strstr(b, "read_cap"), "n=%d", n);
    n2 = lio_fs_getxattr(fs, NULL, p[2], tape, b2, max);
    check("   a read only one's doesn't have the write caps", (n2 > 0) && (n2 <= max) && fx_sizes(b2, n2) && strstr(b2, "read_cap") && !strstr(b2, "write_cap") && !strstr(b2, "manage_cap"), "n=%d write_cap=%d", n2, (strstr(b2, "write_cap") != NULL));
    n2 = lio_fs_getxattr(fs, NULL, p[3], tape, b2, max); check("   EACCES for one we can't read", n2 == -EACCES, "n=%d", n2);
    if ((n <= 0) || (n > max)) { n = sprintf(b, "n_keys=2\nsystem.owner=1\nsystem.exnode=0\nx"); }   //** So the rest still runs

    b3 = calloc(1, max+1); n3 = lio_fs_getxattr(fs, NULL, p[1], tape, b3, max);
    err = lio_fs_setxattr(fs, NULL, p[1], tape, b, n, 0);
    memset(b2, 0, max); n2 = lio_fs_getxattr(fs, NULL, p[1], tape, b2, max);
    check("setting it on another file gives it a new exnode without the caps", (err == 0) && (n2 > 0) && fx_sizes(b2, n2) && !strstr(b2, "_cap") && ((n2 != n3) || memcmp(b2, b3, n2)), "err=%d n=%d was %d", err, n2, n3);
    free(b3);
    dt = apr_time_now(); err = lio_fs_setxattr(fs, NULL, p[1], "user.x", "1", 1, 0); dt = apr_time_now() - dt;
    check("   the lock isn't kept", (err == 0) && (dt < apr_time_from_sec(2)), "err=%d after %d ms", err, (int)apr_time_as_msec(dt));
    err = lio_fs_setxattr(fs, NULL, p[2], tape, b, n, 0); check("   EACCES for a read only one", err == -EACCES, "err=%d", err);

    n2 = lio_fs_getxattr(fs, NULL, p[0], tape, b2, max);   //** None of these can change the file
    q = "junk"; err = lio_fs_setxattr(fs, NULL, p[0], tape, q, strlen(q), 0); check("one that isn't valid is EINVAL: junk", err == -EINVAL, "err=%d", err);
    q = "n_keys=2\nsystem.owner=x\nsystem.exnode=1\nab"; err = lio_fs_setxattr(fs, NULL, p[0], tape, q, strlen(q), 0); check("   a size that isn't a number", err == -EINVAL, "err=%d", err);
    q = "n_keys=2\nsystem.owner=1\nsystem.exnode=2000000000\nab"; err = lio_fs_setxattr(fs, NULL, p[0], tape, q, strlen(q), 0); check("   a size past the end", err == -EINVAL, "err=%d", err);
    q = "n_keys=2\nsystem.owner=1\nsystem.exnode=5\na[x]\n\n"; err = lio_fs_setxattr(fs, NULL, p[0], tape, q, strlen(q), 0); check("   an exnode without a view", err == -EINVAL, "err=%d", err);
    err = lio_fs_setxattr(fs, NULL, p[0], tape, b, 12, 0); check("   cut off in the header", err == -EINVAL, "err=%d", err);
    memset(b, 0, max); n = lio_fs_getxattr(fs, NULL, p[0], tape, b, max); check("   and the file's the same", (n > 0) && (n == n2) && !memcmp(b, b2, n), "n=%d was %d", n, n2);

    err = lio_fs_setxattr(fs, NULL, p[0], "lfs.usr1", out, strlen(out), 0);
    dt = apr_time_now(); n = lio_fs_setxattr(fs, NULL, p[0], "user.x", "1", 1, 0); dt = apr_time_now() - dt;
    check("setting lfs.usr1 doesn't keep the lock either", (err == 0) && (n == 0) && (dt < apr_time_from_sec(2)), "err=%d then %d after %d ms", err, n, (int)apr_time_as_msec(dt));
    {   //** lfs.usr1 writes the dump as the client's user, so only it and root can use it
        lio_os_authz_local_t *other = lio_fs_new_os_authz_local(fs, uid+100000, getgid()); struct stat sb; int e2;
        unlink(out); err = lio_fs_setxattr(fs, other, p[0], "lfs.usr1", out, strlen(out), 0); e2 = stat(out, &sb);
        n = lio_fs_getxattr(fs, other, p[0], "lfs.usr1", b, 8);
        check("   another user can't set or get lfs.usr1", (err == -EPERM) && (e2 != 0) && (n == -EPERM), "set=%d dump %s get=%d", err, (e2 == 0) ? "written" : "not written", n);
        lio_fs_destroy_os_authz_local(fs, other);
    }

    lio_fs_destroy(fs);

    for (i=0; i<4; i++) lio_fs_object_remove(fs0, NULL, p[i], OS_OBJECT_FILE_FLAG);
    lio_fs_rmdir(fs0, NULL, d); lio_fs_destroy(fs0); unlink(acl); unlink(ini); unlink(out); free(b); free(b2);
    check("   removed", lio_exists(t.lc, t.creds, d) == 0, "type=%d", lio_exists(t.lc, t.creds, d));
    RESULT();
}

//** --- chmod and chown with perms_override, which follow the Linux rules.  Only the owner or root can change the mode, only
//** root the owner, and the owner can only use a group it's in.  It used to let anyone chown any file, even without access,
//** and the attribute with the owner and mode could be set directly.  The users are made up.  Nothing here needs root
static void ow_is(lio_fs_t *fs, const char *msg, int got, int want, const char *p, int uid, int gid, int mode)    //** Checks the return code and then stat()
{
    struct stat sb; int e; memset(&sb, 0, sizeof(sb)); e = lio_fs_stat(fs, NULL, p, &sb, NULL, 0, 0);
    check(msg, (got == want) && (e == 0) && ((int)sb.st_uid == uid) && ((int)sb.st_gid == gid) && ((int)sb.st_mode == mode), "returned %d not %d.  Now %d:%d %o not %d:%d %o", got, want, (int)sb.st_uid, (int)sb.st_gid, (int)sb.st_mode, uid, gid, mode);
}
static void fs_owner()
{
    char d[1100], p[6][1200], acl[4200], ini[4200]; const char *nm[6] = { "f", "ro", "none", "plain", "link", "dir" }, *pa = "user.rt.perms"; FILE *fp; lio_fs_t *fs0, *fs; tbx_inip_hint_t *h;
    int i, n, e, uid = getuid(), gid = getgid(), far = gid + 300000; gid_t gl[256]; lio_os_authz_local_t *me, *wr, *rd, *no, *root;

    snprintf(d, sizeof(d), "%s.owner", t.path); for (i=0; i<6; i++) snprintf(p[i], sizeof(p[i]), "%s/%s", d, nm[i]);
    snprintf(acl, sizeof(acl), "%s/owner_%d.acl", ht_env("HT_WORK", "."), getpid()); snprintf(ini, sizeof(ini), "%s/owner_%d.ini", ht_env("HT_WORK", "."), getpid());
    fp = fopen(acl, "w"); fprintf(fp, "[path_acl_default]\nother = rw\naccount = rt_owner_nobody\n\n");
    fprintf(fp, "[path_acl]\nprefix = %s\naccount = rt_owner_nobody\nperms_override = 1\nuid(rw) = 0\nuid(rw) = %d\nuid(rw) = %d\nuid(r) = %d\n\n[path_acl]\nprefix = %s\naccount = rt_owner_nobody\nuid(rw) = %d\n", d, uid, uid+100000, uid+100001, p[3], uid); fclose(fp);
    fp = fopen(ini, "w"); fprintf(fp, "[rt_owner_lfs]\nauthz = rt_owner_az\nchown_errno = %d\n\n[rt_owner_az]\ntype = path_acl\nfile = %s\ncheck_interval = 600\nacl_namespace = user.rt\n", ENOSYS, acl); fclose(fp);
    h = tbx_inip_hint_new(TBX_INIP_HINT_MERGE, ini, 0, NULL, 0, NULL); tbx_inip_hint_apply(t.lc->ifd, h); tbx_inip_hint_destroy(h);
    fs0 = lio_fs_create(t.lc->ifd, "lfs", t.lc, getuid(), getgid()); lio_fs_mkdir(fs0, NULL, d, 0700);
    fs = lio_fs_create(t.lc->ifd, "rt_owner_lfs", t.lc, getuid(), getgid());
    me = lio_fs_new_os_authz_local(fs, uid, gid); wr = lio_fs_new_os_authz_local(fs, uid+100000, far); rd = lio_fs_new_os_authz_local(fs, uid+100001, far); no = lio_fs_new_os_authz_local(fs, uid+100002, far); root = lio_fs_new_os_authz_local(fs, 0, 0);

    e = lio_fs_mknod(fs, me, p[0], S_IFREG|0644, 0); ow_is(fs, "a new file's owned by who made it", e, 0, p[0], uid, gid, 0100644);
    e = lio_fs_mkdir(fs, NULL, p[5], 0755); ow_is(fs, "   also when the user isn't given", e, 0, p[5], uid, gid, 0040755);
    e = lio_fs_chmod(fs, me, p[0], S_IFREG|0640); ow_is(fs, "the owner can chmod", e, 0, p[0], uid, gid, 0100640);
    e = lio_fs_chmod(fs, me, p[0], 0600); ow_is(fs, "   without the file type it's still a file", e, 0, p[0], uid, gid, 0100600);
    e = lio_fs_chmod(fs, wr, p[0], 0666); ow_is(fs, "   EPERM for someone who can write it", e, -EPERM, p[0], uid, gid, 0100600);
    e = lio_fs_chmod(fs, rd, p[0], 0666); ow_is(fs, "   EACCES for someone who can read it", e, -EACCES, p[0], uid, gid, 0100600);
    e = lio_fs_chown(fs, me, p[0], 0, -1); ow_is(fs, "the owner can't give it to root", e, -EPERM, p[0], uid, gid, 0100600);
    e = lio_fs_chown(fs, me, p[0], uid+100000, -1); ow_is(fs, "   or anyone else", e, -EPERM, p[0], uid, gid, 0100600);
    e = lio_fs_chown(fs, me, p[0], uid, gid); ow_is(fs, "   but can set what it has", e, 0, p[0], uid, gid, 0100600);
    e = lio_fs_chown(fs, me, p[0], -1, far); ow_is(fs, "   EPERM for a group it isn't in", e, -EPERM, p[0], uid, gid, 0100600);
    n = getgroups(256, gl); for (i=0; i<n; i++) if ((int)gl[i] != gid) break;
    if (i < n) { e = lio_fs_chown(fs, me, p[0], -1, gl[i]); ow_is(fs, "   a group it's in works", e, 0, p[0], uid, gl[i], 0100600); lio_fs_chown(fs, me, p[0], -1, gid); } else { printf("  not in a 2nd group so changing to it isn't tested\n"); }
    e = lio_fs_chown(fs, wr, p[0], uid+100000, -1); ow_is(fs, "someone who can write it can't take it", e, -EPERM, p[0], uid, gid, 0100600);
    e = lio_fs_chown(fs, rd, p[0], uid+100001, -1); ow_is(fs, "   or someone who can read it", e, -EACCES, p[0], uid, gid, 0100600);
    e = lio_fs_chown(fs, no, p[0], uid+100002, -1); ow_is(fs, "   or someone without access", e, -EACCES, p[0], uid, gid, 0100600);

    e = lio_fs_chmod(fs, me, p[0], 06755); ow_is(fs, "the owner can make it setuid and setgid", e, 0, p[0], uid, gid, 0106755);
    e = lio_fs_chown(fs, root, p[0], 0, far); ow_is(fs, "root can chown and that clears them", e, 0, p[0], 0, far, 0100755);
    e = lio_fs_chmod(fs, me, p[0], 04755); ow_is(fs, "   the old owner can't set them again", e, -EPERM, p[0], 0, far, 0100755);
    e = lio_fs_chmod(fs, root, p[0], 06775); ow_is(fs, "   root can", e, 0, p[0], 0, far, 0106775);
    e = lio_fs_chmod(fs, wr, p[0], 04777); ow_is(fs, "a writer can't change anything else along with them", e, -EPERM, p[0], 0, far, 0106775);
    e = lio_fs_chmod(fs, wr, p[0], 0775); ow_is(fs, "   but can clear them, which the kernel does for a write", e, 0, p[0], 0, far, 0100775);
    lio_fs_chown(fs, root, p[0], uid, far); e = lio_fs_chmod(fs, me, p[0], 02755); ow_is(fs, "setgid's dropped if the owner isn't in the group", e, 0, p[0], uid, far, 0100755);
    lio_fs_chmod(fs, root, p[5], 02755); e = lio_fs_chown(fs, root, p[5], 0, -1); ow_is(fs, "a directory keeps setgid through a chown", e, 0, p[5], 0, gid, 0042755);

    e = lio_fs_setxattr(fs, me, p[0], pa, "0:0:o104755", 12, 0); ow_is(fs, "the owner can't set the attribute itself", e, -EPERM, p[0], uid, far, 0100755);
    e = lio_fs_removexattr(fs, me, p[0], pa); ow_is(fs, "   or remove it", e, -EPERM, p[0], uid, far, 0100755);
    lio_fs_mknod(fs, me, p[3], S_IFREG|0644, 0); e = lio_fs_setxattr(fs, me, p[3], pa, "0:0:o104755", 12, 0); check("   or set it where it isn't used", e == -EPERM, "returned %d", e);
    e = lio_fs_setxattr(fs, root, p[0], pa, "0:0:o100644", 12, 0); ow_is(fs, "   root can", e, 0, p[0], 0, 0, 0100644);
    e = lio_fs_setxattr(fs, me, p[0], "user.other", "1", 1, 0); check("   other attributes still work", e == 0, "returned %d", e);

    lio_fs_symlink(fs0, NULL, p[0], p[4]); e = lio_fs_chown(fs, root, p[4], uid, gid); ow_is(fs, "chown of a symlink leaves what it points to alone", e, -ENOSYS, p[0], 0, 0, 0100644);
    e = lio_fs_chown(fs, root, p[3], 0, 0); n = lio_fs_chmod(fs, me, p[3], 0755); i = lio_fs_exists(fs, p[3]);
    check("without perms_override chown isn't supported and chmod sets the exec bit", (e == -ENOSYS) && (n == 0) && (i & OS_OBJECT_EXEC_FLAG), "chown=%d chmod=%d type=%d", e, n, i);
    e = lio_fs_chown(fs, root, p[2], 0, 0); check("a missing file is ENOENT", e == -ENOENT, "returned %d", e);

    //** Now files made by opening them.  i is which user and n the flags
    char o[7][1200], v[64]; void *vp; int vs, wm = LIO_WRITE_MODE|LIO_CREATE_MODE; lio_fd_t *f; for (i=0; i<7; i++) snprintf(o[i], sizeof(o[i]), "%s/open%d", d, i);
    #define OW_OPEN(ug, path, flags) ({ f = lio_fs_open(fs, ug, path, flags); e = (f) ? 0 : -errno; if (f) lio_fs_close(fs, f); e; })
    OW_OPEN(me, o[0], wm); ow_is(fs, "a file made by opening it is owned by who made it", e, 0, o[0], uid, gid, 0100666);
    e = lio_fs_chmod(fs, me, o[0], 0600); ow_is(fs, "   and they can chmod it", e, 0, o[0], uid, gid, 0100600);
    OW_OPEN(wr, o[0], wm|LIO_TRUNCATE_MODE); ow_is(fs, "   someone else opening it with O_CREAT doesn't change that", e, 0, o[0], uid, gid, 0100600);
    OW_OPEN(wr, o[1], wm|LIO_EXCL_MODE); ow_is(fs, "   with O_EXCL by another user", e, 0, o[1], uid+100000, far, 0100666);
    OW_OPEN(me, o[1], wm|LIO_EXCL_MODE); ow_is(fs, "   O_EXCL on one that's there fails", e, -EEXIST, o[1], uid+100000, far, 0100666);
    OW_OPEN(NULL, o[2], wm); ow_is(fs, "   when the user isn't given", e, 0, o[2], uid, gid, 0100666);
    OW_OPEN(me, o[3], wm|LIO_EXEC_MODE); ow_is(fs, "   an executable one", e, 0, o[3], uid, gid, 0100777);
    lio_fs_symlink(fs0, NULL, o[5], o[4]); OW_OPEN(wr, o[4], wm); ow_is(fs, "   through a broken link", e, 0, o[5], uid+100000, far, 0100666);
    OW_OPEN(rd, o[6], wm); check("   someone who can't make it is EACCES", (e == -EACCES) && (lio_fs_exists(fs, o[6]) == 0), "returned %d", e);
    //** With a mode, and then copies.  It's looked up since older libraries don't have it
    lio_fd_t *(*om)(lio_fs_t *, lio_os_authz_local_t *, const char *, int, mode_t) = dlsym(RTLD_DEFAULT, "lio_fs_open_mode"); char c[6][1200], loc[4200]; struct stat lsb; int k;
    #define OW_MODE(ug, path, flags, m) ({ f = (om) ? om(fs, ug, path, flags, m) : NULL; e = (f) ? 0 : -errno; if (f) lio_fs_close(fs, f); e; })
    for (i=0; i<6; i++) snprintf(c[i], sizeof(c[i]), "%s/mode%d", d, i);
    OW_MODE(me, c[0], wm, 0640); ow_is(fs, "a file made with a mode has it", e, 0, c[0], uid, gid, 0100640);
    OW_MODE(wr, c[0], wm, 0777); ow_is(fs, "   it's ignored for one that's there", e, 0, c[0], uid, gid, 0100640);
    OW_MODE(wr, c[1], wm, 0700); ow_is(fs, "   an executable one", e, 0, c[1], uid+100000, far, 0100700); k = lio_fs_exists(fs, c[1]); check("   its exec bit is set", (k & OS_OBJECT_EXEC_FLAG) != 0, "type=%d", k);
    OW_MODE(me, c[2], wm|LIO_EXEC_MODE, 0600); ow_is(fs, "   the mode picks the exec bit", e, 0, c[2], uid, gid, 0100600); k = lio_fs_exists(fs, c[2]); check("   it isn't set", (k & OS_OBJECT_EXEC_FLAG) == 0, "type=%d", k);
    snprintf(loc, sizeof(loc), "%s/owner_%d.local", ht_env("HT_WORK", "."), getpid()); fp = fopen(loc, "w"); fprintf(fp, "owner test\n"); fclose(fp); chmod(loc, 04750);
    e = lio_fs_copy(fs, wr, 0, loc, 1, c[3], -1, 0, 0, NULL); ow_is(fs, "a copy of a local file is owned by who made it with its rwx bits", e, 0, c[3], uid+100000, far, 0100750);
    lio_fs_chmod(fs, wr, c[3], 0640); e = lio_fs_copy(fs, me, 1, c[3], 1, c[4], -1, 0, 0, NULL); ow_is(fs, "   a copy of an LStore file", e, 0, c[4], uid, gid, 0100640);
    chmod(loc, 0600); e = lio_fs_copy(fs, wr, 0, loc, 1, c[4], -1, 0, 0, NULL); ow_is(fs, "   copying over one that's there leaves them alone", e, 0, c[4], uid, gid, 0100640);
    unlink(loc); e = lio_fs_copy(fs, me, 1, c[4], 0, loc, -1, 0, 0, NULL); k = stat(loc, &lsb); check("   copying to a local file still works", (e == 0) && (k == 0) && (lsb.st_size == 11), "copy=%d stat=%d", e, k); unlink(loc);
    for (i=0; i<5; i++) lio_fs_object_remove(fs0, NULL, c[i], OS_OBJECT_FILE_FLAG);
    lio_fs_object_remove(fs0, NULL, p[3], OS_OBJECT_FILE_FLAG); OW_OPEN(me, p[3], wm); vp = v; vs = sizeof(v); n = lio_getattr(t.lc, t.creds, p[3], NULL, (char *)pa, &vp, &vs);
    check("   nothing's stored where perms_override isn't on", (e == 0) && ((n != OP_STATE_SUCCESS) || (vs <= 0)), "open=%d size=%d", e, vs);
    lio_fs_object_remove(fs0, NULL, o[4], OS_OBJECT_SYMLINK_FLAG); for (i=0; i<7; i++) if ((i != 4) && (i != 6)) lio_fs_object_remove(fs0, NULL, o[i], OS_OBJECT_FILE_FLAG);

    lio_os_authz_local_t *u[5] = { me, wr, rd, no, root }; for (i=0; i<5; i++) { lio_fs_hint_release(fs, u[i]); lio_fs_destroy_os_authz_local(fs, u[i]); }
    lio_fs_destroy(fs); lio_fs_object_remove(fs0, NULL, p[4], OS_OBJECT_SYMLINK_FLAG); lio_fs_object_remove(fs0, NULL, p[0], OS_OBJECT_FILE_FLAG); lio_fs_object_remove(fs0, NULL, p[3], OS_OBJECT_FILE_FLAG); lio_fs_rmdir(fs0, NULL, p[5]); lio_fs_rmdir(fs0, NULL, d); lio_fs_destroy(fs0); unlink(acl); unlink(ini);
    check("   removed", lio_exists(t.lc, t.creds, d) == 0, "type=%d", lio_exists(t.lc, t.creds, d));
    RESULT();
}

//** --- Threads opening the same missing file with O_CREAT at once.  Without O_EXCL they all get it, like open(), even
//** though only one of them makes it.  Before, the others failed with EEXIST.  With O_EXCL only one gets it and the
//** rest get EEXIST.
#define CR_T 8
static pthread_barrier_t cr_bar;
static int cr_flags, cr_err[CR_T];
static void *cr_open(void *a) { long me = (long)a; lio_fd_t *fd; pthread_barrier_wait(&cr_bar); cr_err[me] = open_st(t.path, cr_flags, &fd); if (fd) fclose_lio(fd); return(NULL); }
static void creat_race(int rounds)
{
    struct { const char *what; int flags, excl; } c[] = {
        { "O_WRONLY|O_CREAT", lio_open_flags(O_WRONLY|O_CREAT, 0644), 0 },
        { "O_RDWR|O_CREAT|O_TRUNC", lio_open_flags(O_RDWR|O_CREAT|O_TRUNC, 0644), 0 },
        { "lio_fopen_flags(a)", lio_fopen_flags("a"), 0 },
        { "O_WRONLY|O_CREAT|O_EXCL", lio_open_flags(O_WRONLY|O_CREAT|O_EXCL, 0644), 1 } };
    pthread_t th[CR_T]; int i, k, r, nok, nbad, other, want;

    printf("  %d threads opening a missing file at once, %d rounds\n", CR_T, rounds);
    for (i=0; i<(int)(sizeof(c)/sizeof(c[0])); i++) {
        cr_flags = c[i].flags; nbad = other = 0; want = (c[i].excl) ? 1 : CR_T;
        for (r=0; r<rounds; r++) {
            rm_file(); pthread_barrier_init(&cr_bar, NULL, CR_T);
            for (k=0; k<CR_T; k++) pthread_create(&th[k], NULL, cr_open, (void *)(long)k);
            for (k=0; k<CR_T; k++) pthread_join(th[k], NULL);
            pthread_barrier_destroy(&cr_bar);
            for (nok=0, k=0; k<CR_T; k++) { if (cr_err[k] == 0) { nok++; } else if (cr_err[k] != -EEXIST) { other++; } }
            if (nok != want) nbad++;
        }
        check(c[i].what, (nbad == 0) && (other == 0), "%d of %d rounds didn't have %d open(s) work, %d other errors", nbad, rounds, want, other);
    }
    rm_file();
    RESULT();
}

//** --- The file position, like Linux.  lio_read() and lio_write() with an offset, and lio_read_ex() and lio_write_ex(),
//** leave it alone, like pread() and pwrite().  Without an offset they use it and move it, and threads sharing a handle
//** each get their own range, so all the writes land and no read gets what another did.  Each record says which thread
//** wrote it and its number.  A write to a handle that can't write leaves the position alone, and so does a read from
//** one that can't read.  A negative size or length is EINVAL, and so is an lio_write_ex() range longer than its buffer.
//** lio_read_ex() reads what fits.  Neither aborts with the work queue.  With and without the work queue, on a file in
//** the metadata and one in the segment.
#define FP_T 4
#define FP_N 500
#define FP_LEN 64
static lio_fd_t *fp_fd;
static int fp_bad[FP_T], fp_seen[FP_T][FP_N];
static int fp_count(const char *r) { long t, i; if ((sscanf(r, "%ld %ld", &t, &i) != 2) || (t < 0) || (t >= FP_T) || (i < 0) || (i >= FP_N)) return(0); __atomic_add_fetch(&fp_seen[t][i], 1, __ATOMIC_RELAXED); return(1); }
static void *fp_writer(void *a) { long t = (long)a, i; char r[FP_LEN]; for (i=0; i<FP_N; i++) { memset(r, 'a'+t, FP_LEN); snprintf(r, 16, "%ld %04ld", t, i); r[strlen(r)] = 'a'+t; if (lio_write(fp_fd, r, FP_LEN, -1, NULL) != FP_LEN) fp_bad[t]++; } return(NULL); }
static void *fp_reader(void *a) { long t = (long)a; int k; char r[FP_LEN]; while ((k = lio_read(fp_fd, r, FP_LEN, -1, NULL)) > 0) if ((k != FP_LEN) || !fp_count(r)) fp_bad[t]++; if (k < 0) fp_bad[t]++; return(NULL); }
static long fp_wrong() { long t, i, w = 0; for (t=0; t<FP_T; t++) for (i=0; i<FP_N; i++) if (fp_seen[t][i] != 1) w++; return(w); }
static void fd_pos()
{
    ex_off_t sizes[] = { 5000, 3*MI }, sz, p, e, total = FP_T*FP_N*FP_LEN; int i, w, n, k, nbad; long wrong; lio_fd_t *fd; char b[256], *all;
    ex_tbx_iovec_t ex[2]; tbx_tbuf_t tb; tbx_iovec_t v[2]; pthread_t th[FP_T]; lio_fd_t *rfd;
    #define AT(what, call, want_n, want_p) do { n = (call); p = lio_tell(fd); check(what, (n == (want_n)) && (p == (want_p)), "returned %d, position " XOT ", want %d and " XOT, n, p, (int)(want_n), (ex_off_t)(want_p)); } while (0)

    for (i=0; i<2; i++) for (w=0; w<2; w++) {
        sz = sizes[i]; printf("  %" PRId64 " byte file, %s\n", sz, w ? "work queue" : "no work queue");
        memset(b, 'B', sizeof(b)); v[0].iov_base = b; v[0].iov_len = 40; v[1].iov_base = b+40; v[1].iov_len = 60;
        fill('A', sz); fd = fopen_lio("r+"); if (w) lio_wq_enable(fd, 64); lio_seek(fd, 10, SEEK_SET);
        AT("   lio_write() at an offset leaves the position alone", lio_write(fd, b, 3, sz+100, NULL), 3, 10);
        AT("   lio_read() at an offset", lio_read(fd, b, 5, 2, NULL), 5, 10);
        AT("   lio_writev() at an offset", lio_writev(fd, v, 2, 100, 20, NULL), 100, 10);
        AT("   lio_readv() at an offset", lio_readv(fd, v, 2, 100, 30, NULL), 100, 10);
        ex_iovec_single(&ex[0], 40, 50); ex_iovec_single(&ex[1], 200, 50); tbx_tbuf_single(&tb, 100, b);
        AT("   lio_write_ex() with 2 ranges", lio_write_ex(fd, 2, ex, &tb, 0, NULL), 100, 10);
        AT("   lio_read_ex() with 2 ranges", lio_read_ex(fd, 2, ex, &tb, 0, NULL), 100, 10);
        ex_iovec_single(&ex[0], 300, 64); tbx_tbuf_single(&tb, 64, b);
        AT("   lio_write_ex() with 1 range, which the work queue takes", lio_write_ex(fd, 1, ex, &tb, 0, NULL), 64, 10);
        AT("   lio_read_ex() with 1 range", lio_read_ex(fd, 1, ex, &tb, 0, NULL), 64, 10);
        AT("   lio_read() at the position uses it and moves it", lio_read(fd, b, 5, -1, NULL), 5, 15);
        AT("   lio_write() at the position", lio_write(fd, b, 5, -1, NULL), 5, 20);
        AT("   lio_readv() at the position", lio_readv(fd, v, 2, 100, -1, NULL), 100, 120);
        AT("   lio_writev() at the position", lio_writev(fd, v, 2, 100, -1, NULL), 100, 220);
        AT("   lio_read() of -5 bytes is EINVAL", lio_read(fd, b, -5, -1, NULL), -EINVAL, 220);
        AT("   lio_write() of -5 bytes", lio_write(fd, b, -5, -1, NULL), -EINVAL, 220);
        AT("   lio_readv() of -5 bytes", lio_readv(fd, v, 2, -5, -1, NULL), -EINVAL, 220);
        AT("   lio_writev() of -5 bytes", lio_writev(fd, v, 2, -5, -1, NULL), -EINVAL, 220);
        ex_iovec_single(&ex[0], 0, 50); ex_iovec_single(&ex[1], 100, -10); tbx_tbuf_single(&tb, 100, b);
        AT("   lio_read_ex() with a length of -10", lio_read_ex(fd, 2, ex, &tb, 0, NULL), -EINVAL, 220);
        AT("   lio_write_ex() with a length of -10", lio_write_ex(fd, 2, ex, &tb, 0, NULL), -EINVAL, 220);
        e = lio_size(fd); lio_seek(fd, e, SEEK_SET);
        AT("   lio_read() at the end returns 0", lio_read(fd, b, 5, -1, NULL), 0, e);
        lio_seek(fd, e+50, SEEK_SET);
        AT("   lio_read() past the end", lio_read(fd, b, 5, -1, NULL), 0, e+50);
        CLOSE_OK("   close", fd);

        fill('A', sz); fd = fopen_lio("r"); if (w) lio_wq_enable(fd, 64); lio_seek(fd, 10, SEEK_SET);
        AT("   lio_write() to a read only handle fails and leaves it alone", lio_write(fd, b, 5, -1, NULL), -EBADF, 10);
        AT("   lio_writev()", lio_writev(fd, v, 2, 100, -1, NULL), -EBADF, 10);
        ex_iovec_single(&ex[0], 0, 64); tbx_tbuf_single(&tb, 64, b);
        AT("   lio_write_ex()", lio_write_ex(fd, 1, ex, &tb, 0, NULL), -EBADF, 10);
        ex_iovec_single(&ex[0], 0, 200);
        AT("   lio_write_ex() longer than its buffer is still EBADF, like Linux", lio_write_ex(fd, 1, ex, &tb, 0, NULL), -EBADF, 10);
        CLOSE_OK("   close", fd);
        fd = fopen_lio("r"); check_bytes("   the data", fd, 0, sz, 'A'); fclose_lio(fd);

        //** A write only handle can't read, like read() on O_WRONLY.  A reader still can when the queue was made by it
        fill('A', sz); fd = fopen_lio("w"); if (w) lio_wq_enable(fd, 64); memset(b, 'W', sizeof(b)); lio_write(fd, b, 100, 0, NULL); lio_seek(fd, 10, SEEK_SET);
        AT("   lio_read() from a write only handle is EBADF and leaves it alone", lio_read(fd, b, 5, -1, NULL), -EBADF, 10);
        AT("   lio_read() of 0 bytes", lio_read(fd, b, 0, 0, NULL), -EBADF, 10);
        AT("   lio_readv()", lio_readv(fd, v, 2, 100, 0, NULL), -EBADF, 10);
        ex_iovec_single(&ex[0], 0, 64); tbx_tbuf_single(&tb, 64, b);
        AT("   lio_read_ex()", lio_read_ex(fd, 1, ex, &tb, 0, NULL), -EBADF, 10);
        rfd = fopen_lio("r"); if (w) lio_wq_enable(rfd, 64); memset(b, 0, sizeof(b));
        n = lio_read_ex(rfd, 1, ex, &tb, 0, NULL); check("   a read only handle on the same file can", (n == 64) && (b[0] == 'W') && (b[63] == 'W'), "returned %d b[0]=%d", n, b[0]);
        fclose_lio(rfd); CLOSE_OK("   close", fd);

        //** A range longer than the buffer.  A write is EINVAL and stores nothing.  A read gets what fits
        fill('A', sz); fd = fopen_lio("r+"); if (w) lio_wq_enable(fd, 64);
        memset(b, 'C', 100); ex_iovec_single(&ex[0], 1000, 200); tbx_tbuf_single(&tb, 100, b);
        n = lio_write_ex(fd, 1, ex, &tb, 0, NULL); check("   lio_write_ex() of 200 bytes from a 100 byte buffer is EINVAL", n == -EINVAL, "returned %d", n);
        ex_iovec_single(&ex[0], 1000, 50); n = lio_write_ex(fd, 1, ex, &tb, 60, NULL); check("   50 bytes from 60 into it", n == -EINVAL, "returned %d", n);
        n = lio_write_ex(fd, 1, ex, &tb, 200, NULL); check("   a buffer offset past its end", n == -EINVAL, "returned %d", n);
        n = lio_write_ex(fd, 1, ex, &tb, 50, NULL); check("   50 bytes from 50, which fit", n == 50, "returned %d", n);
        memset(b, 0, 100); ex_iovec_single(&ex[0], 1000, 200); n = lio_read_ex(fd, 1, ex, &tb, 0, NULL);
        check("   lio_read_ex() of 200 bytes into it gets what fits", (n == 100) && (b[0] == 'C') && (b[49] == 'C') && (b[50] == 'A'), "returned %d b[0]=%d b[50]=%d", n, b[0], b[50]);
        CLOSE_OK("   close", fd);
        fd = fopen_lio("r"); check_bytes("   only the write that fit was stored", fd, 1000, 50, 'C'); check_bytes("   and nothing after it", fd, 1050, 200, 'A'); fclose_lio(fd);

        fill('A', sz); memset(fp_bad, 0, sizeof(fp_bad)); memset(fp_seen, 0, sizeof(fp_seen));
        fp_fd = fopen_lio("r+"); if (w) lio_wq_enable(fp_fd, 64); lio_seek(fp_fd, sz, SEEK_SET);
        for (k=0; k<FP_T; k++) pthread_create(&th[k], NULL, fp_writer, (void *)(long)k);
        for (k=0; k<FP_T; k++) pthread_join(th[k], NULL);
        p = lio_tell(fp_fd); CLOSE_OK("   close", fp_fd);
        for (k=0, nbad=0; k<FP_T; k++) nbad += fp_bad[k];
        check("   4 threads writing through one handle", (nbad == 0) && (p == sz+total), "failed writes=%d position=" XOT " want " XOT, nbad, p, sz+total);
        all = malloc(total); fd = fopen_lio("r"); n = lio_read(fd, all, total, sz, NULL); e = lio_size(fd); fclose_lio(fd);
        for (k=0, wrong=0; k+FP_LEN<=n; k+=FP_LEN) if (!fp_count(all+k)) wrong++;
        free(all);
        check("      every record there once", (n == total) && (e == sz+total) && (wrong == 0) && (fp_wrong() == 0), "read=%d size=" XOT " pieces that aren't records=%ld records not there once=%ld", n, e, wrong, fp_wrong());

        memset(fp_bad, 0, sizeof(fp_bad)); memset(fp_seen, 0, sizeof(fp_seen));
        fp_fd = fopen_lio("r"); if (w) lio_wq_enable(fp_fd, 64); lio_seek(fp_fd, sz, SEEK_SET);
        for (k=0; k<FP_T; k++) pthread_create(&th[k], NULL, fp_reader, (void *)(long)k);
        for (k=0; k<FP_T; k++) pthread_join(th[k], NULL);
        p = lio_tell(fp_fd); CLOSE_OK("   close", fp_fd);
        for (k=0, nbad=0; k<FP_T; k++) nbad += fp_bad[k];
        check("   4 threads reading through one handle", (nbad == 0) && (p == sz+total) && (fp_wrong() == 0), "bad reads=%d position=" XOT " want " XOT " records read more than once or not at all=%ld", nbad, p, sz+total, fp_wrong());
    }
    rm_file();
    RESULT();
}

static void fail_test() { fail_stream(); fail_meta(); fail_tier(); printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail); }

int main(int argc, char **argv)
{
    char *mode; int n;
    lio_init(&argc, &argv);
    if (argc < 3) { fprintf(stderr, "usage: race_test LIO_COMMON_OPTIONS path mode [n]\n"); return(1); }
    t = lio_path_resolve(lio_gc->auto_translate, argv[1]);
    mode = argv[2];
    n = (argc > 3) ? atoi(argv[3]) : 0;
    setvbuf(stdout, NULL, _IOLBF, 0);
    srandom(getpid());
    if (!strcmp(mode, "flush")) { flush_test(n ? n : 50, 0); flush_test(n ? n : 50, 1); wait_us = 100000; flush_test(n ? n : 50, 1); }
    else if (!strcmp(mode, "stream")) { stream_seq(); stream_conc(n ? n : 10); }
    else if (!strcmp(mode, "paths")) stream_paths();
    else if (!strcmp(mode, "stress")) stream_stress(n ? n : 20);
    else if (!strcmp(mode, "flushempty")) flush_empty(n ? n : 20);
    else if (!strcmp(mode, "truncread")) trunc_read(n ? n : 15);
    else if (!strcmp(mode, "wqmode")) wq_mode();
    else if (!strcmp(mode, "seekend")) seek_end();
    else if (!strcmp(mode, "seekcur")) seek_cur(n ? n : 16);
    else if (!strcmp(mode, "wqclose")) wq_close(20, n);
    else if (!strcmp(mode, "wqboff")) wq_boff();
    else if (!strcmp(mode, "copyempty")) copy_empty(n);
    else if (!strcmp(mode, "wqlimit")) wq_limit();
    else if (!strcmp(mode, "append")) { append_test(1); append_test(n ? n : 4); }
    else if (!strcmp(mode, "trunc")) trunc_test(20, n ? n : 8);
    else if (!strcmp(mode, "fail")) fail_test();
    else if (!strcmp(mode, "tierfail")) { fail_tier(); printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail); }
    else if (!strcmp(mode, "copyfail")) { fail_copy(); printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail); }
    else if (!strcmp(mode, "starve")) starve(n ? n : 8, 45);
    else if (!strcmp(mode, "copystress")) copy_stress(n ? n : 20);
    else if (!strcmp(mode, "copymd")) copy_md(n ? n : 20);
    else if (!strcmp(mode, "wqofd")) wq_ofd();
    else if (!strcmp(mode, "truncz")) trunc_garbage(n ? n : 4);
    else if (!strcmp(mode, "apptrunc")) append_trunc(n ? n : 4);
    else if (!strcmp(mode, "pastend")) past_end();
    else if (!strcmp(mode, "pastseg")) past_seg();
    else if (!strcmp(mode, "iovbad")) iov_bad();
    else if (!strcmp(mode, "tbufset")) tbuf_set();
    else if (!strcmp(mode, "tbufnext")) tbuf_next();
    else if (!strcmp(mode, "rexeof")) read_ex_eof();
    else if (!strcmp(mode, "appfail")) append_fail();
    else if (!strcmp(mode, "deleted")) fail_deleted();
    else if (!strcmp(mode, "cpsrc")) cp_src();
    else if (!strcmp(mode, "l2lerr")) l2l_err();
    else if (!strcmp(mode, "wqshut")) wq_shut();
    else if (!strcmp(mode, "bigio")) big_io(n);
    else if (!strcmp(mode, "segtool")) seg_tool();
    else if (!strcmp(mode, "tiertrunc")) tier_trunc();
    else if (!strcmp(mode, "cpbad")) cp_bad();
    else if (!strcmp(mode, "maxsize")) max_size((argc > 3) ? atoll(argv[3]) : 0);
    else if (!strcmp(mode, "tierflip")) tier_flip(n ? n : 20);
    else if (!strcmp(mode, "fifopos")) fifo_pos();
    else if (!strcmp(mode, "cpleak")) cp_leak(n ? n : 5);
    else if (!strcmp(mode, "cpexec")) cp_exec();
    else if (!strcmp(mode, "fifoerr")) fifo_err();
    else if (!strcmp(mode, "fifoopen")) fifo_open();
    else if (!strcmp(mode, "shutdirty")) shut_dirty();
    else if (!strcmp(mode, "tbufbig")) tbuf_big();
    else if (!strcmp(mode, "mkexec")) mk_exec();
    else if (!strcmp(mode, "fifobad")) fifo_bad();
    else if (!strcmp(mode, "tbufskip")) tbuf_skip();
    else if (!strcmp(mode, "tierattrs")) tier_attrs();
    else if (!strcmp(mode, "negtrunc")) neg_trunc();
    else if (!strcmp(mode, "zerowrite")) zero_write();
    else if (!strcmp(mode, "openflags")) open_flags();
    else if (!strcmp(mode, "creatrace")) creat_race(n ? n : 50);
    else if (!strcmp(mode, "fifothread")) fifo_thread();
    else if (!strcmp(mode, "flockabort")) flock_abort();
    else if (!strcmp(mode, "fifononblock")) fifo_nonblock();
    else if (!strcmp(mode, "fifofs")) fifo_fs();
    else if (!strcmp(mode, "fifoespipe")) fifo_espipe();
    else if (!strcmp(mode, "openacl")) open_acl();
    else if (!strcmp(mode, "brokenlink")) broken_link();
    else if (!strcmp(mode, "dupseg")) dup_seg();
    else if (!strcmp(mode, "aclbad")) acl_bad();
    else if (!strcmp(mode, "aclattr")) acl_attr();
    else if (!strcmp(mode, "owner")) fs_owner();
    else if (!strcmp(mode, "fsxattr")) fs_xattr();
    else if (!strcmp(mode, "fdpos")) fd_pos();
    else printf("bad mode\n");
    lio_path_release(&t);
    lio_shutdown();
    return(0);
}
