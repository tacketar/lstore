//** Reproduces suspected races in lio_base_rw.c and lio_core_io.c
//** usage: race_test LIO_COMMON_OPTIONS path mode [n]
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
//** --- Reads past the end of data kept in the metadata.  lio_read_ex doesn't check the size, so this is just what a read that lost the race does
static void past_end()
{
    lio_fd_t *fd; char *b = malloc(64*KI), *v; tbx_tbuf_t tb; ex_tbx_iovec_t iov[2]; struct iovec vec[3]; ex_off_t f; int e, w;
    fill('A', 10000);
    for (w=0; w<2; w++) {
        fd = fopen_lio("r+"); if (w) lio_wq_enable(fd, 64);
        check(w ? "data is in the metadata (WQ)" : "data is in the metadata", fd->fh->data_size == 10000, "data_size=" XOT, fd->fh->data_size);
#define RD(o, l) memset(b, 'Z', 64*KI); tbx_tbuf_single(&tb, l, b); ex_iovec_single(&iov[0], o, l); e = gop_sync_exec(lio_read_ex_gop(fd, 1, iov, &tb, 0, NULL))
        RD(0, 10000); check("   all of it", OKST(e) && !count_bad(b, 0, 10000, 'A', &f) && !count_bad(b, 10000, 64*KI, 'Z', &f), "status=%d", e);
        RD(5000, 5000); check("   up to the end", OKST(e) && !count_bad(b, 0, 5000, 'A', &f) && !count_bad(b, 5000, 64*KI, 'Z', &f), "status=%d", e);
        RD(8000, 8192); check("   over the end", OKST(e) && !count_bad(b, 0, 2000, 'A', &f) && !count_bad(b, 2000, 8192, 0, &f) && !count_bad(b, 8192, 64*KI, 'Z', &f), "status=%d", e);
        RD(10000, 4096); check("   at the end", OKST(e) && !count_bad(b, 0, 4096, 0, &f) && !count_bad(b, 4096, 64*KI, 'Z', &f), "status=%d", e);
        RD(1*MI, 4096); check("   way past the end", OKST(e) && !count_bad(b, 0, 4096, 0, &f) && !count_bad(b, 4096, 64*KI, 'Z', &f), "status=%d", e);
        memset(b, 'Z', 64*KI); tbx_tbuf_single(&tb, 4096, b); ex_iovec_single(&iov[0], 9000, 8192); e = w ? OP_STATE_SUCCESS : gop_sync_exec(lio_read_ex_gop(fd, 1, iov, &tb, 0, NULL));   //** Range is bigger than the buffer like a readahead
        check("   buffer smaller than the range", OKST(e) && (w || (!count_bad(b, 0, 1000, 'A', &f) && !count_bad(b, 1000, 4096, 0, &f))) && !count_bad(b, 4096, 64*KI, 'Z', &f), "status=%d", e);
        memset(b, 'Z', 64*KI); tbx_tbuf_single(&tb, 8192, b); ex_iovec_single(&iov[0], 9000, 4096); ex_iovec_single(&iov[1], 0, 4096); e = gop_sync_exec(lio_read_ex_gop(fd, 2, iov, &tb, 0, NULL));
        check("   2 ranges, over the end then the start", OKST(e) && !count_bad(b, 0, 1000, 'A', &f) && !count_bad(b, 1000, 4096, 0, &f) && !count_bad(b, 4096, 8192, 'A', &f) && !count_bad(b, 8192, 64*KI, 'Z', &f), "status=%d", e);
        v = malloc(6000); memset(v, 'Z', 6000); vec[0].iov_base = v; vec[0].iov_len = 1500; vec[1].iov_base = v+1500; vec[1].iov_len = 2500; vec[2].iov_base = v+4000; vec[2].iov_len = 2000;
        e = lio_readv(fd, vec, 3, 6000, 8000, NULL); check("   readv over the end", (e == 2000) && !count_bad(v, 0, 2000, 'A', &f) && !count_bad(v, 2000, 6000, 'Z', &f), "returned %d", e); free(v);
        fclose_lio(fd);
    }
    fd = fopen_lio("w+"); RD(0, 4096); check("empty file", OKST(e) && !count_bad(b, 0, 4096, 0, &f), "status=%d data_size=" XOT, e, fd->fh->data_size); fclose_lio(fd); free(b);
    printf("RESULT: %s (%d wrong)\n", nfail ? "FAIL" : "PASS", nfail);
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
//** copy from a missing or unreadable source emptied it.  It has to be left alone, or not made at all.
static int cp_run(int src_lio, const char *src, int dest_lio, const char *dest)
{
    lio_cp_file_t c;
    memset(&c, 0, sizeof(c));
    c.src_tuple = t; c.src_tuple.path = (char *)src; c.src_tuple.is_lio = src_lio;
    c.dest_tuple = t; c.dest_tuple.path = (char *)dest; c.dest_tuple.is_lio = dest_lio;
    c.bufsize = 4*MI; c.enable_local = 1;
    return(lio_file_copy_op(&c, 0).op_status);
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
    check("lio_read_ex of 0x7ffff000 from a 1000 byte file", (n == BIO_MAX) && (count_bad(small, 0, 1000, 'A', &first) == 0) && (count_bad(small, 1000, MI, 0, &first) == 0), "returned %d", n);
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
    unlink(ldst); rm_file();
    RESULT();
}

//** --- A FIFO read that fails has to say so.  It came back as 0 bytes read, which looks like the end of the file.  Only
//** a single range can be read from a FIFO so a read of 2 fails.  So does a read that's interrupted by a signal, which is
//** sent to a thread waiting on an empty FIFO.  The handler doesn't use SA_RESTART so the read's interrupted.
static volatile int fe_go = 0, fe_done = 0; static int fe_ret; static lio_fd_t *fe_fd;
static void fe_sig(int sig) { (void)sig; }
static void *fe_reader(void *arg)
{
    char b[8];
    fe_go = 1;
    fe_ret = lio_read(fe_fd, b, 5, -1, NULL);
    fe_done = 1;
    return(arg);
}
static void fifo_err()
{
    char p[1024], sf[4200], b[16]; lio_fd_t *fd; int n, m, i; ex_tbx_iovec_t ex[2]; tbx_tbuf_t tb; struct sigaction sa; pthread_t th;
    snprintf(p, sizeof(p), "%s.fifo", t.path);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0));
    fd = open_at(p, LIO_RW_MODE|LIO_CREATE_MODE|LIO_FIFO_MODE);
    snprintf(sf, sizeof(sf), "%s" XIDT, t.lc->special_file_prefix, fd->fh->ino);

    n = lio_write(fd, "hello", 5, -1, NULL);
    tbx_tbuf_single(&tb, 10, b); ex_iovec_single(&ex[0], 0, 2); ex_iovec_single(&ex[1], 2, 3);
    m = lio_read_ex(fd, 2, ex, &tb, 0, NULL);
    check("read 2 ranges at once", m < 0, "returned %d", m);
    memset(b, 0, sizeof(b)); m = lio_read(fd, b, 5, -1, NULL);
    check("   then a plain read gets what was written", (n == 5) && (m == 5) && (memcmp(b, "hello", 5) == 0), "write=%d read=%d got=%.5s", n, m, b);

    memset(&sa, 0, sizeof(sa)); sa.sa_handler = fe_sig; sigemptyset(&sa.sa_mask); sa.sa_flags = 0;
    sigaction(SIGRTMIN+3, &sa, NULL);
    fe_fd = fd;
    pthread_create(&th, NULL, fe_reader, NULL);
    while (!fe_go) usleep(1000);
    for (i=0; (i<50) && !fe_done; i++) { usleep(100000); if (!fe_done) pthread_kill(th, SIGRTMIN+3); }  //** Until it's interrupted
    if (!fe_done) { lio_write(fd, "xxxxx", 5, -1, NULL); printf("  the read wasn't interrupted.  Gave it something to read\n"); }
    pthread_join(th, NULL);
    check("read interrupted by a signal", fe_ret < 0, "returned %d", fe_ret);
    n = lio_write(fd, "world", 5, -1, NULL); memset(b, 0, sizeof(b)); m = lio_read(fd, b, 5, -1, NULL);
    check("   the FIFO still works", (n == 5) && (m == 5) && (memcmp(b, "world", 5) == 0), "write=%d read=%d got=%.5s", n, m, b);
    CLOSE_OK("   close", fd);
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, p, NULL, 0)); unlink(sf);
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
    munmap(big, BIO_BIG); free(small); free(v);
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
    else if (!strcmp(mode, "appfail")) append_fail();
    else if (!strcmp(mode, "deleted")) fail_deleted();
    else if (!strcmp(mode, "cpsrc")) cp_src();
    else if (!strcmp(mode, "l2lerr")) l2l_err();
    else if (!strcmp(mode, "wqshut")) wq_shut();
    else if (!strcmp(mode, "bigio")) big_io(n);
    else if (!strcmp(mode, "segtool")) seg_tool();
    else if (!strcmp(mode, "tiertrunc")) tier_trunc();
    else if (!strcmp(mode, "fifopos")) fifo_pos();
    else if (!strcmp(mode, "cpleak")) cp_leak(n ? n : 5);
    else if (!strcmp(mode, "cpexec")) cp_exec();
    else if (!strcmp(mode, "fifoerr")) fifo_err();
    else if (!strcmp(mode, "fifoopen")) fifo_open();
    else if (!strcmp(mode, "shutdirty")) shut_dirty();
    else if (!strcmp(mode, "tbufbig")) tbuf_big();
    else printf("bad mode\n");
    lio_path_release(&t);
    lio_shutdown();
    return(0);
}
