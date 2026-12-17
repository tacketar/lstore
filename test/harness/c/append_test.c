//** Tests appends and lio_readv.   usage: append_test LIO_COMMON_OPTIONS path MODE [n]
#include <stdio.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>
#include <apr_time.h>
#include <gop/gop.h>
#include <gop/opque.h>
#include <gop/tp.h>
#include <lio/lio.h>
#include <lio/fs.h>
#include "lio.h"
#include "cache.h"

static lio_path_tuple_t t;
#define KI 1024LL
#define MI (1024LL*1024)
#define OKST(e) ((e) == OP_STATE_SUCCESS)
static int nfail = 0, nchecks = 0;
static int use_wq = 0, use_writev = 0;
static void check(int ok, const char *fmt, ...)
{
    va_list ap; char b[512];
    nchecks++; if (ok) return;
    nfail++; va_start(ap, fmt); vsnprintf(b, sizeof(b), fmt, ap); va_end(ap);
    if (nfail <= 25) printf("  WRONG  %s\n", b);
}
static lio_fd_t *fopen_lio(const char *mode)
{
    lio_fd_t *fd = NULL;
    gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags(mode), NULL, &fd, 60));
    if (!fd) { printf("open(%s) failed\n", mode); exit(1); }
    if (use_wq) lio_wq_enable(fd, 64);
    return(fd);
}
static int fclose_lio(lio_fd_t *fd) { return(gop_sync_exec(lio_close_gop(fd))); }
static void fill(ex_off_t size)
{
    char *b = malloc(size+1); lio_fd_t *fd = NULL; int w = use_wq; use_wq = 0;
    gop_sync_exec(lio_remove_gop(t.lc, t.creds, t.path, NULL, OS_OBJECT_FILE_FLAG));
    fd = fopen_lio("w+"); memset(b, 'A', size);
    if ((size > 0) && (lio_write(fd, b, size, 0, NULL) != size)) printf("fill write failed\n");
    if (!OKST(fclose_lio(fd))) printf("fill close failed\n");
    free(b); use_wq = w;
}

//** A record is "R<thread>:<seq>:<len>|" then a letter over and over then a newline.
#define HDR 18
#define NT_MAX 64
static int rec_make(char *b, int me, int seq, int len)
{
    snprintf(b, HDR+1, "R%02d:%06d:%06d|", me, seq, len); memset(b+HDR, 'a' + (me*7+seq) % 26, len-HDR-1); b[len-1] = '\n'; return(len);
}
static int rec_len(unsigned *s, int max) { return(HDR + 2 + rand_r(s) % (max - HDR - 2)); }

static lio_fd_t *shared = NULL;
static int stop, per_thread, max_len, own_fd, reopen, n_async, acked[NT_MAX], badret[NT_MAX];
static pthread_barrier_t bar;

static int do_append(lio_fd_t *fd, char *b, int len)
{
    struct iovec v[3];
    if (!use_writev) return(lio_write(fd, b, len, 0, NULL));
    v[0].iov_base = b; v[0].iov_len = HDR; v[1].iov_base = b+HDR; v[1].iov_len = (len-HDR)/2; v[2].iov_base = b + HDR + v[1].iov_len; v[2].iov_len = len - HDR - v[1].iov_len;
    return(lio_writev(fd, v, 3, len, 0, NULL));
}
static void *appender(void *arg)
{
    long me = (long)arg; unsigned s = me*31 + getpid(); char *b = malloc(max_len*(n_async ? n_async : 1)); int i, j, len, n, l[64]; lio_fd_t *fd = NULL; gop_opque_t *q; gop_op_generic_t *gop;
    if (own_fd && !reopen) fd = fopen_lio("a"); if (!own_fd) fd = shared;
    pthread_barrier_wait(&bar);
    for (i=0; per_thread ? (i<per_thread) : !__atomic_load_n(&stop, __ATOMIC_RELAXED); ) {
        if (n_async) {
            q = gop_opque_new();
            for (j=0; j<n_async; j++, i++) { l[j] = rec_len(&s, max_len); rec_make(b+j*max_len, me, i, l[j]); gop = lio_write_gop(fd, b+j*max_len, l[j], 0, NULL); gop_set_myid(gop, j); gop_opque_add(q, gop); }
            while ((gop = opque_waitany(q)) != NULL) { gop_op_status_t st = gop_get_status(gop); if ((st.op_status != OP_STATE_SUCCESS) || (st.error_code != l[gop_get_myid(gop)])) badret[me]++; gop_free(gop, OP_DESTROY); }
            gop_opque_free(q, OP_DESTROY); acked[me] = i;
            continue;
        }
        len = rec_len(&s, max_len); rec_make(b, me, i, len);
        if (reopen) fd = fopen_lio("a");
        n = do_append(fd, b, len); if (n != len) badret[me]++;
        if (reopen && !OKST(fclose_lio(fd))) badret[me]++;
        i++; acked[me] = i;
    }
    if (own_fd && !reopen) fclose_lio(fd);
    free(b); return(NULL);
}

//** Checks the file is <base> A's and then nothing but whole records, with every thread's in order and up to the last one that was acknowledged.
//** If all=1 then none can be missing.
static void verify(const char *what, ex_off_t base, int nt, int all, int ordered)
{
    lio_fd_t *fd; ex_off_t size, i; char *b; int n, me, seq, len, j, junk = 0, missing = 0, order = 0, dup = 0, bad = 0, ret = 0, abad = 0, first[NT_MAX], last[NT_MAX], cnt[NT_MAX]; char *seen; ex_off_t junk_at = -1; int w = use_wq; use_wq = 0;
    fd = fopen_lio("r"); size = lio_size(fd); b = malloc(size + 64); memset(b, 0, size+64);
    n = (size > 0) ? lio_read(fd, b, size, 0, NULL) : 0; check(n == size, "%s: read back returned %d of " XOT, what, n, size); fclose_lio(fd); use_wq = w;
    for (j=0; j<NT_MAX; j++) { first[j] = last[j] = -1; cnt[j] = 0; }
    seen = calloc(NT_MAX, 1000000);
    for (i=0; (i<base) && (i<size); i++) if (b[i] != 'A') abad++;
    if (size < base) abad++;
    for (i=base; i<size; ) {
        char h[HDR+1]; memcpy(h, b+i, HDR); h[HDR] = 0;
        if ((b[i] != 'R') || (sscanf(h, "R%02d:%06d:%06d|", &me, &seq, &len) != 3) || (h[HDR-1] != '|') || (me >= nt) || (len < HDR+2) || (len > max_len) || (i+len > size)) { junk++; if (junk_at < 0) junk_at = i; i++; continue; }
        for (j=HDR; j<len-1; j++) if (b[i+j] != 'a' + (me*7+seq) % 26) { bad++; break; }
        if (b[i+len-1] != '\n') bad++;
        if (seen[me*1000000LL+seq]) dup++; seen[me*1000000LL+seq] = 1; cnt[me]++;
        if (first[me] < 0) first[me] = seq; else if (ordered && (seq != last[me]+1)) order++;
        last[me] = seq; i += len;
    }
    for (j=0; j<nt; j++) {
        ret += badret[j];
        if (all) missing += acked[j] - cnt[j];
        else if (acked[j] && (cnt[j] > 0) && (last[j] != acked[j]-1)) missing++;
    }
    int tot = 0; for (j=0; j<nt; j++) tot += acked[j];
    check((!junk) && (!bad) && (!missing) && (!dup) && (!order) && (!ret) && (!abad), "%s: size=" XOT " records acknowledged=%d missing=%d damaged=%d duplicated=%d out of order=%d  bytes that aren't a record=%d (1st at " XOT ") start of the file changed=%d calls that failed=%d",
        what, size, tot, missing, bad, dup, order, junk, junk_at, abad, ret);
    free(seen); free(b);
}

static void run(const char *what, int nt, int np, int maxl, int own, int reop, int async, ex_off_t base)
{
    pthread_t th[NT_MAX]; long i; char name[256]; apr_time_t t0;
    fill(base); memset(acked, 0, sizeof(acked)); memset(badret, 0, sizeof(badret));
    per_thread = np; max_len = maxl; own_fd = own; reopen = reop; n_async = async; stop = 0;
    if (!own) shared = fopen_lio("a+");
    pthread_barrier_init(&bar, NULL, nt); t0 = apr_time_now();
    for (i=0; i<nt; i++) pthread_create(&th[i], NULL, appender, (void *)i);
    for (i=0; i<nt; i++) pthread_join(th[i], NULL);
    t0 = apr_time_now() - t0;
    if (!own) fclose_lio(shared);
    snprintf(name, sizeof(name), "%s (%d threads, %s%s)", what, nt, use_wq ? "WQ" : "aio", use_writev ? ", writev" : "");
    int f = nfail; verify(name, base, nt, 1, !async); printf("  %-62s %s  %d records in %.2fs\n", name, (nfail == f) ? "ok" : "WRONG", nt*np, t0/1000000.0);
}

static void appends(int scale)
{
    for (use_wq=0; use_wq<2; use_wq++) {
        for (use_writev=0; use_writev<2; use_writev++) {
            run("1 thread, small records, stays in the metadata", 1, 300, 500, 1, 0, 0, 0);
            run("small records, stays in the metadata", 8, 100*scale, 500, 1, 0, 0, 1000);
            run("same fd, small records", 8, 100*scale, 500, 0, 0, 0, 1000);
            run("goes from the metadata to the segment", 8, 100*scale, 8*KI, 1, 0, 0, 900*KI);
            run("starts in the segment, small records", 8, 100*scale, 500, 1, 0, 0, 3*MI+1234);
            run("starts in the segment, bigger records", 8, 30*scale, 400*KI, 1, 0, 0, 2*MI);
            run("same fd, bigger records", 8, 30*scale, 400*KI, 0, 0, 0, 2*MI);
        }
        use_writev = 0;
        run("async from each thread", 4, 320*scale, 4*KI, 1, 0, 32, 900*KI);
    }
    use_wq = 0;
}
static void reopens(int scale)
{
    run("open/append/close, in the metadata", 2, 60*scale, 500, 1, 1, 0, 0);
    run("open/append/close, in the metadata", 8, 40*scale, 500, 1, 1, 0, 0);
    run("open/append/close, in the segment", 2, 60*scale, 500, 1, 1, 0, 2*MI);
    run("open/append/close, in the segment", 8, 40*scale, 4*KI, 1, 1, 0, 2*MI);
}

//** Appends racing truncates.  The truncate always puts it back to <base> so it should be <base> A's followed by nothing but whole records
static void truncs(int rounds, ex_off_t base, const char *what)
{
    pthread_t th[NT_MAX]; long i; int r, k, e = 0, nt = 6, tot = 0; lio_fd_t *fd; char name[128]; unsigned s = 5; apr_time_t t0, tm = 0; int f = nfail;
    for (r=0; r<rounds; r++) {
        fill(base); memset(acked, 0, sizeof(acked)); memset(badret, 0, sizeof(badret)); per_thread = 0; max_len = (r&1) ? 64*KI : 4*KI; own_fd = 1; reopen = 0; n_async = 0; stop = 0;
        fd = fopen_lio("r+"); pthread_barrier_init(&bar, NULL, nt+1);
        for (i=0; i<nt; i++) pthread_create(&th[i], NULL, appender, (void *)i);
        pthread_barrier_wait(&bar);
        for (k=0; k<15; k++) { usleep(rand_r(&s) % 30000); t0 = apr_time_now(); if (!OKST(gop_sync_exec(lio_truncate_gop(fd, base)))) e++; t0 = apr_time_now() - t0; if (t0 > tm) tm = t0; }
        usleep(20000); __atomic_store_n(&stop, 1, __ATOMIC_RELAXED);
        for (i=0; i<nt; i++) pthread_join(th[i], NULL);
        fclose_lio(fd);
        for (i=0; i<nt; i++) tot += acked[i];
        snprintf(name, sizeof(name), "%s round %d", what, r); verify(name, base, nt, 0, 1);
    }
    printf("  %-62s %s  %d rounds x 15 truncates, %d wrong, %d appends, truncates failed=%d longest=%.2fs\n", what, (nfail == f && !e) ? "ok" : "WRONG", rounds, nfail-f, tot, e, tm/1000000.0);
    if (e) nfail++;
}

//** --- readv
static lio_fs_t *fs = NULL;
static long rv(lio_fd_t *fd, struct iovec *v, int n, ex_off_t size, ex_off_t off, int via) { return(via ? lio_fs_readv(fs, fd, v, n, off) : lio_readv(fd, v, n, size, off, NULL)); }
static void readv_one(lio_fd_t *fd, char *want, ex_off_t fsize, ex_off_t off, int *lens, int nv, int via, const char *what)
{
    struct iovec v[8], vs[8]; ex_off_t size = 0, pos, x, j, before; long got; int i, bad = 0, over = 0; char *b[8];
    for (i=0; i<nv; i++) { size += lens[i]; b[i] = malloc(lens[i]+16); memset(b[i], 'Z', lens[i]+16); v[i].iov_base = b[i]; v[i].iov_len = lens[i]; } memcpy(vs, v, sizeof(v));
    x = fsize - off; if (x < 0) x = 0; if (x > size) x = size;
    before = fd->curr_offset;
    got = rv(fd, v, nv, size, off, via);
    for (i=0, pos=0; i<nv; i++) for (j=0; j<lens[i]+16; j++) { if ((j < lens[i]) && (pos < x)) { if (b[i][j] != want[off+pos]) bad++; pos++; } else if (b[i][j] != 'Z') over++; }
    check((got == x) && !bad && !over, "%s%s: size=" XOT " off=" XOT " len=" XOT ": returned %ld, should be " XOT ", wrong bytes=%d, bytes changed past the end=%d", via ? "lio_fs_readv " : "lio_readv ", what, fsize, off, size, got, x, bad, over);
    check(fd->curr_offset == before, "%s: reading at an offset moved the position from " XOT " to " XOT ", like preadv() it shouldn't", what, before, fd->curr_offset);
    check(memcmp(v, vs, nv*sizeof(struct iovec)) == 0, "%s: changed the caller's iovec", what);
    for (i=0; i<nv; i++) free(b[i]);
}
static void readvs()
{
    ex_off_t sizes[] = { 0, 1, 10000, 1*MI, 1*MI+1, 3*MI+777 }, sz, o, k; int s, w, via, i, f; char *want; lio_fd_t *fd; struct iovec v[3]; char b[3][5000]; long got; char name[128];
    int L[][4] = { {1500,2500,2000,0}, {6000,0,0,0}, {0,3000,0,3000}, {1,1,1,1}, {100000,200000,300000,7} }, N[] = {3, 1, 4, 4, 4};
    for (s=0; s<6; s++) for (w=0; w<2; w++) for (via=0; via<2; via++) {
        sz = sizes[s]; f = nfail; use_wq = 0; fill(0); want = malloc(sz+1); for (k=0; k<sz; k++) want[k] = 'a' + (k*7 + k/251) % 26;
        fd = fopen_lio("w+"); if (sz) lio_write(fd, want, sz, 0, NULL); fclose_lio(fd);
        use_wq = w; fd = fopen_lio("r"); snprintf(name, sizeof(name), "%s %s", (fd->fh->data_size >= 0) ? "metadata" : "segment", w ? "WQ" : "aio");
        ex_off_t offs[] = { 0, 1, sz/2, sz-6000, sz-5999, sz-4001, sz-4000, sz-3999, sz-2000, sz-1501, sz-1500, sz-1499, sz-2, sz-1, sz, sz+1, sz+5000, sz+5*MI };
        for (i=0; i<(int)(sizeof(offs)/sizeof(offs[0])); i++) for (k=0; k<5; k++) if ((o = offs[i]) >= 0) readv_one(fd, want, sz, o, L[k], N[k], via, name);
        fclose_lio(fd);
        //** The usual read until you get a 0 using the file position
        fd = fopen_lio("r"); ex_off_t tot = 0; int bad = 0, loops = 0;
        for (;;) {
            for (i=0; i<3; i++) { v[i].iov_base = b[i]; v[i].iov_len = 5000; memset(b[i], 'Z', 5000); }
            got = rv(fd, v, 3, 15000, -1, via); loops++;
            if (got <= 0 || loops > 1000) break;
            for (k=0; k<got; k++) if ((tot+k >= sz) || (b[k/5000][k%5000] != want[tot+k])) bad++;
            tot += got;
        }
        check((got == 0) && (tot == sz) && !bad, "%s %s: reading to the end got " XOT " of " XOT " bytes, wrong=%d, last call returned %ld, calls=%d", name, via ? "lio_fs_readv" : "lio_readv", tot, sz, bad, got, loops);
        fclose_lio(fd); free(want);
        printf("  readv size=%-9" PRId64 " %-14s %-13s %s\n", sz, name, via ? "lio_fs_readv" : "lio_readv", (f == nfail) ? "ok" : "WRONG");
    }
    use_wq = 0;
}
//** writev to a file that's opened for appending
static void writevs()
{
    ex_off_t bases[] = { 10000, 3*MI+55 }; int b, via, w; lio_fd_t *fd; char x[600], *got; struct iovec v[2]; long n, n2; ex_off_t sz, i, bad;
    for (b=0; b<2; b++) for (w=0; w<2; w++) for (via=0; via<2; via++) {
        use_wq = 0; fill(bases[b]); memset(x, 'x', sizeof(x)); v[0].iov_base = x; v[0].iov_len = 100; v[1].iov_base = x+100; v[1].iov_len = 500;
        use_wq = w; fd = fopen_lio("a"); n = via ? lio_fs_writev(fs, fd, v, 2, -1) : lio_writev(fd, v, 2, 600, -1, NULL); n2 = via ? lio_fs_writev(fs, fd, v, 2, 0) : lio_writev(fd, v, 2, 600, 0, NULL);
        //** Like Linux, both append but only the one without an offset moves the position, to the end of what it wrote
        check(fd->curr_offset == bases[b]+600, "position after the appends is " XOT " and should be " XOT, fd->curr_offset, bases[b]+600); fclose_lio(fd); use_wq = 0;
        fd = fopen_lio("r"); sz = lio_size(fd); got = malloc(sz); lio_read(fd, got, sz, 0, NULL); fclose_lio(fd);
        for (i=0, bad=0; i<sz; i++) if (got[i] != ((i < bases[b]) ? 'A' : 'x')) bad++;
        check((n == 600) && (n2 == 600) && (sz == bases[b]+1200) && !bad, "%s to a " XOT " byte file opened for append (%s): returned %ld and %ld, size is " XOT " should be " XOT ", wrong bytes=" XOT "%s", via ? "lio_fs_writev" : "lio_writev", bases[b], w ? "WQ" : "aio", n, n2, sz, bases[b]+1200, bad, (got[0] == 'x') ? " (START OF THE FILE OVERWRITTEN)" : "");
        free(got);
    }
}

//** Vectored I/O using lio_read_ex/lio_write_ex with buffers that don't line up with the stripes
static void vecs()
{
    lio_fd_t *fd; tbx_tbuf_t tb; ex_tbx_iovec_t ex; struct iovec v[3]; char *b = malloc(600*KI); int e, i; ex_off_t bad, sz = 600*KI;
    fill(4*MI); fd = fopen_lio("r+");
    v[0].iov_base = b; v[0].iov_len = 100001; v[1].iov_base = b+100001; v[1].iov_len = 200003; v[2].iov_base = b+300004; v[2].iov_len = sz - 300004;
    memset(b, 'Z', sz); tbx_tbuf_vec(&tb, sz, 3, v); ex_iovec_single(&ex, 0, sz); e = gop_sync_exec(lio_read_ex_gop(fd, 1, &ex, &tb, 0, NULL));
    for (i=0, bad=0; i<sz; i++) if (b[i] != 'A') bad++;
    check(OKST(e) && !bad, "lio_read_ex vec: status=%d bad=" XOT, e, bad); printf("  lio_read_ex with 3 buffers: status=%d wrong=" XOT "\n", e, bad);
    for (i=0; i<sz; i++) b[i] = 'a' + (i/7) % 26; e = gop_sync_exec(lio_write_ex_gop(fd, 1, &ex, &tb, 0, NULL)); check(OKST(e), "lio_write_ex vec: status=%d", e); fclose_lio(fd);
    char *g = malloc(sz); fd = fopen_lio("r"); lio_read(fd, g, sz, 0, NULL); fclose_lio(fd); check(memcmp(b, g, sz) == 0, "lio_write_ex vec: wrong data"); printf("  lio_write_ex with 3 buffers: status=%d data %s\n", e, memcmp(b, g, sz) ? "WRONG" : "ok"); free(g); free(b);
}
int main(int argc, char **argv)
{
    char *mode; int n;
    lio_init(&argc, &argv);
    if (argc < 3) return(1);
    t = lio_path_resolve(lio_gc->auto_translate, argv[1]); mode = argv[2]; n = (argc > 3) ? atoi(argv[3]) : 1;
    setvbuf(stdout, NULL, _IOLBF, 0);
    fs = lio_fs_create(lio_gc->ifd, "lfs", lio_gc, getuid(), getgid());
    if (!strcmp(mode, "appends")) appends(n);
    else if (!strcmp(mode, "reopen")) reopens(n);
    else if (!strcmp(mode, "truncs")) { truncs(n, 100000, "truncate to the metadata racing appends"); truncs(n, 3*MI, "truncate in the segment racing appends"); truncs(n, 3*MI+12345, "truncate in the segment mid page racing appends"); truncs(n, 0, "truncate to 0 racing appends"); }
    else if (!strcmp(mode, "readv")) readvs();
    else if (!strcmp(mode, "writev")) writevs();
    else if (!strcmp(mode, "vec")) vecs();
    printf("RESULT %s: %s (%d wrong of %d)\n", mode, nfail ? "FAIL" : "PASS", nfail, nchecks);
    fflush(stdout);
    if (fs) lio_fs_destroy(fs);
    lio_path_release(&t);
    lio_shutdown();
    return(0);
}
