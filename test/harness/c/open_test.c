//** Tests opening with truncate while it's already open, and what failed I/O returns.   usage: open_test LIO_COMMON_OPTIONS path MODE [n]
#include <stdio.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <signal.h>
#include <unistd.h>
#include <fcntl.h>
#include <apr_time.h>
#include <gop/gop.h>
#include <gop/opque.h>
#include <gop/tp.h>
#include <lio/lio.h>
#include <lio/fs.h>
#include <lio/os.h>
#include <tbx/type_malloc.h>
#include <lio/segment.h>
#include "lio.h"
#include "cache.h"
static lio_path_tuple_t t;
static lio_fs_t *fs;
#define KI 1024LL
#define MI (1024LL*1024)
#define OKST(e) ((e) == OP_STATE_SUCCESS)
static int nfail = 0, nchecks = 0;
static void check(int ok, const char *fmt, ...)
{
    va_list ap; char b[512];
    __sync_fetch_and_add(&nchecks, 1); if (ok) return;
    va_start(ap, fmt); vsnprintf(b, sizeof(b), fmt, ap); va_end(ap);
    if (__sync_add_and_fetch(&nfail, 1) <= 25) printf("  WRONG  %s\n", b);
}
static void hung(int sig) { (void)sig; printf("RESULT: FAIL (hung)\n"); fflush(stdout); _exit(1); }
static lio_fd_t *open_flags(int flags, gop_op_status_t *st) { lio_fd_t *fd = NULL; gop_op_status_t s = gop_sync_exec_status(lio_open_gop(t.lc, t.creds, t.path, flags, NULL, &fd, 60)); if (st) *st = s; return(fd); }
static lio_fd_t *fopen_lio(const char *mode) { lio_fd_t *fd = open_flags(lio_fopen_flags(mode), NULL); if (!fd) { printf("open(%s) failed\n", mode); exit(1); } return(fd); }
static int fclose_lio(lio_fd_t *fd) { return(gop_sync_exec(lio_close_gop(fd))); }
static void rm_file() { gop_sync_exec(lio_remove_gop(t.lc, t.creds, t.path, NULL, OS_OBJECT_FILE_FLAG)); }
static int wr(lio_fd_t *fd, char c, ex_off_t len, ex_off_t off) { char *b = malloc(len); memset(b, c, len); int n = lio_write(fd, b, len, off, NULL); free(b); return(n); }
static int rd(lio_fd_t *fd, ex_off_t len, ex_off_t off) { char *b = malloc(len); int n = lio_read(fd, b, len, off, NULL); free(b); return(n); }
static void fill(ex_off_t size) { lio_fd_t *fd; rm_file(); fd = fopen_lio("w+"); if ((size > 0) && (wr(fd, 'A', size, 0) != size)) printf("fill failed\n"); if (!OKST(fclose_lio(fd))) printf("fill close failed\n"); }
static ex_off_t attr_size() { char *v = NULL; int vs = -1000; ex_off_t n = -1; if (OKST(lio_getattr(t.lc, t.creds, t.path, NULL, "system.exnode.size", (void **)&v, &vs)) && v) sscanf(v, XOT, &n); return(n); }
static void check_file(const char *what, ex_off_t size, char c)   //** Reopens it and checks it's all the given letter
{
    lio_fd_t *fd = fopen_lio("r"); ex_off_t n = lio_size(fd), i, bad = 0; char *b = malloc(n+1);
    check(n == size, "%s: size after reopening=" XOT " should be " XOT, what, n, size);
    if (n > 0) { check(lio_read(fd, b, n, 0, NULL) == n, "%s: read", what); for (i=0; i<n; i++) if (b[i] != c) bad++; }
    check(bad == 0, "%s: " XOT " bytes aren't '%c'", what, bad, c); free(b); fclose_lio(fd);
}

//** --- Opening with truncate while someone else has it open
static void otrunc()
{
    ex_off_t sizes[] = { 0, 1, 5000, 1*MI, 1*MI+1, 3*MI+12345, 12*MI }; const char *hold[] = { "r", "r+", "a", "a+" };
    int flags[] = { lio_fopen_flags("w"), lio_fopen_flags("w+"), lio_open_flags(O_WRONLY|O_TRUNC, 0), lio_open_flags(O_RDWR|O_TRUNC, 0), lio_open_flags(O_RDWR|O_CREAT|O_TRUNC|O_APPEND, 0644) };
    int keep[] = { lio_fopen_flags("r"), lio_fopen_flags("r+"), lio_fopen_flags("a"), lio_fopen_flags("a+"), lio_open_flags(O_RDONLY|O_TRUNC, 0), lio_open_flags(O_RDWR|O_CREAT, 0644) };
    int s, h, f, dirty, n; ex_off_t sz; lio_fd_t *hfd, *fd; char w[256], b[4096];
    for (s=0; s<7; s++) for (h=0; h<4; h++) for (f=0; f<5; f++) {
        sz = sizes[s]; dirty = (h > 0) && (f & 1); snprintf(w, sizeof(w), "size=" XOT " held '%s' flags=%d%s", sz, hold[h], flags[f], dirty ? " dirty" : ""); fill(sz);
        hfd = fopen_lio(hold[h]); if (sz > 0) rd(hfd, sz, 0);
        if (dirty) { wr(hfd, 'D', 4096, (sz > 4096) ? sz/2 : 0); }
        fd = open_flags(flags[f], NULL); check(fd != NULL, "%s: open failed", w); if (!fd) { fclose_lio(hfd); continue; }
        check((lio_size(fd) == 0) && (lio_size(hfd) == 0), "%s: size=" XOT, w, lio_size(fd));
        check(attr_size() == 0, "%s: size on the server=" XOT, w, attr_size());
        if (h != 2) { n = lio_read(hfd, b, 4096, 0, NULL); check(n == 0, "%s: the holder can still read %d bytes", w, n); }
        n = wr(fd, 'N', 100, 0); check(n == 100, "%s: write=%d", w, n);
        if (h != 2) { memset(b, 0, 4096); n = lio_read(hfd, b, 4096, 0, NULL); check((n == 100) && (b[0] == 'N') && (b[99] == 'N'), "%s: the holder read=%d", w, n); }
        if (f & 2) { fclose_lio(hfd); hfd = NULL; } check(OKST(fclose_lio(fd)), "%s: close", w); if (hfd) check(OKST(fclose_lio(hfd)), "%s: holder close", w);
        check_file(w, 100, 'N');
    }
    for (s=0; s<7; s++) for (f=0; f<6; f++) {   //** These shouldn't truncate
        fill(sizes[s]); hfd = fopen_lio("r+"); fd = open_flags(keep[f], NULL); check(fd && (lio_size(fd) == sizes[s]), "flags=%d changed the size to " XOT, keep[f], lio_size(hfd)); fclose_lio(fd); fclose_lio(hfd); snprintf(w, sizeof(w), "no truncate flags=%d", keep[f]); check_file(w, sizes[s], 'A');
    }
    fill(8*MI); hfd = fopen_lio("r+"); for (f=0; f<30; f++) { fd = fopen_lio("w"); check(lio_size(hfd) == 0, "over and over: size=" XOT, lio_size(hfd)); wr(fd, 'A'+f%26, (f%3 == 0) ? 3*MI : 5000, 0); fclose_lio(fd); } fclose_lio(hfd); check_file("over and over", 5000, 'A'+29%26);
    rm_file();
}

//** --- Same thing with everything going on at once.  Each append is a whole line so the file has to be made of whole lines
static volatile int stop, stop_t, counting; static long n_after[16]; static long n_trunc, n_app, n_read, n_open; static int seg_tier;
static void *r_trunc(void *a) { (void)a; while (!stop_t) { lio_fd_t *fd = fopen_lio("w"); check(fd != NULL, "open"); fclose_lio(fd); __sync_fetch_and_add(&n_trunc, 1); usleep(20000); } return(NULL); }
#define LINE(me) (seg_tier ? (300000 + 1000*(me)) : (400 + 13*(me)))
static void line(char *b, long me) { memset(b, 'a'+me, LINE(me)); b[0] = '<'; b[1] = 'a'+me; b[LINE(me)-1] = '>'; }
static void *r_app(void *a) { char *b = malloc(400000); long me = (long)a; int n; lio_fd_t *fd = fopen_lio("a"); line(b, me); while (!stop) { int c = counting; n = lio_write(fd, b, LINE(me), 0, NULL); check(n == LINE(me), "append=%d", n); __sync_fetch_and_add(&n_app, 1); n_after[me] += c; } fclose_lio(fd); free(b); return(NULL); }
static void *r_appo(void *a) { char *b = malloc(400000); long me = (long)a; int n; line(b, me); while (!stop) { int c = counting; lio_fd_t *fd = fopen_lio("a"); n = lio_write(fd, b, LINE(me), 0, NULL); n_after[me] += c; check(n == LINE(me), "append=%d", n); fclose_lio(fd); __sync_fetch_and_add(&n_open, 1); } free(b); return(NULL); }
static void *r_read(void *a) { char *b = malloc(65536); unsigned s = (long)a; lio_fd_t *fd = fopen_lio("r"); while (!stop) { lio_read(fd, b, 65536, rand_r(&s) % (1024*1024), NULL); __sync_fetch_and_add(&n_read, 1); } fclose_lio(fd); free(b); return(NULL); }
static void race(int secs, int seg)
{
    pthread_t th[12]; long i; int k = 0, bad = 0, lines = 0; lio_fd_t *fd; ex_off_t n, p; char *b; void *(*fn[])(void *) = { r_trunc, r_trunc, r_app, r_app, r_app, r_appo, r_appo, r_read, r_read, r_read };
    seg_tier = seg; stop = stop_t = counting = 0; long want[16] = { 0 }, got[16] = { 0 }; memset(n_after, 0, sizeof(n_after)); apr_time_t t0, t1; n_trunc = n_app = n_read = n_open = 0; fill(0); for (i=0; i<10; i++, k++) pthread_create(&th[k], NULL, fn[i], (void *)i);
    sleep(secs); stop_t = 1; t0 = apr_time_now(); for (i=0; i<2; i++) pthread_join(th[i], NULL); t1 = apr_time_now(); counting = 1; usleep(500000); stop = 1; for (i=2; i<k; i++) pthread_join(th[i], NULL); memcpy(want, n_after, sizeof(want)); printf("  last truncate took %ldus to finish, then %ldus of appends\n", (long)(t1-t0), (long)(apr_time_now()-t1));
    fd = fopen_lio("r"); n = lio_size(fd); b = malloc(n+1); if (n > 0) lio_read(fd, b, n, 0, NULL); fclose_lio(fd);
    for (p=0; p<n; ) { int me = b[p+1] - 'a'; if ((b[p] != '<') || (me < 0) || (me > 12) || (p+LINE(me) > n) || (b[p+LINE(me)-1] != '>')) { bad = 1; break; } for (i=2; i<LINE(me)-1; i++) if (b[p+i] != 'a'+me) bad = 1; got[me]++; p += LINE(me); lines++; }
    for (i=0; i<16; i++) if (want[i] || got[i]) { check(got[i] >= want[i], "thread %ld has %ld lines in the file but wrote at least %ld after the last truncate", i, got[i], want[i]); }
    check(!bad, "the file isn't whole lines. pos=" XOT " size=" XOT, p, n); free(b); rm_file();
    printf("  race %s: truncating opens=%ld appends=%ld open+append+close=%ld reads=%ld left=" XOT " bytes in %d lines\n", seg ? "large" : "small", n_trunc, n_app, n_open, n_read, n, lines);
}

//** --- What failed I/O returns
static volatile int fail_writes = 0, fail_reads = 0; static const lio_segment_vtable_t *real_vt = NULL; static lio_segment_vtable_t my_vt;
static gop_op_generic_t *bad_write(lio_segment_t *seg, data_attr_t *da, lio_segment_rw_hints_t *h, int n, ex_tbx_iovec_t *iov, tbx_tbuf_t *b, ex_off_t boff, int to) { return(fail_writes ? gop_dummy(gop_failure_status) : real_vt->write(seg, da, h, n, iov, b, boff, to)); }
static gop_op_generic_t *bad_read(lio_segment_t *seg, data_attr_t *da, lio_segment_rw_hints_t *h, int n, ex_tbx_iovec_t *iov, tbx_tbuf_t *b, ex_off_t boff, int to) { return(fail_reads ? gop_dummy(gop_failure_status) : real_vt->read(seg, da, h, n, iov, b, boff, to)); }
static lio_fd_t *hook(lio_fd_t *fd) { const lio_segment_vtable_t *vt = (const lio_segment_vtable_t *)fd->fh->seg->obj.vtable; if (vt != &my_vt) { real_vt = vt; my_vt = *vt; my_vt.write = bad_write; my_vt.read = bad_read; fd->fh->seg->obj.vtable = (tbx_vtable_t *)&my_vt; } return(fd); }
static void ioerr()
{
    lio_fd_t *fd, *rfd; char *b = malloc(4*MI); struct iovec v[3] = { { b, 1*MI }, { b+1*MI, 1000 }, { b+1*MI+1000, 1*MI-1000 } }; ssize_t n, tot = 2*MI; int wq; gop_op_status_t st;
    memset(b, 'B', 4*MI);
    for (wq=0; wq<2; wq++) {
        #define W (wq ? "WQ " : "AIO")
        #define BAD(what, call) do { n = (call); check(n < 0, "%s %s returned %zd", W, what, n); printf("  %s %-28s returned %zd\n", W, what, n); } while (0)
        fill(8*MI); fd = hook(fopen_lio("r+")); if (wq) lio_wq_enable(fd, 64);
        n = lio_fs_writev(fs, fd, v, 3, 0); check(n == tot, "%s good writev returned %zd", W, n); n = lio_fs_writev(fs, fd, v, 1, 2*MI); check(n == 1*MI, "%s good writev of one returned %zd", W, n);
        fail_writes = 1; BAD("failed writev", lio_fs_writev(fs, fd, v, 3, 4*MI)); BAD("failed writev of one buffer", lio_fs_writev(fs, fd, v, 1, 4*MI)); BAD("failed pwrite", lio_fs_pwrite(fs, fd, b, 2*MI, 4*MI)); BAD("failed write", lio_fs_write(fs, fd, b, 2*MI));
        st = gop_sync_exec_status(lio_write_gop(fd, b, 2*MI, 4*MI, NULL)); check(!OKST(st.op_status) && (st.error_code < 0), "%s lio_write_gop status=%d code=%d", W, st.op_status, st.error_code); fail_writes = 0;
        fail_reads = 1; BAD("failed readv", lio_fs_readv(fs, fd, v, 3, 4*MI)); BAD("failed pread", lio_fs_pread(fs, fd, b, 2*MI, 4*MI)); fail_reads = 0; memset(b, 'B', 4*MI);
        n = lio_fs_writev(fs, fd, v, 3, 6*MI); check(n == tot, "%s good writev after returned %zd", W, n); n = lio_fs_readv(fs, fd, v, 3, 7*MI); check(n == 1*MI, "%s readv over the end returned %zd", W, n); n = lio_fs_readv(fs, fd, v, 3, 8*MI); check(n == 0, "%s readv at the end returned %zd", W, n);
        fclose_lio(fd);
        rfd = fopen_lio("r"); n = lio_read(rfd, b, 4*MI, 4*MI, NULL); { ex_off_t i, bad = 0; for (i=0; i<4*MI; i++) if (b[i] != ((i < 2*MI) ? 'A' : 'B')) bad++; check((n == 4*MI) && !bad, "%s: wrong data " XOT, W, bad); } fclose_lio(rfd); memset(b, 'B', 4*MI);
        fill(5000); rfd = fopen_lio("r"); if (wq) lio_wq_enable(rfd, 64); BAD("writev to a read only file", lio_fs_writev(fs, rfd, v, 3, 0)); BAD("pwrite to a read only file", lio_fs_pwrite(fs, rfd, b, 100, 0)); fclose_lio(rfd); check_file("read only", 5000, 'A');
    }
    rm_file(); free(b);
}
//** --- An open with truncate where the truncate can't be done.   Needs the stream buffer
static void failtrunc()
{
    lio_fd_t *hfd, *fd; gop_op_status_t st; ex_off_t sz = 8*MI;
    fill(sz); hfd = hook(fopen_lio("r+")); if (!hfd->fh->stream) { printf("  needs the stream buffer\n"); fclose_lio(hfd); rm_file(); return; }
    wr(hfd, 'A', 4096, 4096); fail_writes = 1; fd = open_flags(lio_fopen_flags("w"), &st); fail_writes = 0;
    check(!fd && !OKST(st.op_status) && (st.error_code < 0), "open that can't truncate: fd=%p status=%d code=%d", fd, st.op_status, st.error_code); check(lio_size(hfd) == sz, "size=" XOT, lio_size(hfd)); printf("  open that can't truncate: fd=%p status=%d code=%d size=" XOT " ref_count=%d\n", fd, st.op_status, st.error_code, lio_size(hfd), hfd->fh->ref_count);
    if (fd) { fclose_lio(fd); }
    check((hfd->fh->ref_count == 1) && (hfd->fh->ref_write == 1), "ref_count=%d ref_write=%d", hfd->fh->ref_count, hfd->fh->ref_write);
    check(rd(hfd, 4096, 0) == 4096, "read after"); fd = fopen_lio("w"); check(lio_size(hfd) == 0, "the next one works. size=" XOT, lio_size(hfd)); wr(fd, 'N', 100, 0); fclose_lio(fd); fclose_lio(hfd); check_file("after", 100, 'N'); rm_file();
}
int main(int argc, char **argv)
{
    char *mode; int n;
    lio_init(&argc, &argv); if (argc < 3) return(1);
    t = lio_path_resolve(lio_gc->auto_translate, argv[1]); mode = argv[2]; n = (argc > 3) ? atoi(argv[3]) : 10;
    setvbuf(stdout, NULL, _IOLBF, 0); signal(SIGALRM, hung); alarm(270);
    fs = lio_fs_create(lio_gc->ifd, "lfs", lio_gc, getuid(), getgid());
    if (!strcmp(mode, "otrunc")) otrunc();
    else if (!strcmp(mode, "race")) { race(n, 0); race(n, 1); }
    else if (!strcmp(mode, "ioerr")) ioerr();
    else if (!strcmp(mode, "failtrunc")) failtrunc();
    printf("RESULT %s: %s (%d wrong of %d)\n", mode, nfail ? "FAIL" : "PASS", nfail, nchecks); fflush(stdout);
    if (fs) lio_fs_destroy(fs);
    lio_path_release(&t);
    lio_shutdown();
    return(0);
}
