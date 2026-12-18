//** Tests opening a file by its name and through symlinks.    usage: sym_test LIO_COMMON_OPTIONS base_path MODE [n]
//** base.a = file   base.l -> base.a   base.c -> base.l   base.d -> the directory   base.b = broken link
//** MODE rel makes its own: relative links in the middle of a path (see reltest())
#include <stdio.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <signal.h>
#include <unistd.h>
#include <sys/stat.h>
#include <apr_time.h>
#include <gop/gop.h>
#include <gop/opque.h>
#include <gop/tp.h>
#include <lio/lio.h>
#include <lio/fs.h>
#include <lio/os.h>
#include <tbx/type_malloc.h>
void _tm_free(void *ptr);  //** liblio's values carry the toolbox's malloc header, which this file isn't built with
#undef tbx_free
#define tbx_free _tm_free
#include "skiplist.h"
#include <tbx/list.h>
#include <lio/segment.h>
#include "lio.h"
#define KI 1024LL
#define MI (1024LL*1024)
#define OKST(e) ((e) == OP_STATE_SUCCESS)
static lio_path_tuple_t t; static lio_config_t *lc; static lio_fs_t *fs;
static char A[4096], A2[4096], L[4096], C[4096], D[4096], DA[4096], DL[4096], B[4096], LD[4096];
static int nfail = 0, nchecks = 0;
static void check(int ok, const char *fmt, ...)
{
    va_list ap; char b[512];
    __sync_fetch_and_add(&nchecks, 1); if (ok) return;
    va_start(ap, fmt); vsnprintf(b, sizeof(b), fmt, ap); va_end(ap);
    if (__sync_add_and_fetch(&nfail, 1) <= 25) printf("  WRONG  %s\n", b);
}
static void hung(int sig) { (void)sig; printf("RESULT: FAIL (hung)\n"); fflush(stdout); _exit(1); }
static lio_fd_t *op(const char *p, const char *mode, gop_op_status_t *st) { lio_fd_t *fd = NULL; gop_op_status_t s = gop_sync_exec_status(lio_open_gop(lc, t.creds, (char *)p, lio_fopen_flags(mode), NULL, &fd, 20)); if (st) *st = s; return(fd); }
static lio_fd_t *xop(const char *p, const char *mode) { lio_fd_t *fd = op(p, mode, NULL); if (!fd) { printf("  WRONG  open(%s,%s) failed\nRESULT: FAIL\n", p, mode); exit(1); } return(fd); }
static int cl(lio_fd_t *fd) { return(gop_sync_exec(lio_close_gop(fd))); }
static void rm(const char *p) { int ft = lio_exists(lc, t.creds, (char *)p); if (ft) gop_sync_exec(lio_remove_gop(lc, t.creds, (char *)p, NULL, (ft & OS_OBJECT_SYMLINK_FLAG) ? OS_OBJECT_SYMLINK_FLAG : ft)); }
static void ln(const char *target, const char *p) { if (!OKST(gop_sync_exec(lio_link_gop(lc, t.creds, 1, (char *)target, (char *)p, NULL)))) printf("  WRONG  ln -s %s %s failed\n", target, p); }
static int wr(lio_fd_t *fd, char c, ex_off_t len, ex_off_t off) { char *b = malloc(len); memset(b, c, len); int n = lio_write(fd, b, len, off, NULL); free(b); return(n == len); }
static int is(lio_fd_t *fd, char c, ex_off_t len, ex_off_t off) { char *b = malloc(len); memset(b, 0, len); ex_off_t i, n = lio_read(fd, b, len, off, NULL); for (i=0; (n == len) && (i < len) && (b[i] == c); i++) {} free(b); return((n == len) && (i == len)); }
static void fillp(const char *p, ex_off_t size, char c) { lio_fd_t *fd; rm(p); fd = xop(p, "w+"); if (size > 0) wr(fd, c, size, 0); cl(fd); }
static int nopen() { int n; lio_lock(lc); n = tbx_list_key_count(lc->open_index); lio_unlock(lc); return(n); }
static ex_off_t statsize(const char *p) { struct stat s; if (lio_stat(lc, t.creds, (char *)p, &s, NULL, 0, 1) != 0) return(-1); return(s.st_size); }
static void cleanup() { rm(L); rm(C); rm(D); rm(B); rm(LD); rm(A); rm(A2); }
static void setup(ex_off_t size) { cleanup(); fillp(A, size, 'A'); ln(A, L); ln(L, C); char *e = strrchr(A, '/'); *e = 0; ln(A, D); *e = '/'; }

//** --- Both names at once using the LIO API
static void share()
{
    const char *alias[] = { L, C, DA, DL }, *an[] = { "link", "link to a link", "dir link", "link in a dir link" }; ex_off_t sizes[] = { 0, 5000, 1*MI, 3*MI+12345 }, sz, end; int a, s, o, k; lio_fd_t *f1, *f2; char w[256]; const char *p1, *p2; gop_op_status_t st;
    setup(5000);
    for (a=0; a<4; a++) for (s=0; s<4; s++) for (o=0; o<2; o++) for (k=0; k<2; k++) {
        sz = sizes[s]; p1 = o ? alias[a] : A; p2 = o ? A : alias[a]; snprintf(w, sizeof(w), "%s size=" XOT " %s first, close the %s first", an[a], sz, o ? "link" : "name", k ? "1st" : "2nd"); fillp(A, sz, 'A');
        f1 = xop(p1, "r+"); f2 = xop(p2, "r+"); check(f1->fh == f2->fh, "%s: 2 handles", w); if (f1->fh != f2->fh) { cl(f1); cl(f2); continue; }  //** Going further crashes
        check((f1->fh->ref_count == 2) && (f1->fh->ref_write == 2), "%s: refs", w); check(strcmp(f1->fh->fname, A) == 0 || a >= 2, "%s: fname=%s", w, f1->fh->fname);
        check(wr(f1, 'B', 4096, 0) && is(f2, 'B', 4096, 0), "%s: 2nd doesn't see the 1st's write", w);
        end = (sz > 4096) ? sz : 4096; check(wr(f2, 'C', 1000, end) && is(f1, 'C', 1000, end), "%s: 1st doesn't see the 2nd's write", w); end += 1000;
        check((lio_size(f1) == end) && (lio_size(f2) == end), "%s: size=" XOT, w, lio_size(f1)); check(statsize(A) == end, "%s: stat(name)=" XOT " should be " XOT, w, statsize(A), end); check(statsize(alias[a]) == end, "%s: stat(link)=" XOT " should be " XOT, w, statsize(alias[a]), end);
        check(OKST(cl(k ? f1 : f2)), "%s: close", w); f1 = k ? f2 : f1; check(wr(f1, 'D', 500, 100) && is(f1, 'B', 100, 0), "%s: after the close", w); check(OKST(cl(f1)), "%s: close 2", w);
        f1 = xop(A, "r"); check((lio_size(f1) == end) && is(f1, 'B', 100, 0) && is(f1, 'D', 500, 100) && is(f1, 'B', 3496, 600) && is(f1, 'C', 1000, end-1000) && ((sz <= 4096) || is(f1, 'A', sz-4096, 4096)), "%s: wrong data at the end. size=" XOT, w, lio_size(f1)); cl(f1);
        //** Truncate on open while the other has it open
        f1 = xop(p1, "r+"); f2 = xop(p2, "w"); check((lio_size(f1) == 0) && (lio_size(f2) == 0), "%s: open with truncate. size=" XOT, w, lio_size(f1)); wr(f2, 'E', 100, 0); cl(f2); check(is(f1, 'E', 100, 0), "%s: after the truncate", w); cl(f1);
        f1 = xop(p2, "r"); check((lio_size(f1) == 100) && is(f1, 'E', 100, 0), "%s: file after the truncate", w); cl(f1); check(nopen() == 0, "%s: %d still open", w, nopen());
    }
    //** Each alone has to keep working
    for (a=0; a<4; a++) for (s=0; s<4; s++) { fillp(A, sizes[s], 'A'); f1 = xop(alias[a], "r+"); wr(f1, 'Z', 3000, 100); check(statsize(alias[a]) == ((sizes[s] > 3100) ? sizes[s] : 3100), "alone %s size=" XOT ": stat=" XOT, an[a], sizes[s], statsize(alias[a])); cl(f1); f1 = xop(A, "r"); check(is(f1, 'Z', 3000, 100), "alone %s", an[a]); cl(f1); f1 = xop(alias[a], "w"); wr(f1, 'Y', 10, 0); cl(f1); check(statsize(A) == 10, "alone %s w", an[a]); f1 = xop(alias[a], "a"); lio_write(f1, "YY", 2, -1, NULL); cl(f1); check(statsize(A) == 12, "alone %s a: " XOT, an[a], statsize(A)); }
    //** Point the link at another file while it's open
    setup(5000); fillp(A2, 3*MI, '2'); f1 = xop(L, "r+"); rm(L); ln(A2, L); f2 = xop(L, "r+"); check((f1->fh != f2->fh) && is(f1, 'A', 5000, 0) && is(f2, '2', 3*MI, 0), "moved the link"); wr(f1, '1', 10, 0); wr(f2, '3', 10, 0); cl(f1); cl(f2); f1 = xop(A, "r"); f2 = xop(A2, "r"); check(is(f1, '1', 10, 0) && is(f2, '3', 10, 0) && is(f1, 'A', 4990, 10), "moved the link: data"); cl(f1); cl(f2);
    check(nopen() == 0, "%d still open at the end", nopen()); cleanup();
}

//** --- Links that go nowhere
static void broken()
{
    lio_fd_t *f1; gop_op_status_t st; int k;
    //** These should fail but not crash
    setup(5000); rm(A); const char *m[] = { "r", "r+", "w", "a" }; for (k=0; k<4; k++) { f1 = op(L, m[k], &st); printf("  deleted target   open(%s) fd=%d status=%d code=%d\n", m[k], f1 != NULL, st.op_status, st.error_code); if (f1) { printf("    fname=%s\n", f1->fh->fname); cl(f1); } }
    rm(L); ln("/no.such.dir/no.such.file", B); for (k=0; k<4; k++) { f1 = op(B, m[k], &st); printf("  broken link      open(%s) fd=%d status=%d code=%d\n", m[k], f1 != NULL, st.op_status, st.error_code); if (f1) { printf("    fname=%s\n", f1->fh->fname); cl(f1); } }
    for (k=0; k<4; k++) { f1 = op(D, m[k], &st); printf("  link to a dir    open(%s) fd=%d status=%d code=%d\n", m[k], f1 != NULL, st.op_status, st.error_code); if (f1) cl(f1); }
    rm(LD); ln("/", LD); { char rp[OS_PATH_MAX]; memset(rp, '#', 50); rp[50] = 0; int r = lio_realpath(lc, t.creds, LD, rp); printf("  link to /  realpath err=%d [%s]  fname=\n", r, rp); } for (k=0; k<4; k++) { f1 = op(LD, m[k], &st); printf("  link to /        open(%s) fd=%d status=%d code=%d\n", m[k], f1 != NULL, st.op_status, st.error_code); if (f1) { printf("    fname=%s\n", f1->fh->fname); cl(f1); } }
    { lio_fd_t *f2; f1 = op(D, "r", NULL); char dd[4096]; strcpy(dd, A); *strrchr(dd, '/') = 0; f2 = op(dd, "r", NULL); printf("  dir by name and link: fd=%d %d same handle=%d\n", f1 != NULL, f2 != NULL, f1 && f2 && (f1->fh == f2->fh)); if (f1) cl(f1); if (f2) cl(f2); }
    check(nopen() == 0, "%d still open", nopen()); rm(A); cleanup();
}

//** --- Same thing but from many threads
#define NT 8
static volatile int stop; static long nops; static char last[NT];
static void *worker(void *arg)
{
    int me = (int)(long)arg, i, n = 0; unsigned int seed = me*7919+1; const char *p[] = { A, L, C, DL }; lio_fd_t *fd;
    while (!stop) {
        fd = xop(p[rand_r(&seed) % 4], "r+"); 
        for (i=0; i<(int)(rand_r(&seed) % 4); i++) { if (last[me]) check(is(fd, last[me], 64*KI, me*64*KI), "thread %d: what it wrote is gone", me); char c = 'a' + (n++ % 26); check(wr(fd, c, 64*KI, me*64*KI), "write"); last[me] = c; check(is(fd, c, 64*KI, me*64*KI), "thread %d: read back", me); }
        check(OKST(cl(fd)), "close"); __sync_fetch_and_add(&nops, 1);
    }
    return(NULL);
}
static void stress(int secs, ex_off_t size)
{
    pthread_t th[NT]; long i; lio_fd_t *fd;
    setup(size); memset(last, 0, sizeof(last)); stop = 0; for (i=0; i<NT; i++) pthread_create(&th[i], NULL, worker, (void *)i); sleep(secs); stop = 1; for (i=0; i<NT; i++) pthread_join(th[i], NULL);
    fd = xop(A, "r"); for (i=0; i<NT; i++) if (last[i]) check(is(fd, last[i], 64*KI, i*64*KI), "thread %ld: wrong at the end", i); check(lio_size(fd) == size, "size=" XOT, lio_size(fd)); cl(fd); check(nopen() == 0, "%d still open", nopen()); printf("  size=" XOT ": %ld opens\n", size, nops); cleanup();
}

//** --- The FS layer
static lio_fd_t *fop(const char *p, const char *m) { lio_fd_t *fd = lio_fs_open(fs, NULL, p, lio_fopen_flags(m)); if (!fd) { printf("  WRONG  fs_open(%s)\nRESULT: FAIL\n", p); exit(1); } return(fd); }
static int ex(const char *p) { return(lio_exists(lc, t.creds, (char *)p)); }
static int good(const char *p, char c, ex_off_t sz) { lio_fd_t *fd; int ok; if (!ex(p)) return(0); fd = op(p, "r", NULL); if (!fd) return(0); ok = (lio_size(fd) == sz) && is(fd, c, sz, 0); cl(fd); return(ok); }
static int fsis(lio_fd_t *fd, char c, ex_off_t sz) { char *b = malloc(sz); ex_off_t i; ssize_t n = lio_fs_pread(fs, fd, b, sz, 0); for (i=0; (i<sz) && (b[i] == c); i++) {} free(b); return((n == sz) && (i == sz)); }
static int fswr(lio_fd_t *fd, char c, ex_off_t sz) { char *b = malloc(sz); memset(b, c, sz); ssize_t n = lio_fs_pwrite(fs, fd, b, sz, 0); free(b); return(n == sz); }
static void fstests(ex_off_t sz)
{
    lio_fd_t *f, *f2; struct stat s, s2; char hid[4096]; int i; const char *nm[] = { L, C };
    for (i=0; i<2; i++) { const char *K = nm[i];
        #define W(x) "size=" XOT " %s: " x, sz, i ? "link to a link" : "link"
        setup(sz); f = fop(K, "r+"); check(lio_fs_is_open(fs, A) != 0, W("the file should show as open")); check(lio_fs_fstat(fs, f, &s) == 0 && S_ISREG(s.st_mode) && (s.st_size == sz), W("fstat size=%lld mode=%o"), (long long)s.st_size, s.st_mode); lio_fs_stat(fs, NULL, A, &s2, NULL, 0, 1); check(s.st_ino == s2.st_ino, W("fstat inode"));
        check(lio_fs_close(fs, f) == 0, W("close")); check((lio_fs_is_open(fs, K) == 0) && (lio_fs_is_open(fs, A) == 0), W("still open after closing it. link=%d name=%d"), lio_fs_is_open(fs, K), lio_fs_is_open(fs, A));
        check((lio_fs_unlink(fs, NULL, K) == 0) && (ex(K) == 0), W("removed the link after closing it but it's still there")); check(good(A, 'A', sz), W("file after removing the link"));
        setup(sz); f = fop(K, "r+"); check(lio_fs_unlink(fs, NULL, K) == 0, W("unlink")); check(ex(K) == 0, W("removed the link while it's open but it's still there")); check(fswr(f, 'B', sz), W("write after")); lio_fs_close(fs, f); check(ex(K) == 0, W("the link came back")); check(good(A, 'B', sz), W("removing the open link broke the file"));
        setup(sz); f = fop(K, "r+"); check(lio_fs_unlink(fs, NULL, A) == 0, W("unlink the file")); check(ex(A) == 0, W("file still there")); check(fsis(f, 'A', sz), W("removed the file while it's open through the link and now it can't be read")); strncpy(hid, f->fh->fname, sizeof(hid)-1); lio_fs_close(fs, f); check((ex(A) == 0) && (ex(hid) == 0), W("file not removed at the end")); if (ex(hid)) { printf("  cleaning up %s\n", hid); rm(hid); }
        setup(sz); f = fop(K, "r+"); check(lio_fs_rename(fs, NULL, A, A2) == 0, W("rename")); check(fswr(f, 'C', sz), W("write after the rename")); check(lio_fs_close(fs, f) == 0, W("close after the rename")); check(good(A2, 'C', sz), W("file wrong after being renamed while open through the link")); check((lio_fs_is_open(fs, A2) == 0) && (lio_fs_is_open(fs, A) == 0), W("still open after the rename")); check(ex(A) == 0, W("renamed file came back"));
        setup(sz); rm(A2); f = fop(K, "r+"); if (i == 0) { check(lio_fs_rename(fs, NULL, K, A2) == 0, W("rename the link")); check(fswr(f, 'C', sz), W("write after renaming the link")); lio_fs_close(fs, f); check(good(A, 'C', sz) && good(A2, 'C', sz) && (ex(A) & OS_OBJECT_SYMLINK_FLAG) == 0 && (ex(A2) & OS_OBJECT_SYMLINK_FLAG), W("after renaming the link")); check((lio_fs_is_open(fs, A2) == 0) && (lio_fs_is_open(fs, K) == 0), W("still open after renaming the link")); rm(A2); } else lio_fs_close(fs, f);
        setup(sz); f = fop(A, "r+"); f2 = fop(K, "r+"); if (f->fh != f2->fh) { check(0, W("2 handles")); lio_fs_close(fs, f2); } else { lio_fs_close(fs, f2); check(lio_fs_is_open(fs, A) != 0, W("closing the link made the file look closed")); check(lio_fs_unlink(fs, NULL, A) == 0, W("unlink")); check(fsis(f, 'A', sz), W("removed the file while open and now it can't be read")); } lio_fs_close(fs, f); check(ex(A) == 0, W("removed file still there"));
        setup(sz); f = fop(K, "r"); f2 = fop(K, "r"); lio_fs_close(fs, f); check(lio_fs_is_open(fs, A) != 0, W("twice")); lio_fs_close(fs, f2); check((lio_fs_is_open(fs, A) == 0) && (lio_fs_is_open(fs, K) == 0), W("twice: still open"));
        check(nopen() == 0, W("%d handles still open"), nopen()); cleanup();
    }
}
//** --- Stat when the FS layer is using locks
static void locktest()
{
    struct stat s; lio_fd_t *f; int i, j, e; apr_time_t now; double dt; const char *o[] = { A, L, C }, *on[] = { "name", "link", "link to a link" };
    for (i=0; i<3; i++) { setup(3*MI); f = fop(o[i], "r+"); check(f->ofd != NULL, "locks are off"); fswr(f, 'B', 3*MI+10); for (j=0; j<3; j++) { for (e=0; e<3; e++) { now = apr_time_now(); int r = (e == 2) ? lio_fs_fstat(fs, f, &s) : lio_fs_stat(fs, NULL, o[j], &s, NULL, e, 1); dt = (apr_time_now()-now)/1e6; check((r == 0) && (dt < 2), "open by %s, %s(%s): err=%d took %.1lfs", on[i], (e == 2) ? "fstat" : (e ? "lstat" : "stat"), on[j], r, dt); if (e != 1) check(s.st_size == 3*MI+10, "open by %s, %s(%s): size=%lld", on[i], e ? "fstat" : "stat", on[j], (long long)s.st_size); if (dt > 2) printf("  open by %s, %s(%s): err=%d took %.1lfs\n", on[i], (e == 2) ? "fstat" : (e ? "lstat" : "stat"), on[j], r, dt); } } lio_fs_close(fs, f); } cleanup();
}
static void rpdbg()
{
    struct stat s; lio_fd_t *f; int i, e; char rp[OS_PATH_MAX]; const char *o[] = { A, L, C };
    setup(3*MI); f = fop(A, "r+"); printf("DBG fd->path=%s is_open=%d\n", f->path, lio_fs_is_open(fs, f->path));
    for (i=0; i<3; i++) { for (e=0; e<3; e++) { memset(rp, '#', 200); rp[200] = 0; int r = lio_fs_realpath(fs, o[i], rp); printf("DBG %s try %d: err=%d realpath=[%s] open=%d\n", o[i], e, r, rp, lio_fs_is_open(fs, rp)); apr_time_t n = apr_time_now(); if (e < 2) { r = lio_fs_stat(fs, NULL, o[i], &s, NULL, e, 1); printf("DBG    stat follow=%d err=%d %.1lfs\n", !e, r, (apr_time_now()-n)/1e6); } } }
    lio_fs_close(fs, f); cleanup();
}
//** --- Relative links in the middle of a path, which the attribute cache (os_timecache) has to follow from where the
//** link really is, like the server does.  base.rx points to "<this directory without its leading />/base.dd", which leads
//** to <dir>/<dir>/base.dd, but taken from / it leads to <dir>/base.dd, a different directory with a different file in
//** it.  base.sd -> base.pd/real, and real/up -> ../base.x, which is base.pd/base.x, but going up from base.sd instead
//** leads to <dir>/base.x.  base.nl -> base.nd, which only has a symlink to base.rd/RFN in it, so nothing looks in it
//** and the cache doesn't have it until it's looked up by name.  The files are all named RFN, and neither /RFN nor
//** <dir>/RFN exist, so finding one means a link was taken to the wrong directory.  Relative attribute links go from
//** the object if it's a directory and from its directory otherwise, which leads to a different value than the other
//** way around.
#define RFN "sym_test.rel"
#define KV "user.sym_test.v"
#define KL "user.sym_test.l"
#define KN "user.sym_test.n"
static char DIRP[4096], RD[4096], RL[4096], RS[4096], SL[4096], RA[4096], RX[4096], DD[4096], MD[4096], PD[4096], PR[4096], PU[4096], PX[4096], SD[4096], SDU[4096], SX[4096], XD[4096], NL[4096], ND[4096], AD[4096], AF[4096], AOU[4096], AOD[4096], AN[4096];
static void mkd(const char *p) { if (!OKST(gop_sync_exec(lio_mkpath_gop(lc, t.creds, (char *)p, OS_OBJECT_DIR_FLAG, NULL, NULL, NULL, NULL, NULL, 0)))) printf("  WRONG  mkdir %s failed\n", p); }
static void aset(const char *p, const char *key, const char *v) { if (!OKST(lio_setattr(lc, t.creds, p, NULL, (char *)key, (void *)v, strlen(v)))) printf("  WRONG  setattr %s %s failed\n", p, key); }
static void aget(const char *p, const char *key, char *b, int n) { char *v = NULL; int vs = -1000; b[0] = 0; if (OKST(lio_getattr(lc, t.creds, p, NULL, (char *)key, (void **)&v, &vs)) && v && (vs > 0)) snprintf(b, n, "%.*s", vs, v); else snprintf(b, n, "(none)"); if (v) tbx_free(v); }
static void alink(const char *holder, const char *key, const char *src, const char *skey)
{
    os_fd_t *fd = NULL; char *sp = (char *)src, *sk = (char *)skey, *dk = (char *)key;
    if (!OKST(gop_sync_exec(os_open_object(lc->os, t.creds, (char *)holder, OS_MODE_READ_IMMEDIATE, NULL, &fd, 30)))) { printf("  WRONG  open %s failed\n", holder); return; }
    if (!OKST(gop_sync_exec(os_symlink_multiple_attrs(lc->os, t.creds, &sp, &sk, fd, &dk, 1)))) printf("  WRONG  attribute link %s %s -> %s/%s failed\n", holder, key, src, skey);
    gop_sync_exec(os_close_object(lc->os, fd));
}
static void relcleanup()
{
    char p[4200]; const char *dirs[] = { RD, DD, MD, PX, XD, ND }; int i; size_t n = strlen(DIRP);
    rm(RL); rm(SL); rm(RS); rm(RA); rm(RX); rm(SD); rm(PU); rm(PR); rm(NL); rm(AF); rm(AOD); rm(AN); rm(AD); rm(AOU);
    for (i=0; i<6; i++) { snprintf(p, sizeof(p), "%s/" RFN, dirs[i]); rm(p); }
    rm(RD); rm(DD); rm(PX); rm(PD); rm(XD); rm(ND); strcpy(p, MD); while (strlen(p) > n) { rm(p); *strrchr(p, '/') = 0; }  //** MD and the directories made for it
}
static void relattr()
{
    const char *nm[] = { "relative attribute link with .. on a file", "relative attribute link on a directory", "relative attribute link on a directory to something not looked up yet" };
    const char *hold[] = { AF, AD, AD }, *key[] = { KL, KL, KN }, *want[] = { "up", "down", "an" }, *own[] = { AOU, AOD, AD }, *ownv[] = { "up", "down", "self" };
    char b[256], tgt[4200]; int c, k, p;
    mkd(AOU); mkd(AOD); mkd(AN); fillp(AF, 10, 'F');
    aset(AOU, KV, "up"); aset(AOD, KV, "down"); aset(AN, KV, "an"); aset(AD, KV, "self");
    snprintf(tgt, sizeof(tgt), "../%s", strrchr(AOU, '/')+1); alink(AF, KL, tgt, KV); alink(AD, KL, strrchr(AOD, '/')+1, KV); alink(AD, KN, strrchr(AN, '/')+1, KV);
    for (p=0; p<2; p++) {
        for (c=0; c<3; c++) aget(own[c], KV, b, sizeof(b));  //** Puts the values they could be confused with in the cache
        if (p) aget(AN, KV, b, sizeof(b));
        for (c=0; c<3; c++) for (k=0; k<2; k++) { aget(hold[c], key[c], b, sizeof(b)); check(strcmp(b, want[c]) == 0, "%s, %s, look up %d: %s", nm[c], p ? "target looked up" : "target not looked up", k+1, b); }
        for (c=0; c<3; c++) { aget(own[c], KV, b, sizeof(b)); check(strcmp(b, ownv[c]) == 0, "%s: %s's own " KV " changed to %s", p ? "target looked up" : "target not looked up", own[c], b); }
    }
}
static void reltest()
{
    const char *nm[] = { "relative link", "relative link with ..", "absolute link", "relative link that also leads somewhere from /", "link with .. in a symlinked directory", "path with .. after a symlinked directory", "relative link to a directory not looked in" };
    const char *lk[] = { RL, SL, RA, RX, SDU, SX, NL }, *tg[] = { RD, RD, RD, MD, PX, PX, ND }, *rpt[] = { RD, RD, RD, MD, PX, PX, RD };  //** rpt: where the realpath is
    ex_off_t tsz[] = { 1111, 1111, 1111, 3333, 4444, 4444, 1111 }; char tch[] = { 'R', 'R', 'R', 'M', 'X', 'X', 'R' };
    const char *dec[] = { DD, XD }; ex_off_t dsz[] = { 2222, 5555 }; ino_t dino[2]; const char *none[] = { "", DIRP };
    char via[4200], tf[4200], df[4200], tgt[4200], rp[OS_PATH_MAX], w[512]; const char *when; struct stat s; ino_t ino[7], vino[7][2]; int c, k, p, r; lio_fd_t *fd;
    relcleanup(); mkd(RD); mkd(RS); mkd(DD); mkd(MD); mkd(PR); mkd(PX); mkd(XD); mkd(ND); mkd(AD);
    snprintf(tf, sizeof(tf), "%s/" RFN, RD); fillp(tf, 1111, 'R'); snprintf(tf, sizeof(tf), "%s/" RFN, MD); fillp(tf, 3333, 'M'); snprintf(tf, sizeof(tf), "%s/" RFN, PX); fillp(tf, 4444, 'X');
    for (c=0; c<2; c++) { snprintf(df, sizeof(df), "%s/" RFN, dec[c]); fillp(df, dsz[c], 'D'); }
    ln(strrchr(RD, '/')+1, RL); snprintf(tgt, sizeof(tgt), "../%s", strrchr(RD, '/')+1); ln(tgt, SL); ln(RD, RA); snprintf(tgt, sizeof(tgt), "%s/%s", DIRP+1, strrchr(DD, '/')+1); ln(tgt, RX);
    snprintf(tgt, sizeof(tgt), "%s/real", strrchr(PD, '/')+1); ln(tgt, SD); snprintf(tgt, sizeof(tgt), "../%s", strrchr(PX, '/')+1); ln(tgt, PU); ln(strrchr(ND, '/')+1, NL);
    snprintf(tf, sizeof(tf), "%s/" RFN, RD); snprintf(df, sizeof(df), "%s/" RFN, ND); ln(tf, df);  //** Making a symlink in it doesn't put base.nd in the cache
    for (c=0; c<2; c++) { snprintf(df, sizeof(df), "%s/" RFN, dec[c]); r = lio_stat(lc, t.creds, df, &s, NULL, 0, 0); check((r == 0) && (s.st_size == dsz[c]), "%s: err=%d size=%lld", df, r, (long long)s.st_size); dino[c] = s.st_ino; }  //** In the cache now
    for (p=0; p<2; p++) {
        when = p ? "target looked up by name" : "target not looked up by name";
        r = lio_stat(lc, t.creds, PR, &s, NULL, 0, 0); check(r == 0, "%s: err=%d", PR, r);  //** So the cache follows the link in it
        if (p) for (c=0; c<7; c++) { snprintf(tf, sizeof(tf), "%s/" RFN, tg[c]); r = lio_stat(lc, t.creds, tf, &s, NULL, 0, 0); check((r == 0) && (s.st_size == tsz[c]), "%s: err=%d size=%lld", tf, r, (long long)s.st_size); ino[c] = s.st_ino; }
        for (c=0; c<7; c++) {
            snprintf(via, sizeof(via), "%s/" RFN, lk[c]); snprintf(tf, sizeof(tf), "%s/" RFN, rpt[c]);
            for (k=0; k<2; k++) {  //** The 1st look up can put the link in the cache, and the 2nd uses it
                snprintf(w, sizeof(w), "%s, %s, look up %d", nm[c], when, k+1);
                memset(&s, 0, sizeof(s)); r = lio_stat(lc, t.creds, via, &s, NULL, 0, 0); check((r == 0) && (s.st_size == tsz[c]), "%s: stat err=%d size=%lld should be " XOT, w, r, (long long)s.st_size, tsz[c]);
                if (p) check(s.st_ino == ino[c], "%s: inode isn't the target's", w); else vino[c][k] = s.st_ino;
                check((ex(via) & (OS_OBJECT_FILE_FLAG|OS_OBJECT_DIR_FLAG)) == OS_OBJECT_FILE_FLAG, "%s: exists=%d", w, ex(via));
                memset(rp, 0, sizeof(rp)); r = lio_realpath(lc, t.creds, via, rp); check((r == 0) && (strcmp(rp, tf) == 0), "%s: realpath err=%d [%s] should be %s", w, r, rp, tf);
            }
            fd = op(via, "r", NULL); check((fd != NULL) && (lio_size(fd) == tsz[c]) && is(fd, tch[c], tsz[c], 0), "%s, %s: reading it gets the wrong data. size=" XOT, nm[c], when, fd ? lio_size(fd) : -1); if (fd) cl(fd);
        }
        for (c=0; c<2; c++) { snprintf(df, sizeof(df), "%s/" RFN, dec[c]); r = lio_stat(lc, t.creds, df, &s, NULL, 0, 0); check((r == 0) && (s.st_size == dsz[c]) && (s.st_ino == dino[c]), "%s: %s changed. err=%d size=%lld inode %s", when, df, r, (long long)s.st_size, (s.st_ino == dino[c]) ? "same" : "changed"); }
        for (c=0; c<2; c++) { snprintf(df, sizeof(df), "%s/" RFN, none[c]); r = lio_stat(lc, t.creds, df, &s, NULL, 0, 0); check(r != 0, "%s: %s shows up. size=%lld", when, df, (long long)s.st_size); }  //** exists() isn't cached
    }
    for (c=0; c<7; c++) for (k=0; k<2; k++) check(vino[c][k] == ino[c], "%s, target not looked up by name, look up %d: inode isn't the target's", nm[c], k+1);
    relattr();
    check(nopen() == 0, "%d still open", nopen()); relcleanup();
}
int main(int argc, char **argv)
{
    char *m; int n; const char *b;
    lio_init(&argc, &argv); if (argc < 3) return(1);
    t = lio_path_resolve(lio_gc->auto_translate, argv[1]); m = argv[2]; n = (argc > 3) ? atoi(argv[3]) : 10; lc = t.lc; b = strrchr(t.path, '/')+1;
    sprintf(A, "%s.a", t.path); sprintf(A2, "%s.a2", t.path); sprintf(L, "%s.l", t.path); sprintf(C, "%s.c", t.path); sprintf(D, "%s.d", t.path); sprintf(DA, "%s/%s.a", D, b); sprintf(DL, "%s/%s.l", D, b); sprintf(B, "%s.b", t.path); sprintf(LD, "%s.ld", t.path);
    strcpy(DIRP, t.path); *strrchr(DIRP, '/') = 0; sprintf(RD, "%s.rd", t.path); sprintf(RL, "%s.rl", t.path); sprintf(RS, "%s.rs", t.path); sprintf(SL, "%s/lnk", RS); sprintf(RA, "%s.ra", t.path); sprintf(RX, "%s.rx", t.path); sprintf(DD, "%s.dd", t.path); sprintf(MD, "%s/%s/%s.dd", DIRP, DIRP+1, b);
    sprintf(PD, "%s.pd", t.path); sprintf(PR, "%s/real", PD); sprintf(PU, "%s/up", PR); sprintf(PX, "%s/%s.x", PD, b); sprintf(SD, "%s.sd", t.path); sprintf(SDU, "%s/up", SD); sprintf(SX, "%s/../%s.x", SD, b); sprintf(XD, "%s.x", t.path); sprintf(NL, "%s.nl", t.path); sprintf(ND, "%s.nd", t.path);
    sprintf(AD, "%s.ad", t.path); sprintf(AF, "%s/%s.af", AD, b); sprintf(AOU, "%s.ao", t.path); sprintf(AOD, "%s/%s.ao", AD, b); sprintf(AN, "%s/%s.an", AD, b);
    setvbuf(stdout, NULL, _IOLBF, 0); signal(SIGALRM, hung); alarm(280);
    fs = lio_fs_create(lio_gc->ifd, "lfs", lio_gc, getuid(), getgid());
    if (!strcmp(m, "share")) share(); else if (!strcmp(m, "broken")) broken(); else if (!strcmp(m, "stress")) { stress(n, 600*KI); stress(n, 4*MI); } else if (!strcmp(m, "fs")) { fstests(5000); fstests(3*MI); } else if (!strcmp(m, "lock")) locktest(); else if (!strcmp(m, "rel")) { if (DIRP[0]) reltest(); else check(0, "rel needs a base path below /"); } else if (!strcmp(m, "rp")) rpdbg();
    printf("RESULT %s: %s (%d wrong of %d)\n", m, nfail ? "FAIL" : "PASS", nfail, nchecks); fflush(stdout);
    if (fs) lio_fs_destroy(fs);
    lio_path_release(&t); lio_shutdown(); return(0);
}
