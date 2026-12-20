//** Hard links, symlinks, renames and removes through the lio_fs API, one mode at a time.   usage: hl_test LIO_COMMON_OPTIONS base_path MODE
//** The "other process" steps run the lio_* tools from $HT_LIO_BIN with the config in $HT_CFG (see env.sh)
#include <stdio.h>
#include <errno.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <unistd.h>
#include <pthread.h>
#include "skiplist.h"
#include <tbx/list.h>
#include <sys/stat.h>
#include <apr_time.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include <lio/fs.h>
#include <lio/os.h>
#include <lio/segment.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
void _tm_free(void *ptr);
#undef tbx_free
#define tbx_free _tm_free
#include "lio.h"
#define MI (1024LL*1024)
#define OKST(e) ((e) == OP_STATE_SUCCESS)
static lio_path_tuple_t t; static lio_config_t *lc; static lio_fs_t *fs;
static char A[4096], H[4096], H2[4096], L[4096], C[4096], X[4096], SD[4096], SL[4096], SG[4096];
static int nfail = 0, nchecks = 0;
static void check(int ok, const char *fmt, ...)
{
    va_list ap; char b[512];
    __sync_fetch_and_add(&nchecks, 1); if (ok) return;
    va_start(ap, fmt); vsnprintf(b, sizeof(b), fmt, ap); va_end(ap);
    if (__sync_add_and_fetch(&nfail, 1) <= (getenv("HL_ALL") ? 2000 : 30)) printf("  WRONG  %s\n", b);
}
static void hung(int sig) { (void)sig; printf("RESULT: FAIL (hung)\n"); fflush(stdout); _exit(1); }
static int ex(const char *p) { return(lio_exists(lc, t.creds, (char *)p)); }
static lio_fd_t *op(const char *p, const char *mode) { lio_fd_t *fd = NULL; gop_sync_exec(lio_open_gop(lc, t.creds, (char *)p, lio_fopen_flags(mode), NULL, &fd, 20)); return(fd); }
//** Cleanup that's safe on the original code as well: a symlink is always removed as just a symlink
static void rm(const char *p) { int ft = ex(p); if (ft) gop_sync_exec(lio_remove_gop(lc, t.creds, (char *)p, NULL, (ft & OS_OBJECT_SYMLINK_FLAG) ? OS_OBJECT_SYMLINK_FLAG : ft)); }
static void ln(int sym, const char *target, const char *p) { if (!OKST(gop_sync_exec(lio_link_gop(lc, t.creds, sym, (char *)target, (char *)p, NULL)))) check(0, "ln %s %s %s failed", sym ? "-s" : "", target, p); }
static char *buf(char c, ex_off_t sz) { ex_off_t i; char *b = malloc(sz); for (i=0; i<sz; i++) b[i] = c + (i % 23); return(b); }
static void fill(const char *p, ex_off_t sz, char c) { lio_fd_t *fd; char *b = buf(c, sz); rm(p); fd = op(p, "w+"); check((fd != NULL) && (lio_write(fd, b, sz, 0, NULL) == sz), "making %s", p); if (fd) gop_sync_exec(lio_close_gop(fd)); free(b); }
static int good(const char *p, ex_off_t sz, char c) { lio_fd_t *fd; char *b, *g; int ok; if (!ex(p) || !(fd = op(p, "r"))) return(0); b = buf(c, sz); g = calloc(1, sz+1); ok = (lio_size(fd) == sz) && (lio_read(fd, g, sz+1, 0, NULL) == sz) && (memcmp(b, g, sz) == 0); gop_sync_exec(lio_close_gop(fd)); free(b); free(g); return(ok); }
static int count(const char *p) { char *v = NULL; int n = -1, vs = -1000; lio_getattr(lc, t.creds, (char *)p, NULL, "os.link_count", (void **)&v, &vs); if (v) { n = atoi(v); tbx_free(v); } return(n); }
static char *exn(const char *p) { char *v = NULL; int vs = -1000000; lio_getattr(lc, t.creds, (char *)p, NULL, "system.exnode", (void **)&v, &vs); return(v); }
//** Can the data still be read with the exnode?
static int readable(const char *text, ex_off_t sz)
{
    lio_exnode_exchange_t *exp = lio_exnode_exchange_text_parse(tbx_stk_strdup(text)); lio_exnode_t *e = lio_exnode_create(); int ok = 0; char *b = malloc(sz); tbx_tbuf_t tb; ex_tbx_iovec_t iov;
    if (lio_exnode_deserialize(e, exp, lc->ess) == 0) { tbx_tbuf_single(&tb, sz, b); ex_iovec_single(&iov, 0, sz); ok = OKST(gop_sync_exec(segment_read(lio_exnode_default_get(e), lc->da, NULL, 1, &iov, &tb, 0, 60))); }
    lio_exnode_exchange_destroy(exp); lio_exnode_destroy(e); free(b); return(ok);
}
static void cleanup() { rm(SL); rm(SD); rm(L); rm(C); rm(X); rm(H2); rm(H); rm(A); }
static void setup(ex_off_t sz, int names) { cleanup(); fill(A, sz, 'a'); if (names >= 1) ln(0, A, H); if (names == 3) ln(0, A, H2); if (names == 1) rm(H); }

//** --- Every way to remove a link with the file linked in different ways
static void rmtest(ex_off_t sz)
{
    const char *how[] = { "remove", "remove with the type", "lio_rm", "fs unlink", "rename over it", "fs rename over it", "recursive lio_rm" }, *nn[] = { "normal file", "1 name left", "2 names", "3 names" }, *lk[] = { "link to the 1st name", "link to the 2nd name", "link to a link", "link in the middle" };
    int h, n, l, ok, left, c0; const char *K; char w[256]; lio_os_regex_table_t *rp;
    for (n=0; n<4; n++) for (l=0; l<4; l++) for (h=0; h<7; h++) {
        if ((l == 1) && (n < 2)) continue;
        if ((h == 6) && (l > 1)) continue;
        setup(sz, n); snprintf(w, sizeof(w), "size=" XOT " %s, %s, %s", sz, nn[n], lk[l], how[h]); c0 = count(A);
        K = L; ln(1, (l == 1) ? H : A, L); if (l >= 2) ln(1, L, C); if (l == 2) K = C;
        if (h == 6) { gop_sync_exec(lio_create_gop(lc, t.creds, SD, OS_OBJECT_DIR_FLAG, NULL, NULL, NULL, NULL, NULL, 0)); ln(1, (l == 1) ? H : A, SL); K = SL; }
        check(good(A, sz, 'a') && good(K, sz, 'a'), "%s: before", w); ok = 0;
        if (h == 0) ok = OKST(gop_sync_exec(lio_remove_gop(lc, t.creds, (char *)K, NULL, 0)));
        if (h == 1) ok = OKST(gop_sync_exec(lio_remove_gop(lc, t.creds, (char *)K, NULL, ex(K))));
        if ((h == 2) || (h == 6)) { rp = lio_os_path_glob2regex((h == 2) ? K : SG); ok = OKST(gop_sync_exec(lio_remove_regex_gop(lc, t.creds, rp, NULL, OS_OBJECT_ANY_FLAG, 1000, 10))); lio_os_regex_table_destroy(rp); }
        if (h == 3) ok = (lio_fs_unlink(fs, NULL, K) == 0);
        if ((h == 4) || (h == 5)) fill(X, 777, 'x');
        if (h == 4) ok = OKST(gop_sync_exec(lio_move_object_gop(lc, t.creds, X, (char *)K)));
        if (h == 5) ok = (lio_fs_rename(fs, NULL, X, K) == 0);
        check(ok, "%s: failed", w);
        if ((h == 4) || (h == 5)) check(good(K, 777, 'x') && !ex(X) && ((ex(K) & OS_OBJECT_SYMLINK_FLAG) == 0), "%s: the link wasn't replaced", w); else check(ex(K) == 0, "%s: the link is still there", w);
        left = good(A, sz, 'a') + ((n >= 2) ? good(H, sz, 'a') : 0) + ((n == 3) ? good(H2, sz, 'a') : 0); check(left == ((n < 2) ? 1 : n), "%s: FILE LOST (%d of %d names good)", w, left, (n < 2) ? 1 : n);
        check(count(A) == c0, "%s: link count %d -> %d", w, c0, count(A)); if ((l >= 1) && (K == C)) check(good(L, sz, 'a'), "%s: other link", w);
        rm(K); rm(SD);
    }
    cleanup();
}

//** --- The data has to be freed with the last name and not before
static void freetest()
{
    ex_off_t sz = 3*MI+12345; char *e; int n, s, h; const char *how[] = { "remove", "fs unlink", "rename over it" }; char w[200];
    for (n=0; n<3; n++) for (s=0; s<3; s++) for (h=0; h<3; h++) {
        snprintf(w, sizeof(w), "%s, %s, %s", n == 0 ? "normal file" : n == 1 ? "1 name left" : "2 names", s == 0 ? "no link" : s == 1 ? "link removed 1st" : "link removed last", how[h]);
        setup(sz, n); if (s) ln(1, A, L); e = exn(A); check((e != NULL) && readable(e, sz), "%s: exnode can't be read", w); if (!e) continue;
        #define RM(p) { if (h == 0) gop_sync_exec(lio_remove_gop(lc, t.creds, p, NULL, 0)); else if (h == 1) lio_fs_unlink(fs, NULL, p); else { fill(X, 777, 'x'); gop_sync_exec(lio_move_object_gop(lc, t.creds, X, p)); } }
        if (s == 1) { RM(L); check(readable(e, sz), "%s: FILE LOST with the link", w); }
        if (n == 2) { RM(A); check(readable(e, sz) && good(H, sz, 'a'), "%s: FILE LOST with the 1st name", w); RM(H); } else RM(A);
        check(!readable(e, sz), "%s: the data wasn't freed", w); check((h == 2) || !ex(A), "%s: still there", w);
        if (s == 2) { RM(L); check((h == 2) ? good(L, 777, 'x') : (ex(L) == 0), "%s: broken link", w); }
        tbx_free(e); cleanup();
    }
}

//** --- Hard linked while it's open and then removed
static const char *ht_env(const char *k, const char *def) { const char *v = getenv(k); return((v && v[0]) ? v : def); }   //** Harness settings from env.sh
//** Do it from another process
static int other(const char *cmd, const char *a, const char *b) { char c[16384]; snprintf(c, sizeof(c), "%s/%s -c %s -log /dev/null @:%s %s%s > /dev/null 2>&1", ht_env("HT_LIO_BIN", "."), cmd, ht_env("HT_CFG", "@@default"), a, b ? "@:" : "", b ? b : ""); return(system(c)); }
static int fswr(lio_fd_t *fd, char c, ex_off_t sz) { char *b = buf(c, sz); ssize_t n = lio_fs_pwrite(fs, fd, b, sz, 0); free(b); return(n == sz); }
static int fsgood(lio_fd_t *fd, char c, ex_off_t sz) { char *b = buf(c, sz), *g = calloc(1, sz); ssize_t n = lio_fs_pread(fs, fd, g, sz, 0); int ok = (n == sz) && (memcmp(b, g, sz) == 0); free(b); free(g); return(ok); }
static void opentest(int two)
{
    ex_off_t sizes[] = { 5000, 3*MI }, sz; int s, l, m, r, st, k; lio_fd_t *fd, *f2; struct stat sb; char w[300], hid[4096], c, *e;
    const char *ln_[] = { "before the open", "while open", "while open by another process" }, *rm_[] = { "the 1st name", "the 2nd name", "both", "both 2nd first", "the 1st name from another process" };
    for (s=0; s<2; s++) for (l=0; l<3; l++) for (m=0; m<2; m++) for (st=0; st<2; st++) for (r=0; r<5; r++) for (k=0; k<(two ? 2 : 1); k++) {
        if ((r == 4) && (two || getenv("HL_CACHE"))) continue;
        sz = sizes[s]; cleanup(); fill(A, sz, 'a'); snprintf(w, sizeof(w), "size=" XOT " linked %s, %sremoved %s%s%s", sz, ln_[l], m ? "written, " : "", rm_[r], st ? ", stat 1st" : "", two ? (k ? ", both open, 1st closed 1st" : ", both open, 2nd closed 1st") : "");
        if (l == 0) ln(0, A, H);
        if (st) { lio_fs_stat(fs, NULL, A, &sb, NULL, 0, 0); count(A); if (l == 0) count(H); }
        fd = lio_fs_open(fs, NULL, A, lio_fopen_flags("r+")); check(fd != NULL, "%s: open", w); if (!fd) continue;
        if (l == 1) check(lio_fs_hardlink(fs, NULL, A, H) == 0, "%s: hardlink", w);
        if (l == 2) check(other("lio_ln", A, H) == 0, "%s: hardlink", w);
        f2 = NULL; if (two) { f2 = lio_fs_open(fs, NULL, H, lio_fopen_flags("r+")); check(f2 != NULL, "%s: open 2", w); if (f2) check(f2->fh == fd->fh, "%s: 2 handles", w); }
        e = exn(A); if (m) check(fswr(fd, 'b', sz), "%s: write", w); 
        if ((r == 0) || (r == 2)) check(lio_fs_unlink(fs, NULL, A) == 0, "%s: unlink 1", w);
        if ((r == 1) || (r >= 2 && r <= 3)) check(lio_fs_unlink(fs, NULL, H) == 0, "%s: unlink 2", w);
        if (r == 3) check(lio_fs_unlink(fs, NULL, A) == 0, "%s: unlink 1", w);
        if (r == 4) check(other("lio_rm", A, NULL) == 0, "%s: other unlink 1", w);
        c = m ? 'b' : 'a'; check(fsgood(fd, c, sz), "%s: can't read it while it's still open", w); strncpy(hid, fd->fh->fname, sizeof(hid)-1);
        if (f2 && !k) lio_fs_close(fs, f2);
        lio_fs_close(fs, fd);
        if (f2 && k) lio_fs_close(fs, f2);
        check((r == 1) ? (ex(A) != 0) : (ex(A) == 0), "%s: 1st name exists=%d", w, ex(A)); check(((r == 0) || (r == 4)) ? (ex(H) != 0) : (ex(H) == 0), "%s: 2nd name exists=%d", w, ex(H));
        if (r == 1) check(good(A, sz, c), "%s: FILE LOST", w);
        if ((r == 0) || ((r == 4) && !m)) check(good(H, sz, c), "%s: FILE LOST", w);
        if ((r == 2) || (r == 3)) check((s == 0) || !e || !readable(e, sz), "%s: the data wasn't freed", w);
        if ((r < 4) && strcmp(hid, A) && strcmp(hid, H)) { check(ex(hid) == 0, "%s: %s wasn't removed", w, hid); if (ex(hid) && (strncmp(hid, "/.lfs/", 6) == 0)) rm(hid); }
        check((lio_fs_is_open(fs, A) == 0) && (lio_fs_is_open(fs, H) == 0), "%s: still shows as open. 1st=%d 2nd=%d", w, lio_fs_is_open(fs, A), lio_fs_is_open(fs, H));
        if (e) tbx_free(e);
    }
    cleanup();
}

//** --- Linked or unlinked by another process when we've just looked at it. The file isn't open
static void statest()
{
    ex_off_t sz = 3*MI; struct stat sb; char *e; int h;
    for (h=0; h<2; h++) {
        #define RM1(p) { if (h == 0) gop_sync_exec(lio_remove_gop(lc, t.creds, p, NULL, 0)); else lio_fs_unlink(fs, NULL, p); }
        cleanup(); fill(A, sz, 'a'); lio_fs_stat(fs, NULL, A, &sb, NULL, 0, 0); count(A); e = exn(A); if (e) tbx_free(e); check(other("lio_ln", A, H) == 0, "ln"); RM1(A); check(good(H, sz, 'a'), "how=%d stat, linked by another process, removed: FILE LOST", h);
        cleanup(); fill(A, sz, 'a'); ln(0, A, H); lio_fs_stat(fs, NULL, A, &sb, NULL, 0, 0); lio_fs_stat(fs, NULL, H, &sb, NULL, 0, 0); count(A); RM1(H); count(A); e = exn(A); if (e) tbx_free(e); check(other("lio_ln", A, H2) == 0, "ln"); RM1(A); check(good(H2, sz, 'a'), "how=%d linked, stat, unlinked, linked by another process, removed: FILE LOST", h);
        cleanup(); fill(A, sz, 'a'); ln(0, A, H); lio_fs_stat(fs, NULL, A, &sb, NULL, 0, 0); count(A); e = exn(A); check(other("lio_rm", H, NULL) == 0, "rm"); RM1(A); check(!readable(e, sz), "how=%d linked, stat, unlinked by another process, removed: the data wasn't freed", h); tbx_free(e);
    }
    cleanup();
}

//** What does the lookup lio_remove_object_fn() does give us?
static int rmcount(const char *p, int *has_ex) { char *k[] = { "os.link_count", "system.exnode" }, *v[2] = { NULL, NULL }; int vs[2], n = -1; vs[0] = vs[1] = -lc->max_attr; lio_get_multiple_attrs(lc, t.creds, p, NULL, k, (void **)v, vs, 2, 1); if (v[0]) { n = atoi(v[0]); tbx_free(v[0]); } *has_ex = (v[1] != NULL); if (v[1]) tbx_free(v[1]); return(n); }
static void dbg()
{
    ex_off_t sz = 3*MI; struct stat sb; int e1, e2, a, b;
    cleanup(); fill(A, sz, 'a'); lio_fs_stat(fs, NULL, A, &sb, NULL, 0, 0); a = rmcount(A, &e1); a = rmcount(A, &e1); other("lio_ln", A, H); b = rmcount(A, &e2); printf("dbg lookup: count before=%d ex=%d, after another process linked it=%d ex=%d   lio_getattr=%d\n", a, e1, b, e2, count(A));
    lio_fd_t *fd = lio_fs_open(fs, NULL, A, lio_fopen_flags("r+")); other("lio_ln", A, H2); b = rmcount(A, &e2); printf("dbg open, linked again by another process: %d\n", b); lio_fs_close(fs, fd);
    cleanup(); fill(A, sz, 'a'); a = rmcount(A, &e1); ln(0, A, H); b = rmcount(A, &e2); printf("dbg linked here: %d -> %d", a, b); other("lio_ln", A, H2); b = rmcount(A, &e2); printf(" -> linked by another %d", b); rm(H); b = rmcount(A, &e2); printf(" -> removed one here %d\n", b); cleanup();
}

//** --- What we've left in the pending delete directory.  It's also removed
static int lfsleft()
{
    char me[256], *fname, *list[4096]; int plen, n = 0, i; lio_os_regex_table_t *rp = lio_os_path_glob2regex("/.lfs/*"); os_object_iter_t *it;
    snprintf(me, sizeof(me), ":%s-%d:", program_invocation_short_name, getpid()); it = lio_create_object_iter(lc, t.creds, rp, NULL, OS_OBJECT_ANY_FLAG, NULL, 0, NULL, 0); if (!it) { lio_os_regex_table_destroy(rp); return(-1); }
    while (lio_next_object(lc, it, &fname, &plen) > 0) { if (strstr(fname, me) && (n < 4096)) list[n++] = fname; else tbx_free(fname); }
    lio_destroy_object_iter(lc, it); lio_os_regex_table_destroy(rp); for (i=0; i<n; i++) { rm(list[i]); tbx_free(list[i]); } return(n);
}
static lio_fd_t *fo(const char *p) { lio_fd_t *fd = lio_fs_open(fs, NULL, p, lio_fopen_flags("r+")); if (!fd) { check(0, "open %s", p); printf("RESULT: FAIL (open)\n"); fflush(stdout); _exit(1); } return(fd); }
static int isopen() { return((lio_fs_is_open(fs, A) != 0) + (lio_fs_is_open(fs, H) != 0) + (lio_fs_is_open(fs, H2) != 0) + (lio_fs_is_open(fs, X) != 0)); }

//** --- Both names are open.  One is closed and then something is done to that name.  After that the file's changed using the other one
static void nametest()
{
    ex_off_t from[] = { 5000, 3*MI, 5000, 3*MI }, to[] = { 9000, 4*MI, 3*MI, 5000 }; int s, o, w, m; lio_fd_t *f1, *f2; char d[300]; const char *c, *k;
    const char *wh[] = { "nothing", "unlink", "rename", "unlink and new file", "rename and new file", "rename over it", "lio_rm", "unlink while open", "rename while open", "unlink both while open" };
    for (s=0; s<4; s++) for (o=0; o<4; o++) for (w=0; w<10; w++) {
        cleanup(); fill(A, from[s], 'a'); ln(0, A, H); c = (o & 1) ? H : A; k = (o & 1) ? A : H;   // c = the one closed   k = the one we keep using
        f1 = fo((o & 2) ? k : c); f2 = fo((o & 2) ? c : k); if (o & 2) { lio_fd_t *x = f1; f1 = f2; f2 = x; }  // f1 is using c and f2 k
        snprintf(d, sizeof(d), "size=" XOT "->" XOT " %s opened 1st, closed the %s name, %s", from[s], to[s], (o & 2) ? "other" : "closed one", (o & 1) ? "2nd" : "1st", wh[w]);
        if (w == 7) check(lio_fs_unlink(fs, NULL, c) == 0, "%s: unlink", d);
        if (w == 8) check(lio_fs_rename(fs, NULL, c, X) == 0, "%s: rename", d);
        if (w == 9) { check(lio_fs_unlink(fs, NULL, c) == 0, "%s: unlink", d); check(lio_fs_unlink(fs, NULL, k) == 0, "%s: unlink 2", d); }
        check(lio_fs_close(fs, f1) == 0, "%s: close 1", d);
        if (w < 7) { check(lio_fs_is_open(fs, c) == 0, "%s: closed but shows as open", d); check(lio_fs_is_open(fs, k) != 0, "%s: open but shows as closed", d); }
        if ((w == 1) || (w == 3)) check(lio_fs_unlink(fs, NULL, c) == 0, "%s: unlink", d);
        if ((w == 2) || (w == 4)) check(lio_fs_rename(fs, NULL, c, X) == 0, "%s: rename", d);
        if ((w == 3) || (w == 4)) fill(c, 1234, 'n');
        if (w == 5) { fill(X, 1234, 'n'); check(lio_fs_rename(fs, NULL, X, c) == 0, "%s: rename over", d); }
        if (w == 6) gop_sync_exec(lio_remove_gop(lc, t.creds, (char *)c, NULL, 0));
        if (to[s] < from[s]) check(lio_fs_ftruncate(fs, f2, to[s]) == 0, "%s: truncate", d);
        check(fswr(f2, 'b', to[s]), "%s: write", d); check(fsgood(f2, 'b', to[s]), "%s: read", d); check(lio_fs_close(fs, f2) == 0, "%s: close 2 FAILED", d);
        if (w == 9) check((ex(A) == 0) && (ex(H) == 0), "%s: still there", d); else check(good(k, to[s], 'b'), "%s: WRITES LOST", d);
        if (w == 0) check(good(c, to[s], 'b'), "%s: other name", d);
        if ((w == 1) || (w == 6) || (w == 7)) check(ex(c) == 0, "%s: still there", d);
        if ((w == 2) || (w == 4) || (w == 8)) check(good(X, to[s], 'b'), "%s: renamed file wrong", d);
        if ((w >= 3) && (w <= 5)) check(good(c, 1234, 'n'), "%s: NEW FILE DAMAGED", d);
        check(isopen() == 0, "%s: still shows as open", d);
    }
    cleanup(); check((w = lfsleft()) == 0, "%d left in /.lfs", w);
}

//** --- The same file using a symlinked directory.  These aren't hard links
static void aliastest()
{
    char dir[4096], DA[4096+64]; ex_off_t sizes[] = { 5000, 3*MI }, sz; int s, o, k, u, m, l; lio_fd_t *f1, *f2; char d[300], *e; const char *b;
    strcpy(dir, A); *strrchr(dir, '/') = 0; b = strrchr(A, '/') + 1; snprintf(DA, sizeof(DA), "%s/%s", L, b);
    for (s=0; s<2; s++) for (o=0; o<2; o++) for (k=0; k<2; k++) for (u=0; u<3; u++) for (m=0; m<2; m++) {
        sz = sizes[s]; cleanup(); fill(A, sz, 'a'); ln(1, dir, L); f1 = fo(o ? DA : A); f2 = fo(o ? A : DA); if (o) { lio_fd_t *x = f1; f1 = f2; f2 = x; }
        snprintf(d, sizeof(d), "dir link size=" XOT " %s opened 1st, %s closed 1st, %s%s", sz, o ? "link" : "name", k ? "link" : "name", u == 0 ? "kept" : u == 1 ? "unlink by name" : "unlink by link", m ? ", written" : "");
        check(f1->fh == f2->fh, "%s: 2 handles", d); e = exn(A); if (u) check(lio_fs_unlink(fs, NULL, (u == 1) ? A : DA) == 0, "%s: unlink", d);
        if (m) check(fswr(f1, 'b', sz), "%s: write", d); check(lio_fs_close(fs, k ? f2 : f1) == 0, "%s: close 1", d); check(fsgood(k ? f1 : f2, m ? 'b' : 'a', sz), "%s: can't read it while it's still open", d); if (m) check(fswr(k ? f1 : f2, 'c', sz), "%s: write 2", d); check(lio_fs_close(fs, k ? f1 : f2) == 0, "%s: close 2", d);
        if (u) { check(ex(A) == 0, "%s: still there", d); check((s == 0) || !e || !readable(e, sz), "%s: the data wasn't freed", d); } else check(good(A, sz, m ? 'c' : 'a'), "%s: WRITES LOST", d);
        check((isopen() == 0) && (lio_fs_is_open(fs, DA) == 0), "%s: still shows as open", d); check((l = lfsleft()) == 0, "%s: %d left in /.lfs", d, l); if (e) tbx_free(e);
    }
    cleanup();
}

//** --- Special files
static void fifotest()
{
    int u, l; lio_fd_t *f; const char *un[] = { "kept", "unlink", "rename", "rename and unlink" };
    for (u=0; u<4; u++) { cleanup(); { int me = lio_fs_object_create(fs, NULL, A, S_IFIFO|0600, 0); check(me == 0, "mkfifo err=%d", me); }; check(ex(A) & OS_OBJECT_FIFO_FLAG, "not a fifo %d", ex(A)); f = lio_fs_open(fs, NULL, A, LIO_RW_MODE); check(f != NULL, "open fifo"); if (!f) continue;
        if (u >= 2) check(lio_fs_rename(fs, NULL, A, X) == 0, "rename"); if (u == 1) check(lio_fs_unlink(fs, NULL, A) == 0, "unlink"); if (u == 3) check(lio_fs_unlink(fs, NULL, X) == 0, "unlink");
        check(lio_fs_close(fs, f) == 0, "fifo %s: close", un[u]); check((ex(A) != 0) == (u == 0), "fifo %s: A", un[u]); check((ex(X) != 0) == (u == 2), "fifo %s: X", un[u]); check(isopen() == 0, "fifo %s: still shows as open", un[u]); check((l = lfsleft()) == 0, "fifo %s: %d left in /.lfs", un[u], l); }
    cleanup();
}

//** --- FIFOs and sockets renamed to an unused name keep their attributes and free the old name, and both fscks find
//** nothing wrong with them.  Needs lfs/enable_fifo and lfs/enable_socket
static int tagof(const char *p, char *v, int n) { memset(v, 0, n); return(lio_fs_getxattr(fs, NULL, p, "user.tag", v, n-1)); }
static void spectest()
{
    const char *kind[] = { "fifo", "socket", "file" }; mode_t mode[] = { S_IFIFO|0600, S_IFSOCK|0600, S_IFREG|0600 }; int otype[] = { OS_OBJECT_FIFO_FLAG, OS_OBJECT_SOCKET_FLAG, OS_OBJECT_FILE_FLAG };
    int k, n, err; char v[64], a[4200], x[4200], p[3][4200], *fname; os_fsck_iter_t *oit; lio_fsck_iter_t *lit; ex_off_t seen;
    rm(SD); err = lio_fs_object_create(fs, NULL, SD, S_IFDIR|0700, 0); check(err == 0, "mkdir %s err=%d", SD, err);   //** Its own directory so what fifotest left can't get in the way
    for (k=0; k<2; k++) {
        snprintf(a, sizeof(a), "%s/%s_a", SD, kind[k]); snprintf(x, sizeof(x), "%s/%s_x", SD, kind[k]);
        err = lio_fs_object_create(fs, NULL, a, mode[k], 0); check(err == 0, "%s: create err=%d", kind[k], err); check(ex(a) & otype[k], "%s: type is %d", kind[k], ex(a));
        err = lio_fs_setxattr(fs, NULL, a, "user.tag", kind[k], strlen(kind[k]), 0); check(err == 0, "%s: setxattr err=%d", kind[k], err);
        err = lio_fs_rename(fs, NULL, a, x); check(err == 0, "%s: rename to an unused name err=%d", kind[k], err);
        n = tagof(x, v, sizeof(v)); check((n == (int)strlen(kind[k])) && !strcmp(v, kind[k]), "%s renamed: attribute lost (n=%d '%s')", kind[k], n, v);
        err = lio_fs_object_create(fs, NULL, a, S_IFREG|0600, 0); check(err == 0, "%s renamed: new file at the old name err=%d", kind[k], err);
        n = tagof(a, v, sizeof(v)); check(n <= 0, "%s renamed: new file at the old name has the old attribute (n=%d '%s')", kind[k], n, v);
        rm(a); rm(x); check(!ex(a) && !ex(x), "%s: removing both names", kind[k]);
    }
    for (k=0; k<3; k++) { snprintf(p[k], sizeof(p[k]), "%s/%s", SD, kind[k]); err = lio_fs_object_create(fs, NULL, p[k], mode[k], 0); check(err == 0, "fsck: %s create err=%d", kind[k], err); lio_fs_setxattr(fs, NULL, p[k], "user.tag", kind[k], strlen(kind[k]), 0); }
    oit = os_create_fsck_iter(lc->os, t.creds, SD, OS_FSCK_MANUAL); check(oit != NULL, "os fsck: no iterator");
    if (oit) { while ((err = os_next_fsck(lc->os, oit, &fname, &n)) != OS_FSCK_FINISHED) { check(0, "os fsck: err=%d type=%d %s", err, n, fname ? fname : "?"); if (fname) tbx_free(fname); if (err == OS_FSCK_ERROR) break; } os_destroy_fsck_iter(lc->os, oit); }
    lit = lio_create_fsck_iter(lc, t.creds, SD, LIO_FSCK_MANUAL, NULL, LIO_FSCK_MANUAL); check(lit != NULL, "lio fsck: no iterator");
    if (lit) { while ((err = lio_next_fsck(lc, lit, &fname, &n)) != LIO_FSCK_FINISHED) { check(0, "lio fsck: err=%d type=%d %s", err, n, fname ? fname : "?"); if (fname) tbx_free(fname); } seen = lio_fsck_visited_count(lc, lit); check(seen == 4, "lio fsck: looked at " XOT " objects instead of 4", seen); lio_destroy_fsck_iter(lc, lit); }
    for (k=0; k<3; k++) rm(p[k]); rm(SD); check(!ex(SD), "%s is still there", SD);
}

//** --- Renames with the files open
static void rntest()
{
    ex_off_t sizes[] = { 5000, 3*MI }, sz; int s, w, x; lio_fd_t *f, *f2; char d[200], *e1, *e2;
    for (s=0; s<2; s++) for (w=0; w<3; w++) for (x=0; x<2; x++) {
        sz = sizes[s]; cleanup(); fill(A, sz, 'a'); fill(X, 1234, 'n'); f = fo(A); f2 = x ? fo(X) : NULL; snprintf(d, sizeof(d), "size=" XOT " replaced an open file, %s%s", sz, w == 0 ? "not written" : w == 1 ? "written before" : "written after", x ? ", both open" : "");
        if (w == 1) fswr(f, 'b', sz); check(lio_fs_rename(fs, NULL, X, A) == 0, "%s: rename", d); if (w == 2) fswr(f, 'b', sz); lio_fs_close(fs, f); if (f2) lio_fs_close(fs, f2); check(good(A, 1234, 'n'), "%s: NEW FILE DAMAGED", d); check(isopen() == 0, "%s: still shows as open", d);
    }
    for (s=0; s<2; s++) for (w=0; w<2; w++) {
        sz = sizes[s]; cleanup(); fill(A, sz, 'a'); gop_sync_exec(lio_create_gop(lc, t.creds, SD, OS_OBJECT_DIR_FLAG, NULL, NULL, NULL, NULL, NULL, 0)); e1 = exn(SD); f = fo(A); check(lio_fs_rename(fs, NULL, A, SD) != 0, "rename to a dir worked"); snprintf(d, sizeof(d), "size=" XOT " failed rename of an open file%s", sz, w ? ", written" : "");
        if (w) fswr(f, 'b', sz+1000); check(lio_fs_close(fs, f) == 0, "%s: close", d); check(good(A, w ? sz+1000 : sz, w ? 'b' : 'a'), "%s: FILE DAMAGED", d); e2 = exn(SD); check(e1 && e2 && !strcmp(e1, e2), "%s: DIRECTORY DAMAGED", d); check((isopen() == 0) && !lio_fs_is_open(fs, SD), "%s: still shows as open", d); if (e1) tbx_free(e1); if (e2) tbx_free(e2); rm(SD);
    }
    cleanup();
}

//** --- Lots of threads using a file with lots of names.  All the names are the same file
#define NN 6
#define NT 8
#define BLK 65536
static char NM[NN][4200]; static int there[NN]; static pthread_mutex_t nl[NN]; static volatile int stop; static char last[NT]; static long cnt[6];
static void *nworker(void *arg)
{
    int me = (int)(long)arg, i, j, n = 0, r, nf = 0, k; unsigned int seed = me*7919+time(NULL); lio_fd_t *fd[4]; char c, *b = malloc(BLK), *g = malloc(BLK);
    while (!stop || nf) {
        r = stop ? 99 : rand_r(&seed) % 100; i = rand_r(&seed) % NN;
        if ((r < 35) && (nf < 4)) { pthread_mutex_lock(&nl[i]); if (there[i]) { fd[nf] = lio_fs_open(fs, NULL, NM[i], lio_fopen_flags("r+")); check(fd[nf] != NULL, "thread %d open", me); if (fd[nf]) nf++; __sync_fetch_and_add(&cnt[0], 1); } pthread_mutex_unlock(&nl[i]); }
        else if ((r < 60) && nf) { k = rand_r(&seed) % nf; if (last[me]) { memset(b, last[me], BLK); check((lio_fs_pread(fs, fd[k], g, BLK, me*BLK) == BLK) && !memcmp(b, g, BLK), "thread %d: what it wrote is gone", me); } c = 'a' + (n++ % 26); memset(b, c, BLK); check(lio_fs_pwrite(fs, fd[k], b, BLK, me*BLK) == BLK, "thread %d write", me); last[me] = c; __sync_fetch_and_add(&cnt[1], 1); }
        else if ((r < 70) && i) { pthread_mutex_lock(&nl[0]); if (there[0]) { pthread_mutex_lock(&nl[i]); if (!there[i]) { check(lio_fs_hardlink(fs, NULL, NM[0], NM[i]) == 0, "thread %d link", me); there[i] = 1; __sync_fetch_and_add(&cnt[2], 1); } pthread_mutex_unlock(&nl[i]); } pthread_mutex_unlock(&nl[0]); }
        else if ((r < 80) && i) { pthread_mutex_lock(&nl[i]); if (there[i]) { check(lio_fs_unlink(fs, NULL, NM[i]) == 0, "thread %d unlink", me); there[i] = 0; __sync_fetch_and_add(&cnt[3], 1); } pthread_mutex_unlock(&nl[i]); }
        else if ((r < 85) && i) { j = 1 + rand_r(&seed) % (NN-1); if (i < j) { pthread_mutex_lock(&nl[i]); pthread_mutex_lock(&nl[j]); if (there[i] && !there[j]) { check(lio_fs_rename(fs, NULL, NM[i], NM[j]) == 0, "thread %d rename", me); there[i] = 0; there[j] = 1; __sync_fetch_and_add(&cnt[4], 1); } pthread_mutex_unlock(&nl[j]); pthread_mutex_unlock(&nl[i]); } }
        else if (nf) { k = rand_r(&seed) % nf; check(lio_fs_close(fs, fd[k]) == 0, "thread %d close", me); fd[k] = fd[--nf]; __sync_fetch_and_add(&cnt[5], 1); }
    }
    free(b); free(g); return(NULL);
}
static void nstress(int secs, ex_off_t sz)
{
    pthread_t th[NT]; long i; int j, l; char *b = malloc(BLK), *g = malloc(BLK), *e; lio_fd_t *f;
    cleanup(); for (i=0; i<NN; i++) { snprintf(NM[i], sizeof(NM[i]), "%s.%s%ld", t.path, "n", i); rm(NM[i]); there[i] = 0; pthread_mutex_init(&nl[i], NULL); } fill(NM[0], sz, 'z'); there[0] = 1; memset(last, 0, sizeof(last)); memset(cnt, 0, sizeof(cnt)); stop = 0;
    for (i=0; i<NT; i++) pthread_create(&th[i], NULL, nworker, (void *)i); sleep(secs); stop = 1; for (i=0; i<NT; i++) pthread_join(th[i], NULL);
    for (j=0; j<NN; j++) { check((ex(NM[j]) != 0) == there[j], "name %d there=%d exists=%d", j, there[j], ex(NM[j])); check(lio_fs_is_open(fs, NM[j]) == 0, "name %d shows as open", j); if (!ex(NM[j])) continue; f = op(NM[j], "r"); check((f != NULL) && (lio_size(f) == sz), "name %d size", j); if (!f) continue; for (i=0; i<NT; i++) if (last[i]) { memset(b, last[i], BLK); check((lio_read(f, g, BLK, i*BLK, NULL) == BLK) && !memcmp(b, g, BLK), "name %d thread %ld: WRITES LOST", j, i); } gop_sync_exec(lio_close_gop(f)); }
    lio_lock(lc); l = tbx_list_key_count(lc->open_index); lio_unlock(lc); check(l == 0, "%d handles still open", l); e = exn(NM[0]); for (j=0; j<NN; j++) if (ex(NM[j])) check(lio_fs_unlink(fs, NULL, NM[j]) == 0, "unlink"); check((l = lfsleft()) == 0, "%d left in /.lfs", l); check((sz < MI) || !readable(e, sz), "the data wasn't freed"); if (e) tbx_free(e);
    printf("  size=" XOT ": opens=%ld writes=%ld links=%ld unlinks=%ld renames=%ld closes=%ld\n", sz, cnt[0], cnt[1], cnt[2], cnt[3], cnt[4], cnt[5]); free(b); free(g);
}

//** --- Renaming a file over one that's open
static void rotest()
{
    ex_off_t sizes[] = { 5000, 3*MI }, sz; int s, w, x, h, n, l; lio_fd_t *f, *f2, *g; char d[300], *e; const char *ww[] = { "not written", "written before", "written after", "written both" }, *hh[] = { "", ", old file is hard linked", ", new file is hard linked", ", both names are the same file" };
    for (s=0; s<2; s++) for (w=0; w<4; w++) for (x=0; x<3; x++) for (h=0; h<4; h++) for (n=0; n<2; n++) {
        sz = sizes[s]; cleanup(); fill(A, sz, 'a'); if (h == 3) ln(0, A, X); else fill(X, sz+1234, 'n'); if (h == 1) ln(0, A, H); if (h == 2) ln(0, X, H);
        snprintf(d, sizeof(d), "size=" XOT " replaced an open file, %s%s%s%s", sz, ww[w], x == 1 ? ", both open" : x == 2 ? ", both open and the new one written" : "", hh[h], n ? ", new file opened before the close" : "");
        f = fo(A); f2 = x ? fo(X) : NULL; e = exn(A); if (w & 1) fswr(f, 'b', sz); if ((x == 2) && (h != 3)) fswr(f2, 'm', sz+1234);
        check(lio_fs_rename(fs, NULL, X, A) == 0, "%s: rename", d); check(fsgood(f, (w & 1) ? 'b' : 'a', sz), "%s: can't read the old file while it's open", d);
        if (w & 2) check(fswr(f, 'c', sz), "%s: write to old", d);
        g = n ? fo(A) : NULL; if (g && (h != 3)) { check(g->fh != f->fh, "%s: same handle", d); check(fsgood(g, (x == 2) ? 'm' : 'n', sz+1234), "%s: new file is wrong", d); }
        check(lio_fs_close(fs, f) == 0, "%s: close old", d); if (f2) check(lio_fs_close(fs, f2) == 0, "%s: close new", d); if (g) check(lio_fs_close(fs, g) == 0, "%s: close new 2", d);
        if (h == 3) check(good(A, sz, (w & 2) ? 'c' : (w & 1) ? 'b' : 'a'), "%s: FILE DAMAGED", d); else check(good(A, sz+1234, (x == 2) ? 'm' : 'n'), "%s: NEW FILE DAMAGED", d);
        if (h == 3) check(good(X, sz, (w & 2) ? 'c' : (w & 1) ? 'b' : 'a'), "%s: the other name is gone or wrong.  Like rename() it's left alone", d); else check(ex(X) == 0, "%s: old name is still there", d); if (h == 1) check(good(H, sz, (w & 2) ? 'c' : (w & 1) ? 'b' : 'a'), "%s: OLD FILE'S OTHER NAME DAMAGED", d); if (h == 2) check(good(H, sz+1234, (x == 2) ? 'm' : 'n'), "%s: NEW FILE'S OTHER NAME DAMAGED", d);
        check((isopen() == 0) && !lio_fs_is_open(fs, X), "%s: still shows as open", d); check((l = lfsleft()) == 0, "%s: %d left in /.lfs", d, l); if (s && e && ((h == 0) || (h == 2))) check(!readable(e, sz), "%s: the old data wasn't freed", d); if (e) tbx_free(e);
    }
    cleanup();
}

//** --- Failed renames of open files
static void rftest()
{
    ex_off_t sizes[] = { 5000, 3*MI }, sz; int s, w, k, o, h, l, n; lio_fd_t *f, *f2; char d[300], *e1, *e2, NX[4300], bad[4400], LN[4096]; const char *kk[] = { "to a directory", "to a missing directory", "missing file over it", "2 times to a directory", "name too long", "unlinked after" };
    char *r; snprintf(NX, sizeof(NX), "%s.missing", A);
    strcpy(LN, A); r = strrchr(LN, '/') + 1; memset(r, 'q', 300); r[300] = 0;
    for (s=0; s<2; s++) for (w=0; w<4; w++) for (k=0; k<6; k++) for (o=0; o<2; o++) for (h=0; h<2; h++) {
        sz = sizes[s]; cleanup(); fill(A, sz, 'a'); if (h) ln(0, A, H); gop_sync_exec(lio_create_gop(lc, t.creds, SD, OS_OBJECT_DIR_FLAG, NULL, NULL, NULL, NULL, NULL, 0)); e1 = exn(SD); snprintf(bad, sizeof(bad), "%s.nodir/x", A);
        snprintf(d, sizeof(d), "size=" XOT " failed rename: %s%s%s%s%s", sz, kk[k], (w & 1) ? ", written before" : "", (w & 2) ? ", written after" : "", o ? ", open twice" : "", h ? ", hard linked and both open" : "");
        f = fo(A); f2 = o ? fo(A) : h ? fo(H) : NULL; if (w & 1) fswr(f, 'b', sz);
        n = lio_fs_rename(fs, NULL, (k == 2) ? NX : A, (k == 1) ? bad : (k == 2) ? A : (k == 4) ? LN : SD); check(n < 0, "%s: it worked", d); if (k == 3) lio_fs_rename(fs, NULL, A, SD);
        check(lio_fs_is_open(fs, A), "%s: doesn't show as open", d); check(!lio_fs_is_open(fs, SD) && !lio_fs_is_open(fs, bad), "%s: the wrong name shows as open", d); check(ex(A) != 0, "%s: the file is gone", d);
        check(fsgood(f, (w & 1) ? 'b' : 'a', sz), "%s: can't read", d); if (w & 2) check(fswr(f, 'c', sz), "%s: write", d);
        if (k == 5) check(lio_fs_unlink(fs, NULL, A) == 0, "%s: unlink", d);
        check(lio_fs_close(fs, f) == 0, "%s: close", d); if (f2) check(lio_fs_close(fs, f2) == 0, "%s: close 2", d);
        if (k == 5) check(ex(A) == 0, "%s: still there", d); else check(good(A, sz, (w & 2) ? 'c' : (w & 1) ? 'b' : 'a'), "%s: FILE DAMAGED", d); if (h) check(good(H, sz, (w & 2) ? 'c' : (w & 1) ? 'b' : 'a'), "%s: OTHER NAME DAMAGED", d);
        e2 = exn(SD); check((ex(SD) & OS_OBJECT_DIR_FLAG) && e1 && e2 && !strcmp(e1, e2), "%s: DIRECTORY DAMAGED", d); if (e1) tbx_free(e1); if (e2) tbx_free(e2);
        check((isopen() == 0) && !lio_fs_is_open(fs, SD), "%s: still shows as open", d); check((l = lfsleft()) == 0, "%s: %d left in /.lfs", d, l); rm(SD);
    }
    cleanup();
}

//** --- Files inside a directory that's renamed
static void rdtest()
{
    ex_off_t sizes[] = { 5000, 3*MI }, sz; int s, w; lio_fd_t *f; char d[200], P1[4200], P2[4200], D2[4200]; snprintf(D2, sizeof(D2), "%s2", SD); snprintf(P1, sizeof(P1), "%s/f", SD); snprintf(P2, sizeof(P2), "%s/f", D2);
    for (s=0; s<2; s++) for (w=0; w<3; w++) { sz = sizes[s]; rm(P1); rm(P2); rm(D2); cleanup(); gop_sync_exec(lio_create_gop(lc, t.creds, SD, OS_OBJECT_DIR_FLAG, NULL, NULL, NULL, NULL, NULL, 0)); fill(P1, sz, 'a'); f = fo(P1); snprintf(d, sizeof(d), "size=" XOT " directory renamed, %s", sz, w == 0 ? "not written" : w == 1 ? "written before" : "written after"); if (w == 1) fswr(f, 'b', sz); check(lio_fs_rename(fs, NULL, SD, D2) == 0, "%s: rename", d); if (w == 2) fswr(f, 'b', sz); check(lio_fs_close(fs, f) == 0, "%s: close", d); check(good(P2, sz, w ? 'b' : 'a'), "%s: WRITES LOST", d); rm(P1); rm(P2); rm(D2); }
    cleanup();
}

//** --- Threads each replacing the same file with their own, with it open and removing it at times
#define RT 8
static char RP[4200]; static long rc[4]; static int rone = 0;
static void *rworker(void *arg)
{
    int me = (int)(long)arg, i, r, k, nf = 0, m; unsigned int seed = me*7919+time(NULL); char mine[4300], *b, *g = malloc(100001), own; lio_fd_t *fd[3], *f; snprintf(mine, sizeof(mine), "%s.%d", RP, me); b = malloc(100001);
    while (!stop || nf) {
        r = stop ? 99 : rand_r(&seed) % 100;
        if ((r < 35) && (!rone || (me == 0))) { f = lio_fs_open(fs, NULL, mine, lio_fopen_flags("w+")); if (!f) { check(0, "thread %d create", me); continue; } own = 'A' + me; memset(b, own, 100000); check(lio_fs_pwrite(fs, f, b, 100000, 0) == 100000, "thread %d write", me); k = rand_r(&seed) % 2; if (k) { check(lio_fs_close(fs, f) == 0, "thread %d close new", me); } check(lio_fs_rename(fs, NULL, mine, RP) == 0, "thread %d rename", me); if (!k) check(lio_fs_close(fs, f) == 0, "thread %d close renamed", me); __sync_fetch_and_add(&rc[0], 1); }
        else if ((r < 75) && (nf < 3)) { f = lio_fs_open(fs, NULL, RP, lio_fopen_flags("r+")); if (f) { fd[nf++] = f; __sync_fetch_and_add(&rc[1], 1); } }
        else if ((r < 85) && nf) { k = rand_r(&seed) % nf; m = lio_fs_pread(fs, fd[k], g, 100000, 0); if (m == 100000) { for (i=1; (i<100000) && (g[i] == g[0]); i++); check((i == 100000) && (g[0] >= 'A') && (g[0] < 'A' + RT), "thread %d: the file has mixed data", me); } __sync_fetch_and_add(&rc[2], 1); if (m == 100000) __sync_fetch_and_add(&rc[3], 1); }
        else if (nf) { k = rand_r(&seed) % nf; lio_fs_close(fs, fd[k]); fd[k] = fd[--nf]; }
    }
    free(b); free(g); return(NULL);
}
static void rstress(int secs)
{
    pthread_t th[RT]; long i; int l; lio_fd_t *f; char *g = malloc(100001), p[4300];
    cleanup(); snprintf(RP, sizeof(RP), "%s.rs", t.path); rm(RP); fill(RP, 100000, 'A'); rm(RP); f = lio_fs_open(fs, NULL, RP, lio_fopen_flags("w+")); memset(g, 'A', 100000); lio_fs_pwrite(fs, f, g, 100000, 0); lio_fs_close(fs, f); memset(rc, 0, sizeof(rc)); stop = 0;
    for (i=0; i<RT; i++) pthread_create(&th[i], NULL, rworker, (void *)i); sleep(secs); stop = 1; for (i=0; i<RT; i++) pthread_join(th[i], NULL);
    f = lio_fs_open(fs, NULL, RP, lio_fopen_flags("r")); check(f != NULL, "final open"); if (f) { check(lio_size(f) == 100000, "final size " XOT, lio_size(f)); check(lio_fs_pread(fs, f, g, 100000, 0) == 100000, "final read"); for (i=1; (i<100000) && (g[i] == g[0]); i++); check(i == 100000, "FINAL FILE IS DAMAGED"); lio_fs_close(fs, f); }
    check(!lio_fs_is_open(fs, RP), "shows as open"); lio_lock(lc); l = tbx_list_key_count(lc->open_index); lio_unlock(lc); check(l == 0, "%d handles still open", l); rm(RP); for (i=0; i<RT; i++) { snprintf(p, sizeof(p), "%s.%ld", RP, i); check(ex(p) == 0, "%s is still there", p); rm(p); } check((l = lfsleft()) == 0, "%d left in /.lfs", l);
    printf("  renames opens=%ld/%ld reads=%ld good=%ld\n", rc[0], rc[1], rc[2], rc[3]); free(g);
}

//** --- Threads replacing, removing and failing to rename their own open files
static int pgood(lio_fd_t *fd, char c, ex_off_t sz, char *g) { ex_off_t i; if (lio_fs_pread(fs, fd, g, sz, 0) != sz) return(0); for (i=0; i<sz; i++) if (g[i] != c) return(0); return(1); }
static int pput(lio_fd_t *fd, char c, ex_off_t sz, char *g) { memset(g, c, sz); return(lio_fs_pwrite(fs, fd, g, sz, 0) == sz); }
static void *oworker(void *arg)
{
    int me = (int)(long)arg, r, k, i, nf = 0, n = 0, there = 1; unsigned int seed = me*104729+time(NULL); char tgt[4300], tmp[4300], cur, *g; ex_off_t sz = (me & 1) ? 2*MI : 100000; lio_fd_t *fd[4], *f; char want[4]; int live[4];
    g = malloc(sz); snprintf(tgt, sizeof(tgt), "%s.%d", RP, me); snprintf(tmp, sizeof(tmp), "%s.%d.tmp", RP, me); f = lio_fs_open(fs, NULL, tgt, lio_fopen_flags("w+")); cur = 'a'; check(f && pput(f, cur, sz, g), "thread %d create", me); lio_fs_close(fs, f);
    while (!stop || nf) {
        r = stop ? 99 : rand_r(&seed) % 100;
        if ((r < 30) && (nf < 4) && there) { f = lio_fs_open(fs, NULL, tgt, lio_fopen_flags("r+")); check(f != NULL, "thread %d open", me); if (f) { fd[nf] = f; want[nf] = cur; live[nf] = n; nf++; } __sync_fetch_and_add(&rc[1], 1); }
        else if ((r < 45) && nf) { k = rand_r(&seed) % nf; want[k] = 'a' + rand_r(&seed) % 26; check(pput(fd[k], want[k], sz, g), "thread %d write", me); if ((live[k] == n) && there) cur = want[k]; for (i=0; i<nf; i++) if (live[i] == live[k]) want[i] = want[k]; }
        else if ((r < 58) && nf) { k = rand_r(&seed) % nf; check(pgood(fd[k], want[k], sz, g), "thread %d read of %s file", me, (live[k] == n) ? "the current" : "a replaced"); __sync_fetch_and_add(&rc[2], 1); }
        else if (r < 72) { char c = 'a' + rand_r(&seed) % 26; f = lio_fs_open(fs, NULL, tmp, lio_fopen_flags("w+")); check(f && pput(f, c, sz, g), "thread %d new file", me); k = rand_r(&seed) % 2; if (k) check(lio_fs_close(fs, f) == 0, "thread %d close new", me); check(lio_fs_rename(fs, NULL, tmp, tgt) == 0, "thread %d rename", me); n++; there = 1; cur = c; if (!k) check(lio_fs_close(fs, f) == 0, "thread %d close renamed", me); __sync_fetch_and_add(&rc[0], 1); }
        else if ((r < 78) && there) { check(lio_fs_rename(fs, NULL, tgt, SD) < 0, "thread %d rename to a dir worked", me); check(lio_fs_rename(fs, NULL, tmp, tgt) < 0, "thread %d missing rename worked", me); __sync_fetch_and_add(&rc[3], 1); }
        else if ((r < 82) && there) { check(lio_fs_unlink(fs, NULL, tgt) == 0, "thread %d unlink", me); there = 0; n++; }
        else if (nf) { k = rand_r(&seed) % nf; check(lio_fs_close(fs, fd[k]) == 0, "thread %d close", me); nf--; fd[k] = fd[nf]; want[k] = want[nf]; live[k] = live[nf]; }
    }
    check((ex(tgt) != 0) == there, "thread %d there=%d", me, there); if (there) { f = lio_fs_open(fs, NULL, tgt, lio_fopen_flags("r")); check(f && (lio_size(f) == sz) && pgood(f, cur, sz, g), "thread %d: FINAL FILE IS DAMAGED", me); if (f) lio_fs_close(fs, f); check(lio_fs_unlink(fs, NULL, tgt) == 0, "thread %d rm", me); }
    check(ex(tmp) == 0, "thread %d tmp is there", me); check(!lio_fs_is_open(fs, tgt) && !lio_fs_is_open(fs, tmp), "thread %d shows as open", me); free(g); return(NULL);
}
static void ostress(int secs)
{
    pthread_t th[RT]; long i; int l; cleanup(); snprintf(RP, sizeof(RP), "%s.os", t.path); gop_sync_exec(lio_create_gop(lc, t.creds, SD, OS_OBJECT_DIR_FLAG, NULL, NULL, NULL, NULL, NULL, 0)); memset(rc, 0, sizeof(rc)); stop = 0;
    for (i=0; i<RT; i++) pthread_create(&th[i], NULL, oworker, (void *)i); sleep(secs); stop = 1; for (i=0; i<RT; i++) pthread_join(th[i], NULL);
    lio_lock(lc); l = tbx_list_key_count(lc->open_index); lio_unlock(lc); check(l == 0, "%d handles still open", l); check((l = lfsleft()) == 0, "%d left in /.lfs", l); printf("  opens=%ld replaced=%ld reads=%ld failed renames=%ld\n", rc[1], rc[0], rc[2], rc[3]); cleanup();
}

//** --- Files open inside a directory that's renamed
static void mkd(const char *p) { if (!ex(p)) gop_sync_exec(lio_create_gop(lc, t.creds, (char *)p, OS_OBJECT_DIR_FLAG, NULL, NULL, NULL, NULL, NULL, 0)); }
static char DD[8][4300];
static void dclean() { const char *sub[] = { "/s/f", "/s/g", "/f", "/g", "/s", "" }; int i, j; char b[4400]; for (i=0; i<4; i++) for (j=0; j<6; j++) { snprintf(b, sizeof(b), "%s%s", DD[i], sub[j]); rm(b); } rm(H); }
static const char *dp(int i, const char *f) { static char b[8][4400]; static int n = 0; n = (n+1) % 8; snprintf(b[n], sizeof(b[n]), "%s%s", DD[i], f); return(b[n]); }
static void dntest()
{
    ex_off_t sz = 3*MI; int w, l; lio_fd_t *f, *g; char d[100];
    snprintf(DD[0], sizeof(DD[0]), "%s.d", t.path); snprintf(DD[1], sizeof(DD[1]), "%s.e", t.path); snprintf(DD[2], sizeof(DD[2]), "%s.d2", t.path); snprintf(DD[3], sizeof(DD[3]), "%s.e2", t.path);
    for (w=0; w<4; w++) { cleanup(); dclean(); snprintf(d, sizeof(d), "target isn't empty and has the same file open w=%d", w); mkd(DD[0]); mkd(DD[1]); fill(dp(0, "/f"), sz, 'a'); fill(dp(1, "/f"), sz, 'q'); f = fo(dp(0, "/f")); g = fo(dp(1, "/f")); if (w & 1) { fswr(f, 'b', sz); fswr(g, 'r', sz); }
        check(lio_fs_rename(fs, NULL, DD[0], DD[1]) < 0, "%s: rename worked", d); check(lio_fs_is_open(fs, dp(0, "/f")) && lio_fs_is_open(fs, dp(1, "/f")), "%s: doesn't show as open", d); check(lio_fs_rename(fs, NULL, dp(1, "/f"), dp(1, "/g")) == 0, "%s: rename file", d); if (w & 2) { fswr(f, 'c', sz); fswr(g, 's', sz); }
        check(lio_fs_close(fs, f) == 0, "%s: close", d); check(lio_fs_close(fs, g) == 0, "%s: close 2", d); check(good(dp(0, "/f"), sz, (w & 2) ? 'c' : (w & 1) ? 'b' : 'a'), "%s: WRITES LOST", d); check(good(dp(1, "/g"), sz, (w & 2) ? 's' : (w & 1) ? 'r' : 'q'), "%s: WRITES LOST IN TARGET", d); check((l = lfsleft()) == 0, "%s: %d left in /.lfs", d, l); }
    dclean(); cleanup();
}
static void ddtest()
{
    const char *kk[] = { "renamed", "renamed 2 times", "renamed and back", "failed to rename", "renamed over an empty directory", "renamed, unlinked before", "renamed, unlinked after", "renamed, new file in its place", "renamed, file renamed after", "renamed with a trailing slash", "parent renamed" };
    ex_off_t sizes[] = { 5000, 3*MI }, sz; int s, w, k, h, o, l, bad; lio_fd_t *f, *f2, *g, *n; char d[300], cur; const char *end; char sl[4400], sub[16];
    snprintf(DD[0], sizeof(DD[0]), "%s.d", t.path); snprintf(DD[1], sizeof(DD[1]), "%s.e", t.path); snprintf(DD[2], sizeof(DD[2]), "%s.d2", t.path); snprintf(DD[3], sizeof(DD[3]), "%s.e2", t.path);  //** d2 has d as a prefix
    for (s=0; s<2; s++) for (w=0; w<4; w++) for (k=0; k<11; k++) for (h=0; h<3; h++) for (o=0; o<2; o++) { if ((h || o) && ((w != 3) || (s == 0) || (h && o))) continue;
        sz = sizes[s]; cleanup(); dclean(); strcpy(sub, (k == 10) ? "/s/f" : "/f"); mkd(DD[0]); mkd(DD[2]); if (k == 10) mkd(dp(0, "/s")); fill(dp(0, sub), sz, 'a'); fill(dp(2, "/f"), sz, 'q'); if (h) ln(0, dp(0, sub), H); if (k == 4) mkd(DD[1]); if (k == 3) { mkd(DD[1]); fill(dp(1, "/g"), 100, 'x'); }
        snprintf(d, sizeof(d), "size=" XOT " directory %s%s%s%s%s", sz, kk[k], (w & 1) ? ", written before" : "", (w & 2) ? ", written after" : "", h == 1 ? ", hard linked" : h == 2 ? ", hard linked and both open" : "", o ? ", open twice" : "");
        f = fo(dp(0, sub)); f2 = o ? fo(dp(0, sub)) : NULL; g = fo(dp(2, "/f")); n = (h == 2) ? fo(H) : NULL; cur = 'a'; if (w & 1) { cur = 'b'; check(fswr(f, cur, sz), "%s: write", d); } if (k == 5) check(lio_fs_unlink(fs, NULL, dp(0, sub)) == 0, "%s: unlink", d);
        snprintf(sl, sizeof(sl), "%s/", DD[0]);
        l = lio_fs_rename(fs, NULL, (k == 9) ? sl : DD[0], DD[1]); bad = (k == 3); check((l == 0) == !bad, "%s: rename=%d", d, l); end = bad ? dp(0, sub) : dp(1, sub);
        if (k == 1) { check(lio_fs_rename(fs, NULL, DD[1], DD[3]) == 0, "%s: rename 2", d); end = dp(3, sub); } if (k == 2) { check(lio_fs_rename(fs, NULL, DD[1], DD[0]) == 0, "%s: rename back", d); end = dp(0, sub); }
        if (k == 6) check(lio_fs_unlink(fs, NULL, end) == 0, "%s: unlink", d); if (k == 8) { check(lio_fs_rename(fs, NULL, end, dp(1, "/g")) == 0, "%s: file rename", d); end = dp(1, "/g"); }
        if ((k != 5) && (k != 6)) { check(lio_fs_is_open(fs, end) != 0, "%s: doesn't show as open", d); check(!lio_fs_is_open(fs, bad ? dp(1, sub) : (k == 2) ? dp(1, sub) : dp(0, sub)), "%s: wrong name shows as open", d); }
        check(lio_fs_is_open(fs, dp(2, "/f")) != 0, "%s: other directory's file doesn't show as open", d); if (k == 7) { mkd(DD[0]); fill(dp(0, sub), 1234, 'n'); }
        check(fsgood(f, cur, sz), "%s: read", d); if (w & 2) { cur = 'c'; check(fswr(f, cur, sz), "%s: write after", d); check(fswr(g, 'r', sz), "%s: write other", d); }
        check(lio_fs_close(fs, f) == 0, "%s: close", d); if (f2) check(lio_fs_close(fs, f2) == 0, "%s: close 2", d); if (n) check(lio_fs_close(fs, n) == 0, "%s: close link", d); check(lio_fs_close(fs, g) == 0, "%s: close other", d);
        if ((k == 5) || (k == 6)) check(!ex(dp(0, sub)) && !ex(dp(1, sub)), "%s: still there", d); else check(good(end, sz, cur), "%s: WRITES LOST", d); if (h) check(good(H, sz, cur), "%s: LINK'S WRITES LOST", d); check(good(dp(2, "/f"), sz, (w & 2) ? 'r' : 'q'), "%s: OTHER FILE DAMAGED", d); if (k == 7) check(good(dp(0, sub), 1234, 'n'), "%s: NEW FILE DAMAGED", d); if (k == 3) check(good(dp(1, "/g"), 100, 'x'), "%s: DEST DAMAGED", d);
        check(!lio_fs_is_open(fs, dp(0, sub)) && !lio_fs_is_open(fs, dp(1, sub)) && !lio_fs_is_open(fs, end) && !isopen(), "%s: still shows as open", d); check((l = lfsleft()) == 0, "%s: %d left in /.lfs", d, l);
    }
    dclean(); cleanup();
}

//** --- Renaming or removing a file while it's being closed
static lio_fd_t *cfd[2]; static volatile int cgo; static int cdelay;
static void *closer(void *arg) { while (!cgo) ; if ((long)arg == 0) usleep(0); return((void *)(long)lio_fs_close(fs, cfd[(long)arg])); }
static void crtest()
{
    const char *kk[] = { "renamed", "replaced", "directory renamed", "removed and made again", "replacing it" }; ex_off_t sz; int i, k, nt, bl[5][2]; pthread_t th[2]; char d[200]; void *r; memset(bl, 0, sizeof(bl)); snprintf(DD[0], sizeof(DD[0]), "%s.d", t.path); snprintf(DD[1], sizeof(DD[1]), "%s.e", t.path); snprintf(DD[2], sizeof(DD[2]), "%s.d2", t.path); snprintf(DD[3], sizeof(DD[3]), "%s.e2", t.path);
    for (k=0; k<5; k++) for (nt=1; nt<=2; nt++) for (i=0; i<30; i++) {
        char src[4400], dst[4400]; sz = (i & 1) ? 1500000 : 5000; rm(X); rm(dp(0, "/f")); rm(dp(1, "/f")); rm(DD[1]); mkd(DD[0]); snprintf(src, sizeof(src), "%s/f", DD[0]); snprintf(dst, sizeof(dst), (k == 2) ? "%s/f" : "%s", (k == 2) ? DD[1] : X); fill(src, 10, 'o'); if (k == 1) fill(dst, 777, 'z'); if (k == 4) fill(dst, 777, 'z');
        snprintf(d, sizeof(d), "closed by %d thread(s) and %s size=" XOT " i=%d", nt, kk[k], sz, i); cfd[0] = fo(src); cfd[1] = (nt == 2) ? fo(src) : NULL; check(fswr(cfd[0], 'a', sz), "%s: write", d); cgo = 0; pthread_create(&th[0], NULL, closer, (void *)0); if (nt == 2) pthread_create(&th[1], NULL, closer, (void *)1); cgo = 1; usleep((i * 97) % 6000);
        if (k <= 1) check(lio_fs_rename(fs, NULL, src, dst) == 0, "%s: rename", d); else if (k == 2) check(lio_fs_rename(fs, NULL, DD[0], DD[1]) == 0, "%s: rename", d); else if (k == 3) { check(lio_fs_unlink(fs, NULL, src) == 0, "%s: unlink", d); fill(src, 1234, 'n'); } else check(lio_fs_rename(fs, NULL, dst, src) == 0, "%s: rename", d);
        pthread_join(th[0], &r); if ((k < 3)) check(r == NULL, "%s: close failed", d); if (nt == 2) { pthread_join(th[1], &r); if (k < 3) check(r == NULL, "%s: close 2 failed", d); }
        if (k < 3) check(good(dst, sz, 'a'), "%s: WRITES LOST", d); else check(good(src, (k == 3) ? 1234 : 777, (k == 3) ? 'n' : 'z'), "%s: NEW FILE DAMAGED", d);
    }
    dclean(); cleanup(); { int l = lfsleft(); check(l == 0, "%d left in /.lfs", l); }
}

//** --- Threads using files while the directories they're in get renamed.  The path is only looked up with the directories locked
static pthread_rwlock_t drw; static char dname[2][4300]; static int dflip[2]; static long dcnt[4];
static void *dworker(void *arg)
{
    int me = (int)(long)arg, r, k, nf = 0, n = 0, i; unsigned int seed = me*7919+time(NULL); char p[4500], *g, cur[3]; ex_off_t sz = (me & 1) ? 1500000 : 60000; lio_fd_t *fd[3], *f; int id[3];
    g = malloc(sz); for (i=0; i<3; i++) cur[i] = 0;
#define DPATH(q) snprintf(p, sizeof(p), "%s%d/t%d.%d", dname[(q) & 1], dflip[(q) & 1], me, q)
    while (!stop || nf) {
        r = stop ? 99 : rand_r(&seed) % 100; n = rand_r(&seed) % 3;
        if ((r < 40) && (nf < 3)) { pthread_rwlock_rdlock(&drw); DPATH(n); f = lio_fs_open(fs, NULL, p, lio_fopen_flags(cur[n] ? "r+" : "w+")); pthread_rwlock_unlock(&drw); check(f != NULL, "thread %d open %s", me, p); if (f) { fd[nf] = f; id[nf] = n; nf++; if (!cur[n]) { cur[n] = 'a'; check(pput(f, 'a', sz, g), "thread %d 1st write", me); } } dcnt[1]++; }
        else if ((r < 60) && nf) { k = rand_r(&seed) % nf; cur[id[k]] = 'a' + rand_r(&seed) % 26; check(pput(fd[k], cur[id[k]], sz, g), "thread %d write", me); dcnt[2]++; }
        else if ((r < 72) && nf) { k = rand_r(&seed) % nf; check(pgood(fd[k], cur[id[k]], sz, g), "thread %d read", me); }
        else if (nf) { k = rand_r(&seed) % nf; check(lio_fs_close(fs, fd[k]) == 0, "thread %d close", me); nf--; fd[k] = fd[nf]; id[k] = id[nf]; }
    }
    for (n=0; n<3; n++) if (cur[n]) { DPATH(n); check(!lio_fs_is_open(fs, p), "thread %d %s shows as open", me, p); f = lio_fs_open(fs, NULL, p, lio_fopen_flags("r")); check(f && (lio_size(f) == sz) && pgood(f, cur[n], sz, g), "thread %d: WRITES LOST %s", me, p); if (f) lio_fs_close(fs, f); rm(p); }
    free(g); return(NULL);
}
static void dstress(int secs)
{
    pthread_t th[RT]; long i, j; int l; char a[4400], b[4400]; apr_time_t end; pthread_rwlockattr_t at; pthread_rwlockattr_init(&at); pthread_rwlockattr_setkind_np(&at, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP); pthread_rwlock_init(&drw, &at); cleanup(); memset(dcnt, 0, sizeof(dcnt)); stop = 0;
    for (j=0; j<2; j++) { snprintf(dname[j], sizeof(dname[j]), "%s.ds%ld", t.path, j); dflip[j] = 0; snprintf(a, sizeof(a), "%s0", dname[j]); mkd(a); }
    for (i=0; i<RT; i++) pthread_create(&th[i], NULL, dworker, (void *)i);
    for (end = apr_time_now() + apr_time_from_sec(secs), j=0; apr_time_now() < end; j ^= 1) { usleep(20000); pthread_rwlock_wrlock(&drw); snprintf(a, sizeof(a), "%s%d", dname[j], dflip[j]); snprintf(b, sizeof(b), "%s%d", dname[j], !dflip[j]); if (lio_fs_rename(fs, NULL, a, b) == 0) dflip[j] = !dflip[j]; else check(0, "rename"); pthread_rwlock_unlock(&drw); dcnt[0]++; }
    stop = 1; for (i=0; i<RT; i++) pthread_join(th[i], NULL); for (j=0; j<2; j++) { snprintf(a, sizeof(a), "%s%d", dname[j], dflip[j]); rm(a); check(!ex(a), "%s not empty", a); } lio_lock(lc); l = tbx_list_key_count(lc->open_index); lio_unlock(lc); check(l == 0, "%d handles still open", l); check((l = lfsleft()) == 0, "%d left in /.lfs", l);
    printf("  directory renames=%ld opens=%ld writes=%ld\n", dcnt[0], dcnt[1], dcnt[2]);
}

//** --- Renaming and removing a directory while other threads keep opening and closing files in it
static char bdir[2][4300]; static volatile int bcur, bstop; static long bcnt;
static volatile apr_time_t bclose; static long bbad, bnone; static void *bworker(void *arg) { int i = 0; char p[4400]; lio_fd_t *f; while (!bstop) { snprintf(p, sizeof(p), "%s/b%ld.%d", bdir[bcur], (long)arg, i++ % 4); f = lio_fs_open(fs, NULL, p, lio_fopen_flags("w+")); if (f) { if (lio_size(f) == 0) lio_fs_pwrite(fs, f, "hello", 5, 0); apr_time_t t0 = apr_time_now(); int cr = lio_fs_close(fs, f); t0 = apr_time_now() - t0; if (t0 > bclose) bclose = t0; if (cr) __sync_fetch_and_add(&bbad, 1); __sync_fetch_and_add(&bcnt, 1); } else __sync_fetch_and_add(&bnone, 1); } return(NULL); }
static void btest()
{
    pthread_t th[16]; long i, j; int l, r; char p[4400]; apr_time_t dt, worst = 0, wr = 0; for (j=0; j<2; j++) { snprintf(bdir[j], sizeof(bdir[j]), "%s.b%ld", t.path, j); } mkd(bdir[0]); bcur = bstop = 0; bcnt = 0;
    for (i=0; i<16; i++) pthread_create(&th[i], NULL, bworker, (void *)i); usleep(500000);
    if (getenv("BIDLE")) { sleep(6); printf("  no renames: files=%ld slowest close=%dms failed=%ld\n", bcnt, (int)(bclose/1000), bbad); bstop = 1; for (i=0; i<16; i++) pthread_join(th[i], NULL); for (i=0; i<16; i++) for (l=0; l<4; l++) { snprintf(p, sizeof(p), "%s/b%ld.%d", bdir[0], i, l); rm(p); } rm(bdir[0]); return; }
    for (i=0; i<40; i++) { dt = apr_time_now(); r = lio_fs_rename(fs, NULL, bdir[bcur], bdir[!bcur]); dt = apr_time_now() - dt; if (getenv("BV")) printf(" %d/%d", (int)(dt/1000), (int)(bclose/1000)); bclose = 0; if (dt > worst) worst = dt; check(r == 0, "rename=%d", r); if (r == 0) bcur = !bcur; dt = apr_time_now(); r = lio_fs_rmdir(fs, NULL, bdir[bcur]); dt = apr_time_now() - dt; if (dt > wr) wr = dt; check(r != 0, "rmdir worked"); usleep(50000); }
    bstop = 1; for (i=0; i<16; i++) pthread_join(th[i], NULL); if (getenv("BV")) printf("\n"); printf("  failed closes=%ld failed opens=%ld files=%ld slowest rename=%.2fs rmdir=%.2fs\n", bbad, bnone, bcnt, worst/1000000.0, wr/1000000.0); check(worst < 1000000, "slow rename"); check(wr < 1000000, "slow rmdir"); check(bbad == 0, "%ld failed closes", bbad);
    for (j=0; j<2; j++) { for (i=0; i<16; i++) for (l=0; l<4; l++) { snprintf(p, sizeof(p), "%s/b%ld.%d", bdir[j], i, l); rm(p); } rm(bdir[j]); }
}
static void *xcloser(void *arg) { while (!cgo) ; return((void *)(long)lio_fs_close(fs, (lio_fd_t *)arg)); }
static void hctest()
{
    int i; char s[4400], e[4400]; lio_fd_t *a, *b; pthread_t th[2]; void *r; ex_off_t sz = 1500000; snprintf(DD[0], sizeof(DD[0]), "%s.d", t.path); snprintf(DD[1], sizeof(DD[1]), "%s.e", t.path); snprintf(DD[2], sizeof(DD[2]), "%s.d2", t.path); snprintf(DD[3], sizeof(DD[3]), "%s.e2", t.path);
    for (i=0; i<80; i++) { dclean(); mkd(DD[0]); snprintf(s, sizeof(s), "%s/f", DD[0]); snprintf(e, sizeof(e), "%s/f", DD[1]); fill(s, 10, 'o'); ln(0, s, H); a = fo((i & 1) ? s : H); b = fo((i & 1) ? H : s); check(fswr((i & 2) ? a : b, 'a', sz), "write"); cgo = 0; pthread_create(&th[0], NULL, xcloser, a); pthread_create(&th[1], NULL, xcloser, b); cgo = 1; usleep((i * 97) % 5000);
        check(lio_fs_rename(fs, NULL, DD[0], DD[1]) == 0, "i=%d rename", i); pthread_join(th[0], &r); check(r == NULL, "i=%d close", i); pthread_join(th[1], &r); check(r == NULL, "i=%d close 2", i); check(good(e, sz, 'a'), "i=%d: WRITES LOST", i); check(good(H, sz, 'a'), "i=%d: LINK'S WRITES LOST", i); }
    dclean(); cleanup();
}
static void sltest()
{
    int w, k; char L[4300], p[4400], x[4400]; lio_fd_t *f; ex_off_t sz = 3*MI; snprintf(L, sizeof(L), "%s.sl", t.path); snprintf(DD[0], sizeof(DD[0]), "%s.d", t.path); snprintf(DD[1], sizeof(DD[1]), "%s.e", t.path); snprintf(DD[2], sizeof(DD[2]), "%s.d2", t.path); snprintf(DD[3], sizeof(DD[3]), "%s.e2", t.path);
    for (k=0; k<3; k++) for (w=1; w<4; w++) { const char *kk[] = { "directory renamed, open through a symlink to it", "symlink renamed, open through it", "symlink renamed, open by its real name" }; dclean(); rm(L); snprintf(x, sizeof(x), "%s.sl2", t.path); rm(x); mkd(DD[0]); fill(dp(0, "/f"), sz, 'a'); ln(1, DD[0], L); snprintf(p, sizeof(p), "%s/f", (k == 2) ? DD[0] : L); f = fo(p); check(f != NULL, "%s open", kk[k]); if (!f) continue; if (w & 1) fswr(f, 'b', sz);
        check(lio_fs_rename(fs, NULL, k ? L : DD[0], k ? x : DD[1]) == 0, "%s rename", kk[k]); if (w & 2) fswr(f, 'c', sz); check(lio_fs_close(fs, f) == 0, "%s written=%d: close", kk[k], w); check(good(dp(k ? 0 : 1, "/f"), sz, (w & 2) ? 'c' : 'b'), "%s written=%d: WRITES LOST", kk[k], w); rm(x); }
    rm(L); dclean(); cleanup();
}

static void *hworker(void *arg) { char b[10]; lio_fd_t *f; while (!bstop) { f = lio_fs_open(fs, NULL, t.path, lio_fopen_flags("r")); if (f) { check(lio_fs_pread(fs, f, b, 5, 0) == 5, "read"); lio_fs_close(fs, f); __sync_fetch_and_add(&bcnt, 1); } } return(NULL); }
static void hottest()
{
    pthread_t th[16]; long i; int r; apr_time_t dt, w[2] = {0, 0}; cleanup(); fill(t.path, 5, 'a'); bstop = 0; bcnt = 0; for (i=0; i<16; i++) pthread_create(&th[i], NULL, hworker, (void *)i); usleep(300000);
    for (i=0; i<60; i++) { fill(X, 5, 'b'); dt = apr_time_now(); r = lio_fs_rename(fs, NULL, X, t.path); dt = apr_time_now() - dt; if (dt > w[0]) w[0] = dt; check(r == 0, "replace=%d", r); usleep(20000); if (i % 3 == 0) { dt = apr_time_now(); r = lio_fs_unlink(fs, NULL, t.path); dt = apr_time_now() - dt; if (dt > w[1]) w[1] = dt; check(r == 0, "unlink=%d", r); } }
    bstop = 1; for (i=0; i<16; i++) pthread_join(th[i], NULL); printf("  files=%ld slowest replace=%.2fs unlink=%.2fs\n", bcnt, w[0]/1000000.0, w[1]/1000000.0); cleanup(); rm(t.path);
}
//** --- Files opened through symlinked directories.   Layout:  P/d/f is the file   PL->P   DL->P/d   LL->DL   FL->PL/d/f
static char ZP[4300], ZQ[4300], PL[4300], DL[4300], LL[4300], FL[4300], OD[4300], NL[4300], DM[4300];
static const char *zp(const char *a, const char *b) { static __thread char bb[64][4500]; static __thread int n = 0; n = (n+1) % 64; snprintf(bb[n], sizeof(bb[n]), "%s%s", a, b); return(bb[n]); }
static void znames() { snprintf(ZP, sizeof(ZP), "%s.p", t.path); snprintf(ZQ, sizeof(ZQ), "%s.q", t.path); snprintf(PL, sizeof(PL), "%s.pl", t.path); snprintf(DL, sizeof(DL), "%s.dl", t.path); snprintf(LL, sizeof(LL), "%s.ll", t.path); snprintf(FL, sizeof(FL), "%s.fl", t.path); snprintf(OD, sizeof(OD), "%s.o", t.path); snprintf(NL, sizeof(NL), "%s.nl", t.path); snprintf(DM, sizeof(DM), "%s.dm", t.path); }
static void zclean()
{
    const char *sub[] = { "/d/f", "/d/g", "/d", "/e/f", "/e/g", "/e", "/h/f", "/h", "/n/x", "/n", "/f", "" }; unsigned i; rm(FL); rm(LL); rm(DL); rm(PL); rm(NL); rm(DM);
    for (i=0; i<sizeof(sub)/sizeof(sub[0]); i++) { rm(zp(ZP, sub[i])); rm(zp(ZQ, sub[i])); rm(zp(OD, sub[i])); }
}
static int zleft() { int l, n = 0; lio_lock(lc); l = tbx_list_key_count(lc->open_index); lio_unlock(lc); (void)n; return(l); }
static void sdtest(int part)
{
    const char *oo[] = { "real name", "linked parent", "link to the directory", "link to a link", "link to the file", "path with ..", "path with //", "trailing link chain" };
    const char *kk[] = { "directory renamed", "directory renamed using the link", "directory renamed using both", "parent renamed", "file renamed", "file renamed using the links", "unlinked", "unlinked using the linked parent", "unlinked using a link to a link", "replaced using the link", "replaced", "link renamed", "link changed", "links removed", "directory renamed 2 times", "directory renamed and back", "directory failed to rename", "renamed to itself using the link" };
    ex_off_t sz; int o, k, w, v, l, r; lio_fd_t *f, *f2; char d[400], cur; const char *b, *end, *on[8], *X1; znames();
    b = strrchr(ZP, '/') + 1;
    for (o=0; o<7; o++) for (k=0; k<18; k++) for (v=0; v<5; v++) {   //** v: 0=written before, 1=after, 2=both, 3=both and large, 4=both and also open by another name
        if ((part >= 0) && ((o & 1) != part)) continue; if (getenv("SDO") && (atoi(getenv("SDO")) != o)) continue; if (getenv("SDNOLL") && ((o == 3) || (k == 8) || ((o == 2) && (v == 4)))) continue;
        w = (v == 0) ? 1 : (v == 1) ? 2 : 3; sz = (v == 3) ? 3*MI : 5000; zclean(); rm(X); rm(A); mkd(ZP); mkd(zp(ZP, "/d")); fill(zp(ZP, "/d/f"), sz, 'a'); ln(1, ZP, PL); ln(1, zp(ZP, "/d"), DL); ln(1, DL, LL); ln(1, zp(PL, "/d/f"), FL);
        on[0] = zp(ZP, "/d/f"); on[1] = zp(PL, "/d/f"); on[2] = zp(DL, "/f"); on[3] = zp(LL, "/f"); on[4] = FL; on[5] = zp(zp(zp(ZP, "/../"), b), "/d/f"); on[6] = zp(PL, "//d/f");
        snprintf(d, sizeof(d), "%s, %s%s%s%s%s", oo[o], kk[k], (w & 1) ? ", written before" : "", (w & 2) ? ", written after" : "", (v == 3) ? ", large" : "", (v == 4) ? ", also open by another name" : "");
        if (k == 16) { mkd(zp(ZP, "/n")); fill(zp(ZP, "/n/x"), 10, 'x'); } if (k == 12) { mkd(OD); mkd(zp(OD, "/d")); fill(zp(OD, "/d/f"), 777, 'z'); } if ((k == 9) || (k == 10)) fill(X, 1234, 'n');
        if (getenv("SDV")) printf("CASE %s\n", d); f = fo(on[o]); f2 = (v == 4) ? fo(on[(o+1) % 5]) : NULL; check(f != NULL, "%s: open", d); if (!f) { if (f2) lio_fs_close(fs, f2); continue; } cur = 'a'; if (w & 1) { cur = 'b'; check(fswr(f, cur, sz), "%s: write", d); } if (f2) check(f->fh == f2->fh, "%s: 2 handles", d);
        end = on[0]; X1 = NULL; r = 0;
        switch (k) {
        case 0: r = lio_fs_rename(fs, NULL, zp(ZP, "/d"), zp(ZP, "/e")); end = zp(ZP, "/e/f"); break;
        case 1: r = lio_fs_rename(fs, NULL, zp(PL, "/d"), zp(PL, "/e")); end = zp(ZP, "/e/f"); break;
        case 2: r = lio_fs_rename(fs, NULL, zp(ZP, "/d"), zp(PL, "/e")); end = zp(ZP, "/e/f"); break;
        case 3: r = lio_fs_rename(fs, NULL, ZP, ZQ); end = zp(ZQ, "/d/f"); break;
        case 4: r = lio_fs_rename(fs, NULL, zp(ZP, "/d/f"), zp(ZP, "/d/g")); end = zp(ZP, "/d/g"); break;
        case 5: r = lio_fs_rename(fs, NULL, zp(PL, "/d/f"), zp(DL, "/g")); end = zp(ZP, "/d/g"); break;
        case 6: r = lio_fs_unlink(fs, NULL, on[0]); end = NULL; break;
        case 7: r = lio_fs_unlink(fs, NULL, on[1]); end = NULL; break;
        case 8: r = lio_fs_unlink(fs, NULL, on[3]); end = NULL; break;
        case 9: r = lio_fs_rename(fs, NULL, X, on[1]); end = NULL; break;
        case 10: r = lio_fs_rename(fs, NULL, X, on[0]); end = NULL; break;
        case 11: r = lio_fs_rename(fs, NULL, DL, DM); if (r == 0) r = lio_fs_rename(fs, NULL, PL, NL); break;
        case 12: rm(PL); rm(DL); ln(1, OD, PL); ln(1, zp(OD, "/d"), DL); X1 = zp(OD, "/d/f"); break;
        case 13: rm(FL); rm(LL); rm(DL); rm(PL); break;
        case 14: r = lio_fs_rename(fs, NULL, zp(ZP, "/d"), zp(ZP, "/e")); if (r == 0) r = lio_fs_rename(fs, NULL, zp(PL, "/e"), zp(PL, "/h")); end = zp(ZP, "/h/f"); break;
        case 15: r = lio_fs_rename(fs, NULL, zp(PL, "/d"), zp(ZP, "/e")); if (r == 0) r = lio_fs_rename(fs, NULL, zp(ZP, "/e"), zp(PL, "/d")); break;
        case 16: r = (lio_fs_rename(fs, NULL, zp(PL, "/d"), zp(PL, "/n")) == 0); break;
        case 17: lio_fs_rename(fs, NULL, on[1], on[0]); break;
        }
        check(r == 0, "%s: rename/unlink=%d", d, r); check(fsgood(f, cur, sz), "%s: read", d); if (w & 2) { cur = 'c'; check(fswr(f, cur, sz), "%s: write after", d); }
        if (end && !getenv("SDOLD")) check(lio_fs_is_open(fs, end) != 0, "%s: doesn't show as open", d);
        check(lio_fs_close(fs, f) == 0, "%s: close", d); if (f2) { check(fsgood(f2, cur, sz), "%s: read by the other name", d); check(lio_fs_close(fs, f2) == 0, "%s: close 2", d); }
        if (end) check(good(end, sz, cur), "%s: WRITES LOST", d); else if ((k == 9) || (k == 10)) check(good(on[0], 1234, 'n'), "%s: NEW FILE DAMAGED", d); else check(!ex(on[0]), "%s: still there", d);
        if (X1) check(good(X1, 777, 'z'), "%s: OTHER FILE DAMAGED", d); if (k == 16) check(good(zp(ZP, "/n/x"), 10, 'x'), "%s: target damaged", d);
        check((l = zleft()) == 0, "%s: %d handles still open", d, l); check(!(end && lio_fs_is_open(fs, end)) && !lio_fs_is_open(fs, on[0]), "%s: still shows as open", d); check((l = lfsleft()) == 0, "%s: %d left in /.lfs", d, l);
    }
    zclean(); rm(X);
}

//** --- Opening, writing, and closing through a link while the directory it points to is renamed back and forth.  The opens can fail since the link's broken half the time
static long zc[4]; static apr_time_t zt[2]; static volatile int zstop; static char zlast[16];
static void *zworker(void *arg)
{
    int me = (int)(long)arg, n = 0, cr; char p[4500], *g; apr_time_t t0, t1; ex_off_t sz = (me & 1) ? 1200000 : 3000; lio_fd_t *f; g = malloc(sz); if (getenv("SOREAL")) snprintf(p, sizeof(p), "%s/d/w%d", ZP, me); else snprintf(p, sizeof(p), "%s/w%d", (me & 2) ? LL : DL, me);
    while (!zstop) { t0 = apr_time_now(); f = lio_fs_open(fs, NULL, p, lio_fopen_flags((n % 3 == 0) ? "w+" : "r+")); t0 = apr_time_now() - t0; if (f && (t0 > zt[0])) zt[0] = t0; if (!f) { __sync_fetch_and_add(&zc[1], 1); usleep(300); continue; } n++; zlast[me] = 'a' + n % 26; check(pput(f, zlast[me], sz, g), "thread %d write", me); if (n & 1) usleep((n * 131) % 4000); t1 = apr_time_now(); cr = lio_fs_close(fs, f); t1 = apr_time_now() - t1; if (t1 > zt[1]) zt[1] = t1; check(cr == 0, "thread %d close n=%d", me, n); __sync_fetch_and_add(&zc[0], 1); }
    free(g); return(NULL);
}
static void sotest(int secs)
{
    pthread_t th[12]; long i; int l, c = 0, r; char *g = malloc(2000000), p[4500]; ex_off_t sz; lio_fd_t *f; apr_time_t end, dt, worst = 0; const char *D[2]; znames(); zclean(); mkd(ZP); mkd(zp(ZP, "/d")); ln(1, zp(ZP, "/d"), DL); ln(1, DL, LL); memset(zc, 0, sizeof(zc)); memset(zlast, 0, sizeof(zlast)); zstop = 0;
    D[0] = strdup(zp(ZP, "/d")); D[1] = strdup(zp(ZP, "/e")); for (i=0; i<12; i++) { snprintf(p, sizeof(p), "%s/w%ld", D[0], i); fill(p, 10, 'o'); }
    for (i=0; i<12; i++) pthread_create(&th[i], NULL, zworker, (void *)i);
    for (end = apr_time_now() + apr_time_from_sec(secs); apr_time_now() < end; ) { usleep(c ? 1000 : 30000); dt = apr_time_now(); r = lio_fs_rename(fs, NULL, D[c], D[!c]); dt = apr_time_now() - dt; if (dt > worst) worst = dt; check(r == 0, "rename=%d", r); if (r == 0) c = !c; zc[2]++; }
    if (c) check(lio_fs_rename(fs, NULL, D[1], D[0]) == 0, "last rename"); zstop = 1; for (i=0; i<12; i++) pthread_join(th[i], NULL);
    for (i=0; i<12; i++) { sz = (i & 1) ? 1200000 : 3000; snprintf(p, sizeof(p), "%s/w%ld", D[0], i); f = lio_fs_open(fs, NULL, p, lio_fopen_flags("r")); check(f && zlast[i] && (lio_size(f) == sz) && pgood(f, zlast[i], sz, g), "thread %ld: WRITES LOST", i); if (f) lio_fs_close(fs, f); rm(p); }
    rm(D[1]); check((l = zleft()) == 0, "%d handles still open", l); check((l = lfsleft()) == 0, "%d left in /.lfs", l); printf("  opens=%ld failed opens=%ld directory renames=%ld slowest rename=%.2fs open=%.2fs close=%.2fs\n", zc[0], zc[1], zc[2], worst/1000000.0, zt[0]/1000000.0, zt[1]/1000000.0); zclean(); check(!ex(ZP), "directory is still there"); free(g);
}

//** --- Switching what a link points to with other threads using it.  An open should never fail
static void *vworker(void *arg) { char b[10], p[4500]; lio_fd_t *f; snprintf(p, sizeof(p), "%s/f", DL); while (!zstop) { f = lio_fs_open(fs, NULL, p, lio_fopen_flags("r")); if (f) { b[0] = 0; check((lio_fs_pread(fs, f, b, 5, 0) == 5) && ((b[0] == 'a') || (b[0] == 'q')), "read %d", b[0]); check(lio_fs_close(fs, f) == 0, "close"); __sync_fetch_and_add(&zc[0], 1); } else __sync_fetch_and_add(&zc[1], 1); } return(NULL); }
//** A handle opened through the link FL has to be for what it points to, never the link itself.  That would be a 2nd handle
//** sharing the segment with the real file's, which crashes when they're closed
static void *uworker(void *arg) { char b[10]; lio_fd_t *f; while (!zstop) { f = lio_fs_open(fs, NULL, FL, lio_fopen_flags("r")); if (f) { b[0] = 0; check(((f->ftype & OS_OBJECT_SYMLINK_FLAG) == 0) && (strcmp(f->fh->fname, FL) != 0), "opened the link itself: ftype=%d fname=%s", f->ftype, f->fh->fname); check((lio_fs_pread(fs, f, b, 5, 0) == 5) && ((b[0] == 'a') || (b[0] == 'q')), "read %d", b[0]); check(lio_fs_close(fs, f) == 0, "close"); __sync_fetch_and_add(&zc[0], 1); } else __sync_fetch_and_add(&zc[1], 1); } return(NULL); }
static void svtest(int secs)
{
    pthread_t th[8]; long i; int c = 0, r, k; apr_time_t end; znames(); zclean(); mkd(ZP); mkd(zp(ZP, "/d")); mkd(zp(ZP, "/e")); ln(1, zp(ZP, "/d"), DL); ln(1, zp(ZP, "/e"), NL); r = lio_fs_rename(fs, NULL, NL, DL); printf("  opens= replacing a link to an empty directory=%d target there=%d\n", r, ex(zp(ZP, "/d")) != 0); rm(NL); rm(DL);
    fill(zp(ZP, "/d/f"), 5, 'a'); fill(zp(ZP, "/e/f"), 5, 'q'); ln(1, zp(ZP, "/d"), DL); ln(1, zp(ZP, "/e"), NL); r = lio_fs_rename(fs, NULL, NL, DL); printf("  opens= replacing a link to a directory=%d target there=%d\n", r, ex(zp(ZP, "/d/f")) != 0); rm(NL); rm(DL);
    for (k=0; k<2; k++) { memset(zc, 0, sizeof(zc)); zstop = 0; c = 0; if (k) ln(1, zp(ZP, "/d"), DL); else ln(1, zp(ZP, "/d/f"), FL);   //** 0=a link to the file that's replaced    1=A link to the directory that's removed and made again
        for (i=0; i<8; i++) pthread_create(&th[i], NULL, k ? vworker : uworker, (void *)i);
        for (end = apr_time_now() + apr_time_from_sec(secs/2); apr_time_now() < end; ) { const char *cur = zp(ZP, c ? "/e" : "/d"), *nxt = zp(ZP, c ? "/d" : "/e"); usleep(20000); if (k) { rm(DL); ln(1, nxt, DL); r = 0; } else { ln(1, zp(nxt, "/f"), NL); r = lio_fs_rename(fs, NULL, NL, FL); } check(r == 0, "switch=%d", r); r = lio_fs_rename(fs, NULL, cur, zp(ZP, "/h")); check(r == 0, "move=%d", r); usleep(3000); r = lio_fs_rename(fs, NULL, zp(ZP, "/h"), cur); check(r == 0, "move back=%d", r); c = !c; zc[2]++; }
        zstop = 1; for (i=0; i<8; i++) pthread_join(th[i], NULL); printf("  %s opens=%ld failed opens=%ld switches=%ld\n", k ? "directory" : "file", zc[0], zc[1], zc[2]); check((c = zleft()) == 0, "%d handles still open", c); }
    zclean();
}

//** --- How long things take
static void tmtest()
{
    int i, n = 400, k; apr_time_t t0, dt[6]; lio_fd_t *f; char p[4500], q[4500]; znames(); zclean(); mkd(ZP); mkd(zp(ZP, "/d")); memset(dt, 0, sizeof(dt)); fill(zp(ZP, "/d/f"), 5000, 'a');
    for (k=0; k<3; k++) for (i=0; i<n; i++) {
        snprintf(p, sizeof(p), "%s/d/f", ZP); t0 = apr_time_now(); f = lio_fs_open(fs, NULL, p, lio_fopen_flags("r")); dt[0] += apr_time_now() - t0; t0 = apr_time_now(); lio_fs_close(fs, f); dt[1] += apr_time_now() - t0;
        snprintf(p, sizeof(p), "%s/d/g", ZP); t0 = apr_time_now(); f = lio_fs_open(fs, NULL, p, lio_fopen_flags("w+")); dt[2] += apr_time_now() - t0; check(f != NULL, "create"); if (f) lio_fs_close(fs, f);
        snprintf(q, sizeof(q), "%s/e", ZP); t0 = apr_time_now(); check(lio_fs_rename(fs, NULL, p, q) == 0, "rename"); dt[3] += apr_time_now() - t0; t0 = apr_time_now(); check(lio_fs_unlink(fs, NULL, q) == 0, "unlink"); dt[4] += apr_time_now() - t0; }
    n *= 3; printf("  opens=%d open=%.3fms close=%.3fms create=%.3fms rename=%.3fms unlink=%.3fms\n", n, dt[0]/1000.0/n, dt[1]/1000.0/n, dt[2]/1000.0/n, dt[3]/1000.0/n, dt[4]/1000.0/n); zclean();
}

//** --- One process switches what a link points to and another opens it
//** The same through the LIO API, which follows the link itself instead of the FS layer doing it first
static void *lworker(void *arg) { char b[10]; lio_fd_t *f; while (!zstop) { f = op(FL, "r"); if (f) { b[0] = 0; check(((f->ftype & OS_OBJECT_SYMLINK_FLAG) == 0) && (strcmp(f->fh->fname, FL) != 0), "opened the link itself: ftype=%d fname=%s", f->ftype, f->fh->fname); check((lio_read(f, b, 5, 0, NULL) == 5) && ((b[0] == 'a') || (b[0] == 'q')), "read %d", b[0]); check(OKST(gop_sync_exec(lio_close_gop(f))), "close"); __sync_fetch_and_add(&zc[0], 1); } else __sync_fetch_and_add(&zc[1], 1); } return(NULL); }
//** who: 1 switches what the link points to, 0 opens through it with the FS layer, 2 opens through it with the LIO API
static void sxtest(int who)
{
    pthread_t th[8]; long i; int c = 0, r, sw = (who == 1); apr_time_t end; znames(); memset(zc, 0, sizeof(zc)); zstop = 0;
    if (sw) { zclean(); mkd(ZP); mkd(zp(ZP, "/d")); mkd(zp(ZP, "/e")); fill(zp(ZP, "/d/f"), 5, 'a'); fill(zp(ZP, "/e/f"), 5, 'q'); ln(1, zp(ZP, "/d/f"), FL); } else sleep(2);
    if (!sw) for (i=0; i<8; i++) pthread_create(&th[i], NULL, (who == 2) ? lworker : uworker, (void *)i);
    for (end = apr_time_now() + apr_time_from_sec(sw ? 30 : 25); apr_time_now() < end; ) { if (!sw) { usleep(100000); continue; } usleep(10000); ln(1, zp(ZP, c ? "/d/f" : "/e/f"), NL); r = lio_fs_rename(fs, NULL, NL, FL); check(r == 0, "switch=%d", r); c = !c; zc[2]++; }
    zstop = 1; if (!sw) for (i=0; i<8; i++) pthread_join(th[i], NULL); printf("  opens=%ld failed opens=%ld switches=%ld\n", zc[0], zc[1], zc[2]); if (sw) zclean();
    if (!sw) check(zc[1] == 0, "%ld opens failed while the link was replaced.  The name should never go missing", zc[1]);
}
#include <sys/file.h>
//** --- Links moved, replaced, and removed while the file they lead to is open     P/d/f is the file   DL->P/d   FL->P/d/f   NL,DM are extra links
static void rlclean() { znames(); zclean(); rm(X); }
static void rltest()
{
    const char *hh[] = { "plain", "flocked", "flocked twice" }, *kk[] = { "dir link renamed", "dir link renamed and removed", "dir link replaced by a link", "dir link replaced by a file", "file link renamed", "file link renamed and removed", "file link replaced by a link", "file link replaced by a file", "dir link removed", "dir link renamed twice" };
    int h, k, v, o, r; lio_fd_t *f, *f2; char d[300]; ex_off_t sz; const char *F, *on; znames();
    for (h=0; h<3; h++) for (k=0; k<10; k++) for (o=0; o<2; o++) for (v=0; v<2; v++) {
        sz = v ? 3*MI : 5000; rlclean(); mkd(ZP); mkd(zp(ZP, "/d")); mkd(OD); F = zp(ZP, "/d/f"); fill(F, sz, 'a'); ln(1, zp(ZP, "/d"), DL); ln(1, F, FL); ln(1, OD, NL); on = o ? zp(DL, "/f") : F; snprintf(d, sizeof(d), "%s, %s, opened by %s, size=" XOT, kk[k], hh[h], o ? "the link" : "its name", sz);
        f = fo(on); check(f != NULL, "%s: open", d); if (!f) continue; f2 = NULL; if (h) check(lio_fs_flock(fs, f, (h == 2) ? LOCK_SH : LOCK_EX) == 0, "%s: flock", d); if (h == 2) { f2 = fo(F); check(f2 && (lio_fs_flock(fs, f2, LOCK_SH) == 0), "%s: 2nd flock", d); }
        check(fswr(f, 'b', sz), "%s: write", d); r = 0; if ((k == 3) || (k == 7)) fill(X, 100, 'x');
        switch (k) {
        case 0: r = lio_fs_rename(fs, NULL, DL, DM); break;
        case 1: r = lio_fs_rename(fs, NULL, DL, DM); if (!r) r = lio_fs_unlink(fs, NULL, DM); break;
        case 2: r = lio_fs_rename(fs, NULL, NL, DL); break;
        case 3: r = lio_fs_rename(fs, NULL, X, DL); break;
        case 4: r = lio_fs_rename(fs, NULL, FL, DM); break;
        case 5: r = lio_fs_rename(fs, NULL, FL, DM); if (!r) r = lio_fs_unlink(fs, NULL, DM); break;
        case 6: r = lio_fs_rename(fs, NULL, NL, FL); break;
        case 7: r = lio_fs_rename(fs, NULL, X, FL); break;
        case 8: r = lio_fs_unlink(fs, NULL, DL); break;
        case 9: r = lio_fs_rename(fs, NULL, DL, DM); if (!r) r = lio_fs_rename(fs, NULL, DM, DL); break;
        }
        check(r == 0, "%s: rename/unlink=%d", d, r); check(fswr(f, 'c', sz), "%s: write after", d); if (h) check(lio_fs_flock(fs, f, LOCK_UN) == 0, "%s: unlock", d); if (f2) check(lio_fs_close(fs, f2) == 0, "%s: 2nd close", d);
        check(lio_fs_close(fs, f) == 0, "%s: close", d); check(good(F, sz, 'c'), "%s: WRITES LOST", d);
        f = fo(F); check(f != NULL, "%s: open again", d); if (f) { if (h) check(lio_fs_flock(fs, f, LOCK_EX|LOCK_NB) == 0, "%s: lock's still held", d); check(lio_fs_close(fs, f) == 0, "%s: close again", d); }
    }
    rlclean();
}
//** --- Every kind of object renamed over every other kind using the library
static int rxn(const char *d) { char g[4600]; int n = 0, pl; char *fn; os_object_iter_t *it; lio_os_regex_table_t *rp; snprintf(g, sizeof(g), "%s/*", d); rp = lio_os_path_glob2regex(g); it = lio_create_object_iter(lc, t.creds, rp, NULL, OS_OBJECT_ANY_FLAG, NULL, 0, NULL, 0); while (lio_next_object(lc, it, &fn, &pl) > 0) { n++; tbx_free(fn); } lio_destroy_object_iter(lc, it); lio_os_regex_table_destroy(rp); return(n); }
static char *rxl(const char *p) { static char b[2][4200]; static int n; n ^= 1; b[n][0] = 0; if (lio_fs_readlink(fs, NULL, p, b[n], sizeof(b[n])) != 0) b[n][0] = 0; return(b[n]); }
static void rxtest()
{
    const char *kk[] = { "nothing", "file", "link to a file", "link to an empty dir", "link to a full dir", "broken link", "link to a link", "empty dir", "full dir" }; int op1, a, b, r, want, n0, n1, ta, tb, sd, dd, sl, dl, i; char d[200], T[4200], *la, tl[4200], s[2][4300], g[2][4300], gg[2][4300]; const char *w[2] = { "a", "b" };
    snprintf(T, sizeof(T), "%s.rx", t.path);
    for (op1=0; op1<2; op1++) for (a=1; a<9; a++) for (b=(op1 ? 1 : 0); b<(op1 ? 2 : 9); b++) {   //** The 2nd pass has the dest file open
        lio_fd_t *ofd = NULL;
        mkd(T); for (i=0; i<2; i++) {
            int k = i ? b : a; snprintf(s[i], sizeof(s[i]), "%s/%s", T, w[i]); snprintf(g[i], sizeof(g[i]), "%s/t%s", T, w[i]); snprintf(gg[i], sizeof(gg[i]), "%s/in", g[i]);
            if (k == 1) fill(s[i], 500, 'a' + i); if (k == 7) mkd(s[i]); if (k == 8) { mkd(s[i]); fill(zp(s[i], "/in"), 60, 'q'); }
            if (k == 2) { fill(g[i], 300, 'f'); ln(1, g[i], s[i]); } if (k == 3) { mkd(g[i]); ln(1, g[i], s[i]); } if ((k == 4) || (k == 6)) { mkd(g[i]); fill(gg[i], 400, 'g'); } if (k == 4) ln(1, g[i], s[i]); if (k == 6) { ln(1, g[i], zp(g[i], "2")); ln(1, zp(g[i], "2"), s[i]); } if (k == 5) { fill(g[i], 10, 'z'); ln(1, g[i], s[i]); rm(g[i]); }
        }
        sd = (a >= 7); sl = (a >= 2) && (a <= 6); dd = (b >= 7); dl = (b >= 2) && (b <= 6); snprintf(d, sizeof(d), "%s over %s", kk[a], kk[b]); want = 0; if (dd && !sd) want = -EISDIR; else if (b == 8) want = -ENOTEMPTY; else if (sd && (dl || (b == 1))) want = -ENOTDIR;
        n0 = rxn(T); ta = ex(s[0]); tb = ex(s[1]); la = rxl(s[0]); snprintf(tl, sizeof(tl), "%s", la); { char bl[4200]; snprintf(bl, sizeof(bl), "%s", rxl(s[1]));
        if (op1) { ofd = lio_fs_open(fs, NULL, s[1], lio_fopen_flags("r+")); check(ofd != NULL, "%s: open dest", d); }
        r = lio_fs_rename(fs, NULL, s[0], s[1]); if (ofd) { strcat(d, " (open)"); check(fsgood(ofd, 'b', 500), "%s: open contents", d); lio_fs_close(fs, ofd); } n1 = rxn(T); {
        check(r == want, "%s: %d instead of %d", d, r, want);
        if (want == 0) { check(ex(s[0]) == 0, "%s: old name's there", d); check(ex(s[1]) == ta, "%s: type %d instead of %d", d, ex(s[1]), ta); check(n1 == n0 - ((b != 0) ? 1 : 0), "%s: %d entries instead of %d", d, n1, n0 - ((b != 0) ? 1 : 0)); if (sl) check(!strcmp(rxl(s[1]), tl), "%s: link is %s instead of %s", d, rxl(s[1]), tl); if (a == 1) check(good(s[1], 500, 'a'), "%s: contents", d); if (a == 8) check(good(zp(s[1], "/in"), 60, 'q'), "%s: dir contents", d); }
        else { check((ex(s[0]) == ta) && (ex(s[1]) == tb) && (n0 == n1), "%s: changed even though it failed", d); if (b == 1) check(good(s[1], 500, 'b'), "%s: dest file contents", d); if (a == 8) check(good(zp(s[0], "/in"), 60, 'q'), "%s: source contents", d); if (dl) check(!strcmp(rxl(s[1]), bl), "%s: link changed", d); if (b == 8) check(good(zp(s[1], "/in"), 60, 'q'), "%s: dest contents", d); } }
        for (i=0; i<2; i++) { int k = i ? b : a; if (k == 2) check(good(g[i], 300, 'f'), "%s: target file %s", d, w[i]); if ((k == 4) || (k == 6)) check(good(gg[i], 400, 'g') && (rxn(g[i]) == 1), "%s: target dir %s", d, w[i]); if (k == 3) check(ex(g[i]) == OS_OBJECT_DIR_FLAG, "%s: empty target %s", d, w[i]); } }
        for (i=0; i<2; i++) { rm(zp(s[i], "/in")); rm(s[i]); } for (i=0; i<2; i++) { rm(gg[i]); rm(zp(g[i], "2")); rm(g[i]); } check(rxn(T) == 0, "%s: leftovers", d); rm(T);
    }
}
int main(int argc, char **argv)
{
    char *m;
    lio_init(&argc, &argv); if (argc < 3) return(1);
    t = lio_path_resolve(lio_gc->auto_translate, argv[1]); m = argv[2]; lc = t.lc;
    sprintf(A, "%s.a", t.path); sprintf(H, "%s.h", t.path); sprintf(H2, "%s.h2", t.path); sprintf(L, "%s.l", t.path); sprintf(C, "%s.c", t.path); sprintf(X, "%s.x", t.path); sprintf(SD, "%s.sd", t.path); sprintf(SL, "%s.sd/l", t.path); sprintf(SG, "%s.sd/*", t.path);
    setvbuf(stdout, NULL, _IOLBF, 0); signal(SIGALRM, hung); alarm(550);
    fs = lio_fs_create(lio_gc->ifd, "lfs", lio_gc, getuid(), getgid());
    if (!strcmp(m, "rx")) rxtest(); else if (!strcmp(m, "rl")) rltest(); else if (!strcmp(m, "sx0")) sxtest(0); else if (!strcmp(m, "sx1")) sxtest(1); else if (!strcmp(m, "sx2")) sxtest(2); else if (!strcmp(m, "sd")) sdtest(-1); else if (!strcmp(m, "sd0")) sdtest(0); else if (!strcmp(m, "sd1")) sdtest(1); else if (!strcmp(m, "so")) sotest(40); else if (!strcmp(m, "sv")) svtest(30); else if (!strcmp(m, "tm")) tmtest(); else if (!strcmp(m, "rm")) { rmtest(5000); rmtest(3*MI+12345); } else if (!strcmp(m, "free")) freetest(); else if (!strcmp(m, "open")) opentest(0); else if (!strcmp(m, "open2")) opentest(1); else if (!strcmp(m, "stat")) statest(); else if (!strcmp(m, "dbg")) dbg(); else if (!strcmp(m, "names")) nametest(); else if (!strcmp(m, "alias")) aliastest(); else if (!strcmp(m, "fifo")) { fifotest(); spectest(); } else if (!strcmp(m, "rename")) rntest(); else if (!strcmp(m, "ro")) rotest(); else if (!strcmp(m, "rf")) rftest(); else if (!strcmp(m, "rd")) rdtest(); else if (!strcmp(m, "dd")) { dntest(); ddtest(); } else if (!strcmp(m, "cr")) crtest(); else if (!strcmp(m, "busy")) btest(); else if (!strcmp(m, "hc")) hctest(); else if (!strcmp(m, "hot")) hottest(); else if (!strcmp(m, "sl")) sltest(); else if (!strcmp(m, "dstress")) dstress(40); else if (!strcmp(m, "rstress")) rstress((argc > 3) ? atoi(argv[3]) : 25); else if (!strcmp(m, "rone")) { rone = 1; rstress(25); } else if (!strcmp(m, "ostress")) ostress(40); else if (!strcmp(m, "nstress")) { nstress((argc > 3) ? atoi(argv[3]) : 20, 600*1024); nstress((argc > 3) ? atoi(argv[3]) : 20, 4*MI); }
    { int l = lfsleft(); if (l) check(0, "%d left in /.lfs", l); } printf("RESULT %s: %s (%d wrong of %d)\n", m, nfail ? "FAIL" : "PASS", nfail, nchecks); fflush(stdout);
    if (fs) lio_fs_destroy(fs);
    lio_path_release(&t); lio_shutdown(); return(0);
}
