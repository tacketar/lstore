//** Lock waits and timeouts on a local object service: exact cases and a stress run     usage: lkw -c cfg case|caseflock|stress[move][flock] secs threads
#define _log_module_index 1
#include <stdio.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <stdarg.h>
#include <unistd.h>
#include <pthread.h>
#include "skiplist.h"
#include <tbx/list.h>
#include <apr_time.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include <lio/os.h>
#include <tbx/type_malloc.h>
void _tm_free(void *ptr);
#undef tbx_free
#define tbx_free _tm_free
#include "lio.h"
#include "os.h"
#include "os/file.h"
typedef struct { pthread_mutex_t *dummy; apr_pool_t *mpool; apr_thread_mutex_t *fobj_lock; tbx_list_t *fobj_table; tbx_pc_t *a; tbx_pc_t *b; } fol_guess_t;
static lio_config_t *lc; static lio_object_service_fn_t *os; static lio_creds_t *cr;

static volatile int stop = 0; static int nwrong = 0, nchk = 0, nok = 0, ntimeout = 0, nquery = 0, nread = 0, nwrite = 0; static int flk = 0, moving = 0;
#define OKST(e) ((e) == OP_STATE_SUCCESS)
#define INC(x) __sync_fetch_and_add(&(x), 1)
#define RD OS_MODE_READ_BLOCKING
#define WR OS_MODE_WRITE_BLOCKING
static void wrong(const char *fmt, ...) { va_list ap; char b[512]; if (__sync_add_and_fetch(&nwrong, 1) > 25) return; va_start(ap, fmt); vsnprintf(b, sizeof(b), fmt, ap); va_end(ap); printf("  WRONG  %s\n", b); fflush(stdout); }
static void check(int ok, const char *fmt, ...) { va_list ap; char b[512]; INC(nchk); if (ok) return; va_start(ap, fmt); vsnprintf(b, sizeof(b), fmt, ap); va_end(ap); wrong("%s", b); }
static void hung(int sig) { (void)sig; printf("RESULT: FAIL (hung) ok=%d timeouts=%d\n", nok, ntimeout); fflush(stdout); abort(); }
static void mk(const char *p, int type) { if (!OKST(gop_sync_exec(os_create_object(os, cr, (char *)p, type, "me")))) printf("can't make %s\n", p); }
static double now() { return(apr_time_now() / 1000000.0); }
//** Gets the lock, either the one from opening the file or a user lock
static os_fd_t *get(const char *p, int mode, int wait) { os_fd_t *fd = NULL; if (!flk) { if (!OKST(gop_sync_exec(os_open_object(os, cr, (char *)p, mode, "me", &fd, wait)))) return(NULL); return(fd); }
    if (!OKST(gop_sync_exec(os_open_object(os, cr, (char *)p, OS_MODE_READ_IMMEDIATE, "me", &fd, 5))) || !fd) { if (!moving) wrong("open %s", p); return(NULL); }
    if (!OKST(gop_sync_exec(os_lock_user_object(os, fd, mode, wait)))) { gop_sync_exec(os_close_object(os, fd)); return(NULL); } return(fd); }
static void put(os_fd_t *fd) { gop_sync_exec(os_close_object(os, fd)); }
static int pending(const char *p) { os_fd_t *fd = NULL; char *key[1] = { "os.lock" }, *v; void *val[1] = { NULL }; int sz[1] = { -20000 }, n = -1; if (flk) key[0] = "os.lock.user"; if (!OKST(gop_sync_exec(os_open_object(os, cr, (char *)p, OS_MODE_READ_IMMEDIATE, "me", &fd, 5))) || !fd) return(-2);
    INC(nquery); if (OKST(gop_sync_exec(os_get_multiple_attrs(os, cr, fd, key, val, sz, 1))) && val[0]) { v = strstr(val[0], "pending_count="); n = v ? atoi(v + 14) : 0; tbx_free(val[0]); } gop_sync_exec(os_close_object(os, fd)); return(n); }
typedef struct { const char *p; int mode, wait; double hold, t0, t1; int ok; pthread_t t; } w_t;
static void *wfn(void *a) { w_t *w = a; os_fd_t *fd = get(w->p, w->mode, w->wait); w->t1 = now() - w->t0; w->ok = (fd != NULL); if (fd) { usleep(w->hold * 1000000); put(fd); } return(NULL); }
static void go(w_t *w, const char *p, double t0, int mode, int wait, double hold) { memset(w, 0, sizeof(*w)); w->p = p; w->mode = mode; w->wait = wait; w->hold = hold; w->t0 = t0; pthread_create(&w->t, NULL, wfn, w); usleep(60000); }
static void done(w_t *w, int ok, double at, const char *s) { pthread_join(w->t, NULL); check(w->ok == ok, "%s%s: %s", flk ? "flock " : "", s, w->ok ? "got the lock" : "didn't get the lock"); check((w->t1 > at - 0.25) && (w->t1 < at + 0.45), "%s%s: at %.2fs instead of %.2fs", flk ? "flock " : "", s, w->t1, at); }
static void until(double t0, double t) { double d = t0 + t - now(); if (d > 0) usleep(d * 1000000); }
static void is_free(const char *p, const char *s) { double t = now(); os_fd_t *fd = get(p, WR, 1); t = now() - t; check((fd != NULL) && (t < 0.3), "%s%s: can't be locked afterwards (%.2fs)", flk ? "flock " : "", s, t); if (fd) put(fd); }
static void cases()
{
    char p[64]; os_fd_t *h; w_t w[6]; double t; int i;
    #define START(n, m) snprintf(p, sizeof(p), "/l/c%d_%d", flk, n); mk(p, OS_OBJECT_FILE_FLAG); t = now(); h = get(p, m, 1); check(h != NULL, "holder %d", n)
    START(1, WR); go(&w[0], p, t, WR, 10, 0); go(&w[1], p, t, WR, 1, 0); done(&w[1], 0, 1.06, "1. 2nd in line gives up"); i = pending(p); check(i == 1, "1. pending=%d instead of 1", i); until(t, 2); put(h); done(&w[0], 1, 2, "1. 1st in line gets it"); is_free(p, "1");
    START(2, RD); go(&w[0], p, t, WR, 1, 0); go(&w[1], p, t, RD, 4, 0); done(&w[0], 0, 1, "2. writer gives up"); done(&w[1], 1, 1, "2. reader behind the writer"); put(h); is_free(p, "2");
    START(3, WR); go(&w[0], p, t, WR, 1, 0); go(&w[1], p, t, WR, 6, 0); done(&w[0], 0, 1, "3. 1st in line gives up"); until(t, 2); put(h); done(&w[1], 1, 2, "3. 2nd in line gets it"); is_free(p, "3");
    START(4, WR); go(&w[0], p, t, WR, 3, 0); go(&w[1], p, t, RD, 2, 0); go(&w[2], p, t, WR, 1, 0); done(&w[2], 0, 1.12, "4. last gives up"); i = pending(p); check(i == 2, "4. pending=%d instead of 2", i); done(&w[1], 0, 2.06, "4. middle gives up"); i = pending(p); check(i == 1, "4. pending=%d instead of 1", i); done(&w[0], 0, 3, "4. 1st gives up"); i = pending(p); check(i == 0, "4. pending=%d instead of 0", i); put(h); is_free(p, "4");
    START(5, RD); go(&w[0], p, t, WR, 1, 0); for (i=1; i<4; i++) go(&w[i], p, t, RD, 5, 0.1); go(&w[4], p, t, WR, 5, 0); done(&w[0], 0, 1, "5. writer gives up"); for (i=1; i<4; i++) done(&w[i], 1, 1, "5. readers behind the writer"); until(t, 2); put(h); done(&w[4], 1, 2, "5. next writer"); is_free(p, "5");
    START(6, WR); go(&w[0], p, t, WR, 5, 0); go(&w[1], p, t, WR, 1, 0); go(&w[2], p, t, WR, 5, 0); done(&w[1], 0, 1.06, "6. middle gives up"); until(t, 1.5); put(h); done(&w[0], 1, 1.5, "6. 1st"); done(&w[2], 1, 1.5, "6. last"); is_free(p, "6");
    START(7, RD); go(&w[0], p, t, WR, 5, 0.3); go(&w[1], p, t, RD, 1, 0); go(&w[2], p, t, RD, 5, 0); done(&w[1], 0, 1.06, "7. reader behind a writer gives up"); until(t, 1.5); put(h); done(&w[0], 1, 1.5, "7. writer"); done(&w[2], 1, 1.8, "7. reader after the writer"); is_free(p, "7");
}
static void *ffn(void *a) { void **v = a; v[1] = (void *)(long)(OKST(gop_sync_exec(os_lock_user_object(os, v[0], WR, 6))) ? 1 : 0); return(NULL); }
//** A file's closed while it's waiting for a user lock
static void fcases()
{
    char p[64]; os_fd_t *h; w_t w[6]; double t; int i; void *v[2] = { NULL, NULL }; pthread_t th;
    START(8, RD); gop_sync_exec(os_open_object(os, cr, p, OS_MODE_READ_IMMEDIATE, "me", (os_fd_t **)&v[0], 5)); pthread_create(&th, NULL, ffn, v); usleep(60000); for (i=0; i<2; i++) go(&w[i], p, t, RD, 4, 0.1); go(&w[2], p, t, WR, 6, 0); until(t, 0.8); i = pending(p); check(i == 4, "8. pending=%d instead of 4", i); put(v[0]); pthread_join(th, NULL); check(v[1] == NULL, "8. closed but it got the lock");
    for (i=0; i<2; i++) done(&w[i], 1, 0.8, "8. readers behind the one that's closed"); until(t, 1.5); put(h); done(&w[2], 1, 1.5, "8. writer"); is_free(p, "8");
}
//** A waiting open is aborted
static void acases()
{
    char p[64]; os_fd_t *h, *afd = NULL; w_t w[6]; double t; int i, st; gop_op_generic_t *g;
    START(9, RD); g = os_open_object(os, cr, p, WR, "me", &afd, 6); gop_start_execution(g); usleep(60000); go(&w[0], p, t, RD, 5, 0.1); until(t, 1);
    st = gop_sync_exec(os_abort_open_object(os, g)); check(OKST(st), "9. abort failed"); st = gop_waitall(g); gop_free(g, OP_DESTROY); check(!OKST(st), "9. aborted open got the lock");
    if (OKST(st) && afd) put(afd); done(&w[0], 1, 1, "9. reader behind the aborted writer"); i = pending(p); check(i == 0, "9. pending=%d instead of 0", i); until(t, 2); put(h); is_free(p, "9");
}
static int nfiles = 2, rcnt[16], wcnt[16];
static void *stress(void *arg)
{
    long me = (long)arg; unsigned int seed = 77 + me; char p[64]; os_fd_t *fd; int f, m, w, r; double t;
    while (!stop) {
        f = rand_r(&seed) % nfiles; m = (rand_r(&seed) % 3) ? RD : WR; w = rand_r(&seed) % 3; if (w == 2) w = 0; snprintf(p, sizeof(p), "/l/s%d", f);
        if ((rand_r(&seed) % 8) == 0) { pending(p); continue; }
        t = now(); fd = get(p, m, w); t = now() - t;
        if (!fd) { INC(ntimeout); check(moving || (t > w - 0.05), "gave up after %.3fs instead of %d", t, w); check(t < w + 2, "took %.2fs to give up instead of %d", t, w); continue; }
        INC(nok); check(t < w + 2, "took %.2fs to get the lock instead of %d", t, w);
        if (m == WR) { r = INC(wcnt[f]); check((r == 0) && (rcnt[f] == 0), "writer with %d writers and %d readers", r, rcnt[f]); INC(nwrite); } else { INC(rcnt[f]); check(wcnt[f] == 0, "reader with %d writers", wcnt[f]); INC(nread); }
        r = rand_r(&seed) % 40; if (r == 0) usleep(1300000); else if (r < 20) usleep(rand_r(&seed) % 20000);
        if (m == WR) { check(rcnt[f] == 0, "reader during a write"); __sync_fetch_and_sub(&wcnt[f], 1); } else { check(wcnt[f] == 0, "writer during a read"); __sync_fetch_and_sub(&rcnt[f], 1); }
        put(fd);
    }
    return(NULL);
}
static void *shuffle(void *arg) { int i = 0; while (!stop) { gop_sync_exec(os_move_object(os, cr, i ? "/l2" : "/l", i ? "/l" : "/l2")); i = 1 - i; gop_sync_exec(os_move_object(os, cr, i ? "/l2" : "/l", i ? "/l" : "/l2")); i = 1 - i; usleep(20000); } return(NULL); }
//** 10 and 11: the waiting open that's aborted was made through a symlink, or its file is renamed while it waits.  The
//** lock table uses the realpath, so the abort has to find it some other way than the path that was opened
static void acases2()
{
    char p[64], l[64], p2[64]; os_fd_t *h, *afd = NULL; double t; int i, st; gop_op_generic_t *g;
    START(10, WR); snprintf(l, sizeof(l), "%s.lnk", p); check(OKST(gop_sync_exec(os_symlink_object(os, cr, p, l, "me"))), "10. making the symlink");
    g = os_open_object(os, cr, l, WR, "me", &afd, 6); gop_start_execution(g); usleep(300000);
    st = gop_sync_exec(os_abort_open_object(os, g)); check(OKST(st), "10. abort of an open through a symlink failed");
    st = gop_waitall(g); gop_free(g, OP_DESTROY); check(!OKST(st), "10. aborted open got the lock"); if (OKST(st) && afd) put(afd);
    check(now() - t < 2, "10. the aborted open didn't come back until %.1fs", now() - t); i = pending(p); check(i == 0, "10. pending=%d instead of 0", i);
    put(h); is_free(p, "10"); gop_sync_exec(os_remove_object(os, cr, l));
    afd = NULL; START(11, WR); snprintf(p2, sizeof(p2), "%s.moved", p);
    g = os_open_object(os, cr, p, WR, "me", &afd, 6); gop_start_execution(g); usleep(300000);
    check(OKST(gop_sync_exec(os_move_object(os, cr, p, p2))), "11. renaming the file while the open waits");
    st = gop_sync_exec(os_abort_open_object(os, g)); check(OKST(st), "11. abort of an open whose file was renamed failed");
    st = gop_waitall(g); gop_free(g, OP_DESTROY); check(!OKST(st), "11. aborted open got the lock"); if (OKST(st) && afd) put(afd);
    check(now() - t < 2, "11. the aborted open didn't come back until %.1fs", now() - t); i = pending(p2); check(i == 0, "11. pending=%d instead of 0", i);
    put(h); is_free(p2, "11");
}
//** 12: unlocking and locking again on the same handle, and an upgrade, which does the same inside.  The new lock has to
//** be a real one: another handle's write lock has to wait.  Another file's lock taken in between gets the released
//** lock's slot, which the old handle used to go on using.
static int ulock(os_fd_t *fd, int mode) { return(OKST(gop_sync_exec(os_lock_user_object(os, fd, mode, 1)))); }
static void rcases()
{
    char p[64], q[64]; os_fd_t *a = NULL, *b = NULL, *c = NULL; int ok;
    snprintf(p, sizeof(p), "/l/c%d_12", flk); snprintf(q, sizeof(q), "/l/c%d_12q", flk); mk(p, OS_OBJECT_FILE_FLAG); mk(q, OS_OBJECT_FILE_FLAG);
    gop_sync_exec(os_open_object(os, cr, p, OS_MODE_READ_IMMEDIATE, "me", &a, 5)); gop_sync_exec(os_open_object(os, cr, p, OS_MODE_READ_IMMEDIATE, "me", &b, 5));
    gop_sync_exec(os_open_object(os, cr, q, OS_MODE_READ_IMMEDIATE, "me", &c, 5));
    check(ulock(a, WR), "12. lock"); check(ulock(a, OS_MODE_UNLOCK), "12. unlock"); check(ulock(c, WR), "12. lock on another file");
    check(ulock(a, WR), "12. lock again after an unlock, with another file locked in between");
    ok = ulock(b, WR); check(!ok, "12. another handle got a write lock after an unlock and relock"); if (ok) ulock(b, OS_MODE_UNLOCK);
    ulock(a, OS_MODE_UNLOCK); ulock(c, OS_MODE_UNLOCK);
    check(ulock(a, RD), "12. read lock"); check(ulock(a, WR), "12. upgrade");
    ok = ulock(b, WR); check(!ok, "12. another handle got a write lock after an upgrade"); if (ok) ulock(b, OS_MODE_UNLOCK);
    ulock(a, OS_MODE_UNLOCK); put(a); put(b); put(c); is_free(p, "12"); is_free(q, "12q");
}
int main(int argc, char **argv)
{
    pthread_t *t, r; long i; int secs; char *mode, p[512]; lio_osfile_priv_t *osf; int nobj, nrp, nl, nlu;

    lio_init(&argc, &argv); lc = lio_gc; os = lc->os; cr = lc->creds; osf = os->priv;
    int n, nt; pthread_t th[200], sh; char pp[64]; mode = argv[1]; secs = atoi(argv[2]); nt = atoi(argv[3]);
    signal(SIGALRM, hung); alarm(secs + 80); setvbuf(stdout, NULL, _IOLBF, 0); mk("/l", OS_OBJECT_DIR_FLAG); for (n=0; n<nfiles; n++) { snprintf(pp, sizeof(pp), "/l/s%d", n); mk(pp, OS_OBJECT_FILE_FLAG); }
    if (strstr(mode, "flock")) flk = 1; if (strstr(mode, "move")) moving = 1;
    if (!strncmp(mode, "case", 4)) { cases(); if (flk) { fcases(); rcases(); } else { acases(); acases2(); } }
    else {
        for (n=0; n<nt; n++) pthread_create(&th[n], NULL, stress, (void *)(long)n);
        if (strstr(mode, "move")) pthread_create(&sh, NULL, shuffle, NULL);
        sleep(secs); stop = 1; for (n=0; n<nt; n++) pthread_join(th[n], NULL); if (strstr(mode, "move")) pthread_join(sh, NULL);
        for (n=0; n<nfiles; n++) { snprintf(pp, sizeof(pp), "/l/s%d", n); is_free(pp, pp); }
    }
    nchk++; if (osf->open_fd_obj->n_keys || osf->open_fd_rp->n_keys || osf->os_lock->fobj_table->n_keys || osf->os_lock_user->fobj_table->n_keys) wrong("leftovers: open=%d %d locks=%d user locks=%d", osf->open_fd_obj->n_keys, osf->open_fd_rp->n_keys, osf->os_lock->fobj_table->n_keys, osf->os_lock_user->fobj_table->n_keys);
    printf("RESULT %s: %s (%d wrong of %d) locked=%d (read=%d write=%d) timeouts=%d queries=%d\n", mode, nwrong ? "FAIL" : "PASS", nwrong, nchk, nok, nread, nwrite, ntimeout, nquery); fflush(stdout); _exit(nwrong ? 1 : 0);
}
