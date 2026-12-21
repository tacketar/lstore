//** The attribute cache (os_timecache) over the local object service in this process, with osl.sh's config.  No server.
//** usage: tc_test -c cfg [case ...]      With no cases it runs all but blockopen, prefix and setlink.
//** tc.sh runs one case with the settings it needs.  The settings come from the environment:
//**   TC_ET=n        entry_timeout (60)                TC_CI=n       cleanup_interval (0, which the cache replaces with 120)
//**   TC_PS=n        path_seq_slots, if set            TC_PS_WANT=n  what config expects path_seq_slots to end up as (1024)
//** The limit_cache rules are in the config file (tc.sh adds them).
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <apr_time.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include <lio/os.h>
#include <tbx/type_malloc.h>
#include <tbx/iniparse.h>
void _tm_free(void *ptr);  //** What LStore returns is from its tracked malloc
#undef tbx_free
#define tbx_free _tm_free
#include "lio.h"
#include "os.h"

#define OKST(e) ((e) == OP_STATE_SUCCESS)
static int nwrong = 0, nchecks = 0, next_inode = 1000;
static lio_creds_t *cr;
static char ci[64], et[64], ps[64];
static char **av_keep;   //** lio_init replaces the argument list, so it can't be freed.  Kept so it isn't counted as a leak

static void check(const char *what, int ok, const char *fmt, const char *s)
{
    nchecks++;
    if (!ok) { nwrong++; printf("WRONG: %s: ", what); printf(fmt, s); printf("\n"); }
}

static int set(const char *p, const char *key, const char *v)
{
    return(OKST(lio_setattr(lio_gc, cr, (char *)p, NULL, (char *)key, (void *)v, strlen(v))));
}

static os_fd_t *op(const char *p);
static void get(const char *p, const char *key, char *b, int n)  //** Through an os handle, which uses the cache for files too
{
    char *v = NULL; int vs = -(n-1);
    os_fd_t *fd = op(p);
    if (!fd) { snprintf(b, n, "(no open)"); return; }
    if (OKST(gop_sync_exec(os_get_attr(lio_gc->os, cr, fd, (char *)key, (void **)&v, &vs))) && v && (vs > 0)) snprintf(b, n, "%.*s", vs, v); else snprintf(b, n, "(none)");
    if (v) tbx_free(v);
    gop_sync_exec(os_close_object(lio_gc->os, fd));
}

static void want(const char *p, const char *key, const char *w, const char *what)  //** w "*" is any value
{
    char b[256];
    get(p, key, b, sizeof(b));
    check(what, (w[0] == '*') ? (strcmp(b, "(none)") != 0) : (strcmp(b, w) == 0), "got %s", b);
}

static void mk(const char *p, int type, int inode)
{
    char ino[32];
    if ((strcmp(p, "/") != 0) && !OKST(gop_sync_exec(os_create_object(lio_gc->os, cr, (char *)p, type, "me")))) printf("can't make %s\n", p);
    if (!inode) return;
    snprintf(ino, sizeof(ino), "%d", next_inode++);
    if (!set(p, "system.inode", ino)) printf("can't set %s's system.inode\n", p);
}

static os_fd_t *op(const char *p)
{
    os_fd_t *fd = NULL;
    if (!OKST(gop_sync_exec(os_open_object(lio_gc->os, cr, (char *)p, OS_MODE_READ_IMMEDIATE, "me", &fd, 5)))) return(NULL);
    return(fd);
}

//** 2: a set of a linked attribute and a plain one in one call
static void t_update()
{
    os_fd_t *fd;
    char *ks[1] = {"user.t"}, *kd[1] = {"user.a"}, *src[1] = {"/G"};
    char *k2[2] = {"user.a", "user.b"}; void *v2[2] = {"new", "b1"}; int vs2[2] = {3, 2};
    char b[64];

    mk("/F", OS_OBJECT_FILE_FLAG, 1); mk("/G", OS_OBJECT_FILE_FLAG, 1);
    set("/F", "user.b", "b0"); set("/G", "user.t", "t0");
    fd = op("/F");
    check("update: link user.a to /G's user.t", fd && OKST(gop_sync_exec(os_symlink_multiple_attrs(lio_gc->os, cr, src, ks, fd, kd, 1))), "%s", "");
    if (fd) gop_sync_exec(os_close_object(lio_gc->os, fd));
    want("/F", "user.a", "t0", "update: F user.a through the link");     //** Caches F's user.a link, user.b and G's user.t
    want("/F", "user.b", "b0", "update: F user.b");
    want("/G", "user.t", "t0", "update: G user.t");                     //** Puts G in the cache, so F's link resolves
    get("/G", "user.b", b, sizeof(b));                                   //** G has no user.b

    //** Change F's user.b on disk behind the cache's back.  A read that still gives b0 came from the cache
    {
        char *bp = tbx_inip_get_string(lio_gc->ifd, "osl", "base_path", ""), p[4096];
        FILE *f;
        snprintf(p, sizeof(p), "%s/file/_^FA^_/_^FA^_F/user.b", bp);
        f = fopen(p, "w"); if (f) { fputs("disk", f); fclose(f); }
        get("/F", "user.b", b, sizeof(b)); printf("update: F user.b is %s before the set (b0 means it's cached)\n", b);
        snprintf(p, sizeof(p), "%s/file/_^FA^_/_^FA^_G/user.t", bp);
        f = fopen(p, "w"); if (f) { fputs("disk", f); fclose(f); }
        get("/G", "user.t", b, sizeof(b)); printf("update: G user.t is %s (t0 means cached)\n", b);
        get("/F", "user.a", b, sizeof(b)); printf("update: F user.a is %s (t0 means cached through the link)\n", b);
        f = fopen(p, "w"); if (f) { fputs("t0", f); fclose(f); }
        tbx_free(bp);
    }

    fd = op("/F");
    check("update: set user.a and user.b at once", fd && OKST(gop_sync_exec(os_set_multiple_attrs(lio_gc->os, cr, fd, k2, v2, vs2, 2))), "%s", "");
    if (fd) gop_sync_exec(os_close_object(lio_gc->os, fd));
    want("/F", "user.b", "b1", "update: F user.b after the set (the cache kept the old value)");
    want("/G", "user.t", "new", "update: G user.t after setting F's linked user.a");
    want("/G", "user.b", "(none)", "update: G user.b mustn't appear");
}

//** 3: a regex set changes what's cached
static void t_regex()
{
    lio_os_regex_table_t *rx;
    char *k[1] = {"user.c"}; void *v[1] = {"c1"}; int vs[1] = {2};

    mk("/R", OS_OBJECT_FILE_FLAG, 1);
    set("/R", "user.c", "c0");
    want("/R", "user.c", "c0", "regex: before");
    rx = lio_os_path_glob2regex("/R");
    check("regex: the regex set works", OKST(gop_sync_exec(os_regex_object_set_multiple_attrs(lio_gc->os, cr, "me", rx, NULL, OS_OBJECT_FILE_FLAG, 0, k, v, vs, 1))), "%s", "");
    lio_os_regex_table_destroy(rx);
    want("/R", "user.c", "c1", "regex: after the regex set (the cache kept the old value)");
}

//** 4: aborting a waiting lock
static void t_lock()
{
    os_fd_t *f1, *f2;
    gop_op_generic_t *g;
    apr_time_t t;
    int st, ast;
    char msg[64];

    mk("/K", OS_OBJECT_FILE_FLAG, 1);
    f1 = op("/K"); f2 = op("/K");
    if (!f1 || !f2) { check("lock: open", 0, "%s", ""); return; }
    check("lock: first lock", OKST(gop_sync_exec(os_lock_user_object(lio_gc->os, f1, OS_MODE_WRITE_BLOCKING, 10))), "%s", "");
    g = os_lock_user_object(lio_gc->os, f2, OS_MODE_WRITE_BLOCKING, 20);
    gop_start_execution(g);
    usleep(500000);
    t = apr_time_now();
    ast = gop_sync_exec(os_abort_lock_user_object(lio_gc->os, g));
    gop_waitall(g); st = gop_get_status(g).op_status;
    t = apr_time_now() - t;
    gop_free(g, OP_DESTROY);
    snprintf(msg, sizeof(msg), "abort=%d lock=%d after %.1fs", ast, st, (double)t/APR_USEC_PER_SEC);
    check("lock: the aborted lock fails quickly", OKST(ast) && !OKST(st) && (t < 3*APR_USEC_PER_SEC), "%s", msg);
    printf("lock: %s\n", msg);
    gop_sync_exec(os_lock_user_object(lio_gc->os, f1, OS_MODE_UNLOCK, 10));
    gop_sync_exec(os_close_object(lio_gc->os, f1));
    gop_sync_exec(os_close_object(lio_gc->os, f2));
}

//** 5: an object without system.inode in an attribute list iterator
static void t_iter()
{
    lio_os_regex_table_t *rx;
    os_object_iter_t *it;
    char *keys[1] = {"user.v"}, *fname;
    void *vals[1] = {NULL};
    int vs[1] = {-100}, plen, ft, nok = 0, nbad = 0;
    char msg[64];

    mk("/L", OS_OBJECT_DIR_FLAG, 1);
    mk("/L/a", OS_OBJECT_FILE_FLAG, 1); set("/L/a", "user.v", "va");
    mk("/L/b", OS_OBJECT_FILE_FLAG, 0); set("/L/b", "user.v", "vb");   //** No system.inode
    rx = lio_os_path_glob2regex("/L/*");
    it = os_create_object_iter_alist(lio_gc->os, cr, rx, NULL, OS_OBJECT_FILE_FLAG, 0, keys, vals, vs, 1);
    while (it && ((ft = os_next_object(lio_gc->os, it, &fname, &plen)) != 0)) {
        if (ft < 0) { nbad++; if (vals[0]) { check("iter: no value goes to the caller for a bad object", 0, "%s", (char *)""); } continue; }
        nok++;
        if (vals[0]) { tbx_free(vals[0]); vals[0] = NULL; }
        vs[0] = -100;
        tbx_free(fname);
        if (nok + nbad > 4) break;
    }
    if (vals[0]) tbx_free(vals[0]);   //** The usual cleanup.  A value freed by the iterator too is a double free
    if (it) os_destroy_object_iter(lio_gc->os, it);
    lio_os_regex_table_destroy(rx);
    snprintf(msg, sizeof(msg), "good=%d bad=%d", nok, nbad);
    printf("iter: %s\n", msg);
}

//** 11: a get of an object without system.inode.  Leak checking shows whether the values are freed
static void t_getleak()
{
    char b[64];
    int i;
    char *k[1] = {"user.v"}; void *v[1]; int vs[1], st = 0;
    mk("/L", OS_OBJECT_DIR_FLAG, 1);
    mk("/L/b", OS_OBJECT_FILE_FLAG, 0); set("/L/b", "user.v", "vb");   //** No system.inode
    for (i=0; i<50; i++) {   //** The immediate get doesn't need an open
        v[0] = NULL; vs[0] = -100;
        st = gop_sync_exec(os_get_multiple_attrs_immediate(lio_gc->os, cr, "/L/b", k, v, vs, 1));
        if (v[0]) tbx_free(v[0]);
    }
    snprintf(b, sizeof(b), "%d", st);
    printf("getleak: the immediate get of /L/b gives status %s\n", b);
}


static void disk_set(const char *obj, const char *key, const char *v)   //** Changes an attribute behind the cache's back
{
    char *bp = tbx_inip_get_string(lio_gc->ifd, "osl", "base_path", ""), p[4096];
    FILE *f;
    snprintf(p, sizeof(p), "%s/file/_^FA^_/_^FA^_%s/%s", bp, obj, key);
    f = fopen(p, "w"); if (f) { fputs(v, f); fclose(f); } else printf("can't write %s\n", p);
    tbx_free(bp);
}

//** renaming an attribute onto a cached name that the old one isn't
static void t_mvattr()
{
    os_fd_t *fd;
    mk("/M", OS_OBJECT_FILE_FLAG, 1);
    set("/M", "user.o", "old"); set("/M", "user.n", "n0");
    want("/M", "user.n", "n0", "mvattr: user.n before");     //** Only user.n is cached
    fd = op("/M");
    check("mvattr: rename user.o to user.n", fd && OKST(gop_sync_exec(os_move_attr(lio_gc->os, cr, fd, "user.o", "user.n"))), "%s", "");
    if (fd) gop_sync_exec(os_close_object(lio_gc->os, fd));
    want("/M", "user.n", "old", "mvattr: user.n after the rename (the cache kept n0)");
}

//** an entry_timeout too big for an int (tc.sh runs it with TC_ET=3000 TC_CI=1)
static void t_longto()
{
    mk("/E", OS_OBJECT_FILE_FLAG, 1);
    set("/E", "user.e", "e0");
    want("/E", "user.e", "e0", "longto: before");
    disk_set("E", "user.e", "disk");
    want("/E", "user.e", "e0", "longto: cached right away");
    sleep(3);   //** The cleanup runs every second
    want("/E", "user.e", "e0", "longto: still cached after 3 cleanups (the expiry overflowed)");
}

//** aborting an open that's done, and freeing an open from the cache
static void t_openabort()
{
    os_fd_t *fd = NULL;
    gop_op_generic_t *g;
    int st;
    char msg[64];

    mk("/O", OS_OBJECT_FILE_FLAG, 1);
    want("/O", "system.inode", "*", "openabort: cache it");
    g = os_open_object(lio_gc->os, cr, "/O", OS_MODE_READ_IMMEDIATE, "me", &fd, 5);   //** From the cache
    gop_waitall(g);
    st = gop_sync_exec(os_abort_open_object(lio_gc->os, g));
    snprintf(msg, sizeof(msg), "abort=%d", st);
    printf("openabort: cached open %s\n", msg);
    gop_free(g, OP_DESTROY);
    if (fd) gop_sync_exec(os_close_object(lio_gc->os, fd));
    fd = NULL;
    g = os_open_object(lio_gc->os, cr, "/O", OS_MODE_READ_BLOCKING, "me", &fd, 5);    //** From the child
    gop_waitall(g);
    st = gop_sync_exec(os_abort_open_object(lio_gc->os, g));
    snprintf(msg, sizeof(msg), "abort=%d", st);
    printf("openabort: child open %s\n", msg);
    gop_free(g, OP_DESTROY);
    if (fd) gop_sync_exec(os_close_object(lio_gc->os, fd));
    check("openabort: survived", 1, "%s", "");
}

//** aborting a regex remove that's done
static void t_rmabort()
{
    lio_os_regex_table_t *rx = lio_os_path_glob2regex("/nothing_here_*");
    gop_op_generic_t *g = os_remove_regex_object(lio_gc->os, cr, rx, NULL, OS_OBJECT_FILE_FLAG, 0);
    int st;
    gop_waitall(g);
    st = gop_sync_exec(os_abort_remove_regex_object(lio_gc->os, g));
    printf("rmabort: abort=%d\n", st);
    gop_free(g, OP_DESTROY);
    lio_os_regex_table_destroy(rx);
    check("rmabort: survived", 1, "%s", "");
}

//** Changes an attribute of dir/name behind the cache's back.  dir is "" for the top
static void disk_set2(const char *dir, const char *name, const char *key, const char *v)
{
    char *bp = tbx_inip_get_string(lio_gc->ifd, "osl", "base_path", ""), p[4096];
    FILE *f;
    snprintf(p, sizeof(p), "%s/file%s/_^FA^_/_^FA^_%s/%s", bp, dir, name, key);
    f = fopen(p, "w"); if (f) { fputs(v, f); fclose(f); } else printf("can't write %s\n", p);
    tbx_free(bp);
}

static int slot_of(const char *name, int n)  //** Same hash as _ostc_path_slot
{
    unsigned long long h = 14695981039346656037ULL;
    for (; *name; name++) { h ^= (unsigned char)(*name); h *= 1099511628211ULL; }
    return(h % n);
}

//** a write to an object while it's listed keeps the listed values out of the cache.  Other objects are still cached.
static void t_racelist()
{
    lio_os_regex_table_t *rx;
    os_object_iter_t *it;
    char *keys[1] = {"user.v"}, *fname;
    void *vals[1] = {NULL};
    int vs[1] = {-100}, plen, ft, n = 0;
    char msg[96];

    printf("racelist: slots wa=%d wb=%d of 1024\n", slot_of("wa", 1024), slot_of("wb", 1024));
    mk("/W", OS_OBJECT_DIR_FLAG, 1);
    mk("/W/wa", OS_OBJECT_FILE_FLAG, 1); set("/W/wa", "user.v", "a0");
    mk("/W/wb", OS_OBJECT_FILE_FLAG, 1); set("/W/wb", "user.v", "b0");
    want("/W", "system.inode", "*", "racelist: cache /W, since a listing only caches objects whose directory is cached");
    rx = lio_os_path_glob2regex("/W/*");
    it = os_create_object_iter_alist(lio_gc->os, cr, rx, NULL, OS_OBJECT_FILE_FLAG, 0, keys, vals, vs, 1);
    set("/W/wa", "user.v", "a1");   //** A write after the iterator noted the change counts, so wa's listed values could be from before it
    while (it && ((ft = os_next_object(lio_gc->os, it, &fname, &plen)) > 0)) {
        n++;
        printf("racelist: listed %s user.v=%.*s\n", fname, (vals[0] && vs[0] > 0) ? vs[0] : 6, vals[0] ? (char *)vals[0] : "(none)");
        if (vals[0]) { tbx_free(vals[0]); vals[0] = NULL; }
        vs[0] = -100;
        tbx_free(fname);
        if (n > 4) break;
    }
    if (it) os_destroy_object_iter(lio_gc->os, it);
    lio_os_regex_table_destroy(rx);
    snprintf(msg, sizeof(msg), "listed %d", n);
    check("racelist: both listed", n == 2, "%s", msg);

    disk_set2("/W", "wa", "user.v", "disk");
    disk_set2("/W", "wb", "user.v", "disk");
    want("/W/wa", "user.v", "disk", "racelist: wa was written during the listing so the listing mustn't cache it");
    want("/W/wb", "user.v", "b0", "racelist: wb wasn't written so the listing caches it (disk means it wasn't)");
}

//** a stat-style open (no cache info and block if it's a file) of an uncached file blocks.  tc.sh runs it with TC_ET=1 TC_CI=1 and no limit_cache rules
static void t_blockopen()
{
    os_fd_t *f1 = NULL, *fd = NULL;
    apr_time_t t;
    int st, mode = OS_MODE_READ_IMMEDIATE|OS_MODE_NO_CACHE_INFO_IF_FILE|OS_MODE_BLOCK_ONLY_IF_FILE;
    char msg[96];

    mk("/BO", OS_OBJECT_FILE_FLAG, 1);
    if (!OKST(gop_sync_exec(os_open_object(lio_gc->os, cr, "/BO", OS_MODE_WRITE_BLOCKING, "me", &f1, 5)))) { check("blockopen: write open", 0, "%s", ""); return; }
    sleep(3);   //** entry_timeout 1 s and a cleanup every second empty the cache
    t = apr_time_now();
    st = gop_sync_exec(os_open_object(lio_gc->os, cr, "/BO", mode, "me", &fd, 2));
    t = apr_time_now() - t;
    snprintf(msg, sizeof(msg), "open=%d after %.1fs", st, (double)t/APR_USEC_PER_SEC);
    printf("blockopen: uncached, write-held: %s\n", msg);
    check("blockopen: the uncached stat open waits for the writer (it opened without blocking)", !OKST(st) && (t >= APR_USEC_PER_SEC), "%s", msg);
    if (fd) { gop_sync_exec(os_close_object(lio_gc->os, fd)); fd = NULL; }
    gop_sync_exec(os_close_object(lio_gc->os, f1));
    st = gop_sync_exec(os_open_object(lio_gc->os, cr, "/BO", mode, "me", &fd, 2));
    check("blockopen: the stat open works with no writer", OKST(st), "%s", "");
    if (fd) gop_sync_exec(os_close_object(lio_gc->os, fd));
}

//** stats of an uncached deep path racing purges.  tc.sh counts "Unable to make progress" in the log
static volatile int prefix_stop = 0;
static void *prefix_purger(void *arg)
{
    lio_os_regex_table_t *rx = lio_os_path_glob2regex("/nothing_here_*");
    char *k[1] = {"user.x"}; void *v[1] = {"x"}; int vs[1] = {1};
    int *n = (int *)arg;
    while (!prefix_stop) {   //** A regex set bumps the change count and purges the cache
        gop_sync_exec(os_regex_object_set_multiple_attrs(lio_gc->os, cr, "me", rx, NULL, OS_OBJECT_FILE_FLAG, 0, k, v, vs, 1));
        (*n)++;
    }
    lio_os_regex_table_destroy(rx);
    return(NULL);
}

static void t_prefix()
{
    pthread_t th;
    apr_time_t end;
    int np = 0, ng = 0, nbad = 0;
    char b[64];

    mk("/P", OS_OBJECT_DIR_FLAG, 1); mk("/P/q", OS_OBJECT_DIR_FLAG, 1); mk("/P/q/r", OS_OBJECT_DIR_FLAG, 1); mk("/P/q/r/s", OS_OBJECT_DIR_FLAG, 1);
    mk("/P/q/r/s/f", OS_OBJECT_FILE_FLAG, 1); set("/P/q/r/s/f", "user.v", "pv");
    pthread_create(&th, NULL, prefix_purger, &np);
    end = apr_time_now() + 5*APR_USEC_PER_SEC;
    while (apr_time_now() < end) {
        get("/P/q/r/s/f", "user.v", b, sizeof(b));
        ng++;
        if (strcmp(b, "pv") != 0) nbad++;
    }
    prefix_stop = 1;
    pthread_join(th, NULL);
    snprintf(b, sizeof(b), "%d", nbad);
    printf("prefix: %d stats, %d purges\n", ng, np);
    check("prefix: every stat got the value", nbad == 0, "%s wrong", b);
}

//** two attribute links that point at each other, the 2nd made by "another client" (on disk behind the cache).
//** Reading one mustn't recurse forever
static void t_alcycle()
{
    os_fd_t *fd;
    char *ka[1] = {"user.x"}, *sa[1] = {"/CB"};
    char *k2[2] = {"user.x", "user.y"}; void *v2[2] = {NULL, NULL}; int vs2[2] = {-100, -100};
    char b[64], pa[4096], pb[4096], lk[4096], nl[4096];
    char *bp = tbx_inip_get_string(lio_gc->ifd, "osl", "base_path", "");
    ssize_t n;
    int ok;

    mk("/CA", OS_OBJECT_FILE_FLAG, 1); mk("/CB", OS_OBJECT_FILE_FLAG, 1);
    set("/CB", "user.x", "v");
    want("/CB", "user.x", "v", "alcycle: CB user.x plain and cached");
    fd = op("/CA"); ok = fd && OKST(gop_sync_exec(os_symlink_multiple_attrs(lio_gc->os, cr, sa, ka, fd, ka, 1))); if (fd) gop_sync_exec(os_close_object(lio_gc->os, fd));
    check("alcycle: link CA user.x to CB user.x", ok, "%s", "");
    want("/CA", "user.x", "v", "alcycle: CA user.x through the link, cached");

    //** Another client makes CB's user.x a link to CA's: the same kind of on-disk link, the other way round
    snprintf(pa, sizeof(pa), "%s/file/_^FA^_/_^FA^_CA/user.x", bp);
    snprintf(pb, sizeof(pb), "%s/file/_^FA^_/_^FA^_CB/user.x", bp);
    n = readlink(pa, lk, sizeof(lk)-1); lk[(n > 0) ? n : 0] = 0;
    printf("alcycle: CA's on-disk link is %s\n", lk);
    { char *c = strstr(lk, "CB"); if (c) { snprintf(nl, sizeof(nl), "%.*sCA%s", (int)(c-lk), lk, c+2); } else nl[0] = 0; }
    unlink(pb); ok = (nl[0] && (symlink(nl, pb) == 0));
    check("alcycle: make CB's on-disk link", ok, "%s", nl);
    tbx_free(bp);

    //** Refetch CB's user.x along with an uncached key, so it comes from the child with its new link
    fd = op("/CB");
    if (fd) { gop_sync_exec(os_get_multiple_attrs(lio_gc->os, cr, fd, k2, v2, vs2, 2)); gop_sync_exec(os_close_object(lio_gc->os, fd)); }
    printf("alcycle: CB refetch user.x v_size=%d\n", vs2[0]);
    if (v2[0]) tbx_free(v2[0]);
    if (v2[1]) tbx_free(v2[1]);
    get("/CA", "user.x", b, sizeof(b)); printf("alcycle: CA user.x=%s\n", b);
    get("/CB", "user.x", b, sizeof(b)); printf("alcycle: CB user.x=%s\n", b);
    check("alcycle: survived", 1, "%s", "");
}

//** copying onto a key that's an attribute link writes the link's target, which mustn't stay cached with its old value
static void t_cplink()
{
    os_fd_t *fs, *fd;
    char *kl[1] = {"user.k"}, *st[1] = {"/CT"}, *ks[1] = {"user.s"};
    int ok;

    mk("/CT", OS_OBJECT_FILE_FLAG, 1); mk("/CL", OS_OBJECT_FILE_FLAG, 1); mk("/CS", OS_OBJECT_FILE_FLAG, 1);
    set("/CT", "user.k", "t0"); set("/CS", "user.s", "new");
    want("/CT", "user.k", "t0", "cplink: CT user.k cached");
    fd = op("/CL"); ok = fd && OKST(gop_sync_exec(os_symlink_multiple_attrs(lio_gc->os, cr, st, kl, fd, kl, 1))); if (fd) gop_sync_exec(os_close_object(lio_gc->os, fd));
    check("cplink: link CL user.k to CT user.k", ok, "%s", "");
    want("/CL", "user.k", "t0", "cplink: CL user.k through the link, cached");
    fs = op("/CS"); fd = op("/CL");
    ok = fs && fd && OKST(gop_sync_exec(os_copy_multiple_attrs(lio_gc->os, cr, fs, ks, fd, kl, 1)));
    if (fs) gop_sync_exec(os_close_object(lio_gc->os, fs));
    if (fd) gop_sync_exec(os_close_object(lio_gc->os, fd));
    check("cplink: copy CS user.s onto CL user.k", ok, "%s", "");
    want("/CT", "user.k", "new", "cplink: CT user.k after a copy through CL's link (the cache kept t0)");   //** Before CL, whose refetch would refresh CT
    want("/CL", "user.k", "new", "cplink: CL user.k after the copy");
}

//** a set through an attribute link this client hasn't cached.  Shows whether the target's cached value goes stale
static void t_setlink()
{
    os_fd_t *fd;
    char *kl[1] = {"user.k"}, *st[1] = {"/ST"};
    int ok;

    mk("/ST", OS_OBJECT_FILE_FLAG, 1); mk("/SL", OS_OBJECT_FILE_FLAG, 1);
    set("/ST", "user.k", "t0");
    want("/ST", "user.k", "t0", "setlink: ST user.k cached");
    fd = op("/SL"); ok = fd && OKST(gop_sync_exec(os_symlink_multiple_attrs(lio_gc->os, cr, st, kl, fd, kl, 1))); if (fd) gop_sync_exec(os_close_object(lio_gc->os, fd));
    check("setlink: link SL user.k to ST user.k", ok, "%s", "");
    set("/SL", "user.k", "s1");   //** SL's link isn't cached
    want("/ST", "user.k", "s1", "setlink: ST user.k after a set through SL's uncached link");
}

//** a multi-key set where one key fails.  The server still sets the others, so they mustn't stay cached with old values
static void t_partial()
{
    os_fd_t *fd;
    char *k[2] = {"user.p", "os.type"}; void *v[2] = {"p1", "999"}; int vs[2] = {2, 3};
    int st;
    char msg[32];

    mk("/PS", OS_OBJECT_FILE_FLAG, 1);
    set("/PS", "user.p", "p0");
    want("/PS", "user.p", "p0", "partial: user.p cached");
    fd = op("/PS");
    st = fd ? gop_sync_exec(os_set_multiple_attrs(lio_gc->os, cr, fd, k, v, vs, 2)) : -1;
    if (fd) gop_sync_exec(os_close_object(lio_gc->os, fd));
    snprintf(msg, sizeof(msg), "%d", st);
    printf("partial: set of user.p and os.type gives %s\n", msg);
    want("/PS", "user.p", "p1", "partial: user.p after a set that also had a failing key (the cache kept p0)");
}

//** a limit_cache timeout over 2^31 us (3g = 3000 s).  tc.sh runs it with TC_CI=1 and its own limit_cache rules
static void t_lcbig()
{
    mk("/LB", OS_OBJECT_FILE_FLAG, 1);
    set("/LB", "user.lbig", "b0");
    want("/LB", "user.lbig", "b0", "lcbig: before");
    disk_set("LB", "user.lbig", "disk");
    sleep(3);   //** The cleanup runs every second
    want("/LB", "user.lbig", "b0", "lcbig: still cached after 3 cleanups (the 3g timeout wrapped negative)");
}

//** 8, 9: the running config
static void t_config()
{
    char *buf = NULL, *a, *z, *c;
    size_t n = 0;
    FILE *fd = open_memstream(&buf, &n);
    os_print_running_config(lio_gc->os, fd, 1);
    fclose(fd);
    a = strstr(buf, "limit_cache = 0:");
    z = strstr(buf, "limit_cache = 30:");
    check("config: limit_cache in the file's order", a && z && (a < z), "%s", "");
    c = strstr(buf, "cleanup_interval = ");
    check("config: cleanup_interval=0 is replaced", c && (strncmp(c, "cleanup_interval = 120 ", 23) == 0), "%.30s", c ? c : "(missing)");
    {   //** path_seq_slots, 1024 by default or when TC_PS is less than 1
        char w[64];
        snprintf(w, sizeof(w), "path_seq_slots = %s ", getenv("TC_PS_WANT") ? getenv("TC_PS_WANT") : "1024");
        c = strstr(buf, "path_seq_slots = ");
        check("config: path_seq_slots", c && (strncmp(c, w, strlen(w)) == 0), "%.30s", c ? c : "(missing)");
    }
    free(buf);
}

int main(int argc, char **argv)
{
    char *tch[] = { "--ini-hint-replace", "lio/os=os_timecache", "--ini-hint-add", "os_timecache/type=os_timecache",
                    "--ini-hint-add", "os_timecache/os_child=osl", "--ini-hint-add", et,
                    "--ini-hint-add", ci, "--ini-hint-add", ps };   //** limit_cache lines are in the config file
    char **av;
    int i, ac, nt = sizeof(tch)/sizeof(char *), all;

    if (getenv("TC_PS")) snprintf(ps, sizeof(ps), "os_timecache/path_seq_slots=%s", getenv("TC_PS")); else nt -= 2;

    snprintf(et, sizeof(et), "os_timecache/entry_timeout=%s", getenv("TC_ET") ? getenv("TC_ET") : "60");
    snprintf(ci, sizeof(ci), "os_timecache/cleanup_interval=%s", getenv("TC_CI") ? getenv("TC_CI") : "0");
    av = malloc(sizeof(char *) * (argc + nt + 1)); ac = 0; av[ac++] = argv[0];
    for (i=0; i<nt; i++) av[ac++] = tch[i];
    for (i=1; i<argc; i++) av[ac++] = argv[i];
    av[ac] = NULL;
    av_keep = av;
    lio_init(&ac, &av);
    setvbuf(stdout, NULL, _IOLBF, 0);
    cr = lio_gc->creds;
    printf("object service %s\n", lio_gc->os->type);
    mk("/", 0, 1);

    all = (ac < 2);
#define RUN(name, fn) do { int k, r = all; for (k=1; k<ac; k++) if (strcmp(av[k], name) == 0) r = 1; if (r) fn(); } while (0)
    RUN("config", t_config);
    RUN("update", t_update);
    RUN("regex", t_regex);
    RUN("lock", t_lock);
    RUN("iter", t_iter);
    RUN("getleak", t_getleak);
    RUN("mvattr", t_mvattr);
    RUN("longto", t_longto);
    RUN("openabort", t_openabort);
    RUN("rmabort", t_rmabort);
    RUN("racelist", t_racelist);
    RUN("alcycle", t_alcycle);
    RUN("cplink", t_cplink);
    RUN("partial", t_partial);
    RUN("lcbig", t_lcbig);
    all = 0;   //** These need their own settings, so only when named
    RUN("blockopen", t_blockopen);
    RUN("prefix", t_prefix);
    RUN("setlink", t_setlink);   //** Shows the known limitation in ostc_cache_update_attrs' header, so it fails

    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchecks);
    lio_shutdown();

    return(nwrong ? 1 : 0);
}
