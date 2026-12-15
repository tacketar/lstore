//******************************************************************************
// inode_race - Races between an inode DB merge and the server's own updates, made deterministic.  It merges changelog
//    entries with os_inode_process_entry() and the LIO walker, the same code the server's merge thread and
//    lio_inode_mgmt --merge run, into a DB of its own.  A hook in walk_info renames something at the racy moment, the
//    way a client would, and makes the DB update the server makes for a rename (os_inode_put()).  The server makes that
//    update after the rename, so it can land before the merge writes or after, and the cases run both ways.
//
//    1  A directory above c is renamed while the merge checks c's DB path.  It removed the directory's entry, the
//       server's new one if it was there by then, and the entries below it too, which were still right
//    2  c's parent directory is renamed while the merge walks up c's path.  It stored c with parent 0, so c looked
//       like it was in the root, and an entry for inode 0
//    3  c is renamed after the merge read it, and the merge then stored c's old name over the server's new one
//
//    Each case also checks the rename happened when it should, or the race wasn't tested.
//
//    The next ones race two updates directly.  rocksdb_get() is replaced so another thread makes an update right
//    after a DB read, the way another server thread can.  It gets 1s to finish, so if the reader holds the lock
//    the update lands after it instead.
//
//    4  A LUT miss reads the DB, then refills the LUT.  A rename's update, or a remove's, landing in between was
//       undone in the LUT by the refill's older copy
//    5  An exec-modify's ftype update reads the record and writes it back with the new ftype.  A rename's update
//       landing in between was undone, putting back the old name
//    6  A merge checks c while every lookup under a fails, as on a timeout.  A failed lookup was taken to mean the
//       object was gone, so the merge removed a's entry.  The lookups are failed in this process, not the server
//    7  Not a race: a merge entry for a directory that's been removed.  The lookup of the missing directory set the
//       entry's ftype to 0, so the merge skipped the dir DB and left the directory there
//
//    The last ones aren't races either.
//
//    8  A merge entry for c when b has no system.inode.  The server returns OS_INODE_MISSING for it, which the merge
//       stored as b's inode.  Then the server took that record as the current one for every new object, and gave
//       the objects set with just an inode its parent.  Also checks a record older code stored is ignored
//    9  The LUT with its dentry table, as FUSE uses it.  Another client moves x to another directory, keeping its name.
//       Looking x up there added the new name as a hardlink's, and kept the old parent and name
//    10 A merge entry for c's old path while the DB reads of a fail, as on an I/O error.  A failed read was taken
//       as missing, so the merge removed c's entry.  The reads are failed in this process
//    11 A merge entry for c when a's DB parent is b, a loop.  The lookup returned success with 32k entries, which can
//       overrun the server's buffer for os.inode.lookup.binary.  The merge has to repair the loop
//    12 The LUT's oldest epoch after its oldest records are removed.  It only moved when a record of the current
//       epoch was removed, so it stayed on emptied epochs, and when it did move it could go past the current one
//    13 Records and names that don't fit.  A record read back is checked against its length, so one too short for
//       its header or its name is ignored instead of read past.  A lookup with no dentry wanted.  An ftype changed
//       from a directory leaves the dir DB.  A LUT name lookup, and a merge entry, too long for their buffers
//    14 Deletes that fail, as on an I/O error.  They were reported as done, so the merge said it removed an entry
//       that was still there.  The deletes are failed in this process
//
//    usage: inode_race LIO_COMMON_OPTIONS lio_dir db_dir
//******************************************************************************

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <errno.h>
#include <dlfcn.h>
#include <pthread.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include <lio/os.h>
#include <tbx/type_malloc.h>
#include <tbx/string_token.h>
#include "os.h"
#include "inode.h"
#include "inode_lut.h"

//** liblio allocates with the toolbox's tracking malloc, so values it returns have to go back to its free
void _tm_free(void *ptr);
#undef tbx_free
#define tbx_free _tm_free

static walk_object_info_t orig_info;
static char hook_path[OS_PATH_MAX];       //** Path whose walk_info triggers the rename
static char hook_src[OS_PATH_MAX], hook_dst[OS_PATH_MAX];
static os_inode_ctx_t *hook_ctx;
static ex_id_t hook_ino, hook_parent;
static int hook_ftype, hook_defer, hook_pending, hook_fired, hook_mv_ok;
static int n = 0, nbad = 0;

static ex_id_t a_inode[OS_PATH_MAX];
static int a_ft[OS_PATH_MAX];
static char *a_de[OS_PATH_MAX];

static void chk(int ok, const char *fmt, ...)
{
    va_list ap;

    n++;
    if (ok) return;
    nbad++;
    printf("  WRONG  ");
    va_start(ap, fmt); vprintf(fmt, ap); va_end(ap);
    printf("\n");
}

//** The server's DB update for the rename
static void live_put(void)
{
    char *dir, *base;

    lio_os_path_split(hook_dst, &dir, &base);
    printf("    live: DB put inode=" XIDT " parent=" XIDT " de=%s%s\n", hook_ino, hook_parent, base, (hook_defer) ? ", after the merge wrote" : "");
    os_inode_put(hook_ctx, hook_ino, hook_parent, hook_ftype, strlen(base), base);
    tbx_free(dir); tbx_free(base);
    hook_pending = 0;
}

//** The client's rename, and the server's DB update for it now or after the merge
static void live_rename(void)
{
    gop_op_status_t status;

    status = gop_sync_exec_status(lio_move_object_gop(lio_gc, lio_gc->creds, hook_src, hook_dst));
    hook_mv_ok = (status.op_status == OP_STATE_SUCCESS);
    printf("    live: mv %s -> %s (%s)\n", hook_src, hook_dst, (hook_mv_ok) ? "ok" : "FAILED");
    hook_fired = 1;
    hook_pending = 1;
    if (hook_defer == 0) live_put();
}

static int hook_info(void *arg, char *fname, ex_id_t *inode, int *ftype)
{
    if ((hook_path[0] != '\0') && (strcmp(fname, hook_path) == 0)) {
        hook_path[0] = '\0';
        live_rename();
    }
    return(orig_info(arg, fname, inode, ftype));
}

//** Arms the rename of src to dst for when the merge looks at trigger
static void arm(const char *trigger, const char *src, const char *dst, ex_id_t ino, ex_id_t parent, int ftype, int defer)
{
    snprintf(hook_path, sizeof(hook_path), "%s", trigger);
    snprintf(hook_src, sizeof(hook_src), "%s", src);
    snprintf(hook_dst, sizeof(hook_dst), "%s", dst);
    hook_ino = ino; hook_parent = parent; hook_ftype = ftype; hook_defer = defer;
    hook_fired = hook_mv_ok = 0;
}

static ex_id_t ino_of(const char *path)
{
    ex_id_t ino = 0;
    int ft = 0;

    if (orig_info(NULL, (char *)path, &ino, &ft) != 0) ino = 0;
    return(ino);
}

//** What the DB resolves the inode to
static char *path_of(os_inode_ctx_t *ctx, ex_id_t ino, char *buf)
{
    int nd = 0, i;

    if (os_inode_lookup_path(ctx, ino, a_inode, a_ft, a_de, &nd) != 0) { strcpy(buf, "(no entry)"); return(buf); }
    os_inode_lookup2path(buf, nd, a_inode, a_de);
    for (i=0; i<nd; i++) if (a_de[i]) tbx_free(a_de[i]);
    return(buf);
}

static void chk_path(const char *what, os_inode_ctx_t *ctx, ex_id_t ino, const char *want)
{
    char buf[OS_PATH_MAX];

    path_of(ctx, ino, buf);
    chk(strcmp(buf, want) == 0, "%s: the DB gives \"%s\", and it's at %s", what, buf, want);
}

static int mk(const char *path, int type)
{
    gop_op_status_t status;

    status = gop_sync_exec_status(lio_create_gop(lio_gc, lio_gc->creds, (char *)path, type, NULL, "inode_race", NULL, NULL, NULL, 0));
    chk(status.op_status == OP_STATE_SUCCESS, "can't make %s", path);
    return((status.op_status == OP_STATE_SUCCESS) ? 0 : 1);
}

//** Makes t/a/b/c and returns their inodes
static int tree(const char *t, ex_id_t *a, ex_id_t *b, ex_id_t *c)
{
    char p[OS_PATH_MAX];
    int err;

    err = mk(t, OS_OBJECT_DIR_FLAG);
    snprintf(p, sizeof(p), "%s/a", t); err += mk(p, OS_OBJECT_DIR_FLAG); *a = ino_of(p);
    snprintf(p, sizeof(p), "%s/a/b", t); err += mk(p, OS_OBJECT_DIR_FLAG); *b = ino_of(p);
    snprintf(p, sizeof(p), "%s/a/b/c", t); err += mk(p, OS_OBJECT_FILE_FLAG); *c = ino_of(p);
    return(err);
}

//** Merges one changelog entry, then makes the server's DB update if it's held back till after
static void entry(os_inode_ctx_t *ctx, ex_id_t ino, int ftype, const char *path)
{
    char e[OS_PATH_MAX + 128];

    snprintf(e, sizeof(e), "MISSING-INODE " XIDT " %d %s\n", ino, ftype, path);
    os_inode_process_entry(ctx, NULL, e, stdout);
    if (hook_pending) live_put();
}

//** Checks the rename happened during the merge
static void fired(const char *what)
{
    chk(hook_fired && hook_mv_ok, "%s: the rename %s, so the race wasn't tested", what, (hook_fired) ? "failed" : "never happened during the merge");
    hook_path[0] = '\0';
}

static os_inode_ctx_t *db(const char *top, const char *name)
{
    char p[OS_PATH_MAX];
    os_inode_ctx_t *ctx;

    snprintf(p, sizeof(p), "%s/%s", top, name);
    ctx = os_inode_open_ctx(p, OS_INODE_OPEN_CREATE_IF_NEEDED|OS_INODE_OPEN_READ_WRITE, 1);
    chk(ctx != NULL, "can't make the inode DB %s", p);
    hook_ctx = ctx;
    return(ctx);
}

static const char *when[2] = { "the server's DB update lands before the merge writes", "the server's DB update lands after the merge writes" };

static void case1(const char *D, const char *dbtop, int defer)
{
    char t[OS_PATH_MAX], p[OS_PATH_MAX], q[OS_PATH_MAX], r[OS_PATH_MAX], what[64];
    os_inode_ctx_t *ctx;
    ex_id_t a, b, c;

    snprintf(what, sizeof(what), "1%c", 'a'+defer);
    printf("== %s. merge checks c's DB path while a client renames a directory above it.  %s\n", what, when[defer]);
    snprintf(t, sizeof(t), "%s/t%s", D, what);
    if (tree(t, &a, &b, &c) != 0) return;
    if ((ctx = db(dbtop, what)) == NULL) return;
    snprintf(p, sizeof(p), "%s/a/b/c", t);
    entry(ctx, c, OS_OBJECT_FILE_FLAG, p);   //** Load c's chain
    chk_path("1: c before the race", ctx, c, p);

    snprintf(q, sizeof(q), "%s/a", t); snprintf(r, sizeof(r), "%s/a2", t);
    arm(p, q, r, a, ino_of(t), OS_OBJECT_DIR_FLAG, defer);   //** Rename a when the merge checks c's DB path
    snprintf(q, sizeof(q), "%s/gone", t);
    entry(ctx, c, OS_OBJECT_FILE_FLAG, q);   //** An entry with c's old path, as under load
    fired(what);
    snprintf(q, sizeof(q), "%s/a2", t); chk_path(what, ctx, a, q);
    snprintf(q, sizeof(q), "%s/a2/b", t); chk_path(what, ctx, b, q);
    snprintf(q, sizeof(q), "%s/a2/b/c", t); chk_path(what, ctx, c, q);
    os_inode_close_ctx(ctx);
}

static void case2(const char *D, const char *dbtop, int defer)
{
    char t[OS_PATH_MAX], p[OS_PATH_MAX], q[OS_PATH_MAX], r[OS_PATH_MAX], buf[OS_PATH_MAX], what[64];
    os_inode_ctx_t *ctx;
    ex_id_t a, b, c, x;
    int ft, len;
    char *de;

    snprintf(what, sizeof(what), "2%c", 'a'+defer);
    printf("== %s. merge adds c's chain while a client renames its parent directory.  %s\n", what, when[defer]);
    snprintf(t, sizeof(t), "%s/t%s", D, what);
    if (tree(t, &a, &b, &c) != 0) return;
    if ((ctx = db(dbtop, what)) == NULL) return;
    snprintf(q, sizeof(q), "%s/a/b", t); snprintf(r, sizeof(r), "%s/a/b2", t);
    arm(q, q, r, b, a, OS_OBJECT_DIR_FLAG, defer);   //** Rename b when the walk up c's path reaches it
    snprintf(p, sizeof(p), "%s/a/b/c", t);
    entry(ctx, c, OS_OBJECT_FILE_FLAG, p);
    fired(what);

    //** The path the merge was given is gone, so no entry for c is right.  The next merge adds it.  A wrong one isn't
    path_of(ctx, c, buf);
    snprintf(q, sizeof(q), "%s/a/b2/c", t);
    chk((strcmp(buf, "(no entry)") == 0) || (strcmp(buf, q) == 0), "%s: the DB gives \"%s\" for c, and it's at %s", what, buf, q);
    de = NULL;
    x = 0; ft = 0;
    if (os_inode_get(ctx, 0, &x, &ft, &len, &de) == 0) {
        chk(0, "%s: the DB has an entry for inode 0: parent=" XIDT " de=%s ftype=%d", what, x, (de) ? de : "", ft);
    } else {
        chk(1, "");
    }
    if (de) tbx_free(de);
    os_inode_close_ctx(ctx);
}

static void case3(const char *D, const char *dbtop, int defer)
{
    char t[OS_PATH_MAX], p[OS_PATH_MAX], q[OS_PATH_MAX], r[OS_PATH_MAX], what[64];
    os_inode_ctx_t *ctx;
    ex_id_t a, b, c;

    snprintf(what, sizeof(what), "3%c", 'a'+defer);
    printf("== %s. merge adds c's chain while a client renames c.  %s\n", what, when[defer]);
    snprintf(t, sizeof(t), "%s/t%s", D, what);
    if (tree(t, &a, &b, &c) != 0) return;
    if ((ctx = db(dbtop, what)) == NULL) return;
    snprintf(p, sizeof(p), "%s/a/b/c", t);
    snprintf(q, sizeof(q), "%s/a/b", t); snprintf(r, sizeof(r), "%s/a/b/c2", t);
    arm(q, p, r, c, b, OS_OBJECT_FILE_FLAG, defer);   //** The walk reaches b after it read c
    entry(ctx, c, OS_OBJECT_FILE_FLAG, p);
    fired(what);
    chk_path(what, ctx, c, r);
    os_inode_close_ctx(ctx);
}

//** For 4 and 5: replaces rocksdb_get() so another thread makes an update right after the DB read of race_ino.
//** For 10: it also fails the reads of rfail_ino, as on an I/O error
typedef char *(*rget_fn_t)(rocksdb_t *db, const rocksdb_readoptions_t *o, const char *key, size_t klen, size_t *vlen, char **err);
static ex_id_t rfail_ino = 0;
static int rfail_count = 0;
static ex_id_t race_ino;
static int race_what = 0;          //** 0 = off, 1 = rename it to "new", 2 = remove it
static int race_fired, race_waited;
static os_inode_ctx_t *race_ctx;
static os_inode_lut_t *race_lut;
static pthread_t race_tid;
static pthread_mutex_t race_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t race_cond = PTHREAD_COND_INITIALIZER;
static int race_done;

static void *race_thread(void *arg)
{
    if (race_what == 1) {
        os_inode_put_with_lut(race_ctx, race_lut, race_ino, 1, OS_OBJECT_FILE_FLAG, 3, "new");
    } else {
        os_inode_del_with_lut(race_ctx, race_lut, race_ino, OS_OBJECT_FILE_FLAG);
    }
    pthread_mutex_lock(&race_lock);
    race_done = 1;
    pthread_cond_signal(&race_cond);
    pthread_mutex_unlock(&race_lock);
    return(NULL);
}

char *rocksdb_get(rocksdb_t *db, const rocksdb_readoptions_t *o, const char *key, size_t klen, size_t *vlen, char **err)
{
    static rget_fn_t real = NULL;
    struct timespec ts;
    char *v;

    if (real == NULL) real = (rget_fn_t)dlsym(RTLD_NEXT, "rocksdb_get");
    v = real(db, o, key, klen, vlen, err);
    if ((rfail_ino != 0) && (klen == sizeof(ex_id_t)) && (*(ex_id_t *)key == rfail_ino)) {
        rfail_count++;
        if (v) free(v);
        *vlen = 0;
        *err = strdup("inode_race: injected read error");  //** RocksDB's error strings are malloc()ed and the caller free()s them
        return(NULL);
    }
    if ((race_what == 0) || (race_fired) || (klen != sizeof(ex_id_t)) || (*(ex_id_t *)key != race_ino)) return(v);

    race_fired = 1;
    race_done = 0;
    pthread_create(&race_tid, NULL, race_thread, NULL);
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += 1;
    pthread_mutex_lock(&race_lock);
    while (race_done == 0) {
        if (pthread_cond_timedwait(&race_cond, &race_lock, &ts) != 0) break;
    }
    race_waited = (race_done) ? 0 : 1;
    pthread_mutex_unlock(&race_lock);
    printf("    another thread: %s " XIDT " %s\n", (race_what == 1) ? "renamed" : "removed", race_ino,
        (race_waited) ? "after the read finished, since the reader holds the lock" : "right after the DB read");
    return(v);
}

//** Runs the other thread's update when the DB read of the inode happens.  Then call race_end()
static void race_arm(os_inode_ctx_t *ctx, os_inode_lut_t *ilut, ex_id_t ino, int what)
{
    race_ctx = ctx; race_lut = ilut; race_ino = ino;
    race_fired = race_waited = 0;
    race_what = what;
}

static void race_end(const char *what)
{
    race_what = 0;
    if (race_fired) pthread_join(race_tid, NULL);
    chk(race_fired, "%s: the DB read never happened, so the race wasn't tested", what);
}

//** Checks the DB and LUT both have want, "(none)" if it shouldn't be there
static void race_chk(const char *what, os_inode_ctx_t *ctx, os_inode_lut_t *ilut, ex_id_t ino, const char *want)
{
    ex_id_t p;
    int ft, len;
    char *de = NULL, *dl = NULL;

    if (os_inode_get(ctx, ino, &p, &ft, &len, &de) != 0) de = NULL;
    chk(strcmp((de) ? de : "(none)", want) == 0, "%s: the DB has \"%s\", and it should be \"%s\"", what, (de) ? de : "(none)", want);
    if (ilut) {
        if (os_inode_lut_get(ilut, 1, ino, &p, &ft, &len, &dl) != 0) dl = NULL;
        chk(strcmp((dl) ? dl : "(none)", want) == 0, "%s: the LUT has \"%s\", and it should be \"%s\"", what, (dl) ? dl : "(none)", want);
    }
    if (de) tbx_free(de);
    if (dl) tbx_free(dl);
}

static void case4(const char *dbtop, int what)
{
    char name[64];
    os_inode_ctx_t *ctx;
    os_inode_lut_t *ilut;
    ex_id_t ino = 4242, p;
    int ft, len;
    char *de;

    snprintf(name, sizeof(name), "4%c", 'a'+what-1);
    printf("== %s. a LUT miss is refilled from the DB while another thread %s it\n", name, (what == 1) ? "renames" : "removes");
    if ((ctx = db(dbtop, name)) == NULL) return;
    ilut = os_inode_lut_create(1000, 0.5, 100, 100, 0);
    os_inode_put(ctx, ino, 1, OS_OBJECT_FILE_FLAG, 3, "old");   //** In the DB but not the LUT
    race_arm(ctx, ilut, ino, what);
    de = NULL;
    if (os_inode_get_with_lut(ctx, ilut, ino, &p, &ft, &len, &de) == 0) {
        chk(strcmp(de, "old") == 0, "%s: the lookup returned \"%s\" and it should be what it read, \"old\"", name, de);
        tbx_free(de);
    } else {
        chk(0, "%s: the lookup failed", name);
    }
    race_end(name);
    race_chk(name, ctx, ilut, ino, (what == 1) ? "new" : "(none)");
    os_inode_lut_destroy(ilut);
    os_inode_close_ctx(ctx);
}

static void case5(const char *dbtop)
{
    os_inode_ctx_t *ctx;
    os_inode_lut_t *ilut;
    ex_id_t ino = 4343;

    printf("== 5. an exec-modify updates the ftype while another thread renames it\n");
    if ((ctx = db(dbtop, "5")) == NULL) return;
    ilut = os_inode_lut_create(1000, 0.5, 100, 100, 0);
    os_inode_put(ctx, ino, 1, OS_OBJECT_FILE_FLAG, 3, "old");   //** In the DB only, so a read through the LUT goes to the DB too
    race_arm(ctx, ilut, ino, 1);
    chk(os_inode_set_ftype(ctx, ilut, ino, OS_OBJECT_FILE_FLAG|OS_OBJECT_EXEC_FLAG) == 0, "5: the ftype update failed");
    race_end("5");
    race_chk("5", ctx, ilut, ino, "new");
    os_inode_lut_destroy(ilut);
    os_inode_close_ctx(ctx);
}

//** For 6: fails this process's attribute lookups under fail_prefix the way a timeout would
static lio_os_get_multiple_attrs_immediate_fn_t real_gma;
static char fail_prefix[OS_PATH_MAX];
static int fail_count;

static gop_op_generic_t *fail_gma(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, char **key, void **val, int *v_size, int n)
{
    int len = strlen(fail_prefix);
    gop_op_status_t status;

    if ((len > 0) && (strncmp(path, fail_prefix, len) == 0) && ((path[len] == '/') || (path[len] == '\0'))) {
        fail_count++;
        status.op_status = OP_STATE_FAILURE;
        status.error_code = ETIMEDOUT;
        return(gop_dummy(status));
    }
    return(real_gma(os, creds, path, key, val, v_size, n));
}

static void case6(const char *D, const char *dbtop)
{
    char t[OS_PATH_MAX], p[OS_PATH_MAX], q[OS_PATH_MAX];
    os_inode_ctx_t *ctx;
    ex_id_t a, b, c;

    printf("== 6. merge checks c while every lookup under a fails, as on a timeout\n");
    snprintf(t, sizeof(t), "%s/t6", D);
    if (tree(t, &a, &b, &c) != 0) return;
    if ((ctx = db(dbtop, "6")) == NULL) return;
    snprintf(p, sizeof(p), "%s/a/b/c", t);
    entry(ctx, c, OS_OBJECT_FILE_FLAG, p);   //** Load c's chain
    chk_path("6: c before the lookups fail", ctx, c, p);

    snprintf(fail_prefix, sizeof(fail_prefix), "%s/a", t);
    fail_count = 0;
    real_gma = lio_gc->os->get_multiple_attrs_immediate;
    lio_gc->os->get_multiple_attrs_immediate = fail_gma;
    entry(ctx, c, OS_OBJECT_FILE_FLAG, p);
    lio_gc->os->get_multiple_attrs_immediate = real_gma;
    fail_prefix[0] = '\0';
    chk(fail_count > 0, "6: no lookup failed, so it wasn't tested");

    snprintf(q, sizeof(q), "%s/a", t); chk_path("6", ctx, a, q);
    snprintf(q, sizeof(q), "%s/a/b", t); chk_path("6", ctx, b, q);
    chk_path("6", ctx, c, p);
    os_inode_close_ctx(ctx);
}

static int rm(const char *path, int type)
{
    gop_op_status_t status;

    status = gop_sync_exec_status(lio_remove_gop(lio_gc, lio_gc->creds, (char *)path, NULL, type));
    chk(status.op_status == OP_STATE_SUCCESS, "can't remove %s", path);
    return((status.op_status == OP_STATE_SUCCESS) ? 0 : 1);
}

//** Checks if the inode is in the DB
static void chk_in(const char *what, os_inode_db_t *db, const char *dbname, ex_id_t ino, int want)
{
    ex_id_t p;
    int ft, len, got;
    char *de = NULL;

    got = (os_inode_db_get(db, ino, &p, &ft, &len, &de) == 0) ? 1 : 0;
    if (de) tbx_free(de);
    chk(got == want, "%s: inode " XIDT " is %sin the %s DB, and it should%s be", what, ino, (got) ? "" : "not ", dbname, (want) ? "" : "n't");
}

static void case7(const char *D, const char *dbtop)
{
    char t[OS_PATH_MAX], p[OS_PATH_MAX], q[OS_PATH_MAX];
    os_inode_ctx_t *ctx;
    ex_id_t a, b, c;

    printf("== 7. merge entry for a directory that's been removed\n");
    snprintf(t, sizeof(t), "%s/t7", D);
    if (tree(t, &a, &b, &c) != 0) return;
    if ((ctx = db(dbtop, "7")) == NULL) return;
    snprintf(p, sizeof(p), "%s/a/b/c", t);
    entry(ctx, c, OS_OBJECT_FILE_FLAG, p);   //** Load c's chain
    chk_in("7: b before the remove", ctx->dir, "dir", b, 1);

    if (rm(p, OS_OBJECT_FILE_FLAG) != 0) { os_inode_close_ctx(ctx); return; }
    snprintf(q, sizeof(q), "%s/a/b", t);
    if (rm(q, OS_OBJECT_DIR_FLAG) != 0) { os_inode_close_ctx(ctx); return; }
    entry(ctx, b, OS_OBJECT_DIR_FLAG, q);
    chk_in("7: b", ctx->inode, "inode", b, 0);
    chk_in("7: b", ctx->dir, "dir", b, 0);
    chk_in("7: a", ctx->inode, "inode", a, 1);
    chk_in("7: a", ctx->dir, "dir", a, 1);
    os_inode_close_ctx(ctx);
}

//** For 8: what the server returns for an object without a system.inode
static char noino_path[OS_PATH_MAX];
static int noino_count;

static gop_op_generic_t *noino_gma(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, char **key, void **val, int *v_size, int n)
{
    gop_op_status_t status;
    int i;

    if (strcmp(path, noino_path) != 0) return(real_gma(os, creds, path, key, val, v_size, n));

    noino_count++;
    status = gop_sync_exec_status(real_gma(os, creds, path, key, val, v_size, n));
    for (i=0; i<n; i++) {
        if (strcmp(key[i], "system.inode") != 0) continue;
        if (val[i]) tbx_free(val[i]);
        val[i] = tbx_stk_strdup(OS_INODE_MISSING_TEXT);
        v_size[i] = OS_INODE_MISSING_TEXT_LEN;
    }
    return(gop_dummy(status));
}

//** Reads the shard directly, so OS_INODE_MISSING can be seen too
static int raw_in(os_inode_db_t *db, ex_id_t ino)
{
    os_inode_shard_t *s = db->shard[ino % db->n_shards];
    char *err = NULL, *v;
    size_t len = 0;

    v = rocksdb_get(s->db, s->ropt, (const char *)&ino, sizeof(ex_id_t), &len, &err);
    if (err) free(err);
    if (v) free(v);
    return((v) ? 1 : 0);
}

typedef void (*rput_fn_t)(rocksdb_t *db, const rocksdb_writeoptions_t *o, const char *key, size_t klen, const char *val, size_t vlen, char **err);

//** For 14: replaces rocksdb_delete() so the deletes of dfail_ino fail, as on an I/O error
typedef void (*rdel_fn_t)(rocksdb_t *db, const rocksdb_writeoptions_t *o, const char *key, size_t klen, char **err);
static ex_id_t dfail_ino = 0;
static int dfail_count = 0;

void rocksdb_delete(rocksdb_t *db, const rocksdb_writeoptions_t *o, const char *key, size_t klen, char **err)
{
    static rdel_fn_t real = NULL;

    if ((dfail_ino != 0) && (klen == sizeof(ex_id_t)) && (*(ex_id_t *)key == dfail_ino)) {
        dfail_count++;
        *err = strdup("inode_race: injected delete error");
        return;
    }
    if (real == NULL) real = (rdel_fn_t)dlsym(RTLD_NEXT, "rocksdb_delete");
    real(db, o, key, klen, err);
}

//** Stores a record as is, bypassing os_inode_put()
static void raw_put(os_inode_db_t *db, ex_id_t ino, const char *val, size_t vlen)
{
    static rput_fn_t rput = NULL;
    os_inode_shard_t *s = db->shard[ino % db->n_shards];
    char *err = NULL;

    if (rput == NULL) rput = (rput_fn_t)dlsym(RTLD_DEFAULT, "rocksdb_put");   //** liblio has RocksDB, and this way the harness doesn't need it too
    rput(s->db, s->wopt, (const char *)&ino, sizeof(ex_id_t), val, vlen, &err);
    if (err) { printf("    raw put of inode " XIDT " failed: %s\n", ino, err); free(err); }
}

//** Runs a merge entry and returns what it printed.  Free it
static char *run_entry(os_inode_ctx_t *ctx, char *e)
{
    char *out = NULL;
    size_t nout = 0;
    FILE *fd;

    fd = open_memstream(&out, &nout);
    os_inode_process_entry(ctx, NULL, e, fd);
    fclose(fd);
    return(out);
}

static void case8(const char *D, const char *dbtop)
{
    rput_fn_t rput;
    char t[OS_PATH_MAX], p[OS_PATH_MAX], buf[256];
    os_inode_ctx_t *ctx;
    os_inode_shard_t *s;
    os_inode_rec_t *r;
    ex_id_t a, b, c, pi;
    int ft, len;
    char *de, *err;

    printf("== 8. merge entry for c when b has no system.inode\n");
    snprintf(t, sizeof(t), "%s/t8", D);
    if (tree(t, &a, &b, &c) != 0) return;
    if ((ctx = db(dbtop, "8")) == NULL) return;

    snprintf(noino_path, sizeof(noino_path), "%s/a/b", t);
    noino_count = 0;
    real_gma = lio_gc->os->get_multiple_attrs_immediate;
    lio_gc->os->get_multiple_attrs_immediate = noino_gma;
    snprintf(p, sizeof(p), "%s/a/b/c", t);
    entry(ctx, c, OS_OBJECT_FILE_FLAG, p);
    lio_gc->os->get_multiple_attrs_immediate = real_gma;
    noino_path[0] = '\0';
    chk(noino_count > 0, "8: b was never looked up, so it wasn't tested");

    chk(raw_in(ctx->inode, OS_INODE_MISSING) == 0, "8: the merge stored b as inode %s in the inode DB", OS_INODE_MISSING_TEXT);
    chk(raw_in(ctx->dir, OS_INODE_MISSING) == 0, "8: the merge stored b as inode %s in the dir DB", OS_INODE_MISSING_TEXT);
    chk_in("8: c, whose parent has no inode,", ctx->inode, "inode", c, 0);

    //** A record older code stored is ignored, and a new one is refused
    r = (os_inode_rec_t *)buf;
    r->inode = OS_INODE_MISSING; r->ftype = OS_OBJECT_DIR_FLAG; r->dentry.parent_inode = a; r->dentry.len = 1;
    strcpy(r->dentry.dentry, "b");
    s = ctx->inode->shard[OS_INODE_MISSING % ctx->inode->n_shards];
    err = NULL;
    rput = (rput_fn_t)dlsym(RTLD_DEFAULT, "rocksdb_put");   //** liblio has RocksDB, and this way the harness doesn't need it too
    rput(s->db, s->wopt, (const char *)&r->inode, sizeof(ex_id_t), buf, sizeof(os_inode_rec_t) + 2, &err);
    if (err) free(err);
    de = NULL;
    chk(os_inode_get(ctx, OS_INODE_MISSING, &pi, &ft, &len, &de) == 1, "8: an old record for inode %s was returned", OS_INODE_MISSING_TEXT);
    if (de) tbx_free(de);
    chk(os_inode_put(ctx, OS_INODE_MISSING, a, OS_OBJECT_FILE_FLAG, 1, "x") != 0, "8: a put of inode %s worked", OS_INODE_MISSING_TEXT);
    os_inode_close_ctx(ctx);
}

static void case9(void)
{
    os_inode_lut_t *ilut;
    ex_id_t p, ino;
    int ft, len, err;
    char *de;

    printf("== 9. the LUT's dentry table, after another client moves x to another directory, keeping its name\n");
    ilut = os_inode_lut_create(1000, 0.5, 100, 100, 1);
    os_inode_lut_put(ilut, 1, 10, 2, OS_OBJECT_FILE_FLAG, 1, "x");  //** x is in directory 2
    os_inode_lut_put(ilut, 1, 10, 3, OS_OBJECT_FILE_FLAG, 1, "x");  //** And it's looked up in directory 3 after the move
    p = 0; de = NULL;
    os_inode_lut_get(ilut, 1, 10, &p, &ft, &len, &de);
    chk(p == 3, "9: the LUT gives x's parent as " XIDT ", and it's 3", p);
    if (de) tbx_free(de);
    //** Each lookup is made before its chk().  The order a call's arguments are evaluated in isn't defined, so ino could be printed first
    ino = 0;
    err = os_inode_lut_dentry_get(ilut, 1, 2, "x", &ino, &p, &ft, &len, NULL);
    chk(err != 0, "9: x's old name still finds inode " XIDT, ino);
    ino = 0;
    err = os_inode_lut_dentry_get(ilut, 1, 3, "x", &ino, &p, &ft, &len, NULL);
    chk((err == 0) && (ino == 10), "9: x's new name finds inode " XIDT ", and it's 10", ino);

    //** A hardlink with the same name in another directory is a 2nd name, so both find it
    os_inode_lut_put(ilut, 1, 20, 2, OS_OBJECT_FILE_FLAG|OS_OBJECT_HARDLINK_FLAG, 1, "h");
    os_inode_lut_put(ilut, 1, 20, 3, OS_OBJECT_FILE_FLAG|OS_OBJECT_HARDLINK_FLAG, 1, "h");
    ino = 0;
    err = os_inode_lut_dentry_get(ilut, 1, 2, "h", &ino, &p, &ft, &len, NULL);
    chk((err == 0) && (ino == 20), "9: the hardlink's 1st name finds inode " XIDT ", and it's 20", ino);
    ino = 0;
    err = os_inode_lut_dentry_get(ilut, 1, 3, "h", &ino, &p, &ft, &len, NULL);
    chk((err == 0) && (ino == 20), "9: the hardlink's 2nd name finds inode " XIDT ", and it's 20", ino);
    os_inode_lut_destroy(ilut);
}

static void case10(const char *D, const char *dbtop)
{
    char t[OS_PATH_MAX], p[OS_PATH_MAX], q[OS_PATH_MAX];
    os_inode_ctx_t *ctx;
    ex_id_t a, b, c, pi;
    int ft, len, err;
    char *de;

    printf("== 10. merge entry for c's old path while the DB reads of a fail\n");
    snprintf(t, sizeof(t), "%s/t10", D);
    if (tree(t, &a, &b, &c) != 0) return;
    if ((ctx = db(dbtop, "10")) == NULL) return;
    snprintf(p, sizeof(p), "%s/a/b/c", t);
    entry(ctx, c, OS_OBJECT_FILE_FLAG, p);   //** Load c's chain
    chk_path("10: c before the reads fail", ctx, c, p);

    rfail_ino = a;
    rfail_count = 0;
    de = NULL;
    err = os_inode_get(ctx, a, &pi, &ft, &len, &de);
    chk(err == -1, "10: a failed read of a returned %d, and it should be -1", err);
    if (de) tbx_free(de);
    snprintf(q, sizeof(q), "%s/a/b/gone", t);   //** c was there once, and the path no longer exists
    entry(ctx, c, OS_OBJECT_FILE_FLAG, q);
    rfail_ino = 0;
    chk(rfail_count > 1, "10: the merge never read a, so it wasn't tested");
    chk_path("10", ctx, c, p);
    os_inode_close_ctx(ctx);
}

static void case11(const char *D, const char *dbtop)
{
    char t[OS_PATH_MAX], p[OS_PATH_MAX];
    os_inode_ctx_t *ctx;
    ex_id_t a, b, c;
    int nd, i, err;

    printf("== 11. merge entry for c when a's DB parent is b, a loop\n");
    snprintf(t, sizeof(t), "%s/t11", D);
    if (tree(t, &a, &b, &c) != 0) return;
    if ((ctx = db(dbtop, "11")) == NULL) return;
    snprintf(p, sizeof(p), "%s/a/b/c", t);
    entry(ctx, c, OS_OBJECT_FILE_FLAG, p);   //** Load c's chain
    os_inode_put(ctx, a, b, OS_OBJECT_DIR_FLAG, 1, "a");

    nd = 0;
    err = os_inode_lookup_path(ctx, c, a_inode, a_ft, a_de, &nd);
    chk(err == 1, "11: the lookup of c through the loop returned %d with %d entries, and it should be 1", err, nd);
    for (i=0; i<nd; i++) if (a_de[i]) tbx_free(a_de[i]);

    entry(ctx, c, OS_OBJECT_FILE_FLAG, p);
    chk_path("11", ctx, c, p);
    os_inode_close_ctx(ctx);
}

static int epoch_of(os_inode_lut_t *ilut, ex_id_t ino)
{
    os_inode_lut_rec_t *r = apr_hash_get(ilut->table, &ino, sizeof(ex_id_t));
    return((r) ? r->epoch : -1);
}

static void case12(void)
{
    os_inode_lut_t *ilut;
    ex_id_t i;
    int e1, e4, e;

    printf("== 12. the LUT's oldest epoch after its oldest records are removed\n");
    ilut = os_inode_lut_create(1000, 0.5, 8, 2, 0);   //** A new epoch every 3 records
    for (i=1; i<=9; i++) os_inode_lut_put(ilut, 1, i, 1, OS_OBJECT_FILE_FLAG, 1, "x");
    e1 = epoch_of(ilut, 1); e4 = epoch_of(ilut, 4);
    chk((e1 >= 0) && (e4 > e1) && (epoch_of(ilut, 3) == e1), "12: records 1, 3 and 4 have epochs %d, %d and %d, so it can't be tested", e1, epoch_of(ilut, 3), e4);
    chk(ilut->min_epoch == e1, "12: the LUT's oldest epoch is %d, and it's %d", ilut->min_epoch, e1);
    for (i=1; i<=3; i++) os_inode_lut_del(ilut, 1, i);
    chk(ilut->min_epoch == e4, "12: after the oldest records were removed the LUT's oldest epoch is %d, and it's %d", ilut->min_epoch, e4);
    for (i=4; i<=9; i++) os_inode_lut_del(ilut, 1, i);
    chk(ilut->min_epoch == ilut->epoch, "12: with the LUT empty its oldest epoch is %d, and it should be the current one, %d", ilut->min_epoch, ilut->epoch);
    os_inode_lut_put(ilut, 1, 20, 1, OS_OBJECT_FILE_FLAG, 1, "y");
    e = epoch_of(ilut, 20);
    chk(ilut->min_epoch == e, "12: with one record, at epoch %d, the LUT's oldest epoch is %d", e, ilut->min_epoch);
    os_inode_lut_destroy(ilut);
}

static void case13(const char *dbtop)
{
    char buf[256], *de, *big, *out;
    os_inode_ctx_t *ctx;
    os_inode_lut_t *ilut;
    os_inode_rec_t *r;
    ex_id_t pi, ino;
    int ft, len, err, nbig;

    printf("== 13. records and names that don't fit, and the dir DB after an ftype change\n");
    if ((ctx = db(dbtop, "13")) == NULL) return;

    //** An ftype changed from a directory leaves the dir DB, and back to one puts it there again
    os_inode_put(ctx, 131, 1, OS_OBJECT_DIR_FLAG, 1, "d");
    err = os_inode_set_ftype(ctx, NULL, 131, OS_OBJECT_FILE_FLAG);
    chk(err == 0, "13: changing d's ftype returned %d", err);
    chk(raw_in(ctx->dir, 131) == 0, "13: d is still in the dir DB after its ftype changed from a directory to a file");
    chk(raw_in(ctx->inode, 131) == 1, "13: d is gone from the inode DB after its ftype changed");
    os_inode_set_ftype(ctx, NULL, 131, OS_OBJECT_DIR_FLAG);
    chk(raw_in(ctx->dir, 131) == 1, "13: d isn't in the dir DB after its ftype changed back to a directory");

    //** Records too short for what they hold.  Each is ignored, and a put replaces it
    memset(buf, 'z', sizeof(buf));
    r = (os_inode_rec_t *)buf;
    r->ftype = OS_OBJECT_FILE_FLAG; r->dentry.parent_inode = 1;
    r->inode = 132; r->dentry.len = 1; r->dentry.dentry[1] = '\0';
    raw_put(ctx->inode, 132, buf, 4);   //** Shorter than the header
    r->inode = 133; r->dentry.len = 200;
    raw_put(ctx->inode, 133, buf, sizeof(os_inode_rec_t) + 2);   //** Its name runs past the end
    r->inode = 134; r->dentry.len = 1; r->dentry.dentry[1] = 'z';
    raw_put(ctx->inode, 134, buf, sizeof(os_inode_rec_t) + 2);   //** No NUL on its name
    for (ino=132; ino<=134; ino++) {
        de = NULL; pi = 0;
        err = os_inode_get(ctx, ino, &pi, &ft, &len, &de);
        chk((err == 1) && (de == NULL), "13: the short record for inode " XIDT " was read: err=%d parent=" XIDT " de=%.20s", ino, err, pi, (de) ? de : "(null)");
        if (de) tbx_free(de);
        os_inode_put(ctx, ino, 1, OS_OBJECT_FILE_FLAG, 1, "f");
        de = NULL;
        err = os_inode_get(ctx, ino, &pi, &ft, &len, &de);
        chk((err == 0) && de && (strcmp(de, "f") == 0), "13: a put over the short record for inode " XIDT " didn't replace it: err=%d de=%.20s", ino, err, (de) ? de : "(null)");
        if (de) tbx_free(de);
    }

    //** No dentry wanted, without and with the LUT
    pi = 0;
    err = os_inode_get(ctx, 132, &pi, &ft, &len, NULL);
    chk((err == 0) && (pi == 1), "13: a get with no dentry wanted returned %d with parent " XIDT, err, pi);
    ilut = os_inode_lut_create(1000, 0.5, 100, 100, 1);
    pi = 0;
    err = os_inode_get_with_lut(ctx, ilut, 133, &pi, &ft, &len, NULL);
    chk((err == 0) && (pi == 1), "13: a get through the LUT with no dentry wanted returned %d with parent " XIDT, err, pi);
    ino = 0;
    err = os_inode_lut_dentry_get(ilut, 1, 1, "f", &ino, &pi, &ft, &len, NULL);
    chk((err == 0) && (ino == 133), "13: the LUT refilled by a get with no dentry wanted finds " XIDT " by its name, and it's 133", ino);

    //** Names too long for the buffers they're copied into
    nbig = OS_PATH_MAX + 1000;
    big = malloc(nbig + 64);
    memset(big, 'n', nbig); big[nbig] = '\0';
    ino = 0;
    err = os_inode_lut_dentry_get(ilut, 1, 1, big, &ino, &pi, &ft, &len, NULL);
    chk(err != 0, "13: a LUT lookup of a name longer than OS_PATH_MAX found inode " XIDT, ino);
    os_inode_lut_dentry_del(ilut, 1, 1, big);
    os_inode_lut_destroy(ilut);

    memcpy(big, "MISSING-INODE 133 1 /", 21);
    out = run_entry(ctx, big);
    chk((out != NULL) && (strstr(out, "MALFORMED-ENTRY") != NULL), "13: a merge entry longer than OS_PATH_MAX wasn't rejected: %.100s", (out) ? out : "(null)");
    if (out) free(out);
    free(big);
    os_inode_close_ctx(ctx);
}

static void case14(const char *dbtop)
{
    char e[256], *out;
    os_inode_ctx_t *ctx;
    int err;

    printf("== 14. deletes that fail, as on an I/O error\n");
    if ((ctx = db(dbtop, "14")) == NULL) return;
    os_inode_put(ctx, 141, 1, OS_OBJECT_DIR_FLAG, 1, "d");
    dfail_ino = 141;
    dfail_count = 0;
    err = os_inode_del(ctx, 141, OS_OBJECT_DIR_FLAG);
    chk(err != 0, "14: a delete that failed returned %d", err);
    chk((raw_in(ctx->inode, 141) == 1) && (raw_in(ctx->dir, 141) == 1), "14: the delete wasn't failed, so it wasn't tested");
    snprintf(e, sizeof(e), "%s 141 %d /x", OS_MSG_DELETE_INODE, OS_OBJECT_DIR_FLAG);
    out = run_entry(ctx, e);
    chk((out != NULL) && (strstr(out, "ERROR") != NULL), "14: the merge's %s entry for a delete that failed printed: %s", OS_MSG_DELETE_INODE, (out) ? out : "(null)");
    if (out) free(out);
    dfail_ino = 0;
    chk(dfail_count >= 3, "14: only %d deletes were failed, so it wasn't all tested", dfail_count);
    err = os_inode_del(ctx, 141, OS_OBJECT_DIR_FLAG);
    chk((err == 0) && (raw_in(ctx->inode, 141) == 0) && (raw_in(ctx->dir, 141) == 0), "14: the delete after the failures returned %d, and it's still in the DB", err);
    os_inode_close_ctx(ctx);
}

int main(int argc, char **argv)
{
    char D[OS_PATH_MAX];
    int defer;
    lio_path_tuple_t tuple;

    setvbuf(stdout, NULL, _IOLBF, 0);   //** So the lines before a sanitizer abort aren't lost
    lio_init(&argc, &argv);
    if (argc != 3) { printf("usage: inode_race LIO_COMMON_OPTIONS lio_dir db_dir\n"); lio_shutdown(); return(2); }
    tuple = lio_path_resolve(lio_gc->auto_translate, argv[1]);
    if (tuple.is_lio <= 0) { printf("Not an LStore path: %s\n", argv[1]); lio_path_release(&tuple); lio_shutdown(); return(2); }
    snprintf(D, sizeof(D), "%s", tuple.path);
    lio_path_release(&tuple);

    os_inode_walk_setup(1);
    orig_info = walk_info;
    walk_info = hook_info;

    if (mk(D, OS_OBJECT_DIR_FLAG) == 0) {
        for (defer=0; defer<2; defer++) case1(D, argv[2], defer);
        for (defer=0; defer<2; defer++) case2(D, argv[2], defer);
        for (defer=0; defer<2; defer++) case3(D, argv[2], defer);
        case6(D, argv[2]);
        case7(D, argv[2]);
        case8(D, argv[2]);
        case10(D, argv[2]);
        case11(D, argv[2]);
    }
    case4(argv[2], 1);
    case4(argv[2], 2);
    case5(argv[2]);
    case9();
    case12();
    case14(argv[2]);
    case13(argv[2]);   //** Last, since with the old code it overflows a buffer

    walk_info = orig_info;
    printf("RESULT: %s (%d wrong of %d)\n", (nbad == 0) ? "PASS" : "FAIL", nbad, n);
    lio_shutdown();
    return((nbad) ? 1 : 0);
}
