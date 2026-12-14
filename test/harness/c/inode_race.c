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
//    usage: inode_race LIO_COMMON_OPTIONS lio_dir db_dir
//******************************************************************************

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include <lio/os.h>
#include <tbx/type_malloc.h>
#include "os.h"
#include "inode.h"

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

int main(int argc, char **argv)
{
    char D[OS_PATH_MAX];
    int defer;
    lio_path_tuple_t tuple;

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
    }

    walk_info = orig_info;
    printf("RESULT: %s (%d wrong of %d)\n", (nbad == 0) ? "PASS" : "FAIL", nbad, n);
    lio_shutdown();
    return((nbad) ? 1 : 0);
}
