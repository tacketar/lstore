//** Creates objects the two ways that went wrong: lio_mkpath_gop() with an id, and lio_create_gop() with an exnode.
//** usage: create_test LIO_COMMON_OPTIONS dir [mkpath|exnode]    Makes dir and things in it.  The caller removes dir.
//**        With no part it does both.  Either one crashed before the fixes, so each can be run on its own.
//**   mkpath   lio_mkpath_gop() with an id and no exnode, the way lio_fs_mkpath() calls it: dir/m1, whose parent is
//**            there, dir/n1/n2/n3, none of which is, and dir/n1/n4/f, a file under n1, which is there by then.  It
//**            passed the id where the exnode goes and the exnode where the id goes, so a directory got the id string as
//**            its exnode and the create then freed it twice.  And its loop made a directory in between only if it
//**            was already there, and never made the last one.  Everything has to be there with the right type and the
//**            id in its create timestamp, and each directory has to have its parent's exnode.
//**   exnode   lio_create_gop() of a file with an exnode, the way lio_touch -ex and lio_mkdir -ex do.  That skips
//**            fetching the parent's inode, and the buffer for it was never initialized, so whatever was on the stack
//**            went to the server after the inode.  The server kept it in system.inode, and when it was digits it
//**            filed the entry under that parent.  The create has to work, system.inode has to be just the inode, and
//**            if the server tracks inodes the file's entry has to give its path.
//** Prints a WRONG line for each problem, then RESULT: PASS|FAIL.

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include <lio/os.h>
#include <tbx/type_malloc.h>
#include "os.h"

//** liblio allocates with the toolbox's tracking malloc, so values it returns have to go back to its free
void _tm_free(void *ptr);
#undef tbx_free
#define tbx_free _tm_free

static int n = 0, nbad = 0;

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

//** Returns the attribute or NULL.  Free it with tbx_free()
static char *get(const char *path, char *key)
{
    char *v = NULL;
    int vs = -lio_gc->max_attr;

    if ((lio_getattr(lio_gc, lio_gc->creds, path, NULL, key, (void **)&v, &vs) != OP_STATE_SUCCESS) || (vs <= 0)) {
        if (v) tbx_free(v);
        return(NULL);
    }
    return(v);
}

//** mkpath of path with the type, an id and no exnode
static void mkpath(const char *what, const char *path, int type)
{
    gop_op_status_t status;

    status = gop_sync_exec_status(lio_mkpath_gop(lio_gc, lio_gc->creds, (char *)path, type, NULL, "create_test_id", NULL, NULL, NULL, 0));
    chk(status.op_status == OP_STATE_SUCCESS, "%s: mkpath of %s failed: error_code=%d", what, path, status.error_code);
}

//** Checks something mkpath made: the type, the exnode if it's a directory, and the id in the create timestamp
static void made(const char *what, const char *path, int is_dir, const char *dex)
{
    char *v;
    int ft;

    ft = lio_exists(lio_gc, lio_gc->creds, (char *)path);
    chk((ft > 0) && (ft & ((is_dir) ? OS_OBJECT_DIR_FLAG : OS_OBJECT_FILE_FLAG)), "%s: %s isn't there as a %s: ftype=%d", what, path, (is_dir) ? "directory" : "file", ft);
    v = get(path, "system.exnode");
    if (is_dir) {
        chk((v != NULL) && (strcmp(v, dex) == 0), "%s: %s doesn't have its parent's exnode.  It has \"%.40s\"", what, path, (v) ? v : "nothing");
    } else {
        chk(v != NULL, "%s: %s has no exnode", what, path);
    }
    if (v) tbx_free(v);
    v = get(path, "os.timestamp.system.create");
    chk((v != NULL) && (strstr(v, "create_test_id") != NULL), "%s: %s's create timestamp \"%s\" doesn't have the id", what, path, (v) ? v : "nothing");
    if (v) tbx_free(v);
}

int main(int argc, char **argv)
{
    lio_path_tuple_t tuple;
    gop_op_status_t status;
    char p[4200], f0[4200], f1[4200], want[4300];
    char *dex, *ex, *v, *ino;
    const char *part;

    lio_init(&argc, &argv);
    setvbuf(stdout, NULL, _IOLBF, 0);
    if ((argc != 2) && (argc != 3)) { printf("usage: create_test LIO_COMMON_OPTIONS dir [mkpath|exnode]\n"); lio_shutdown(); return(2); }
    part = (argc == 3) ? argv[2] : "";
    tuple = lio_path_resolve(lio_gc->auto_translate, argv[1]);
    if (tuple.is_lio <= 0) { printf("Not an LStore path: %s\n", argv[1]); lio_shutdown(); return(2); }

    status = gop_sync_exec_status(lio_create_gop(lio_gc, lio_gc->creds, tuple.path, OS_OBJECT_DIR_FLAG, NULL, "create_test", NULL, NULL, NULL, 0));
    dex = get(tuple.path, "system.exnode");
    if ((status.op_status != OP_STATE_SUCCESS) || (dex == NULL)) {
        printf("can't make %s\n", tuple.path); lio_path_release(&tuple); lio_shutdown(); return(1);
    }

    //** mkpath
    if (strcmp(part, "exnode") == 0) goto exnode;
    snprintf(p, sizeof(p), "%s/m1", tuple.path);
    mkpath("mkpath with the parent there", p, OS_OBJECT_DIR_FLAG);
    made("mkpath with the parent there", p, 1, dex);
    snprintf(p, sizeof(p), "%s/n1/n2/n3", tuple.path);
    mkpath("mkpath of 3 new levels", p, OS_OBJECT_DIR_FLAG);
    snprintf(p, sizeof(p), "%s/n1", tuple.path); made("mkpath of 3 new levels", p, 1, dex);
    snprintf(p, sizeof(p), "%s/n1/n2", tuple.path); made("mkpath of 3 new levels", p, 1, dex);
    snprintf(p, sizeof(p), "%s/n1/n2/n3", tuple.path); made("mkpath of 3 new levels", p, 1, dex);
    snprintf(p, sizeof(p), "%s/n1/n4/f", tuple.path);
    mkpath("mkpath of a file 2 levels under n1", p, OS_OBJECT_FILE_FLAG);
    snprintf(p, sizeof(p), "%s/n1/n4", tuple.path); made("mkpath of a file 2 levels under n1", p, 1, dex);
    snprintf(p, sizeof(p), "%s/n1/n4/f", tuple.path); made("mkpath of a file 2 levels under n1", p, 0, dex);

exnode:
    if (strcmp(part, "mkpath") == 0) goto done;
    snprintf(f0, sizeof(f0), "%s/f0", tuple.path);
    snprintf(f1, sizeof(f1), "%s/f1", tuple.path);
    status = gop_sync_exec_status(lio_create_gop(lio_gc, lio_gc->creds, f0, OS_OBJECT_FILE_FLAG, NULL, "create_test", NULL, NULL, NULL, 0));
    ex = get(f0, "system.exnode");
    chk((status.op_status == OP_STATE_SUCCESS) && (ex != NULL), "exnode: can't make %s to get an exnode from", f0);
    if (ex) {
        status = gop_sync_exec_status(lio_create_gop(lio_gc, lio_gc->creds, f1, OS_OBJECT_FILE_FLAG, ex, "create_test", NULL, NULL, NULL, 0));
        chk(status.op_status == OP_STATE_SUCCESS, "exnode: creating %s with an exnode failed: error_code=%d", f1, status.error_code);
        ino = get(f1, "system.inode");
        chk((ino != NULL) && (strlen(ino) > 0) && (strspn(ino, "0123456789") == strlen(ino)), "exnode: %s's system.inode is \"%s\", not just an inode", f1, (ino) ? ino : "nothing");
        v = get(f1, "os.inode.lookup");
        if (v == NULL) {
            printf("NOTE: the server doesn't track inodes, so %s's entry isn't checked\n", f1);
        } else {
            snprintf(want, sizeof(want), "PATH: %s\n", f1);
            chk(strstr(v, want) != NULL, "exnode: the server's inode DB doesn't give %s for its inode %s: %s", f1, (ino) ? ino : "?", v);
            tbx_free(v);
        }
        if (ino) tbx_free(ino);
        tbx_free(ex);
    }

done:
    tbx_free(dex);
    lio_path_release(&tuple);
    printf("RESULT: %s (%d wrong of %d)\n", (nbad) ? "FAIL" : "PASS", nbad, n);
    lio_shutdown();
    return((nbad) ? 1 : 0);
}
