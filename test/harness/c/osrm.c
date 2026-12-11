//** Removing symlinks under path ACLs, in-process.  Whether a symlink can be removed has to be checked on the link
//** itself, not on what it points to.  /w is writable and /r is read only (see osrm.sh and osl/pacl_rw.cfg).  Renames
//** the ACLs don't allow have to fail with EACCES, not just fail.
//** usage: osrm -c cfg setup     Makes the objects.  Run with an ACL that lets you write everywhere
//**        osrm -c cfg check     Tries the removes with /r read only
#define _log_module_index 1
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include <lio/os.h>
#include "lio.h"
#include "os.h"

static lio_object_service_fn_t *os; static lio_creds_t *cr; static int nwrong = 0, nchk = 0;
#define OKST(e) ((e) == OP_STATE_SUCCESS)
static int mk(const char *p, int type) { int ok = OKST(gop_sync_exec(os_create_object(os, cr, (char *)p, type, "me"))); if (!ok) printf("  can't make %s\n", p); return(ok); }
static int ln(const char *t, const char *p) { int ok = OKST(gop_sync_exec(os_symlink_object(os, cr, (char *)t, (char *)p, "me"))); if (!ok) printf("  can't link %s\n", p); return(ok); }
static int there(const char *p) { gop_op_status_t s = gop_sync_exec_status(os_exists(os, cr, (char *)p)); return(s.op_status == OP_STATE_SUCCESS); }
static void check(int ok, const char *what) { nchk++; if (!ok) { nwrong++; printf("  WRONG  %s\n", what); } }

//** Removes path, which should or shouldn't work, then checks it and what it points to are or aren't still there
static void rmcase(const char *path, int allowed, const char *target, const char *what)
{
    char b[300];
    int ok = OKST(gop_sync_exec(os_remove_object(os, cr, (char *)path)));
    snprintf(b, sizeof(b), "%s: remove %s", what, (ok) ? "worked" : "failed"); check(ok == allowed, b);
    snprintf(b, sizeof(b), "%s: it's %s afterwards", what, (there(path)) ? "still there" : "gone"); check(there(path) == !allowed, b);
    if (target) { snprintf(b, sizeof(b), "%s: what it points to is gone", what); check(there(target), b); }
}

//** Renames src to dest, which the ACLs don't allow.  It has to fail with EACCES and leave both names as they were
static void mvdeny(const char *src, const char *dest, int dest_there, const char *what)
{
    char b[300];
    gop_op_status_t st = gop_sync_exec_status(os_move_object(os, cr, (char *)src, (char *)dest));
    snprintf(b, sizeof(b), "%s: rename %s with error %d instead of failing with EACCES (%d)", what, (st.op_status == OP_STATE_SUCCESS) ? "worked" : "failed", st.error_code, EACCES);
    check((st.op_status != OP_STATE_SUCCESS) && (st.error_code == EACCES), b);
    snprintf(b, sizeof(b), "%s: the source is gone", what); check(there(src), b);
    snprintf(b, sizeof(b), "%s: the destination is %s afterwards", what, there(dest) ? "there" : "gone"); check(there(dest) == dest_there, b);
}

int main(int argc, char **argv)
{
    int setup;

    lio_init(&argc, &argv);
    if (argc < 2) { printf("usage: osrm -c cfg setup|check\n"); return(1); }
    os = lio_gc->os; cr = lio_gc->creds;
    setup = (strcmp(argv[argc-1], "setup") == 0);

    if (setup) {
        nchk = mk("/w", OS_OBJECT_DIR_FLAG) && mk("/r", OS_OBJECT_DIR_FLAG) && mk("/w/f", OS_OBJECT_FILE_FLAG) && mk("/w/f2", OS_OBJECT_FILE_FLAG) &&
               mk("/r/g", OS_OBJECT_FILE_FLAG) && ln("/r/g", "/w/s") && ln("/w/f", "/r/s") && ln("/r", "/w/sd") && ln("/w", "/r/sd");
        printf("setup %s\n", (nchk) ? "done" : "FAILED");
        lio_shutdown();
        return((nchk) ? 0 : 1);
    }

    mvdeny("/r/g", "/w/g2", 0, "rename out of read only /r");
    mvdeny("/w/f", "/r/f3", 0, "rename into read only /r");
    mvdeny("/w/f", "/r/g", 1, "rename over a file in read only /r");

    rmcase("/w/s", 1, "/r/g", "link in /w to a file in read only /r");
    rmcase("/r/s", 0, "/w/f", "link in read only /r to a file in /w");
    rmcase("/w/sd", 1, "/r", "link in /w to the read only directory /r");
    rmcase("/r/sd", 0, "/w", "link in read only /r to the directory /w");
    rmcase("/r/g", 0, NULL, "file in read only /r");
    rmcase("/w/f2", 1, NULL, "file in /w");

    printf("RESULT osrm: %s (%d wrong of %d)\n", (nwrong) ? "FAIL" : "PASS", nwrong, nchk);
    lio_shutdown();
    return((nwrong) ? 1 : 0);
}
