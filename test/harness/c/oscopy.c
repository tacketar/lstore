//** Copying attributes between two open files (os_copy_multiple_attrs).  The object service has to lock both files, and
//** it used to retry forever unless their lock slots happened to already be in order.  Runs in-process against a local
//** object service (oscopy.sh local) or through the server (oscopy.sh normal|encrypted).
//** usage: oscopy -c cfg dir      dir is made, used and removed.  Prints RESULT, or HUNG if a copy doesn't come back
#define _log_module_index 1
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include <lio/os.h>
#include <tbx/type_malloc.h>
void _tm_free(void *ptr);
#undef tbx_free
#define tbx_free _tm_free   //** The library is built with the tracking allocator
#include "lio.h"
#include "os.h"

#define NF 10
static lio_object_service_fn_t *os; static lio_creds_t *cr; static int nwrong = 0, nchk = 0; static char D[4096];
#define OKST(e) ((e) == OP_STATE_SUCCESS)
static void check(int ok, const char *what) { nchk++; if (!ok) { nwrong++; printf("  WRONG  %s\n", what); } }
static char *pth(const char *n) { static char b[4][4200]; static int k; k = (k+1) % 4; snprintf(b[k], sizeof(b[k]), "%s/%s", D, n); return(b[k]); }
static void hung(int sig) { (void)sig; printf("HUNG in the copy after %d checks\nRESULT oscopy: FAIL (hung)\n", nchk); fflush(stdout); _exit(3); }
static os_fd_t *op(const char *p) { os_fd_t *fd = NULL; if (!OKST(gop_sync_exec(os_open_object(os, cr, (char *)p, OS_MODE_READ_IMMEDIATE, "me", &fd, 30)))) fd = NULL; return(fd); }

//** Sets user.oscopy on src to a value made from what, copies it to dest, and checks dest has it
static void copy(const char *src, const char *dest, const char *what)
{
    os_fd_t *fs, *fd; char v[300], *got = NULL, b[400], *key[1] = { "user.oscopy" }; int vs = -1000;
    fs = op(src); fd = op(dest); snprintf(b, sizeof(b), "%s: open", what); check(fs && fd, b);
    if (fs && fd) {
        snprintf(v, sizeof(v), "from %s", what);
        snprintf(b, sizeof(b), "%s: set", what); check(OKST(gop_sync_exec(os_set_attr(os, cr, fs, "user.oscopy", v, strlen(v)))), b);
        alarm(60); snprintf(b, sizeof(b), "%s: copy", what); check(OKST(gop_sync_exec(os_copy_multiple_attrs(os, cr, fs, key, fd, key, 1))), b); alarm(0);
        gop_sync_exec(os_get_attr(os, cr, fd, "user.oscopy", (void **)&got, &vs));
        snprintf(b, sizeof(b), "%s: copied value is '%s'", what, got ? got : "(none)"); check(got && (strcmp(got, v) == 0), b);
        if (got) tbx_free(got);
    }
    if (fs) gop_sync_exec(os_close_object(os, fs));
    if (fd) gop_sync_exec(os_close_object(os, fd));
}

int main(int argc, char **argv)
{
    int i, j; char n[2][32], w[200];

    lio_init(&argc, &argv);
    if (argc < 2) { printf("usage: oscopy -c cfg dir\n"); return(1); }
    os = lio_gc->os; cr = lio_gc->creds; snprintf(D, sizeof(D), "%s", argv[argc-1]); setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGALRM, hung);

    if (!OKST(gop_sync_exec(os_create_object(os, cr, D, OS_OBJECT_DIR_FLAG, "me")))) { printf("can't make %s\nRESULT oscopy: FAIL (setup)\n", D); return(1); }
    for (i=0; i<NF; i++) { snprintf(n[0], sizeof(n[0]), "f%d", i); gop_sync_exec(os_create_object(os, cr, pth(n[0]), OS_OBJECT_FILE_FLAG, "me")); }
    gop_sync_exec(os_symlink_object(os, cr, pth("f0"), pth("l0"), "me"));

    for (i=0; i<NF; i++) for (j=0; j<NF; j++) {
        if (i == j) continue;
        snprintf(n[0], sizeof(n[0]), "f%d", i); snprintf(n[1], sizeof(n[1]), "f%d", j); snprintf(w, sizeof(w), "%s to %s", n[0], n[1]);
        copy(pth(n[0]), pth(n[1]), w);
    }
    copy(pth("f3"), pth("f3"), "f3 to itself");
    copy(pth("l0"), pth("f5"), "through the link l0 to f5");
    copy(pth("f6"), pth("l0"), "f6 to the file behind the link l0");

    for (i=0; i<NF; i++) { snprintf(n[0], sizeof(n[0]), "f%d", i); gop_sync_exec(os_remove_object(os, cr, pth(n[0]))); }
    gop_sync_exec(os_remove_object(os, cr, pth("l0")));
    gop_sync_exec(os_remove_object(os, cr, D));

    printf("RESULT oscopy: %s (%d wrong of %d)\n", (nwrong) ? "FAIL" : "PASS", nwrong, nchk);
    lio_shutdown();
    return((nwrong) ? 1 : 0);
}
