//** Holds files open on the server so it can be stopped while a client still has them (srvstop.sh).
//** usage: holdopen -c cfg dir secs     Makes dir/f0..f9 and opens them, with f0 write locked and a 2nd write lock on f0
//**        waiting behind it.  Prints HOLDING once they're open, then sleeps secs.  It doesn't clean up since the server's
//**        gone by then.  srvstop.sh removes dir afterwards
#define _log_module_index 1
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include <lio/os.h>
#include "lio.h"
#include "os.h"

#define NF 10
static lio_object_service_fn_t *os; static lio_creds_t *cr; static char F0[4200];
#define OKST(e) ((e) == OP_STATE_SUCCESS)

static void *waiter(void *arg)
{
    os_fd_t *fd = NULL;
    int e = gop_sync_exec(os_open_object(os, cr, F0, OS_MODE_WRITE_BLOCKING, "me", &fd, 300));
    printf("waiting write lock finished: %s\n", OKST(e) ? "got it" : "failed"); fflush(stdout);
    return(NULL);
}

int main(int argc, char **argv)
{
    int i, n = 0, secs; char p[4200], *D; os_fd_t *fd; pthread_t th;

    lio_init(&argc, &argv);
    if (argc < 3) { printf("usage: holdopen -c cfg dir secs\n"); return(1); }
    os = lio_gc->os; cr = lio_gc->creds; D = argv[argc-2]; secs = atoi(argv[argc-1]); setvbuf(stdout, NULL, _IOLBF, 0);

    if (!OKST(gop_sync_exec(os_create_object(os, cr, D, OS_OBJECT_DIR_FLAG, "me")))) { printf("can't make %s\n", D); return(1); }
    for (i=0; i<NF; i++) {
        snprintf(p, sizeof(p), "%s/f%d", D, i);
        gop_sync_exec(os_create_object(os, cr, p, OS_OBJECT_FILE_FLAG, "me"));
        fd = NULL;
        if (OKST(gop_sync_exec(os_open_object(os, cr, p, (i == 0) ? OS_MODE_WRITE_IMMEDIATE : OS_MODE_READ_IMMEDIATE, "me", &fd, 30)))) n++;
    }
    snprintf(F0, sizeof(F0), "%s/f0", D);
    pthread_create(&th, NULL, waiter, NULL);
    sleep(2);  //** Give the 2nd lock time to get to the server and start waiting

    printf("HOLDING %d of %d files open\n", n, NF);
    sleep(secs);
    _exit(0);
}
