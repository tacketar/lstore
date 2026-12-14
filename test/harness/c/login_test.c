//** Leaves lock requests waiting on the server and then logs out (logout) or waits to be killed (hold), for logins.sh.
//** The server used to drop the login's reference twice when a client left while its requests were still waiting,
//** freeing the credentials while a waiting open still used them, and crashing when it timed out.
//** usage: login_test LIO_COMMON_OPTIONS dir logout|hold n_waiting max_wait
//**   Makes dir and dir/f, write locks dir/f, and starts n_waiting more write locked opens of it that wait up to max_wait
//**   seconds.  Prints PID first and WAITING once they're waiting.  logout then calls lio_shutdown() without waiting
//**   for them or closing anything, which logs out while they wait.  hold sleeps until it's killed.  It doesn't clean
//**   up: logins.sh removes dir.

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <gop/gop.h>
#include <gop/opque.h>
#include <lio/lio.h>
#include <lio/os.h>
#include "os.h"

#define OKST(e) ((e) == OP_STATE_SUCCESS)

int main(int argc, char **argv)
{
    lio_path_tuple_t tuple;
    lio_object_service_fn_t *os;
    lio_creds_t *cr;
    os_fd_t *fd = NULL, **wfd;
    gop_opque_t *q;
    char f[4200];
    int i, n, max_wait, hold;

    lio_init(&argc, &argv);
    setvbuf(stdout, NULL, _IOLBF, 0);
    if (argc != 5) { printf("usage: login_test LIO_COMMON_OPTIONS dir logout|hold n_waiting max_wait\n"); lio_shutdown(); return(2); }
    hold = (strcmp(argv[2], "hold") == 0);
    n = atoi(argv[3]); max_wait = atoi(argv[4]);
    printf("PID %d\n", getpid());

    tuple = lio_path_resolve(lio_gc->auto_translate, argv[1]);
    if (tuple.is_lio <= 0) { printf("Not an LStore path: %s\n", argv[1]); lio_shutdown(); return(2); }
    os = lio_gc->os; cr = lio_gc->creds;
    snprintf(f, sizeof(f), "%s/f", tuple.path);
    if (!OKST(gop_sync_exec(os_create_object(os, cr, tuple.path, OS_OBJECT_DIR_FLAG, "login_test"))) ||
        !OKST(gop_sync_exec(os_create_object(os, cr, f, OS_OBJECT_FILE_FLAG, "login_test")))) {
        printf("can't make %s or %s\n", tuple.path, f); lio_shutdown(); return(1);
    }
    if (!OKST(gop_sync_exec(os_open_object(os, cr, f, OS_MODE_WRITE_IMMEDIATE, "holder", &fd, 30)))) {
        printf("can't lock %s\n", f); lio_shutdown(); return(1);
    }

    //** These wait behind the lock we hold
    wfd = calloc(n, sizeof(os_fd_t *));
    q = gop_opque_new();
    for (i=0; i<n; i++) gop_opque_add(q, os_open_object(os, cr, f, OS_MODE_WRITE_BLOCKING, "waiter", &(wfd[i]), max_wait));
    opque_start_execution(q);
    sleep(2);  //** Give them time to get to the server and start waiting
    printf("WAITING %d\n", n);

    if (hold) {
        sleep(3600);
    } else {
        //** Logs out with the requests still waiting.  Nothing else is cleaned up on purpose.  The tuple has to go first:
        //** while it holds the creds lio_shutdown() doesn't destroy them, so the client never sends its logout
        lio_path_release(&tuple);
        lio_shutdown();
        printf("LOGGED OUT\n");
    }
    _exit(0);  //** The que and fds belong to a shut down LIO, so skip the exit handlers and the leak check
}
