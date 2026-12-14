//** Runs one of the object service test suites in src/lio/os/test.c through the server, optionally with one failure
//** injected in this process (never in the server), to check that the suite's failure paths clean up after themselves.
//** usage: os_test LIO_COMMON_OPTIONS dir cr|attr|lock|ulock [fault K]
//**   dir is an LStore directory that exists and is empty.  The suites are cr=os_create_remove_tests,
//**   attr=os_attribute_tests, lock=os_locking_tests and ulock=os_user_locking_tests.  fault is one of:
//**     listend K   the K-th listing returns all its objects and then fails instead of ending
//**     lockread K  the K-th read of a lock state attribute fails, so a locking suite fails with lock requests waiting
//**     open K      the K-th open fails
//**     close K     the K-th close closes the object but reports a failure
//**   Without a fault it passes if the suite does.  With one it passes if the suite finishes: run_os.sh checks for
//**   leaks and hangs.  Whether the suite noticed is printed but doesn't count, since the failure can land on a call
//**   that's expected to fail.  COUNTS gives how many of each call the suite made, so a script can try every K.

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include <lio/os.h>

static lio_os_next_object_fn_t real_next;
static lio_os_get_attr_fn_t real_get_attr;
static lio_os_open_object_fn_t real_open;
static lio_os_close_object_fn_t real_close;
static char *fault = "none";
static int fault_k = 0, n_injected = 0, n_listings = 0, n_lockreads = 0, n_opens = 0, n_closes = 0;

static int next_object(os_object_iter_t *it, char **fname, int *prefix_len)
{
    int n = real_next(it, fname, prefix_len);

    if (n != 0) return(n);  //** Only the end of a listing counts
    n_listings++;
    if ((strcmp(fault, "listend") == 0) && (n_listings == fault_k)) {
        n_injected++;
        *fname = NULL;
        return(-1);
    }
    return(n);
}

static gop_op_generic_t *get_attr(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *fd, char *key, void **val, int *v_size)
{
    if (strncmp(key, "os.lock", 7) == 0) {
        n_lockreads++;
        if ((strcmp(fault, "lockread") == 0) && (n_lockreads == fault_k)) {
            n_injected++;
            return(gop_dummy(gop_failure_status));
        }
    }
    return(real_get_attr(os, creds, fd, key, val, v_size));
}

static gop_op_generic_t *open_object(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, int mode, char *id, os_fd_t **fd, int max_wait)
{
    n_opens++;
    if ((strcmp(fault, "open") == 0) && (n_opens == fault_k)) {
        n_injected++;
        return(gop_dummy(gop_failure_status));
    }
    return(real_open(os, creds, path, mode, id, fd, max_wait));
}

static gop_op_generic_t *close_object(lio_object_service_fn_t *os, os_fd_t *fd)
{
    n_closes++;
    if ((strcmp(fault, "close") == 0) && (n_closes == fault_k)) {
        n_injected++;
        gop_sync_exec(real_close(os, fd));  //** Really close it so nothing's left open on the server
        return(gop_dummy(gop_failure_status));
    }
    return(real_close(os, fd));
}

int main(int argc, char **argv)
{
    lio_path_tuple_t tuple;
    lio_object_service_fn_t *os;
    char *suite;
    int nf, ok;

    lio_init(&argc, &argv);
    if ((argc != 3) && (argc != 5)) {
        fprintf(stderr, "usage: os_test LIO_COMMON_OPTIONS dir cr|attr|lock|ulock [listend|lockread|open|close K]\n");
        lio_shutdown();
        return(2);
    }
    suite = argv[2];
    if (argc == 5) { fault = argv[3]; fault_k = atoi(argv[4]); }
    if ((strcmp(suite, "cr") != 0) && (strcmp(suite, "attr") != 0) && (strcmp(suite, "lock") != 0) && (strcmp(suite, "ulock") != 0)) {
        fprintf(stderr, "Unknown suite: %s\n", suite);
        lio_shutdown();
        return(2);
    }
    if ((strcmp(fault, "none") != 0) && (strcmp(fault, "listend") != 0) && (strcmp(fault, "lockread") != 0) &&
        (strcmp(fault, "open") != 0) && (strcmp(fault, "close") != 0)) {
        fprintf(stderr, "Unknown fault: %s\n", fault);
        lio_shutdown();
        return(2);
    }

    tuple = lio_path_resolve(lio_gc->auto_translate, argv[1]);
    if (tuple.is_lio <= 0) {
        fprintf(stderr, "Not an LStore path: %s\n", argv[1]);
        lio_path_release(&tuple);
        lio_shutdown();
        return(2);
    }

    //** The suites use lio_gc->os, so wrap its calls to count them and inject the fault
    os = lio_gc->os;
    real_next = os->next_object;  os->next_object = next_object;
    real_get_attr = os->get_attr;  os->get_attr = get_attr;
    real_open = os->open_object;  os->open_object = open_object;
    real_close = os->close_object;  os->close_object = close_object;

    if (strcmp(suite, "cr") == 0) {
        nf = os_create_remove_tests(tuple.path);
    } else if (strcmp(suite, "attr") == 0) {
        nf = os_attribute_tests(tuple.path);
    } else if (strcmp(suite, "lock") == 0) {
        nf = os_locking_tests(tuple.path);
    } else {
        nf = os_user_locking_tests(tuple.path);
    }

    os->next_object = real_next;
    os->get_attr = real_get_attr;
    os->open_object = real_open;
    os->close_object = real_close;

    printf("COUNTS listings=%d lockreads=%d opens=%d closes=%d\n", n_listings, n_lockreads, n_opens, n_closes);
    if (strcmp(fault, "none") == 0) {
        ok = (nf == 0);
        printf("%s: suite failures=%d\n", suite, nf);
        if (!ok) printf("  WRONG  the %s suite failed %d check(s).  See the log for which\n", suite, nf);
    } else {
        ok = 1;
        printf("%s %s %d: injected=%d suite failures=%d %s\n", suite, fault, fault_k, n_injected, nf,
            (n_injected == 0) ? "(not reached)" : (nf > 0) ? "(noticed)" : "(not noticed)");
    }
    printf("RESULT: %s (%d wrong of 1)\n", ok ? "PASS" : "FAIL", ok ? 0 : 1);
    fflush(stdout);  //** LeakSanitizer reports at exit and doesn't flush stdout

    lio_path_release(&tuple);
    lio_shutdown();

    return(ok ? 0 : 1);
}
