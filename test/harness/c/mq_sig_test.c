//** Making and destroying a ZMQ socket context (gop_mq_socket_context_new()) has to leave the program's own SIGINT and
//** SIGTERM handlers in place, so a FUSE mount or tool that catches them can still shut down cleanly.  No server.
//** usage: mq_sig_test

#include <stdio.h>
#include <signal.h>
#include <gop/mq.h>
#include <tbx/constructor.h>

static void handler(int s) { (void)s; }

static int nwrong = 0, nchecks = 0;

static void check_handler(int sig, const char *name, const char *when)
{
    struct sigaction a;

    nchecks++;
    sigaction(sig, NULL, &a);
    if (a.sa_handler != handler) {
        nwrong++;
        printf("WRONG: %s's handler %s is %s, not the program's\n", name, when, (a.sa_handler == SIG_DFL) ? "the default" : (a.sa_handler == SIG_IGN) ? "ignore" : "another routine");
    }
}

int main()
{
    gop_mq_socket_context_t *ctx;

    tbx_construct_fn_static();
    signal(SIGINT, handler);
    signal(SIGTERM, handler);

    ctx = gop_mq_socket_context_new();
    check_handler(SIGINT, "SIGINT", "after making a context");
    check_handler(SIGTERM, "SIGTERM", "after making a context");
    gop_mq_socket_context_destroy(ctx);
    check_handler(SIGINT, "SIGINT", "after destroying it");
    check_handler(SIGTERM, "SIGTERM", "after destroying it");

    if (nwrong == 0) {
        printf("RESULT: PASS (0 wrong of %d)\n", nchecks);
    } else {
        printf("RESULT: FAIL (%d wrong of %d)\n", nwrong, nchecks);
    }
    return((nwrong == 0) ? 0 : 1);
}
