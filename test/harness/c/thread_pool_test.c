//** The thread pool in src/toolbox/thread_pool.c on its own, with no server.  This has its own versions of the APR thread
//** calls that count them, and can make a thread slow to exit, which the toolbox uses since the program exports its symbols.
//**   stop      Destroying pools while tasks are running, and threads are starting and exiting.  Every thread has to be
//**             joined by then.  ASan reports a thread using the pool after it's freed
//**   reuse     Bursts of tasks with a short break in between use the threads they have instead of making new ones
//**   shrink    Once lots of threads aren't needed they exit and release their memory, even if a steady light load keeps waking all of them up
//**   limit     The process never has many more threads than the pool's limit, even if they keep exiting and being replaced
//**   sched     Scheduled tasks always run, and tasks pushed after one get a thread each
//**   order     Tasks run by priority, and in the order they were pushed if it's the same
//**   nothread  Tasks pushed when a thread can't be started get them from tbx_thread_pool_retry() once they can be again.
//**             Those that couldn't be started release their memory
//** The program aborts if a case takes over 60 s.
//** usage: thread_pool_test [case]      Default: all the cases

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <dlfcn.h>
#include <errno.h>
#include <stdatomic.h>
#include <apr_general.h>
#include <apr_thread_proc.h>
#include <apr_time.h>
#include <tbx/thread_pool.h>

static int nwrong = 0, nchecks = 0;
#define CHECK(cond, ...) do { nchecks++; if (!(cond)) { nwrong++; printf("    WRONG  "); printf(__VA_ARGS__); printf("\n"); } } while (0)

static apr_pool_t *pool;
static atomic_int created, joined, detached, ran, no_threads, n_create, n_released;

//** Counts when the memory each apr_thread_create() call used is released
static apr_status_t released(void *arg) { atomic_fetch_add(&n_released, 1); return(APR_SUCCESS); }
static int slow_exit = 0;  //** us to wait before a thread exits or is detached

#define REAL(n) static _Atomic(__typeof__(n) *) real; if (!atomic_load(&real)) atomic_store(&real, dlsym(RTLD_NEXT, #n))
#define EXPORT __attribute__((visibility("default")))
EXPORT apr_status_t apr_thread_create(apr_thread_t **t, apr_threadattr_t *a, apr_thread_start_t fn, void *d, apr_pool_t *p)
{
    REAL(apr_thread_create);
    atomic_fetch_add(&n_create, 1);
    apr_pool_cleanup_register(p, NULL, released, apr_pool_cleanup_null);
    if (atomic_load(&no_threads)) return(EAGAIN);
    atomic_fetch_add(&created, 1);
    return(real(t, a, fn, d, p));
}
EXPORT apr_status_t apr_thread_join(apr_status_t *r, apr_thread_t *t)
{
    REAL(apr_thread_join);
    atomic_fetch_add(&joined, 1);
    return(real(r, t));
}
EXPORT apr_status_t apr_thread_detach(apr_thread_t *t)
{
    REAL(apr_thread_detach);
    atomic_fetch_add(&detached, 1);
    if (slow_exit) usleep(slow_exit);
    return(real(t));
}
//** This is apr_thread_exit().  Its return type depends on the APR version so it's defined using the symbol's name
EXPORT void my_thread_exit(apr_thread_t *t, apr_status_t r) __asm__("apr_thread_exit");
static void (*real_exit)(apr_thread_t *, apr_status_t);  //** Set before there are any threads
void my_thread_exit(apr_thread_t *t, apr_status_t r)
{
    if (slow_exit) usleep(slow_exit);
    real_exit(t, r);
    abort();
}

static void *APR_THREAD_FUNC task(apr_thread_t *t, void *arg)
{
    if (arg) usleep((long)arg);
    atomic_fetch_add(&ran, 1);
    return(NULL);
}
static void push(tbx_thread_pool_t *tp, long us) { tbx_thread_pool_push(tp, task, (void *)us, TBX_THREAD_TASK_PRIORITY_NORMAL, NULL); }

//** Waits up to 5 s for n tasks to have run
static int wait_ran(int n)
{
    int i;
    for (i=0; (i<50000) && (atomic_load(&ran) < n); i++) usleep(100);
    return(atomic_load(&ran) >= n);
}

//** The same settings gop_tp_context_create() uses
static tbx_thread_pool_t *pool_new(int n_min, int n_max)
{
    tbx_thread_pool_t *tp;
    atomic_store(&n_create, 0); atomic_store(&n_released, 0);
    atomic_store(&created, 0); atomic_store(&joined, 0); atomic_store(&detached, 0); atomic_store(&ran, 0);
    if (tbx_thread_pool_create(&tp, n_min, n_max, pool) != APR_SUCCESS) { printf("    WRONG  can't make a pool\n"); exit(1); }
    tbx_thread_pool_idle_wait_set(tp, apr_time_from_sec(1));
    tbx_thread_pool_threshold_set(tp, 0);
    return(tp);
}

//-------------------------------------------------------------------------
static void do_stop()
{
    tbx_thread_pool_t *tp;
    int i, r, slow, n, left = 0;

    for (slow=0; slow<2; slow++) {
        slow_exit = (slow) ? 5000 : 0;
        n = (slow) ? 60 : 1000;
        for (r=0; r<n; r++) {
            tp = pool_new(1, 8);
            for (i=0; i<8; i++) push(tp, (r%5)*50);
            if (r & 1) wait_ran(8);
            tbx_thread_pool_destroy(tp);
            left += atomic_load(&created) - atomic_load(&joined);
        }
        CHECK(left == 0, "%s%d pools destroyed: %d threads weren't joined", (slow) ? "slow exit, " : "", n, left);
        left = 0;
    }
    slow_exit = 0;
}

//-------------------------------------------------------------------------
static void do_reuse()
{
    tbx_thread_pool_t *tp = pool_new(1, 16);
    int i, r, ok = 1;

    for (r=1; (r<=400) && (ok); r++) {
        for (i=0; i<8; i++) push(tp, 500);
        ok = wait_ran(8*r);
        usleep(5000);
    }
    CHECK(ok, "%d of %d tasks ran", atomic_load(&ran), 8*(r-1));
    CHECK(atomic_load(&created) <= 40, "400 bursts of 8 tasks made %d threads", atomic_load(&created));
    tbx_thread_pool_destroy(tp);
    CHECK(atomic_load(&created) == atomic_load(&joined), "%d threads made and %d joined", atomic_load(&created), atomic_load(&joined));
}

//-------------------------------------------------------------------------
static int n_threads()
{
    char line[256];
    int n = 0;
    FILE *fd = fopen("/proc/self/status", "r");

    while (fgets(line, sizeof(line), fd)) if (sscanf(line, "Threads: %d", &n) == 1) break;
    fclose(fd);
    return(n);
}

static void do_limit()
{
    int base = n_threads();
    tbx_thread_pool_t *tp = pool_new(1, 32);
    int i, j, n, peak = 0;

    tbx_thread_pool_idle_wait_set(tp, 100);   //** They exit almost as soon as they're idle
    for (i=0; i<400; i++) {
        for (j=0; j<40; j++) push(tp, (j%7)*20);
        usleep((i%5)*100);
        n = n_threads() - base;
        if (n > peak) peak = n;
    }
    CHECK(wait_ran(400*40), "%d of %d tasks ran", atomic_load(&ran), 400*40);
    CHECK(peak <= 3*32, "a pool limited to 32 threads had %d", peak);
    tbx_thread_pool_destroy(tp);
}

//-------------------------------------------------------------------------
static void do_shrink()
{
    tbx_thread_pool_t *tp = pool_new(1, 64);
    apr_time_t end;
    int i, n, high;

    for (i=0; i<64; i++) push(tp, 100000);
    n = 64;
    CHECK(wait_ran(n), "%d of %d tasks ran", atomic_load(&ran), n);
    high = tbx_thread_pool_threads_count(tp);
    CHECK(high > 32, "64 slow tasks only used %d threads", high);
    for (end = apr_time_now() + apr_time_from_sec(4); apr_time_now() < end; n++) {
        push(tp, 0);
        usleep(1000);
    }
    i = tbx_thread_pool_threads_count(tp);
    CHECK(i <= 8, "a task every ms for 4 s still has %d of %d threads", i, high);
    i = atomic_load(&n_create) - atomic_load(&n_released);
    CHECK(i <= 12, "%d threads made, %d left, and %d still have memory", atomic_load(&n_create), (int)tbx_thread_pool_threads_count(tp), i);
    CHECK(wait_ran(n), "%d of %d tasks ran", atomic_load(&ran), n);
    tbx_thread_pool_destroy(tp);
}

//-------------------------------------------------------------------------
static void do_sched()
{
    tbx_thread_pool_t *tp = pool_new(0, 8);
    int i, r, ok;

    tbx_thread_pool_schedule(tp, task, NULL, 1000, NULL);
    CHECK(wait_ran(1), "a task scheduled on a pool with no threads didn't run");
    for (i=0; i<8; i++) { push(tp, 300000); usleep(5000); }
    CHECK(wait_ran(9), "%d of 9 tasks ran", atomic_load(&ran));
    i = tbx_thread_pool_threads_high_count(tp);
    CHECK(i == 8, "8 slow tasks after a scheduled one used %d threads", i);
    tbx_thread_pool_destroy(tp);

    tp = pool_new(1, 1);
    for (r=1, ok=1; (r<=20000) && (ok); r++) {
        tbx_thread_pool_schedule(tp, task, NULL, 1 + r%120, NULL);
        ok = wait_ran(r);
    }
    CHECK(ok, "task %d, scheduled for %d us later, hasn't run after 5 s", r-1, 1 + (r-1)%120);
    tbx_thread_pool_destroy(tp);
}

//-------------------------------------------------------------------------
static atomic_int hold_go, holding;
static int order[2000], n_order;
static void *APR_THREAD_FUNC hold_fn(apr_thread_t *t, void *arg) { atomic_store(&holding, 1); while (!atomic_load(&hold_go)) usleep(100); return(NULL); }
static void *APR_THREAD_FUNC order_fn(apr_thread_t *t, void *arg) { order[n_order++] = (int)(long)arg; atomic_fetch_add(&ran, 1); return(NULL); }

static void do_order()
{
    tbx_thread_pool_t *tp = pool_new(1, 1);
    int i, p[2000], bad = 0;
    unsigned int seed = 1;

    atomic_store(&hold_go, 0); atomic_store(&holding, 0); n_order = 0;
    tbx_thread_pool_push(tp, hold_fn, NULL, 255, NULL);
    while (!atomic_load(&holding)) usleep(100);
    for (i=0; i<2000; i++) {
        p[i] = rand_r(&seed) % 256;
        tbx_thread_pool_push(tp, order_fn, (void *)(long)i, p[i], NULL);
    }
    atomic_store(&hold_go, 1);
    CHECK(wait_ran(2000), "%d of 2000 tasks ran", atomic_load(&ran));
    tbx_thread_pool_destroy(tp);
    for (i=1; i<n_order; i++) {
        if ((p[order[i-1]] < p[order[i]]) || ((p[order[i-1]] == p[order[i]]) && (order[i-1] > order[i]))) bad++;
    }
    CHECK(bad == 0, "%d of 2000 tasks ran out of order", bad);
}

//-------------------------------------------------------------------------
static void do_nothread()
{
    tbx_thread_pool_t *tp = pool_new(1, 8);
    int i, err;

    CHECK(tbx_thread_pool_retry(tp) == APR_SUCCESS, "retry failed with nothing waiting");

    //** Use up the only thread
    atomic_store(&hold_go, 0); atomic_store(&holding, 0);
    tbx_thread_pool_push(tp, hold_fn, NULL, TBX_THREAD_TASK_PRIORITY_NORMAL, NULL);
    while (!atomic_load(&holding)) usleep(100);

    atomic_store(&no_threads, 1);
    for (i=0; i<3; i++) {
        err = tbx_thread_pool_push(tp, task, (void *)200000L, TBX_THREAD_TASK_PRIORITY_NORMAL, NULL);
        CHECK(err == EAGAIN, "push without a thread returned %d", err);
    }
    err = tbx_thread_pool_retry(tp);
    CHECK(err == EAGAIN, "retry without a thread returned %d", err);
    i = atomic_load(&n_create) - atomic_load(&n_released);
    CHECK(i == 1, "1 thread and %d that couldn't be started: %d still have memory", atomic_load(&n_create)-1, i);

    atomic_store(&no_threads, 0);
    err = tbx_thread_pool_retry(tp);
    CHECK(err == APR_SUCCESS, "retry returned %d when threads worked again", err);
    CHECK(wait_ran(3), "%d of 3 tasks ran", atomic_load(&ran));
    i = tbx_thread_pool_threads_high_count(tp);
    CHECK(i == 4, "a held task and 3 others used %d threads", i);
    atomic_store(&hold_go, 1);
    tbx_thread_pool_destroy(tp);
}

//-------------------------------------------------------------------------
static void on_alarm(int sig)
{
    static const char msg[] = "    WRONG  hung for 60 s\nRESULT thread_pool_test: FAIL (hung)\n";
    if (write(1, msg, sizeof(msg)-1)) {};
    _exit(1);
}

int main(int argc, char **argv)
{
    struct { const char *name; void (*fn)(); } c[] = { {"stop", do_stop}, {"reuse", do_reuse}, {"shrink", do_shrink}, {"limit", do_limit}, {"sched", do_sched}, {"order", do_order}, {"nothread", do_nothread} };
    int i, w, nc, nrun = 0;

    setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGALRM, on_alarm);
    real_exit = (void (*)(apr_thread_t *, apr_status_t))dlsym(RTLD_NEXT, "apr_thread_exit");
    apr_initialize();
    apr_pool_create(&pool, NULL);
    for (i=0; i<(int)(sizeof(c)/sizeof(c[0])); i++) {
        if ((argc > 1) && (strcmp(argv[1], c[i].name) != 0)) continue;
        w = nwrong; nc = nchecks; nrun++;
        alarm(60);
        c[i].fn();
        printf("  %-8s %d checks, %d wrong\n", c[i].name, nchecks - nc, nwrong - w);
    }
    if (nrun == 0) { printf("No case %s\n", argv[1]); return(2); }
    printf("RESULT thread_pool_test: %s (%d checks, %d wrong)\n", (nwrong) ? "FAIL" : "PASS", nchecks, nwrong);
    return((nwrong) ? 1 : 0);
}
