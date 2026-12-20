//** GOP ops and ques on their own, with no server.  The ops are dummies and thread pool tasks that count how many times
//** they ran and were freed.  Every op has to run and be freed exactly once unless noted.
//**   status    A task ending in any way but success has to fail its que, for ques of 1 and 3 tasks and a que in a que
//**   once      Waiting twice, waiting and starting, starting then gop_sync_exec(), threads all waiting on an op, and ops
//**             started or finished before being added to a que
//**   times     gop_time_*() on a dummy op and a que are 0, and the time slept for a thread pool op
//**   single    Ques with 1 task, which a wait runs directly: tasks added during the wait, several waiters, ques in
//**             ques, using the que again, and starting it during the wait
//**   destroy   gop_set_auto_destroy() turned off and on, gop_auto_destroy_exec() for ops, ques, ques in ques and an
//**             empty que
//**   timed     gop_waitany_timed() has to wait the full time if something else completes
//**   empty     Ques in a que that don't have any tasks, and waiting on one
//**   late      Callbacks added to something that's finished, and gop_get_next_finished() on an op
//**   coalesce  Ops coalesced with another get its status, times and byte count
//**   reset     An op used again after gop_reset() doesn't call its old callbacks
//**   race      A thread adding tasks while others start the que and wait on it
//**   started   Ques that are running, or finished, when they're added to a que, also with the parent started as they
//**             finish, and auto destroy parents
//**   freed     Ques that are running when they're added to a started que, with another thread freeing them as soon as they
//**             finish, ops that finish before the que they're in is started, and gop_auto_destroy_exec() on things running.  ASan reports any reuse
//**   full      Ques with more tasks than fit on their portal's que, which a single thread empties, started every way
//**             there is.  Submitting them can't hold a lock the thread needs to complete them
//**   claim     A task started, or waited on, by one thread as another starts the que it's in
//**   sub       Ques without tasks that are started, or waited on, by one thread as another starts the que they're in
//**   random    Random trees of ques and tasks, some added during the wait, already running or empty, against a model
//**   small     Several threads queueing lots of tasks on small thread pools.  The tasks start others, down to the most the
//**             pool allows, and wait on them every way there is.  They can't deadlock, use more threads than the pool
//**             has, or lose their overflow slot while running
//**   depth     Tasks nested past the pool's max depth don't write outside the stats
//**   shutdown  Tasks that start others, with and without waiting on them, as their thread pool is destroyed, and
//**             destroying one with tasks waiting.  All of them have to run
//**   fifo      Tasks waiting on a full thread pool run in the order they were started
//**   reuse     Tasks that are started, reset, and then run by the wait leave the thread pool's counts alone
//**   cycle     Creating and destroying the only thread pool more times than there are thread keys
//**   together  Threads creating and destroying the first thread pools at the same time
//**   nothread  When threads can't be started, starting a task doesn't wait, even if the caller has a lock the running
//**             tasks need, and a pool with all its threads waiting on queued tasks gets more once they can be
//**   restart   gop_shutdown() while a dummy op completes, then gop_init_opque_system() and using dummy ops again
//** The program aborts if a case takes over 60 s since a lost wakeup or a task that never runs hangs it.
//** usage: gop_test [seed [case]]      Defaults: seed 1, all the cases

#include <dlfcn.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <apr_thread_proc.h>
#include <apr_time.h>
#include <gop/gop.h>
#include <gop/opque.h>
#include <gop/callback.h>
#include <gop/portal.h>
#include <gop/tp.h>
#include <tbx/que.h>
#include <tbx/type_malloc.h>

static int nwrong = 0, nchecks = 0;
#define CHECK(cond, ...) do { nchecks++; if (!(cond)) { nwrong++; printf("    WRONG  "); printf(__VA_ARGS__); printf("\n"); } } while (0)

static uint64_t rs;
static uint64_t rnd(uint64_t n) { rs ^= rs << 13; rs ^= rs >> 7; rs ^= rs << 17; return(rs % n); }

static gop_thread_pool_context_t *tpc;

//** LStore uses this to make all its threads since the program exports its symbols
static atomic_int no_threads;
__attribute__((visibility("default"))) apr_status_t apr_thread_create(apr_thread_t **t, apr_threadattr_t *a, apr_thread_start_t fn, void *d, apr_pool_t *p)
{
    static _Atomic(__typeof__(apr_thread_create) *) real;
    if (!atomic_load(&real)) atomic_store(&real, dlsym(RTLD_NEXT, "apr_thread_create"));
    if (atomic_load(&no_threads)) return(EAGAIN);
    return(atomic_load(&real)(t, a, fn, d, p));
}
static int st[] = { OP_STATE_FAILURE, OP_STATE_RETRY, OP_STATE_DEAD, OP_STATE_TIMEOUT, OP_STATE_INVALID_HOST, OP_STATE_CANT_CONNECT, OP_STATE_ERROR };
static const char *st_name[] = { "FAILURE", "RETRY", "DEAD", "TIMEOUT", "INVALID_HOST", "CANT_CONNECT", "ERROR" };
#define N_ST 7

typedef struct { atomic_int runs, freed; int us, status; } task_t;

static gop_op_status_t task_fn(void *arg, int id)
{
    task_t *t = arg;
    gop_op_status_t s = { t->status, 0 };
    atomic_fetch_add(&t->runs, 1);
    if (t->us) usleep(t->us);
    return(s);
}
static void task_free(void *arg) { atomic_fetch_add(&((task_t *)arg)->freed, 1); }
static gop_op_generic_t *task(task_t *t, int us, int status)
{
    t->us = us; t->status = status;
    atomic_store(&t->runs, 0); atomic_store(&t->freed, 0);
    return(gop_tp_op_new(tpc, NULL, task_fn, t, task_free, 1));
}
static gop_op_generic_t *dummy(int status) { gop_op_status_t s = { status, 0 }; return(gop_dummy(s)); }

//** Waits up to 5 s for the counter to reach n and then a little longer in case it goes past it
static int settle(atomic_int *c, int n)
{
    int i;
    for (i=0; (i<5000) && (atomic_load(c) < n); i++) usleep(1000);
    usleep(20000);
    return(atomic_load(c));
}

static void *waitall_thread(void *g) { return((void *)(intptr_t)gop_waitall(g)); }
static void *waitany_thread(void *g) { return(gop_waitany(g)); }

//-------------------------------------------------------------------------
static void do_status()
{
    int i, j, n, pos, tp, err;
    gop_opque_t *q, *p;
    gop_op_status_t s;
    task_t t[3];

    for (i=0; i<N_ST; i++) {
        for (tp=0; tp<2; tp++) {
            for (n=1; n<=3; n+=2) {
                for (pos=0; pos<n; pos++) {
                    q = gop_opque_new();
                    for (j=0; j<n; j++) {
                        err = (j == pos) ? st[i] : OP_STATE_SUCCESS;
                        gop_opque_add(q, (tp) ? task(&t[j], 0, err) : dummy(err));
                    }
                    err = opque_waitall(q);
                    s = opque_get_status(q);
                    CHECK((err != OP_STATE_SUCCESS) && (s.op_status != OP_STATE_SUCCESS) && (gop_opque_tasks_failed(q) == 1),
                        "%s que of %d with task %d ending in %s: waitall=%d status=%d failed=%d", (tp) ? "tp" : "dummy", n, pos, st_name[i], err, s.op_status, gop_opque_tasks_failed(q));
                    gop_opque_free(q, OP_DESTROY);
                }
            }

            //** The failure is in the sub que
            p = gop_opque_new(); q = gop_opque_new();
            gop_opque_add(q, (tp) ? task(&t[0], 0, st[i]) : dummy(st[i]));
            gop_opque_add(q, (tp) ? task(&t[1], 0, OP_STATE_SUCCESS) : dummy(OP_STATE_SUCCESS));
            gop_opque_add(p, opque_get_gop(q));
            gop_opque_add(p, (tp) ? task(&t[2], 0, OP_STATE_SUCCESS) : dummy(OP_STATE_SUCCESS));
            err = opque_waitall(p);
            CHECK((err != OP_STATE_SUCCESS) && (gop_opque_tasks_failed(p) == 1), "%s sub que with a task ending in %s: waitall=%d failed=%d", (tp) ? "tp" : "dummy", st_name[i], err, gop_opque_tasks_failed(p));
            gop_opque_free(p, OP_DESTROY);

            //** A single op returns exactly what it ended with
            s = gop_sync_exec_status((tp) ? task(&t[0], 0, st[i]) : dummy(st[i]));
            CHECK(s.op_status == st[i], "%s op ending in %s: status=%d", (tp) ? "tp" : "dummy", st_name[i], s.op_status);
        }
    }

    q = gop_opque_new();
    for (j=0; j<3; j++) gop_opque_add(q, task(&t[j], 0, OP_STATE_SUCCESS));
    err = opque_waitall(q);
    CHECK((err == OP_STATE_SUCCESS) && (gop_opque_tasks_failed(q) == 0), "que of 3 that all worked: waitall=%d failed=%d", err, gop_opque_tasks_failed(q));
    gop_opque_free(q, OP_DESTROY);
}

//-------------------------------------------------------------------------
static void do_once()
{
    int i, k, err;
    gop_op_generic_t *g;
    gop_opque_t *q;
    gop_op_status_t s;
    task_t t, t2;
    pthread_t th[8];
    void *r;

    g = task(&t, 0, OP_STATE_SUCCESS); gop_waitall(g); gop_waitall(g); gop_waitany(g); gop_start_execution(g);
    CHECK(settle(&t.runs, 1) == 1, "waitall twice, waitany, and start: ran %d times", t.runs); gop_free(g, OP_DESTROY);

    g = task(&t, 0, OP_STATE_SUCCESS); gop_waitany(g); gop_start_execution(g); gop_start_execution(g);
    CHECK(settle(&t.runs, 1) == 1, "waitany and start twice: ran %d times", t.runs); gop_free(g, OP_DESTROY);
    CHECK(t.freed == 1, "waitany and start twice: freed %d times", t.freed);

    for (k=0; k<2; k++) {  //** An op that's running and then one that's finished
        g = task(&t, 50000, OP_STATE_TIMEOUT); gop_start_execution(g); if (k) settle(&t.runs, 1), usleep(60000);
        err = gop_sync_exec(g);
        CHECK((settle(&t.freed, 1) == 1) && (t.runs == 1) && (err == OP_STATE_TIMEOUT), "start then gop_sync_exec: ran %d times, freed %d, status=%d", t.runs, t.freed, err);
        g = task(&t, 50000, OP_STATE_TIMEOUT); gop_start_execution(g); if (k) settle(&t.runs, 1), usleep(60000);
        s = gop_sync_exec_status(g);
        CHECK((settle(&t.freed, 1) == 1) && (t.runs == 1) && (s.op_status == OP_STATE_TIMEOUT), "start then gop_sync_exec_status: ran %d times, freed %d, status=%d", t.runs, t.freed, s.op_status);
    }

    for (k=0; k<50; k++) {
        g = task(&t, 1000, OP_STATE_DEAD);
        for (i=0; i<8; i++) pthread_create(&th[i], NULL, waitall_thread, g);
        for (err=0, i=0; i<8; i++) { pthread_join(th[i], &r); if ((intptr_t)r != OP_STATE_DEAD) err++; }
        CHECK((t.runs == 1) && (err == 0), "8 threads waiting on an op: ran %d times, %d got the wrong status", t.runs, err);
        gop_free(g, OP_DESTROY);
    }

    for (k=0; k<8; k++) {  //** bit 0: finished, 1: the que was already started, 2: another task is in the que
        q = gop_opque_new();
        if (k & 2) opque_start_execution(q);
        g = task(&t, 20000, OP_STATE_TIMEOUT);
        if (k & 1) { gop_waitall(g); } else { gop_start_execution(g); }
        if (k & 4) gop_opque_add(q, task(&t2, 0, OP_STATE_SUCCESS));
        gop_opque_add(q, g);
        err = opque_waitall(q);
        CHECK((settle(&t.runs, 1) == 1) && (err != OP_STATE_SUCCESS) && (gop_opque_tasks_failed(q) == 1) && (gop_opque_tasks_finished(q) == ((k & 4) ? 2 : 1)),
            "%s op added to a%s que%s: ran %d times, waitall=%d failed=%d finished=%d", (k & 1) ? "finished" : "running", (k & 2) ? " started" : "n unstarted",
            (k & 4) ? " with another task" : "", t.runs, err, gop_opque_tasks_failed(q), gop_opque_tasks_finished(q));
        gop_opque_free(q, OP_DESTROY);
        CHECK(t.freed == 1, "op started before it was added: freed %d times", t.freed);
    }
}

//-------------------------------------------------------------------------
static void do_times()
{
    gop_op_generic_t *g;
    gop_opque_t *q;
    apr_time_t dt;
    task_t t;

    g = dummy(OP_STATE_SUCCESS); gop_waitall(g);
    CHECK((gop_time_exec(g) == 0) && (gop_time_start(g) == 0) && (gop_time_end(g) == 0), "dummy op's times aren't 0");
    gop_free(g, OP_DESTROY);
    q = gop_opque_new(); gop_opque_add(q, task(&t, 1000, OP_STATE_SUCCESS)); opque_waitall(q); g = opque_get_gop(q);
    CHECK((gop_time_exec(g) == 0) && (gop_time_start(g) == 0) && (gop_time_end(g) == 0), "que's times aren't 0");
    gop_opque_free(q, OP_DESTROY);
    g = task(&t, 50000, OP_STATE_SUCCESS); gop_waitall(g); dt = gop_time_exec(g);
    CHECK((dt >= 50000) && (dt == gop_time_end(g) - gop_time_start(g)), "op sleeping 50 ms: exec time=%ld us", (long)dt);
    gop_free(g, OP_DESTROY);
}

//-------------------------------------------------------------------------
typedef struct { gop_opque_t *q; task_t *t; int us, start; } adder_t;
static void *adder_thread(void *arg)
{
    adder_t *a = arg;
    usleep(50000);  //** The wait is running the 1st task by now
    if (a->start) opque_start_execution(a->q);
    if (a->t) gop_opque_add(a->q, task(a->t, a->us, OP_STATE_TIMEOUT));
    return(NULL);
}

static void do_single()
{
    int i, n, err;
    gop_opque_t *q, *p, *pp;
    gop_op_generic_t *g, *g2;
    task_t t, t2;
    adder_t a;
    pthread_t th, w[4];
    void *r;

    //** A task added during the wait outlasts the 1st one
    q = gop_opque_new(); gop_opque_add(q, task(&t, 150000, OP_STATE_SUCCESS));
    a = (adder_t){ q, &t2, 250000, 0 }; pthread_create(&th, NULL, adder_thread, &a);
    err = opque_waitall(q); n = gop_opque_tasks_left(q);
    CHECK((n == 0) && (err != OP_STATE_SUCCESS), "task added during waitall: %d left, waitall=%d", n, err);
    pthread_join(th, NULL); opque_waitall(q);
    CHECK((t.runs == 1) && (t2.runs == 1), "task added during waitall: ran %d and %d times", t.runs, t2.runs);
    gop_opque_free(q, OP_DESTROY);

    q = gop_opque_new(); gop_opque_add(q, task(&t, 150000, OP_STATE_SUCCESS));
    a = (adder_t){ q, &t2, 0, 0 }; pthread_create(&th, NULL, adder_thread, &a);
    g = opque_waitany(q); g2 = opque_waitany(q); pthread_join(th, NULL);
    CHECK((g) && (g2) && (g != g2) && (opque_waitany(q) == NULL), "task added during waitany: got %p %p", g, g2);
    if (g) gop_free(g, OP_DESTROY);
    if (g2) gop_free(g2, OP_DESTROY);
    CHECK((t.runs == 1) && (t2.runs == 1) && (t.freed == 1) && (t2.freed == 1), "task added during waitany: ran %d and %d times", t.runs, t2.runs);
    gop_opque_free(q, OP_DESTROY);

    //** Only one waiter can get the task
    q = gop_opque_new(); gop_opque_add(q, task(&t, 100000, OP_STATE_SUCCESS));
    for (i=0; i<4; i++) pthread_create(&w[i], NULL, waitany_thread, opque_get_gop(q));
    for (n=0, i=0; i<4; i++) { pthread_join(w[i], &r); if (r) { n++; gop_free(r, OP_DESTROY); } }
    CHECK((n == 1) && (t.runs == 1) && (t.freed == 1), "4 threads in waitany: %d got the task, ran %d times, freed %d", n, t.runs, t.freed);
    CHECK(opque_waitany(q) == NULL, "waitany with nothing left isn't NULL");
    gop_opque_free(q, OP_DESTROY);

    //** 3 ques deep, for waitall and then waitany
    for (i=0; i<2; i++) {
        pp = gop_opque_new(); p = gop_opque_new(); q = gop_opque_new();
        gop_opque_add(q, task(&t, 1000, OP_STATE_TIMEOUT)); gop_opque_add(p, opque_get_gop(q)); gop_opque_add(pp, opque_get_gop(p));
        if (i) { g = opque_waitany(pp); CHECK(g == opque_get_gop(p), "3 ques deep: waitany got %p not %p", g, opque_get_gop(p)); if (g) gop_free(g, OP_DESTROY); }
        err = opque_waitall(pp);
        CHECK((t.runs == 1) && (err != OP_STATE_SUCCESS) && (gop_opque_tasks_failed(pp) == 1), "3 ques deep: ran %d times, waitall=%d failed=%d", t.runs, err, gop_opque_tasks_failed(pp));
        gop_opque_free(pp, OP_DESTROY);
        CHECK(t.freed == 1, "3 ques deep: freed %d times", t.freed);
    }

    //** Used again: the next task is held until the que is started or waited on, unless it was started during the wait
    for (i=0; i<2; i++) {
        q = gop_opque_new(); gop_opque_add(q, task(&t, 100000, OP_STATE_SUCCESS));
        a = (adder_t){ q, NULL, 0, i }; pthread_create(&th, NULL, adder_thread, &a);
        opque_waitall(q); pthread_join(th, NULL);
        gop_opque_add(q, task(&t2, 0, OP_STATE_SUCCESS));
        n = settle(&t2.runs, i);
        CHECK(n == i, "que used again, %s during the wait: the next task ran %d times before waiting", (i) ? "started" : "not started", n);
        err = opque_waitall(q);
        CHECK((err == OP_STATE_SUCCESS) && (t2.runs == 1) && (gop_opque_tasks_finished(q) == 2), "que used again: waitall=%d ran %d times finished=%d", err, t2.runs, gop_opque_tasks_finished(q));
        gop_opque_free(q, OP_DESTROY);
    }
}

//-------------------------------------------------------------------------
static void do_destroy()
{
    int i, j, n, sub;
    gop_op_generic_t *g;
    gop_opque_t *q, *p;
    task_t t[8];

    g = task(&t[0], 0, OP_STATE_SUCCESS); gop_waitall(g); gop_set_auto_destroy(g, 0);
    CHECK(t[0].freed == 0, "auto destroy turned off on a finished op: freed %d times", t[0].freed);
    if (t[0].freed == 0) gop_set_auto_destroy(g, 1);
    CHECK(t[0].freed == 1, "auto destroy turned on on a finished op: freed %d times", t[0].freed);

    g = task(&t[0], 1000, OP_STATE_SUCCESS); gop_auto_destroy_exec(g);
    CHECK((settle(&t[0].freed, 1) == 1) && (t[0].runs == 1), "gop_auto_destroy_exec() on an op: ran %d times, freed %d", t[0].runs, t[0].freed);
    gop_auto_destroy_exec(dummy(OP_STATE_FAILURE));
    gop_auto_destroy_exec(opque_get_gop(gop_opque_new()));  //** ASan reports these if they're leaked

    for (i=0; i<60; i++) {
        n = 1 + i % 8;
        sub = (i / 8) % 4;  //** 0 = a que, 1 = with half in a sub que, 2 = the sub que is also auto destroy, 3 = turned on when it's finished
        q = gop_opque_new(); p = (sub == 1 || sub == 2) ? gop_opque_new() : NULL;
        if (sub == 2) gop_set_auto_destroy(opque_get_gop(p), 1);
        for (j=0; j<n; j++) gop_opque_add(((p) && (2*j < n)) ? p : q, task(&t[j], 100*(i % 5), (j == 0) ? OP_STATE_TIMEOUT : OP_STATE_SUCCESS));
        if (p) gop_opque_add(q, opque_get_gop(p));
        if (sub == 3) { opque_waitall(q); gop_set_auto_destroy(opque_get_gop(q), 1); } else { gop_auto_destroy_exec(opque_get_gop(q)); }
        for (j=0; j<n; j++) {
            if (settle(&t[j].freed, 1) != 1 || t[j].runs != 1) break;
        }
        CHECK(j == n, "auto destroy que of %d, kind %d: task %d ran %d times, freed %d", n, sub, j, t[j % 8].runs, t[j % 8].freed);
    }
}

//-------------------------------------------------------------------------
static void do_timed()
{
    gop_opque_t *q;
    gop_op_generic_t *g;
    apr_time_t start, dt;
    task_t t, t2;

    //** The auto destroy task wakes the waiter but never goes on the finished list
    q = gop_opque_new(); gop_opque_add(q, task(&t, 1500000, OP_STATE_SUCCESS));
    g = task(&t2, 100000, OP_STATE_SUCCESS); gop_set_auto_destroy(g, 1); gop_opque_add(q, g);
    start = apr_time_now(); g = gop_waitany_timed(opque_get_gop(q), 1); dt = apr_time_now() - start;
    CHECK((g == NULL) && (dt >= 1000000) && (dt < 1400000), "1 s wait with only an auto destroy task finishing: got %p after %ld us", g, (long)dt);
    g = gop_waitany_timed(opque_get_gop(q), 10); dt = apr_time_now() - start;
    CHECK((g) && (dt < 5000000), "10 s wait for a task with 0.5 s left: got %p after %ld us", g, (long)dt);
    if (g) gop_free(g, OP_DESTROY);
    start = apr_time_now(); g = gop_waitany_timed(opque_get_gop(q), 5); dt = apr_time_now() - start;
    CHECK((g == NULL) && (dt < 1000000), "5 s wait with nothing left: got %p after %ld us", g, (long)dt);
    gop_opque_free(q, OP_DESTROY);

    g = task(&t, 200000, OP_STATE_SUCCESS);
    CHECK(gop_waitany_timed(g, 0) == NULL, "0 s wait on an op got it");
    CHECK(gop_waitany_timed(g, 10) == g, "10 s wait on an op didn't get it");
    CHECK(t.runs == 1, "timed waits: ran %d times", t.runs);
    gop_free(g, OP_DESTROY);
}

//-------------------------------------------------------------------------
static atomic_int n_cb;
static void count_cb(void *arg, int mode) { atomic_fetch_add(&n_cb, 1); }

static void do_empty()
{
    int k, n, err, want, depth;
    gop_opque_t *p, *q, *q2, *top;
    gop_op_generic_t *g;
    gop_callback_t *cb;
    task_t t;

    for (k=0; k<256; k++) {  //** bit 0: with a task, 1: 2 empty ques, 2: the empty que is in another que, 3: it's auto destroy, 4: already started, 5: added to a running que, 6: waitany, 7: auto destroy parent
        atomic_store(&n_cb, 0);
        p = gop_opque_new(); want = 1; depth = (k & 4) ? 1 : 0;
        if (k & 32) opque_start_execution(p);
        if (k & 1) { gop_opque_add(p, task(&t, 200, OP_STATE_SUCCESS)); want++; }
        q = gop_opque_new();
        tbx_type_malloc(cb, gop_callback_t, 1); gop_cb_set(cb, count_cb, NULL); opque_callback_append(q, cb);
        if (k & 8) gop_set_auto_destroy(opque_get_gop(q), 1);
        if (k & 16) opque_start_execution(q);
        top = q;
        if (depth) { top = gop_opque_new(); gop_opque_add(top, opque_get_gop(q)); }
        if (k & 128) gop_set_auto_destroy(opque_get_gop(p), 1);
        if ((k & 128) && (k & 32)) {  //** It could be finished, and gone, as soon as something's added so just add the 1
            if (k & 1) { gop_opque_free(top, OP_DESTROY); settle(&t.freed, 1); continue; }
            gop_opque_add(p, opque_get_gop(top));
        } else {
            gop_opque_add(p, opque_get_gop(top));
            if (k & 2) { q2 = gop_opque_new(); gop_opque_add(p, opque_get_gop(q2)); want++; }
            if (k & 128) {
                opque_start_execution(p);
            } else {
                if ((!depth) && (k & 8)) want--;
                if (k & 64) {
                    for (n=0; (g = opque_waitany(p)) != NULL; n++) gop_free(g, OP_DESTROY);
                    CHECK(n == want, "empty sub que, setup %d: waitany returned %d tasks, should be %d", k, n, want);
                }
                err = opque_waitall(p);
                CHECK((err == OP_STATE_SUCCESS) && (gop_opque_tasks_left(p) == 0) && ((k & 64) || (gop_opque_tasks_finished(p) == want)), "empty sub que, setup %d: waitall=%d left=%d finished=%d, should be %d",
                    k, err, gop_opque_tasks_left(p), gop_opque_tasks_finished(p), want);
                opque_waitall(p);
                gop_opque_free(p, OP_DESTROY);
            }
        }
        n = settle(&n_cb, 1);
        CHECK(n == 1, "empty sub que, setup %d: its callback ran %d times", k, n);
        if (k & 1) CHECK((settle(&t.freed, 1) == 1) && (t.runs == 1), "empty sub que, setup %d: the task ran %d times, freed %d", k, t.runs, t.freed);
    }

    //** Waiting on the sub que directly after it's finished can't finish it again
    p = gop_opque_new(); q = gop_opque_new(); gop_opque_add(p, opque_get_gop(q)); gop_opque_add(p, task(&t, 100000, OP_STATE_SUCCESS));
    opque_start_execution(p); opque_waitall(q); opque_start_execution(q);
    CHECK(gop_opque_tasks_left(p) == 1, "waiting on an empty sub que: %d left", gop_opque_tasks_left(p));
    opque_waitall(p); CHECK(t.runs == 1, "waiting on an empty sub que: the parent's wait returned early");
    gop_opque_free(p, OP_DESTROY);

    //** Waiting on a que that never had any tasks works, and a failure after that still counts
    {
        gop_opque_t *e = gop_opque_new();
        int a = opque_waitall(e), c = gop_get_status(opque_get_gop(e)).op_status, d;
        gop_opque_add(e, dummy(OP_STATE_FAILURE));
        d = opque_waitall(e);
        gop_opque_free(e, OP_DESTROY);
        CHECK((a == OP_STATE_SUCCESS) && (c == OP_STATE_SUCCESS), "waiting on an empty que: waitall=%d status=%d", a, c);
        CHECK(d == OP_STATE_FAILURE, "a failed task added to a que after waiting on it empty: %d", d);
        a = gop_sync_exec_status(opque_get_gop(gop_opque_new())).op_status;
        CHECK(a == OP_STATE_SUCCESS, "gop_sync_exec_status() on an empty que: %d", a);
    }
}

//-------------------------------------------------------------------------
static void do_late()
{
    int k;
    gop_callback_t *cb;
    gop_op_generic_t *g;
    gop_opque_t *q;
    task_t t;

    for (k=0; k<2; k++) {
        atomic_store(&n_cb, 0);
        q = gop_opque_new(); g = opque_get_gop(q);
        if (k) { gop_opque_add(q, task(&t, 50000, OP_STATE_SUCCESS)); } else { gop_opque_free(q, OP_DESTROY); g = task(&t, 50000, OP_STATE_SUCCESS); }
        tbx_type_malloc(cb, gop_callback_t, 1); gop_cb_set(cb, count_cb, NULL); gop_callback_append(g, cb);
        CHECK(n_cb == 0, "callback on %s that isn't finished: ran %d times", (k) ? "a que" : "an op", n_cb);
        gop_start_execution(g);
        CHECK(gop_get_next_finished(g) == NULL, "%s that isn't finished: next finished isn't NULL", (k) ? "que" : "op");
        gop_waitall(g);
        CHECK(n_cb == 1, "callback on %s: ran %d times", (k) ? "a que" : "an op", n_cb);
        tbx_type_malloc(cb, gop_callback_t, 1); gop_cb_set(cb, count_cb, NULL); gop_callback_append(g, cb);
        CHECK(n_cb == 2, "callback added to %s that's finished: ran %d times", (k) ? "a que" : "an op", n_cb - 1);
        if (k == 0) {
            CHECK(gop_get_next_finished(g) == g, "finished op isn't returned by next finished");
            CHECK(gop_get_next_finished(g) == NULL, "finished op is returned twice by next finished");
            gop_reset(g); gop_waitall(g);
            CHECK(gop_get_next_finished(g) == g, "op used again isn't returned by next finished");
        }
        gop_free(g, OP_DESTROY);
    }
}

//-------------------------------------------------------------------------
static void do_coalesce()
{
    int i, n;
    gop_op_generic_t *g[5];
    gop_opque_t *q;
    task_t t[5];
    gop_op_status_t s = { OP_STATE_TIMEOUT, 7 };

    q = gop_opque_new();
    for (i=0; i<5; i++) { g[i] = task(&t[i], 0, OP_STATE_SUCCESS); g[i]->base.started_execution = 1; gop_opque_add(q, g[i]); }  //** Never submitted
    g[0]->op->cmd.coalesced_ops = tbx_stack_new();
    for (i=1; i<5; i++) tbx_stack_push(g[0]->op->cmd.coalesced_ops, g[i]);
    g[0]->op->cmd.start_time = 1000; g[0]->op->cmd.end_time = 6000; g[0]->op->cmd.io_bytes = 12345;
    gop_mark_completed(g[0], s);
    opque_waitall(q);
    for (n=0, i=0; i<5; i++) {
        if ((gop_time_start(g[i]) == 1000) && (gop_time_end(g[i]) == 6000) && (gop_time_exec(g[i]) == 5000) && (gop_time_bytes(g[i]) == 12345) && (gop_get_status(g[i]).op_status == OP_STATE_TIMEOUT) && (gop_get_status(g[i]).error_code == 7)) n++;
    }
    CHECK((n == 5) && (gop_opque_tasks_failed(q) == 5), "coalesced ops: %d of 5 have the right times, size and status, %d failed", n, gop_opque_tasks_failed(q));
    tbx_stack_free(g[0]->op->cmd.coalesced_ops, 0); g[0]->op->cmd.coalesced_ops = NULL;
    gop_opque_free(q, OP_DESTROY);

    g[0] = dummy(OP_STATE_SUCCESS); CHECK(gop_time_bytes(g[0]) == 0, "dummy op's bytes aren't 0"); gop_free(g[0], OP_DESTROY);
    g[0] = task(&t[0], 0, OP_STATE_SUCCESS); CHECK(gop_time_bytes(g[0]) == 0, "task's bytes aren't 0"); gop_free(g[0], OP_DESTROY);
}

//-------------------------------------------------------------------------
static void do_reset()
{
    gop_callback_t *cb;
    gop_op_generic_t *g;
    task_t t;

    atomic_store(&n_cb, 0);
    g = task(&t, 0, OP_STATE_SUCCESS);
    tbx_type_malloc(cb, gop_callback_t, 1); gop_cb_set(cb, count_cb, NULL); gop_callback_append(g, cb);
    gop_waitall(g); gop_reset(g); gop_waitall(g);
    CHECK((t.runs == 2) && (n_cb == 1), "op run, reset, and run: ran %d times, %d callbacks", t.runs, n_cb);
    gop_free(g, OP_DESTROY);
}

//-------------------------------------------------------------------------
#define N_RACE 6
typedef struct { gop_opque_t *q; pthread_barrier_t *b; task_t *t; } race_t;
static void *race_add(void *arg)
{
    race_t *r = arg; int i;
    pthread_barrier_wait(r->b);
    for (i=1; i<N_RACE; i++) gop_opque_add(r->q, task(&r->t[i], 0, OP_STATE_SUCCESS));
    return(NULL);
}
static void *race_start(void *arg) { race_t *r = arg; pthread_barrier_wait(r->b); opque_start_execution(r->q); return(NULL); }
static void *race_wait(void *arg) { race_t *r = arg; pthread_barrier_wait(r->b); opque_waitall(r->q); return(NULL); }

static void do_race()
{
    int i, k, bad, err, total;
    gop_opque_t *q;
    task_t t[N_RACE];
    pthread_barrier_t b;
    pthread_t th[4];
    race_t r;

    bad = 0; total = 0;
    for (k=0; k<3000; k++) {
        q = gop_opque_new(); gop_opque_add(q, task(&t[0], 0, OP_STATE_SUCCESS));
        for (i=1; i<N_RACE; i++) { atomic_store(&t[i].runs, 0); atomic_store(&t[i].freed, 0); }
        pthread_barrier_init(&b, NULL, 4);
        r = (race_t){ q, &b, t };
        pthread_create(&th[0], NULL, race_add, &r); pthread_create(&th[1], NULL, (k & 1) ? race_start : race_wait, &r);
        pthread_create(&th[2], NULL, race_wait, &r); pthread_create(&th[3], NULL, race_wait, &r);
        for (i=0; i<4; i++) pthread_join(th[i], NULL);
        err = opque_waitall(q);
        total = gop_opque_tasks_finished(q);
        if ((err != OP_STATE_SUCCESS) || (total != N_RACE)) bad++;
        gop_opque_free(q, OP_DESTROY);
        for (i=0; i<N_RACE; i++) if ((t[i].runs != 1) || (t[i].freed != 1)) { bad++; break; }
        pthread_barrier_destroy(&b);
        if (bad) break;
    }
    CHECK(bad == 0, "adding while starting and waiting: round %d finished %d of %d tasks, task %d ran %d times", k, total, N_RACE, i % N_RACE, t[i % N_RACE].runs);
}

//-------------------------------------------------------------------------
static void do_started()
{
    int i, k, n, err, kind;
    gop_opque_t *p, *q, *pp;
    task_t t[4];

    for (k=0; k<20000; k++) {
        kind = k % 4;  //** 0 = running, 1 = finished with a failure, 2 = running and an auto destroy parent, 3 = finished and the parent is also in a que
        p = gop_opque_new(); q = gop_opque_new(); pp = (kind == 3) ? gop_opque_new() : NULL;
        for (i=0; i<3; i++) gop_opque_add(q, task(&t[i], 0, ((kind == 1) && (i == 1)) ? OP_STATE_TIMEOUT : OP_STATE_SUCCESS));
        opque_start_execution(q);
        if (kind & 1) opque_waitall(q);
        gop_opque_add(p, opque_get_gop(q));
        atomic_store(&t[3].runs, 1); atomic_store(&t[3].freed, 1);
        if (k & 4) gop_opque_add(p, task(&t[3], 0, OP_STATE_SUCCESS));
        if (pp) gop_opque_add(pp, opque_get_gop(p));
        if (kind == 2) {
            gop_auto_destroy_exec(opque_get_gop(p));
            for (i=0; i<4; i++) for (n=0; (n<20000) && (atomic_load(&t[i].freed) == 0); n++) usleep(50);
        } else {
            opque_start_execution((pp) ? pp : p);
            err = opque_waitall((pp) ? pp : p); n = gop_opque_tasks_failed((pp) ? pp : p);
            if ((n != (kind == 1)) || ((err == OP_STATE_SUCCESS) != (kind != 1))) { CHECK(0, "que started before it was added, kind %d round %d: waitall=%d failed=%d", kind, k, err, n); return; }
            gop_opque_free((pp) ? pp : p, OP_DESTROY);
        }
        for (i=0; i<4; i++) if ((t[i].runs != 1) || (t[i].freed != 1)) { CHECK(0, "que started before it was added, kind %d round %d: task %d ran %d times, freed %d", kind, k, i, t[i].runs, t[i].freed); return; }
    }
    CHECK(1, "unused");

    //** A finished que as the only thing in an auto destroy que that's running
    for (k=0; k<2; k++) {
        p = gop_opque_new(); q = gop_opque_new();
        gop_opque_add(q, task(&t[0], 0, OP_STATE_SUCCESS)); opque_waitall(q);
        gop_set_auto_destroy(opque_get_gop(p), 1); if (k) opque_start_execution(p);
        gop_opque_add(p, opque_get_gop(q));
        CHECK(t[0].freed == 1, "finished que added to a%s auto destroy que: freed %d times", (k) ? " started" : "n", t[0].freed);
    }
}

//-------------------------------------------------------------------------
static void *free_thread(void *arg)
{
    gop_op_generic_t *g = arg, *gop;
    while ((gop = gop_waitany(g)) != NULL) gop_free(gop, OP_DESTROY);
    return(NULL);
}
static void do_freed()
{
    enum { N = 4000 };
    static task_t t[2], a[N];
    gop_opque_t *p, *s;
    gop_op_generic_t *g;
    pthread_t th;
    int i, bad = 0;

    for (i=0; i<N; i++) {
        p = gop_opque_new();
        gop_opque_add(p, task(&t[0], 300, OP_STATE_SUCCESS));  //** Keeps the parent going
        opque_start_execution(p);
        pthread_create(&th, NULL, free_thread, opque_get_gop(p));
        s = gop_opque_new();
        g = task(&t[1], rnd(40), OP_STATE_SUCCESS);
        if (rnd(2)) {  //** Either the que's started or just the task in it
            gop_opque_add(s, g); opque_start_execution(s);
        } else {
            gop_start_execution(g); gop_opque_add(s, g);
        }
        gop_opque_add(p, opque_get_gop(s));
        pthread_join(th, NULL);
        opque_waitall(p);  //** The thread quits early if the parent ran out of tasks before the que was added
        gop_opque_free(p, OP_DESTROY);
        if ((atomic_load(&t[0].runs) != 1) || (atomic_load(&t[0].freed) != 1) || (atomic_load(&t[1].runs) != 1) || (atomic_load(&t[1].freed) != 1)) bad++;
    }
    CHECK(bad == 0, "a running que added to a started que: %d of %d didn't run and get freed once", bad, N);

    //** An op, and one in a que, that's started and finishes before the que it's in is started
    for (i=0, bad=0; i<4; i++) {
        p = gop_opque_new();
        g = task(&t[0], (i & 1) ? 2000 : 0, OP_STATE_SUCCESS);
        if (i & 1) gop_start_execution(g);
        s = NULL;
        if (i & 2) { s = gop_opque_new(); gop_opque_add(s, g); }
        gop_opque_add(p, task(&t[1], 0, OP_STATE_SUCCESS));
        gop_opque_add(p, (s) ? opque_get_gop(s) : g);
        if ((i & 1) == 0) gop_start_execution(g);
        settle(&t[0].runs, 1);
        if (gop_tasks_finished(opque_get_gop(p)) != 1) bad++;
        if (gop_waitall(opque_get_gop(p)) != OP_STATE_SUCCESS) bad++;
        gop_opque_free(p, OP_DESTROY);
        if ((atomic_load(&t[0].runs) != 1) || (atomic_load(&t[0].freed) != 1) || (atomic_load(&t[1].runs) != 1) || (atomic_load(&t[1].freed) != 1)) bad++;

        //** The same but freed without starting the que
        p = gop_opque_new();
        g = task(&t[0], (i & 1) ? 2000 : 0, OP_STATE_SUCCESS);
        if (i & 1) gop_start_execution(g);
        s = NULL;
        if (i & 2) { s = gop_opque_new(); gop_opque_add(s, g); }
        gop_opque_add(p, (s) ? opque_get_gop(s) : g);
        if ((i & 1) == 0) gop_start_execution(g);
        settle(&t[0].runs, 1);
        gop_opque_free(p, OP_DESTROY);
        if ((atomic_load(&t[0].runs) != 1) || (atomic_load(&t[0].freed) != 1)) bad++;
    }
    CHECK(bad == 0, "an op that finishes before its que is started: %d wrong", bad);

    for (i=0; i<N; i++) {
        g = task(&a[i], rnd(40), OP_STATE_SUCCESS);
        if (i % 2) { s = gop_opque_new(); gop_opque_add(s, g); g = opque_get_gop(s); }
        gop_start_execution(g);
        gop_auto_destroy_exec(g);
    }
    for (i=0, bad=0; i<N; i++) {
        int k;
        for (k=0; (k<5000) && (atomic_load(&a[i].freed) == 0); k++) usleep(1000);
        if ((atomic_load(&a[i].runs) != 1) || (atomic_load(&a[i].freed) != 1)) bad++;
    }
    CHECK(bad == 0, "gop_auto_destroy_exec() on something running: %d of %d didn't run and get freed once", bad, N);
}

//** The tasks know how deep they really are.  Those made ahead of time by the main thread are "given" to another task to run
typedef struct { int lvl, max; unsigned int seed; gop_op_generic_t *gop, *given; } small_t;
static atomic_int small_made, small_ran, small_slot, small_deep, small_live, small_live_max;
static gop_op_status_t small_fn(void *arg, int id);
static void small_free(void *arg) { tbx_free(arg); }

static gop_op_generic_t *small_op(int lvl, int max, unsigned int seed, gop_op_generic_t *given)
{
    small_t *s;
    tbx_type_malloc_clear(s, small_t, 1);
    s->lvl = lvl; s->max = max; s->seed = seed; s->given = given;
    s->gop = gop_tp_op_new(tpc, NULL, small_fn, s, small_free, 1);
    atomic_fetch_add(&small_made, 1);
    return(s->gop);
}

static gop_op_status_t small_fn(void *arg, int id)
{
    small_t *s = arg;
    gop_thread_pool_op_t *op = gop_get_tp(s->gop);
    gop_op_generic_t *c[3], *g;
    gop_opque_t *q;
    unsigned int seed = s->seed;
    int i, n, how, slot = op->overflow_slot, mine;

    n = atomic_fetch_add(&small_live, 1) + 1;
    if (n > atomic_load(&small_live_max)) atomic_store(&small_live_max, n);
    if (op->depth > s->max) atomic_fetch_add(&small_deep, 1);
    mine = (slot >= 0) ? (__atomic_load_n(&tpc->overflow_running_depth[slot], __ATOMIC_SEQ_CST) == op->depth) : 0;
    if (rand_r(&seed) % 4 == 0) usleep(rand_r(&seed) % 100);

    if (s->given) {    //** Either hand it further down or start it here.  It has 1 level below it
        if (s->lvl < s->max-2) {
            g = small_op(s->lvl+1, s->max, rand_r(&seed), s->given);
        } else {
            g = s->given;
        }
        if (rand_r(&seed) & 1) gop_start_execution(g);
        gop_waitall(g);
        gop_free(g, OP_DESTROY);
    } else if (s->lvl < s->max) {
        n = 1 + rand_r(&seed) % 3;
        how = rand_r(&seed) % 5;
        for (i=0; i<n; i++) c[i] = small_op(s->lvl+1, s->max, rand_r(&seed), NULL);
        if (how == 0) {          //** Start them all and then wait
            for (i=0; i<n; i++) gop_start_execution(c[i]);
            for (i=0; i<n; i++) { gop_waitall(c[i]); gop_free(c[i], OP_DESTROY); }
        } else if (how == 1) {   //** One at a time, run by this thread
            for (i=0; i<n; i++) gop_sync_exec(c[i]);
        } else if (how < 4) {    //** In a que
            q = gop_opque_new();
            for (i=0; i<n; i++) gop_opque_add(q, c[i]);
            if (how == 2) opque_start_execution(q);
            opque_waitall(q);
            gop_opque_free(q, OP_DESTROY);
        } else {                 //** Don't wait on them.  This thread can end up running them
            for (i=0; i<n; i++) { gop_set_auto_destroy(c[i], 1); gop_start_execution(c[i]); }
        }
    }

    if ((mine) && (__atomic_load_n(&tpc->overflow_running_depth[slot], __ATOMIC_SEQ_CST) != op->depth)) atomic_fetch_add(&small_slot, 1);
    atomic_fetch_sub(&small_live, 1);
    atomic_fetch_add(&small_ran, 1);
    return(gop_success_status);
}

typedef struct { gop_op_generic_t **g; int n; } small_thread_t;
static void *small_thread(void *arg)
{
    small_thread_t *t = arg;
    int i;
    for (i=0; i<t->n; i++) gop_start_execution(t->g[i]);
    for (i=0; i<t->n; i++) { gop_waitall(t->g[i]); gop_free(t->g[i], OP_DESTROY); }
    return(NULL);
}

static void do_small()
{
    static const int cfg[][2] = { {1, 3}, {5, 4}, {6, 5}, {8, 6}, {12, 4}, {20, 10} };  //** Max threads and depth
    gop_thread_pool_context_t *tpc_main = tpc;
    gop_op_generic_t *g[4][100];
    small_thread_t t[4];
    pthread_t th[4];
    int i, j, k, r, max, used;

    for (k=0; k<6; k++) {
        max = (cfg[k][1] > 6) ? 6 : cfg[k][1];  //** Don't let the number of tasks explode
        tpc = gop_tp_context_create("small", 1, cfg[k][0], cfg[k][1]);
        atomic_store(&small_made, 0); atomic_store(&small_ran, 0); atomic_store(&small_slot, 0); atomic_store(&small_deep, 0);
        atomic_store(&small_live_max, 0);
        for (r=0; r<4; r++) {
            alarm(60);
            for (i=0; i<4; i++) {
                for (j=0; j<100; j++) {
                    g[i][j] = ((j % 4 == 0) && (max > 2)) ? small_op(1, max, rnd(1<<30), small_op(max-1, max, rnd(1<<30), NULL)) :
                        small_op(1 + ((r & 1) ? rnd(max) : 0), max, rnd(1<<30), NULL);
                }
                t[i].g = g[i]; t[i].n = 100;
                pthread_create(&th[i], NULL, small_thread, &t[i]);
            }
            for (i=0; i<4; i++) pthread_join(th[i], NULL);
            for (i=0; (i<30000) && ((atomic_load(&small_ran) < atomic_load(&small_made)) || (tbx_atomic_get(tpc->n_running) != 0)); i++) usleep(1000);
        }
        CHECK(atomic_load(&small_ran) == atomic_load(&small_made), "pool of %d depth %d: %d of %d tasks ran", cfg[k][0], cfg[k][1], atomic_load(&small_ran), atomic_load(&small_made));
        CHECK(atomic_load(&small_slot) == 0, "pool of %d depth %d: %d overflow slots cleared while in use", cfg[k][0], cfg[k][1], atomic_load(&small_slot));
        CHECK(atomic_load(&small_deep) == 0, "pool of %d depth %d: %d tasks deeper than they should be", cfg[k][0], cfg[k][1], atomic_load(&small_deep));
        CHECK((tbx_atomic_get(tpc->n_running) == 0) && (tbx_atomic_get(tpc->n_overflow) == 0), "pool of %d depth %d: %ld running and %ld waiting when done",
            cfg[k][0], cfg[k][1], (long)tbx_atomic_get(tpc->n_running), (long)tbx_atomic_get(tpc->n_overflow));
        for (i=0, used=0; i<tpc->recursion_depth; i++) used += (tpc->overflow_running_depth[i] != -1);
        CHECK(used == 0, "pool of %d depth %d: %d overflow slots still used when done", cfg[k][0], cfg[k][1], used);
        CHECK(tbx_atomic_get(tpc->n_overflow_total) > 0, "pool of %d depth %d never filled up", cfg[k][0], cfg[k][1]);
        i = tbx_thread_pool_threads_high_count(tpc->tp);
        CHECK(i <= tpc->max_threads, "pool of %d depth %d: used %d threads with a max of %d", cfg[k][0], cfg[k][1], i, tpc->max_threads);
        gop_tp_context_destroy(tpc);
    }
    tpc = tpc_main;
}

//-------------------------------------------------------------------------
static gop_op_status_t nest_fn(void *arg, int id)
{
    intptr_t n = (intptr_t)arg;
    gop_op_generic_t *g;

    if (n > 0) {
        g = gop_tp_op_new(tpc, NULL, nest_fn, (void *)(n-1), NULL, 1);
        gop_start_execution(g);
        gop_waitall(g);
        gop_free(g, OP_DESTROY);
    }
    atomic_fetch_add(&small_ran, 1);
    return(gop_success_status);
}

static void do_depth()
{
    gop_thread_pool_context_t *tpc_main = tpc;
    gop_op_generic_t *g;
    int64_t total = 0;
    int i;

    tpc = gop_tp_context_create("depth", 1, 40, 3);
    atomic_store(&small_ran, 0);
    g = gop_tp_op_new(tpc, NULL, nest_fn, (void *)19, NULL, 1);
    gop_start_execution(g);
    gop_waitall(g);
    gop_free(g, OP_DESTROY);
    CHECK(atomic_load(&small_ran) == 20, "%d of 20 nested tasks ran", atomic_load(&small_ran));
    for (i=0; i<tpc->recursion_depth; i++) total += tbx_atomic_get(tpc->depth_total[i]);
    CHECK(total <= 20, "20 nested tasks counted as %ld", (long)total);
    gop_tp_context_destroy(tpc);
    tpc = tpc_main;
}

//-------------------------------------------------------------------------
static gop_op_generic_t *shut_gop;
static atomic_int shut_running;
static gop_op_status_t shut_fn(void *arg, int id)
{
    atomic_store(&shut_running, 1);
    usleep(100000);
    gop_start_execution(shut_gop);
    if (arg) gop_waitall(shut_gop);
    return(gop_success_status);
}

static void do_shutdown()
{
    gop_thread_pool_context_t *tpc_main = tpc;
    gop_op_generic_t *g;
    task_t t, many[200];
    int i, n;

    for (i=0; i<4; i++) {
        tpc = gop_tp_context_create("shutdown", 1, 10, 3);
        atomic_store(&shut_running, 0);
        shut_gop = task(&t, 0, OP_STATE_SUCCESS);
        g = gop_tp_op_new(tpc, NULL, shut_fn, (void *)(intptr_t)(i & 1), NULL, 1);
        gop_start_execution(g);
        while (!atomic_load(&shut_running)) usleep(100);
        gop_tp_context_destroy(tpc);
        gop_waitall(g);
        gop_free(g, OP_DESTROY);
        CHECK(atomic_load(&t.runs) == 1, "task started during the destroy%s ran %d times", (i & 1) ? " and waited on" : "", atomic_load(&t.runs));
        gop_free(shut_gop, OP_DESTROY);
    }

    tpc = gop_tp_context_create("shutdown", 1, 8, 3);
    for (i=0; i<200; i++) { g = task(&many[i], 500, OP_STATE_SUCCESS); gop_set_auto_destroy(g, 1); gop_start_execution(g); }
    gop_tp_context_destroy(tpc);
    for (i=0, n=0; i<200; i++) n += ((atomic_load(&many[i].runs) == 1) && (atomic_load(&many[i].freed) == 1));
    CHECK(n == 200, "%d of 200 tasks ran before the destroy finished", n);
    tpc = tpc_main;
}

//-------------------------------------------------------------------------
static atomic_int fifo_go, fifo_n;
static int fifo_order[400];
static gop_op_status_t fifo_fn(void *arg, int id)
{
    intptr_t n = (intptr_t)arg;
    if (n < 0) {
        while (!atomic_load(&fifo_go)) usleep(100);
    } else {
        fifo_order[n] = atomic_fetch_add(&fifo_n, 1);
        usleep(50);
    }
    return(gop_success_status);
}

static void do_fifo()
{
    gop_thread_pool_context_t *tpc_main = tpc;
    gop_op_generic_t *g[402];
    int i, total = 0;

    //** This runs 1 at a time plus 1 from the overflow ops.  The first 2 block it until everything's waiting
    tpc = gop_tp_context_create("fifo", 1, 4, 3);
    atomic_store(&fifo_go, 0); atomic_store(&fifo_n, 0);
    for (i=0; i<402; i++) {
        g[i] = gop_tp_op_new(tpc, NULL, fifo_fn, (void *)(intptr_t)(i-2), NULL, 1);
        gop_start_execution(g[i]);
    }
    CHECK(tbx_atomic_get(tpc->n_overflow) == 400, "%ld of 400 tasks waiting", (long)tbx_atomic_get(tpc->n_overflow));
    atomic_store(&fifo_go, 1);
    for (i=0; i<402; i++) { gop_waitall(g[i]); gop_free(g[i], OP_DESTROY); }
    for (i=0; i<400; i++) total += abs(fifo_order[i] - i);
    CHECK(total < 400*20, "400 waiting tasks ran %d places out of order on average", total/400);  //** It's 200 if they're backwards
    gop_tp_context_destroy(tpc);
    tpc = tpc_main;
}

//-------------------------------------------------------------------------
static void do_reuse()
{
    gop_thread_pool_context_t *tpc_main = tpc;
    gop_op_generic_t *g;
    task_t t;
    int i, bad = 0;

    tpc = gop_tp_context_create("reuse", 1, 8, 3);
    for (i=0; i<200; i++) {
        g = task(&t, 0, OP_STATE_SUCCESS);
        gop_start_execution(g); gop_waitall(g);
        gop_reset(g); gop_waitall(g);
        gop_reset(g); gop_start_execution(g); gop_waitall(g);
        gop_free(g, OP_DESTROY);
        if ((t.runs != 3) || (t.freed != 1)) bad++;
    }
    CHECK(bad == 0, "%d of 200 reused tasks didn't run 3 times", bad);
    for (i=0; (i<5000) && (tbx_atomic_get(tpc->n_running) != 0); i++) usleep(1000);
    CHECK(tbx_atomic_get(tpc->n_running) == 0, "%ld running after everything's finished", (long)tbx_atomic_get(tpc->n_running));
    gop_tp_context_destroy(tpc);
    tpc = tpc_main;
}

//-------------------------------------------------------------------------
static void do_cycle()
{
    gop_op_generic_t *g;
    task_t t;
    int i, n = 0;

    gop_tp_context_destroy(tpc);
    for (i=0; i<1100; i++) {
        tpc = gop_tp_context_create("cycle", 1, 8, 3);
        g = task(&t, 0, OP_STATE_SUCCESS);
        gop_start_execution(g); gop_waitall(g); gop_free(g, OP_DESTROY);
        n += t.runs;
        gop_tp_context_destroy(tpc);
    }
    CHECK(n == 1100, "%d of 1100 tasks ran", n);
    tpc = gop_tp_context_create("gop_test", 2, 16, 4);
}

//-------------------------------------------------------------------------
static pthread_barrier_t tog_b;
static void *tog_thread(void *arg)
{
    gop_thread_pool_context_t *tp;
    gop_op_generic_t *g;
    intptr_t n = 0;
    task_t t;
    int i;

    for (i=0; i<300; i++) {
        pthread_barrier_wait(&tog_b);
        tp = gop_tp_context_create("together", 1, 8, 3);
        t.us = 0; t.status = OP_STATE_SUCCESS; atomic_store(&t.runs, 0); atomic_store(&t.freed, 0);
        g = gop_tp_op_new(tp, NULL, task_fn, &t, task_free, 1);
        gop_start_execution(g); gop_waitall(g); gop_free(g, OP_DESTROY);
        n += atomic_load(&t.runs);
        if (i & 1) pthread_barrier_wait(&tog_b);   //** Also destroy some while others are still being created
        gop_tp_context_destroy(tp);
    }
    return((void *)n);
}

static void do_together()
{
    pthread_t th[4];
    void *v;
    int i, n = 0;

    gop_tp_context_destroy(tpc);
    pthread_barrier_init(&tog_b, NULL, 4);
    for (i=0; i<4; i++) pthread_create(&th[i], NULL, tog_thread, NULL);
    for (i=0; i<4; i++) { pthread_join(th[i], &v); n += (intptr_t)v; }
    pthread_barrier_destroy(&tog_b);
    CHECK(n == 1200, "%d of 1200 tasks ran", n);
    tpc = gop_tp_context_create("gop_test", 2, 16, 4);
}

//-------------------------------------------------------------------------
static pthread_mutex_t not_lock = PTHREAD_MUTEX_INITIALIZER;
static atomic_int not_up, not_go;
static gop_op_status_t not_lock_fn(void *arg, int id)
{
    atomic_store(&not_up, 1);
    while (!atomic_load(&not_go)) usleep(100);
    pthread_mutex_lock(&not_lock);
    pthread_mutex_unlock(&not_lock);
    return(gop_success_status);
}

static gop_op_status_t not_wait_fn(void *arg, int id)
{
    gop_op_generic_t *g = task(arg, 0, OP_STATE_SUCCESS);

    atomic_store(&not_up, 1);
    while (!atomic_load(&not_go)) usleep(100);
    gop_start_execution(g);
    gop_waitall(g);
    gop_free(g, OP_DESTROY);
    return(gop_success_status);
}

static void do_nothread()
{
    gop_thread_pool_context_t *tpc_main = tpc;
    gop_op_generic_t *g, *g2;
    apr_time_t dt;
    task_t t;
    int i;

    //** Start a task with a lock the only thread needs
    tpc = gop_tp_context_create("nothread", 1, 20, 3);
    atomic_store(&not_up, 0); atomic_store(&not_go, 0);
    g = gop_tp_op_new(tpc, NULL, not_lock_fn, NULL, NULL, 1);
    gop_start_execution(g);
    while (!atomic_load(&not_up)) usleep(100);
    pthread_mutex_lock(&not_lock);
    atomic_store(&not_go, 1);
    atomic_store(&no_threads, 1);
    g2 = task(&t, 0, OP_STATE_SUCCESS);
    dt = apr_time_now();
    gop_start_execution(g2);
    dt = apr_time_now() - dt;
    pthread_mutex_unlock(&not_lock);
    CHECK(dt < 1000000, "starting a task without a thread for it took %ld ms", (long)dt/1000);
    gop_waitall(g); gop_free(g, OP_DESTROY);
    gop_waitall(g2); gop_free(g2, OP_DESTROY);
    CHECK(atomic_load(&t.runs) == 1, "task started without a thread ran %d times", atomic_load(&t.runs));
    gop_tp_context_destroy(tpc);   //** It may still be trying to get threads
    atomic_store(&no_threads, 0);

    //** The only thread waits on a task that needs another one
    for (i=0; i<3; i++) {
        tpc = gop_tp_context_create("nothread", 1, 20, 3);
        atomic_store(&not_up, 0); atomic_store(&not_go, 0);
        g = gop_tp_op_new(tpc, NULL, not_wait_fn, &t, NULL, 1);
        gop_start_execution(g);
        while (!atomic_load(&not_up)) usleep(100);
        atomic_store(&no_threads, 1);
        atomic_store(&not_go, 1);
        usleep(200000);
        CHECK(atomic_load(&t.runs) == 0, "the task waited on ran without a thread for it");
        atomic_store(&no_threads, 0);
        gop_waitall(g); gop_free(g, OP_DESTROY);
        CHECK(atomic_load(&t.runs) == 1, "the task waited on ran %d times", atomic_load(&t.runs));
        gop_tp_context_destroy(tpc);
    }
    tpc = tpc_main;
}

//-------------------------------------------------------------------------
static void slow_cb(void *arg, int mode) { atomic_fetch_add(&n_cb, 1); usleep(50000); }
static void do_restart()
{
    int k;
    gop_callback_t *cb;
    gop_op_generic_t *g;

    gop_tp_context_destroy(tpc);
    for (k=0; k<5; k++) {
        atomic_store(&n_cb, 0);
        g = dummy(OP_STATE_SUCCESS);
        tbx_type_malloc(cb, gop_callback_t, 1); gop_cb_set(cb, slow_cb, NULL); gop_callback_append(g, cb);
        gop_set_auto_destroy(g, 1);
        gop_start_execution(g);
        if (k) settle(&n_cb, 1);   //** Shut down while the op is completing, except for the 1st which is right after submitting
        gop_shutdown();
        CHECK(n_cb == 1, "shutdown with a dummy op: its callback ran %d times", n_cb);
        gop_init_opque_system();
        CHECK(gop_sync_exec(dummy(OP_STATE_DEAD)) == OP_STATE_DEAD, "dummy op after a restart");
    }
    tpc = gop_tp_context_create("gop_test", 2, 16, 4);
}

//-------------------------------------------------------------------------
//** A portal with room for 4 ops that a single thread completes.  The ops are dummies that count how many times they were
//** executed in their private pointer.  Only the 1st one completes them.
static tbx_que_t *port_que;
static void port_submit(void *arg, gop_op_generic_t *gop)
{
    if (atomic_fetch_add((atomic_int *)gop_get_private(gop), 1) == 0) tbx_que_put(port_que, &gop, TBX_QUE_BLOCK);
}
static void *port_exec(void *arg, gop_op_generic_t *gop)
{
    if (atomic_fetch_add((atomic_int *)gop_get_private(gop), 1) == 0) gop_mark_completed(gop, gop_success_status);
    return(NULL);
}
static void *port_thread(void *arg)
{
    gop_op_generic_t *gop;
    while (tbx_que_get(port_que, &gop, TBX_QUE_BLOCK) == 0) gop_mark_completed(gop, gop_success_status);
    return(NULL);
}
static gop_portal_fn_t port_fn = { .submit = port_submit };
static gop_portal_fn_t port_direct_fn = { .submit = port_submit, .sync_exec = port_exec };
static gop_op_generic_t *port_op(gop_portal_context_t *pc, atomic_int *runs)
{
    gop_op_generic_t *gop = dummy(OP_STATE_SUCCESS);
    atomic_store(runs, 0);
    gop->base.pc = pc;
    gop_set_private(gop, runs);
    return(gop);
}

#define N_FULL 100
static void do_full()
{
    static const char *how[] = { "gop_start_execution()", "gop_waitall()", "gop_waitany()", "gop_waitany_timed()", "gop_auto_destroy_exec()", "adding it to a started que" };
    static atomic_int runs[N_FULL];
    gop_portal_context_t *pc = gop_hp_context_create(&port_fn, "gop_test_full");
    gop_op_generic_t *g;
    gop_opque_t *q, *sub, *p;
    pthread_t th;
    int i, h, deep, bad, err;

    port_que = tbx_que_create(4, sizeof(gop_op_generic_t *));
    pthread_create(&th, NULL, port_thread, NULL);
    for (h=0; h<6; h++) {
        for (deep=0; deep<2; deep++) {  //** With deep the 2nd half of the tasks are in a sub que
            q = gop_opque_new(); sub = (deep) ? gop_opque_new() : q; p = NULL;
            for (i=0; i<N_FULL; i++) gop_opque_add((i < N_FULL/2) ? q : sub, port_op(pc, &runs[i]));
            if (deep) gop_opque_add(q, opque_get_gop(sub));

            err = OP_STATE_SUCCESS;
            if (h == 0) {
                opque_start_execution(q);
                err = opque_waitall(q);
            } else if (h == 1) {
                err = opque_waitall(q);
            } else if (h == 2) {
                while ((g = opque_waitany(q)) != NULL) gop_free(g, OP_DESTROY);
            } else if (h == 3) {
                while ((g = gop_waitany_timed(opque_get_gop(q), 30)) != NULL) gop_free(g, OP_DESTROY);
            } else if (h == 4) {
                n_cb = 0;
                gop_callback_t *cb;
                tbx_type_malloc(cb, gop_callback_t, 1);
                gop_cb_set(cb, count_cb, NULL);
                opque_callback_append(q, cb);
                gop_auto_destroy_exec(opque_get_gop(q));
                q = NULL;
                CHECK(settle(&n_cb, 1) == 1, "full que started with %s: deep=%d it finished %d times", how[h], deep, atomic_load(&n_cb));
            } else {
                p = gop_opque_new();
                opque_start_execution(p);
                gop_opque_add(p, opque_get_gop(q));
                err = opque_waitall(p);
                q = p;
            }
            for (i=0, bad=0; i<N_FULL; i++) if (atomic_load(&runs[i]) != 1) bad++;
            CHECK((err == OP_STATE_SUCCESS) && (bad == 0), "full que started with %s: deep=%d err=%d, %d tasks didn't run once", how[h], deep, err, bad);
            if (q) gop_opque_free(q, OP_DESTROY);
        }
    }
    tbx_que_set_finished(port_que);
    pthread_join(th, NULL);
    tbx_que_destroy(port_que);
    gop_hp_context_destroy(pc);
}

//-------------------------------------------------------------------------
//** The other thread spins on the round number to start the task at the same time as the que
#define N_CLAIM 40000
typedef struct { atomic_int round, done; gop_op_generic_t *gop; } claim_t;
static void *claim_thread(void *arg)
{
    claim_t *c = arg;
    int r;

    for (r=1; r<=N_CLAIM; r++) {
        while (atomic_load(&c->round) < r) {}
        if (r & 1) { gop_start_execution(c->gop); } else { gop_waitall(c->gop); }
        atomic_store(&c->done, r);
    }
    return(NULL);
}

static void do_claim()
{
    gop_portal_context_t *pc[2] = { gop_hp_context_create(&port_fn, "gop_test_claim"), gop_hp_context_create(&port_direct_fn, "gop_test_claim_direct") };
    pthread_t th, pth;
    gop_opque_t *q;
    claim_t c;
    atomic_int runs;
    volatile int k;
    int r, delay, nbad = 0;

    memset(&c, 0, sizeof(c));
    port_que = tbx_que_create(4, sizeof(gop_op_generic_t *));
    pthread_create(&pth, NULL, port_thread, NULL);
    pthread_create(&th, NULL, claim_thread, &c);
    for (r=1; r<=N_CLAIM; r++) {
        q = gop_opque_new();
        c.gop = port_op(pc[(r/4) & 1], &runs);
        gop_opque_add(q, c.gop);
        delay = rnd(1500);
        atomic_store(&c.round, r);
        for (k=0; k<delay; k++) {}
        if (r & 2) opque_start_execution(q);
        opque_waitall(q);
        while (atomic_load(&c.done) < r) {}
        if (atomic_load(&runs) != 1) nbad++;
        gop_opque_free(q, OP_DESTROY);
    }
    CHECK(nbad == 0, "a task started on its own as its que starts: %d of %d ran more than once", nbad, N_CLAIM);
    pthread_join(th, NULL);
    tbx_que_set_finished(port_que);
    pthread_join(pth, NULL);
    tbx_que_destroy(port_que);
    for (r=0; r<2; r++) gop_hp_context_destroy(pc[r]);
}

//-------------------------------------------------------------------------
#define N_SUB 40000
static void *sub_thread(void *arg)
{
    claim_t *c = arg;
    int r;
    volatile int k;

    for (r=1; r<=N_SUB; r++) {
        while (atomic_load(&c->round) < r) {}
        if (c->gop == NULL) break;
        for (k=0; k<(r*7)%600; k++) {}
        if (r & 1) { gop_start_execution(c->gop); } else { gop_waitall(c->gop); }
        atomic_store(&c->done, r);
    }
    return(NULL);
}

static void do_sub()
{
    pthread_t th;
    gop_opque_t *q, *sub[3];
    claim_t c;
    int i, r, left = 0;

    memset(&c, 0, sizeof(c));
    pthread_create(&th, NULL, sub_thread, &c);
    for (r=1; r<=N_SUB; r++) {
        q = gop_opque_new();
        for (i=0; i<3; i++) {
            sub[i] = gop_opque_new();
            gop_opque_add(q, opque_get_gop(sub[i]));
        }
        c.gop = opque_get_gop(sub[rnd(3)]);
        atomic_store(&c.round, r);
        opque_start_execution(q);
        while (atomic_load(&c.done) < r) {}
        for (i=0; (i<20000) && ((left = gop_opque_tasks_left(q)) > 0); i++) usleep(100);
        if (left > 0) {  //** It's never going to finish so leave it
            c.gop = NULL;
            atomic_store(&c.round, r+1);
            break;
        }
        gop_opque_free(q, OP_DESTROY);
    }
    CHECK(left == 0, "an empty que started on its own as the que it's in starts: round %d still has %d of 3 left", r, left);
    pthread_join(th, NULL);
}

//-------------------------------------------------------------------------
//** Makes a que with n tasks or sub ques.  Returns 1 if any of it fails
#define MAX_TREE 200
static task_t tree_task[MAX_TREE];
static int n_tree;
static int tree_fill(gop_opque_t *q, int depth, int *n_failed)
{
    int i, n, s, nf, bad = 0;
    gop_opque_t *c;
    gop_op_generic_t *g;

    n = 1 + ((rnd(2)) ? 0 : rnd(5));
    if ((depth > 0) && (rnd(8) == 0)) n = 0;
    *n_failed = 0;
    for (i=0; i<n; i++) {
        if ((depth < 3) && (rnd(3) == 0)) {
            c = gop_opque_new();
            s = tree_fill(c, depth+1, &nf);
            if (rnd(6) == 0) opque_start_execution(c);
            gop_opque_add(q, opque_get_gop(c));
        } else {
            s = (rnd(6) == 0) ? 1 : 0;
            if ((rnd(5) == 0) || (n_tree == MAX_TREE)) {
                g = dummy((s) ? st[rnd(N_ST)] : OP_STATE_SUCCESS);
            } else {
                g = task(&tree_task[n_tree], rnd(300), (s) ? st[rnd(N_ST)] : OP_STATE_SUCCESS);
                n_tree++;
            }
            if (rnd(6) == 0) gop_start_execution(g);
            gop_opque_add(q, g);
        }
        if (s) { (*n_failed)++; bad = 1; }
    }
    return(bad);
}

static void do_random()
{
    int i, k, bad, nf, nf2, want, err, n, how;
    gop_opque_t *q;
    gop_op_generic_t *g;

    for (k=0; k<1500; k++) {
        q = gop_opque_new(); n_tree = 0;
        how = rnd(4);
        if (how == 3) opque_start_execution(q);
        want = tree_fill(q, 0, &nf);
        if (how == 1) opque_start_execution(q);
        if (how == 2) {  //** Collect one and then add more
            g = opque_waitany(q);
            if (g) gop_free(g, OP_DESTROY);
            want |= tree_fill(q, 0, &nf2); nf += nf2;
            while ((rnd(4)) && ((g = opque_waitany(q)) != NULL)) gop_free(g, OP_DESTROY);
        }
        err = opque_waitall(q);
        n = gop_opque_tasks_failed(q);
        bad = ((n != nf) || ((err != OP_STATE_SUCCESS) != want) || (gop_opque_tasks_left(q) != 0));
        gop_opque_free(q, OP_DESTROY);
        for (i=0; i<n_tree; i++) if ((tree_task[i].runs != 1) || (tree_task[i].freed != 1)) break;
        CHECK((!bad) && (i == n_tree), "tree %d (mode %d): waitall=%d failed=%d, should be %d, %d of %d tasks ran and were freed once", k, how, err, n, nf, i, n_tree);
        if ((bad) || (i < n_tree)) break;
    }
}

//-------------------------------------------------------------------------
static void on_alarm(int sig)
{
    static const char msg[] = "    WRONG  hung for 60 s\nRESULT gop_test: FAIL (hung)\n";
    if (write(1, msg, sizeof(msg)-1)) {};
    _exit(1);
}

int main(int argc, char **argv)
{
    struct { const char *name; void (*fn)(); } c[] = { {"status", do_status}, {"once", do_once}, {"times", do_times}, {"single", do_single},
        {"destroy", do_destroy}, {"timed", do_timed}, {"empty", do_empty}, {"late", do_late},
        {"coalesce", do_coalesce}, {"reset", do_reset}, {"race", do_race},
        {"started", do_started}, {"freed", do_freed}, {"full", do_full}, {"claim", do_claim}, {"sub", do_sub}, {"random", do_random}, {"small", do_small},
        {"depth", do_depth}, {"shutdown", do_shutdown}, {"fifo", do_fifo}, {"reuse", do_reuse}, {"cycle", do_cycle}, {"together", do_together}, {"nothread", do_nothread},
        {"restart", do_restart} };
    int i, w, nc, nrun = 0;

    setvbuf(stdout, NULL, _IOLBF, 0);
    rs = (argc > 1) ? strtoull(argv[1], NULL, 10) : 1;
    if (rs == 0) rs = 1;
    signal(SIGALRM, on_alarm);
    gop_init_opque_system();
    tpc = gop_tp_context_create("gop_test", 2, 16, 4);
    for (i=0; i<(int)(sizeof(c)/sizeof(c[0])); i++) {
        if ((argc > 2) && (strcmp(argv[2], c[i].name) != 0)) continue;
        w = nwrong; nc = nchecks; nrun++;
        alarm(60);
        c[i].fn();
        printf("  %-8s %d checks, %d wrong\n", c[i].name, nchecks - nc, nwrong - w);
    }
    alarm(60);
    gop_tp_context_destroy(tpc);
    gop_shutdown();
    if (nrun == 0) { printf("No case %s\n", argv[2]); return(2); }
    printf("RESULT gop_test: %s (%d checks, %d wrong)\n", (nwrong) ? "FAIL" : "PASS", nchecks, nwrong);
    return((nwrong) ? 1 : 0);
}
