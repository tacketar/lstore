/*
   Copyright 2016 Vanderbilt University

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>
#include <apr_general.h>
#include <apr_time.h>
#include <tbx/que.h>

//** Checks the que in src/toolbox/que.c with no server: the order objects come out in, bulk puts and gets doing what
//** fits, finished ques, threads waiting with TBX_QUE_BLOCK, the way lio_fs_closedir() stops its readdir thread, and
//** timed waits.  Prints "  WRONG  ..." for each failed check, then RESULT: PASS|FAIL (n wrong of N).  It takes a
//** few seconds.  A TBX_QUE_BLOCK wait has to last past 123 s to be told from a timed one, and a que over 2GB needs
//** that much memory, so neither is checked here.

static int n_checks = 0;
static int n_wrong = 0;

//*******************************************************************************
// check - Counts the check and prints it if it failed
//*******************************************************************************

static void check(int ok, const char *fmt, ...)
{
    va_list args;

    n_checks++;
    if (ok) return;

    n_wrong++;
    printf("  WRONG  ");
    va_start(args, fmt);
    vprintf(fmt, args);
    va_end(args);
    printf("\n");
}

//*******************************************************************************

static double since(apr_time_t t)
{
    return((double)(apr_time_now() - t) / 1000000.0);
}

//*******************************************************************************
// A put or get in its own thread
//*******************************************************************************

typedef struct {
    tbx_que_t *q;
    int value;      //** What the put puts or what the get got
    apr_time_t dt;
    int rc;
    int done;
} op_t;

static void *put_thread(void *arg)
{
    op_t *op = (op_t *)arg;

    op->rc = tbx_que_put(op->q, &(op->value), op->dt);
    __atomic_store_n(&(op->done), 1, __ATOMIC_SEQ_CST);
    return(NULL);
}

static void *get_thread(void *arg)
{
    op_t *op = (op_t *)arg;

    op->rc = tbx_que_get(op->q, &(op->value), op->dt);
    __atomic_store_n(&(op->done), 1, __ATOMIC_SEQ_CST);
    return(NULL);
}

//*******************************************************************************
// wait_done - Waits up to secs for the op to finish.  Returns 1 if it did.
//*******************************************************************************

static int wait_done(op_t *op, double secs)
{
    apr_time_t t = apr_time_now();

    while (__atomic_load_n(&(op->done), __ATOMIC_SEQ_CST) == 0) {
        if (since(t) > secs) return(0);
        usleep(10000);
    }
    return(1);
}

//*******************************************************************************
// unstick - Gets a thread still waiting on the que going so it can be joined.  The que is marked finished and
//     an object is taken out.  If that doesn't do it the test can't go on.
//*******************************************************************************

static void unstick(op_t *op, pthread_t th)
{
    int v;

    if (__atomic_load_n(&(op->done), __ATOMIC_SEQ_CST) == 0) {
        tbx_que_set_finished(op->q);
        tbx_que_get(op->q, &v, 0);
        if (wait_done(op, 5) == 0) {
            printf("  WRONG  a thread is still waiting on the que, so the test stops here\n");
            printf("RESULT: FAIL (%d wrong of %d)\n", n_wrong+1, n_checks+1);
            _exit(1);
        }
    }
    pthread_join(th, NULL);
}

//*******************************************************************************
// order_test - Objects come out in the order they went in, also when the slots wrap around.  Bulk puts put what
//     fits and bulk gets get what's there.  With objects NULL a get counts without taking anything and a put
//     adds nothing.
//*******************************************************************************

static void order_test(void)
{
    tbx_que_t *q = tbx_que_create(4, sizeof(int));
    int in[6] = { 1, 2, 3, 4, 5, 6 };
    int out[10];
    int i, n, v;
    apr_time_t t;

    n = tbx_que_bulk_put(q, 3, in, 0);
    check(n == 3, "order: a bulk put of 3 into an empty que of 4 returned %d", n);
    for (i=0; i<2; i++) {
        v = 0;
        n = tbx_que_get(q, &v, 0);
        check((n == 0) && (v == i+1), "order: get %d returned %d with %d, wanted 0 with %d", i, n, v, i+1);
    }
    n = tbx_que_bulk_put(q, 3, in+3, 0);
    check(n == 3, "order: a bulk put of 3 that wraps around returned %d", n);
    memset(out, 0, sizeof(out));
    n = tbx_que_bulk_get(q, 10, out, 0);
    check((n == 4) && (out[0] == 3) && (out[1] == 4) && (out[2] == 5) && (out[3] == 6),
        "order: a bulk get of up to 10 after the wrap returned %d with %d %d %d %d, wanted 4 with 3 4 5 6", n, out[0], out[1], out[2], out[3]);

    n = tbx_que_bulk_put(q, 6, in, 0);
    check((n == 4) && (tbx_que_count(q) == 4), "order: a bulk put of 6 into an empty que of 4 returned %d and left %d, wanted 4", n, tbx_que_count(q));
    n = tbx_que_put(q, &v, 0);
    check(n == TBX_QUE_TIMEOUT, "order: a put into a full que with dt 0 returned %d, wanted %d", n, TBX_QUE_TIMEOUT);
    memset(out, 0, sizeof(out));
    n = tbx_que_bulk_get(q, 3, out, 0);
    check((n == 3) && (out[0] == 1) && (out[1] == 2) && (out[2] == 3), "order: a bulk get of 3 returned %d with %d %d %d, wanted 3 with 1 2 3", n, out[0], out[1], out[2]);
    memset(out, 0, sizeof(out));
    n = tbx_que_bulk_get(q, 3, out, 0);
    check((n == 1) && (out[0] == 4), "order: a bulk get of 3 with 1 left returned %d with %d, wanted 1 with 4", n, out[0]);
    t = apr_time_now();
    n = tbx_que_get(q, &v, 0);
    check((n == TBX_QUE_TIMEOUT) && (since(t) < 0.1), "order: a get from an empty que with dt 0 returned %d after %.2f s, wanted %d at once", n, since(t), TBX_QUE_TIMEOUT);

    tbx_que_bulk_put(q, 2, in, 0);
    n = tbx_que_bulk_get(q, 10, NULL, 0);
    check((n == 2) && (tbx_que_count(q) == 2), "order: a bulk get with objects NULL returned %d and left %d, wanted 2 and 2", n, tbx_que_count(q));
    n = tbx_que_bulk_put(q, 1, NULL, 0);
    check((n == 0) && (tbx_que_count(q) == 2), "order: a bulk put with objects NULL returned %d and left %d, wanted 0 and 2", n, tbx_que_count(q));

    tbx_que_destroy(q);
}

//*******************************************************************************
// finished_test - A finished que refuses puts, even with objects left, and gets return what's left and then
//     TBX_QUE_FINISHED
//*******************************************************************************

static void finished_test(void)
{
    tbx_que_t *q = tbx_que_create(4, sizeof(int));
    int i, n, v;

    for (i=1; i<=2; i++) tbx_que_put(q, &i, 0);
    tbx_que_set_finished(q);
    check((tbx_que_get_finished(q) == 1) && (tbx_que_is_finished(q) == 0),
        "finished: with 2 left get_finished=%d and is_finished=%d, wanted 1 and 0", tbx_que_get_finished(q), tbx_que_is_finished(q));
    v = 3;
    n = tbx_que_put(q, &v, 0);
    check((n == TBX_QUE_FINISHED) && (tbx_que_count(q) == 2),
        "finished: a put with 2 left returned %d and left %d, wanted %d and 2", n, tbx_que_count(q), TBX_QUE_FINISHED);
    for (i=1; i<=2; i++) {
        v = 0;
        n = tbx_que_get(q, &v, 0);
        check((n == 0) && (v == i), "finished: get %d returned %d with %d, wanted 0 with %d", i, n, v, i);
    }
    n = tbx_que_get(q, &v, apr_time_from_sec(1));
    check(n == TBX_QUE_FINISHED, "finished: a get from the empty que returned %d, wanted %d", n, TBX_QUE_FINISHED);
    check(tbx_que_is_finished(q) == 1, "finished: is_finished is %d when empty, wanted 1", tbx_que_is_finished(q));
    n = tbx_que_bulk_put(q, 1, &v, apr_time_from_sec(1));
    check(n == TBX_QUE_FINISHED, "finished: a bulk put into the empty que returned %d, wanted %d", n, TBX_QUE_FINISHED);

    tbx_que_destroy(q);
}

//*******************************************************************************
// block_test - Threads waiting with TBX_QUE_BLOCK.  A get on an empty que and a put on a full one finish when an
//     object or a slot comes, and both are told when the que is marked finished.
//*******************************************************************************

static void block_test(void)
{
    tbx_que_t *q;
    op_t op;
    pthread_t th;
    int v, ok;

    //** A get gets the object that comes
    q = tbx_que_create(1, sizeof(int));
    memset(&op, 0, sizeof(op)); op.q = q; op.dt = TBX_QUE_BLOCK;
    pthread_create(&th, NULL, get_thread, &op);
    usleep(300000);
    v = 42;
    tbx_que_put(q, &v, 0);
    ok = wait_done(&op, 2);
    check(ok && (op.rc == 0) && (op.value == 42), "block: a waiting get after an object came: done=%d rc=%d value=%d, wanted 1, 0 and 42", ok, op.rc, op.value);
    unstick(&op, th);
    tbx_que_destroy(q);

    //** A put gets the slot that frees up
    q = tbx_que_create(1, sizeof(int));
    v = 1; tbx_que_put(q, &v, 0);
    memset(&op, 0, sizeof(op)); op.q = q; op.dt = TBX_QUE_BLOCK; op.value = 7;
    pthread_create(&th, NULL, put_thread, &op);
    usleep(300000);
    tbx_que_get(q, &v, 0);
    ok = wait_done(&op, 2);
    v = 0;
    if (ok) tbx_que_get(q, &v, 0);
    check(ok && (op.rc == 0) && (v == 7), "block: a waiting put after a slot freed up: done=%d rc=%d and the que got %d, wanted 1, 0 and 7", ok, op.rc, v);
    unstick(&op, th);
    tbx_que_destroy(q);

    //** A get waiting on an empty que is told it's finished
    q = tbx_que_create(1, sizeof(int));
    memset(&op, 0, sizeof(op)); op.q = q; op.dt = TBX_QUE_BLOCK;
    pthread_create(&th, NULL, get_thread, &op);
    usleep(200000);
    tbx_que_set_finished(q);
    ok = wait_done(&op, 2);
    check(ok && (op.rc == TBX_QUE_FINISHED), "block: a get waiting on an empty que marked finished: done=%d rc=%d, wanted 1 and %d", ok, op.rc, TBX_QUE_FINISHED);
    unstick(&op, th);
    tbx_que_destroy(q);

    //** A put waiting on a full que is refused when it's finished
    q = tbx_que_create(1, sizeof(int));
    v = 1; tbx_que_put(q, &v, 0);
    memset(&op, 0, sizeof(op)); op.q = q; op.dt = TBX_QUE_BLOCK; op.value = 2;
    pthread_create(&th, NULL, put_thread, &op);
    usleep(200000);
    tbx_que_set_finished(q);
    ok = wait_done(&op, 2);
    check(ok && (op.rc == TBX_QUE_FINISHED) && (tbx_que_count(q) == 1),
        "block: a put waiting on a full que marked finished: done=%d rc=%d and %d left, wanted 1, %d and 1", ok, op.rc, tbx_que_count(q), TBX_QUE_FINISHED);
    unstick(&op, th);
    tbx_que_destroy(q);
}

//*******************************************************************************
// close_test - The way lio_fs_closedir() stops its readdir thread.  The thread waits to put into a full que while
//     the que is marked finished and everything in it is gotten.  Nothing can be put after that.
//*******************************************************************************

static void close_test(void)
{
    tbx_que_t *q;
    op_t op;
    pthread_t th;
    int i, v, iter, lost;

    lost = 0;
    for (iter=0; iter<200; iter++) {
        q = tbx_que_create(4, sizeof(int));
        for (i=0; i<4; i++) tbx_que_put(q, &i, 0);
        memset(&op, 0, sizeof(op)); op.q = q; op.dt = TBX_QUE_BLOCK; op.value = 99;
        pthread_create(&th, NULL, put_thread, &op);
        usleep(200);
        tbx_que_set_finished(q);
        while (tbx_que_get(q, &v, TBX_QUE_BLOCK) == 0) {}
        pthread_join(th, NULL);
        if (tbx_que_count(q) > 0) lost++;
        tbx_que_destroy(q);
    }
    check(lost == 0, "close: %d of 200 closes left an object in the que after it was emptied", lost);
}

//*******************************************************************************
// Threads that wake a waiter without leaving it anything: put an object and take it back, or take one and put
//    it back
//*******************************************************************************

static void *tease_get(void *arg)
{
    tbx_que_t *q = (tbx_que_t *)arg;
    int i, v = 5, w;

    usleep(300000);
    for (i=0; i<20; i++) {
        tbx_que_put(q, &v, 0);
        tbx_que_get(q, &w, 0);
    }
    return(NULL);
}

static void *tease_put(void *arg)
{
    tbx_que_t *q = (tbx_que_t *)arg;
    int i, w;

    usleep(300000);
    for (i=0; i<20; i++) {
        tbx_que_get(q, &w, 0);
        tbx_que_put(q, &w, 0);
    }
    return(NULL);
}

//*******************************************************************************
// time_test - Timed waits give up after dt, also when they're woken before it with nothing for them
//*******************************************************************************

static void time_test(void)
{
    tbx_que_t *q;
    pthread_t th;
    apr_time_t t;
    double el;
    int i, n, v;

    q = tbx_que_create(1, sizeof(int));
    t = apr_time_now();
    n = tbx_que_get(q, &v, apr_time_from_msec(300));
    el = since(t);
    check((n == TBX_QUE_TIMEOUT) && (el >= 0.29) && (el < 0.5), "time: a 0.3 s get from an empty que returned %d after %.2f s", n, el);
    v = 1; tbx_que_put(q, &v, 0);
    t = apr_time_now();
    n = tbx_que_put(q, &v, apr_time_from_msec(300));
    el = since(t);
    check((n == TBX_QUE_TIMEOUT) && (el >= 0.29) && (el < 0.5), "time: a 0.3 s put into a full que returned %d after %.2f s", n, el);
    tbx_que_destroy(q);

    for (i=0; i<3; i++) {
        q = tbx_que_create(4, sizeof(int));
        pthread_create(&th, NULL, tease_get, q);
        t = apr_time_now();
        n = tbx_que_get(q, &v, apr_time_from_msec(500));
        el = since(t);
        pthread_join(th, NULL);
        check(el < 0.7, "time: a 0.5 s get woken at 0.3 s by an object another thread took back returned %d after %.2f s", n, el);
        tbx_que_destroy(q);

        q = tbx_que_create(1, sizeof(int));
        v = 1; tbx_que_put(q, &v, 0);
        pthread_create(&th, NULL, tease_put, q);
        t = apr_time_now();
        n = tbx_que_put(q, &v, apr_time_from_msec(500));
        el = since(t);
        pthread_join(th, NULL);
        check(el < 0.7, "time: a 0.5 s put woken at 0.3 s by a slot another thread filled again returned %d after %.2f s", n, el);
        tbx_que_destroy(q);
    }
}

//*******************************************************************************

int main(int argc, char **argv)
{
    setvbuf(stdout, NULL, _IOLBF, 0);
    apr_initialize();

    order_test();
    finished_test();
    block_test();
    close_test();
    time_test();

    apr_terminate();

    printf("RESULT: %s (%d wrong of %d)\n", (n_wrong == 0) ? "PASS" : "FAIL", n_wrong, n_checks);
    return((n_wrong == 0) ? 0 : 1);
}
