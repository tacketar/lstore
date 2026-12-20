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

#define _log_module_index 122

#include <apr_env.h>
#include <apr_errno.h>
#include <tbx/apr_pool_wrapper.h>
#include <apr_thread_cond.h>
#include <apr_thread_mutex.h>
#include <apr_thread_proc.h>
#include <apr_time.h>
#include <stdlib.h>
#include <string.h>
#include <tbx/assert_result.h>
#include <tbx/atomic_counter.h>
#include <tbx/log.h>
#include <tbx/network.h>
#include <tbx/siginfo.h>
#include <tbx/stack.h>
#include <tbx/thread_pool.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>

#include "gop/gop.h"
#include "gop/opque.h"
#include "gop/portal.h"
#include "gop/tp.h"
#include "gop/types.h"
#include "thread_pool.h"

void *_tp_dup_connect_context(void *connect_context);
void _tp_destroy_connect_context(void *connect_context);
int _tp_connect(tbx_ns_t *ns, void *connect_context, char *host, int port, tbx_ns_timeout_t timeout);
void _tp_close_connection(tbx_ns_t *ns);
gop_op_generic_t *_tpc_overflow_next(gop_thread_pool_context_t *tpc);

void _tp_op_free(gop_op_generic_t *op, int mode);
void _tp_submit_op(void *arg, gop_op_generic_t *op);
int *_thread_local_depth_ptr();

static gop_portal_fn_t _tp_base_portal = {
    .dup_connect_context = NULL,
    .destroy_connect_context = NULL,
    .connect = NULL,
    .close_connection = NULL,
    .sort_tasks = gop_default_sort_ops,
    .submit = _tp_submit_op,
    .sync_exec = thread_pool_exec_fn
};

//void thread_pool_stats_make();
//REMOVEvoid thread_pool_stats_print();

#define TP_STARTER_MIN (5*1000)     //** Range of times the starter thread waits before trying again
#define TP_STARTER_MAX (100*1000)

tbx_atomic_int_t _tp_context_count = 0;
static int _tp_global_flag = 0;   //** Set while the globals are being made or destroyed
apr_thread_mutex_t *_tp_lock = NULL;
apr_pool_t *_tp_pool = NULL;
int _tp_stats = 1;

static apr_thread_t *_tp_starter = NULL;              //** Starts threads for the contexts that couldn't start their own
static apr_thread_mutex_t *_tp_starter_lock = NULL;
static apr_thread_cond_t *_tp_starter_cond = NULL;
static tbx_stack_t *_tp_starter_list = NULL;          //** Contexts that need threads
static int _tp_starter_shutdown = 0;



//*************************************************************************
// _tp_global_lock/_tp_global_unlock - Protects making and destroying the globals
//     all the contexts share.  It can't be an APR lock since that needs a pool,
//     which is one of the globals.
//*************************************************************************

static void _tp_global_lock()
{
    while (__atomic_exchange_n(&_tp_global_flag, 1, __ATOMIC_ACQUIRE)) apr_sleep(100);
}

static void _tp_global_unlock()
{
    __atomic_store_n(&_tp_global_flag, 0, __ATOMIC_RELEASE);
}

//*************************************************************************
// _tp_starter_fn - Keeps trying to start threads for the contexts that couldn't.
//     Those submitting ops can't do this since they can be holding locks the running
//     ops need.  If all of a context's threads are waiting on ops that are queued
//     nothing else would start one.
//*************************************************************************

static void *_tp_starter_fn(apr_thread_t *th, void *arg)
{
    gop_thread_pool_context_t *tpc;
    apr_interval_time_t dt = TP_STARTER_MIN;

    apr_thread_mutex_lock(_tp_starter_lock);
    while (_tp_starter_shutdown == 0) {
        if (tbx_stack_count(_tp_starter_list) == 0) {
            dt = TP_STARTER_MIN;
            apr_thread_cond_wait(_tp_starter_cond, _tp_starter_lock);
            continue;
        }

        apr_thread_cond_timedwait(_tp_starter_cond, _tp_starter_lock, dt);
        dt = (2*dt < TP_STARTER_MAX) ? 2*dt : TP_STARTER_MAX;

        tbx_stack_move_to_top(_tp_starter_list);
        while ((tpc = tbx_stack_get_current_data(_tp_starter_list)) != NULL) {
            if (tbx_thread_pool_retry(tpc->tp) == APR_SUCCESS) {
                tpc->need_threads = 0;
                tbx_stack_delete_current(_tp_starter_list, 0, 0);
            } else {
                tbx_stack_move_down(_tp_starter_list);
            }
        }
    }
    apr_thread_mutex_unlock(_tp_starter_lock);

    return(NULL);
}

//*************************************************************************
// _tp_starter_add - Has the starter thread get threads for the context
//*************************************************************************

static void _tp_starter_add(gop_thread_pool_context_t *tpc, int err)
{
    int is_new;

    apr_thread_mutex_lock(_tp_starter_lock);
    is_new = (tpc->need_threads == 0);
    if (is_new) {
        tpc->need_threads = 1;
        tbx_stack_push(_tp_starter_list, tpc);
        apr_thread_cond_signal(_tp_starter_cond);
    }
    apr_thread_mutex_unlock(_tp_starter_lock);

    if (is_new) log_printf(0, "ERROR starting a thread! Tasks are queued until there's one free. Will keep trying.  name=%s err=%d\n", (tpc->name) ? tpc->name : "NULL", err);
}

//*************************************************************************
// _tp_starter_remove - The context is being destroyed so forget about it and ignore
//     any more requests from tasks that are still running
//*************************************************************************

static void _tp_starter_remove(gop_thread_pool_context_t *tpc)
{
    apr_thread_mutex_lock(_tp_starter_lock);
    if (tpc->need_threads == 1) {
        tbx_stack_move_to_top(_tp_starter_list);
        while (tbx_stack_get_current_data(_tp_starter_list) != tpc) tbx_stack_move_down(_tp_starter_list);
        tbx_stack_delete_current(_tp_starter_list, 0, 0);
    }
    tpc->need_threads = -1;
    apr_thread_mutex_unlock(_tp_starter_lock);
}

//*************************************************************************
// _tp_starter_create/_tp_starter_destroy - Makes and destroys the starter thread
//*************************************************************************

static void _tp_starter_create()
{
    _tp_starter_shutdown = 0;
    _tp_starter_list = tbx_stack_new();
    apr_thread_mutex_create(&_tp_starter_lock, APR_THREAD_MUTEX_DEFAULT, _tp_pool);
    apr_thread_cond_create(&_tp_starter_cond, _tp_pool);
    assert_result(apr_thread_create(&_tp_starter, NULL, _tp_starter_fn, NULL, _tp_pool), APR_SUCCESS);
}

static void _tp_starter_destroy()
{
    apr_status_t err;

    apr_thread_mutex_lock(_tp_starter_lock);
    _tp_starter_shutdown = 1;
    apr_thread_cond_signal(_tp_starter_cond);
    apr_thread_mutex_unlock(_tp_starter_lock);
    apr_thread_join(&err, _tp_starter);

    tbx_stack_free(_tp_starter_list, 0); _tp_starter_list = NULL;
    apr_thread_cond_destroy(_tp_starter_cond); _tp_starter_cond = NULL;
    apr_thread_mutex_destroy(_tp_starter_lock); _tp_starter_lock = NULL;
}

//*************************************************************************
// thread_pool_stats_print - Dumps the stats to the local log file
//*************************************************************************

void thread_pool_stats_print(gop_thread_pool_context_t *tpc, FILE *fd)
{
    int i;

    fprintf(fd, "Thread Pool Concurrency Stats-------------------\n");
    fprintf(fd, "Max Concurrency: " AIT "   Current: " AIT "\n", tbx_atomic_get(tpc->concurrent_max), tbx_atomic_get(tpc->concurrent));

    for (i=0; i<tpc->recursion_depth; i++) {
        fprintf(fd, "  Level: %d    Max Concurrent: " AIT "  Total: " AIT "\n", i, tbx_atomic_get(tpc->depth_concurrent_max[i]), tbx_atomic_get(tpc->depth_total[i]));
    }

    fprintf(fd, "\n");

    //** Calling process is holding the lock for the stacks
    fprintf(fd, "Overflow Depth Stats-------------------\n");
    for (i=0; i<tpc->recursion_depth; i++) {
        fprintf(fd, "  Level: %d    Pending: %d  Max: " AIT "\n", i, tbx_stack_count(tpc->reserve_stack[i]), tbx_atomic_get(tpc->reserve_max[i]));
    }

}

//************************************************************************
//  tp_siginfo_handler - Prints info about the threadpool
//************************************************************************

void tp_siginfo_handler(void *arg, FILE *fd)
{
    gop_thread_pool_context_t *tpc = (gop_thread_pool_context_t *)arg;
    int sync_exec;

    apr_thread_mutex_lock(_tp_lock);
    sync_exec = tbx_atomic_get(tpc->n_running) + tbx_atomic_get(tpc->n_completed) - tbx_atomic_get(tpc->n_submitted);
    fprintf(fd, "Thread pool info (%s)-------------------------------------------\n", tpc->name);
    fprintf(fd, "    Ops -- Submitted: " AIT "  Sync Exec: %d  Completed: " AIT "  Running: " AIT "  Overflow Total: " AIT "  Overflow Max Concurrent: " AIT "\n", tbx_atomic_get(tpc->n_submitted), sync_exec, tbx_atomic_get(tpc->n_completed), tbx_atomic_get(tpc->n_running), tbx_atomic_get(tpc->n_overflow_total), tbx_atomic_get(tpc->n_overflow_max));
    fprintf(fd, "    Threads -- Current: %lu  Busy: %lu  Idle: %lu  Max Concurrent: %lu   Pool Min: %d  Pool Max: %d  Max Recursion: %d\n",
        tbx_thread_pool_threads_count(tpc->tp), tbx_thread_pool_busy_count(tpc->tp), tbx_thread_pool_idle_count(tpc->tp),
        tbx_thread_pool_threads_high_count(tpc->tp), tpc->min_threads, tpc->max_threads, tpc->recursion_depth);

    if (tpc->tp_stats > 0) {
        fprintf(fd, "\n");
        thread_pool_stats_print(tpc, fd);
    }
    fprintf(fd, "\n");
    apr_thread_mutex_unlock(_tp_lock);

    return;
}


//**********************************************************
// thread_pool_stats_init - Initializes the thread pool stats routines
//     Should only be called once.
//**********************************************************

void thread_pool_stats_init()
{
    int i;
    char *eval;

    //** Check if we are enabling stat collection
    eval = NULL;
    apr_env_get(&eval, "GOP_TP_STATS", _tp_pool);
    if (eval != NULL) {
        i = atol(eval);
        if ((eval[0] != 0) && (i >= 0)) {  //** 0 turns them off
            _tp_stats = i;
        }
    }
}

//*************************************************************

gop_portal_fn_t default_tp_imp()
{
    return(_tp_base_portal);
}


//*************************************************************

void _tp_op_free(gop_op_generic_t *gop, int mode)
{
    gop_thread_pool_op_t *top = gop_get_tp(gop);
    int id = gop_id(gop);

    log_printf(15, "_tp_op_free: mode=%d gid=%d gop=%p\n", mode, gop_id(gop), gop);
    tbx_log_flush();

    if (top->my_op_free != NULL) top->my_op_free(top->arg);

    gop_generic_free(gop, OP_FINALIZE);  //** I free the actual op

    if (top->dop.cmd.hostport) tbx_free(top->dop.cmd.hostport);

    if (mode == OP_DESTROY) tbx_free(gop->free_ptr);
    log_printf(15, "_tp_op_free: gid=%d END\n", id);
    tbx_log_flush();

}

//*************************************************************
// _tp_submit - Runs the op in the thread pool or adds it to the overflow ops if
//     the pool's full.  The overflow ops at each depth run in the order they were
//     submitted.  New ops go last.  One that was already next, but lost its spot to
//     another op, has is_new=0 and goes back to being next.
//*************************************************************

void _tp_submit(gop_op_generic_t *gop, int is_new)
{
    gop_thread_pool_op_t *op = gop_get_tp(gop);
    gop_thread_pool_context_t *tpc = op->tpc;
    apr_status_t aerr;
    int running, n, depth;

    log_printf(15, "_tp_submit: gid=%d is_new=%d\n", gop_id(gop), is_new);

    tbx_atomic_inc(op->tpc->n_submitted);
    op->via_submit = 1;
    running = tbx_atomic_inc(op->tpc->n_running) + 1;

    if (running > op->tpc->max_concurrency) {
        apr_thread_mutex_lock(_tp_lock);
        if (is_new) tbx_atomic_inc(op->tpc->n_overflow_total);
        n = tbx_atomic_inc(op->tpc->n_overflow) + 1;
        if (n > tbx_atomic_get(op->tpc->n_overflow_max)) { tbx_atomic_set(op->tpc->n_overflow_max, n); }
        if (op->depth >= op->tpc->recursion_depth) {  //** Check if we hit the max recursion
            log_printf(0, "GOP has a recursion depth >= max specified in the TP!!!! gop depth=%d  TPC max=%d\n", op->depth, op->tpc->recursion_depth);
            depth = op->tpc->recursion_depth - 1;
        } else {
            depth = op->depth;
        }
        if (is_new) {                                        //** Need to do the push and overflow check
            tbx_stack_move_to_bottom(op->tpc->reserve_stack[depth]);
            tbx_stack_insert_below(op->tpc->reserve_stack[depth], gop);
        } else {
            tbx_stack_push(op->tpc->reserve_stack[depth], gop);
        }
        if (tbx_stack_count(op->tpc->reserve_stack[depth]) > tbx_atomic_get(op->tpc->reserve_max[depth])) { tbx_atomic_set(op->tpc->reserve_max[depth],  tbx_stack_count(op->tpc->reserve_stack[depth])); }
        gop = _tpc_overflow_next(op->tpc);             //** along with the submit or rollback atomically

        if (gop) {
            op = gop_get_tp(gop);
            aerr = tbx_thread_pool_push(op->tpc->tp,(void *(*)(apr_thread_t *, void *))thread_pool_exec_fn, gop, TBX_THREAD_TASK_PRIORITY_NORMAL, NULL);
        } else {
            tbx_atomic_dec(op->tpc->n_submitted);
            tbx_atomic_dec(op->tpc->n_running);  //** We didn't actually submit anything
            aerr = APR_SUCCESS;
        }
        apr_thread_mutex_unlock(_tp_lock);
    } else {
        aerr = tbx_thread_pool_push(op->tpc->tp, (void *(*)(apr_thread_t *, void *))thread_pool_exec_fn, gop, TBX_THREAD_TASK_PRIORITY_NORMAL, NULL);
    }

    //** It's queued but there may not be a thread to run it.  The op can already be gone
    if (aerr != APR_SUCCESS) _tp_starter_add(tpc, aerr);
}

//*************************************************************
// _tp_submit_op - Submits a new op.  The depth was set when it was made, which could
//     have been in another thread.  This thread may wait on it so it also has to be
//     deeper than what's running here.
//*************************************************************

void _tp_submit_op(void *arg, gop_op_generic_t *gop)
{
    gop_thread_pool_op_t *op = gop_get_tp(gop);
    gop_thread_pool_context_t *tpc = op->tpc;
    int depth = *(_thread_local_depth_ptr()) + 1;

    if (depth > op->depth) op->depth = depth;

    //** Besides the op this also counts itself.  The op can finish, and the context be destroyed, before we're done
    tbx_atomic_inc(tpc->n_pending);
    tbx_atomic_inc(tpc->n_pending);
    _tp_submit(gop, 1);
    tbx_atomic_dec(tpc->n_pending);
}

//*************************************************************
// thread_pool_direct - Bypasses the _tp_exec GOP wrapper
//     and directly submits the task to the APR thread pool
//*************************************************************

int thread_pool_direct(gop_thread_pool_context_t *tpc, apr_thread_start_t fn, void *arg)
{
    int err;

    tbx_atomic_inc(tpc->n_pending);   //** The context can't go away until we're done
    err = tbx_thread_pool_push(tpc->tp, fn, arg, TBX_THREAD_TASK_PRIORITY_NORMAL, NULL);
    if (err != APR_SUCCESS) _tp_starter_add(tpc, err);  //** It's still queued

    tbx_atomic_inc(tpc->n_direct);

    log_printf(10, "tpd=" AIT "\n", tbx_atomic_get(tpc->n_direct));
    tbx_atomic_dec(tpc->n_pending);

    return(0);
}

//**********************************************************
// default_thread_pool_config - Sets the default thread pool config options
//**********************************************************

void default_thread_pool_config(gop_thread_pool_context_t *tpc)
{
    tpc->min_idle = 1; //** default to close after 1 sec
    tpc->min_threads = 1;
    tpc->max_threads = 4;

    tpc->name = NULL;
}


//**********************************************************
//  gop_tp_context_create - Creates a TP context
//**********************************************************

gop_thread_pool_context_t *gop_tp_context_create(char *tp_name, int min_threads, int max_threads, int max_recursion_depth)
{
//  char buffer[1024];
    gop_thread_pool_context_t *tpc;
    apr_interval_time_t dt;
    int i;

    log_printf(15, "count=" AIT "\n", tbx_atomic_get(_tp_context_count));

    tbx_type_malloc_clear(tpc, gop_thread_pool_context_t, 1);

    _tp_global_lock();
    if (tbx_atomic_inc(_tp_context_count) == 0) {
        //** This exists for the duration of execution
        apr_pool_create(&_tp_pool, NULL);
        apr_thread_mutex_create(&_tp_lock, APR_THREAD_MUTEX_DEFAULT, _tp_pool);
        thread_pool_stats_init();
        _tp_starter_create();
    }

    if (_tp_stats > 0) tpc->tp_stats = 1;
    _tp_global_unlock();

    tpc->pc = gop_hp_context_create(&_tp_base_portal, tp_name);  //** Really just used for the submit

    default_thread_pool_config(tpc);
    if (min_threads > 0) tpc->min_threads = min_threads;
    if (max_threads > 0) tpc->max_threads = max_threads + 1;  //** Add one for the recursion depth starting offset being 1
    tpc->recursion_depth = max_recursion_depth + 1;  //** The min recusion normally starts at 1 so just slap an extra level and we don't care about 0|1 starting location
    tpc->max_concurrency = tpc->max_threads - tpc->recursion_depth;
    if (tpc->max_concurrency <= 0) {
        tpc->max_threads += 5 - tpc->max_concurrency;  //** MAke sure we have at least 5 threads for work
        tpc->max_concurrency = tpc->max_threads - tpc->recursion_depth;
        log_printf(0, "Specified max threads and recursion depth don't work. Adjusting max_threads=%d\n", tpc->max_threads);
    }

    dt = tpc->min_idle * 1000000;
    _tp_global_lock();  //** It allocates memory from the shared pool
    assert_result(tbx_thread_pool_create(&(tpc->tp), tpc->min_threads, tpc->max_threads, _tp_pool), APR_SUCCESS);
    _tp_global_unlock();
    tbx_thread_pool_idle_wait_set(tpc->tp, dt);
    tbx_thread_pool_threshold_set(tpc->tp, 0);

    tpc->name = (tp_name == NULL) ? NULL : tbx_stk_strdup(tp_name);
    tbx_atomic_set(tpc->n_ops, 0);
    tbx_atomic_set(tpc->n_completed, 0);
    tbx_atomic_set(tpc->n_started, 0);
    tbx_atomic_set(tpc->n_submitted, 0);
    tbx_atomic_set(tpc->n_running, 0);

    tbx_type_malloc(tpc->depth_concurrent_max, tbx_atomic_int_t, tpc->recursion_depth);
    tbx_type_malloc(tpc->depth_concurrent, tbx_atomic_int_t, tpc->recursion_depth);
    tbx_type_malloc(tpc->depth_total, tbx_atomic_int_t, tpc->recursion_depth);
    tbx_type_malloc(tpc->reserve_max, tbx_atomic_int_t, tpc->recursion_depth);

    tbx_type_malloc(tpc->overflow_running_depth, int, tpc->recursion_depth);
    tbx_type_malloc(tpc->reserve_stack, tbx_stack_t *, tpc->recursion_depth);
    for (i=0; i<tpc->recursion_depth; i++) {
        tpc->overflow_running_depth[i] = -1;
        tpc->reserve_stack[i] = tbx_stack_new();
    }

    tbx_siginfo_handler_add(SIGUSR1, tp_siginfo_handler, tpc);

    return(tpc);
}


//**********************************************************
//  gop_tp_context_destroy - Shuts down the Thread pool system
//
//  Everything that was submitted gets to finish first, including anything those ops
//  submit.  Other threads shouldn't be submitting ops by now.
//**********************************************************

void gop_tp_context_destroy(gop_thread_pool_context_t *tpc)
{
    int i, n;

    log_printf(15, "gop_tp_context_destroy: Shutting down! count=" AIT "\n", tbx_atomic_get(_tp_context_count));

    for (n=1; tbx_atomic_get(tpc->n_pending) > 0; n++) {
        apr_sleep(1000);
        if ((n % 30000) == 0) log_printf(0, "Still waiting for " AIT " ops to finish. name=%s\n", tbx_atomic_get(tpc->n_pending), (tpc->name) ? tpc->name : "NULL");
    }

    log_printf(15, "tpc->name=%s  high=%zu idle=%zu\n", tpc->name, tbx_thread_pool_threads_high_count(tpc->tp),  tbx_thread_pool_threads_idle_timeout_count(tpc->tp));

    tbx_siginfo_handler_remove(SIGUSR1, tp_siginfo_handler, tpc);
    _tp_starter_remove(tpc);
    tbx_thread_pool_destroy(tpc->tp);  //** Anything still running can submit more ops so this has to go first
    gop_hp_context_destroy(tpc->pc);

    _tp_global_lock();
    if (tbx_atomic_dec(_tp_context_count) == 0) {
        _tp_starter_destroy();
        apr_thread_mutex_destroy(_tp_lock); _tp_lock = NULL;
        apr_pool_destroy(_tp_pool); _tp_pool = NULL;
    }
    _tp_global_unlock();

    if (tpc->name != NULL) tbx_free(tpc->name);

    for (i=0; i<tpc->recursion_depth; i++) {
        tbx_stack_free(tpc->reserve_stack[i], 0);
    }
    tbx_free(tpc->reserve_stack);
    tbx_free(tpc->overflow_running_depth);
    tbx_free(tpc->depth_concurrent);
    tbx_free(tpc->depth_concurrent_max);
    tbx_free(tpc->depth_total);
    tbx_free(tpc->reserve_max);
    tbx_free(tpc);
}

