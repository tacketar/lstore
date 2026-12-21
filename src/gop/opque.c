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

#define _log_module_index 128

#include <apr_errno.h>
#include <tbx/apr_pool_wrapper.h>
#include <tbx/constructor.h>
#include <apr_thread_cond.h>
#include <apr_thread_mutex.h>
#include <stdlib.h>
#include <string.h>
#include <tbx/assert_result.h>
#include <tbx/atomic_counter.h>
#include <tbx/fmttypes.h>
#include <tbx/log.h>
#include <tbx/pigeon_coop.h>
#include <tbx/stack.h>
#include <tbx/stats.h>
#include <tbx/type_malloc.h>

#include "callback.h"
#include "gop.h"
#include "gop/portal.h"
#include "gop/types.h"
#include "hp.h"
#include "opque.h"

void gop_opque_free(gop_opque_t *q, int mode);
void gop_dummy_init();
void gop_dummy_destroy();

tbx_atomic_int_t _opque_counter = 0;
tbx_pc_t *_gop_control = NULL;

//** This is the tracking info for the "gop_control" pigeon_cpp
#define GOP_STATS_SLOT_GOP_CONTROL 0
#define GOP_STATS_SIZE 1
char *_gop_stats_labels[] = { "gop_control_pc" };
tbx_stats_t _gop_stats[GOP_STATS_SIZE];

//*************************************************************
// gop_print_stats - PRints the GOP stats
//*************************************************************

void gop_print_stats(FILE *fd)
{
    fprintf(fd, "GOP Stats ------------------------------\n");
    tbx_stats_printf(fd, _gop_stats, _gop_stats_labels, GOP_STATS_SIZE);
    fprintf(fd, "\n");
}

//*************************************************************
//  _opque_print_stack - Prints the list stack
//*************************************************************

void _opque_print_stack(tbx_stack_t *stack)
{
    gop_op_generic_t *gop;
    int i=0;

    if (tbx_log_level() <= 15) return;

    tbx_stack_move_to_top(stack);
    while ((gop = (gop_op_generic_t *)tbx_stack_get_current_data(stack)) != NULL) {
        log_printf(15, "    i=%d gid=%d type=%d\n", i, gop_id(gop), gop_get_type(gop));
        i++;
        tbx_stack_move_down(stack);
    }

    if (tbx_stack_count(stack) != i) log_printf(0, "Stack size mismatch! stack_size=%d i=%d\n", tbx_stack_count(stack), i);
}


//*************************************************************
// gop_control_new - Creates a new gop_control shelf set
//*************************************************************

void *gop_control_new(void *arg, int size)
{
    gop_control_t *shelf;
    apr_pool_t **pool_ptr;
    int i;

    TBX_STATS_INC(_gop_stats[GOP_STATS_SLOT_GOP_CONTROL].submitted);
    i = sizeof(gop_control_t)*size + sizeof(apr_pool_t *);
    tbx_malloc(shelf, i);
    FATAL_UNLESS(shelf != NULL);
    memset(shelf, 0, i);

    pool_ptr = (apr_pool_t **)&(shelf[size]);
    assert_result(tbx_apr_pool_create(pool_ptr, NULL), APR_SUCCESS);

    for (i=0; i<size; i++) {
        assert_result(apr_thread_mutex_create(&(shelf[i].lock), APR_THREAD_MUTEX_DEFAULT,*pool_ptr), APR_SUCCESS);
        assert_result(apr_thread_cond_create(&(shelf[i].cond), *pool_ptr), APR_SUCCESS);
    }

    return((void *)shelf);
}

//*************************************************************
// gop_control_free - Destroys a gop_control set
//*************************************************************

void gop_control_free(void *arg, int size, void *data)
{
    apr_pool_t **pool_ptr;
    gop_control_t *shelf = (gop_control_t *)data;

    pool_ptr = (apr_pool_t **)&(shelf[size]);

    //** All the data is in the memory pool
    tbx_apr_pool_destroy(*pool_ptr);

    tbx_free(shelf);
    TBX_STATS_INC(_gop_stats[GOP_STATS_SLOT_GOP_CONTROL].finished);
    return;
}

//*************************************************************
//  gop_init_opque_system - Initializes the OpQue system
//*************************************************************

void gop_init_opque_system()
{
    log_printf(15, "gop_init_opque_system: counter=" AIT "\n", _opque_counter);
    if (tbx_atomic_inc(_opque_counter) == 0) {   //** Only init if needed
        memset(_gop_stats, 0, sizeof(_gop_stats));  //** This is 1st since the rest updates the stats
        _gop_control = tbx_pc_new("gop_control", 50, sizeof(gop_control_t), NULL, gop_control_new, gop_control_free);
        tbx_exit_guard_hold();  //** The threads started from here on make apr_terminate() at exit unsafe
        gop_dummy_init();
        tbx_atomic_startup();
    }
}

//*************************************************************
//  gop_shutdown - Initializes the OpQue system
//*************************************************************

void gop_shutdown()
{
    log_printf(15, "gop_shutdown: counter=" AIT "\n", _opque_counter);
    if (tbx_atomic_dec(_opque_counter) == 0) {   //** Only wipe if not used
        gop_dummy_destroy();  //** This could still be completing ops so it goes 1st
        tbx_pc_destroy(_gop_control);
        tbx_atomic_shutdown();
        tbx_exit_guard_release();

    }
}

void _opque_cb(void *v, int mode);
void _opque_reap(gop_opque_t *reap);
void _opque_start_execution(gop_opque_t *que, gop_que_start_t *start);

//*************************************************************
// _opque_que_cbs - Executes a que's callbacks, except for the one that notifies the que
//    it's in.  Returns that que if there is one and NULL otherwise.  A que is only
//    notified once so it won't be returned again.
//    The que's lock should be held.
//*************************************************************

gop_opque_t *_opque_que_cbs(gop_que_data_t *q, int mode)
{
    gop_opque_t *parent = NULL;
    gop_callback_t *cb, *next;

    for (cb = q->opque->op.base.cb; cb != NULL; cb = next) {
        next = cb->next;
        if (cb->fn == _opque_cb) {
            parent = q->opque->op.base.parent_q;
            cb->fn = NULL;
        } else {
            callback_single_execute(cb, mode);
        }
    }

    return(parent);
}

//*************************************************************
// _opque_list_remove - Removes the gop from the que's list of tasks to start if it's there.
//    The que's lock should be held.
//*************************************************************

void _opque_list_remove(gop_que_data_t *q, gop_op_generic_t *gop)
{
    gop_callback_t *cb;

    tbx_stack_move_to_top(q->list);
    while ((cb = (gop_callback_t *)tbx_stack_get_current_data(q->list)) != NULL) {
        if (cb->priv == gop) {
            tbx_stack_delete_current(q->list, 0, 0);
            return;
        }
        tbx_stack_move_down(q->list);
    }
}

//*************************************************************
// _opque_task_finished - Updates the que the task is in.  If that finishes the que and
//    it's in another que then that one's updated also, and so on.  Anything but success
//    counts as a failure.
//
//    Only a single que is locked at a time.  Starting a que locks it and then the ques in
//    it so the que that finished has to be unlocked before its parent is locked.  This is
//    safe since the parent can't finish, and free it, until it's been updated.
//
//    Returns the auto destroy ques that finished, linked by the reap field in their control
//    struct.  The caller should free them after releasing any locks.  Nothing else can be
//    used after this since somebody waiting on the que could have freed it.
//*************************************************************

gop_opque_t *_opque_task_finished(gop_op_generic_t *gop)
{
    gop_op_status_t success;
    gop_opque_t *parent;
    gop_opque_t *reap = NULL;
    gop_opque_t **tail = &reap;
    gop_que_data_t *q;

    for (parent = gop->base.parent_q; parent != NULL; gop = opque_get_gop(q->opque)) {
        q = &(parent->qd);
        parent = NULL;

        if (gop_get_type(gop) == Q_TYPE_QUE) {
            success = (gop->q->nfailed == 0) ? gop->base.status : gop_failure_status;
        } else {
            success = gop->base.status;
        }

        lock_opque(q);

        log_printf(15, "qid=%d gid=%d success=%d gop_type(gop)=%d\n", gop_id(&(q->opque->op)), gop_id(gop), success.op_status, gop_get_type(gop));

        //** If it was started on its own, before the que, it's still on the list of tasks to start
        if (q->opque->op.base.started_execution == 0) _opque_list_remove(q, gop);

        //** It always goes on the finished list unless we have auto_destroy enabled
        if (gop_get_auto_destroy(gop) == 0) {
            tbx_stack_move_to_bottom(q->finished);
            tbx_stack_insert_below(q->finished, gop);
        }

        log_printf(15, "Printing finished stack for qid=%d\n", gop_id(&(q->opque->op)));
        if (tbx_log_level() > 15) _opque_print_stack(q->finished);

        if (success.op_status != OP_STATE_SUCCESS) q->nfailed++; //** Flag it as failed

        q->nleft--;
        log_printf(15, "qid=%d gid=%d nleft=%d q->nfailed=%d tbx_stack_count(q->finished)=%d\n", gop_id(&(q->opque->op)), gop_id(gop), q->nleft, q->nfailed, tbx_stack_count(q->finished));

        if (q->nleft <= 0) {  //** we're finished
            if (q->nfailed == 0) {
                q->opque->op.base.status = gop_success_status;
                parent = _opque_que_cbs(q, OP_STATE_SUCCESS);

                //** Lastly trigger the signal. for anybody listening
                apr_thread_cond_broadcast(q->opque->op.base.ctl->cond);
            } else {
                //** It could have failed before it was added to its parent so always check if there's one to notify
                q->opque->op.base.status = gop_failure_status;
                parent = _opque_que_cbs(q, OP_STATE_FAILURE);

                //** Trigger the signal for anybody listening
                apr_thread_cond_broadcast(q->opque->op.base.ctl->cond);
            }

            //** See if we need to clean up.
            if (gop_get_auto_destroy(&(q->opque->op))) {
                *tail = q->opque;
                tail = &(q->opque->op.base.ctl->reap);
            }
        } else {
            //** Not finished but trigger the signal for anybody listening
            apr_thread_cond_broadcast(q->opque->op.base.ctl->cond);
        }

        unlock_opque(q);

        if (parent == NULL) break;  //** The que can be freed at any time so don't use it anymore
    }

    return(reap);
}

//*************************************************************
// _opque_add_empty - Adds the que to the list if it doesn't have any tasks and it's in
//    another que.  Nothing is going to complete in it so it has to be finished with
//    _opque_finish_empty().  It's only added to a single list, even if several threads
//    start it, since that uses its reap field.  The que's lock should be held.
//*************************************************************

void _opque_add_empty(gop_opque_t *que, gop_opque_t **empty)
{
    gop_callback_t *cb;

    if ((que->qd.nsubmitted > 0) || (que->qd.finishing_empty)) return;

    for (cb = que->op.base.cb; cb != NULL; cb = cb->next) {
        if (cb->fn == _opque_cb) {
            que->qd.finishing_empty = 1;
            que->op.base.ctl->reap = *empty;
            *empty = que;
            return;
        }
    }
}

//*************************************************************
// _opque_finish_empty - Finishes the ques from _opque_add_empty() and notifies the que
//    they are in.  They are always successful.  No locks should be held.
//*************************************************************

void _opque_finish_empty(gop_opque_t *empty)
{
    gop_opque_t *que, *parent, *reap;
    gop_que_data_t *q;
    int auto_destroy;

    while ((que = empty) != NULL) {
        q = &(que->qd);

        lock_opque(q);
        empty = que->op.base.ctl->reap;
        que->op.base.ctl->reap = NULL;
        q->finishing_empty = 0;
        parent = NULL;
        if (q->nsubmitted == 0) {
            que->op.base.status = gop_success_status;
            parent = _opque_que_cbs(q, OP_STATE_SUCCESS);
            apr_thread_cond_broadcast(que->op.base.ctl->cond);
        }
        auto_destroy = gop_get_auto_destroy(&(que->op));
        unlock_opque(q);

        if (parent == NULL) continue;  //** Somebody else got to it

        reap = _opque_task_finished(&(que->op));
        if (auto_destroy) gop_opque_free(que, OP_DESTROY);  //** It wasn't put on the parent's finished list
        _opque_reap(reap);
    }
}

//*************************************************************
// _opque_start_init - Initializes the struct for starting a que
//*************************************************************

void _opque_start_init(gop_que_start_t *start)
{
    tbx_stack_init(&(start->ops));
    start->empty = NULL;
}

//*************************************************************
// _opque_start_finish - Submits the ops and finishes the empty ques collected while
//    starting a que.  No locks should be held.  Submitting can wait for room on a portal's
//    que and the thread emptying it may need the que's lock to complete one of its ops.
//    The que can finish, and be freed by a waiter, before this returns.
//*************************************************************

void _opque_start_finish(gop_que_start_t *start)
{
    gop_callback_t *cb;

    while ((cb = (gop_callback_t *)tbx_stack_pop(&(start->ops))) != NULL) {
        gop_op_submit((gop_op_generic_t *)cb->priv);
    }

    _opque_finish_empty(start->empty);
}

//*************************************************************
// _opque_cb - Callback added to every task in a que.  For a single task it's called with
//    the task's lock held so any auto destroy ques that finished can't be freed here.
//    They're left in the task's control struct for single_gop_mark_completed().
//    It's only a marker for ques.  See _opque_que_cbs().
//*************************************************************

void _opque_cb(void *v, int mode)
{
    gop_op_generic_t *gop = (gop_op_generic_t *)v;

    gop->base.ctl->reap = _opque_task_finished(gop);
}

//*************************************************************
// _opque_reap - Frees the auto destroy ques returned by _opque_task_finished()
//*************************************************************

void _opque_reap(gop_opque_t *reap)
{
    gop_opque_t *next;

    while (reap != NULL) {
        next = reap->op.base.ctl->reap;
        gop_opque_free(reap, OP_DESTROY);
        reap = next;
    }
}

//*************************************************************
// init_opque - Initializes a que list container
//*************************************************************

void init_opque(gop_opque_t *q)
{
    gop_que_data_t *que = &(q->qd);
    gop_op_generic_t *gop = &(q->op);

    tbx_type_memclear(q, gop_opque_t, 1);

    gop_init_mo(gop, MON_INDEX_QUE);

    log_printf(15, "init_opque: qid=%d\n", gop_id(gop));

    //**Set up the pointers
    gop->q = que;
    gop->q->opque = q;

    q->op.type = Q_TYPE_QUE;

    que->list = tbx_stack_new();
    que->finished = tbx_stack_new();
    que->nfailed = 0;
    que->nleft = 0;
    que->nsubmitted = 0;
    que->finished_submission = 0;
}

//*************************************************************
// gop_opque_new - Generates a new que container
//*************************************************************

gop_opque_t *gop_opque_new()
{
    gop_opque_t *q;

    tbx_type_malloc(q, gop_opque_t , 1);
    init_opque(q);

    return(q);
}

//*************************************************************
// free_finished_stack - Frees an opque
//*************************************************************

void free_finished_stack(gop_opque_t *q, int mode)
{
    tbx_stack_t *stack = q->qd.finished;
    gop_op_generic_t *gop;
    tbx_mon_object_t *qmo = &(q->op.base.mo);

    gop = (gop_op_generic_t *)tbx_stack_pop(stack);
    while (gop != NULL) {
        tbx_monitor_obj_ungroup_directed(qmo, gop_mo(gop));
        if (gop->type == Q_TYPE_QUE) {
            gop_opque_free(gop->q->opque, mode);
        } else {
            if (gop->base.free != NULL) gop->base.free(gop, mode);
        }

        gop = (gop_op_generic_t *)tbx_stack_pop(stack);
    }

    tbx_stack_free(stack, 0);
}

//*************************************************************
// free_list_stack - Frees an opque
//*************************************************************

void free_list_stack(tbx_stack_t *stack, int mode)
{
    gop_op_generic_t *gop;
    gop_callback_t *cb;

    cb = (gop_callback_t *)tbx_stack_pop(stack);
    while (cb != NULL) {
        gop = (gop_op_generic_t *)cb->priv;
        log_printf(15, "gid=%d\n", gop_id(gop));
        if (gop->type == Q_TYPE_QUE) {
            gop_opque_free(gop->q->opque, mode);
        } else {
            if (gop->base.free != NULL) gop->base.free(gop, mode);
        }

        cb = (gop_callback_t *)tbx_stack_pop(stack);
    }

    tbx_stack_free(stack, 0);
}

//*************************************************************
//  gop_opque_free - Frees the que container and optionally
//    the container itself allowing it to be reused based
//    on the mode
//*************************************************************

void gop_opque_free(gop_opque_t *opq, int mode)
{
    gop_que_data_t *q = &(opq->qd);

   tbx_monitor_obj_destroy(gop_mo(opque_get_gop(opq)));

    lock_opque(&(opq->qd));  //** Lock it to make sure Everything is finished and safe to free
    log_printf(15, "qid=%d nfin=%d nlist=%d nfailed=%d\n", gop_id(&(opq->op)), tbx_stack_count(q->finished), tbx_stack_count(q->list), q->nfailed);

    //** Free the stacks
    free_finished_stack(opq, mode);
    free_list_stack(q->list, mode);

    unlock_opque(&(opq->qd));  //** Has to be unlocked for gop_generic_free to work cause it also locks it
    gop_generic_free(opque_get_gop(opq), mode);

    if (mode == OP_DESTROY) tbx_free(opq);
}

//*************************************************************
// gop_opque_add - Adds a task or list to the que.  If the que has already been started
//    the task is started as well, unless that's already been done.  The task can also be
//    running or finished already.
//
//    When adding a que all of its tasks should be added to it before the que it's in is
//    started, or if that's already running, before adding it here.  It's finished, and its
//    parent could free it, the 1st time it runs out of tasks.  If it doesn't have any then
//    that's as soon as it's started.
//*************************************************************

int gop_opque_add(gop_opque_t *que, gop_op_generic_t *gop)
{
    int submit, finished;
    gop_callback_t *cb;
    gop_que_start_t start;
    gop_que_data_t *q = &(que->qd);

    _opque_start_init(&start);

    //** Associate the gop with the que
    tbx_monitor_obj_group_directed(&(q->opque->op.base.mo), gop_mo(gop));

    //** Create the callback **
    tbx_type_malloc(cb, gop_callback_t, 1);
    gop_cb_set(cb, _opque_cb, (void *)gop); //** Set the global callback for the list

    //** A single task is locked before the que it's in, just like when it completes, and
    //** a que is locked before the ques in it, just like when it's started.
    if (gop->type == Q_TYPE_OPERATION) {
        lock_gop(gop);
        lock_opque(q);
    } else {
        lock_opque(q);
        lock_gop(gop);
    }

    log_printf(15, "gop_opque_add: qid=%d gid=%d\n", que->op.base.id, gop_get_id(gop));

    //** Add the list CB to the the op
    gop->base.parent_q = que;
    if (gop->type == Q_TYPE_OPERATION) {
        finished = (gop->base.state == 1) ? 1 : 0;
    } else {
        finished = ((gop->q->nsubmitted > 0) && (gop->q->nleft == 0)) ? 1 : 0;
    }
    if (!finished) callback_append(&(gop->base.cb), cb);

    //**Add the op to the q
    submit = 0;
    q->nsubmitted++;
    q->nleft++;
    if (finished) {  //** The op completed before it was added so the callback won't get triggered
        tbx_free(cb);
    } else if ((gop->base.started_execution) && ((gop->type == Q_TYPE_OPERATION) || (gop->q->nsubmitted > 0))) {
        //** It's already running so there's nothing to start.
        if (gop->type == Q_TYPE_QUE) gop->q->direct_exec = 0;  //** If a wait is running the only task then leave the que started when it's done
    } else if (q->opque->op.base.started_execution == 0) {
        tbx_stack_move_to_bottom(q->list);
        tbx_stack_insert_below(q->list, (void *)cb);
    } else if (gop->type == Q_TYPE_QUE) {
        //** Its tasks could be running already.  Once the locks are released it can finish and be freed by a waiter
        _opque_start_execution(gop->q->opque, &start);
    } else if (!_gop_claim(gop)) {
        log_printf(15, "gid=%d starting\n", gop_get_id(gop));
        submit = 1;
    }

    unlock_opque(q);
    unlock_gop(gop);

    //** The que can't finish until this is called so everything's still valid
    if (finished) _opque_reap(_opque_task_finished(gop));

    if (submit) gop_op_submit(gop);
    _opque_start_finish(&start);

    return(0);
}

//*************************************************************
// opque_completion_status - Returns the que status
//*************************************************************

gop_op_status_t opque_completion_status(gop_opque_t *que)
{
    gop_que_data_t *q = &(que->qd);
    gop_op_status_t status;

    lock_opque(q);
    status = (q->nfailed == 0) ? q->opque->op.base.status : gop_failure_status;
    unlock_opque(q);

    return(status);
}

//*************************************************************
// _opque_start_execution - Flags the que, its tasks, and any sub ques as started.
//    The que's lock should be held.  Nothing is submitted here.  The tasks to submit are
//    added to start and the caller has to use _opque_start_finish() on it after releasing
//    the lock.  Any ques without tasks are also added to it.
//*************************************************************

void _opque_start_execution(gop_opque_t *que, gop_que_start_t *start)
{
    int n, i;
    gop_callback_t *cb;
    gop_op_generic_t *gop;
    tbx_stack_ele_t *ele;
    gop_que_data_t *q = &(que->qd);

    _opque_add_empty(que, &(start->empty));

    gop = opque_get_gop(que);
    if (gop->base.started_execution != 0) {
        q->direct_exec = 0;  //** If a wait is running the only task then leave the que started when it's done
        return;
    }

//QWERT    tbx_monitor_thread_group(gop_mo(gop), MON_MY_THREAD);

    gop->base.started_execution = 1;

    n = tbx_stack_count(q->list);
    for (i=0; i<n; i++) {
        tbx_stack_move_to_top(q->list);
        cb = (gop_callback_t *)tbx_stack_get_current_data(q->list);
        ele = tbx_stack_unlink_current(q->list, 0);
        gop = (gop_op_generic_t *)cb->priv;
        if (gop->type == Q_TYPE_OPERATION) {
            log_printf(15, "qid=%d gid=%d\n",gop_id(opque_get_gop(que)), gop_get_id(gop));
            if (!_gop_claim(gop)) {  //** It could also be started on its own.  Reuse the element to add it to the ops to submit
                tbx_stack_move_to_bottom(&(start->ops));
                tbx_stack_link_insert_below(&(start->ops), ele);
                ele = NULL;
            }
        } else {  //** It's a queue
            log_printf(15, "qid=%d Q gid=%d\n",gop_id(opque_get_gop(que)), gop_get_id(gop));
            lock_opque(gop->q);
            _opque_start_execution(gop->q->opque, start);
            unlock_opque(gop->q);
        }
        if (ele) tbx_free(ele);
    }

//  unlock_opque(q);
}

//*************************************************************
// _opque_start_direct - Starts the que like _opque_start_execution().  The difference is
//    if it only has a single task that can be executed directly then it's flagged as
//    started and returned for the caller to execute, after releasing the lock, and nothing
//    is added to start.  Otherwise NULL is returned and start has what to submit.
//*************************************************************

gop_op_generic_t *_opque_start_direct(gop_opque_t *que, gop_que_start_t *start)
{
    gop_op_generic_t *qop = opque_get_gop(que);
    gop_que_data_t *q = &(que->qd);
    gop_callback_t *cb;
    gop_op_generic_t *gop;

    if ((qop->base.started_execution != 0) || (tbx_stack_count(q->list) != 1)) {
        _opque_start_execution(que, start);
        return(NULL);
    }

    tbx_stack_move_to_top(q->list);
    cb = (gop_callback_t *)tbx_stack_get_current_data(q->list);
    gop = (gop_op_generic_t *)cb->priv;
    if (gop->type == Q_TYPE_OPERATION) {
        if ((!gop_op_sync_exec_enabled(gop)) || (_gop_claim(gop))) {  //** If it's already started this just flags the que
            _opque_start_execution(que, start);
            return(NULL);
        }
    }

    qop->base.started_execution = 1;
    tbx_stack_pop(q->list);

    if (gop->type == Q_TYPE_OPERATION) return(gop);

    //** The sub que may also just have a single task
    q = gop->q;
    lock_opque(q);
    gop = _opque_start_direct(q->opque, start);
    unlock_opque(q);

    return(gop);
}

//*************************************************************
// compare_ops - Compares the ops for sorting
//*************************************************************

int compare_ops(const void *arg1, const void *arg2)
{
    int cmp;
    gop_callback_t *cb;
    gop_op_generic_t *gop;
    gop_command_op_t *c1, *c2;

    cb = *(gop_callback_t **)arg1;
    gop = (gop_op_generic_t *)cb->priv;
    c1 = &(gop->op->cmd);
    cb = *(gop_callback_t **)arg2;
    gop = (gop_op_generic_t *)cb->priv;
    c2 = &(gop->op->cmd);

    cmp = strcmp(c1->hostport, c2->hostport);
    if (cmp == 0) {  //** Same depot so compare size
        if (c1->cmp_size > c2->cmp_size) {
            cmp = 1;
        } else if (c1->cmp_size < c2->cmp_size) {
            cmp = -1;
        }
    }

    return(cmp);
}


//*************************************************************
// gop_default_sort_ops - Default routine to sort ops.
//   Ops are sorted to group ops for the same host together in
//   descending amount of work.  Ques, and ops that don't use a host, go 1st.
//*************************************************************

void gop_default_sort_ops(void *arg, gop_opque_t *que)
{
    int i, n, count;
    gop_callback_t **array;
    gop_callback_t *cb;
    void *ptr;
    gop_op_generic_t *gop;
    gop_que_data_t *q = &(que->qd);
    tbx_stack_t *q_list = tbx_stack_new();
    n = tbx_stack_count(q->list);
    tbx_type_malloc(array, gop_callback_t *, n);

    //**Create the linear array used for qsort
    count = 0;
    for (i=0; i<n; i++) {
        cb = (gop_callback_t *)tbx_stack_pop(q->list);
        gop = (gop_op_generic_t *)cb->priv;
        if ((gop->type == Q_TYPE_OPERATION) && (gop->op != NULL) && (gop->op->cmd.hostport != NULL)) {
            array[count] = cb;
            count++;
        } else {
            tbx_stack_push(q_list, cb);
        }
    }

    //** Now sort the linear array **
    qsort((void *)array, count, sizeof(gop_callback_t *), compare_ops);

    //** Now place them back on the list **
    for (i=0; i<count; i++) {
        tbx_stack_push(q->list, (void *)array[i]);
    }

    //** with everything else on the top.
    while ((ptr = tbx_stack_pop(q_list)) != NULL) {
        tbx_stack_push(q->list, ptr);
    }

    tbx_stack_free(q_list, 0);
    tbx_free(array);
}



