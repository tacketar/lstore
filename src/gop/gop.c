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

#define _log_module_index 124

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <errno.h>

#include <apr_thread_cond.h>
#include <gop/portal.h>
#include <stdlib.h>
#include <tbx/atomic_counter.h>
#include <tbx/log.h>
#include <tbx/pigeon_coop.h>
#include <tbx/random.h>
#include <tbx/stack.h>
#include <tbx/type_malloc.h>
#include <tbx/string_token.h>

#include "callback.h"
#include "gop.h"
#include "hp.h"
#include "gop/opque.h"
#include "gop/types.h"

//** Defined in opque.c
void _opque_start_init(gop_que_start_t *start);
void _opque_start_execution(gop_opque_t *que, gop_que_start_t *start);
gop_op_generic_t *_opque_start_direct(gop_opque_t *que, gop_que_start_t *start);
void _opque_start_finish(gop_que_start_t *start);
int _gop_op_status(gop_op_generic_t *g);
void _opque_reap(gop_opque_t *reap);
void _opque_print_stack(tbx_stack_t *stack);
extern tbx_pc_t *_gop_control;

gop_op_status_t gop_success_status = {OP_STATE_SUCCESS, 0};
gop_op_status_t gop_failure_status = {OP_STATE_FAILURE, 0};
gop_op_status_t op_retry_status = {OP_STATE_RETRY, 0};
gop_op_status_t op_dead_status = {OP_STATE_DEAD, 0};
gop_op_status_t op_timeout_status = {OP_STATE_TIMEOUT, 0};
gop_op_status_t op_invalid_host_status = {OP_STATE_INVALID_HOST, 0};
gop_op_status_t op_cant_connect_status = {OP_STATE_FAILURE, OP_STATE_CANT_CONNECT};
gop_op_status_t gop_error_status = {OP_STATE_ERROR, 0};

//***********************************************************************
// gop_generate_host_id - Generates a unique identifier string for use
//   NOTE: Only heartbeast has to be supplied.  Making randum<0 or providing
//         a NULL valure for the strings results in them being auto filled.
//***********************************************************************

char *gop_generate_host_id(char *my_name, char *exe_name, int heartbeat, int random_num)
{
    unsigned int n;
    char hostname[1024];
    char buffer[4096];
    char exe[1024];

    //** Get my hostname if nothing is supplied
    if (!my_name) {
        if (gethostname(hostname, sizeof(hostname)) != 0) {
            strncpy(hostname, "UNKNOWN", sizeof(hostname)-1);
        }
    } else {
        strncpy(hostname, my_name, sizeof(hostname)-1);
    }

    //** Get my executable name
    if (!exe_name) {
        strncpy(exe, program_invocation_short_name, sizeof(exe)-1);
    } else {
        strncpy(exe, exe_name, sizeof(exe)-1);
    }

    //** Handle the randum ID
    if (random_num < 0) {
        n = 0;
        tbx_random_get_bytes(&n, sizeof(n));
    } else {
        n = random_num;
    }

    //** Make sure long names are terminated
    hostname[sizeof(hostname)-1] = 0;
    exe[sizeof(exe)-1] = 0;

    //** Form the identifier
    snprintf(buffer, sizeof(buffer), "%d:%s:%s-%d:%u", heartbeat, hostname, exe, getpid(), n);

    return(tbx_stk_strdup(buffer));
}


//*************************************************************
//  gop_callback_append - Adds a callback that's executed, with the gop locked, when it
//     completes.  If it has already completed the callback is executed immediately.
//*************************************************************

void gop_callback_append(gop_op_generic_t *gop, gop_callback_t *cb)
{
    int finished;

    lock_gop(gop);
    callback_append(&(gop->base.cb), cb);
    if (gop_get_type(gop) == Q_TYPE_QUE) {
        finished = ((gop->q->nleft == 0) && (gop->q->nsubmitted > 0)) ? 1 : 0;
    } else {
        finished = gop->base.state;
    }
    if (finished) callback_single_execute(cb, _gop_op_status(gop));
    unlock_gop(gop);
}

//*************************************************************
// gop_set_success_state - Sets the success state.  For internal
//   callback use only.  Locking isn't used.
//*************************************************************

void gop_set_success_state(gop_op_generic_t *g, gop_op_status_t state)
{
    g->base.status = state;
}

//*************************************************************
// _gop_op_status- Returns if the task/que op_status
//    INTERNAL command does no locking!!!!
//*************************************************************

int _gop_op_status(gop_op_generic_t *g)
{
    return(g->base.status.op_status);
}

//*************************************************************
// gop_completed_successfully - Returns if the task/que completed
//    successfully
//*************************************************************

int gop_completed_successfully(gop_op_generic_t *g)
{
    int success;

    lock_gop(g);
    success = (g->base.status.op_status == OP_STATE_SUCCESS) ? 1 : 0;
    unlock_gop(g);

    return(success);
}

//*************************************************************
// gop_get_next_finished - Returns the next completed task or NULL if there aren't any.
//    A single op is only returned once.
//*************************************************************

gop_op_generic_t *gop_get_next_finished(gop_op_generic_t *g)
{
    gop_op_generic_t *gop;

    lock_gop(g);
    if (gop_get_type(g) == Q_TYPE_QUE) {
        gop = (gop_op_generic_t *)tbx_stack_pop(g->q->finished);
        if (gop) tbx_monitor_obj_ungroup_directed(gop_mo(g), gop_mo(gop));
    } else {
        gop = NULL;
        if ((g->base.state != 0) && (g->base.failure_mode != OP_FM_GET_END)) {
            g->base.failure_mode = OP_FM_GET_END;
            gop = g;
        }
    }
    unlock_gop(g);

    return(gop);
}

//*************************************************************
// gop_tasks_failed- Returns the # of errors left in the
//    failed task/que
//*************************************************************

int gop_tasks_failed(gop_op_generic_t *g)
{
    int nf;

    lock_gop(g);
    if (gop_get_type(g) == Q_TYPE_QUE) {
        nf = g->q->nfailed;
    } else {
        nf = (g->base.status.op_status == OP_STATE_SUCCESS) ? 0 : 1;
    }
    unlock_gop(g);

    return(nf);
}

//*************************************************************
// gop_tasks_finished- Returns the # of tasks finished
//*************************************************************

int gop_tasks_finished(gop_op_generic_t *g)
{
    int nf;

    lock_gop(g);
    if (gop_get_type(g) == Q_TYPE_QUE) {
        nf = tbx_stack_count(g->q->finished);
    } else {
        nf = (g->base.state == 1) ? 1 : 0;
    }
    unlock_gop(g);

    return(nf);
}


//*************************************************************
// gop_tasks_left - Returns the number of tasks remaining
//*************************************************************

int gop_tasks_left(gop_op_generic_t *g)
{
    int n;

    lock_gop(g);
    if (gop_get_type(g) == Q_TYPE_QUE) {
        n = g->q->nleft;
    } else {
        n = (g->base.state == 1) ? 0 : 1;
    }
    unlock_gop(g);

    return(n);
}

//*************************************************************
// _gop_single_exec - Starts a single op unless somebody else already has.
//    If direct=1 and it's supported then the op is executed in the calling thread
//    and 1 is returned.  Otherwise it's submitted for execution and 0 is returned.
//    NOTE: The op's lock shouldn't be held.  An auto destroy op may be gone on return.
//*************************************************************

static int _gop_single_exec(gop_op_generic_t *g, int direct)
{
    int started;

    lock_gop(g);
    started = _gop_claim(g);
    log_printf(15, "gid=%d started_execution=%d\n", gop_get_id(g), started);
    unlock_gop(g);

    if (started) return(0);

    if ((direct) && (gop_op_sync_exec_enabled(g))) {
        gop_op_sync_exec(g);
        return(1);
    }

    gop_op_submit(g);
    return(0);
}

//*************************************************************
// _gop_que_exec - Starts a que for a wait.  If there's only a single task it's
//    executed directly if possible.
//    NOTE: The que's lock should be held.  It's released while submitting or executing tasks.
//*************************************************************

static void _gop_que_exec(gop_op_generic_t *g)
{
    gop_op_generic_t *gop;
    gop_que_start_t start;

    _opque_start_init(&start);
    gop = _opque_start_direct(g->q->opque, &start);
    if (gop == NULL) {
        unlock_gop(g);
        _opque_start_finish(&start);
        lock_gop(g);
        return;
    }

    //** Tasks added while we're running this one are submitted since the que is flagged as started
    g->q->direct_exec = 1;
    unlock_gop(g);
    gop_op_sync_exec(gop);  //** Another waiter could free the task as soon as it completes so don't use it after this
    lock_gop(g);

    //** If nothing else came in then the next tasks are held until the que is started or waited on
    if ((g->q->direct_exec) && (g->q->nleft == 0)) g->base.started_execution = 0;
    g->q->direct_exec = 0;
}

//*************************************************************
// gop_start_execution - Submit tasks for execution
//*************************************************************

void gop_start_execution(gop_op_generic_t *g)
{
    gop_que_start_t start;

    if (gop_get_type(g) == Q_TYPE_QUE) {
        _opque_start_init(&start);
        lock_gop(g);
        _opque_start_execution(g->q->opque, &start);
        unlock_gop(g);
        _opque_start_finish(&start);  //** An auto destroy que could be gone after this
    } else {
        _gop_single_exec(g, 0);
    }
}

//*************************************************************
// gop_finished_submission - Mark que to stop accepting
//     tasks.
//*************************************************************

void gop_finished_submission(gop_op_generic_t *g)
{
    lock_gop(g);
    if (gop_get_type(g) == Q_TYPE_QUE) {
        g->q->finished_submission = 1;

        //** If nothing left to do trigger the condition in case anyone's waiting
        if (g->q->nleft == 0) {
            apr_thread_cond_broadcast(g->base.ctl->cond);
        }
    }
    unlock_gop(g);
}

//*************************************************************
// gop_free - Frees an opque or a gop
//*************************************************************

void gop_free(gop_op_generic_t *gop, gop_op_free_mode_t mode)
{
    int type;

    log_printf(15, "gop_free: gid=%d\n", gop_id(gop));
    //** Get the status
    type = gop_get_type(gop);
    if (type == Q_TYPE_QUE) {
        gop_opque_free(gop->q->opque, mode);
    } else {
        //** the gop is locked in gop_generic_free before freeing
        gop->base.free(gop, mode);
    }
}

//*************************************************************
// gop_set_auto_destroy - Sets the auto destroy mode.  A que is destroyed, along with
//    all its tasks, once everything added to it has completed.
//  NOTE:  If the mode is being enabled and the gop has completed already the gop is destroyed.
//     If it's in a que enable it before starting it, or after the que has returned it.  In
//     between it could be on the que's finished list, which the que also frees.
//*************************************************************

void gop_set_auto_destroy(gop_op_generic_t *gop, int val)
{
    int finished;

    lock_gop(gop);
    gop->base.auto_destroy = val;
    if (gop_get_type(gop) == Q_TYPE_QUE) {
        finished = ((gop->q->nleft == 0) && (gop->q->nsubmitted > 0)) ? 1 : 0;
    } else {
        finished = gop->base.state;
    }
    unlock_gop(gop);

    //** Already completed go ahead and destroy it
    if ((val) && (finished)) gop_free(gop, OP_DESTROY);
}

//*************************************************************
// gop_will_block - Returns 1 if a gop_waitany will block
//*************************************************************

int gop_will_block(gop_op_generic_t *g)
{
    int status = 0;

    lock_gop(g);
    if (gop_get_type(g) == Q_TYPE_QUE) {
        if ((tbx_stack_count(g->q->finished) == 0) && (g->q->nleft > 0)) status = 1;
    } else {
        if (g->base.state == 0) status = 1;
    }
    unlock_gop(g);

    return(status);
}

//*************************************************************
// gop_waitany - waits until any given task completes and
//   returns the operation.  For a que NULL is returned if there's nothing left.
//*************************************************************

gop_op_generic_t *gop_waitany(gop_op_generic_t *g)
{
    gop_op_generic_t *gop = g;

    if (gop_get_type(g) == Q_TYPE_QUE) {
        lock_gop(g);
        log_printf(15, "sync_exec_que_check gid=%d stack_size=%d started_exec=%d\n", gop_id(g), tbx_stack_count(g->q->opque->qd.list), g->base.started_execution);
        _gop_que_exec(g);  //** Make sure things have been submitted
        while (((gop = (gop_op_generic_t *)tbx_stack_pop(g->q->finished)) == NULL) && (g->q->nleft > 0)) {
            apr_thread_cond_wait(g->base.ctl->cond, g->base.ctl->lock); //** Sleep until something completes
        }

        if (gop != NULL) {
            log_printf(15, "POP finished qid=%d gid=%d\n", gop_id(g), gop_id(gop));
            tbx_monitor_obj_ungroup_directed(gop_mo(g), gop_mo(gop));
        }
        unlock_gop(g);
    } else if (_gop_single_exec(g, 1) == 0) {  //** It wasn't executed directly so wait for it to complete
        lock_gop(g);
        while (g->base.state == 0) {
            apr_thread_cond_wait(g->base.ctl->cond, g->base.ctl->lock); //** Sleep until something completes
        }
        unlock_gop(g);
    }

    return(gop);
}

//*************************************************************
// _gop_que_status - Returns the op_status of a que with no tasks left.  If it never had
//    any then nothing has set its status so it's set to success here.
//    The que's lock should be held.
//*************************************************************

static int _gop_que_status(gop_op_generic_t *g)
{
    if (g->q->nsubmitted == 0) g->base.status = gop_success_status;
    return(_gop_op_status(g));
}

//*************************************************************
// gop_waitall - waits until all the tasks are completed.
//    For a single op its status is returned.  For a que it's OP_STATE_SUCCESS if
//    all the tasks ever added to it were successful, or it never had any, and
//    OP_STATE_FAILURE otherwise.
//*************************************************************

int gop_waitall(gop_op_generic_t *g)
{
    int status;

    log_printf(5, "START gid=%d type=%d\n", gop_id(g), gop_get_type(g));

    if (gop_get_type(g) == Q_TYPE_QUE) {
        lock_gop(g);
        log_printf(15, "sync_exec_que_check gid=%d stack_size=%d started_exec=%d\n", gop_id(g), tbx_stack_count(g->q->opque->qd.list), g->base.started_execution);
        _gop_que_exec(g);  //** Make sure things have been submitted
        while (g->q->nleft > 0) {
            apr_thread_cond_wait(g->base.ctl->cond, g->base.ctl->lock); //** Sleep until something completes
        }
        status = _gop_que_status(g);
    } else {
        _gop_single_exec(g, 1);
        lock_gop(g);
        while (g->base.state == 0) {
            apr_thread_cond_wait(g->base.ctl->cond, g->base.ctl->lock); //** Sleep until something completes
        }
        status = _gop_op_status(g);
    }

    log_printf(15, "END gid=%d type=%d\n", gop_id(g), gop_get_type(g));
    unlock_gop(g);

    return(status);
}


//*************************************************************
// _gop_timed_wait - Waits until something completes or the end time is reached.
//    Returns 1 if the time is up.  The lock should be held.
//*************************************************************

static int _gop_timed_wait(gop_op_generic_t *g, apr_time_t end_time)
{
    apr_time_t dt = end_time - apr_time_now();

    if (dt <= 0) return(1);
    apr_thread_cond_timedwait(g->base.ctl->cond, g->base.ctl->lock, dt);
    return(0);
}

//*************************************************************
// gop_waitany_timed - waits up to dt seconds for any given task to complete and
//   returns the operation.  NULL is returned if nothing completed in time or, for a
//   que, if there's nothing left.
//*************************************************************

gop_op_generic_t *gop_waitany_timed(gop_op_generic_t *g, int dt)
{
    gop_op_generic_t *gop = NULL;
    apr_time_t end_time = apr_time_now() + apr_time_from_sec(dt);

    gop_start_execution(g);  //** Make sure things have been submitted

    lock_gop(g);
    if (gop_get_type(g) == Q_TYPE_QUE) {
        while (((gop = (gop_op_generic_t *)tbx_stack_pop(g->q->finished)) == NULL) && (g->q->nleft > 0)) {
            if (_gop_timed_wait(g, end_time)) break;
        }
        if (gop) tbx_monitor_obj_ungroup_directed(gop_mo(g), gop_mo(gop));
    } else {
        while (g->base.state == 0) {
            if (_gop_timed_wait(g, end_time)) break;
        }

        if (g->base.state != 0) gop = g;
    }
    unlock_gop(g);

    return(gop);
}

//*************************************************************
// gop_timed_waitall - waits up to dt seconds for all the tasks to complete.
//    Returns the same thing as gop_waitall() if they did and OP_STATE_RETRY otherwise.
//*************************************************************

int gop_timed_waitall(gop_op_generic_t *g, int dt)
{
    int status;
    apr_time_t end_time = apr_time_now() + apr_time_from_sec(dt);

    gop_start_execution(g);  //** Make sure things have been submitted

    lock_gop(g);
    if (gop_get_type(g) == Q_TYPE_QUE) {
        while (g->q->nleft > 0) {
            if (_gop_timed_wait(g, end_time)) break;
        }

        status = (g->q->nleft > 0) ? OP_STATE_RETRY : _gop_que_status(g);
    } else {
        while (g->base.state == 0) {
            if (_gop_timed_wait(g, end_time)) break;
        }

        status = (g->base.state == 0) ? OP_STATE_RETRY : _gop_op_status(g);
    }
    unlock_gop(g);

    return(status);
}


//*************************************************************
// single_gop_mark_completed - Marks a single operation as completed and
//   triggers any callbacks if needed
//*************************************************************

void single_gop_mark_completed(gop_op_generic_t *gop, gop_op_status_t status)
{
    gop_op_common_t *base = &(gop->base);
    gop_opque_t *reap;
    int mode;

    log_printf(15, "gop_mark_completed: START gid=%d status=%d\n", gop_id(gop), status.op_status);

    tbx_monitor_obj_integer2(&(gop->base.mo), status.op_status, status.error_code);
    tbx_monitor_obj_destroy(&(gop->base.mo));

    lock_gop(gop);
    log_printf(15, "gop_mark_completed: after lock gid=%d\n", gop_id(gop));

    //** Store the status
    base->status = status;

    //** and trigger any callbacks

    log_printf(15, "gop_mark_completed: before cb gid=%d op_status=%d\n", gop_id(gop), base->status.op_status);

    callback_execute(base->cb, base->status.op_status);

    log_printf(15, "gop_mark_completed: after cb gid=%d op_success=%d\n", gop_id(gop), base->status.op_status);

    base->state = 1;

    //** Lastly trigger the signal. for anybody listening
    apr_thread_cond_broadcast(gop->base.ctl->cond);

    log_printf(15, "gop_mark_completed: after brodcast gid=%d\n", gop_id(gop));

    mode = gop_get_auto_destroy(gop);  //** Get the auto destroy status w/in the lock
    reap = base->ctl->reap;            //** along with any auto destroy ques we finished

    unlock_gop(gop);

    //** Check if we do an auto cleanop
    if (mode == 1) gop_free(gop, OP_DESTROY);

    _opque_reap(reap);  //** Same for the ques
}

//*************************************************************
// gop_mark_completed - Marks the operation as completed and
//   triggers any callbacks if needed.  Any ops coalesced with it are also
//   completed and get the same status, times, and byte count.
//*************************************************************

void gop_mark_completed(gop_op_generic_t *gop, gop_op_status_t status)
{
    gop_command_op_t *cop;
    gop_op_generic_t *sgop;

    //** Process any slaved ops first
    if (gop->op != NULL) {
        cop = &(gop->op->cmd);
        if (cop->coalesced_ops != NULL) {
            while ((sgop = (gop_op_generic_t *)tbx_stack_pop(cop->coalesced_ops)) != NULL) {
                if (sgop->op != NULL) {  //** They were all executed as a single command
                    sgop->op->cmd.start_time = cop->start_time;
                    sgop->op->cmd.end_time = cop->end_time;
                    sgop->op->cmd.io_bytes = cop->io_bytes;
                }
                single_gop_mark_completed(sgop, status);
            }
        }
    }

    //** And lastly the initial op that triggered the coalescing
    //** It's done last to do any coalescing cleanup.
    single_gop_mark_completed(gop, status);
}

//*************************************************************
// gop_auto_destroy_exec - Quick way to exec a command when you
//    don't care about the result of when it completes.  It can already be running
//    or finished.
//*************************************************************

void gop_auto_destroy_exec(gop_op_generic_t *gop)
{
    int finished, submit;
    gop_que_start_t start;

    _opque_start_init(&start);

    //** If it's running it can complete, and be destroyed, as soon as the lock is released so do everything with it held
    submit = 0;
    lock_gop(gop);
    gop->base.auto_destroy = 1;
    if (gop_get_type(gop) == Q_TYPE_QUE) {
        finished = (gop->q->nleft == 0) ? 1 : 0;
        if (!finished) _opque_start_execution(gop->q->opque, &start);
    } else {
        finished = gop->base.state;
        if (!_gop_claim(gop)) submit = 1;
    }
    unlock_gop(gop);

    if (finished) {  //** Nothing to do, which includes an empty que, so just destroy it
        gop_free(gop, OP_DESTROY);
    } else if (submit) {
        gop_op_submit(gop);
    } else {
        _opque_start_finish(&start);
    }
}

//*************************************************************
// gop_sync_exec - Quick way to exec a command when you
//    are only concerned with success/failure
//*************************************************************

int gop_sync_exec(gop_op_generic_t *gop)
{
    int err;

    log_printf(15, "waiting for gid=%d to complete\n", gop_id(gop));
    err = gop_waitall(gop);
    log_printf(15, "gid=%d completed with err=%d\n", gop_id(gop), err);
    gop_free(gop, OP_DESTROY);
    log_printf(15, "After gop destruction\n");

    return(err);
}


//*************************************************************
// gop_sync_exec_status - Quick way to exec a command that just returns
//   the gop status
//*************************************************************

gop_op_status_t gop_sync_exec_status(gop_op_generic_t *gop)
{
    int err;
    gop_op_status_t status;

    log_printf(15, "waiting for gid=%d to complete\n", gop_id(gop));
    err = gop_waitall(gop);
    status = gop_get_status(gop);
    log_printf(15, "gid=%d completed with err=%d\n", gop_id(gop), err);
    gop_free(gop, OP_DESTROY);
    log_printf(15, "After gop destruction\n");

    return(status);
}

//*************************************************************
// gop_reset - Resets an op that has completed so it can be used again.  Any callbacks are dropped.
//*************************************************************

void gop_reset(gop_op_generic_t *gop)
{
    gop->base.id = tbx_atomic_global_counter();

    tbx_monitor_object_fill(&(gop->base.mo), gop->base.mo.type, gop->base.id);
    tbx_monitor_obj_create(&(gop->base.mo), NULL);

    lock_gop(gop);
    callback_destroy(gop->base.cb);
    gop->base.cb = NULL;
    gop->base.parent_q = NULL;
    gop->base.ctl->reap = NULL;
    gop->base.failure_mode = 0;
    gop->base.state = 0;
    gop->base.status = gop_failure_status;
    gop->base.started_execution = 0;
    gop->base.auto_destroy = 0;
    unlock_gop(gop);
}


//*************************************************************
// gop_init_mo - Initializes a generic op using the monitoring type
//*************************************************************

void gop_init_mo(gop_op_generic_t *gop, unsigned char mtype)
{
    tbx_pch_t pch;

    gop_op_common_t *base = &(gop->base);

    tbx_type_memclear(gop, gop_op_generic_t, 1);

    base->id = tbx_atomic_global_counter();
    tbx_monitor_object_fill(&(base->mo), mtype, base->id);
    tbx_monitor_obj_create(&(base->mo), NULL);

    log_printf(15, "gop ptr=%p gid=%d\n", gop, gop_id(gop));

    //** Get the control struct
    pch = tbx_pch_reserve(_gop_control);
    gop->base.ctl = (gop_control_t *)tbx_pch_data(&pch);
    gop->base.ctl->pch = pch;
    gop->base.ctl->reap = NULL;
}

//*************************************************************
// gop_init - Initializes a generic op
//*************************************************************

void gop_init(gop_op_generic_t *gop)
{
    gop_init_mo(gop, MON_INDEX_GOP);
}


//*************************************************************
// gop_generic_free - Frees the data generic internal op data
//*************************************************************

void gop_generic_free(gop_op_generic_t *gop, gop_op_free_mode_t mode)
{
    log_printf(20, "op_generic_free: before lock gid=%d\n", gop_get_id(gop));
    lock_gop(gop);  //** Make sure I own the lock just to be safe
    log_printf(20, "op_generic_free: AFTER lock gid=%d\n", gop_get_id(gop));

    callback_destroy(gop->base.cb);  //** Free the callback chain as well

    unlock_gop(gop);  //** Make sure the lock is left in the proper state for reuse

    tbx_pch_release(_gop_control, &(gop->base.ctl->pch));
}

//*************************************************************
// gop_time_exec - returns the execution time.  It's 0 for a que or dummy op
//*************************************************************

apr_time_t gop_time_exec(gop_op_generic_t *gop)
{
    apr_time_t dt;

    lock_gop(gop);
    dt = (gop->op) ? gop->op->cmd.end_time - gop->op->cmd.start_time : 0;
    unlock_gop(gop);

    return(dt);
}

//*************************************************************
// gop_time_start - returns the start time.  It's 0 for a que or dummy op
//*************************************************************

apr_time_t gop_time_start(gop_op_generic_t *gop)
{
    apr_time_t start_time;

    lock_gop(gop);
    start_time = (gop->op) ? gop->op->cmd.start_time : 0;
    unlock_gop(gop);

    return(start_time);
}

//*************************************************************
// gop_time_end - returns the end time.  It's 0 for a que or dummy op
//*************************************************************

apr_time_t gop_time_end(gop_op_generic_t *gop)
{
    apr_time_t end_time;

    lock_gop(gop);
    end_time = (gop->op) ? gop->op->cmd.end_time : 0;
    unlock_gop(gop);

    return(end_time);
}

//*************************************************************
// gop_time_bytes - Returns the number of bytes moved during the execution time.
//    If the op was coalesced with others this is the total for all of them since
//    they share the same times.  It's 0 if it isn't tracked for the op.
//*************************************************************

int64_t gop_time_bytes(gop_op_generic_t *gop)
{
    int64_t n;

    lock_gop(gop);
    n = (gop->op) ? gop->op->cmd.io_bytes : 0;
    unlock_gop(gop);

    return(n);
}
