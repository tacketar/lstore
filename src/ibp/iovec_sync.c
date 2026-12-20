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

#define _log_module_index 135

#include <gop/opque.h>
#include <gop/types.h>
#include <ibp/protocol.h>
#include <stdlib.h>
#include <tbx/log.h>
#include <tbx/stack.h>


//=============================================================


//*************************************************************
// ibp_sync_execute - Executes the que's tasks with at most nthreads running at
//    a time and waits for them all to complete.  The que shouldn't have been started.
//    When done the tasks are on the que's finished list, just like opque_waitall().
//*************************************************************

int ibp_sync_execute(gop_opque_t *q, int nthreads)
{
    tbx_stack_t *tasks, *done;
    gop_callback_t *cb;
    gop_op_generic_t *gop;
    int err;

    log_printf(15, "ibp_sync_execute: Start! ncommands=%d\n", tbx_stack_count(q->qd.list));
    gop_default_sort_ops(NULL, q);

    if (nthreads < 1) nthreads = 1;

    //** Take the tasks so we control when they start
    tasks = q->qd.list;
    q->qd.list = tbx_stack_new();
    done = tbx_stack_new();

    while ((cb = (gop_callback_t *)tbx_stack_pop(tasks)) != NULL) {  //** The task owns the callback
        gop_start_execution((gop_op_generic_t *)cb->priv);

        //** Those still in tasks are also counted as left
        while ((gop_opque_tasks_left(q) - tbx_stack_count(tasks)) >= nthreads) {
            gop = opque_waitany(q);
            if (gop != NULL) tbx_stack_push(done, gop);
        }
    }

    err = opque_waitall(q);

    //** Everything has completed so it's safe to put them back
    while ((gop = (gop_op_generic_t *)tbx_stack_pop(done)) != NULL) {
        tbx_stack_push(q->qd.finished, gop);
    }

    tbx_stack_free(tasks, 0);
    tbx_stack_free(done, 0);

    return((err == OP_STATE_SUCCESS) ? IBP_OK : IBP_E_GENERIC);
}
