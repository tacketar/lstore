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

#ifndef ACCRE_GOP_H_INCLUDED
#define ACCRE_GOP_H_INCLUDED

#include <apr_hash.h>
#include <apr_thread_cond.h>
#include <apr_thread_mutex.h>
#include <apr_time.h>
#include <tbx/atomic_counter.h>
#include <tbx/network.h>
#include <tbx/pigeon_coop.h>
#include <tbx/stack.h>

#include "callback.h"
#include "gop/types.h"
#include "gop/gop.h"

#ifdef __cplusplus
extern "C" {
#endif

// Types
struct gop_control_t {
    apr_thread_mutex_t *lock;  //** shared lock
    apr_thread_cond_t *cond;   //** shared condition variable
    tbx_pch_t  pch;   //** Pigeon coop hole for the lock and cond
    gop_opque_t *reap;  //** Auto destroy que to free once the lock is released
};

typedef struct {            //** What's left to do, after releasing the locks, to finish starting a que
    tbx_stack_t ops;        //** Callbacks of the ops to submit.  They're already flagged as started
    gop_opque_t *empty;     //** Ques without any tasks, linked by the reap field in their control struct
} gop_que_start_t;

//** Flags the op as started and returns if it already was.  Only the caller that gets 0 can execute it.
//** It's atomic since starting a que does this without the op's lock.
#define _gop_claim(gop) __atomic_exchange_n(&((gop)->base.started_execution), 1, __ATOMIC_SEQ_CST)

extern tbx_atomic_int_t _opque_counter;


void gop_simple_cb(void *v, int mode);

void gop_set_success_state(gop_op_generic_t *g, gop_op_status_t state);
int gop_will_block(gop_op_generic_t *g);
int gop_timed_waitall(gop_op_generic_t *g, int dt);


void gop_callback_append(gop_op_generic_t *gop, gop_callback_t *cb);

#ifdef __cplusplus
}
#endif


#endif

