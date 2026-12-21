/*
   Copyright 2016 Vanderbilt University

   Licensed under the Apache License, Version 2.0 (the "License") TBX_IO_DECLARE_END
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

#include <stdio.h>
#include <dlfcn.h>
#include <apr_errno.h>
#include <apr_general.h>
#include <sodium.h>
#include <tbx/assert_result.h>
#include <tbx/io.h>

#include "tbx/constructor_wrapper.h"
#include "tbx/constructor.h"

void _log_init();
void _dio_init();

#ifdef ACCRE_CONSTRUCTOR_PREPRAGMA_ARGS
#pragma ACCRE_CONSTRUCTOR_PREPRAGMA_ARGS(tbx_construct_fn)
#endif
ACCRE_DEFINE_CONSTRUCTOR(tbx_construct_fn)
#ifdef ACCRE_CONSTRUCTOR_POSTPRAGMA_ARGS
#pragma ACCRE_CONSTRUCTOR_POSTPRAGMA_ARGS(tbx_construct_fn)
#endif

#ifdef ACCRE_DESTRUCTOR_PREPRAGMA_ARGS
#pragma ACCRE_DESTRUCTOR_PREPRAGMA_ARGS(tbx_destruct_fn)
#endif
ACCRE_DEFINE_DESTRUCTOR(tbx_destruct_fn)
#ifdef ACCRE_DESTRUCTOR_POSTPRAGMA_ARGS
#pragma ACCRE_DESTRUCTOR_POSTPRAGMA_ARGS(tbx_destruct_fn)
#endif

static void tbx_construct_fn() {
    tbx_io_init(RTLD_DEFAULT, 0);  //** Init all the IO wrapper functions
    apr_status_t ret = apr_initialize();
    FATAL_UNLESS(ret == APR_SUCCESS);

    //** libsodium only promises to be thread safe after sodium_init(), and without it, it never picks its faster code,
    //** so the encrypted connections, encryption at rest and the PSK logins run at about half speed.  Calling it
    //** again elsewhere does nothing.
    FATAL_UNLESS(sodium_init() >= 0);

    _log_init();
    _dio_init();
}

//** This is a dummy routine to trigger loading the constructor when using a static library
void tbx_construct_fn_static() { return; }

//** How many holders of the exit guard there are
static int _tbx_exit_guard = 0;

void tbx_exit_guard_hold() { __atomic_add_fetch(&_tbx_exit_guard, 1, __ATOMIC_SEQ_CST); }
void tbx_exit_guard_release() { __atomic_sub_fetch(&_tbx_exit_guard, 1, __ATOMIC_SEQ_CST); }
int tbx_exit_guard_held() { return(__atomic_load_n(&_tbx_exit_guard, __ATOMIC_SEQ_CST) > 0); }

//** apr_terminate() destroys every pool.  If the process is exiting without shutting down, LStore's threads
//** are still waiting on condition variables in them and destroying those never returns, so it's skipped.
//** The process is ending so the OS reclaims the memory anyway.
static void tbx_destruct_fn() {
    if (tbx_exit_guard_held()) return;
    apr_terminate();
}
