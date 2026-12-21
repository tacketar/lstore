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

#pragma once
#ifndef ACCRE_TBX_CONSTRUCTOR_H_INCLUDED
#define ACCRE_TBX_CONSTRUCTOR_H_INCLUDED

#include <tbx/visibility.h>

#ifdef __cplusplus
extern "C" {
#endif

TBX_API void tbx_construct_fn_static();

//** Exit guard.  While it's held the library destructors skip apr_terminate().  It's held while LStore's
//** background threads run, from gop_init_opque_system() to gop_shutdown(), since apr_terminate() at exit
//** would hang destroying the condition variables those threads are waiting on.
TBX_API void tbx_exit_guard_hold();
TBX_API void tbx_exit_guard_release();
TBX_API int tbx_exit_guard_held();

#ifdef __cplusplus
}
#endif

#endif
