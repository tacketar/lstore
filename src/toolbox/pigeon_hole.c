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

//******************************************************************
//******************************************************************

#define _log_module_index 114

#include <string.h>
#include <stdio.h>
#include <stdlib.h>

#include "pigeon_hole.h"
#include "tbx/assert_result.h"
#include "tbx/log.h"
#include "tbx/type_malloc.h"

//***************************************************************************
// tbx_ph_iter_init - Starts an iteration over the used holes.  It isn't a
//     snapshot: holes other threads reserve or release while it runs may or
//     may not be returned.
//***************************************************************************

tbx_ph_iter_t tbx_ph_iter_init(tbx_ph_t *ph)
{
    tbx_ph_iter_t pi;

    apr_thread_mutex_lock(ph->lock);

    pi.ph = ph;
    pi.start_slot = ph->next_slot - ph->nused;
    if (pi.start_slot < 0) pi.start_slot = pi.start_slot + ph->nholes;
    pi.found = 0;
    pi.count = 0;

    apr_thread_mutex_unlock(ph->lock);

    return(pi);
}

//***************************************************************************
// tbx_ph_next - Returns the next used hole, or -1 when there are no more.
//     Each hole is looked at once.
//***************************************************************************

int tbx_ph_next(tbx_ph_iter_t *pi)
{
    int i, slot;
    tbx_ph_t *ph = pi->ph;

    if (pi->count == -1) return(-1);

    apr_thread_mutex_lock(ph->lock);
    for (i=pi->count; i<ph->nholes; i++) {
        slot = (pi->start_slot + i) % ph->nholes;
        if (ph->hole[slot] == 1) {
            apr_thread_mutex_unlock(ph->lock);

            pi->count = i+1;
            pi->found++;
            return(slot);
        }
    }

    apr_thread_mutex_unlock(ph->lock);

    pi->count = -1;
    return(-1);
}


//***************************************************************************
// tbx_ph_used - Returns the number of holes used
//***************************************************************************

int tbx_ph_used(tbx_ph_t *ph)
{
    int n;

    apr_thread_mutex_lock(ph->lock);
    n = ph->nused;
    apr_thread_mutex_unlock(ph->lock);

    return(n);
}

//***************************************************************************
// tbx_ph_free - Returns the number of holes free
//***************************************************************************

int tbx_ph_free(tbx_ph_t *ph)
{
    int n;

    apr_thread_mutex_lock(ph->lock);
    n = ph->nholes - ph->nused;
    apr_thread_mutex_unlock(ph->lock);

    return(n);
}

//***************************************************************************
//  tbx_ph_release - Releases a hole for reuse.  A slot that's out of range
//     or isn't in use is a caller bug, so it's logged as an error and ignored.
//***************************************************************************

void tbx_ph_release(tbx_ph_t *ph, int slot)
{
    apr_thread_mutex_lock(ph->lock);
    log_printf(15, "tbx_ph_release: ph=%s nholes=%d start nused=%d slot=%d\n", ph->name, ph->nholes, ph->nused, slot);

    //** Check for valid range
    if ((slot<0) || (slot>=ph->nholes)) {
        log_printf(0, "tbx_ph_release: ERROR ph=%s nholes=%d slot=%d is invalid\n", ph->name, ph->nholes, slot);
        apr_thread_mutex_unlock(ph->lock);
        return;
    }

    if (ph->hole[slot] == 1) {
        ph->hole[slot] = 0;
        ph->nused--;
    } else {
        log_printf(0, "tbx_ph_release: ERROR ph=%s nholes=%d nused=%d slot=%d is NOT USED!!!\n", ph->name, ph->nholes, ph->nused, slot);
    }
    apr_thread_mutex_unlock(ph->lock);
}

//***************************************************************************
//  tbx_ph_reserve - Reserves a free hole and returns it, or -1 if they're all
//     in use.  The search starts after the last hole reserved.
//***************************************************************************

int tbx_ph_reserve(tbx_ph_t *ph)
{
    int i, slot;

    apr_thread_mutex_lock(ph->lock);

    if (ph->nused == ph->nholes) { //** All holes used so return
        apr_thread_mutex_unlock(ph->lock);
        return(-1);
    }

    for (i=0; i < ph->nholes; i++) {
        slot = (ph->next_slot + i) % ph->nholes; //** Start scanning after the last hole reserved
        if (ph->hole[slot] == 0) {
            ph->hole[slot] = 1;
            ph->nused++;
            ph->next_slot = (slot+1) % ph->nholes;
            log_printf(10, "tbx_ph_reserve: ph=%s slot=%d\n", ph->name, slot);
            apr_thread_mutex_unlock(ph->lock);
            return(slot);
        }
    }

    //** The count says a hole is free but none is, so the counts are corrupt
    log_printf(0, "tbx_ph_reserve: ERROR ph=%s nholes=%d nused=%d but no hole is free\n", ph->name, ph->nholes, ph->nused);
    FATAL_UNLESS(ph->nused == ph->nholes);

    apr_thread_mutex_unlock(ph->lock);
    return(-1);
}


//***************************************************************************
// tbx_ph_destroy - Destroys the pigeon holes.  Nobody can be using them.
//***************************************************************************

void tbx_ph_destroy(tbx_ph_t *ph)
{
    apr_thread_mutex_destroy(ph->lock);
    tbx_apr_pool_destroy(ph->pool);

    tbx_free(ph->hole);
    tbx_free(ph);
}

//***************************************************************************
// tbx_ph_new - Creates size pigeon holes, all free.  name is used in log
//     messages and isn't copied, so it has to last as long as they do.
//***************************************************************************

tbx_ph_t *tbx_ph_new(const char *name, int size)
{
    tbx_ph_t *ph;

    tbx_type_malloc_clear(ph, tbx_ph_t, 1);
    tbx_type_malloc_clear(ph->hole, char, size);

    ph->name = name;
    tbx_apr_pool_create(&(ph->pool), NULL);
    apr_thread_mutex_create(&(ph->lock), APR_THREAD_MUTEX_DEFAULT, ph->pool);

    ph->nholes = size;
    ph->nused = 0;
    ph->next_slot = 0;

    return(ph);
}


