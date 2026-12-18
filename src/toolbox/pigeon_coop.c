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

#define _log_module_index 113

#include <stdio.h>
#include <stdlib.h>

#include "pigeon_coop.h"
#include "pigeon_hole.h"
#include "tbx/assert_result.h"
#include "tbx/log.h"
#include "tbx/visibility.h"
#include "tbx/type_malloc.h"

//***************************************************************************
// tbx_pch_data - Returns the item's data, or NULL for a handle that isn't
//     reserved: a released one or the one tbx_pc_next() returns at the end
//***************************************************************************

void *tbx_pch_data(tbx_pch_t *pch)
{
    return(pch->data);
}

//***************************************************************************
// tbx_pc_iter_init - Starts an iteration over the items in use
//***************************************************************************

tbx_pc_iter_t tbx_pc_iter_init(tbx_pc_t *pc)
{
    tbx_pc_iter_t pci;

    apr_thread_mutex_lock(pc->lock);

    pci.pc = pc;
    pci.shelf = 0;
    pci.pi = tbx_ph_iter_init(pc->ph_shelf[pci.shelf]);

    apr_thread_mutex_unlock(pc->lock);

    return(pci);
}

//***************************************************************************
// tbx_pc_next - Returns the next item in use, or a handle with shelf and hole
//     -1 and data NULL when there are no more.  It isn't a snapshot: items
//     reserved or released while it runs may or may not be returned.  If the
//     shelf it's on was freed and made again since the last call it goes on
//     with the new shelf from its start.
//***************************************************************************

tbx_pch_t tbx_pc_next(tbx_pc_iter_t *pci)
{
    int i, slot;
    tbx_pch_t pch;
    tbx_ph_t *shelf;
    tbx_pc_t *pc = pci->pc;

    if (pci->shelf == -1) {
        pch.shelf = -1;
        pch.hole = -1;
        pch.data = NULL;
        return(pch);
    }

    apr_thread_mutex_lock(pc->lock);


    //** Check if coop contracted since last call
    if (pci->shelf >= pc->nshelves) {
        apr_thread_mutex_unlock(pc->lock);
        pch.shelf = -1;
        pch.hole = -1;
        pch.data = NULL;
        return(pch);
    }

    //** If the shelf was freed and made again its pigeon holes are new, so start over on them
    if (pci->pi.ph != pc->ph_shelf[pci->shelf]) pci->pi = tbx_ph_iter_init(pc->ph_shelf[pci->shelf]);

    //** Check if the current shelf has anything used
    slot = tbx_ph_next(&(pci->pi));
    if (slot >= 0) {
        pch.shelf = pci->shelf;
        pch.hole = slot;
        pch.data = &(pc->data_shelf[pch.shelf][pch.hole*pc->item_size]);
        apr_thread_mutex_unlock(pc->lock);
        return(pch);
    } else {  //** Nope got to check the next shelf
        pci->shelf++;
        for (i=pci->shelf; i<pc->nshelves; i++)  {
            shelf = pc->ph_shelf[i];
            if (tbx_ph_used(shelf) > 0) {
                pci->shelf = i;
                pci->pi = tbx_ph_iter_init(shelf);
                slot = tbx_ph_next(&(pci->pi));
                if (slot >= 0) {
                    pch.shelf = pci->shelf;
                    pch.hole = slot;
                    pch.data = (void *)&(pc->data_shelf[pch.shelf][pch.hole*pc->item_size]);
                    apr_thread_mutex_unlock(pc->lock);
                    return(pch);
                }
            }
        }
    }

    apr_thread_mutex_unlock(pc->lock);

    //** Nothing left if we made it here
    pci->shelf = -1;

    pch.shelf = -1;
    pch.hole = -1;
    pch.data = NULL;

    return(pch);
}




//***************************************************************************
//  tbx_pch_release - Releases the item for reuse and clears the handle.
//     Returns 0, or -1 if the handle's shelf or hole isn't valid or the hole
//     isn't in use.  That's a caller bug, so it's logged and nothing changes.
//     Top shelves left empty are freed along with their data, so an item's
//     data can't be used after it's released.  Shelf 0 is always kept.
//***************************************************************************

int tbx_pch_release(tbx_pc_t *pc, tbx_pch_t *pch)
{
    int i, n, n_before;

    apr_thread_mutex_lock(pc->lock);

    log_printf(10, "tbx_pch_release: pc=%s nused=%d nshelves=%d shelf=%d slot=%d\n", pc->name, pc->nused, pc->nshelves, pch->shelf, pch->hole);

    //** Check for valid range
    if ((pch->shelf<0) || (pch->shelf>=pc->nshelves)) {
        log_printf(0, "tbx_pch_release: ERROR pc=%s shelf=%d is invalid\n", pc->name, pch->shelf);
        apr_thread_mutex_unlock(pc->lock);
        return(-1);
    }

    //** The shelf logs and ignores a hole that's out of range or not in use, so only count it if it's released.
    //** Shelves only change with the coop locked so nothing else can change the count.
    n_before = tbx_ph_used(pc->ph_shelf[pch->shelf]);
    tbx_ph_release(pc->ph_shelf[pch->shelf], pch->hole);
    n = tbx_ph_used(pc->ph_shelf[pch->shelf]);
    if (n == n_before) {
        apr_thread_mutex_unlock(pc->lock);
        return(-1);
    }

    pc->check_shelf = pch->shelf;  //** Look here for the next free slot
    pc->nused--;

    //** Invalidate the hole
    pch->hole = -1;
    pch->shelf = -1;
    pch->data = NULL;


    if ((n == 0) && (pc->nshelves > 1)) {  //** Empty shelf so see if we can free up the shelf
        //** Can only free up empty shelves on the top due to pch mapping issues
        i = pc->nshelves-1;
        while ((tbx_ph_used(pc->ph_shelf[i]) == 0) && (i>0)) {
            i--;
        }

        log_printf(10, "tbx_pch_release: pc=%s Attempting to free shelves.  nshelves=%d last_used=%d nused=%d\n", pc->name, pc->nshelves, i, pc->nused);
        tbx_log_flush();
        n = i+1;

        if (n < pc->nshelves) {
            //** Free up the shelves
            for (i=n; i < pc->nshelves; i++) {
                tbx_ph_destroy(pc->ph_shelf[i]);
                pc->free(pc->new_arg, pc->shelf_size, pc->data_shelf[i]);
            }


            //** Adjust the array sizes
            pc->nshelves = n;
            tbx_type_realloc(pc->ph_shelf, tbx_ph_t *, pc->nshelves);
            tbx_type_realloc(pc->data_shelf, char *, pc->nshelves);

            log_printf(10, "tbx_pch_release: pc=%s after free shelves.  nshelves=%d nused=%d\n", pc->name, pc->nshelves, pc->nused);
            tbx_log_flush();

        }
    }

    apr_thread_mutex_unlock(pc->lock);

    return(0);
}

//***************************************************************************
//  tbx_pch_reserve - Reserves a free item and returns its handle.  If every
//     shelf is full a new one is added.
//***************************************************************************

tbx_pch_t tbx_pch_reserve(tbx_pc_t *pc)
{
    int i, slot, n, start_shelf;
    tbx_pch_t pch;

    apr_thread_mutex_lock(pc->lock);

    //** Check for a free slot **
    n = pc->nused / pc->shelf_size;
    start_shelf = (n > pc->check_shelf) ? pc->check_shelf : n;
    for (n=0; n < pc->nshelves; n++) {
        i = (start_shelf + n) % pc->nshelves;
        slot = tbx_ph_reserve(pc->ph_shelf[i]);
        if (slot != -1) {
            pc->nused++;
            pch.shelf = i;
            pch.hole = slot;
            pc->check_shelf = i;
            pch.data = (void *)&(pc->data_shelf[i][slot*pc->item_size]);
            log_printf(15, "tbx_pch_reserve: shelf=%d slot=%d\n", i, slot);
            apr_thread_mutex_unlock(pc->lock);
            return(pch);
        }
    }

    //** No free slots so have to grow the coop by adding a shelf **
    pc->nshelves++;
    tbx_type_realloc(pc->ph_shelf, tbx_ph_t *, pc->nshelves);
    tbx_type_realloc(pc->data_shelf, char *, pc->nshelves);

    i = pc->nshelves-1;
    pc->ph_shelf[i] = tbx_ph_new(pc->name, pc->shelf_size);
    pc->data_shelf[i] = pc->new(pc->new_arg, pc->shelf_size);

    //** get the slot **
    slot = tbx_ph_reserve(pc->ph_shelf[i]);
    pc->check_shelf = i;
    pc->nused++;
    pch.shelf = i;
    pch.hole = slot;
    pch.data = (void *)&(pc->data_shelf[i][slot*pc->item_size]);
    log_printf(15, "tbx_pch_reserve: shelf=%d slot=%d\n", i, slot);


    apr_thread_mutex_unlock(pc->lock);

    return(pch);
}


//***************************************************************************
// tbx_pc_destroy - Destroys the coop and every shelf's data.  Nobody can be
//     using it.
//***************************************************************************

void tbx_pc_destroy(tbx_pc_t *pc)
{
    int i;
    apr_thread_mutex_destroy(pc->lock);
    tbx_apr_pool_destroy(pc->pool);

    for (i=0; i<pc->nshelves; i++) {
        tbx_ph_destroy(pc->ph_shelf[i]);
        pc->free(pc->new_arg, pc->shelf_size, pc->data_shelf[i]);
    }

    tbx_free(pc->ph_shelf);
    tbx_free(pc->data_shelf);
    tbx_free(pc);
}

//***************************************************************************
// tbx_pc_new - Creates a pigeon coop with one shelf.  Shelves are added as
//     they fill up and freed from the top when they empty.
//
//   name - Tag to use when printing log messages.  It isn't copied, so it has
//          to last as long as the coop.
//   size - Number of items to store in each shelf
//   item_size - Size of each item.
//   new_fn - new_fn(new_arg, size) returns the data for a shelf of size
//          items, item_size bytes each
//   free - free(new_arg, size, data) frees a shelf's data
//***************************************************************************
tbx_pc_t *tbx_pc_new(const char *name, int size, int item_size,
                                void *new_arg,
                                tbx_pc_new_fn_t new_fn,
                                tbx_pc_free_fn_t free)
{
    int i;
    int default_shelves = 1;
    tbx_pc_t *pc;

    tbx_type_malloc(pc, tbx_pc_t, 1);

    pc->name = name;
    pc->new = new_fn;
    pc->free = free;
    pc->new_arg = new_arg;
    pc->shelf_size = size;
    pc->item_size = item_size;
    pc->check_shelf = 0;
    pc->nused = 0;
    pc->nshelves = default_shelves;
    tbx_type_malloc(pc->ph_shelf, tbx_ph_t *, default_shelves);
    tbx_type_malloc(pc->data_shelf, char *, default_shelves);

    for (i=0; i<default_shelves; i++) {
        pc->ph_shelf[i] = tbx_ph_new(pc->name, size);
        pc->data_shelf[i] = pc->new(new_arg, size);
    }

    tbx_apr_pool_create(&(pc->pool), NULL);
    apr_thread_mutex_create(&(pc->lock), APR_THREAD_MUTEX_DEFAULT, pc->pool);

    return(pc);
}


