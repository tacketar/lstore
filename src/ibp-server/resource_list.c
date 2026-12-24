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

//****************************************************************
//****************************************************************

#include <assert.h>
#include <string.h>
#include <tbx/apr_pool_wrapper.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
#include "resource_list.h"
#include "resource.h"

#define RL_MAX_HELD 32          //** Max lookups a thread can hold at once
#define RL_WAIT_LOG apr_time_from_sec(60)   //** How often to log while waiting on a resource still in use

//** Resources looked up by this thread.  They're released when its command finishes.
static __thread Resource_t *rl_held[RL_MAX_HELD];
static __thread int rl_n_held = 0;

//****************************************************************
// _rl_unref - Releases a resource reference.  The list lock should be held
//****************************************************************

static void _rl_unref(Resource_list_t *rl, Resource_t *r)
{
    r->rl_refs--;
    if (r->rl_refs <= 0) apr_thread_cond_broadcast(rl->refs_cond);
}

//****************************************************************
// resource_list_release_held - Releases the resources looked up by this
//     thread.  The worker calls this after each command.
//****************************************************************

void resource_list_release_held(Resource_list_t *rl)
{
    int i;

    if (rl_n_held == 0) return;

    apr_thread_mutex_lock(rl->lock);
    for (i=0; i<rl_n_held; i++) _rl_unref(rl, rl_held[i]);
    rl_n_held = 0;
    apr_thread_mutex_unlock(rl->lock);
}

//****************************************************************
// resource_list_release_held_resource - Releases this thread's lookups of
//     the resource.  Used before the thread frees it.
//****************************************************************

void resource_list_release_held_resource(Resource_list_t *rl, Resource_t *r)
{
    int i, j;

    apr_thread_mutex_lock(rl->lock);
    for (i=0, j=0; i<rl_n_held; i++) {
        if (rl_held[i] == r) {
            _rl_unref(rl, r);
        } else {
            rl_held[j++] = rl_held[i];
        }
    }
    rl_n_held = j;
    apr_thread_mutex_unlock(rl->lock);
}

//****************************************************************
// resource_list_refs - Returns the number of references held to the resource
//****************************************************************

int resource_list_refs(Resource_list_t *rl, Resource_t *r)
{
    int n;

    apr_thread_mutex_lock(rl->lock);
    n = r->rl_refs;
    apr_thread_mutex_unlock(rl->lock);

    return (n);
}

//****************************************************************
// resource_list_wait_unused - Waits until nothing holds a reference to the
//     resource.  It should already be removed from the list so no new ones
//     are made.
//****************************************************************

void resource_list_wait_unused(Resource_list_t *rl, Resource_t *r)
{
    apr_time_t start;

    start = apr_time_now();
    apr_thread_mutex_lock(rl->lock);
    while (r->rl_refs > 0) {
        if (apr_thread_cond_timedwait(rl->refs_cond, rl->lock, RL_WAIT_LOG) == APR_TIMEUP) {
            log_printf(0, "Waiting on %d command(s) still using RID %s for " TT " secs\n", r->rl_refs, r->name,
                       apr_time_sec(apr_time_now() - start));
        }
    }
    apr_thread_mutex_unlock(rl->lock);
}

//****************************************************************
// resource_list_n_used - Returns the number of resources
//****************************************************************

int resource_list_n_used(Resource_list_t *rl)
{
    int n;

    apr_thread_mutex_lock(rl->lock);
    n = rl->n;
    apr_thread_mutex_unlock(rl->lock);

    return (n);
}

//****************************************************************
// resource_list_iterator - Creates a resource list iterator
//****************************************************************

resource_list_iterator_t resource_list_iterator(Resource_list_t *rl)
{
    resource_list_iterator_t it;

    it.slot = 0;
    it.r = NULL;
    return (it);
}

//****************************************************************
// resource_list_iterator_destroy - Destroys a resource list iterator and
//     releases the resource it's on
//****************************************************************

void resource_list_iterator_destroy(Resource_list_t *rl, resource_list_iterator_t *it)
{
    if (it->r == NULL) return;

    apr_thread_mutex_lock(rl->lock);
    _rl_unref(rl, it->r);
    apr_thread_mutex_unlock(rl->lock);
    it->r = NULL;
}

//****************************************************************
// resource_list_iterator_next - Returns the next resource.  The iterator holds
//     a reference to it until the next call or the iterator is destroyed.
//****************************************************************

Resource_t *resource_list_iterator_next(Resource_list_t *rl, resource_list_iterator_t *it)
{
    int i;
    Resource_t *r;

    apr_thread_mutex_lock(rl->lock);

    if (it->r) {
        _rl_unref(rl, it->r);
        it->r = NULL;
    }

    r = NULL;
    for (i = it->slot; i < rl->max_res; i++) {
        if (rl->res[i].used == 1) {
            it->slot = i + 1;
            r = rl->res[i].r;
            r->rl_refs++;
            it->r = r;
            break;
        }
    }
    if (r == NULL) it->slot = rl->max_res;

    apr_thread_mutex_unlock(rl->lock);

    log_printf(15, "resource_list_iterator_next: r=%s\n", (r) ? r->name : "NULL");
    return (r);
}

//****************************************************************
// _resource_list_insert - Adds a resource to the list and returns
//  the array index
//      NOTE:  NO Locking is performed!!!!!
//****************************************************************

int _resource_list_insert(Resource_list_t *rl, Resource_t *r)
{
    int i, n;
    char *crid = NULL;
    char str[RID_LEN];

    n = 0;
    if (rl->n == rl->max_res) { //** See if we need to grow the array
        n = rl->max_res + 1;
        tbx_type_realloc(rl->res, rl_ele_t, n);
        assert_result_not_null(rl->res);
        for (i = rl->max_res; i < n; i++) {
            rl->res[i].used = 0;
        }
        rl->max_res = n;
    }
    //** Find a slot
    for (i = 0; i < rl->max_res; i++) {
        n = (rl->n + i) % rl->max_res;
        if (rl->res[n].used == 0)
            break;
    }

    //** Finally add it
    ibps_rid2str(r->rid, str);
    assert_result_not_null(crid = tbx_stk_strdup(str));
    rl->res[n].crid = crid;
    rl->res[n].r = r;
    r->rl_refs = 0;
    rl->res[n].used = 1;
    apr_hash_set(rl->table, crid, APR_HASH_KEY_STRING, r);
    rl->n++;

    return (n);
}

//****************************************************************
// resource_list_insert - Adds a resource to the list and returns
//  the array index
//****************************************************************

int resource_list_insert(Resource_list_t *rl, Resource_t *r)
{
    int err;

    apr_thread_mutex_lock(rl->lock);
    err = _resource_list_insert(rl, r);
    apr_thread_mutex_unlock(rl->lock);

    return (err);
}

//****************************************************************
// _rl_find_str - Returns the matching string on the stack or NULL.  The
//     stack's current position is left on it.  The list lock should be held.
//****************************************************************

static char *_rl_find_str(tbx_stack_t *stack, char *rid)
{
    char *prid;

    tbx_stack_move_to_top(stack);
    while ((prid = tbx_stack_get_current_data(stack)) != NULL) {
        if (strcmp(rid, prid) == 0) return(prid);
        tbx_stack_move_down(stack);
    }

    return(NULL);
}

//****************************************************************
// resource_list_detach_done - Removes the RID from the detaching list once
//     it's unmounted so it can be attached again
//****************************************************************

void resource_list_detach_done(Resource_list_t *rl, char *rid)
{
    char *prid;

    apr_thread_mutex_lock(rl->lock);
    if ((prid = _rl_find_str(rl->detaching, rid)) != NULL) {
        tbx_stack_delete_current(rl->detaching, 0, 0);
        tbx_free(prid);
    }
    apr_thread_mutex_unlock(rl->lock);
}

//****************************************************************
// resource_list_delete - Removes a resource from the list.  The RID is put
//     on the detaching list until resource_list_detach_done() is called so
//     it can't be attached again while it's still mounted.
//****************************************************************

int resource_list_delete(Resource_list_t *rl, Resource_t *r)
{
    int i, notfound;

    apr_thread_mutex_lock(rl->lock);
    notfound = 1;

    for (i = 0; i < rl->max_res; i++) {
        if (rl->res[i].used == 1) {
            log_printf(15, "checking res[%d]=%s for %s\n", i, rl->res[i].r->name, r->name);
            if (rl->res[i].r == r) {    //** Found it
                log_printf(15, "REMOVING res[%d]=%s for %s\n", i, rl->res[i].r->name, r->name);
                rl->n--;
                rl->res[i].r = NULL;
                rl->res[i].used = 0;
                apr_hash_set(rl->table, rl->res[i].crid, APR_HASH_KEY_STRING, NULL);
                tbx_stack_push(rl->detaching, rl->res[i].crid);   //** The list takes the string
                notfound = 0;
                break;
            }
        }
    }

    apr_thread_mutex_unlock(rl->lock);

    return (notfound);
}


//****************************************************************
//  create_resource_list - Takes a list of resources and
//     creates a hash map from RID -> resource
//** NOT thread safe for inserst!
//****************************************************************

Resource_list_t *create_resource_list(int n)
{
    int i;
    Resource_list_t *rl;

    tbx_type_malloc_clear(rl, Resource_list_t, 1);
    tbx_type_malloc_clear(rl->res, rl_ele_t, n);
    assert_result(tbx_apr_pool_create(&(rl->mpool), NULL), APR_SUCCESS);
    assert_result_not_null(rl->table = apr_hash_make(rl->mpool));
    apr_thread_mutex_create(&(rl->lock), APR_THREAD_MUTEX_DEFAULT, rl->mpool);
    apr_thread_cond_create(&(rl->refs_cond), rl->mpool);
    rl->pending = tbx_stack_new();
    rl->detaching = tbx_stack_new();

    rl->n = 0;
    rl->max_res = n;
    rl->pick_index = 0;
    resource_set_pick_policy(rl, RL_PICK_ROUND_ROBIN);

    for (i = 0; i < n; i++) {
        rl->res[i].used = 0;
        rl->res[i].r = NULL;
    }

    return (rl);
}

//****************************************************************
// free_resource_list - Frees the resource list
//****************************************************************

void free_resource_list(Resource_list_t *rl)
{
    int i;
    char *prid;

    apr_thread_cond_destroy(rl->refs_cond);
    apr_thread_mutex_destroy(rl->lock);
    tbx_apr_pool_destroy(rl->mpool);

    for (i = 0; i < rl->max_res; i++) {
        if (rl->res[i].used == 1)
            tbx_free(rl->res[i].crid);
    }

    while ((prid = tbx_stack_pop(rl->pending)) != NULL) tbx_free(prid);
    tbx_stack_free(rl->pending, 0);
    while ((prid = tbx_stack_pop(rl->detaching)) != NULL) tbx_free(prid);
    tbx_stack_free(rl->detaching, 0);
    tbx_free(rl->res);
    tbx_free(rl);
}

//****************************************************************
//  resource_lookup - Returns the resource associated with the RID.  The
//     thread holds a reference to it until resource_list_release_held()
//     is called, which the worker does after each command.  A detach waits
//     for the references to be released before freeing the resource.
//****************************************************************

Resource_t *resource_lookup(Resource_list_t *rl, char *rid)
{
    Resource_t *r;

    apr_thread_mutex_lock(rl->lock);
    r = (Resource_t *) apr_hash_get(rl->table, rid, APR_HASH_KEY_STRING);
    if (r) {
        if (rl_n_held < RL_MAX_HELD) {
            r->rl_refs++;
            rl_held[rl_n_held++] = r;
        } else {
            log_printf(0, "ERROR: Thread already holds %d resources.  Not holding RID %s\n", rl_n_held, rid);
        }
    }
    apr_thread_mutex_unlock(rl->lock);

    return (r);
}

//****************************************************************
//  resource_list_pending_insert - Adds the RID to the pending list.  The list
//     keeps its own copy.  Returns 1 if it's already pending and 2 if it's
//     still being detached
//****************************************************************

int resource_list_pending_insert(Resource_list_t *rl, char *rid)
{
    int err;
    char *prid;

    apr_thread_mutex_lock(rl->lock);
    tbx_stack_move_to_top(rl->pending);
    err = 0;
    while ((prid = tbx_stack_get_current_data(rl->pending)) != NULL) {
        log_printf(10, "rid=%s prid=%s\n", rid, prid);
        if (strcmp(rid, prid) == 0) {
            log_printf(0, "Attempting to insert an already pending RID=%s!\n", rid);
            err = 1;
            break;
        }

        tbx_stack_move_down(rl->pending);
    }

    if ((err == 0) && (_rl_find_str(rl->detaching, rid) != NULL)) {
        log_printf(0, "Attempting to insert RID=%s which is still being detached!\n", rid);
        err = 2;
    }

    if (err == 0) {             //** Safe to insert it
        tbx_stack_push(rl->pending, tbx_stk_strdup(rid));
    }
    apr_thread_mutex_unlock(rl->lock);

    return (err);
}

//****************************************************************
//  resource_list_pending_activate - Moves the pending RID to the list of
//     resources.  Returns the slot or -1 if the RID isn't pending
//****************************************************************

int resource_list_pending_activate(Resource_list_t *rl, char *rid, Resource_t *r)
{
    int slot;
    char *prid;

    apr_thread_mutex_lock(rl->lock);
    tbx_stack_move_to_top(rl->pending);
    slot = -1;
    while ((prid = tbx_stack_get_current_data(rl->pending)) != NULL) {
        log_printf(10, "rid=%s prid=%s\n", rid, prid);
        if (strcmp(rid, prid) == 0) {
            tbx_stack_delete_current(rl->pending, 0, 0);
            tbx_free(prid);
            slot = _resource_list_insert(rl, r);
            break;
        }

        tbx_stack_move_down(rl->pending);
    }
    apr_thread_mutex_unlock(rl->lock);

    if (slot == -1) {
        log_printf(0, "No pending RID matches %s\n", rid);
    }

    return (slot);
}

//****************************************************************
//  resource_list_pending_remove - Removes a pending RID whose mount failed.
//     Returns 1 if it wasn't pending
//****************************************************************

int resource_list_pending_remove(Resource_list_t *rl, char *rid)
{
    int err;
    char *prid;

    apr_thread_mutex_lock(rl->lock);
    tbx_stack_move_to_top(rl->pending);
    err = 1;
    while ((prid = tbx_stack_get_current_data(rl->pending)) != NULL) {
        if (strcmp(rid, prid) == 0) {
            tbx_stack_delete_current(rl->pending, 0, 0);
            tbx_free(prid);
            err = 0;
            break;
        }

        tbx_stack_move_down(rl->pending);
    }
    apr_thread_mutex_unlock(rl->lock);

    return (err);
}

//****************************************************************
//  resource_pick_random - Returns a random writable resource or NULL
//     and an empty RID if none are writable
//****************************************************************

Resource_t *resource_pick_random(Resource_list_t *rl, rid_t *rid)
{
    unsigned int ui;
    int slot, i, k, mode;

    tbx_random_get_bytes(&ui, sizeof(ui));
    double d = (1.0 * ui) / (UINT_MAX + 1.0);

    slot = rl->n * d;

    k = slot;
    for (i = 0; i < rl->max_res; i++) {
        slot = (k + i) % rl->max_res;
        if (rl->res[slot].used == 1) {
            mode = resource_get_mode(rl->res[slot].r);
            if ((mode & RES_MODE_WRITE) > 0) {  //** Found a match
                if (rid != NULL) *rid = rl->res[slot].r->rid;
                return (rl->res[slot].r);
            }
        }
    }

    if (rid != NULL) ibps_empty_rid(rid);   //** Nothing is writable
    return (NULL);
}

//****************************************************************
//  resource_pick_round_robin - Rounds robin through the writable resources.
//     Returns NULL and an empty RID if none are writable
//****************************************************************

Resource_t *resource_pick_round_robin(Resource_list_t *rl, rid_t *rid)
{
    int i, k, mode;
    int slot;

    slot = rl->pick_index % rl->max_res;

    k = slot;
    for (i = 0; i < rl->max_res; i++) {
        slot = (k + i) % rl->max_res;
        log_printf(15, "resource_pick_round_robin: i=%d slot=%d used=%d n=%d max=%d\n", i, slot,
                   rl->res[slot].used, rl->n, rl->max_res);
        if (rl->res[slot].used == 1) {
            mode = resource_get_mode(rl->res[slot].r);
            if ((mode & RES_MODE_WRITE) > 0) {  //** Found a match
                rl->pick_index = (slot + 1) % rl->max_res;
                if (rid != NULL) *rid = rl->res[slot].r->rid;
                return (rl->res[slot].r);
            }
        }
    }

    if (rid != NULL) ibps_empty_rid(rid);   //** Nothing is writable
    return (NULL);
}

//****************************************************************
//  resource_pick_most_free - Returns the writable resource with the most
//     free space.  Returns NULL and an empty RID if none are writable
//****************************************************************

Resource_t *resource_pick_most_free(Resource_list_t *rl, rid_t *rid)
{
    int i, free_index, mode;
    uint64_t space;
    int64_t free_space;

    free_space = -1;
    free_index = -1;

    for (i = 0; i < rl->max_res; i++) {
        if (rl->res[i].used == 1) {
            mode = resource_get_mode(rl->res[i].r);
            if ((mode & RES_MODE_WRITE) > 0) {
                space = resource_allocable(rl->res[i].r);
                if ((int64_t)space > free_space) {
                    free_space = space;
                    free_index = i;
                }
            }
        }
    }

    if (free_index == -1) {   //** Nothing is writable
        if (rid != NULL) ibps_empty_rid(rid);
        return (NULL);
    }

    if (rid != NULL)
        *rid = rl->res[free_index].r->rid;
    return (rl->res[free_index].r);
}

//****************************************************************
//  resource_pick - Returns a writable resource based on the current policy
//     or NULL and an empty RID if there isn't one
//****************************************************************

Resource_t *resource_pick(Resource_list_t *rl, rid_t *rid)
{
    Resource_t *r;

    apr_thread_mutex_lock(rl->lock);

    if (rl->n > 0) {
        r = rl->pick_routine(rl, rid);
    } else {
        ibps_empty_rid(rid);
        apr_thread_mutex_unlock(rl->lock);
        return (NULL);
    }
    apr_thread_mutex_unlock(rl->lock);

    return (r);
}

//****************************************************************
//  resource_set_pick_policy - Sets the pick policy
//****************************************************************

void resource_set_pick_policy(Resource_list_t *rl, int policy)
{
    switch (policy) {
    case RL_PICK_RANDOM:
        rl->pick_routine = resource_pick_random;
        break;
    case RL_PICK_ROUND_ROBIN:
        rl->pick_routine = resource_pick_round_robin;
        break;
    case RL_PICK_MOST_FREE:
        rl->pick_routine = resource_pick_most_free;
        break;
    default:
        rl->pick_routine = resource_pick_round_robin;
        break;
    }
}
