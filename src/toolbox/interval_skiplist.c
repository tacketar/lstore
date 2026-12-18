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

#define _log_module_index 105

#include <string.h>
#include <stdlib.h>

#include "interval_skiplist.h"
#include "skiplist.h"
#include "tbx/log.h"
#include "tbx/type_malloc.h"

//*********************************************************************************
//  How the intervals are kept: each end point is a skiplist node whose data is a
//  tbx_isl_node_t.  A point (lo == hi) is on its node's point list.  Any other
//  interval is on its lo node's start list and its hi node's end list, and is
//  marked on a chain of edges (a node to its next[i]) covering lo to hi, so just
//  one of the edges crossing any position inside it has it.  A node is only kept
//  while it's an end point of some interval.  When one stops being, the intervals
//  marked across it are taken off, the node is dropped and they're marked again.
//  Every list entry points to its interval's tbx_isl_interval_t, which keeps the
//  interval's end nodes and its bounds as they were inserted.  With no dup a node
//  is keyed on those bounds, so when the interval it's keyed on is removed and
//  the node stays, it's keyed on another interval's.
//*********************************************************************************

//*********************************************************************************
// _isl_cmp - Compares the 2 keys with the list's compare routine
//*********************************************************************************

static int _isl_cmp(tbx_isl_t *isl, tbx_sl_key_t *a, tbx_sl_key_t *b)
{
    return(isl->sl->compare->fn(isl->sl->compare->arg, a, b));
}

//*********************************************************************************
// _isl_list_add - Adds an entry for the interval to the list
//*********************************************************************************

static void _isl_list_add(tbx_isl_data_t **list, tbx_isl_interval_t *iv)
{
    tbx_isl_data_t *d;

    tbx_type_malloc(d, tbx_isl_data_t, 1);
    d->iv = iv;
    d->next = *list;
    *list = d;
}

//*********************************************************************************
// _isl_list_remove - Removes the interval's entry from the list.  Returns 0, or 1
//     if it's not there.
//*********************************************************************************

static int _isl_list_remove(tbx_isl_data_t **list, tbx_isl_interval_t *iv)
{
    tbx_isl_data_t *curr, **prev;

    for (prev = list; (curr = *prev) != NULL; prev = &(curr->next)) {
        if (curr->iv == iv) {
            *prev = curr->next;
            tbx_free(curr);
            return(0);
        }
    }

    return(1);
}

//*********************************************************************************
// _isl_list_free - Frees the list's entries
//*********************************************************************************

static void _isl_list_free(tbx_isl_data_t *list)
{
    tbx_isl_data_t *d;

    while (list != NULL) {
        d = list;
        list = list->next;
        tbx_free(d);
    }
}

//*********************************************************************************
// _isl_node_free - Frees a node's lists and the node
//*********************************************************************************

static void _isl_node_free(int level, tbx_isl_node_t *isln)
{
    int i;

    _isl_list_free(isln->point);
    _isl_list_free(isln->start);
    _isl_list_free(isln->end);
    for (i=0; i<=level; i++) _isl_list_free(isln->edge[i]);
    tbx_free(isln->edge);
    tbx_free(isln);
}

//*********************************************************************************
// _isl_mark - Marks the interval on a chain of edges from its lo node to its hi
//     node, taking the highest edge that doesn't pass hi from each node
//*********************************************************************************

static void _isl_mark(tbx_isl_t *isl, tbx_isl_interval_t *iv)
{
    tbx_sl_node_t *sn;
    unsigned int i;

    sn = iv->lo_sn;
    while (sn != iv->hi_sn) {
        for (i=sn->level; i>0; i--) {
            if ((sn->next[i] != NULL) && (_isl_cmp(isl, sn->next[i]->key, iv->hi_sn->key) <= 0)) break;
        }
        _isl_list_add(&(((tbx_isl_node_t *)sn->ele.data)->edge[i]), iv);
        sn = sn->next[i];
    }
}

//*********************************************************************************
// _isl_unmark - Takes the interval's marks off, following its chain of edges
//*********************************************************************************

static void _isl_unmark(tbx_isl_interval_t *iv)
{
    tbx_sl_node_t *sn;
    tbx_isl_node_t *isln;
    unsigned int i;

    sn = iv->lo_sn;
    while (sn != iv->hi_sn) {
        isln = (tbx_isl_node_t *)sn->ele.data;
        for (i=0; i<=sn->level; i++) {
            if (_isl_list_remove(&(isln->edge[i]), iv) == 0) break;
        }
        if (i > sn->level) {  //** Its chain is broken, which shouldn't happen
            log_printf(0, "ERROR: an interval isn't marked on any edge from a node it has to pass\n");
            return;
        }
        sn = sn->next[i];
    }
}

//*********************************************************************************
// _isl_node_get - Returns the node for the key, adding it if it isn't there
//*********************************************************************************

static tbx_sl_node_t *_isl_node_get(tbx_isl_t *isl, tbx_sl_key_t *key)
{
    tbx_sl_t *sl = isl->sl;
    tbx_sl_node_t *ptr[SKIPLIST_MAX_LEVEL];
    tbx_sl_node_t *sn;
    tbx_isl_node_t *isln;
    tbx_isl_data_t *d;
    unsigned int i;

    memset(ptr, 0, sizeof(ptr));
    if (find_key(sl, ptr, key, 0) == 0) return(ptr[0]->next[0]);

    tbx_type_malloc_clear(isln, tbx_isl_node_t, 1);
    sn = pos_tbx_sl_insert(sl, ptr, key, isln);  //** It dups the key
    sl->n_keys++;
    sl->n_ele++;
    tbx_type_malloc_clear(isln->edge, tbx_isl_data_t *, sn->level+1);

    //** The edges it splits were covered by the intervals marked on them, so its new ones are too
    for (i=0; i<=sn->level; i++) {
        if (ptr[i] == sl->head) continue;
        for (d = ((tbx_isl_node_t *)ptr[i]->ele.data)->edge[i]; d != NULL; d = d->next) {
            _isl_list_add(&(isln->edge[i]), d->iv);
        }
    }

    return(sn);
}

//*********************************************************************************
// _isl_node_drop - Drops a node that's no longer an end point.  The intervals
//     marked across it are taken off first and marked again after.
//*********************************************************************************

static void _isl_node_drop(tbx_isl_t *isl, tbx_sl_node_t *sn)
{
    tbx_isl_node_t *isln = (tbx_isl_node_t *)sn->ele.data;
    tbx_isl_data_t *spans, *d;
    tbx_isl_interval_t *iv;
    unsigned int i;

    //** Any interval marked on an edge into the node has to go on from it, so these are all of them
    spans = NULL;
    for (i=0; i<=sn->level; i++) {
        while (isln->edge[i] != NULL) {
            iv = isln->edge[i]->iv;
            _isl_list_add(&spans, iv);
            _isl_unmark(iv);
            _isl_list_remove(&(isln->edge[i]), iv);  //** In case its chain didn't reach here
        }
    }

    _isl_node_free(sn->level, isln);
    tbx_sl_remove(isl->sl, sn->key, NULL);

    for (d = spans; d != NULL; d = d->next) _isl_mark(isl, d->iv);
    _isl_list_free(spans);
}

//*********************************************************************************
// _isl_node_release - Called after the interval gone's entries at the node are
//     removed.  The node is dropped if it's no longer an end point, and otherwise
//     keyed on another interval's bounds if it's keyed on gone's.
//*********************************************************************************

static void _isl_node_release(tbx_isl_t *isl, tbx_sl_node_t *sn, tbx_isl_interval_t *gone)
{
    tbx_isl_node_t *isln = (tbx_isl_node_t *)sn->ele.data;

    if ((isln->point == NULL) && (isln->start == NULL) && (isln->end == NULL)) {
        _isl_node_drop(isl, sn);
        return;
    }

    //** With a dup the key is the list's own copy
    if ((isl->sl->dup == sl_passthru_dup) && ((sn->key == gone->lo) || (sn->key == gone->hi))) {
        if (isln->start != NULL) {
            sn->key = isln->start->iv->lo;
        } else if (isln->end != NULL) {
            sn->key = isln->end->iv->hi;
        } else {
            sn->key = isln->point->iv->lo;
        }
    }
}

//*********************************************************************************
// tbx_isl_key_first - Returns the 1st key, or NULL if it's empty
//*********************************************************************************

tbx_sl_key_t *tbx_isl_key_first(tbx_isl_t *isl)
{
    return(tbx_sl_first_key(isl->sl));
}

//*********************************************************************************
// tbx_isl_key_last - Returns the last key, or NULL if it's empty
//*********************************************************************************

tbx_sl_key_t *tbx_isl_key_last(tbx_isl_t *isl)
{
    return(tbx_sl_key_last(isl->sl));
}

//*********************************************************************************
// tbx_isl_new_full - Creates a new interval skip list.  With no dup the nodes are
//     keyed on the bounds the intervals are inserted with, so they have to stay
//     valid until the interval's removed.
//*********************************************************************************

tbx_isl_t *tbx_isl_new_full(int maxlevels, double p,
        tbx_sl_compare_t *compare,
        tbx_sl_key_t *(*dup)(tbx_sl_key_t *a),
        void (*key_free)(tbx_sl_key_t *a),
        void (*data_free)(tbx_sl_data_t *a))
{
    tbx_isl_t *isl;

    tbx_type_malloc(isl, tbx_isl_t, 1);

    isl->n_intervals = 0;
    isl->data_free = (data_free == NULL) ? tbx_sl_free_no_data : data_free;
    isl->sl = tbx_sl_new_full(maxlevels, p, 1, compare, dup, key_free, tbx_sl_free_no_data);

    return(isl);
}

//*********************************************************************************
// tbx_isl_new - Shortcut to create a new interval skiplist using default values
//*********************************************************************************

tbx_isl_t *tbx_isl_new(tbx_sl_compare_t *compare,
        tbx_sl_key_t *(*dup)(tbx_sl_key_t *a),
        void (*key_free)(tbx_sl_key_t *a),
        void (*data_free)(tbx_sl_data_t *a))
{
    return(tbx_isl_new_full(16, 0.25, compare, dup, key_free, data_free));
}

//*********************************************************************************
// tbx_isl_del - Destroys the interval skiplist.  The intervals' data isn't freed.
//*********************************************************************************

void tbx_isl_del(tbx_isl_t *isl)
{
    tbx_sl_node_t *sn;
    tbx_isl_node_t *isln;
    tbx_isl_data_t *d;

    for (sn = isl->sl->head->next[0]; sn != NULL; sn = sn->next[0]) {
        isln = (tbx_isl_node_t *)sn->ele.data;
        for (d = isln->point; d != NULL; d = d->next) tbx_free(d->iv);  //** Each interval is on 1 point or start list
        for (d = isln->start; d != NULL; d = d->next) tbx_free(d->iv);
        _isl_node_free(sn->level, isln);
    }

    tbx_sl_del(isl->sl);
    tbx_free(isl);

    return;
}


//*********************************************************************************
// tbx_isl_insert - Inserts the interval [lo, hi] with its data.  Returns 0, or -1
//     if lo is past hi, in which case it isn't inserted.
//*********************************************************************************

int tbx_isl_insert(tbx_isl_t *isl, tbx_sl_key_t *lo, tbx_sl_key_t *hi, tbx_sl_data_t *data)
{
    tbx_isl_interval_t *iv;
    int cmp;

    cmp = _isl_cmp(isl, lo, hi);
    if (cmp > 0) {
        log_printf(0, "ERROR: the interval's lo is past its hi so it isn't inserted\n");
        return(-1);
    }

    tbx_type_malloc(iv, tbx_isl_interval_t, 1);
    iv->data = data;
    iv->lo = lo;
    iv->hi = hi;
    iv->hi_sn = _isl_node_get(isl, hi);
    iv->lo_sn = (cmp == 0) ? iv->hi_sn : _isl_node_get(isl, lo);
    isl->n_intervals++;

    if (cmp == 0) {  //** A point just goes on its node's point list
        _isl_list_add(&(((tbx_isl_node_t *)iv->lo_sn->ele.data)->point), iv);
        return(0);
    }

    _isl_list_add(&(((tbx_isl_node_t *)iv->lo_sn->ele.data)->start), iv);
    _isl_list_add(&(((tbx_isl_node_t *)iv->hi_sn->ele.data)->end), iv);
    _isl_mark(isl, iv);

    return(0);
}


//*********************************************************************************
// tbx_isl_remove - Removes the interval [lo, hi] with the data and frees the data.
//     Returns 0, or 1 if there's no such interval, in which case nothing changes.
//*********************************************************************************

int tbx_isl_remove(tbx_isl_t *isl, tbx_sl_key_t *lo, tbx_sl_key_t *hi, tbx_sl_data_t *data)
{
    tbx_sl_node_t *ptr[SKIPLIST_MAX_LEVEL];
    tbx_isl_node_t *isln;
    tbx_isl_data_t *d;
    tbx_isl_interval_t *iv;
    int cmp;

    cmp = _isl_cmp(isl, lo, hi);
    if (cmp > 0) return(1);  //** It couldn't have been inserted

    memset(ptr, 0, sizeof(ptr));
    if (find_key(isl->sl, ptr, lo, 0) != 0) return(1);  //** No node for lo

    //** Find the interval on lo's point or start list
    isln = (tbx_isl_node_t *)ptr[0]->next[0]->ele.data;
    for (d = (cmp == 0) ? isln->point : isln->start; d != NULL; d = d->next) {
        if ((d->iv->data == data) && ((cmp == 0) || (_isl_cmp(isl, d->iv->hi_sn->key, hi) == 0))) break;
    }
    if (d == NULL) return(1);
    iv = d->iv;

    if (cmp == 0) {
        _isl_list_remove(&(isln->point), iv);
    } else {
        _isl_unmark(iv);
        _isl_list_remove(&(isln->start), iv);
        _isl_list_remove(&(((tbx_isl_node_t *)iv->hi_sn->ele.data)->end), iv);
        _isl_node_release(isl, iv->hi_sn, iv);
    }
    _isl_node_release(isl, iv->lo_sn, iv);

    isl->n_intervals--;
    tbx_free(iv);
    isl->data_free(data);

    return(0);
}

//*********************************************************************************
//  tbx_isl_iter_search - Returns an iterator for retrieving the intervals that
//      overlap [lo, hi].  If lo == NULL then the iterator starts with the 1st
//      interval.  Likewise if hi == NULL the iterator runs to the end.
//*********************************************************************************

tbx_isl_iter_t tbx_isl_iter_search(tbx_isl_t *isl, tbx_sl_key_t *lo, tbx_sl_key_t *hi)
{
    tbx_isl_iter_t it;

    it.isl = isl;
    it.ele = NULL;
    it.sn = NULL;
    it.isln = NULL;
    it.lo = lo;
    it.hi = hi;
    it.mode = 0;
    it.finished = -1;
    it.ptr_level = isl->sl->current_max;
    memset(it.ptr, 0, sizeof(it.ptr));
    find_key(isl->sl, it.ptr, lo, 1);

    log_printf(15, "it.sn=%p\n", it.ptr[0]->next[0]);
    it.sn = it.ptr[0]->next[0];

    return(it);
}

//*********************************************************************************
// tbx_isl_iter_init - Initializes an iterator for use
//*********************************************************************************

void tbx_isl_iter_init(tbx_isl_iter_t *it, tbx_isl_t *isl, tbx_sl_key_t *lo, tbx_sl_key_t *hi)
{
    *it = tbx_isl_iter_search(isl, lo, hi);
}

//*********************************************************************************
//  tbx_isl_iter_new - Creates a new iterator
//*********************************************************************************

tbx_isl_iter_t *tbx_isl_iter_new()
{
    tbx_isl_iter_t *it;

    tbx_type_malloc_clear(it, tbx_isl_iter_t, 1);

    return(it);
}

//*********************************************************************************
//  tbx_isl_iter_del - Frees the iterator
//*********************************************************************************

void tbx_isl_iter_del(tbx_isl_iter_t *it)
{
    tbx_free(it);
}

//*********************************************************************************
// _isl_iter_take - Returns the data of the iterator's current entry and moves to
//     the next one on its list
//*********************************************************************************

static tbx_sl_data_t *_isl_iter_take(tbx_isl_iter_t *it)
{
    tbx_sl_data_t *data;

    data = it->ele->iv->data;
    it->ele = it->ele->next;
    return(data);
}

//*********************************************************************************
// tbx_isl_next - Returns the next overlapping interval, or NULL at the end
//
//  Here's the scanning sequence:
//     1. The edge lists on the search path to lo, ptr[i]->edge[i] from the top
//        level down.  These are the intervals that start before lo and reach it.
//     2. For each node from lo up to but not including hi, its point and start
//        lists.  mode is 0 for the point list next, 1 for the start list and 2
//        when both are done.
//     3. The hi node's point (mode -2) and start (mode -3) lists.  mode -4 is
//        the end.
//*********************************************************************************

tbx_sl_data_t *tbx_isl_next(tbx_isl_iter_t *it)
{
    int i, cmp;
    tbx_isl_node_t *isln;
    tbx_sl_node_t *sn;

    if (it->finished == 1) return(NULL);

    if (it->ele != NULL) return(_isl_iter_take(it));  //** More on the current list

    //** The edges on the search path
    if (it->ptr_level > -1) {
        for (i=it->ptr_level; i>-1; i--) {
            if (it->ptr[i] == NULL) continue;
            isln = (tbx_isl_node_t *)(it->ptr[i]->ele.data);  //** The head's is NULL
            if ((isln != NULL) && (isln->edge[i] != NULL)) {
                it->ptr_level = i-1;
                it->ele = isln->edge[i];
                return(_isl_iter_take(it));
            }
        }

        it->ptr_level = -1;
        it->mode = 0;
    }

    //** The nodes up to hi
    if (it->mode >= 0) {
        for (sn=it->sn; sn != NULL; sn = sn->next[0]) {
            if (it->hi != NULL) {
                cmp = _isl_cmp(it->isl, sn->key, it->hi);
                if (cmp >= 0) {  //** At or past hi
                    it->sn = sn;
                    it->mode = (cmp == 0) ? -2 : -4;
                    break;
                }
            }

            isln = (tbx_isl_node_t *)(sn->ele.data);
            if ((it->mode == 0) && (isln->point != NULL)) {
                it->mode = 1;
                it->sn = sn;
                it->ele = isln->point;
                return(_isl_iter_take(it));
            }
            if ((it->mode <= 1) && (isln->start != NULL)) {
                it->mode = 2;
                it->sn = sn;
                it->ele = isln->start;
                return(_isl_iter_take(it));
            }
            it->mode = 0;
        }
        if (sn == NULL) it->mode = -4;
    }

    //** and the hi node
    if (it->mode == -2) {
        it->mode = -3;
        isln = (tbx_isl_node_t *)(it->sn->ele.data);
        if (isln->point != NULL) {
            it->ele = isln->point;
            return(_isl_iter_take(it));
        }
    }

    if (it->mode == -3) {
        it->mode = -4;
        isln = (tbx_isl_node_t *)(it->sn->ele.data);
        if (isln->start != NULL) {
            it->ele = isln->start;
            return(_isl_iter_take(it));
        }
    }

    it->finished = 1;
    return(NULL);
}


//*********************************************************************************
// tbx_isl_range_count - Returns the number of intervals overlapping the range
//*********************************************************************************

int tbx_isl_range_count(tbx_isl_t *isl, tbx_sl_key_t *lo, tbx_sl_key_t *hi)
{
    tbx_isl_iter_t it;
    int count = 0;

    it = tbx_isl_iter_search(isl, lo, hi);
    while (tbx_isl_next(&it) != NULL) {
        count++;
    }

    return(count);
}
