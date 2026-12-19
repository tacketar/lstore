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

//***********************************************************************
// Routines for managing a linear segment
//***********************************************************************

#define _log_module_index 163

#include <apr_errno.h>
#include <tbx/apr_pool_wrapper.h>
#include <apr_thread_cond.h>
#include <apr_thread_mutex.h>
#include <gop/callback.h>
#include <gop/gop.h>
#include <gop/opque.h>
#include <gop/tp.h>
#include <stdio.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <tbx/append_printf.h>
#include <tbx/assert_result.h>
#include <tbx/atomic_counter.h>
#include <tbx/iniparse.h>
#include <tbx/interval_skiplist.h>
#include <tbx/log.h>
#include <tbx/network.h>
#include <tbx/object.h>
#include <tbx/random.h>
#include <tbx/skiplist.h>
#include <tbx/stack.h>
#include <tbx/string_token.h>
#include <tbx/transfer_buffer.h>
#include <tbx/type_malloc.h>

#include "data_block.h"
#include "ex3.h"
#include "ex3/compare.h"
#include "ex3/header.h"
#include "ex3/system.h"
#include "segment/linear.h"
#include "service_manager.h"

// Forward declaration
const lio_segment_vtable_t lio_seglin_vtable;

#define SL_PLACEMENT_REBALANCE -103  //** Block status from segment_placement_check() when its RID is fine but has to lose some space
#define SL_MAX_MOVES 32  //** About how many blocks a repair moves at the same time
#define SL_MAX_FAILED_ROUNDS 25  //** A grow gives up after this many rounds in a row without making a block

typedef struct {
    lio_data_block_t *data;    //** Data block
    ex_off_t cap_offset;  //** Starting location to use data in the cap
    ex_off_t seg_offset;  //** Offset withing the segment
    ex_off_t seg_end;     //** Ending location to use
    ex_off_t len;         //** Length
} seglin_slot_t;

typedef struct {
    lio_segment_t *seg;
    data_attr_t *da;
    tbx_log_fd_t *fd;
    int mode;
    ex_off_t bufsize;
    lio_inspect_args_t *args;
    int timeout;
    int n;
} seglin_inspect_t;

typedef struct {
    lio_segment_t *seg;
    data_attr_t *da;
    ex_off_t new_size;
    int timeout;
} seglin_truncate_t;

typedef struct {
    lio_segment_t *seg;
    data_attr_t *da;
    lio_segment_rw_hints_t *rw_hints;
    ex_tbx_iovec_t  *iov;
    ex_off_t    boff;
    tbx_tbuf_t  *buffer;
    int         n_iov;
    int timeout;
} seglin_rw_t;

typedef struct {
    lio_segment_t *sseg;
    lio_segment_t *dseg;
    data_attr_t *da;
    int mode;
    int timeout;
    int trunc;
} seglin_clone_t;

typedef struct {
    ex_off_t used_size;
    ex_off_t total_size;
    ex_off_t max_block_size;
    ex_off_t excess_block_size;
    ex_off_t stripe_size;
    rs_query_t *rsq;
    gop_thread_pool_context_t *tpc;
    crypt_info_t cinfo;
    int crypt_enabled;
    int n_rid_default;
    int hard_errors;
    int write_errors;
    tbx_isl_t *isl;
    lio_resource_service_fn_t *rs;
    lio_data_service_fn_t *ds;
    tbx_stack_t *db_cleanup;
    int inprogress_count;  //** Reads, writes and clones using the blocks' caps.  Nothing can free a block until they're done
} seglin_priv_t;

//***********************************************************************
// _sl_wait_for_inprogress - Waits for the I/O using the blocks to finish.  Anything that frees or replaces a block
//    has to call it first.
//   **NOTE: Assumes the segment is locked. The lock is released while waiting.
//***********************************************************************

static void _sl_wait_for_inprogress(lio_segment_t *seg)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;

    while (s->inprogress_count > 0) {
        apr_thread_cond_wait(seg->cond, seg->lock);
    }
}

//***********************************************************************
// _sl_inprogress_done - Drops an I/O's hold on the blocks
//   **NOTE: Assumes the segment is locked
//***********************************************************************

static void _sl_inprogress_done(lio_segment_t *seg)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;

    s->inprogress_count--;
    if (s->inprogress_count == 0) apr_thread_cond_broadcast(seg->cond);
}


//***********************************************************************
// _sl_iov_empty - Returns 1 if none of the ranges have any bytes, so there's nothing to read or write
//***********************************************************************

static int _sl_iov_empty(int n_iov, ex_tbx_iovec_t *iov)
{
    int i;

    for (i=0; i<n_iov; i++) {
        if (iov[i].len != 0) return(0);
    }
    return(1);
}

//***********************************************************************
// _sl_next_gap - Finds the next part of lo to hi that no block has.  Only a damaged exnode has one inside the
//    segment's size.  Returns 1 and stores where it starts and ends, or 0 if the blocks cover all of it.
//   **NOTE: Assumes the segment is locked
//***********************************************************************

static int _sl_next_gap(seglin_priv_t *s, ex_off_t lo, ex_off_t hi, ex_off_t *gap_lo, ex_off_t *gap_hi)
{
    tbx_isl_iter_t it;
    seglin_slot_t *b;

    if (lo > hi) return(0);

    it = tbx_isl_iter_search(s->isl, (tbx_sl_key_t *)&lo, (tbx_sl_key_t *)&hi);
    while ((b = (seglin_slot_t *)tbx_isl_next(&it)) != NULL) {
        if (b->seg_offset > lo) {
            *gap_lo = lo;
            *gap_hi = b->seg_offset - 1;
            return(1);
        }
        if (b->seg_end >= hi) return(0);
        if (b->seg_end >= lo) lo = b->seg_end + 1;
    }

    *gap_lo = lo;
    *gap_hi = hi;
    return(1);
}

//***********************************************************************
// _sl_extend_block - Grows a block's allocation to new_len and writes its last byte.
//    The slot isn't changed.  Returns OP_STATE_SUCCESS if the allocation can be used with the new length.
//***********************************************************************

static int _sl_extend_block(lio_segment_t *seg, data_attr_t *da, seglin_slot_t *b, ex_off_t new_len, int timeout)
{
    tbx_tbuf_t tbuf;
    char c = 0;
    int err;

    log_printf(15, "sid=" XIDT " growing existing block seg_off=" XOT " currlen=" XOT " newlen=" XOT "\n", segment_id(seg), b->seg_offset, b->len, new_len);

    err = gop_sync_exec(ds_truncate(b->data->ds, da, ds_get_cap(b->data->ds, b->data->cap, DS_CAP_MANAGE), b->cap_offset + new_len, timeout));
    if (err != OP_STATE_SUCCESS) return(err);

    tbx_tbuf_single(&tbuf, 1, &c);
    return(gop_sync_exec(ds_write(b->data->ds, da, ds_get_cap(b->data->ds, b->data->cap, DS_CAP_WRITE), b->cap_offset + new_len - 1, &tbuf, 0, 1, timeout)));
}

//***********************************************************************
// _sl_make_blocks - Makes the allocations for the new blocks and adds them to the segment.  Each needs its offsets and
//    length set, and the segment owns them after the call.
//    A block is good once it's allocated and its last byte is written.  If any fail the good ones are kept, the
//    RIDs of the failed ones are excluded, and just the failed ones are tried again on other RIDs.  This goes on until
//    they're all good, there are no RIDs left to try, or SL_MAX_FAILED_ROUNDS rounds in a row didn't make any, which
//    means the problem isn't the RIDs.  The RIDs of the good ones are passed as fixed choices, up to n_rid_default-1 of
//    them, so a query wanting unique RIDs doesn't pick them again.  If it gives up the new allocations are removed and the segment is left unchanged.
//   **NOTE: Assumes the segment is locked
//***********************************************************************

static int _sl_make_blocks(lio_segment_t *seg, data_attr_t *da, seglin_slot_t **block, int n_blocks, int timeout)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;
    seglin_slot_t *b;
    lio_rs_request_t *req_list;
    lio_rs_hints_t *hints_list;
    data_cap_set_t **cap_list;
    rs_query_t *rsq;
    gop_op_generic_t *gop;
    gop_opque_t *q;
    tbx_tbuf_t tbuf;
    int *missing, *good;
    int i, j, k, n_missing, n_left, n_fixed, n_new, n_excluded, n_failed_rounds;
    char c = 0;

    if (n_blocks <= 0) return(OP_STATE_SUCCESS);

    tbx_tbuf_single(&tbuf, 1, &c);
    tbx_type_malloc_clear(req_list, lio_rs_request_t, n_blocks);
    tbx_type_malloc_clear(cap_list, data_cap_set_t *, n_blocks);
    tbx_type_malloc_clear(hints_list, lio_rs_hints_t, n_blocks);  //** At most 1 for each block
    tbx_type_malloc_clear(missing, int, n_blocks);
    tbx_type_malloc_clear(good, int, n_blocks);

    for (i=0; i<n_blocks; i++) missing[i] = i;

    log_printf(15, "sid=" XIDT " n_blocks=%d max_block_size=" XOT "\n", segment_id(seg), n_blocks, s->max_block_size);

    rsq = rs_query_dup(s->rs, s->rsq);  //** The failed RIDs are only excluded for this grow
    n_missing = n_blocks;
    n_failed_rounds = 0;
    while (rsq != NULL) {  //** With no query there's nowhere to put them
        //** The RIDs already used by this grow.  Failed blocks have no data here
        memset(hints_list, 0, sizeof(lio_rs_hints_t)*n_blocks);
        n_fixed = 0;
        for (i=0; (i<n_blocks) && (n_fixed < s->n_rid_default-1); i++) {
            if (block[i]->data == NULL) continue;
            for (k=0; (k<n_fixed) && (strcmp(hints_list[k].fixed_rid_key, block[i]->data->rid_key) != 0); k++) {}
            if (k == n_fixed) hints_list[n_fixed++].fixed_rid_key = block[i]->data->rid_key;
        }

        //** Make the allocations
        memset(req_list, 0, sizeof(lio_rs_request_t)*n_missing);
        n_new = s->n_rid_default - n_fixed;
        if (n_new > n_missing) n_new = n_missing;
        for (j=0; j<n_missing; j++) {
            b = block[missing[j]];
            b->data = data_block_create(s->ds);
            b->data->size = b->len;
            b->data->max_size = b->len;
            req_list[j].rid_index = n_fixed + j % n_new;
            req_list[j].size = b->len;
            cap_list[j] = b->data->cap;
            good[j] = 0;
        }
        gop = rs_data_request(s->rs, da, rsq, cap_list, req_list, n_missing, hints_list, n_fixed, n_fixed + n_new, 1, timeout);  //** 1=ignore errors with the fixed RIDs
        gop_waitall(gop);
        gop_free(gop, OP_DESTROY);

        //** Write the last byte of the ones that worked
        q = gop_opque_new();
        for (j=0; j<n_missing; j++) {
            b = block[missing[j]];
            b->data->rid_key = req_list[j].rid_key;
            if (ds_get_cap(b->data->ds, b->data->cap, DS_CAP_READ) == NULL) continue;
            gop = ds_write(b->data->ds, da, ds_get_cap(b->data->ds, b->data->cap, DS_CAP_WRITE), b->cap_offset + b->len - 1, &tbuf, 0, 1, timeout);
            gop_set_myid(gop, j);
            gop_opque_add(q, gop);
        }
        while ((gop = opque_waitany(q)) != NULL) {
            if (gop_completed_successfully(gop)) good[gop_get_myid(gop)] = 1;
            gop_free(gop, OP_DESTROY);
        }
        gop_opque_free(q, OP_DESTROY);

        //** Exclude the RIDs that failed and set up the next round with just the failed blocks
        n_left = 0;
        n_excluded = 0;
        for (j=0; j<n_missing; j++) {
            if (good[j]) continue;
            b = block[missing[j]];
            if (b->data->rid_key != NULL) {
                for (k=0; k<j; k++) {  //** See if another block already excluded it
                    if ((good[k] == 0) && (req_list[k].rid_key != NULL) && (strcmp(req_list[k].rid_key, b->data->rid_key) == 0)) break;
                }
                if (k == j) {
                    log_printf(1, "sid=" XIDT " Failed making a block. Excluding rid_key=%s\n", segment_id(seg), b->data->rid_key);
                    rs_query_add(s->rs, &rsq, RSQ_BASE_OP_KV, "rid_key", RSQ_BASE_KV_EXACT, b->data->rid_key, RSQ_BASE_KV_EXACT);
                    rs_query_add(s->rs, &rsq, RSQ_BASE_OP_NOT, NULL, 0, NULL, 0);
                    rs_query_add(s->rs, &rsq, RSQ_BASE_OP_AND, NULL, 0, NULL, 0);
                    n_excluded++;
                }
            }
        }
        for (j=0; j<n_missing; j++) {
            if (good[j]) continue;
            b = block[missing[j]];
            if (ds_get_cap(b->data->ds, b->data->cap, DS_CAP_READ) != NULL) {  //** Allocated but can't be written
                gop_sync_exec(ds_remove(b->data->ds, da, ds_get_cap(b->data->ds, b->data->cap, DS_CAP_MANAGE), timeout));
            }
            data_block_destroy(b->data);  //** This also frees the rid_key
            b->data = NULL;
            missing[n_left] = missing[j];
            n_left++;
        }
        n_failed_rounds = (n_left < n_missing) ? 0 : n_failed_rounds + 1;
        n_missing = n_left;
        if ((n_missing == 0) || (n_failed_rounds >= SL_MAX_FAILED_ROUNDS)) break;
        if (n_excluded == 0) break;  //** With nothing new to exclude the request itself failed: no RIDs left or a bad query
    }
    if (rsq != NULL) rs_query_destroy(s->rs, rsq);

    if (n_missing == 0) {  //** Add them to the segment
        for (i=0; i<n_blocks; i++) {
            b = block[i];
            tbx_atomic_inc(b->data->ref_count);
            tbx_isl_insert(s->isl, (tbx_sl_key_t *)&(b->seg_offset), (tbx_sl_key_t *)&(b->seg_end), (tbx_sl_data_t *)b);
        }
    } else {  //** Remove the ones that worked
        log_printf(1, "sid=" XIDT " ERROR: Can't make %d of %d blocks\n", segment_id(seg), n_missing, n_blocks);
        q = gop_opque_new();
        for (i=0; i<n_blocks; i++) {
            b = block[i];
            if (b->data != NULL) gop_opque_add(q, ds_remove(b->data->ds, da, ds_get_cap(b->data->ds, b->data->cap, DS_CAP_MANAGE), timeout));
        }
        if (gop_opque_task_count(q) > 0) opque_waitall(q);
        gop_opque_free(q, OP_DESTROY);
        for (i=0; i<n_blocks; i++) {
            data_block_destroy(block[i]->data);
            tbx_free(block[i]);
        }
    }

    tbx_free(good);
    tbx_free(missing);
    tbx_free(hints_list);
    tbx_free(cap_list);
    tbx_free(req_list);

    return((n_missing == 0) ? OP_STATE_SUCCESS : OP_STATE_FAILURE);
}

//***********************************************************************
// _sl_add_blocks - Adds new blocks covering lo to new_size-1
//***********************************************************************

static int _sl_add_blocks(lio_segment_t *seg, data_attr_t *da, ex_off_t lo, ex_off_t new_size, int timeout)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;
    seglin_slot_t *b, **block;
    int i, n_blocks, err;

    if (lo >= new_size) return(OP_STATE_SUCCESS);

    n_blocks = (new_size - lo + s->max_block_size - 1) / s->max_block_size;
    tbx_type_malloc_clear(block, seglin_slot_t *, n_blocks);
    for (i=0; i<n_blocks; i++) {
        tbx_type_malloc_clear(b, seglin_slot_t, 1);
        b->seg_offset = lo + i*s->max_block_size;
        b->len = s->max_block_size;
        if ((b->seg_offset + b->len) > new_size) b->len = new_size - b->seg_offset;
        b->seg_end = b->seg_offset + b->len - 1;
        block[i] = b;
    }

    err = _sl_make_blocks(seg, da, block, n_blocks, timeout);
    tbx_free(block);

    return(err);
}

//***********************************************************************
// _sl_grow - Expands a linear segment
//    The last block is grown first if it's short.  If that fails it keeps its length and the new blocks start at its end.
//    If the grow fails the segment is left unchanged.
//***********************************************************************

gop_op_status_t _sl_grow(lio_segment_t *seg, data_attr_t *da, ex_off_t new_size_arg, int timeout)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;
    seglin_slot_t *b, *bexpand;
    tbx_isl_iter_t it;
    ex_off_t lo, hi, start, dsize, bex_len, new_size;

    new_size = new_size_arg;
    if (new_size_arg < 0) {  //** Got a space reservation call
        new_size = - new_size_arg;
        if (new_size < s->total_size) return(gop_success_status);  //** Already have that much space reserved
    }

    //** Round to the nearest block
    dsize = new_size / s->stripe_size;
    dsize = dsize * s->stripe_size;
    if ((new_size % s->stripe_size) > 0) dsize += s->stripe_size;
    new_size = dsize;

    log_printf(15, "sid=" XIDT " currused=" XOT " currmax=" XOT " newmax=" XOT "\n", segment_id(seg), s->used_size, s->total_size, new_size);

    if (new_size <= s->total_size) return(gop_success_status);

    //** Find the last block and see if it needs expanding
    start = s->total_size;
    bexpand = NULL;
    bex_len = 0;
    if (s->total_size > 0) {
        lo = s->total_size-1;
        hi = s->total_size;
        it = tbx_isl_iter_search(s->isl, (tbx_sl_key_t *)&lo, (tbx_sl_key_t *)&hi);
        b = (seglin_slot_t *)tbx_isl_next(&it);
        if ((b != NULL) && (b->len < s->max_block_size)) {
            bex_len = new_size - b->seg_offset;
            if (bex_len > s->max_block_size) bex_len = s->max_block_size;
            if (_sl_extend_block(seg, da, b, bex_len, timeout) == OP_STATE_SUCCESS) {
                bexpand = b;
                start = b->seg_offset + bex_len;
            } else {
                log_printf(1, "sid=" XIDT " Can't grow the last block. Adding a new one at " XOT "\n", segment_id(seg), start);
            }
        }
    }

    //** Add the new blocks
    if (_sl_add_blocks(seg, da, start, new_size, timeout) != OP_STATE_SUCCESS) {
        log_printf(1, "sid=" XIDT " ERROR: grow failed. currmax=" XOT " newmax=" XOT "\n", segment_id(seg), s->total_size, new_size);
        return(gop_failure_status);
    }

    if (bexpand != NULL) { //** Update the expanded block
        tbx_isl_remove(s->isl, (tbx_sl_key_t *)&(bexpand->seg_offset), (tbx_sl_key_t *)&(bexpand->seg_end), (tbx_sl_data_t *)bexpand);
        bexpand->len = bex_len;
        bexpand->seg_end = bexpand->seg_offset + bex_len - 1;
        bexpand->data->size = bexpand->cap_offset + bex_len;
        bexpand->data->max_size = bexpand->cap_offset + bex_len;
        tbx_isl_insert(s->isl, (tbx_sl_key_t *)&(bexpand->seg_offset), (tbx_sl_key_t *)&(bexpand->seg_end), (tbx_sl_data_t *)bexpand);
    }

    s->total_size = new_size;
    log_printf(15, "sid=" XIDT " END used=" XOT " max=" XOT "\n", segment_id(seg), s->used_size, s->total_size);

    return(gop_success_status);
}

//***********************************************************************
// _sl_shrink - Shrinks a linear segment.  Emptying it always works, since nothing uses an allocation
//    that couldn't be removed.  It's left to expire.
//   **NOTE: Assumes the segment is locked and no I/O is using the blocks
//***********************************************************************

gop_op_status_t _sl_shrink(lio_segment_t *seg, data_attr_t *da, ex_off_t new_size, int timeout)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;
    gop_op_generic_t *gop;
    tbx_isl_iter_t it;
    seglin_slot_t *b;
    gop_opque_t *q = NULL;
    ex_off_t lo, hi, dsize, new_used;
    tbx_stack_t *stack;
    seglin_slot_t *start_b;
    gop_op_status_t status;
    int i, err1;

    stack = tbx_stack_new();

    //** Round the size to the nearest stripe size
    new_used = new_size;
    dsize = new_size / s->stripe_size;
    dsize = dsize * s->stripe_size;
    if ((new_size % s->stripe_size) > 0) dsize += s->stripe_size;
    new_size = dsize;

    lo = new_size-1;
    hi = s->total_size-1;
    log_printf(15, "_sl_shrink: sid=" XIDT " total_size=" XOT " new_size=" XOT " new_used=" XOT "\n", segment_id(seg), hi+1, lo+1, new_used);

    it = tbx_isl_iter_search(s->isl, (tbx_sl_key_t *)&lo, (tbx_sl_key_t *)&hi);
    b = (seglin_slot_t *)tbx_isl_next(&it);

    if (b == NULL) {  //** No block covers the part being dropped (damaged exnode), so just change the size
        log_printf(0, "WARN: sid=" XIDT " No block found past the new size! total_size=" XOT " new_size=" XOT "\n", segment_id(seg), s->total_size, new_size);
        start_b = NULL;
        err1 = OP_STATE_SUCCESS;
        goto resize;
    }

    //** The 1st block maybe a partial removal
    dsize = new_size - b->seg_offset;
    if (dsize <= 0) {  //** Full removal
        log_printf(15, "_sl_shrink: sid=" XIDT " removing bid=" XIDT " seg_off=" XOT "\n", segment_id(seg), data_block_id(b->data), b->seg_offset);
        gop = ds_remove(b->data->ds, da, ds_get_cap(b->data->ds, b->data->cap, DS_CAP_MANAGE), timeout);
        tbx_stack_push(stack, (void *)b);
        start_b = NULL;
    } else {
        log_printf(15, "_sl_shrink: sid=" XIDT " shrinking bid=" XIDT " seg_off=" XOT " to=" XOT "\n", segment_id(seg), data_block_id(b->data), b->seg_offset, dsize);
        gop = ds_truncate(b->data->ds, da, ds_get_cap(b->data->ds, b->data->cap, DS_CAP_MANAGE), b->cap_offset + dsize, timeout);
        start_b = b;
    }

    //** Set up for the rest of the blocks
    b = (seglin_slot_t *)tbx_isl_next(&it);
    if (b != NULL) {
        q = gop_opque_new();
        gop_opque_add(q, gop);
    }
    while (b != NULL) {
        log_printf(15, "_sl_shrink: sid=" XIDT " removing bid=" XIDT " seg_off=" XOT "\n", segment_id(seg), data_block_id(b->data), b->seg_offset);
        tbx_stack_push(stack, (void *)b);
        gop = ds_remove(b->data->ds, da, ds_get_cap(b->data->ds, b->data->cap, DS_CAP_MANAGE), timeout);
        gop_opque_add(q, gop);

        b = (seglin_slot_t *)tbx_isl_next(&it);
    }

    //** Do the removal
    if (q != NULL) gop = opque_get_gop(q);
    err1 = gop_waitall(gop);
    gop_free(gop, OP_DESTROY);

    //** And now clean up
    while ((b = (seglin_slot_t *)tbx_stack_pop(stack)) != NULL) {
        i = tbx_isl_remove(s->isl, &(b->seg_offset), &(b->seg_end), b);
        log_printf(15, "_sl_shrink: sid=" XIDT " removing from interval bid=" XIDT " seg_off=" XOT " remove_isl=%d\n", segment_id(seg), data_block_id(b->data), b->seg_offset, i);
        tbx_atomic_dec(b->data->ref_count);
        data_block_destroy(b->data);
        tbx_free(b);
    }

resize:
    tbx_stack_free(stack, 0);

    //** If needed tweak the initial block
    if (start_b != NULL) {
        b = start_b;
        tbx_isl_remove(s->isl, &(b->seg_offset), &(b->seg_end), b);
        b->seg_end = b->seg_offset + dsize - 1;
        b->len = dsize;
        b->data->size = b->cap_offset + dsize;
        b->data->max_size = b->cap_offset + dsize;
        tbx_isl_insert(s->isl, (tbx_sl_key_t *)&(b->seg_offset), (tbx_sl_key_t *)&(b->seg_end), (tbx_sl_data_t *)b);
    }

    //** Update the size
    s->total_size = new_size;
    s->used_size = new_used;

    //** If needed clear any errors and get new keys
    if (s->used_size == 0) {
        s->hard_errors = 0;
        s->write_errors = 0;
        if (s->crypt_enabled > 0) crypt_regenkeys(&(s->cinfo));  //** Regen the keys if needed
    }

    if ((err1 != OP_STATE_SUCCESS) && (new_size == 0)) {
        log_printf(1, "sid=" XIDT " Emptied, but some of its allocations couldn't be removed\n", segment_id(seg));
        err1 = OP_STATE_SUCCESS;
    }

    status = (err1 == OP_STATE_SUCCESS) ? gop_success_status : gop_failure_status;
    return(status);
}

//***********************************************************************
// _sl_truncate - Performs the truncate and sets the used size.  A negative size just reserves space.
//    If a grow fails the used size stays the same.
//***********************************************************************

gop_op_status_t _sl_truncate(lio_segment_t *seg, data_attr_t *da, ex_off_t new_size, int timeout)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;
    gop_op_status_t err = gop_success_status;

    if (new_size < 0) {  //** Reserve space
        return(_sl_grow(seg, da, new_size, timeout));
    }

    //** A shrink frees blocks.  The size can change while waiting so it's checked again after
    if (s->total_size > new_size) _sl_wait_for_inprogress(seg);

    if (s->total_size > new_size) {
        err = _sl_shrink(seg, da, new_size, timeout);
    } else if (s->total_size < new_size) {
        err = _sl_grow(seg, da, new_size, timeout);
        if (err.op_status == OP_STATE_SUCCESS) s->used_size = new_size;
    } else {  //** It already has that much space
        s->used_size = new_size;
    }

    return(err);
}

//***********************************************************************
//  seglin_truncate_func - Does the actual segment truncat operations
//***********************************************************************

gop_op_status_t seglin_truncate_func(void *arg, int id)
{
    seglin_truncate_t *st = (seglin_truncate_t *)arg;
    gop_op_status_t err;

    segment_lock(st->seg);
    err = _sl_truncate(st->seg, st->da, st->new_size, st->timeout);
    segment_unlock(st->seg);

    return(err);
}

//***********************************************************************
// segment_linear_truncate - Expands or contracts a linear segment
//***********************************************************************

gop_op_generic_t *seglin_truncate(lio_segment_t *seg, data_attr_t *da, ex_off_t new_size, int timeout)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;

    seglin_truncate_t *st;

    tbx_type_malloc_clear(st, seglin_truncate_t, 1);

    st->seg = seg;
    st->new_size = new_size;
    st->timeout = timeout;
    st->da = da;

    return(gop_tp_op_new(s->tpc, NULL, seglin_truncate_func, (void *)st, tbx_free, 1));
}

//***********************************************************************
// Encryption state for a linear read or write: one entry per block op, freed when the read or write is done
//***********************************************************************

typedef struct {
    int n;
    tbx_tbuf_t *tbuffer;
    crypt_rw_t *crwb;
    ex_tbx_iovec_t *ex_iov;
    ex_off_t *lun_offset;
    ex_off_t *chunk_off;
    char *cbuffer;
} seglin_crypt_ops_t;

//***********************************************************************
// _seglin_crypt_ops_new - Makes room for the encryption state of each op a read or write of the ranges makes, one for
//     each block a range touches.  Call it with the segment locked so a grow can't add ops after they're counted.
//***********************************************************************

static void _seglin_crypt_ops_new(seglin_priv_t *s, int n_iov, ex_tbx_iovec_t *iov, seglin_crypt_ops_t *co)
{
    tbx_isl_iter_t it;
    ex_off_t lo, hi;
    int i;

    memset(co, 0, sizeof(seglin_crypt_ops_t));
    for (i=0; i<n_iov; i++) {
        lo = iov[i].offset;
        hi = lo + iov[i].len - 1;
        it = tbx_isl_iter_search(s->isl, (tbx_sl_key_t *)&lo, (tbx_sl_key_t *)&hi);
        while (tbx_isl_next(&it) != NULL) co->n++;
    }
    if (co->n == 0) return;

    tbx_type_malloc_clear(co->tbuffer, tbx_tbuf_t, co->n);
    tbx_type_malloc_clear(co->crwb, crypt_rw_t, co->n);
    tbx_type_malloc_clear(co->ex_iov, ex_tbx_iovec_t, co->n);
    tbx_type_malloc_clear(co->lun_offset, ex_off_t, co->n);
    tbx_type_malloc_clear(co->chunk_off, ex_off_t, co->n);
    tbx_type_malloc(co->cbuffer, char, s->stripe_size*co->n);
}

//***********************************************************************
// _seglin_crypt_ops_free - Frees what _seglin_crypt_ops_new() made
//***********************************************************************

static void _seglin_crypt_ops_free(seglin_crypt_ops_t *co)
{
    if (co->n == 0) return;
    tbx_free(co->tbuffer);
    tbx_free(co->crwb);
    tbx_free(co->ex_iov);
    tbx_free(co->lun_offset);
    tbx_free(co->chunk_off);
    tbx_free(co->cbuffer);
    co->n = 0;
}

//***********************************************************************
// seglin_read_func - Reads from a linear segment.  The part of a range past the segment's size is left alone, and it
//    only fails if every range is past it.  If no block has part of a range inside the segment it fails without reading.
//    An empty range is skipped, and if they're all empty there's nothing to do and it works.
//***********************************************************************

gop_op_status_t seglin_read_func(void *arg, int id)
{
    seglin_rw_t *sr = (seglin_rw_t *)arg;
    seglin_priv_t *s = (seglin_priv_t *)sr->seg->priv;
    seglin_crypt_ops_t co;
    tbx_tbuf_t *tbuffer;
    crypt_rw_t *crwb;
    ex_tbx_iovec_t *ex_iov;
    ex_off_t *lun_offset, *chunk_off;
    gop_op_generic_t *gop;
    gop_opque_t *q;
    seglin_slot_t *b;
    tbx_isl_iter_t it;
    ex_off_t lo, hi, start, end, blen, bpos, loff, rpos, gap_lo, gap_hi;
    gop_op_status_t err;
    char *cbuffer;
    int i, j, nops, nops_before, flush_err;

    if (_sl_iov_empty(sr->n_iov, sr->iov)) return(gop_success_status);

    segment_lock(sr->seg);

    for (i=0; i<sr->n_iov; i++) {
        lo = sr->iov[i].offset;
        hi = lo + sr->iov[i].len - 1;
        if (hi >= s->total_size) hi = s->total_size - 1;
        if (_sl_next_gap(s, lo, hi, &gap_lo, &gap_hi)) {
            log_printf(0, "ERROR: sid=" XIDT " no block has " XOT " to " XOT " so the read fails. total_size=" XOT "\n", segment_id(sr->seg), gap_lo, gap_hi, s->total_size);
            s->hard_errors++;
            segment_unlock(sr->seg);
            return(gop_failure_status);
        }
    }

    memset(&co, 0, sizeof(co));
    if (s->crypt_enabled) _seglin_crypt_ops_new(s, sr->n_iov, sr->iov, &co);
    tbuffer = co.tbuffer; crwb = co.crwb; ex_iov = co.ex_iov; lun_offset = co.lun_offset; chunk_off = co.chunk_off; cbuffer = co.cbuffer;

    q = gop_opque_new();  //** Every op goes in the queue.  A range can touch any number of blocks
    nops = 0;
    rpos = sr->boff;  //** Where the current range starts in the buffer

    j = 0;
    for (i=0; i<sr->n_iov; i++) {
        if (sr->iov[i].len == 0) continue;
        lo = sr->iov[i].offset;
        hi = lo + sr->iov[i].len - 1;
        it = tbx_isl_iter_search(s->isl, (tbx_sl_key_t *)&lo, (tbx_sl_key_t *)&hi);
        b = (seglin_slot_t *)tbx_isl_next(&it);
        nops_before = nops;

        log_printf(15, "seglin_read_op: START sid=" XIDT " lo=" XOT " hi=" XOT " b=%p used_size=" XOT " total_size=" XOT "\n", segment_id(sr->seg), lo, hi, b, s->used_size, s->total_size);

        while (b != NULL) {
            start = (lo <= b->seg_offset) ? 0 : (lo - b->seg_offset);
            end = (hi >= b->seg_end) ? b->len-1 : (hi - b->seg_offset);
            blen = end - start + 1;
            loff = start + b->seg_offset;
            start = start + b->cap_offset;
            bpos = rpos + loff - lo;  //** Where this block's piece of the range goes in the buffer

            log_printf(15, "seglin_read: sid=" XIDT " bid=" XIDT " soff=" XOT " bpos=" XOT " blen=" XOT "\n", segment_id(sr->seg),
                       data_block_id(b->data), start, bpos, blen);
            tbx_log_flush();

            if (s->crypt_enabled) {
                memset(&(crwb[j]), 0, sizeof(crypt_rw_t));
                crwb[j].info = &(s->cinfo);
                crwb[j].prev_bufoff = -1;  //** Reset the state
                crwb[j].n_ex = 1;
                crwb[j].lun_offset = lun_offset + j;
                crwb[j].chunk_off = chunk_off + j;
                crwb[j].buf_off = bpos;  //** The op's range starts there in the buffer
                crwb[j].crypt_flush = 0;
                lun_offset[j] = loff - (loff % s->cinfo.chunk_size);  //** Where the chunk holding the 1st byte starts
                chunk_off[j] = loff % s->cinfo.chunk_size;
                crwb[j].ex_iov = ex_iov + j;
                ex_iov[j].offset = start; ex_iov[j].len = blen;
                crwb[j].crypt_buffer = cbuffer + j*s->stripe_size;
                memcpy(&(crwb[j].tbuf_crypt), sr->buffer, sizeof(tbx_tbuf_t));
                tbx_tbuf_fn(&(tbuffer[j]), bpos + blen, &(crwb[j]), crypt_read_op_next_block);  //** The range is at bpos in it, the same as in sr->buffer
                gop = ds_read(b->data->ds, sr->da, ds_get_cap(b->data->ds, b->data->cap, DS_CAP_READ), start, &(tbuffer[j]), bpos, blen, sr->timeout);
                j++;
            } else {
                gop = ds_read(b->data->ds, sr->da, ds_get_cap(b->data->ds, b->data->cap, DS_CAP_READ), start, sr->buffer, bpos, blen, sr->timeout);
            }

            gop_opque_add(q, gop);
            nops++;

            b = (seglin_slot_t *)tbx_isl_next(&it);
        }

        if (nops == nops_before) {  //** No block has this range
            log_printf(0, " seg=" XIDT " read beyond EOF  curr_used_size=" XOT " curr_total_size=" XOT " requested lo=" XOT " hi=" XOT "\n",
                       segment_id(sr->seg), s->used_size, s->total_size, lo, hi);
        }
        rpos += sr->iov[i].len;  //** The next range follows all of this one, even any part past the last block
    }
    s->inprogress_count++;  //** The ops use the blocks' caps and the encryption keys
    segment_unlock(sr->seg);

    if (nops == 0) {
        log_printf(0, "ERROR Nothing to do so return an error\n");
        gop_opque_free(q, OP_DESTROY);
        gop = gop_dummy(gop_failure_status);
    } else {
        gop = opque_get_gop(q);
    }

    gop_waitall(gop);

    //** cycle through and flush te buffers.  It fails if the last piece of a block's data didn't fit in the buffer
    flush_err = 0;
    if (s->crypt_enabled) {
        for (i=0; i<j; i++) {
            crwb[i].crypt_flush = 1;
            if (crypt_read_op_next_block(&(tbuffer[i]), 0, NULL) != TBUFFER_OK) flush_err = 1;
        }
    }

    if ((flush_err == 0) && (gop_completed_successfully(gop))) {
        err = gop_success_status;
    } else {
        err = gop_failure_status;
    }

    segment_lock(sr->seg);
    if ((err.op_status != OP_STATE_SUCCESS) && (nops > 0)) s->hard_errors++;  //** Reading past the end doesn't mean the data is bad
    _sl_inprogress_done(sr->seg);
    segment_unlock(sr->seg);

    _seglin_crypt_ops_free(&co);

    gop_free(gop, OP_DESTROY);

    return(err);
}

//***********************************************************************
// seglin_read - Read from a linear segment
//***********************************************************************

gop_op_generic_t *seglin_read(lio_segment_t *seg, data_attr_t *da, lio_segment_rw_hints_t *rw_hints, int n_iov, ex_tbx_iovec_t *iov, tbx_tbuf_t *buffer, ex_off_t boff, int timeout)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;
    seglin_rw_t *sw;
    gop_op_generic_t *gop;
    int i;
    ex_off_t len;

    tbx_type_malloc(sw, seglin_rw_t, 1);
    sw->seg = seg;
    sw->da = da;
    sw->rw_hints = rw_hints;
    sw->n_iov = n_iov;
    sw->iov = iov;
    sw->boff = boff;
    sw->buffer = buffer;
    sw->timeout = timeout;

    len = iov[0].len;
    for (i=1; i<n_iov; i++) len += iov[i].len;

    gop = gop_tp_op_new(s->tpc, NULL, seglin_read_func, (void *)sw, tbx_free, 1);
    tbx_monitor_obj_label_irate(gop_mo(gop), len, "SEGLIN_READ: n_iov=%d off=" XOT " len=" XOT, n_iov, iov[0].offset, len);
    tbx_monitor_obj_reference(gop_mo(gop), &(seg->header.mo));

    return(gop);
}

//***********************************************************************
// seglin_write_op - Writes to a linear segment.  It fails without writing anything if the blocks don't cover every range.
//***********************************************************************

int seglin_write_op(lio_segment_t *seg, data_attr_t *da, lio_segment_rw_hints_t *rw_hints, int n_iov, ex_tbx_iovec_t *iov, tbx_tbuf_t *buffer, ex_off_t boff, int timeout)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;
    seglin_crypt_ops_t co;
    gop_op_generic_t *gop;
    gop_opque_t *q;
    seglin_slot_t *b;
    tbx_tbuf_t *tbuffer;
    crypt_rw_t *crwb;
    ex_tbx_iovec_t *ex_iov;
    ex_off_t *lun_offset, *chunk_off;
    tbx_isl_iter_t it;
    ex_off_t lo, hi, start, end, blen, bpos, loff, rpos, gap_lo, gap_hi;
    char *cbuffer;
    int i, j, err, nops;

    segment_lock(seg);

    for (i=0; i<n_iov; i++) {
        if (_sl_next_gap(s, iov[i].offset, iov[i].offset + iov[i].len - 1, &gap_lo, &gap_hi)) {
            log_printf(0, "ERROR: sid=" XIDT " no block has " XOT " to " XOT " so the write fails. total_size=" XOT "\n", segment_id(seg), gap_lo, gap_hi, s->total_size);
            s->write_errors++;
            segment_unlock(seg);
            return(OP_STATE_FAILURE);
        }
    }

    memset(&co, 0, sizeof(co));
    if (s->crypt_enabled) _seglin_crypt_ops_new(s, n_iov, iov, &co);
    tbuffer = co.tbuffer; crwb = co.crwb; ex_iov = co.ex_iov; lun_offset = co.lun_offset; chunk_off = co.chunk_off; cbuffer = co.cbuffer;

    q = gop_opque_new();  //** Every op goes in the queue.  A range can touch any number of blocks
    nops = 0;
    rpos = boff;  //** Where the current range starts in the buffer

    j = 0;
    for (i=0; i<n_iov; i++) {
        if (iov[i].len == 0) continue;
        lo = iov[i].offset;
        hi = lo + iov[i].len - 1;
        it = tbx_isl_iter_search(s->isl, (tbx_sl_key_t *)&lo, (tbx_sl_key_t *)&hi);

        b = (seglin_slot_t *)tbx_isl_next(&it);
        log_printf(15, "seglin_write_op: START sid=" XIDT " i=%d n_iov=%d lo=" XOT " hi=" XOT " b=%p\n", segment_id(seg), i, n_iov, lo, hi, b);

        while (b != NULL) {
            start = (lo <= b->seg_offset) ? 0 : (lo - b->seg_offset);
            end = (hi >= b->seg_end) ? b->len-1 : (hi - b->seg_offset);
            blen = end - start + 1;
            loff = start + b->seg_offset;
            start = start + b->cap_offset;
            bpos = rpos + loff - lo;  //** Where this block's piece of the range goes in the buffer

            log_printf(15, "seglin_write_op: sid=" XIDT " bid=" XIDT " soff=" XOT " bpos=" XOT " blen=" XOT " seg_off=" XOT " seg_len=" XOT " seg_end=" XOT "\n", segment_id(seg),
                       data_block_id(b->data), start, bpos, blen, b->seg_offset, b->len, b->seg_end);
            tbx_log_flush();

            if (s->crypt_enabled) {
                memset(&(crwb[j]), 0, sizeof(crypt_rw_t));
                crwb[j].info = &(s->cinfo);
                crwb[j].prev_bufoff = -1;  //** Reset the state
                crwb[j].n_ex = 1;
                crwb[j].lun_offset = lun_offset + j;
                crwb[j].chunk_off = chunk_off + j;
                crwb[j].buf_off = bpos;  //** The op's range starts there in the buffer
                lun_offset[j] = loff - (loff % s->cinfo.chunk_size);  //** Where the chunk holding the 1st byte starts
                chunk_off[j] = loff % s->cinfo.chunk_size;
                crwb[j].ex_iov = ex_iov + j;
                ex_iov[j].offset = start; ex_iov[j].len = blen;
                crwb[j].crypt_buffer = cbuffer + j*s->stripe_size;
                memset(&(tbuffer[j]), 0, sizeof(tbx_tbuf_t));
                memcpy(&(crwb[j].tbuf_crypt), buffer, sizeof(tbx_tbuf_t));
                tbx_tbuf_fn(&(tbuffer[j]), bpos + blen, &(crwb[j]), crypt_write_op_next_block);  //** The range is at bpos in it, the same as in buffer
                gop = ds_write(b->data->ds, da, ds_get_cap(b->data->ds, b->data->cap, DS_CAP_WRITE), start, &(tbuffer[j]), bpos, blen, timeout);
                j++;
            } else {
                gop = ds_write(b->data->ds, da, ds_get_cap(b->data->ds, b->data->cap, DS_CAP_WRITE), start, buffer, bpos, blen, timeout);
            }

            gop_opque_add(q, gop);
            nops++;

            b = (seglin_slot_t *)tbx_isl_next(&it);
        }
        rpos += iov[i].len;  //** The next range follows all of this one, even any part past the last block
        log_printf(15, "seglin_write_op: END sid=" XIDT " i=%d\n", segment_id(seg), i);

    }
    segment_unlock(seg);

    if (nops == 0) {
        log_printf(0, "ERROR Nothing to do\n");
        err = OP_STATE_FAILURE;
    } else {
        err = opque_waitall(q);
    }
    gop_opque_free(q, OP_DESTROY);

    if (err != OP_STATE_SUCCESS) {
        segment_lock(seg);
        s->write_errors++;
        segment_unlock(seg);
    }

    _seglin_crypt_ops_free(&co);

    return(err);
}


//***********************************************************************
//  seglin_write_func - Expands and writes to the segment.  If the segment can't be grown to hold the
//     whole write, nothing is written and it fails.  Only a write that works extends the used size.
//     Empty ranges are ignored, so they never grow it, and a write with nothing else works.
//***********************************************************************

gop_op_status_t seglin_write_func(void *arg, int id)
{
    seglin_rw_t *sw = (seglin_rw_t *)arg;
    seglin_priv_t *s = (seglin_priv_t *)sw->seg->priv;
    int i, err;
    gop_op_status_t status;
    ex_off_t new_size;
    ex_off_t pos, maxpos;

    if (_sl_iov_empty(sw->n_iov, sw->iov)) return(gop_success_status);

    //** Grow the segment 1st
    log_printf(15, "seglin_write_func: sid=" XIDT " n_iov=%d off[0]=" XOT " len[0]=" XOT " max_size=" XOT " used_size=" XOT "\n",
               segment_id(sw->seg), sw->n_iov, sw->iov[0].offset, sw->iov[0].len, s->total_size, s->used_size);

    //** Find the max extent;
    maxpos = 0;
    for (i=0; i<sw->n_iov; i++) {
        if (sw->iov[i].len == 0) continue;
        pos = sw->iov[i].offset + sw->iov[i].len - 1;
        if (pos > maxpos) maxpos = pos;
    }

    segment_lock(sw->seg);
    s->inprogress_count++;  //** Keeps the blocks, and the space just added, until the write is done
    if (maxpos >= s->total_size) { //** Need to grow it first
        new_size = maxpos + s->excess_block_size;
        if (new_size <= maxpos) new_size = maxpos + 1;  //** Has to hold the last byte even with no excess
        log_printf(15, " seg=" XIDT " GROWING  curr_used_size=" XOT " curr_total_size=" XOT " new_size=" XOT " requested maxpos=" XOT "\n",
                   segment_id(sw->seg), s->used_size, s->total_size, new_size, maxpos);
        status = _sl_grow(sw->seg, sw->da, new_size, sw->timeout);

        //** If the write doesn't fit, nothing is written and the used size stays the same.
        if (status.op_status != OP_STATE_SUCCESS) {
            log_printf(0, "ERROR seg=" XIDT " the grow failed so the write fails. curr_total_size=" XOT " new_size=" XOT " requested maxpos=" XOT "\n",
                       segment_id(sw->seg), s->total_size, new_size, maxpos);
            _sl_inprogress_done(sw->seg);
            segment_unlock(sw->seg);
            return(gop_failure_status);
        }
    }
    segment_unlock(sw->seg);

    //** Now do the actual write
    log_printf(15, "seglin_write_func: Before exec\n");
    err =  seglin_write_op(sw->seg, sw->da, sw->rw_hints, sw->n_iov, sw->iov, sw->buffer, sw->boff, sw->timeout);
    log_printf(15, "seglin_write_func: After exec err=%d\n", err);

    segment_lock(sw->seg);
    log_printf(15, "seglin_write_func: oldused=" XOT " maxpos=" XOT "\n", s->used_size, maxpos);

    //** Only a write that worked extends the used size.  Otherwise the segment would look bigger than what was written
    maxpos++;
    if ((err == OP_STATE_SUCCESS) && (maxpos > s->used_size)) s->used_size = maxpos;

    if (err == OP_STATE_SUCCESS) {
        status = gop_success_status;
    } else {
        status = gop_failure_status;  //** seglin_write_op() already counted the error
    }

    _sl_inprogress_done(sw->seg);

    segment_unlock(sw->seg);

    return(status);
}

//***********************************************************************
// seglin_write - Performs a segment write operation
//***********************************************************************

gop_op_generic_t *seglin_write(lio_segment_t *seg, data_attr_t *da, lio_segment_rw_hints_t *rw_hints, int n_iov, ex_tbx_iovec_t *iov, tbx_tbuf_t *buffer, ex_off_t boff, int timeout)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;
    seglin_rw_t *sw;
    gop_op_generic_t *gop;
    ex_off_t len;
    int i;

    tbx_type_malloc(sw, seglin_rw_t, 1);
    sw->seg = seg;
    sw->da = da;
    sw->rw_hints = rw_hints;
    sw->n_iov = n_iov;
    sw->iov = iov;
    sw->boff = boff;
    sw->buffer = buffer;
    sw->timeout = timeout;

    len = iov[0].len;
    for (i=1; i<n_iov; i++) len += iov[i].len;

    gop = gop_tp_op_new(s->tpc, NULL, seglin_write_func, (void *)sw, tbx_free, 1);
    tbx_monitor_obj_label_irate(gop_mo(gop), len, "SEGLIN_WRITE: n_iov=%d off=" XOT " len=" XOT, n_iov, iov[0].offset, len);
    tbx_monitor_obj_reference(gop_mo(gop), &(seg->header.mo));

    return(gop);
}

//***********************************************************************
// seglin_remove - DECrements the ref counts for the segment which could
//     result in the data being removed.
//***********************************************************************

gop_op_generic_t *seglin_remove(lio_segment_t *seg, data_attr_t *da, int timeout)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;
    gop_op_generic_t *gop;
    gop_opque_t *q = NULL;
    seglin_slot_t *b;
    tbx_isl_iter_t it;
    int i, n;

    segment_lock(seg);
    n = tbx_isl_count(s->isl);
    if (n == 0) {   //** See if we kick out early
        segment_unlock(seg);
        return(gop_dummy(gop_success_status));
    } else if (n>1) {
        q = gop_opque_new();
    }

    it = tbx_isl_iter_search(s->isl, (tbx_sl_key_t *)NULL, (tbx_sl_key_t *)NULL);
    gop = NULL;
    for (i=0; i<n; i++) {
        b = (seglin_slot_t *)tbx_isl_next(&it);
        gop = ds_remove(b->data->ds, da, ds_get_cap(b->data->ds, b->data->cap, DS_CAP_MANAGE), timeout);
        if (n>1) gop_opque_add(q, gop);
    }
    segment_unlock(seg);

    if (n > 1) gop = opque_get_gop(q);
    return(gop);
}

//***********************************************************************
// sli_block_check - Sanity checks the linear blocks
//***********************************************************************

int sli_block_check(seglin_inspect_t *op, int *block_status, seglin_slot_t **b_list)
{
    gop_op_generic_t *gop;
    gop_opque_t *q;
    data_probe_t *probe[op->n];
    seglin_slot_t *b;
    gop_op_status_t status;
    ex_off_t psize, seg_size;
    int i, err;

    //** Generate the tasks
    q = gop_opque_new();
    for (i=0; i<op->n; i++) {
        probe[i] = ds_probe_create(b_list[i]->data->ds);
        gop = ds_probe(b_list[i]->data->ds, op->da, ds_get_cap(b_list[i]->data->ds, b_list[i]->data->cap, DS_CAP_MANAGE), probe[i], op->timeout);
        gop_set_id(gop, i);
        gop_opque_add(q, gop);
    }

    //** Process the results
    err = 0;
    while ((gop = opque_waitany(q)) != NULL) {
        i = gop_get_id(gop);
        b = b_list[i];
        status = gop_get_status(gop);
        if (status.op_status == OP_STATE_SUCCESS) {
            //** Verify the max_size >= cap_offset+len
            ds_get_probe(b->data->ds, probe[i], DS_PROBE_MAX_SIZE, &psize, sizeof(psize));
            seg_size = b->cap_offset + b->len;
            if (psize < seg_size) {
                log_printf(10, "seg=" XIDT " allocation too small! i=%d\n", segment_id(op->seg), i);
                block_status[i] = 2;
                err++;
            }
        } else {
            log_printf(10, "seg=" XIDT " probe failed! i=%d\n", segment_id(op->seg), i);
            block_status[i] = 1;
            err++;
        }

        ds_probe_destroy(b_list[i]->data->ds, probe[i]);
        gop_free(gop, OP_DESTROY);
    }

    gop_opque_free(q, OP_DESTROY);

    return(err);
}

//***********************************************************************
// sli_read_data - Reads all the data.  Can't actually check it but can verify it's readable.
//***********************************************************************

int sli_read_data(seglin_inspect_t *op, int *block_status, seglin_slot_t **b_list)
{
    char *buffer;
    seglin_slot_t *b;
    tbx_tbuf_t tbuf;
    int i, j;
    ex_off_t off, bend, len, start, good, bad;

    if (op->bufsize <= 0) {  //** Can't read anything with it
        log_printf(0, "ERROR: Invalid buffer size! sid=" XIDT " bufsize=" XOT "\n", segment_id(op->seg), op->bufsize);
        info_printf(op->fd, 1, XIDT ": ERROR: Invalid buffer size: " XOT "\n", segment_id(op->seg), op->bufsize);
        return(1);
    }

    tbx_type_malloc(buffer, char, op->bufsize);
    tbx_tbuf_single(&tbuf, op->bufsize, buffer);

    good = bad = 0;
    for (i=0; i<op->n; i++) {
        b = b_list[i];
        for (off = b->seg_offset; off <= b->seg_end; off += op->bufsize) {
            bend = off + op->bufsize;
            len = (bend > b->seg_end) ? b->seg_end - off + 1: op->bufsize;
            start = b->cap_offset + off - b->seg_offset;
            j = gop_sync_exec(ds_read(b->data->ds, op->da, ds_get_cap(b->data->ds, b->data->cap, DS_CAP_READ), start, &tbuf, 0, len, op->timeout));
            if (j == OP_STATE_SUCCESS) {
                good += len;
            } else {
                bad += len;
            }

            info_printf(op->fd, 1, XIDT ": dev=%d range=(" XOT ", " XOT ") read_bytes=" XOT " error_bytes=" XOT "\n",
                segment_id(op->seg), i, off, off+len-1, good, bad);
        }
    }

    tbx_free(buffer);
    return(((bad == 0) ? 0 : 1));
}

//***********************************************************************
// sli_placement_check - Checks each block's RID against the query and sets bad[] for the ones it doesn't allow.  They're
//    checked 1 at a time since a grow reuses RIDs, so a query wanting unique RIDs doesn't apply to the blocks as a group.
//    Returns the number of bad blocks.
//***********************************************************************

int sli_placement_check(seglin_inspect_t *op, segment_block_inspect_t *block, int *block_status, int *bad)
{
    seglin_priv_t *s = (seglin_priv_t *)op->seg->priv;
    int i, n_bad;

    n_bad = 0;
    for (i=0; i<op->n; i++) {
        bad[i] = segment_placement_check(s->rs, op->da, block + i, block_status + i, 1, 0, op->args->query, op->args, op->timeout);
        if (bad[i]) n_bad++;
    }

    return(n_bad);
}

//***********************************************************************
// A group of blocks being moved together
//***********************************************************************

typedef struct {
    seglin_inspect_t *op;
    segment_block_inspect_t *block;  //** The segment's lists.  Each group only touches its own blocks
    int *block_status;
    int *index;                      //** Which blocks are in the group
    int n;
    tbx_stack_t *db_cleanup;         //** The data blocks that were replaced
} sli_move_t;

//***********************************************************************
// sli_move_func - Moves a group of blocks
//***********************************************************************

gop_op_status_t sli_move_func(void *arg, int id)
{
    sli_move_t *m = (sli_move_t *)arg;
    seglin_priv_t *s = (seglin_priv_t *)m->op->seg->priv;
    segment_block_inspect_t *group;
    int *status;
    int i;

    tbx_type_malloc_clear(group, segment_block_inspect_t, m->n);
    tbx_type_malloc_clear(status, int, m->n);
    for (i=0; i<m->n; i++) {
        group[i] = m->block[m->index[i]];
        status[i] = m->block_status[m->index[i]];
    }

    segment_placement_fix(s->rs, m->op->da, group, status, m->n, m->op->args, m->op->timeout, &(m->db_cleanup));

    for (i=0; i<m->n; i++) {
        m->block[m->index[i]] = group[i];
        m->block_status[m->index[i]] = status[i];
    }
    tbx_free(status);
    tbx_free(group);

    return(gop_success_status);
}

//***********************************************************************
// sli_placement_fix - Moves the bad blocks.  Like a grow they're done in groups of n_rid_default, and a query wanting
//    unique RIDs applies to each group.  The groups run in parallel, with about SL_MAX_MOVES blocks at a time.
//    Blocks that are just being moved to rebalance space are skipped if their RID has lost enough when their group is
//    made.  The target is an estimate, so it's fine if the moves already running go past it.  They're also fine where
//    they are if there's nowhere to put them.
//    Returns the number of bad blocks that couldn't be moved, not counting the ones being rebalanced.
//***********************************************************************

int sli_placement_fix(seglin_inspect_t *op, segment_block_inspect_t *block, int *block_status, int *bad)
{
    seglin_priv_t *s = (seglin_priv_t *)op->seg->priv;
    gop_op_generic_t *gop;
    gop_opque_t *q;
    lio_data_block_t *db;
    sli_move_t *move, *m;
    int *index;
    int i, n_max, n_moves, n_running, max_running, n_left;

    n_max = (s->n_rid_default < op->n) ? s->n_rid_default : op->n;
    max_running = (n_max < SL_MAX_MOVES) ? SL_MAX_MOVES / n_max : 1;
    tbx_type_malloc_clear(move, sli_move_t, op->n);  //** At most 1 group for each block
    tbx_type_malloc_clear(index, int, op->n);

    q = gop_opque_new();
    opque_start_execution(q);
    n_moves = 0;
    n_running = 0;
    m = move;
    m->index = index;
    for (i=0; i<op->n; i++) {
        if (bad[i] && (block_status[i] == SL_PLACEMENT_REBALANCE)) {  //** See if it still has to lose some
            block_status[i] = 0;
            bad[i] = segment_placement_check(s->rs, op->da, block + i, block_status + i, 1, 0, op->args->query, op->args, op->timeout);
        }
        if (bad[i]) m->index[m->n++] = i;

        if ((m->n == n_max) || ((i == op->n-1) && (m->n > 0))) {  //** The group is full or it's the last one
            if (n_running == max_running) {
                gop = opque_waitany(q);
                gop_free(gop, OP_DESTROY);
                n_running--;
            }
            m->op = op;
            m->block = block;
            m->block_status = block_status;
            gop_opque_add(q, gop_tp_op_new(s->tpc, NULL, sli_move_func, (void *)m, NULL, 1));
            n_running++;
            n_moves++;
            if (i < op->n-1) {
                move[n_moves].index = m->index + m->n;
                m = move + n_moves;
            }
        }
    }
    while ((gop = opque_waitany(q)) != NULL) gop_free(gop, OP_DESTROY);
    gop_opque_free(q, OP_DESTROY);

    //** Keep the replaced data blocks until the segment is destroyed.  Their caps are still needed
    for (i=0; i<n_moves; i++) {
        if (move[i].db_cleanup == NULL) continue;
        if (s->db_cleanup == NULL) s->db_cleanup = tbx_stack_new();
        while ((db = tbx_stack_pop(move[i].db_cleanup)) != NULL) tbx_stack_push(s->db_cleanup, db);
        tbx_stack_free(move[i].db_cleanup, 0);
    }

    n_left = 0;
    for (i=0; i<op->n; i++) {
        if (bad[i] == 0) continue;
        if (block_status[i] == SL_PLACEMENT_REBALANCE) block_status[i] = 0;
        if (block_status[i] != 0) n_left++;
    }

    tbx_free(index);
    tbx_free(move);

    return(n_left);
}

//***********************************************************************
// seglin_inspect_func - Does the inspect operation.  Earlier write errors make a quick one fail.  The others read all
//    the data, so if they find nothing wrong they clear the error counts and return INSPECT_RESULT_FULL_CHECK.
//***********************************************************************

gop_op_status_t seglin_inspect_func(void *arg, int id)
{
    seglin_inspect_t *op = (seglin_inspect_t *)arg;
    seglin_priv_t *s = (seglin_priv_t *)op->seg->priv;
    int n, i, err, err1, err2, n_layout, full;
    ex_off_t pos, gap_lo, gap_hi;
    gop_op_status_t status;
    int *block_status, *bad;
    seglin_slot_t **b_list;
    segment_block_inspect_t *block;
    seglin_slot_t *b;
    rs_query_t *query = NULL;
    tbx_isl_iter_t it;
    lio_inspect_args_t args;
    lio_ex3_inspect_command_t cmd = INSPECT_COMMAND_BITS & op->mode;

    //** A repair replaces blocks and the checks use their caps, so nothing else can be using or changing them
    segment_lock(op->seg);
    _sl_wait_for_inprogress(op->seg);

    n = tbx_isl_count(s->isl);
    op->n = n;

    block_status = NULL;
    bad = NULL;
    b_list = NULL;
    block = NULL;

    //** Print some details about the segment
    info_printf(op->fd, 1, XIDT ": linear segment information: n_blocks=%d n_rid_default=%d  crypt_enabled=%d  stripe_size=" XOT "  write_errors=%d used_size=" XOT "  total_size=" XOT "  max_block_size=" XOT "\n",
        segment_id(op->seg), op->n, s->n_rid_default, s->crypt_enabled, s->stripe_size, s->write_errors, s->used_size, s->total_size, s->max_block_size);

    //** See if any blocks are missing or overlap
    n_layout = 0;
    for (pos=0; _sl_next_gap(s, pos, s->total_size-1, &gap_lo, &gap_hi); pos = gap_hi + 1) {
        info_printf(op->fd, 1, XIDT ": ERROR: No block has range=(" XOT ", " XOT ")\n", segment_id(op->seg), gap_lo, gap_hi);
        n_layout++;
    }
    pos = 0;  //** The end of the blocks so far.  They're sorted by where they start
    it = tbx_isl_iter_search(s->isl, (tbx_sl_key_t *)NULL, (tbx_sl_key_t *)NULL);
    while ((b = (seglin_slot_t *)tbx_isl_next(&it)) != NULL) {
        if (b->seg_offset < pos) {
            info_printf(op->fd, 1, XIDT ": ERROR: More than 1 block has range=(" XOT ", " XOT ")\n", segment_id(op->seg), b->seg_offset, ((b->seg_end < pos) ? b->seg_end : pos-1));
            n_layout++;
        }
        if (b->seg_end >= pos) pos = b->seg_end + 1;
    }

    //** If nothing to check kick out
    if (n == 0) {
        err = n_layout;
        goto finished;
    }

    //** Make our working space
    tbx_type_malloc_clear(block_status, int, n);
    tbx_type_malloc_clear(bad, int, n);
    tbx_type_malloc_clear(b_list, seglin_slot_t *, n);
    tbx_type_malloc_clear(block, segment_block_inspect_t, n);

    //** Make the list of devices
    it = tbx_isl_iter_search(s->isl, (tbx_sl_key_t *)NULL, (tbx_sl_key_t *)NULL);
    for (i=0; i<n; i++) {
        b_list[i] = (seglin_slot_t *)tbx_isl_next(&it);
        block[i].data = b_list[i]->data;
        block[i].cap_offset = b_list[i]->cap_offset;
        block[i].block_len = b_list[i]->len;
    }

    //** Form the query to use
    args = *(op->args);  //** Args shouldn't be NULL but some of it's fields can be
    query = rs_query_dup(s->rs, s->rsq);
    if (op->args->query != NULL) {  //** Local query needs to be added
        rs_query_append(s->rs, query, op->args->query);
        rs_query_add(s->rs, &query, RSQ_BASE_OP_AND, NULL, 0, NULL, 0);
    }
    args.query = query;
    op->args = &args;

    //** Check all the allocations exist are are the right size
    err1 = sli_block_check(op, block_status, b_list);

    //** Also check the data placement is good
    err2 = sli_placement_check(op, block, block_status, bad);

    //** Print a summary of the status
    for (i=0; i<n; i++) {
        b = b_list[i];
        info_printf(op->fd, 1, XIDT ":    dev=%d  rcap=%s   start=" XOT " end=" XOT " len=" XOT " status=%d\n",
            segment_id(op->seg), i, (char *)ds_get_cap(s->ds, block[i].data->cap, DS_CAP_READ), b->seg_offset, b->seg_end, block[i].block_len, block_status[i]);
    }

    //**  Check if we need to move some allocations
    if (err2) {
        if ((cmd == INSPECT_QUICK_REPAIR) || (cmd == INSPECT_SCAN_REPAIR) || (cmd == INSPECT_FULL_REPAIR)) {
              err2 = sli_placement_fix(op, block, block_status, bad);
              for (i=0; i<n; i++) {
                    if (b_list[i]->data != block[i].data) {
                        info_printf(op->fd, 2, XIDT ":    dev=%i moved to rcap=%s\n", segment_id(op->seg), i, (char *)ds_get_cap(s->ds, block[i].data->cap, DS_CAP_READ));
                    }
              }

        }
    }

    //** Use the moved blocks from here on
    for (i=0; i<n; i++) {
        b_list[i]->data = block[i].data;
        b_list[i]->cap_offset = block[i].cap_offset;
        b_list[i]->len = block[i].block_len;
    }

    //** See if we kick out
    err = err1+err2+n_layout;
    if ((cmd == INSPECT_QUICK_CHECK) || (cmd == INSPECT_QUICK_REPAIR)) {
        goto finished;
    }

    //** Everything else requires us to read all the data
    err += sli_read_data(op, block_status, b_list);

finished:
    full = ((cmd == INSPECT_QUICK_CHECK) || (cmd == INSPECT_QUICK_REPAIR)) ? 0 : 1;
    if ((err == 0) && (full)) {
        if ((s->write_errors > 0) || (s->hard_errors > 0)) {
            info_printf(op->fd, 1, XIDT ": All the blocks are good so clearing write_errors=%d hard_errors=%d\n", segment_id(op->seg), s->write_errors, s->hard_errors);
        }
        s->write_errors = 0;
        s->hard_errors = 0;
    }

    if ((err == 0) && (s->write_errors == 0)) {
        status = gop_success_status;
        if (full) status.error_code |= INSPECT_RESULT_FULL_CHECK;
        info_printf(op->fd, 1, XIDT ": status: SUCCESS\n", segment_id(op->seg));
    } else {
        status = gop_failure_status;
        info_printf(op->fd, 1, XIDT ": status: FAILURE\n", segment_id(op->seg));
    }

    if (b_list) tbx_free(b_list);
    if (block) tbx_free(block);
    if (block_status) tbx_free(block_status);
    if (bad) tbx_free(bad);
    if (query != NULL) rs_query_destroy(s->rs, query);

    segment_unlock(op->seg);

    return(status);
}

//***********************************************************************
//  seglin_inspect - Generates the inspect operation
//***********************************************************************

gop_op_generic_t *seglin_inspect(lio_segment_t *seg, data_attr_t *da, tbx_log_fd_t *fd, int mode, ex_off_t bufsize, lio_inspect_args_t *args, int timeout)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;
    gop_op_generic_t *gop;
    gop_op_status_t err;
    seglin_inspect_t *op;

    segment_lock(seg);

    lio_ex3_inspect_command_t cmd = INSPECT_COMMAND_BITS & mode;
    switch (cmd) {
    case (INSPECT_NO_CHECK):
        gop = gop_dummy(gop_success_status);
        break;
    case (INSPECT_QUICK_CHECK):
    case (INSPECT_SCAN_CHECK):
    case (INSPECT_FULL_CHECK):
    case (INSPECT_QUICK_REPAIR):
    case (INSPECT_SCAN_REPAIR):
    case (INSPECT_FULL_REPAIR):
        tbx_type_malloc_clear(op, seglin_inspect_t, 1);
        op->seg = seg;
        op->da = da;
        op->fd = fd;
        op->mode = mode;
        op->bufsize = bufsize;
        op->args = args;
        op->timeout = timeout;
        gop = gop_tp_op_new(s->tpc, NULL, seglin_inspect_func, (void *)op, tbx_free, 1);
        break;
    case (INSPECT_MIGRATE):
        gop = gop_dummy(gop_failure_status);
        break;
    case (INSPECT_SOFT_ERRORS):
    case (INSPECT_HARD_ERRORS):
        err.error_code = s->hard_errors;
        err.op_status = (err.error_code == 0) ? OP_STATE_SUCCESS : OP_STATE_FAILURE;
        gop = gop_dummy(err);
        break;
    case (INSPECT_WRITE_ERRORS):
        err.error_code = s->write_errors;
        err.op_status = (err.error_code == 0) ? OP_STATE_SUCCESS : OP_STATE_FAILURE;
        gop = gop_dummy(err);
        break;
    default:
        log_printf(0, "ERROR: Unknown command: %d", cmd);
        gop = gop_dummy(gop_failure_status);
        break;
    }

    segment_unlock(seg);

    return(gop);
}

//***********************************************************************
// seglin_flush - Flushes a segment
//***********************************************************************

gop_op_generic_t *seglin_flush(lio_segment_t *seg, data_attr_t *da, ex_off_t lo, ex_off_t hi, int timeout)
{
    return(gop_dummy(gop_success_status));
}

//***********************************************************************
// _sl_copy_crypt_keys - Gives the destination the source's encryption keys
//***********************************************************************

static void _sl_copy_crypt_keys(seglin_priv_t *ss, seglin_priv_t *sd)
{
    if (!sd->cinfo.crypt_key) {
        tbx_type_malloc_clear(sd->cinfo.crypt_key, char, SEGMENT_CRYPT_KEY_LEN);
    }
    memcpy(sd->cinfo.crypt_key, ss->cinfo.crypt_key, SEGMENT_CRYPT_KEY_LEN);
    if (!sd->cinfo.crypt_nonce) {
        tbx_type_malloc_clear(sd->cinfo.crypt_nonce, char, SEGMENT_CRYPT_NONCE_LEN);
    }
    memcpy(sd->cinfo.crypt_nonce, ss->cinfo.crypt_nonce, SEGMENT_CRYPT_NONCE_LEN);
}

//***********************************************************************
// seglin_clone_func - Clone data from the segment.  The blocks are copied as they are, so an encrypted clone
//    has to have the source's keys.
//***********************************************************************

gop_op_status_t seglin_clone_func(void *arg, int id)
{
    seglin_clone_t *slc = (seglin_clone_t *)arg;
    seglin_priv_t *ss = (seglin_priv_t *)slc->sseg->priv;
    seglin_priv_t *sd = (seglin_priv_t *)slc->dseg->priv;
    tbx_isl_iter_t it;
    seglin_slot_t *bd, *bs, *src;
    seglin_slot_t **block;
    int n_blocks, dir, i, err;
    ex_off_t total_size, used_size;
    gop_opque_t *q;
    gop_op_generic_t *gop;
    gop_op_status_t status;

    //** Get the source's blocks.  They're copied since a grow can still change a slot.  The in progress flag keeps their caps
    segment_lock(slc->sseg);
    ss->inprogress_count++;
    total_size = ss->total_size;
    used_size = ss->used_size;
    n_blocks = tbx_isl_count(ss->isl);
    tbx_type_malloc_clear(src, seglin_slot_t, n_blocks + 1);
    tbx_type_malloc_clear(block, seglin_slot_t *, n_blocks + 1);
    it = tbx_isl_iter_search(ss->isl, (tbx_sl_key_t *)NULL, (tbx_sl_key_t *)NULL);
    for (i=0; i<n_blocks; i++) {
        bs = (seglin_slot_t *)tbx_isl_next(&it);
        src[i] = *bs;
        tbx_type_malloc_clear(bd, seglin_slot_t, 1);
        bd->seg_offset = bs->seg_offset;
        bd->seg_end = bs->seg_end;
        bd->len = bs->len;
        block[i] = bd;
    }
    segment_unlock(slc->sseg);

    //** Make the destination's blocks.  If it's an old segment it's emptied first
    segment_lock(slc->dseg);
    if (slc->trunc == 1) {
        _sl_truncate(slc->dseg, slc->da, 0, slc->timeout);
        if (sd->crypt_enabled) _sl_copy_crypt_keys(ss, sd);  //** Emptying it made new ones
    }
    err = _sl_make_blocks(slc->dseg, slc->da, block, n_blocks, slc->timeout);
    if (err != OP_STATE_SUCCESS) {
        log_printf(0, " ERROR: failed creating blocks! sid=" XIDT "\n", segment_id(slc->dseg));
        segment_unlock(slc->dseg);
        status = gop_failure_status;
        goto finished;
    }
    sd->total_size = total_size;
    sd->inprogress_count++;

    //** Generate the copy list
    q = gop_opque_new();
    dir = ((slc->mode & DS_PULL) > 0) ? DS_PULL : DS_PUSH;
    for (i=0; i<n_blocks; i++) {
        bd = block[i];
        bs = &(src[i]);
        data_block_auto_warm(bd->data);  //** Add it to be auto-warmed
        gop = ds_copy(bd->data->ds, slc->da, dir, NS_TYPE_SOCK, "",
                      ds_get_cap(bs->data->ds, bs->data->cap, DS_CAP_READ), bs->cap_offset,
                      ds_get_cap(bd->data->ds, bd->data->cap, DS_CAP_WRITE), bd->cap_offset,
                      bs->len, slc->timeout);
        gop_opque_add(q, gop);
    }
    segment_unlock(slc->dseg);

    //** Wait for the copying to finish
    status = gop_success_status;
    if (n_blocks > 0) {
        opque_waitall(q);
        if (gop_opque_tasks_failed(q) != 0) status = gop_failure_status;
    }
    gop_opque_free(q, OP_DESTROY);

    segment_lock(slc->dseg);
    if (used_size > sd->used_size) sd->used_size = used_size;
    _sl_inprogress_done(slc->dseg);
    segment_unlock(slc->dseg);

finished:
    segment_lock(slc->sseg);
    _sl_inprogress_done(slc->sseg);
    segment_unlock(slc->sseg);

    tbx_free(block);
    tbx_free(src);

    return(status);
}


//***********************************************************************
// seglin_clone - Clones a segment
//***********************************************************************

gop_op_generic_t *seglin_clone(lio_segment_t *seg, data_attr_t *da, lio_segment_t **clone_seg, int mode, void *attr, int timeout)
{
    lio_segment_t *clone;
    seglin_priv_t *ss = (seglin_priv_t *)seg->priv;
    seglin_priv_t *sd;
    gop_op_generic_t *gop;
    seglin_clone_t *slc;
    int use_existing = (*clone_seg != NULL) ? 1 : 0;

    if (*clone_seg == seg) {  //** Emptying the clone would drop the data
        log_printf(0, "ERROR: Can't clone a segment onto itself! sid=" XIDT "\n", segment_id(seg));
        return(gop_dummy(gop_failure_status));
    }

    //** Make the base segment
    if (use_existing == 0) *clone_seg = segment_linear_create(seg->ess);
    clone = *clone_seg;
    sd = (seglin_priv_t *)clone->priv;

    //** Copy the header
    if ((seg->header.name != NULL) && (use_existing == 0)) clone->header.name = tbx_stk_strdup(seg->header.name);

    //** Copy the default rs queury
    if (use_existing == 0) {
        if (attr == NULL) {
            sd->rsq = rs_query_dup(sd->rs, ss->rsq);
        } else {
            sd->rsq = rs_query_parse(sd->rs, (char *)attr);
        }
        sd->n_rid_default = ss->n_rid_default;
    }

    //** Basic size info
    sd->max_block_size = ss->max_block_size;
    sd->excess_block_size = ss->excess_block_size;
    sd->stripe_size = ss->stripe_size;

    //** Handle the encryption keys.  If they just clone the structure don't copy the keys
    sd->crypt_enabled = ss->crypt_enabled;
    if (sd->crypt_enabled) {
        sd->cinfo.chunk_size = ss->cinfo.chunk_size;
        sd->cinfo.stripe_size = ss->cinfo.stripe_size;
        sd->cinfo.crypt_chunk_scale = ss->cinfo.crypt_chunk_scale;
        if (mode != CLONE_STRUCTURE) {
            _sl_copy_crypt_keys(ss, sd);  //** With an existing clone they're copied again after it's emptied
        } else if ((use_existing == 0) || (!sd->cinfo.crypt_key) || (!sd->cinfo.crypt_nonce)) {
            crypt_regenkeys(&(sd->cinfo));
        }
    }

    //** Now copy the data if needed
    if (mode == CLONE_STRUCTURE) {
        if (use_existing == 1) {
            gop = lio_segment_truncate(clone, da, 0, timeout);
        } else {
            gop = gop_dummy(gop_success_status);
        }
    } else {
        tbx_type_malloc(slc, seglin_clone_t, 1);
        slc->sseg = seg;
        slc->dseg = clone;
        slc->da = da;
        slc->mode = mode;
        slc->timeout = timeout;
        slc->trunc = use_existing;
        gop = gop_tp_op_new(sd->tpc, NULL, seglin_clone_func, (void *)slc, tbx_free, 1);
    }

    return(gop);
}

//***********************************************************************
// seglin_size - Returns the segment size.
//***********************************************************************

ex_off_t seglin_size(lio_segment_t *seg)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;
    ex_off_t size;

    segment_lock(seg);
    size = s->used_size;
    segment_unlock(seg);

    return(size);
}

//***********************************************************************
// seglin_block_size - Returns the segment block size.
//***********************************************************************

ex_off_t seglin_block_size(lio_segment_t *seg, int btype)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;
    return(s->stripe_size);
}

//***********************************************************************
// segdc_tool - Returns the tool GOP
//***********************************************************************

gop_op_generic_t *seglin_tool(lio_segment_t *seg, data_attr_t *da, ex_id_t sid, const char *stype, const char *match_section, const char *args_section, tbx_inip_file_t *fd, int dryrun, int timeout)
{
    return(gop_dummy(gop_success_status));
}

//***********************************************************************
// seglin_serialize_text -Convert the segment to a text based format
//***********************************************************************

int seglin_serialize_text(lio_segment_t *seg, lio_exnode_exchange_t *exp)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;
    char *segbuf = NULL;
    char *ext, *etext;
    int sused, bufsize;
    seglin_slot_t *b;
    lio_exnode_exchange_t *cap_exp;
    tbx_isl_iter_t it;

    cap_exp = lio_exnode_exchange_create(EX_TEXT);

    sused = bufsize = 0;  //** The buffer is allocated and grown as it's filled

    //** Hold the lock so a truncate or inspect can't change the blocks or the keys
    segment_lock(seg);

    //** Store the segment header
    tbx_alloc_append_printf(&segbuf, &sused, &bufsize, "[segment-" XIDT "]\n", seg->header.id);
    if ((seg->header.name != NULL) && (strcmp(seg->header.name, "") != 0)) {
        etext = tbx_stk_escape_text("=", '\\', seg->header.name);
        tbx_alloc_append_printf(&segbuf, &sused, &bufsize, "name=%s\n", etext);
        tbx_free(etext);
    }
    tbx_alloc_append_printf(&segbuf, &sused, &bufsize, "type=%s\n", SEGMENT_TYPE_LINEAR);

    //** default resource query
    if (s->rsq != NULL) {
        ext = rs_query_print(s->rs, s->rsq);
        etext = tbx_stk_escape_text("=", '\\', ext);
        tbx_alloc_append_printf(&segbuf, &sused, &bufsize, "query_default=%s\n", etext);
        tbx_free(etext);
        tbx_free(ext);
    }
    tbx_alloc_append_printf(&segbuf, &sused, &bufsize, "n_rid_default=%d\n", s->n_rid_default);

    //** Basic size info
    tbx_alloc_append_printf(&segbuf, &sused, &bufsize, "max_block_size=" XOT "\n", s->max_block_size);
    tbx_alloc_append_printf(&segbuf, &sused, &bufsize, "excess_block_size=" XOT "\n", s->excess_block_size);
    tbx_alloc_append_printf(&segbuf, &sused, &bufsize, "max_size=" XOT "\n", s->total_size);
    tbx_alloc_append_printf(&segbuf, &sused, &bufsize, "used_size=" XOT "\n", s->used_size);
    tbx_alloc_append_printf(&segbuf, &sused, &bufsize, "stripe_size=" XOT "\n", s->stripe_size);
    tbx_alloc_append_printf(&segbuf, &sused, &bufsize, "write_errors=%d\n", s->write_errors);

    //** Add the encryption stuff if enabled
    if (s->crypt_enabled > 0) {
        tbx_alloc_append_printf(&segbuf, &sused, &bufsize, "crypt_enabled=%d\n", s->crypt_enabled);
        if (s->total_size > 0) {   //** Only dump the keys if the file has data
            etext = crypt_bin2etext(s->cinfo.crypt_key, SEGMENT_CRYPT_KEY_LEN);
            tbx_alloc_append_printf(&segbuf, &sused, &bufsize, "crypt_key=%s\n", etext); tbx_free(etext);
            etext = crypt_bin2etext(s->cinfo.crypt_nonce, SEGMENT_CRYPT_NONCE_LEN);
            tbx_alloc_append_printf(&segbuf, &sused, &bufsize, "crypt_nonce=%s\n", etext); tbx_free(etext);
        }
    }

    //** Cycle through the blocks storing both the segment block information and also the cap blocks
    it = tbx_isl_iter_search(s->isl, (tbx_sl_key_t *)NULL, (tbx_sl_key_t *)NULL);
    while ((b = (seglin_slot_t *)tbx_isl_next(&it)) != NULL) {
        //** Add the cap
        data_block_serialize(b->data, cap_exp);

        //** Add the segment block
        tbx_alloc_append_printf(&segbuf, &sused, &bufsize, "block=" XIDT ":" XOT ":" XOT ":" XOT ":" XOT "\n",
                      b->data->id, b->seg_offset, b->cap_offset, b->seg_end, b->len);
    }
    segment_unlock(seg);

    //** Merge everything together and return it
    exnode_exchange_append(exp, cap_exp);
    lio_exnode_exchange_destroy(cap_exp);
    exnode_exchange_append_text(exp, segbuf);
    tbx_free(segbuf);

    return(0);
}

//***********************************************************************
// seglin_serialize_proto -Convert the segment to a protocol buffer
//***********************************************************************

int seglin_serialize_proto(lio_segment_t *seg, lio_exnode_exchange_t *exp)
{
    return(-1);
}

//***********************************************************************
// seglin_serialize -Convert the segment to a more portable format
//***********************************************************************

int seglin_serialize(lio_segment_t *seg, lio_exnode_exchange_t *exp)
{
    if (exp->type == EX_TEXT) {
        return(seglin_serialize_text(seg, exp));
    } else if (exp->type == EX_PROTOCOL_BUFFERS) {
        return(seglin_serialize_proto(seg, exp));
    }

    return(-1);
}

//***********************************************************************
// seglin_signature - Generates the segment signature
//***********************************************************************

int seglin_signature(lio_segment_t *seg, char *buffer, int *used, int bufsize)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;

    tbx_append_printf(buffer, used, bufsize, "linear(\n");
    tbx_append_printf(buffer, used, bufsize, "    n_rid_default=%d\n", s->n_rid_default);
    tbx_append_printf(buffer, used, bufsize, "    stripe_size=" XOT "\n", s->stripe_size);
    if (s->crypt_enabled > 0) {
        tbx_append_printf(buffer, used, bufsize, "    crypt_enabled=%d\n", s->crypt_enabled);
    }
    tbx_append_printf(buffer, used, bufsize, ")\n");

    return(0);
}

//***********************************************************************
// _sl_next_off/_sl_next_id - Parse the next ':' separated field from a block line.  Returns 0 on success
//    and 1 if the field is missing or bad.  The tokenizer returns "" when it's out of fields.
//***********************************************************************

static int _sl_next_off(char *str, char **bstate, ex_off_t *val)
{
    int fin;
    char *t = tbx_stk_escape_string_token(str, ":", '\\', 0, bstate, &fin);
    if ((t == NULL) || (t[0] == '\0')) return(1);
    return((sscanf(t, XOT, val) == 1) ? 0 : 1);
}

static int _sl_next_id(char *str, char **bstate, ex_id_t *val)
{
    int fin;
    char *t = tbx_stk_escape_string_token(str, ":", '\\', 0, bstate, &fin);
    if ((t == NULL) || (t[0] == '\0')) return(1);
    return((sscanf(t, XIDT, val) == 1) ? 0 : 1);
}

//***********************************************************************
// seglin_deserialize_text -Read the text based segment
//***********************************************************************

int seglin_deserialize_text(lio_segment_t *seg, ex_id_t id, lio_exnode_exchange_t *exp)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;
    int bufsize=1024;
    char seggrp[bufsize];
    char *text, *etext, *token, *bstate, *key, *value;
    int fail, bad;
    ex_id_t bid;
    seglin_slot_t *b;
    tbx_inip_file_t *fd;
    tbx_inip_group_t *g;
    tbx_inip_element_t *ele;
    tbx_isl_iter_t it;

    fail = 0;

    //** Parse the ini text
    fd = exp->text.fd;

    //** Make the segment section name
    snprintf(seggrp, bufsize, "segment-" XIDT, id);

    if (id != seg->header.id) {
        tbx_monitor_obj_destroy(&(seg->header.mo));
        tbx_monitor_object_fill(&(seg->header.mo), MON_INDEX_SEG, id);
        tbx_monitor_obj_create(&(seg->header.mo), seg->header.type);
    }

    //** Get the segment header info
    seg->header.id = id;
    seg->header.type = SEGMENT_TYPE_LINEAR;
    etext = tbx_inip_get_string(fd, seggrp, "name", "");
    seg->header.name = tbx_stk_unescape_text('\\', etext);
    tbx_free(etext);

    //** default resource query
    etext = tbx_inip_get_string(fd, seggrp, "query_default", "");
    text = tbx_stk_unescape_text('\\', etext);
    s->rsq = rs_query_parse(s->rs, text);
    tbx_free(text);
    tbx_free(etext);
    s->n_rid_default = tbx_inip_get_integer(fd, seggrp, "n_rid_default", 2);

    //** Basic size info
    s->max_block_size = tbx_inip_get_integer(fd, seggrp, "max_block_size", 10*1024*1024);
    s->excess_block_size = tbx_inip_get_integer(fd, seggrp, "excess_block_size", s->max_block_size/4);
    s->total_size = tbx_inip_get_integer(fd, seggrp, "max_size", 0);
    s->used_size = tbx_inip_get_integer(fd, seggrp, "used_size", 0);
    if (s->total_size < 0) s->total_size = 0;
    s->write_errors = tbx_inip_get_integer(fd, seggrp, "write_errors", 0);

    //** Fetch the encrtption if used
    s->crypt_enabled = tbx_inip_get_integer(fd, seggrp, "crypt_enabled", 0);
    s->stripe_size = tbx_inip_get_integer(fd, seggrp, "stripe_size", ((s->crypt_enabled > 0) ? 64*1024 : 1));

    //** Sanity check the geometry.  These are used as divisors and sizes everywhere.
    if ((s->n_rid_default <= 0) || (s->stripe_size <= 0) || (s->max_block_size <= 0)) {
        log_printf(0, "ERROR: Invalid linear geometry! sid=" XIDT " n_rid_default=%d stripe_size=" XOT " max_block_size=" XOT "\n",
            segment_id(seg), s->n_rid_default, s->stripe_size, s->max_block_size);
        s->crypt_enabled = 0;  //** No keys were loaded
        return(1);
    }

    if (s->crypt_enabled) {
        if (crypt_loadkeys(&(s->cinfo), fd, seggrp, ((s->total_size > 0) ? 0 : 1), s->stripe_size, s->stripe_size) != 0) {
            log_printf(0, "ERROR: Missing cyrpt key or nonce and size > 0! sid=" XIDT "\n", segment_id(seg));
            return(1);
        }
    }

    //** Make sure the mac block size is a mulitple of the chunk size
    s->max_block_size = (s->max_block_size / s->stripe_size);
    if (s->max_block_size == 0) s->max_block_size = 1;
    s->max_block_size = s->max_block_size * s->stripe_size;

    //** Cycle through the blocks storing both the segment block information and also the cap blocks
    g = tbx_inip_group_find(fd, seggrp);
    ele = tbx_inip_ele_first(g);
    while (ele != NULL) {
        key = tbx_inip_ele_get_key(ele);
        if (strcmp(key, "block") == 0) {
            tbx_type_malloc_clear(b, seglin_slot_t, 1);

            //** Parse the segment line
            value = tbx_inip_ele_get_value(ele);
            token = tbx_stk_strdup(value);
            bad = _sl_next_id(token, &bstate, &bid);
            bad |= _sl_next_off(NULL, &bstate, &(b->seg_offset));
            bad |= _sl_next_off(NULL, &bstate, &(b->cap_offset));
            bad |= _sl_next_off(NULL, &bstate, &(b->seg_end));
            bad |= _sl_next_off(NULL, &bstate, &(b->len));
            if ((bad == 0) && ((b->seg_offset < 0) || (b->cap_offset < 0) || (b->len <= 0) || (b->seg_end - b->seg_offset != b->len - 1))) bad = 1;
            tbx_free(token);
            if (bad) {  //** Don't add a garbled block.  Just flag the failure.
                log_printf(0, "ERROR: Bad block! sid=" XIDT " block=%s\n", segment_id(seg), value);
                tbx_free(b);
                fail = 1;
                ele = tbx_inip_ele_next(ele);
                continue;
            }

            //** Find the cooresponding cap
            b->data = data_block_deserialize(seg->ess, bid, exp);
            if (b->data == NULL) {
                log_printf(0, "Missing data block!  block id=" XIDT " seg=" XIDT "\n", bid, segment_id(seg));
                tbx_free(b);
                fail = 1;
            } else {
                tbx_atomic_inc(b->data->ref_count);

                //** Finally add it to the ISL
                tbx_isl_insert(s->isl, (tbx_sl_key_t *)&(b->seg_offset), (tbx_sl_key_t *)&(b->seg_end), (tbx_sl_data_t *)b);
            }
        }

        ele = tbx_inip_ele_next(ele);
    }

    //** The size has to cover all the blocks.  Otherwise a grow would add new ones on top of them
    it = tbx_isl_iter_search(s->isl, (tbx_sl_key_t *)NULL, (tbx_sl_key_t *)NULL);
    while ((b = (seglin_slot_t *)tbx_isl_next(&it)) != NULL) {
        if (b->seg_end >= s->total_size) {
            log_printf(0, "WARN: Block past the segment's size! Increasing it. sid=" XIDT " max_size=" XOT " block end=" XOT "\n", segment_id(seg), s->total_size, b->seg_end);
            s->total_size = b->seg_end + 1;
        }
    }

    //** Sanity check the used size
    if (s->used_size > s->total_size) s->used_size = s->total_size;
    if (s->used_size < 0) s->used_size = 0;

    return(fail);
}

//***********************************************************************
// seglin_deserialize_proto - Read the prot formatted segment
//***********************************************************************

int seglin_deserialize_proto(lio_segment_t *seg, ex_id_t id, lio_exnode_exchange_t *exp)
{
    return(-1);
}

//***********************************************************************
// seglin_deserialize -Convert from the portable to internal format
//***********************************************************************

int seglin_deserialize(lio_segment_t *seg, ex_id_t id, lio_exnode_exchange_t *exp)
{
    if (exp->type == EX_TEXT) {
        return(seglin_deserialize_text(seg, id, exp));
    } else if (exp->type == EX_PROTOCOL_BUFFERS) {
        return(seglin_deserialize_proto(seg, id, exp));
    }

    return(-1);
}


//***********************************************************************
// seglin_destroy - Destroys a linear segment struct (not the data)
//***********************************************************************

void seglin_destroy(tbx_ref_t *ref)
{
    tbx_obj_t *obj = container_of(ref, tbx_obj_t, refcount);
    lio_segment_t *seg = container_of(obj, lio_segment_t, obj);
    int i, n, cnt;
    tbx_isl_iter_t it;
    seglin_slot_t **b_list;
    lio_data_block_t *db;
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;

    //** Check if it's still in use
    log_printf(15, "seglin_destroy: seg->id=" XIDT "\n", segment_id(seg));

    n = tbx_isl_count(s->isl);
    tbx_type_malloc_clear(b_list, seglin_slot_t *, n);
    it = tbx_isl_iter_search(s->isl, (tbx_sl_key_t *)NULL, (tbx_sl_key_t *)NULL);
    for (i=0; i<n; i++) {
        b_list[i] = (seglin_slot_t *)tbx_isl_next(&it);
    }
    tbx_isl_del(s->isl);

    for (i=0; i<n; i++) {
        tbx_atomic_dec(b_list[i]->data->ref_count);
        data_block_destroy(b_list[i]->data);
        tbx_free(b_list[i]);
    }
    tbx_free(b_list);

    if (s->db_cleanup != NULL) {
        while ((db = tbx_stack_pop(s->db_cleanup)) != NULL) {
            cnt = tbx_atomic_get(db->ref_count);
            if (cnt > 0) tbx_atomic_dec(db->ref_count);
            data_block_destroy(db);
        }

        tbx_stack_free(s->db_cleanup, 0);
    }

    crypt_destroykeys(&(s->cinfo));  //** A clone can turn encryption off and leave the old keys
    if (s->rsq != NULL) rs_query_destroy(s->rs, s->rsq);
    tbx_free(s);

    tbx_monitor_obj_destroy(&(seg->header.mo));

    ex_header_release(&(seg->header));

    apr_thread_mutex_destroy(seg->lock);
    apr_thread_cond_destroy(seg->cond);
    tbx_apr_pool_destroy(seg->mpool);

    tbx_free(seg);
}


//***********************************************************************
// lio_segment_linear_make_gop - Creates a linear segment
//***********************************************************************

gop_op_generic_t *lio_segment_linear_make_gop(lio_segment_t *seg, data_attr_t *da, rs_query_t *rsq, int n_rid, ex_off_t block_size, ex_off_t total_size, int timeout)
{
    seglin_priv_t *s = (seglin_priv_t *)seg->priv;

    if ((n_rid <= 0) || (block_size <= 0)) {
        log_printf(0, "ERROR: Invalid linear geometry! sid=" XIDT " n_rid=%d block_size=" XOT "\n", segment_id(seg), n_rid, block_size);
        return(gop_dummy(gop_failure_status));
    }

    s->n_rid_default = n_rid;
    s->max_block_size = block_size;
    s->excess_block_size = block_size / 4;
    if (s->rsq != NULL) rs_query_destroy(s->rs, s->rsq);
    s->rsq = rs_query_dup(s->rs, rsq);

    return(seglin_truncate(seg, da, total_size, timeout));
}

//***********************************************************************
// segment_linear_create - Creates a linear segment
//***********************************************************************

lio_segment_t *segment_linear_create(void *arg)
{
    lio_service_manager_t *ess = (lio_service_manager_t *)arg;
    seglin_priv_t *s;
    lio_segment_t *seg;

    //** Make the space
    tbx_type_malloc_clear(seg, lio_segment_t, 1);
    tbx_type_malloc_clear(s, seglin_priv_t, 1);

    s->isl = tbx_isl_new(&skiplist_compare_ex_off, NULL, NULL, NULL);
    seg->priv = s;
    s->total_size = 0;
    s->used_size = 0;
    s->max_block_size = 10*1024*1024;;
    s->excess_block_size = 1*1024*1024;
    s->n_rid_default = 1;
    s->stripe_size = 1;  //** No encryption, so any size works.  The block and segment sizes are rounded to it
    s->rsq = NULL;

    generate_ex_id(&(seg->header.id));
    tbx_obj_init(&seg->obj, (tbx_vtable_t *) &lio_seglin_vtable);
    seg->header.type = SEGMENT_TYPE_LINEAR;

    tbx_monitor_object_fill(&(seg->header.mo), MON_INDEX_SEG, seg->header.id);
    tbx_monitor_obj_create(&(seg->header.mo), seg->header.type);

    assert_result(tbx_apr_pool_create(&(seg->mpool), NULL), APR_SUCCESS);
    apr_thread_mutex_create(&(seg->lock), APR_THREAD_MUTEX_DEFAULT, seg->mpool);
    apr_thread_cond_create(&(seg->cond), seg->mpool);

    seg->ess = ess;
    s->rs = lio_lookup_service(ess, ESS_RUNNING, ESS_RS);
    s->ds = lio_lookup_service(ess, ESS_RUNNING, ESS_DS);
    s->tpc = lio_lookup_service(ess, ESS_RUNNING, ESS_TPC_UNLIMITED);

    return(seg);
}

//***********************************************************************
// segment_linear_load - Loads a linear segment from ini/ex3
//***********************************************************************

lio_segment_t *segment_linear_load(void *arg, ex_id_t id, lio_exnode_exchange_t *ex)
{
    lio_segment_t *seg = segment_linear_create(arg);
    if (segment_deserialize(seg, id, ex) != 0) {
        tbx_obj_put(&seg->obj);
        seg = NULL;
    }
    return(seg);
}

const lio_segment_vtable_t lio_seglin_vtable = {
    .base.name = "segment_linear",
    .base.free_fn = seglin_destroy,
    .read = seglin_read,
    .write = seglin_write,
    .inspect = seglin_inspect,
    .truncate = seglin_truncate,
    .remove = seglin_remove,
    .flush = seglin_flush,
    .clone = seglin_clone,
    .signature = seglin_signature,
    .size = seglin_size,
    .block_size = seglin_block_size,
    .tool = seglin_tool,
    .serialize = seglin_serialize,
    .deserialize = seglin_deserialize,
};

