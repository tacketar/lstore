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
// Routines for managing the the cache framework
//***********************************************************************

#define _log_module_index 142

#include <tbx/apr_pool_wrapper.h>
#include <apr_thread_mutex.h>
#include <stdlib.h>
#include <tbx/assert_result.h>
#include <tbx/list.h>
#include <tbx/log.h>
#include <tbx/pigeon_coop.h>
#include <tbx/stack.h>
#include <tbx/type_malloc.h>

#include "cache.h"
#include "ds.h"
#include "ex3/compare.h"

//*************************************************************************
//  cache_base_handle  - Simple get_handle method
//*************************************************************************

lio_cache_t *cache_base_handle(lio_cache_t *c)
{
    return(c);
}

//*************************************************************************
// cache_base_destroy - Destroys the base cache elements
//*************************************************************************

void cache_base_destroy(lio_cache_t *c)
{
    tbx_list_destroy(c->segments);
    tbx_pc_destroy(c->cond_coop);
    apr_thread_mutex_destroy(c->lock);
    tbx_apr_pool_destroy(c->mpool);
}

//*************************************************************************
// The segment list's keys are copies of the segment IDs.  More than one segment can have the same ID, like a file
// that's open while its exnode is loaded to remove it, so the list allows that.  They come and go in any order so
// the key can't point at one of their IDs.  It'd be left pointing at freed memory when that one went first.
//*************************************************************************

static tbx_sl_key_t *_cache_segment_key_dup(tbx_sl_key_t *key)
{
    ex_id_t *id;

    tbx_type_malloc(id, ex_id_t, 1);
    *id = *(ex_id_t *)key;
    return((tbx_sl_key_t *)id);
}

static void _cache_segment_key_free(tbx_sl_key_t *key)
{
    tbx_free(key);
}

//*************************************************************************
// cache_base_create - Creates the base cache elements
//*************************************************************************

void cache_base_create(lio_cache_t *c, data_attr_t *da, int timeout)
{
    tbx_apr_pool_create(&(c->mpool), NULL);

    //** Create mutex with error checking
    if (apr_thread_mutex_create(&(c->lock), APR_THREAD_MUTEX_DEFAULT, c->mpool) != APR_SUCCESS) {
        log_printf(0, "ERROR: Failed to create cache lock mutex\n");
        tbx_apr_pool_destroy(c->mpool);
        return;
    }

    //** Create segments list with error checking
    c->segments = tbx_list_create(1, &skiplist_compare_ex_id, _cache_segment_key_dup, _cache_segment_key_free, NULL);
    if (c->segments == NULL) {
        log_printf(0, "ERROR: Failed to create cache segments list\n");
        apr_thread_mutex_destroy(c->lock);
        tbx_apr_pool_destroy(c->mpool);
        return;
    }

    //** Create condition coop with error checking
    c->cond_coop = tbx_pc_new("cache_cond_coop", 50, sizeof(lio_cache_cond_t), c->mpool, cache_cond_new, cache_cond_free);
    if (c->cond_coop == NULL) {
        log_printf(0, "ERROR: Failed to create cache condition coop\n");
        tbx_list_destroy(c->segments);
        apr_thread_mutex_destroy(c->lock);
        tbx_apr_pool_destroy(c->mpool);
        return;
    }

    c->da = da;
    c->timeout = timeout;
    c->default_page_size = 16*1024;

    //** Set the stat types. TBX_STATS_TYPE_COUNT == 0 so just need to set the others
    c->stats.op_stats.op[CACHE_OP_SLOT_FLUSH_DIRTY_BYTES].type = TBX_STATS_TYPE_BYTE;
    c->stats.op_stats.op[CACHE_OP_SLOT_FLUSH_DIRTY_DT].type = TBX_STATS_TYPE_TIME_1;
    c->stats.op_stats.op[CACHE_OP_SLOT_FLUSH_DIRTY_DT_PAGES_GET_CALL].type = TBX_STATS_TYPE_TIME_1;
    c->stats.op_stats.op[CACHE_OP_SLOT_FLUSH_SEGMENT_BYTES].type = TBX_STATS_TYPE_BYTE;
    c->stats.op_stats.op[CACHE_OP_SLOT_FLUSH_SEGMENT_DT].type = TBX_STATS_TYPE_TIME_1;
    c->stats.op_stats.op[CACHE_OP_SLOT_FLUSH_SEGMENT_DT_PAGES_GET_CALL].type = TBX_STATS_TYPE_TIME_1;
    c->stats.op_stats.op[CACHE_OP_SLOT_FLUSH_PARENT_BYTES].type = TBX_STATS_TYPE_BYTE;
    c->stats.op_stats.op[CACHE_OP_SLOT_FLUSH_PARENT_DT].type = TBX_STATS_TYPE_TIME_1;
    c->stats.op_stats.op[CACHE_OP_SLOT_FLUSH_PARENT_DT_PAGES_GET_CALL].type = TBX_STATS_TYPE_TIME_1;
    c->stats.op_stats.op[CACHE_OP_SLOT_PAGE_FORCE_GET_DT].type = TBX_STATS_TYPE_TIME_1;
    c->stats.op_stats.op[CACHE_OP_SLOT_PAGES_GET_CALLS_DT].type = TBX_STATS_TYPE_TIME_2;
    c->stats.op_stats.op[CACHE_OP_SLOT_IO_DT].type = TBX_STATS_TYPE_TIME_2;
    c->stats.op_stats.op[CACHE_OP_SLOT_CHILD_READ_BYTES].type = TBX_STATS_TYPE_BYTE;
    c->stats.op_stats.op[CACHE_OP_SLOT_CHILD_WRITE_BYTES].type = TBX_STATS_TYPE_BYTE;
    c->stats.op_stats.op[CACHE_OP_SLOT_CHILD_IO_DT].type = TBX_STATS_TYPE_TIME_2;
    c->stats.op_stats.op[CACHE_OP_SLOT_DIRECT_READ_BYTES].type = TBX_STATS_TYPE_BYTE;
    c->stats.op_stats.op[CACHE_OP_SLOT_DIRECT_WRITE_BYTES].type = TBX_STATS_TYPE_BYTE;
    c->stats.op_stats.op[CACHE_OP_SLOT_DIRECT_IO_DT].type = TBX_STATS_TYPE_TIME_2;
    c->stats.op_stats.op[CACHE_OP_SLOT_PPAGES_READ_BYTES].type = TBX_STATS_TYPE_BYTE;
    c->stats.op_stats.op[CACHE_OP_SLOT_PPAGES_WRITE_BYTES].type = TBX_STATS_TYPE_BYTE;
    c->stats.op_stats.op[CACHE_OP_SLOT_PPAGES_IO_DT].type = TBX_STATS_TYPE_TIME_2;
    c->stats.op_stats.op[CACHE_OP_SLOT_PPAGES_FLUSH_BYTES].type = TBX_STATS_TYPE_BYTE;
    c->stats.op_stats.op[CACHE_OP_SLOT_PPAGES_FLUSH_DT].type = TBX_STATS_TYPE_TIME_1;
}

