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

//*************************************************************************
//*************************************************************************

#ifndef __INTERVAL_SKIPLIST_H_
#define __INTERVAL_SKIPLIST_H_

#include "tbx/interval_skiplist.h"
#include "tbx/skiplist.h"
#include "tbx/visibility.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct tbx_isl_interval_t tbx_isl_interval_t;

struct tbx_isl_interval_t {  //** An interval in the list
    tbx_sl_data_t *data;
    tbx_sl_key_t *lo;       //** Its bounds as they were inserted.  With no dup a node is keyed on one of them.
    tbx_sl_key_t *hi;
    tbx_sl_node_t *lo_sn;   //** and its end nodes
    tbx_sl_node_t *hi_sn;
};

struct tbx_isl_data_t {      //** An entry on one of a node's lists
    tbx_isl_interval_t *iv;
    tbx_isl_data_t *next;
};

struct tbx_isl_node_t {      //** The data of an end point's skiplist node
    tbx_isl_data_t **edge;   //** The intervals marked on the edge to next[i], for each level i
    tbx_isl_data_t *point;   //** The points here
    tbx_isl_data_t *start;   //** The other intervals starting here
    tbx_isl_data_t *end;     //** and ending here
};

struct tbx_isl_t {  //** Generic Interval Skip Lists container
    tbx_sl_t *sl;
    void (*data_free)(tbx_sl_data_t *a);
    int n_intervals;
};

struct tbx_isl_iter_t {
    tbx_sl_key_t *lo;
    tbx_sl_key_t *hi;
    tbx_isl_t *isl;
    tbx_sl_node_t *sn;
    tbx_isl_node_t *isln;
    tbx_isl_data_t *ele;
    tbx_sl_node_t *ptr[SKIPLIST_MAX_LEVEL];
    int mode;
    int ptr_level;
    int finished;
};

#define interval_skiplist_lock(a) apr_thread_mutex_lock((a)->sl->lock)
#define interval_skiplist_unlock(a) apr_thread_mutex_unlock((a)->sl->lock)





#ifdef __cplusplus
}
#endif

#endif


