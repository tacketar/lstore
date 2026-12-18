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

#define _log_module_index 104

#include <apr_errno.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>

#include "skiplist.h"
#include "tbx/assert_result.h"
#include "tbx/log.h"
#include "tbx/tbx_decl.h"
#include "tbx/string_token.h"
#include "tbx/type_malloc.h"

// Forward declarations
void destroy_skiplist_node(tbx_sl_t *sl, tbx_sl_node_t *sn);
tbx_sl_node_t *create_skiplist_node(unsigned int level);

int skiplist_compare_fn_int(void *arg, tbx_sl_key_t *k1, tbx_sl_key_t *k2);
int skiplist_compare_fn_strcmp(void *arg, tbx_sl_key_t *k1, tbx_sl_key_t *k2);
int skiplist_compare_fn_strncmp(void *arg, tbx_sl_key_t *k1, tbx_sl_key_t *k2);
int skiplist_compare_fn_ptr(void *arg, tbx_sl_key_t *a, tbx_sl_key_t *b);

tbx_sl_compare_t tbx_sl_compare_int= {skiplist_compare_fn_int, (void *)(int)(long)(1)};
tbx_sl_compare_t tbx_sl_compare_strcmp= {skiplist_compare_fn_strcmp, (void *)(int)(long)1};
tbx_sl_compare_t tbx_sl_compare_strcmp_descending= {skiplist_compare_fn_strcmp, (void *)(int)(long)(-1)};
tbx_sl_compare_t skiplist_compare_ptr= {skiplist_compare_fn_ptr, NULL};

//******************************************************************************
// Boilerplate for tbx_sl_t
//******************************************************************************
TBX_MALLOC tbx_sl_t *tbx_sl_malloc()
{
    tbx_sl_t *sl;

    tbx_type_malloc(sl, tbx_sl_t, 1);

    apr_status_t ret = tbx_apr_pool_create(&(sl->pool), NULL);
    if (ret != APR_SUCCESS)
        goto error_2;

    ret = apr_thread_mutex_create(&(sl->lock), APR_THREAD_MUTEX_DEFAULT, sl->pool);
    if (ret != APR_SUCCESS)
        goto error_3;

    return sl;

error_3:
    tbx_apr_pool_destroy(sl->pool);
error_2:
    tbx_free(sl);
    return NULL;
}

tbx_sl_t *tbx_sl_new()
{
    tbx_sl_t *sl = tbx_sl_malloc();

    if (!sl)
        return NULL;
    if (tbx_sl_init(sl)) {
        tbx_sl_del(sl);
        return NULL;
    } else {
        return sl;
    }
}

void tbx_sl_del(tbx_sl_t * self)
{
    tbx_sl_fini(self);
    apr_thread_mutex_destroy(self->lock);
    tbx_apr_pool_destroy(self->pool);
    tbx_free(self);
}

int tbx_sl_init(tbx_sl_t * self)
{
    return tbx_sl_init_full(self, 20, 0.25, 0, &tbx_sl_compare_int, NULL, NULL, NULL);
}

void tbx_sl_fini(tbx_sl_t * self)
{
    tbx_sl_empty(self);
    destroy_skiplist_node(self, self->head);
}

size_t tbx_sl_size()
{
    return sizeof(tbx_sl_t);
}

tbx_sl_t * tbx_sl_new_full(unsigned int maxlevels, double p, bool allow_dups,
                        tbx_sl_compare_t *compare,
                        tbx_sl_key_t *(*dup)(tbx_sl_key_t *a),
                        void (*key_free)(tbx_sl_key_t *a),
                        void (*data_free)(tbx_sl_data_t *a))
{
    tbx_sl_t * sl = tbx_sl_malloc();
    if (!sl)
        return NULL;
    if (tbx_sl_init_full(sl, maxlevels, p, allow_dups,
                            compare, dup, key_free, data_free)) {
        tbx_sl_del(sl);
        return NULL;
    } else {
        return sl;
    }
}

int tbx_sl_init_full(tbx_sl_t * self,
                        unsigned int maxlevels, double p, bool allow_dups,
                        tbx_sl_compare_t *compare,
                        tbx_sl_key_t *(*dup)(tbx_sl_key_t *a),
                        void (*key_free)(tbx_sl_key_t *a),
                        void (*data_free)(tbx_sl_data_t *a))
{
    FATAL_UNLESS((maxlevels > 0) && (maxlevels <= SKIPLIST_MAX_LEVEL));  //** Searches keep a node per level in SKIPLIST_MAX_LEVEL arrays
    self->n_keys = 0;
    self->n_ele = 0;
    self->current_max = 0;
    self->max_levels = maxlevels;
    self->p = p;
    self->allow_dups = allow_dups;
    self->compare = compare;
    self->dup = (dup == NULL) ? sl_passthru_dup : dup;
    self->key_free = (key_free == NULL) ? tbx_sl_free_no_key : key_free;
    self->data_free = (data_free == NULL) ? tbx_sl_free_no_data : data_free;
    self->head = create_skiplist_node(maxlevels-1);

    return 0;
}

tbx_sl_t *create_skiplist(bool allow_dups,
                            tbx_sl_compare_t *compare,
                            tbx_sl_key_t *(*dup)(tbx_sl_key_t *a),
                            void (*key_free)(tbx_sl_key_t *a),
                            void (*data_free)(tbx_sl_data_t *a))
{
    return(tbx_sl_new_full(16, 0.25, allow_dups, compare, dup, key_free, data_free));
}

//*********************************************************************************
// Boilerplace for tbx_sl_ele_t
//*********************************************************************************
tbx_sl_ele_t *create_skiplist_ele()
{
    tbx_sl_ele_t *se;

    tbx_type_malloc(se, tbx_sl_ele_t, 1);
    return(se);
}

//*********************************************************************************
//  Boilerplate for tbx_sl_node_t
//*********************************************************************************
tbx_sl_node_t *create_skiplist_node(unsigned int level)
{
    tbx_sl_node_t *sn;

    tbx_type_malloc(sn, tbx_sl_node_t, 1);
    tbx_type_malloc(sn->next, tbx_sl_node_t *, (level + 2));

    sn->key = NULL;
    sn->level = level;
    sn->ele.data = NULL;
    sn->ele.next = NULL;
    memset(sn->next, 0, sizeof(tbx_sl_node_t *)*(level+1));

    return sn;
}

void destroy_skiplist_node(tbx_sl_t *sl, tbx_sl_node_t *sn)
{
    tbx_sl_ele_t *se2;
    tbx_sl_ele_t *se = &(sn->ele);

    log_printf(15, "destroying node\n");

    if (se) {
        if (se->data) sl->data_free(se->data);

        se = se->next;
        while (se != NULL) {
            se2 = se;
            se = se->next;
            sl->data_free(se2->data);
            tbx_free(se2);
        }
    }

    sl->key_free(sn->key);

    tbx_free(sn->next);
    tbx_free(sn);
    return;
}

//*********************************************************************************
// Routines to handle NULL dup and free
//*********************************************************************************

tbx_sl_key_t *sl_passthru_dup(tbx_sl_key_t *key)
{
    return(key);
}
void tbx_sl_free_no_key(tbx_sl_key_t *key)
{
    log_printf(15, "key p=%p\n", key);
    return;
}
void tbx_sl_free_no_data(tbx_sl_data_t *data)
{
    log_printf(15, "data p=%p\n", data);
    return;
}
void tbx_sl_free_simple(tbx_sl_data_t *data)
{
    log_printf(15, "p=%p\n", data);
    tbx_free(data);
}

tbx_sl_key_t *tbx_sl_dup_string(tbx_sl_key_t *key)
{
    char *dup = tbx_stk_strdup((char *)key);
    return((tbx_sl_key_t *)dup);
}


//*********************************************************************************
//  List of simple compare routines
//*********************************************************************************

int skiplist_compare_fn_ptr(void *arg, tbx_sl_key_t *a, tbx_sl_key_t *b)
{
    int cmp = 1;

    if (a < b) {
        cmp = -1;
    } else if ( a == b) {
        cmp = 0;
    }

    log_printf(15, "skiplist_compare_ptr: cmp(%p,%p)=%d\n", a, b, cmp);
    return(cmp);
}

//*********************************************************************************

int skiplist_compare_fn_int(void *arg, tbx_sl_key_t *k1, tbx_sl_key_t *k2)
{
    int scale = (int)(long)arg;

    int *a = (int *)k1;
    int *b = (int *)k2;
    int cmp = 1;

    if (*a < *b) {
        cmp = -1;
    } else if ( *a == *b) {
        cmp = 0;
    }

    cmp = scale * cmp;

    log_printf(15, "tbx_sl_compare_int: cmp(%d,%d)=%d scale=%d\n", *a, *b, cmp, scale);
    return(cmp);
}

//*********************************************************************************

int skiplist_compare_fn_strcmp(void *arg, tbx_sl_key_t *k1, tbx_sl_key_t *k2)
{
    int scale = (int)(long)arg;

    char *a = (char *)k1;
    char *b = (char *)k2;

    return(scale*strcmp(a,b));
}

//*********************************************************************************

int skiplist_compare_fn_strncmp(void *arg, tbx_sl_key_t *k1, tbx_sl_key_t *k2)
{
    char *a = (char *)k1;
    char *b = (char *)k2;
    int n = (int)(long)arg;  //****************HACKERY INVOLVED***********************

    return(strncmp(a,b, n));
}

void tbx_sl_set_strncmp(tbx_sl_compare_t *compare, int n)
{
    long l = n;
    compare->fn = skiplist_compare_fn_strncmp;
    compare->arg = (void *)l;    //****************HACKERY INVOLVED***********************
}
//*********************************************************************************
// tbx_sl_key_count - Returns the number of keys in the skiplist
//*********************************************************************************

int tbx_sl_key_count(tbx_sl_t *sl)
{
    return(sl->n_keys);
}


//*********************************************************************************
// skiplist_element_count - Returns the number of elements in the skiplist
//*********************************************************************************

int skiplist_element_count(tbx_sl_t *sl)
{
    return(sl->n_ele);
}
//*********************************************************************************
// tbx_sl_empty - Empties the skiplist of keys but leaves the head node
//*********************************************************************************

void tbx_sl_empty(tbx_sl_t *sl)
{
    tbx_sl_node_t *sn, *sn2;

    log_printf(15, "sl=%p\n", sl);

    //** Reset a few things
    sl->n_keys = 0;
    sl->n_ele = 0;
    sl->current_max = 0;

    //**Blank the head node
    sn = sl->head;
    sn2 = sn->next[0];
    memset(sn->next, 0, sizeof(tbx_sl_node_t *)*(sl->max_levels));

    //** and delete everything else
    sn = sn2;
    while (sn != NULL) {
        sn2 = sn;
        sn = sn->next[0];
        destroy_skiplist_node(sl, sn2);
    }

    return;
}

//*********************************************************************************
// get_random_level - Returns the nodes random level
//*********************************************************************************

unsigned int get_random_level(unsigned int max_level, double p, unsigned int current_max)
{
    unsigned int level = 0;
    double r;

    max_level--;
    r = RAND_MAX+1.0;
    r = (1.0*rand()) / r;
    while ((r < p) && (level < max_level)) {
        r = RAND_MAX+1.0;
        r = (1.0*rand()) / r;
        level++;
    }

    if (level > current_max) level = current_max+1;
    return(level);
}

//*********************************************************************************
// find_key_compare - Finds the key or the nearest insertion point using the supplied
//    comparison routine.
//*********************************************************************************

int find_key_compare(tbx_sl_t *sl, tbx_sl_node_t **ptr, tbx_sl_key_t *key, tbx_sl_compare_t *compare, int fixed_cmp)
{
    int cmp, i;
    tbx_sl_node_t *sn;

    cmp = -1;
    sn = sl->head;
    log_printf(15, "find_key: start head=%p\n", sn);
    for (i=sl->current_max; i>=0; i--) {
        cmp = -1;
        while ((cmp < 0) && (sn->next[i] != NULL)) {
            cmp = (key == NULL) ? fixed_cmp : compare->fn(compare->arg, sn->next[i]->key, key);
            log_printf(15, "find_key: -->ptr[%d]->next=%p cmp=%d\n", i,sn->next[i], cmp);
            if (cmp < 0) sn = sn->next[i];
        }

        log_printf(15, "find_key: ptr[%d]=%p\n", i,sn);
        ptr[i] = sn;
    }

    return(cmp);
}


//*********************************************************************************
// tbx_sl_first_key - Returns the 1st key in the list, or NULL if it's empty
//*********************************************************************************

tbx_sl_key_t *tbx_sl_first_key(tbx_sl_t *sl)
{
    tbx_sl_node_t *ptr[SKIPLIST_MAX_LEVEL];
    if (sl->n_keys <= 0) return(NULL);

    memset(ptr, 0, sizeof(ptr));
    find_key(sl, ptr, NULL, 1);
    return(ptr[0]->next[0]->key);
}

//*********************************************************************************
// tbx_sl_key_last - Returns the last key in the list, or NULL if it's empty
//*********************************************************************************

tbx_sl_key_t *tbx_sl_key_last(tbx_sl_t *sl)
{
    tbx_sl_node_t *ptr[SKIPLIST_MAX_LEVEL];
    if (sl->n_keys <= 0) return(NULL);

    memset(ptr, 0, sizeof(ptr));
    find_key(sl, ptr, NULL, -1);
    return(ptr[0]->key);
}

//*********************************************************************************
//  pos_tbx_sl_insert - Inserts a new node to the skiplist at the position ptr holds,
//    the node before it at each level, and returns the new node
//*********************************************************************************

tbx_sl_node_t *pos_tbx_sl_insert(tbx_sl_t *sl, tbx_sl_node_t **ptr, tbx_sl_key_t *key, tbx_sl_data_t *data)
{
    tbx_sl_node_t *sn2;
    unsigned int level, i;

    //** New node has to be inserted
    level = get_random_level(sl->max_levels, sl->p, sl->current_max);
    sn2 = create_skiplist_node(level);

    log_printf(15, "pos_tbx_sl_insert: new node.  level=%d\n", level);
    if (level > sl->current_max) {  //** Need to adjust the head to handle the higher levels
        for (i=sl->current_max+1; i<=level; i++) {
            ptr[i] = sl->head;
        }

        sl->current_max = level;
    }

    for (i=0; i<=level; i++) {
        sn2->next[i] = ptr[i]->next[i];
        ptr[i]->next[i] = sn2;
    }

    //** Finally store the data
    sn2->key = sl->dup(key);
    sn2->ele.data = data;

    return(sn2);
}


//*********************************************************************************
// tbx_sl_insert - Inserts the key and data into the skiplist.  A new key is duped.
//    If the key is there and dups aren't allowed its data and key are freed and
//    replaced, the key with a dup of the new one.
//    Returns 0.
//*********************************************************************************

int tbx_sl_insert(tbx_sl_t *sl, tbx_sl_key_t *key, tbx_sl_data_t *data)
{
    int cmp;
    tbx_sl_ele_t *se;
    tbx_sl_node_t *sn;
    tbx_sl_key_t *new_key;
    tbx_sl_node_t *ptr[SKIPLIST_MAX_LEVEL];

    memset(ptr, 0, sizeof(ptr));
    cmp = find_key(sl, ptr, key, 0);
    if (cmp == 0) {  //** Already a node with this value
        sn = ptr[0]->next[0];
        if (sl->allow_dups == 0) {  //** Replace the old data and its key, which may belong to the old data
            //** Dup the new key 1st since it can live in the old data
            new_key = (sn->key != key) ? sl->dup(key) : NULL;
            if (sn->ele.data != data) sl->data_free(sn->ele.data);
            sn->ele.data = data;
            if (sn->key != key) {
                sl->key_free(sn->key);
                sn->key = new_key;
            }
        } else {
            se = create_skiplist_ele();
            se->data = data;
            se->next = sn->ele.next;
            sn->ele.next = se;
            sl->n_ele++;
        }

        return(0);
    }

    sl->n_keys++;
    sl->n_ele++;
    pos_tbx_sl_insert(sl, ptr, key, data);

    return(0);
}


//*********************************************************************************
// tbx_sl_remove - Removes an element from the skiplist and frees its data.
//     If data == NULL then all elements for the matching key are removed.
//     Otherwise only the element matching the data pointer is removed.
//     Returns 0, 1 if the key isn't there, or 2 if the data isn't under it.
//*********************************************************************************

int tbx_sl_remove(tbx_sl_t *sl, tbx_sl_key_t *key, tbx_sl_data_t *data)
{
    tbx_sl_node_t *ptr[SKIPLIST_MAX_LEVEL];
    tbx_sl_node_t *sn2;
    tbx_sl_ele_t *se, *se2, *prev;
    int cmp, empty_node, found;
    unsigned int i;

    found = 0;
    empty_node = 0;
    memset(ptr, 0, sizeof(ptr));
    cmp = find_key(sl, ptr, key, 0);

    if (cmp != 0) {
        return(1);    //** No match so return
    }

    log_printf(15, "tbx_sl_remove: list=%p\n", sl);

    se = &(ptr[0]->next[0]->ele);
    if (data == NULL) {  //** Free all the data blocks
        found = 1;
        sl->n_ele--;
        if (se->data != NULL) { sl->data_free(se->data); se->data = NULL; }
        se2 = se;
        se = se->next;
        se2->next = NULL;
        while (se != NULL) {
            sl->n_ele--;
            sl->data_free(se->data);
            se2 = se;
            se = se->next;
            tbx_free(se2);
        }

        empty_node = 1;
    } else {  //** Just free the block in question
        if (se->data == data) {   //** Head element is a match
            found = 1;
            sl->n_ele--;
            if (se->data != NULL) {
                sl->data_free(se->data);
            }
            se->data = NULL;
            if (se->next != NULL) {
                se2 = se->next;
                se->data = se2->data;
                se->next = se2->next;
                tbx_free(se2);
            } else {
                empty_node = 1;
            }
        } else {  //** Have to scan the list for a match
            prev = se;
            se = se->next;
            while ((se != NULL) && (found == 0)) {
                if (se->data == data) {
                    found = 1;
                    sl->n_ele--;
                    if (se->data != NULL) sl->data_free(se->data);
                    se2 = se->next;
                    prev->next = se2;
                    tbx_free(se);
                } else {
                    prev = se;
                    se = se->next;
                }
            }
        }

    }

    if (empty_node == 1) {
        sn2 = ptr[0]->next[0];
        for (i=0; i<=sn2->level; i++) {
            ptr[i]->next[i] = sn2->next[i];
        }

        if (sn2->level == sl->current_max) {
            i = sl->current_max;
            while ((i>0) && (sl->head->next[i] == NULL)) {
                i--;
            }
            sl->current_max = i;
        }

        sl->n_keys--;
        destroy_skiplist_node(sl, sn2);
    }

    found = (found == 1) ? 0 : 2;
    return(found);
}


//*********************************************************************************
//  tbx_sl_iter_search_compare - Returns an iterator starting at the requested key.
//     If it's not there round_mode 0 starts at the next bigger key and -1 at the
//     next smaller one.  Below -1 it always starts at the next smaller key.  With
//     no key to start at the iterator is empty.  If key == NULL then it starts at
//     the 1st key.
//*********************************************************************************

tbx_sl_iter_t tbx_sl_iter_search_compare(tbx_sl_t *sl, tbx_sl_key_t *key, tbx_sl_compare_t *compare, int round_mode)
{
    tbx_sl_iter_t it;
    int cmp;

    it.sl = sl;
    it.ele = NULL;
    it.curr = NULL;
    it.prev = NULL;
    it.sn = NULL;
    it.compare = compare;
    memset(it.ptr, 0, sizeof(it.ptr));
    cmp = find_key_compare(sl, it.ptr, key, compare, 0);
    log_printf(15, "it.ptr->next=%p\n", it.ptr[0]->next[0]);

    if ((round_mode < -1) || ((round_mode < 0) && (cmp != 0))) {
        if (it.ptr[0] != sl->head) {  //** The head isn't a key, so if it's all there is there's nothing smaller
            it.sn = it.ptr[0];
            it.ele = &(it.sn->ele);

            //** ptr has to hold the nodes before the one it starts at for tbx_sl_iter_remove().  Keys are unique
            //** with the list's own compare so this finds them.
            find_key_compare(sl, it.ptr, it.sn->key, sl->compare, 0);
        }
    } else {
        if (it.ptr[0]->next[0] != NULL) {
            it.sn = it.ptr[0]->next[0];
            it.ele = &(it.sn->ele);
        }
    }

    log_printf(15, "it.sn=%p\n", it.sn);

    return(it);
}


//*********************************************************************************
// tbx_sl_iter_new - Creates an iterator
//*********************************************************************************

tbx_sl_iter_t *tbx_sl_iter_new()
{
    tbx_sl_iter_t *it;

    tbx_type_malloc_clear(it, tbx_sl_iter_t, 1);
    return(it);
}

//*********************************************************************************
//  tbx_sl_iter_search_compare_init - Initializes an iterator
//*********************************************************************************

void tbx_sl_iter_search_compare_init(tbx_sl_iter_t *it, tbx_sl_t *sl, tbx_sl_key_t *key, tbx_sl_compare_t *compare, int round_mode)
{
    *it = tbx_sl_iter_search_compare(sl, key, compare, round_mode);
}

//*********************************************************************************
//  tbx_sl_iter_search_init - Initializes an iterator using the SkipList compare function
//*********************************************************************************

void tbx_sl_iter_search_init(tbx_sl_iter_t *it, tbx_sl_t *sl, tbx_sl_key_t *key, int round_mode)
{
    *it = tbx_sl_iter_search_compare(sl, key, sl->compare, round_mode);
}

//*********************************************************************************
// tbx_sl_iter_del - Destroys the iterator
//*********************************************************************************

void tbx_sl_iter_del(tbx_sl_iter_t *it)
{
    if (it) {
        tbx_free(it);
    }
}

//*********************************************************************************
// tbx_sl_search_compare - Just returns the 1st matching data element
//*********************************************************************************

tbx_sl_data_t *tbx_sl_search_compare(tbx_sl_t *sl, tbx_sl_key_t *key, tbx_sl_compare_t *compare)
{
    tbx_sl_data_t *data;
    int cmp;
    tbx_sl_iter_t it = tbx_sl_iter_search_compare(sl, key, compare, 0);

    data = NULL;
    if (it.sn != NULL) {
        cmp = compare->fn(compare->arg, it.sn->key, key);
        if (cmp == 0) {
            data = it.sn->ele.data;
        }
    }

    return(data);
}


//*********************************************************************************
// tbx_sl_next - Returns the next key/data pair.  Returns 0, or 1 at the end.
//*********************************************************************************

int tbx_sl_next(tbx_sl_iter_t *it, tbx_sl_key_t **nkey, tbx_sl_data_t **ndata)
{
    unsigned int i;
    tbx_sl_node_t *sn2;

    if (it->ele == NULL) { //** Nothing left for this key so skip to the next one
        if (it->sn == NULL) {
            it->curr = NULL;
            *nkey = NULL;
            *ndata = NULL;
            log_printf(15, "tbx_sl_next: it->ele = NULL\n");
            return(1);
        }

        sn2 = it->sn;
        it->sn = it->sn->next[0];
        if (it->sn != NULL) {
            log_printf(15, "tbx_sl_next: next sn it->sn->level=%d\n", it->sn->level);

            //** The node I left is the one before the new one at each of its levels
            it->ele = &(it->sn->ele);
            for (i=0; i<=sn2->level; i++) it->ptr[i] = sn2;
        } else {
            it->curr = NULL;
            *nkey = NULL;
            *ndata = NULL;
            log_printf(15, "tbx_sl_next: it->sn = NULL\n");
            return(1);
        }
    }

    //** Get the next element
    *nkey = it->sn->key;
    *ndata = it->ele->data;
    log_printf(15, "tbx_sl_next: OK level=%d ptr=%p\n", it->sn->level, it->sn);

    //** and inc the pointers.  If the current element was removed the one before it is still prev.
    if (it->curr != NULL) it->prev = it->curr;
    it->curr = it->ele;
    it->ele = it->ele->next;

    return(0);
}


//*********************************************************************************
// tbx_sl_iter_remove - Removes the element tbx_sl_next() last returned and frees its
//     data.  The iterator goes on with the element after it.  Returns 0, or 1 if
//     there's no element to remove.
//*********************************************************************************

int tbx_sl_iter_remove(tbx_sl_iter_t *it)
{
    int empty_node;
    unsigned int i;
    tbx_sl_ele_t *se;
    tbx_sl_node_t *sn2;

    if (it->curr == NULL) return(1);

    empty_node = 0;
    if (it->curr == &(it->sn->ele)) { //** Deleting the initial node
        if (it->sn->ele.next != NULL) {  //** Free its data and move the 2nd element up in its place
            se = it->sn->ele.next;
            if (it->sn->ele.data != NULL) it->sl->data_free(it->sn->ele.data);
            it->sn->ele.data = se->data;
            it->sn->ele.next = se->next;
            it->sl->n_ele--;
            tbx_free(se);

            it->ele = &(it->sn->ele);  //** That's the next one
        } else {
            empty_node = 1;  //** The node goes, and its data is freed with it
        }
    } else {  //** Normal deletion
        it->prev->next = it->curr->next;
        it->sl->n_ele--;
        if (it->curr->data != NULL) it->sl->data_free(it->curr->data);
        tbx_free(it->curr);
    }


    //** Now see if we contract the list and remove the node
    if (empty_node == 1) {
        sn2 = it->sn;
        for (i=0; i<=sn2->level; i++) {
            it->ptr[i]->next[i] = sn2->next[i];
        }

        if (sn2->level == it->sl->current_max) {
            i = it->sl->current_max;
            while ((i>0) && (it->sl->head->next[i] == NULL)) {
                i--;
            }
            it->sl->current_max = i;
        }

        it->sl->n_keys--;
        it->sl->n_ele--;
        destroy_skiplist_node(it->sl, sn2);

        //** Advance the iterator.  ptr still holds the nodes before the next one.
        it->sn = it->ptr[0]->next[0];
        it->ele = (it->sn != NULL) ? &(it->sn->ele) : NULL;
        it->prev = NULL;
    }

    it->curr = NULL;

    return(0);
}

