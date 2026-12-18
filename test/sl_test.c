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

#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <apr_general.h>
#include <tbx/skiplist.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>

//** Checks the skiplists in src/toolbox/skiplist.c, with no server.  Removing through an iterator: after it's
//** moved past the 1st key, of the last key, twice in a row within a key, and of a key's 1st element, with which
//** data gets freed.  Rounding down from below every key and removing from a rounded down iterator, and
//** tbx_sl_new().  Replacing a key's data in a list without dups: keys owned by the data, copied keys, keys the
//** list frees that are also the data, the same pointer again, and a key that lives in the old data.  Then
//** random operations checked against a plain model, for a list with dups, one without and removals while
//** iterating.  Every data free is counted, so a wrong, missing or 2nd free is caught, and ASAN catches any use
//** of freed memory.  Prints "  WRONG  ..." for each failed check, then RESULT: PASS|FAIL (n wrong of N).  It
//** takes a few seconds.  Give part names to run only those.

static int n_checks = 0;
static int n_wrong = 0;

//** Every int data element holds its id.  _data_free() counts the frees of each one.
#define ID_MAX (1<<20)
static int *n_freed_id;
static int n_freed = 0;
static int next_id = 0;

//** For the models: keeps the 1st thing that went wrong in err and fails the model
#define MODEL_FAIL(...) do { if (ret == 0) snprintf(err, nerr, __VA_ARGS__); ret = -1; } while (0)

//*******************************************************************************
// check - Counts the check and prints it if it failed
//*******************************************************************************

static void check(int ok, const char *fmt, ...)
{
    va_list args;

    n_checks++;
    if (ok) return;

    n_wrong++;
    printf("  WRONG  ");
    va_start(args, fmt);
    vprintf(fmt, args);
    va_end(args);
    printf("\n");
}

//*******************************************************************************
//  Data, keys and lists
//*******************************************************************************

static void _data_free(tbx_sl_data_t *data)
{
    int id = *(int *)data;

    if ((id >= 0) && (id < ID_MAX)) n_freed_id[id]++;
    n_freed++;
    tbx_free(data);
}

static int *_data_new()
{
    int *d;

    if (next_id >= ID_MAX) {  //** Its frees couldn't be counted
        printf("  WRONG  more than %d data elements were made\n", ID_MAX);
        abort();
    }
    tbx_type_malloc(d, int, 1);
    *d = next_id++;
    return(d);
}

static tbx_sl_key_t *_int_dup(tbx_sl_key_t *key)
{
    int *k;

    tbx_type_malloc(k, int, 1);
    *k = *(int *)key;
    return(k);
}

//** A list of int keys it copies, and int data whose frees are counted
static tbx_sl_t *_int_list(int allow_dups)
{
    return(tbx_sl_new_full(12, 0.5, allow_dups, &tbx_sl_compare_int, _int_dup, tbx_sl_free_simple, _data_free));
}

//** Data that owns its string key, like the RID table's entries
typedef struct {
    char *key;
    int id;
} ent_t;

static int n_ent_freed = 0;

static void _ent_free(tbx_sl_data_t *data)
{
    ent_t *e = (ent_t *)data;

    n_ent_freed++;
    tbx_free(e->key);
    tbx_free(e);
}

static ent_t *_ent_new(const char *key, int id)
{
    ent_t *e;

    tbx_type_malloc(e, ent_t, 1);
    e->key = tbx_stk_strdup(key);
    e->id = id;
    return(e);
}

//*******************************************************************************
// _list_str - Prints an int list as "key/data ..." with each data id less base
//*******************************************************************************

static char *_list_str(tbx_sl_t *sl, int base, char *buf, int nbuf)
{
    tbx_sl_iter_t *it = tbx_sl_iter_new();
    int *k, *d, used, n;

    buf[0] = '\0';
    used = n = 0;
    tbx_sl_iter_search_init(it, sl, NULL, 0);
    while ((used < nbuf - 32) && (tbx_sl_next(it, (tbx_sl_key_t **)&k, (tbx_sl_data_t **)&d) == 0)) {
        used += snprintf(buf + used, nbuf - used, "%s%d/%d", ((n++ > 0) ? " " : ""), *k, *d - base);
    }
    tbx_sl_iter_del(it);
    return(buf);
}

//*******************************************************************************
// _list_count - Returns the number of elements in the list
//*******************************************************************************

static int _list_count(tbx_sl_t *sl)
{
    tbx_sl_iter_t *it = tbx_sl_iter_new();
    tbx_sl_key_t *k;
    tbx_sl_data_t *d;
    int n = 0;

    tbx_sl_iter_search_init(it, sl, NULL, 0);
    while (tbx_sl_next(it, &k, &d) == 0) n++;
    tbx_sl_iter_del(it);
    return(n);
}

//*******************************************************************************
// _next - Returns the next key from the iterator, -1 at the end or -2 if it gave a NULL key or data, and its
//     data id less base in *id
//*******************************************************************************

static int _next(tbx_sl_iter_t *it, int base, int *id)
{
    int *k, *d;

    *id = -1;
    if (tbx_sl_next(it, (tbx_sl_key_t **)&k, (tbx_sl_data_t **)&d) != 0) return(-1);
    if ((k == NULL) || (d == NULL)) return(-2);
    *id = *d - base;
    return(*k);
}

//*******************************************************************************
// _int_keys - Makes a list without dups holding the keys 10, 20, ... 10*n with data ids base+0, base+1, ...
//*******************************************************************************

static tbx_sl_t *_int_keys(int n, int *base)
{
    tbx_sl_t *sl = _int_list(0);
    int i, k;

    *base = next_id;
    for (i=1; i<=n; i++) {
        k = 10*i;
        tbx_sl_insert(sl, &k, _data_new());
    }
    return(sl);
}

//*******************************************************************************
//  The iterator and tbx_sl_new() checks
//*******************************************************************************

static void check_new()
{
    tbx_sl_t *sl = tbx_sl_new();
    int k = 5, v = 7;

    check(sl != NULL, "new: tbx_sl_new() returned NULL");
    if (sl == NULL) return;
    tbx_sl_insert(sl, &k, &v);
    check(tbx_sl_search_compare(sl, &k, &tbx_sl_compare_int) == &v, "new: tbx_sl_new()'s list can't find what went in");
    tbx_sl_del(sl);
}

//** Remove the 5th of 20 keys while iterating from the 1st
static void check_advance()
{
    tbx_sl_iter_t *it = tbx_sl_iter_new();
    char buf[1024], want[1024];
    int base, i, k, id, rc, used;
    tbx_sl_t *sl = _int_keys(20, &base);

    tbx_sl_iter_search_init(it, sl, NULL, 0);
    for (i=0; i<5; i++) k = _next(it, base, &id);
    rc = tbx_sl_iter_remove(it);
    k = _next(it, base, &id);
    check((rc == 0) && (k == 60) && (n_freed_id[base+4] == 1), "advance: removing key 50 gave %d, then key %d came next, its data freed %d times", rc, k, n_freed_id[base+4]);
    for (used=0, i=0; i<20; i++) if (i != 4) used += snprintf(want + used, sizeof(want) - used, "%s%d/%d", ((used > 0) ? " " : ""), 10*(i+1), i);
    _list_str(sl, base, buf, sizeof(buf));
    check((strcmp(buf, want) == 0) && (tbx_sl_key_count(sl) == 19), "advance: the list is \"%s\" with %d keys after removing key 50", buf, tbx_sl_key_count(sl));
    tbx_sl_iter_del(it);
    tbx_sl_del(sl);
}

//** Remove the last key, then ask for the next one
static void check_last()
{
    tbx_sl_iter_t *it = tbx_sl_iter_new();
    char buf[256];
    int base, k, id, rc;
    tbx_sl_t *sl = _int_keys(3, &base);

    k = 30;
    tbx_sl_iter_search_init(it, sl, &k, 0);
    k = _next(it, base, &id);
    rc = tbx_sl_iter_remove(it);
    k = _next(it, base, &id);
    _list_str(sl, base, buf, sizeof(buf));
    check((rc == 0) && (k == -1) && (n_freed_id[base+2] == 1) && (strcmp(buf, "10/0 20/1") == 0) && (tbx_sl_key_count(sl) == 2),
        "last: removing the last key gave %d, the next gave key %d, its data was freed %d times and the list is \"%s\"", rc, k, n_freed_id[base+2], buf);
    tbx_sl_iter_del(it);
    tbx_sl_del(sl);
}

//** A key with 4 elements: remove the 2 after its 1st one in a row.  They're kept as 0, 3, 2, 1.
static void check_dups()
{
    tbx_sl_iter_t *it = tbx_sl_iter_new();
    tbx_sl_t *sl = _int_list(1);
    char buf[256];
    int base, i, k, id[4], rc[2];

    base = next_id;
    k = 10;
    for (i=0; i<4; i++) tbx_sl_insert(sl, &k, _data_new());
    tbx_sl_iter_search_init(it, sl, NULL, 0);
    _next(it, base, &id[0]);
    for (i=0; i<2; i++) {
        _next(it, base, &id[i+1]);
        rc[i] = tbx_sl_iter_remove(it);
    }
    _next(it, base, &id[3]);
    _list_str(sl, base, buf, sizeof(buf));
    check((rc[0] == 0) && (rc[1] == 0) && (id[1] == 3) && (id[2] == 2) && (id[3] == 1) && (n_freed_id[base+3] == 1) && (n_freed_id[base+2] == 1) &&
          (n_freed_id[base] == 0) && (n_freed_id[base+1] == 0) && (strcmp(buf, "10/0 10/1") == 0) && (tbx_sl_key_count(sl) == 1),
        "dups: removing elements %d and %d gave %d and %d, %d came next and the list is \"%s\"", id[1], id[2], rc[0], rc[1], id[3], buf);
    tbx_sl_iter_del(it);
    tbx_sl_del(sl);
}

//** A key with 2 elements: remove its 1st one, then the other, which is then its only one
static void check_headdup()
{
    tbx_sl_iter_t *it = tbx_sl_iter_new();
    tbx_sl_t *sl = _int_list(1);
    char buf[256];
    int base, i, k, id, rc;

    base = next_id;
    k = 10;
    for (i=0; i<2; i++) tbx_sl_insert(sl, &k, _data_new());
    tbx_sl_iter_search_init(it, sl, NULL, 0);
    _next(it, base, &id);
    rc = tbx_sl_iter_remove(it);
    k = _next(it, base, &id);
    _list_str(sl, base, buf, sizeof(buf));
    check((rc == 0) && (n_freed_id[base] == 1) && (n_freed_id[base+1] == 0) && (k == 10) && (id == 1) && (strcmp(buf, "10/1") == 0),
        "headdup: removing a key's 1st element gave %d, freed the 1st %d times and the 2nd %d times, then %d came next and the list is \"%s\"", rc, n_freed_id[base], n_freed_id[base+1], id, buf);
    rc = tbx_sl_iter_remove(it);
    k = _next(it, base, &id);
    check((rc == 0) && (n_freed_id[base+1] == 1) && (k == -1) && (tbx_sl_key_count(sl) == 0) && (tbx_sl_first_key(sl) == NULL),
        "headdup: removing a key's only element gave %d, freed it %d times, the next gave key %d and %d keys are left", rc, n_freed_id[base+1], k, tbx_sl_key_count(sl));
    tbx_sl_iter_del(it);
    tbx_sl_del(sl);
}

//** Round down in 10, 20, 30 from below every key, between keys, on a key and past them all, then remove
static void check_rounddown()
{
    tbx_sl_iter_t *it = tbx_sl_iter_new();
    char buf[256];
    int base, i, k, id, rc;
    tbx_sl_t *sl = _int_keys(3, &base);
    int from[5] = { 5, 25, 20, 20, 35 };
    int mode[5] = { -1, -1, -1, -2, -1 };
    int want[5] = { -1, 20, 20, 10, 30 };

    for (i=0; i<5; i++) {
        k = from[i];
        tbx_sl_iter_search_init(it, sl, &k, mode[i]);
        k = _next(it, base, &id);
        check(k == want[i], "rounddown: from %d with round_mode %d the 1st key was %d, wanted %d (-1 is none, -2 a NULL key)", from[i], mode[i], k, want[i]);
    }

    k = 25;
    tbx_sl_iter_search_init(it, sl, &k, -1);
    _next(it, base, &id);
    rc = tbx_sl_iter_remove(it);
    k = _next(it, base, &id);
    _list_str(sl, base, buf, sizeof(buf));
    check((rc == 0) && (k == 30) && (n_freed_id[base+1] == 1) && (strcmp(buf, "10/0 30/2") == 0) && (tbx_sl_key_count(sl) == 2),
        "rounddown: removing key 20 rounded down to from 25 gave %d, then key %d came next and the list is \"%s\"", rc, k, buf);
    tbx_sl_iter_del(it);
    tbx_sl_del(sl);
}

//*******************************************************************************
//  Replacing a key's data in a list without dups
//*******************************************************************************

//** Keys owned by the data, with no dup or key free, like rs/simple.c's RID table
static void check_replace_owned()
{
    tbx_sl_t *sl = tbx_sl_new_full(10, 0.5, 0, &tbx_sl_compare_strcmp, NULL, NULL, _ent_free);
    ent_t *a = _ent_new("rid-1", 1), *b = _ent_new("rid-1", 2), *c = _ent_new("rid-2", 3), *e;
    int before = n_ent_freed;

    tbx_sl_insert(sl, a->key, a);
    tbx_sl_insert(sl, b->key, b);   //** Frees a and its key
    tbx_sl_insert(sl, c->key, c);   //** Compares against the key rid-1 is kept under
    e = tbx_sl_search_compare(sl, "rid-1", &tbx_sl_compare_strcmp);
    check((e == b) && (n_ent_freed == before + 1) && (tbx_sl_first_key(sl) == b->key), "replace_owned: rid-1 gave entry %d after %d frees", (e ? e->id : -1), n_ent_freed - before);
    tbx_sl_insert(sl, b->key, b);   //** The same pointer again
    e = tbx_sl_search_compare(sl, "rid-1", &tbx_sl_compare_strcmp);
    check((e == b) && (n_ent_freed == before + 1), "replace_owned: inserting the same entry again gave entry %d after %d frees", (e ? e->id : -1), n_ent_freed - before);
    tbx_sl_del(sl);
    check(n_ent_freed == before + 3, "replace_owned: %d frees in all, wanted 3", n_ent_freed - before);
}

//** Keys the list copies
static void check_replace_copied()
{
    tbx_sl_t *sl = tbx_sl_new_full(10, 0.5, 0, &tbx_sl_compare_strcmp, tbx_sl_dup_string, tbx_sl_free_simple, _data_free);
    char k1[] = "abc", k2[] = "abc";
    int *d1 = _data_new(), *d2 = _data_new(), id1 = *d1, *d;
    char *key;

    tbx_sl_insert(sl, k1, d1);
    tbx_sl_insert(sl, k2, d2);
    strcpy(k1, "zzz");
    strcpy(k2, "zzz");
    d = tbx_sl_search_compare(sl, "abc", &tbx_sl_compare_strcmp);
    key = tbx_sl_first_key(sl);
    check((d == d2) && (n_freed_id[id1] == 1) && key && (key != k1) && (key != k2) && (strcmp(key, "abc") == 0),
        "replace_copied: abc gave %p (the new data is %p), the old data was freed %d times and the key is %s", (void *)d, (void *)d2, n_freed_id[id1], (key ? key : "NULL"));
    tbx_sl_del(sl);
}

//** Keys the list frees that are also the data, like lio_inspect's segment index.  LeakSanitizer catches a lost key.
static void check_replace_listfree()
{
    tbx_sl_t *sl = tbx_sl_new_full(10, 0.5, 0, &tbx_sl_compare_strcmp, NULL, tbx_sl_free_simple, NULL);
    char *s1 = tbx_stk_strdup("seg"), *s2 = tbx_stk_strdup("seg");

    tbx_sl_insert(sl, s1, s1);
    tbx_sl_insert(sl, s2, s2);    //** s1 is freed as the old key
    check((tbx_sl_search_compare(sl, "seg", &tbx_sl_compare_strcmp) == s2) && (tbx_sl_first_key(sl) == s2), "replace_listfree: the 2nd string didn't replace the 1st");
    tbx_sl_insert(sl, s2, s2);    //** The same pointer again
    check((tbx_sl_search_compare(sl, "seg", &tbx_sl_compare_strcmp) == s2) && (tbx_sl_first_key(sl) == s2), "replace_listfree: inserting the same string again changed it");
    tbx_sl_del(sl);
}

//** Copied keys, with the replacing insert passing the key in the data it replaces
static void check_replace_olddata()
{
    tbx_sl_t *sl = tbx_sl_new_full(10, 0.5, 0, &tbx_sl_compare_strcmp, tbx_sl_dup_string, tbx_sl_free_simple, _ent_free);
    ent_t *a = _ent_new("rid-1", 1), *b = _ent_new("rid-1", 2), *e;
    int before = n_ent_freed;

    tbx_sl_insert(sl, a->key, a);
    tbx_sl_insert(sl, a->key, b);
    e = tbx_sl_search_compare(sl, "rid-1", &tbx_sl_compare_strcmp);
    check((e == b) && (n_ent_freed == before + 1), "replace_olddata: rid-1 gave entry %d after %d frees", (e ? e->id : -1), n_ent_freed - before);
    tbx_sl_del(sl);
}

//*******************************************************************************
// _model_dups - Random inserts, removes of one element or a whole key, searches and iterations from a key on a
//     list with dups, checked against an array of key/data pairs, then the counts and the 1st and last keys.
//     Returns 0, or -1 with the 1st thing that went wrong in err.
//*******************************************************************************

#define MD_KEYS 60
#define MD_MAX  400

static int _model_dups(int nops, char *err, int nerr)
{
    tbx_sl_t *sl = _int_list(1);
    tbx_sl_iter_t *it = tbx_sl_iter_new();
    int mkey[MD_MAX], *mdata[MD_MAX], seen[MD_MAX];
    int op, r, k, i, j, n, rc, before, last, nm, nkeys, lo, hi, ret;
    int *pk, *pd, *pl;

    nm = ret = 0;
    for (i=0; i<MD_MAX; i++) seen[i] = -1;
    for (op=0; (op<nops) && (ret == 0); op++) {
        r = random() % 10;
        k = random() % MD_KEYS;
        before = n_freed;
        if ((r < 4) && (nm < MD_MAX)) {   //** Insert
            mdata[nm] = _data_new();
            mkey[nm] = k;
            tbx_sl_insert(sl, &k, mdata[nm]);
            nm++;
        } else if ((r < 6) && (nm > 0)) { //** Remove one element by its data
            i = random() % nm;
            rc = tbx_sl_remove(sl, &mkey[i], mdata[i]);
            if ((rc != 0) || (n_freed != before + 1)) MODEL_FAIL("op %d: removing an element of key %d gave %d and %d frees", op, mkey[i], rc, n_freed - before);
            mkey[i] = mkey[nm-1];
            mdata[i] = mdata[nm-1];
            nm--;
        } else if (r < 7) {               //** Remove a whole key
            for (n=0, i=0; i<nm; i++) if (mkey[i] == k) n++;
            rc = tbx_sl_remove(sl, &k, NULL);
            if ((rc != ((n > 0) ? 0 : 1)) || (n_freed != before + n)) MODEL_FAIL("op %d: removing key %d with %d elements gave %d and %d frees", op, k, n, rc, n_freed - before);
            for (i=0; i<nm; ) {
                if (mkey[i] == k) {
                    mkey[i] = mkey[nm-1];
                    mdata[i] = mdata[nm-1];
                    nm--;
                } else {
                    i++;
                }
            }
        } else if (r < 8) {               //** Search
            pd = tbx_sl_search_compare(sl, &k, &tbx_sl_compare_int);
            for (n=0, j=0, i=0; i<nm; i++) {
                if (mkey[i] == k) {
                    n++;
                    if (mdata[i] == pd) j++;
                }
            }
            if ((n == 0) ? (pd != NULL) : (j == 0)) MODEL_FAIL("op %d: searching for key %d with %d elements gave %p, not one of them", op, k, n, (void *)pd);
        } else {                          //** Iterate from k, then check the counts and the 1st and last keys
            tbx_sl_iter_search_init(it, sl, &k, 0);
            last = -1;
            n = 0;
            while (tbx_sl_next(it, (tbx_sl_key_t **)&pk, (tbx_sl_data_t **)&pd) == 0) {
                for (i=0; i<nm; i++) if ((mkey[i] == *pk) && (mdata[i] == pd)) break;
                if ((*pk < k) || (*pk < last) || (i == nm) || (seen[i] == op)) {
                    MODEL_FAIL("op %d: iterating from %d gave key %d after %d, %s", op, k, *pk, last, ((i == nm) ? "with data not under it" : "or it came twice"));
                    break;
                }
                seen[i] = op;
                last = *pk;
                n++;
            }
            for (j=0, i=0; i<nm; i++) if (mkey[i] >= k) j++;
            if (n != j) MODEL_FAIL("op %d: iterating from %d gave %d elements, wanted %d", op, k, n, j);

            lo = INT_MAX; hi = -1;
            for (i=0; i<nm; i++) {
                if (mkey[i] < lo) lo = mkey[i];
                if (mkey[i] > hi) hi = mkey[i];
            }
            for (nkeys=0, j=0; j<MD_KEYS; j++) {
                for (i=0; i<nm; i++) if (mkey[i] == j) break;
                if (i < nm) nkeys++;
            }
            n = _list_count(sl);
            if ((tbx_sl_key_count(sl) != nkeys) || (n != nm)) MODEL_FAIL("op %d: %d keys and %d elements, wanted %d and %d", op, tbx_sl_key_count(sl), n, nkeys, nm);
            pk = tbx_sl_first_key(sl);
            pl = tbx_sl_key_last(sl);
            if (nm == 0) {
                if (pk || pl) MODEL_FAIL("op %d: an empty list has a 1st or last key", op);
            } else if ((pk == NULL) || (pl == NULL) || (*pk != lo) || (*pl != hi)) {
                MODEL_FAIL("op %d: the 1st and last keys are %d and %d, wanted %d and %d", op, (pk ? *pk : -1), (pl ? *pl : -1), lo, hi);
            }
        }
    }

    tbx_sl_iter_del(it);
    before = n_freed;
    tbx_sl_del(sl);
    if (n_freed != before + nm) MODEL_FAIL("deleting the list freed %d of its %d elements", n_freed - before, nm);
    return(ret);
}

//*******************************************************************************
// _model_nodups - Random inserts (replacing the data, sometimes with the same data again), removes, searches and
//     iterations from a key on a list without dups, checked against an array of each key's data.  Returns 0, or
//     -1 with the 1st thing that went wrong in err.
//*******************************************************************************

#define MN_KEYS 80

static int _model_nodups(int nops, char *err, int nerr)
{
    tbx_sl_t *sl = _int_list(0);
    tbx_sl_iter_t *it = tbx_sl_iter_new();
    int *mdata[MN_KEYS], *d, *pk, *pd;
    int op, r, k, i, n, rc, before, want, nkeys, ret;

    ret = 0;
    memset(mdata, 0, sizeof(mdata));
    for (op=0; (op<nops) && (ret == 0); op++) {
        r = random() % 10;
        k = random() % MN_KEYS;
        before = n_freed;
        if (r < 4) {          //** Insert
            d = ((mdata[k] != NULL) && ((random() % 4) == 0)) ? mdata[k] : _data_new();
            want = ((mdata[k] != NULL) && (mdata[k] != d)) ? 1 : 0;
            tbx_sl_insert(sl, &k, d);
            if (n_freed != before + want) MODEL_FAIL("op %d: inserting key %d made %d frees, wanted %d", op, k, n_freed - before, want);
            mdata[k] = d;
        } else if (r < 6) {   //** Remove, by its data or not
            rc = tbx_sl_remove(sl, &k, ((random() % 2) ? mdata[k] : NULL));
            want = (mdata[k] != NULL) ? 1 : 0;
            if ((rc != (1 - want)) || (n_freed != before + want)) MODEL_FAIL("op %d: removing key %d gave %d and %d frees", op, k, rc, n_freed - before);
            mdata[k] = NULL;
        } else if (r < 8) {   //** Search
            pd = tbx_sl_search_compare(sl, &k, &tbx_sl_compare_int);
            if (pd != mdata[k]) MODEL_FAIL("op %d: searching for key %d gave %p, wanted %p", op, k, (void *)pd, (void *)mdata[k]);
        } else {              //** Iterate from k
            tbx_sl_iter_search_init(it, sl, &k, 0);
            i = k;
            while (tbx_sl_next(it, (tbx_sl_key_t **)&pk, (tbx_sl_data_t **)&pd) == 0) {
                while ((i < MN_KEYS) && (mdata[i] == NULL)) i++;
                if ((i >= MN_KEYS) || (*pk != i) || (pd != mdata[i])) {
                    MODEL_FAIL("op %d: iterating from %d gave key %d, wanted %d", op, k, *pk, i);
                    break;
                }
                i++;
            }
            while ((i < MN_KEYS) && (mdata[i] == NULL)) i++;
            if ((ret == 0) && (i < MN_KEYS)) MODEL_FAIL("op %d: iterating from %d stopped before key %d", op, k, i);
            for (nkeys=0, i=0; i<MN_KEYS; i++) if (mdata[i]) nkeys++;
            n = _list_count(sl);
            if ((tbx_sl_key_count(sl) != nkeys) || (n != nkeys)) MODEL_FAIL("op %d: %d keys and %d elements, wanted %d", op, tbx_sl_key_count(sl), n, nkeys);
        }
    }

    tbx_sl_iter_del(it);
    for (nkeys=0, i=0; i<MN_KEYS; i++) if (mdata[i]) nkeys++;
    before = n_freed;
    tbx_sl_del(sl);
    if (n_freed != before + nkeys) MODEL_FAIL("deleting the list freed %d of its %d elements", n_freed - before, nkeys);
    return(ret);
}

//*******************************************************************************
// _model_iter - Rounds of: fill a list with random keys and dups, iterate from a random key rounding up or down,
//     removing random elements through the iterator, then check every element from where it started came once,
//     each removal freed just its own data, and the list and its key count match what's left.  Returns 0, or -1
//     with the 1st thing that went wrong in err.
//*******************************************************************************

#define MI_MAX 300

static int _model_iter(int rounds, char *err, int nerr)
{
    tbx_sl_iter_t *it = tbx_sl_iter_new();
    tbx_sl_t *sl;
    int mkey[MI_MAX], returned[MI_MAX], removed[MI_MAX];
    int round, i, j, n, k, kmax, start, rmode, first, pct, base, id, rc, nrem, nkeys, last, ret;
    int *pk, *pd;

    ret = 0;
    for (round=0; (round<rounds) && (ret == 0); round++) {
        sl = _int_list(1);
        n = 1 + random() % MI_MAX;
        kmax = 1 + random() % 100;
        base = next_id;
        for (i=0; i<n; i++) {
            mkey[i] = random() % kmax;
            tbx_sl_insert(sl, &mkey[i], _data_new());
        }
        memset(returned, 0, sizeof(returned));
        memset(removed, 0, sizeof(removed));
        nrem = 0;

        //** Where it should start
        start = (random() % (kmax + 10)) - 5;
        rmode = (random() % 2) ? 0 : -1;
        first = start;
        if (rmode == -1) {
            first = INT_MAX;
            for (i=0; i<n; i++) {
                if (mkey[i] == start) { first = start; break; }
                if ((mkey[i] < start) && ((first == INT_MAX) || (mkey[i] > first))) first = mkey[i];
            }
        }

        tbx_sl_iter_search_init(it, sl, &start, rmode);
        pct = random() % 101;
        while (tbx_sl_next(it, (tbx_sl_key_t **)&pk, (tbx_sl_data_t **)&pd) == 0) {
            id = *pd;
            i = id - base;
            if ((i < 0) || (i >= n) || returned[i] || (mkey[i] != *pk)) {
                MODEL_FAIL("round %d: iterating from %d (round_mode %d) gave key %d with data %d", round, start, rmode, *pk, i);
                break;
            }
            returned[i] = 1;
            if ((random() % 100) < pct) {
                rc = tbx_sl_iter_remove(it);
                if ((rc != 0) || (n_freed_id[id] != 1)) MODEL_FAIL("round %d: removing element %d gave %d and freed it %d times", round, i, rc, n_freed_id[id]);
                removed[i] = 1;
                nrem++;
            }
        }

        //** Every element from the 1st key on came once, and nothing else was freed
        for (i=0; i<n; i++) {
            if ((mkey[i] >= first) != (returned[i] != 0)) {
                MODEL_FAIL("round %d: element %d with key %d %s from %d (round_mode %d)", round, i, mkey[i], (returned[i] ? "came" : "didn't come"), start, rmode);
                break;
            }
            if ((removed[i] == 0) && (n_freed_id[base+i] != 0)) {
                MODEL_FAIL("round %d: element %d was freed but not removed", round, i);
                break;
            }
        }

        //** The list holds just what's left, in order
        tbx_sl_iter_search_init(it, sl, NULL, 0);
        j = 0;
        last = INT_MIN;
        while (tbx_sl_next(it, (tbx_sl_key_t **)&pk, (tbx_sl_data_t **)&pd) == 0) {
            i = *pd - base;
            if ((i < 0) || (i >= n) || removed[i] || (*pk < last)) {
                MODEL_FAIL("round %d: after the removals the list holds key %d with data %d", round, *pk, i);
                break;
            }
            last = *pk;
            j++;
        }
        for (nkeys=0, k=0; k<kmax; k++) {
            for (i=0; i<n; i++) if ((removed[i] == 0) && (mkey[i] == k)) break;
            if (i < n) nkeys++;
        }
        if ((j != n - nrem) || (tbx_sl_key_count(sl) != nkeys)) MODEL_FAIL("round %d: %d elements and %d keys are left, wanted %d and %d", round, j, tbx_sl_key_count(sl), n - nrem, nkeys);

        tbx_sl_del(sl);
        for (i=0; i<n; i++) {
            if (n_freed_id[base+i] != 1) {
                MODEL_FAIL("round %d: element %d was freed %d times in all", round, i, n_freed_id[base+i]);
                break;
            }
        }
    }

    tbx_sl_iter_del(it);
    return(ret);
}

//*******************************************************************************
//  The models' checks
//*******************************************************************************

static void check_model_dups()
{
    char err[512];

    err[0] = '\0';
    check(_model_dups(100000, err, sizeof(err)) == 0, "model_dups: %s", err);
}

static void check_model_nodups()
{
    char err[512];

    err[0] = '\0';
    check(_model_nodups(100000, err, sizeof(err)) == 0, "model_nodups: %s", err);
}

static void check_model_iter()
{
    char err[512];

    err[0] = '\0';
    check(_model_iter(1000, err, sizeof(err)) == 0, "model_iter: %s", err);
}

//*******************************************************************************

typedef struct {
    const char *name;
    void (*fn)();
} part_t;

static part_t parts[] = {
    { "new", check_new }, { "advance", check_advance }, { "last", check_last }, { "dups", check_dups },
    { "headdup", check_headdup }, { "rounddown", check_rounddown }, { "replace_owned", check_replace_owned },
    { "replace_copied", check_replace_copied }, { "replace_listfree", check_replace_listfree },
    { "replace_olddata", check_replace_olddata }, { "model_dups", check_model_dups },
    { "model_nodups", check_model_nodups }, { "model_iter", check_model_iter }
};

int main(int argc, char **argv)
{
    int i, j, np;

    setvbuf(stdout, NULL, _IOLBF, 0);  //** So the WRONG lines aren't lost if a later check crashes
    np = sizeof(parts) / sizeof(part_t);
    for (i=1; i<argc; i++) {
        for (j=0; j<np; j++) if (strcmp(argv[i], parts[j].name) == 0) break;
        if (j == np) {
            printf("sl_test [part ...]\n    With no parts it runs them all.  The parts:");
            for (j=0; j<np; j++) printf(" %s", parts[j].name);
            printf("\n");
            return(1);
        }
    }

    apr_initialize();
    n_freed_id = calloc(ID_MAX, sizeof(int));
    srand(1);      //** The skiplist picks node levels with rand()
    srandom(1);

    for (j=0; j<np; j++) {
        if (argc > 1) {
            for (i=1; i<argc; i++) if (strcmp(argv[i], parts[j].name) == 0) break;
            if (i == argc) continue;
        }
        parts[j].fn();
    }

    free(n_freed_id);
    apr_terminate();

    printf("RESULT: %s (%d wrong of %d)\n", (n_wrong == 0) ? "PASS" : "FAIL", n_wrong, n_checks);
    return((n_wrong == 0) ? 0 : 1);
}
