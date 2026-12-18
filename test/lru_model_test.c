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

#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <apr_general.h>
#include <tbx/lru.h>

//** Checks the LRUs in src/toolbox/lru.c, which the depot keeps its allocations, allocation histories and object
//** encodings in.  tbx_lru_create() has to reject a size that isn't positive and a missing key, clone, copy or free
//** routine.  Hits copy the object out and misses leave the buffer alone, a put of a stored key updates it and makes
//** it the most recently used, a full LRU drops the least recently used one, deletes free the slot for the next put,
//** and iteration goes from the most recently used.  Then random puts, gets and deletes checked against a plain model
//** in 5 sizes, from 1 object to more than the keys used, checking every get, the count and at the end the order.
//** Then 8 threads on one LRU, where every object a get returns has to be whole and have the key asked for.  Prints
//** "  WRONG  ..." for each failed check, then RESULT: PASS|FAIL (n wrong of N).  It takes about a second.  Give
//** part names to run only those.

typedef struct {
    int key;
    int val;
    int check;      //** key ^ val, so a torn copy shows
    char pad[20];
} obj_t;

static int obj_size = sizeof(obj_t);

static int n_checks = 0;
static int n_wrong = 0;
static pthread_mutex_t check_lock = PTHREAD_MUTEX_INITIALIZER;

//*******************************************************************************
// check - Counts the check and prints it if it failed
//*******************************************************************************

static void check(int ok, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static void check(int ok, const char *fmt, ...)
{
    va_list args;

    pthread_mutex_lock(&check_lock);
    n_checks++;
    if (!ok) {
        n_wrong++;
        printf("  WRONG  ");
        va_start(args, fmt);
        vprintf(fmt, args);
        va_end(args);
        printf("\n");
    }
    pthread_mutex_unlock(&check_lock);
}

//*******************************************************************************
//  Helpers
//*******************************************************************************

static void get_key(void *global, void *object, void **key, int *len)
{
    *key = &(((obj_t *)object)->key);
    *len = sizeof(int);
}

static tbx_lru_t *lru_new(int n)
{
    return(tbx_lru_create(n, get_key, tbx_lru_clone_default, tbx_lru_copy_default, tbx_lru_free_default, &obj_size));
}

static void put(tbx_lru_t *lru, int key, int val)
{
    obj_t o;

    memset(&o, 0, sizeof(o));
    o.key = key;
    o.val = val;
    o.check = key ^ val;
    tbx_lru_put(lru, &o);
}

//** Returns the value or -1 if it isn't there
static int get(tbx_lru_t *lru, int key)
{
    obj_t o;

    if (tbx_lru_get(lru, &key, sizeof(int), &o) != 0) return(-1);
    return(o.val);
}

//** Fills keys with the stored keys from the most recently used and returns how many
static int order(tbx_lru_t *lru, int *keys, int max)
{
    obj_t *o;
    int n = 0;

    for (o = tbx_lru_first(lru); o != NULL; o = tbx_lru_next(lru)) {
        if (n < max) keys[n] = o->key;
        n++;
    }
    return(n);
}

static int same(int *a, int *b, int n)
{
    return(memcmp(a, b, n*sizeof(int)) == 0);
}

//*******************************************************************************
//  The hand-built checks
//*******************************************************************************

static void check_create()
{
    tbx_lru_t *lru;

    check(tbx_lru_create(0, get_key, tbx_lru_clone_default, tbx_lru_copy_default, tbx_lru_free_default, &obj_size) == NULL, "create: a size of 0 was accepted");
    check(tbx_lru_create(-1, get_key, tbx_lru_clone_default, tbx_lru_copy_default, tbx_lru_free_default, &obj_size) == NULL, "create: a size of -1 was accepted");
    check(tbx_lru_create(4, NULL, tbx_lru_clone_default, tbx_lru_copy_default, tbx_lru_free_default, &obj_size) == NULL, "create: no key routine was accepted");
    check(tbx_lru_create(4, get_key, NULL, tbx_lru_copy_default, tbx_lru_free_default, &obj_size) == NULL, "create: no clone routine was accepted");
    check(tbx_lru_create(4, get_key, tbx_lru_clone_default, NULL, tbx_lru_free_default, &obj_size) == NULL, "create: no copy routine was accepted");
    check(tbx_lru_create(4, get_key, tbx_lru_clone_default, tbx_lru_copy_default, NULL, &obj_size) == NULL, "create: no free routine was accepted");

    lru = lru_new(4);
    check((lru != NULL) && (tbx_lru_count(lru) == 0), "create: a good LRU wasn't made or isn't empty");
    if (lru) tbx_lru_destroy(lru);
}

//** Hits copy the object out and misses leave the buffer alone
static void check_basic()
{
    tbx_lru_t *lru = lru_new(4);
    obj_t o;
    int k, rc;

    put(lru, 1, 100);
    put(lru, 2, 200);
    put(lru, 3, 300);
    check(tbx_lru_count(lru) == 3, "basic: 3 puts gave a count of %d", tbx_lru_count(lru));
    check((get(lru, 1) == 100) && (get(lru, 2) == 200) && (get(lru, 3) == 300), "basic: got %d, %d and %d, wanted 100, 200 and 300", get(lru, 1), get(lru, 2), get(lru, 3));

    memset(&o, 0x5a, sizeof(o));
    k = 9;
    rc = tbx_lru_get(lru, &k, sizeof(int), &o);
    check((rc != 0) && (o.key == 0x5a5a5a5a) && (o.val == 0x5a5a5a5a), "basic: a miss gave rc=%d and changed the buffer to key=%d val=%d", rc, o.key, o.val);
    check(tbx_lru_count(lru) == 3, "basic: a miss changed the count to %d", tbx_lru_count(lru));
    tbx_lru_destroy(lru);
}

//** A put of a stored key updates it in place and makes it the most recently used
static void check_update()
{
    tbx_lru_t *lru = lru_new(4);
    int keys[8], want[3] = { 1, 3, 2 };
    int n;

    put(lru, 1, 100);
    put(lru, 2, 200);
    put(lru, 3, 300);
    put(lru, 1, 111);
    n = order(lru, keys, 8);
    check((tbx_lru_count(lru) == 3) && (get(lru, 1) == 111), "update: updating key 1 gave a count of %d and the value %d, wanted 3 and 111", tbx_lru_count(lru), get(lru, 1));
    check((n == 3) && same(keys, want, 3), "update: the order after updating key 1 isn't 1, 3, 2");
    tbx_lru_destroy(lru);
}

//** A full LRU drops the least recently used one, and a get counts as a use
static void check_evict()
{
    tbx_lru_t *lru = lru_new(3);
    int keys[8], want[3] = { 4, 1, 3 };
    int n;

    put(lru, 1, 100);
    put(lru, 2, 200);
    put(lru, 3, 300);
    get(lru, 1);
    put(lru, 4, 400);
    n = order(lru, keys, 8);
    check((tbx_lru_count(lru) == 3) && (get(lru, 2) == -1), "evict: after a get of 1 and a put of 4 the count is %d and 2 %s, wanted 3 and 2 dropped",
        tbx_lru_count(lru), (get(lru, 2) == -1) ? "was dropped" : "is still there");
    check((get(lru, 1) == 100) && (get(lru, 3) == 300) && (get(lru, 4) == 400), "evict: the others' values are %d, %d and %d", get(lru, 1), get(lru, 3), get(lru, 4));
    check((n == 3) && same(keys, want, 3), "evict: the order isn't 4, 1, 3 (it's %d, %d, %d of %d)", keys[0], keys[1], keys[2], n);

    //** A size of 1 holds just the last one
    tbx_lru_destroy(lru);
    lru = lru_new(1);
    put(lru, 1, 100);
    put(lru, 2, 200);
    check((tbx_lru_count(lru) == 1) && (get(lru, 1) == -1) && (get(lru, 2) == 200), "evict: a size of 1 has %d with 1=%d and 2=%d", tbx_lru_count(lru), get(lru, 1), get(lru, 2));
    tbx_lru_destroy(lru);
}

//** Deletes free the slot, a delete of a key that isn't there does nothing, and the freed entries are reused
static void check_delete()
{
    tbx_lru_t *lru = lru_new(3);
    int keys[8], want[3] = { 5, 1, 4 };
    int k, n;

    put(lru, 1, 100);
    put(lru, 2, 200);
    put(lru, 3, 300);
    k = 2;
    tbx_lru_delete(lru, &k, sizeof(int));
    check((tbx_lru_count(lru) == 2) && (get(lru, 2) == -1), "delete: deleting 2 left a count of %d and 2=%d", tbx_lru_count(lru), get(lru, 2));
    k = 9;
    tbx_lru_delete(lru, &k, sizeof(int));
    check(tbx_lru_count(lru) == 2, "delete: deleting a key that isn't there changed the count to %d", tbx_lru_count(lru));

    put(lru, 4, 400);  //** Into the deleted slot, so nothing's dropped
    check((tbx_lru_count(lru) == 3) && (get(lru, 1) == 100) && (get(lru, 3) == 300) && (get(lru, 4) == 400),
        "delete: a put after the delete gave a count of %d and 1=%d 3=%d 4=%d", tbx_lru_count(lru), get(lru, 1), get(lru, 3), get(lru, 4));
    k = 3;
    tbx_lru_delete(lru, &k, sizeof(int));
    get(lru, 1);
    put(lru, 5, 500);
    n = order(lru, keys, 8);
    check((n == 3) && same(keys, want, 3) && (get(lru, 5) == 500), "delete: after deleting 3, a get of 1 and a put of 5 the order isn't 5, 1, 4 (it's %d, %d, %d of %d)", keys[0], keys[1], keys[2], n);

    //** Delete everything and fill it again
    for (k=1; k<=5; k++) tbx_lru_delete(lru, &k, sizeof(int));
    check((tbx_lru_count(lru) == 0) && (tbx_lru_first(lru) == NULL), "delete: deleting everything left a count of %d", tbx_lru_count(lru));
    for (k=10; k<15; k++) put(lru, k, k*10);
    check((tbx_lru_count(lru) == 3) && (get(lru, 12) == 120) && (get(lru, 13) == 130) && (get(lru, 14) == 140) && (get(lru, 11) == -1),
        "delete: filling it again gave a count of %d and 12=%d 13=%d 14=%d 11=%d", tbx_lru_count(lru), get(lru, 12), get(lru, 13), get(lru, 14), get(lru, 11));
    tbx_lru_destroy(lru);
}

//*******************************************************************************
// _model - Random puts, gets and deletes on keys 0..nk-1 against a plain model.  Returns 0, or -1 with the 1st
//     thing that went wrong in err.
//*******************************************************************************

static int _model(int seed, int nops, int max, int nk, char *err, int nerr)
{
    tbx_lru_t *lru = lru_new(max);
    obj_t o, *p;
    int *mval, *mtime;
    int op, i, k, r, rc, t, n, oldest, last, ret;

    srandom(seed);
    mval = calloc(nk, sizeof(int));
    mtime = calloc(nk, sizeof(int));  //** When it was last used, or 0 if it isn't stored
    t = n = ret = 0;

    for (op=0; (op<nops) && (ret == 0); op++) {
        k = random() % nk;
        r = random() % 10;
        if (r < 4) {          //** Put, dropping the least recently used one from the model if it's full
            if ((mtime[k] == 0) && (n >= max)) {
                for (oldest=-1, i=0; i<nk; i++) {
                    if (mtime[i] && ((oldest < 0) || (mtime[i] < mtime[oldest]))) oldest = i;
                }
                mtime[oldest] = 0;
                n--;
            }
            if (mtime[k] == 0) n++;
            mval[k] = random();
            put(lru, k, mval[k]);
            mtime[k] = ++t;
        } else if (r < 8) {   //** Get
            memset(&o, 0x5a, sizeof(o));
            rc = tbx_lru_get(lru, &k, sizeof(int), &o);
            if ((rc == 0) != (mtime[k] != 0)) {
                snprintf(err, nerr, "op %d: a get of %d gave rc=%d but the model %s it", op, k, rc, (mtime[k]) ? "has" : "doesn't have");
                ret = -1;
            } else if ((rc == 0) && ((o.key != k) || (o.val != mval[k]) || (o.check != (o.key ^ o.val)))) {
                snprintf(err, nerr, "op %d: a get of %d gave key=%d val=%d, wanted val=%d", op, k, o.key, o.val, mval[k]);
                ret = -1;
            } else if ((rc != 0) && (o.key != 0x5a5a5a5a)) {
                snprintf(err, nerr, "op %d: a miss on %d changed the buffer", op, k);
                ret = -1;
            }
            if (rc == 0) mtime[k] = ++t;
        } else {              //** Delete
            tbx_lru_delete(lru, &k, sizeof(int));
            if (mtime[k]) n--;
            mtime[k] = 0;
        }

        if ((ret == 0) && (tbx_lru_count(lru) != n)) {
            snprintf(err, nerr, "op %d: the count is %d, the model has %d", op, tbx_lru_count(lru), n);
            ret = -1;
        }
    }

    //** Iteration goes from the most recently used
    if (ret == 0) {
        last = t + 1;
        i = 0;
        for (p = tbx_lru_first(lru); p != NULL; p = tbx_lru_next(lru)) {
            i++;
            if ((p->key < 0) || (p->key >= nk) || (mtime[p->key] == 0) || (mtime[p->key] >= last) || (p->val != mval[p->key])) {
                snprintf(err, nerr, "the iteration gave key %d out of order or with the wrong value", p->key);
                ret = -1;
                break;
            }
            last = mtime[p->key];
        }
        if ((ret == 0) && (i != n)) {
            snprintf(err, nerr, "the iteration gave %d objects, the model has %d", i, n);
            ret = -1;
        }
    }

    tbx_lru_destroy(lru);
    free(mval);
    free(mtime);
    return(ret);
}

static void check_model()
{
    int cfg[5][3] = { { 1, 1, 3 }, { 2, 2, 5 }, { 3, 5, 12 }, { 4, 50, 200 }, { 5, 1000, 300 } };  //** seed, size, keys
    char err[256];
    int i;

    for (i=0; i<5; i++) {
        err[0] = '\0';
        check(_model(cfg[i][0], 50000, cfg[i][1], cfg[i][2], err, sizeof(err)) == 0, "model (seed %d, size %d, %d keys): %s", cfg[i][0], cfg[i][1], cfg[i][2], err);
    }
}

//*******************************************************************************
//  8 threads on one LRU: every object a get returns has to be whole and have the key asked for
//*******************************************************************************

typedef struct {
    tbx_lru_t *lru;
    unsigned int seed;
    int bad;
} thread_arg_t;

static void *lru_thread(void *arg)
{
    thread_arg_t *a = (thread_arg_t *)arg;
    obj_t o;
    int i, k, r, c;

    for (i=0; (i<20000) && (a->bad == 0); i++) {
        k = rand_r(&(a->seed)) % 64;
        r = rand_r(&(a->seed)) % 10;
        if (r < 4) {
            put(a->lru, k, rand_r(&(a->seed)));
        } else if (r < 9) {
            if (tbx_lru_get(a->lru, &k, sizeof(int), &o) == 0) {
                if ((o.key != k) || (o.check != (o.key ^ o.val))) {
                    check(0, "threads: a get of %d gave key=%d val=%d check=%d", k, o.key, o.val, o.check);
                    a->bad = 1;
                }
            }
        } else {
            tbx_lru_delete(a->lru, &k, sizeof(int));
        }
        c = tbx_lru_count(a->lru);
        if ((c < 0) || (c > 16)) {
            check(0, "threads: the count is %d with a size of 16", c);
            a->bad = 1;
        }
    }
    return(NULL);
}

static void check_threads()
{
    tbx_lru_t *lru = lru_new(16);
    pthread_t t[8];
    thread_arg_t a[8];
    int i, bad;

    for (i=0; i<8; i++) {
        a[i].lru = lru;
        a[i].seed = i + 1;
        a[i].bad = 0;
        pthread_create(&(t[i]), NULL, lru_thread, &(a[i]));
    }
    for (bad=0, i=0; i<8; i++) {
        pthread_join(t[i], NULL);
        bad += a[i].bad;
    }
    check(bad == 0, "threads: %d of the 8 threads got a bad object or count", bad);
    tbx_lru_destroy(lru);
}

//*******************************************************************************

typedef struct {
    const char *name;
    void (*fn)();
} part_t;

static part_t parts[] = {
    { "create", check_create }, { "basic", check_basic }, { "update", check_update }, { "evict", check_evict },
    { "delete", check_delete }, { "model", check_model }, { "threads", check_threads }
};

int main(int argc, char **argv)
{
    int i, j, np;

    setvbuf(stdout, NULL, _IOLBF, 0);  //** So the WRONG lines aren't lost if a later check crashes
    np = sizeof(parts) / sizeof(part_t);
    for (i=1; i<argc; i++) {
        for (j=0; j<np; j++) if (strcmp(argv[i], parts[j].name) == 0) break;
        if (j == np) {
            printf("lru_model_test [part ...]\n    With no parts it runs them all.  The parts:");
            for (j=0; j<np; j++) printf(" %s", parts[j].name);
            printf("\n");
            return(1);
        }
    }

    apr_initialize();

    for (j=0; j<np; j++) {
        if (argc > 1) {
            for (i=1; i<argc; i++) if (strcmp(argv[i], parts[j].name) == 0) break;
            if (i == argc) continue;
        }
        parts[j].fn();
    }

    apr_terminate();

    printf("RESULT: %s (%d wrong of %d)\n", (n_wrong == 0) ? "PASS" : "FAIL", n_wrong, n_checks);
    return((n_wrong == 0) ? 0 : 1);
}
