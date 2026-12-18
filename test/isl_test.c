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

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <apr_general.h>
#include <tbx/type_malloc.h>
#include "interval_skiplist.h"
#include "skiplist.h"

//** Checks the interval skiplists in src/toolbox/interval_skiplist.c, with no server.  A query ending on a node
//** with a point and an interval starting there, a remove with data that isn't in the list, the first and last
//** keys and key counts with a key dup, 2 intervals sharing an end point with the 1st removed and freed, and an
//** inverted interval.  Then random inserts, removes and range queries checked against a brute force scan:
//** overlapping intervals (removed ones kept, or freed), inserts only, disjoint intervals like the segments keep,
//** and a key dup with the bounds passed as temporary copies.  After each model every end point has to have a node
//** and there can't be any others.  Prints "  WRONG  ..." for each failed check, then
//** RESULT: PASS|FAIL (n wrong of N).  It takes a few seconds.  Give part names to run only those.  It includes the
//** toolbox's private headers to count the list's nodes and keys.

static int n_checks = 0;
static int n_wrong = 0;
static int n_iv_freed = 0;

//** For the models: keeps the 1st thing that went wrong in err and fails the model
#define MODEL_FAIL(...) do { if (ret == 0) snprintf(err, nerr, __VA_ARGS__); ret = -1; } while (0)

typedef struct {
    int lo;
    int hi;
    int live;
    int seen;
} iv_t;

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
//  Intervals and keys
//*******************************************************************************

static void _iv_free(tbx_sl_data_t *data)
{
    n_iv_freed++;
    tbx_free(data);
}

static iv_t *_iv_new(int lo, int hi)
{
    iv_t *v;

    tbx_type_malloc_clear(v, iv_t, 1);
    v->lo = lo;
    v->hi = hi;
    v->live = 1;
    return(v);
}

static tbx_sl_key_t *_int_dup(tbx_sl_key_t *key)
{
    int *k;

    tbx_type_malloc(k, int, 1);
    *k = *(int *)key;
    return(k);
}

//*******************************************************************************
// _query - Returns how many intervals the query for [lo, hi] gives, setting each one's seen
//*******************************************************************************

static int _query(tbx_isl_t *isl, int lo, int hi)
{
    tbx_isl_iter_t it;
    iv_t *v;
    int n = 0;

    it = tbx_isl_iter_search(isl, &lo, &hi);
    while ((v = (iv_t *)tbx_isl_next(&it)) != NULL) {
        v->seen++;
        n++;
    }
    return(n);
}

//*******************************************************************************
// _node_count - Returns the number of nodes in the list
//*******************************************************************************

static int _node_count(tbx_isl_t *isl)
{
    tbx_sl_node_t *sn;
    int n = 0;

    for (sn = isl->sl->head->next[0]; sn != NULL; sn = sn->next[0]) n++;
    return(n);
}

//*******************************************************************************
//  The hand-built checks
//*******************************************************************************

//** A point and an interval starting at the query's hi
static void check_hiend()
{
    tbx_isl_t *isl = tbx_isl_new(&tbx_sl_compare_int, NULL, NULL, NULL);
    iv_t a = { 50, 50, 1, 0 }, b = { 50, 60, 1, 0 };
    int q[3][2] = { { 40, 50 }, { 50, 50 }, { 40, 55 } };
    int i, n;

    tbx_isl_insert(isl, &a.lo, &a.hi, &a);
    tbx_isl_insert(isl, &b.lo, &b.hi, &b);
    for (i=0; i<3; i++) {
        a.seen = b.seen = 0;
        n = _query(isl, q[i][0], q[i][1]);
        check((n == 2) && (a.seen == 1) && (b.seen == 1), "hiend: query [%d,%d] gave %d intervals, [50,50] %d times and [50,60] %d times, wanted each once",
            q[i][0], q[i][1], n, a.seen, b.seen);
    }
    tbx_isl_del(isl);
}

//** Remove with the right bounds but data that isn't in the list
static void check_wrongdata()
{
    tbx_isl_t *isl = tbx_isl_new(&tbx_sl_compare_int, NULL, NULL, _iv_free);
    iv_t *a = _iv_new(10, 20), *x = _iv_new(10, 20);
    int rc, before, n;

    tbx_isl_insert(isl, &a->lo, &a->hi, a);
    before = n_iv_freed;
    rc = tbx_isl_remove(isl, &x->lo, &x->hi, x);
    n = _query(isl, 0, 100);
    check((rc == 1) && (n_iv_freed == before) && (tbx_isl_count(isl) == 1) && (n == 1) && (a->seen == 1),
        "wrongdata: removing data that isn't in the list gave %d, freed %d data, left the count at %d and a query gave %d intervals, wanted 1, 0, 1 and 1",
        rc, n_iv_freed - before, tbx_isl_count(isl), n);
    if (n_iv_freed == before) tbx_free(x);
    rc = tbx_isl_remove(isl, &a->lo, &a->hi, a);
    check((rc == 0) && (n_iv_freed == before + 1) && (tbx_isl_count(isl) == 0), "wrongdata: then removing the interval gave %d and freed %d data", rc, n_iv_freed - before);
    tbx_isl_del(isl);
}

//** The 1st and last keys and the key counts with a key dup.  LeakSanitizer catches a lost key copy.
static void check_counts()
{
    tbx_isl_t *isl = tbx_isl_new(&tbx_sl_compare_int, _int_dup, tbx_sl_free_simple, NULL);
    iv_t a = { 10, 20, 1, 0 }, b = { 30, 40, 1, 0 };
    int *f, *l, nk, lo, hi;

    lo = a.lo; hi = a.hi;
    tbx_isl_insert(isl, &lo, &hi, &a);
    lo = b.lo; hi = b.hi;
    tbx_isl_insert(isl, &lo, &hi, &b);
    f = tbx_isl_key_first(isl);
    l = tbx_isl_key_last(isl);
    nk = tbx_sl_key_count(isl->sl);
    check(f && l && (*f == 10) && (*l == 40) && (nk == 4), "counts: with [10,20] and [30,40] the 1st and last keys are %d and %d with %d keys, wanted 10, 40 and 4",
        (f ? *f : -1), (l ? *l : -1), nk);
    lo = a.lo; hi = a.hi;
    tbx_isl_remove(isl, &lo, &hi, &a);
    f = tbx_isl_key_first(isl);
    nk = tbx_sl_key_count(isl->sl);
    check(f && (*f == 30) && (nk == 2) && (_node_count(isl) == 2), "counts: after removing [10,20] the 1st key is %d with %d keys and %d nodes, wanted 30, 2 and 2",
        (f ? *f : -1), nk, _node_count(isl));
    tbx_isl_del(isl);
}

//** 2 intervals share lo, and the one the node was keyed on is removed and freed
static void check_sharedkey()
{
    tbx_isl_t *isl = tbx_isl_new(&tbx_sl_compare_int, NULL, NULL, _iv_free);
    iv_t *a = _iv_new(10, 20), *b = _iv_new(10, 30);
    int n, *f;

    tbx_isl_insert(isl, &a->lo, &a->hi, a);
    tbx_isl_insert(isl, &b->lo, &b->hi, b);
    tbx_isl_remove(isl, &a->lo, &a->hi, a);
    n = _query(isl, 5, 15);
    f = tbx_isl_key_first(isl);
    check((n == 1) && (b->seen == 1) && f && (*f == 10), "sharedkey: after removing [10,20] a query for [5,15] gave %d intervals and the 1st key is %d, wanted [10,30] and 10",
        n, (f ? *f : -1));
    tbx_isl_remove(isl, &b->lo, &b->hi, b);
    tbx_isl_del(isl);
}

//** An inverted interval next to a normal one
static void check_inverted()
{
    tbx_isl_t *isl = tbx_isl_new(&tbx_sl_compare_int, NULL, NULL, NULL);
    iv_t a = { 20, 19, 1, 0 }, b = { 30, 40, 1, 0 };
    int rc1, rc2, rc3, n;

    tbx_isl_insert(isl, &b.lo, &b.hi, &b);
    rc1 = tbx_isl_insert(isl, &a.lo, &a.hi, &a);
    n = _query(isl, 0, 100);
    rc2 = tbx_isl_remove(isl, &a.lo, &a.hi, &a);
    check((rc1 == -1) && (rc2 == 1) && (n == 1) && (b.seen == 1) && (tbx_isl_count(isl) == 1) && (_node_count(isl) == 2),
        "inverted: inserting [20,19] gave %d and removing it %d, a query gave %d intervals, and the count is %d with %d nodes, wanted -1, 1, 1, 1 and 2",
        rc1, rc2, n, tbx_isl_count(isl), _node_count(isl));
    rc3 = tbx_isl_remove(isl, &b.lo, &b.hi, &b);
    check((rc3 == 0) && (tbx_isl_count(isl) == 0) && (_node_count(isl) == 0), "inverted: then removing [30,40] gave %d and left %d intervals and %d nodes", rc3, tbx_isl_count(isl), _node_count(isl));
    tbx_isl_del(isl);
}

//*******************************************************************************
// _model - Random inserts, removes and range queries checked against a brute force scan.  A quarter of the
//     intervals are points.  mode 0: overlapping intervals, with the removed ones kept until MAX_IV are used so a
//     wrong answer isn't hidden by a use after free, 1: inserts only, 2: disjoint intervals only, kept like mode 0's, 3: overlapping with each one freed
//     by its remove, 4: like 3 with a key dup and the bounds passed as temporary copies.  Every query's
//     intervals have to overlap it, each just once, and include every live one that does.  At the end every
//     end point has to have a node and there can't be any others.  Returns 0, or -1 with the 1st thing that
//     went wrong in err.
//*******************************************************************************

#define MAX_IV 4000

static int _model(int seed, int nops, int K, int L, int mode, char *err, int nerr)
{
    tbx_isl_t *isl;
    tbx_isl_iter_t it;
    iv_t **iv, *v;
    char *ends;
    int nv, nlive, op, r, i, j, ok, n, want, qlo, qhi, lo, hi, rc, full, before, nends, nnodes, ret;

    srandom(seed);
    srand(seed);  //** The skiplist picks node levels with rand()
    if (mode == 4) {
        isl = tbx_isl_new(&tbx_sl_compare_int, _int_dup, tbx_sl_free_simple, _iv_free);
    } else {
        isl = tbx_isl_new(&tbx_sl_compare_int, NULL, NULL, ((mode == 3) ? _iv_free : NULL));
    }
    tbx_type_malloc_clear(iv, iv_t *, MAX_IV);
    nv = nlive = ret = 0;

    for (op=0; (op<nops) && (ret == 0); op++) {
        r = random() % 10;
        if ((r < 4) && (nv == MAX_IV)) {  //** Full, so drop the removed ones.  ASAN catches one coming back after this.
            for (i=j=0; i<nv; i++) {
                if (iv[i]->live) {
                    iv[j++] = iv[i];
                } else {
                    tbx_free(iv[i]);
                }
            }
            nv = j;
        }
        if ((r < 4) && (nv < MAX_IV)) {                          //** Insert
            v = _iv_new(random() % K, 0);
            v->hi = v->lo + (((random() % 4) == 0) ? 0 : random() % L);
            if (mode == 2) {  //** Skip it if it overlaps a live one
                for (ok=1, i=0; i<nv; i++) {
                    if (iv[i]->live && (iv[i]->lo <= v->hi) && (iv[i]->hi >= v->lo)) { ok = 0; break; }
                }
                if (!ok) { tbx_free(v); continue; }
            }
            iv[nv++] = v;
            nlive++;
            lo = v->lo; hi = v->hi;
            rc = (mode == 4) ? tbx_isl_insert(isl, &lo, &hi, v) : tbx_isl_insert(isl, &(v->lo), &(v->hi), v);
            if (rc != 0) MODEL_FAIL("op %d: inserting [%d,%d] gave %d", op, lo, hi, rc);
        } else if ((r < 7) && (nlive > 0) && (mode != 1)) {     //** Remove
            do {
                j = random() % nv;
                v = iv[j];
            } while (!v->live);
            lo = v->lo; hi = v->hi;
            if (mode >= 3) {  //** The remove frees it
                iv[j] = iv[nv-1];
                nv--;
            } else {
                v->live = 0;
            }
            nlive--;
            before = n_iv_freed;
            rc = (mode == 4) ? tbx_isl_remove(isl, &lo, &hi, v) : tbx_isl_remove(isl, &(v->lo), &(v->hi), v);
            if ((rc != 0) || ((mode >= 3) && (n_iv_freed != before + 1))) MODEL_FAIL("op %d: removing [%d,%d] gave %d and freed %d", op, lo, hi, rc, n_iv_freed - before);
        } else {                                                 //** Query, now and then for everything
            full = ((random() % 20) == 0);
            qlo = random() % K;
            qhi = qlo + random() % ((mode == 2) ? 10*L : L);  //** Disjoint ones are sparser
            for (i=0; i<nv; i++) iv[i]->seen = 0;
            it = (full) ? tbx_isl_iter_search(isl, NULL, NULL) : tbx_isl_iter_search(isl, &qlo, &qhi);
            n = 0;
            while ((v = (iv_t *)tbx_isl_next(&it)) != NULL) {
                n++;
                if (v->seen) {
                    MODEL_FAIL("op %d: query [%d,%d] gave [%d,%d] twice", op, qlo, qhi, v->lo, v->hi);
                } else if (!v->live || (!full && ((v->lo > qhi) || (v->hi < qlo)))) {
                    MODEL_FAIL("op %d: query [%d,%d] gave [%d,%d]%s", op, qlo, qhi, v->lo, v->hi, (v->live ? "" : ", which was removed"));
                }
                v->seen = 1;
            }
            for (want=0, i=0; i<nv; i++) {
                v = iv[i];
                if (v->live && (full || ((v->lo <= qhi) && (v->hi >= qlo)))) {
                    want++;
                    if (!v->seen) MODEL_FAIL("op %d: query [%d,%d]%s missed [%d,%d]", op, qlo, qhi, (full ? " (everything)" : ""), v->lo, v->hi);
                }
            }
            if (n != want) MODEL_FAIL("op %d: query [%d,%d] gave %d intervals for %d", op, qlo, qhi, n, want);
            if (tbx_isl_count(isl) != nlive) MODEL_FAIL("op %d: the count is %d with %d intervals", op, tbx_isl_count(isl), nlive);
        }
    }

    //** Every end point has a node and there aren't any others
    tbx_type_malloc_clear(ends, char, K + L);
    for (nends=0, i=0; i<nv; i++) {
        if (!iv[i]->live) continue;
        if (!ends[iv[i]->lo]) { ends[iv[i]->lo] = 1; nends++; }
        if (!ends[iv[i]->hi]) { ends[iv[i]->hi] = 1; nends++; }
    }
    nnodes = _node_count(isl);
    if ((nnodes != nends) || (tbx_sl_key_count(isl->sl) != nnodes)) {
        MODEL_FAIL("after %d ops the list has %d nodes and %d keys for %d end points", op, nnodes, tbx_sl_key_count(isl->sl), nends);
    }
    tbx_free(ends);

    tbx_isl_del(isl);  //** It doesn't free the data
    for (i=0; i<nv; i++) tbx_free(iv[i]);
    tbx_free(iv);
    return(ret);
}

//*******************************************************************************
//  The models' checks
//*******************************************************************************

static void _model_check(const char *name, int seed, int nops, int K, int L, int mode)
{
    char err[512];

    err[0] = '\0';
    check(_model(seed, nops, K, L, mode, err, sizeof(err)) == 0, "%s (seed %d, %d ops, keys 0..%d, lengths up to %d): %s", name, seed, nops, K, L, err);
}

static void check_model_overlap()
{
    _model_check("model_overlap", 1, 10000, 200, 30, 0);
    _model_check("model_overlap", 2, 10000, 3000, 400, 0);
}

static void check_model_inserts()
{
    _model_check("model_inserts", 3, 6000, 200, 30, 1);
}

static void check_model_disjoint()
{
    _model_check("model_disjoint", 4, 12000, 10000, 30, 2);
}

static void check_model_freed()
{
    _model_check("model_freed", 5, 10000, 50, 10, 3);
    _model_check("model_freed", 6, 10000, 3000, 400, 3);
}

static void check_model_dup()
{
    _model_check("model_dup", 7, 10000, 20, 5, 4);
    _model_check("model_dup", 8, 10000, 200, 30, 4);
}

//*******************************************************************************

typedef struct {
    const char *name;
    void (*fn)();
} part_t;

static part_t parts[] = {
    { "hiend", check_hiend }, { "wrongdata", check_wrongdata }, { "counts", check_counts },
    { "sharedkey", check_sharedkey }, { "inverted", check_inverted }, { "model_overlap", check_model_overlap },
    { "model_inserts", check_model_inserts }, { "model_disjoint", check_model_disjoint },
    { "model_freed", check_model_freed }, { "model_dup", check_model_dup }
};

int main(int argc, char **argv)
{
    int i, j, np;

    setvbuf(stdout, NULL, _IOLBF, 0);  //** So the WRONG lines aren't lost if a later check crashes
    np = sizeof(parts) / sizeof(part_t);
    for (i=1; i<argc; i++) {
        for (j=0; j<np; j++) if (strcmp(argv[i], parts[j].name) == 0) break;
        if (j == np) {
            printf("isl_test [part ...]\n    With no parts it runs them all.  The parts:");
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
