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
#include "pigeon_hole.h"
#include "pigeon_coop.h"

//** Checks the pigeon holes in src/toolbox/pigeon_hole.c and the pigeon coops in src/toolbox/pigeon_coop.c built
//** on them, with no server.  Random operations are checked against a plain model: for the holes, reserves,
//** releases (some out of range or of holes not in use) and iterations; for a coop with 4 item shelves, so shelves
//** are added and freed all the time, reserves, releases, a 2nd release of each through a copy of its handle, and
//** iterations, some with items reserved and released in the middle.  Then a coop's count after releases it
//** rejects, and an iterator on a shelf that's freed and made again.  Prints "  WRONG  ..." for each failed check,
//** then RESULT: PASS|FAIL (n wrong of N).  It takes a second or so.  It includes the toolbox's private headers to
//** see a coop's count and shelves.

static int n_checks = 0;
static int n_wrong = 0;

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
// hole_model - Random reserves, releases and iterations on size holes.  A reserve has to return a free hole, or
//     -1 only when they're all used, a release of a hole that's out of range or not in use is ignored, the counts
//     have to match, and an iteration has to return each used hole once.  Returns 0, or -1 with what went wrong
//     in err.
//*******************************************************************************

static int hole_model(int size, int nops, char *err, int nerr)
{
    tbx_ph_t *ph = tbx_ph_new("pigeon_test", size);
    char *used, *seen;
    int op, r, s, k, nused, rc;

    used = calloc(size, 1);
    seen = calloc(size, 1);
    nused = 0;
    rc = 0;
    for (op=0; (op<nops) && (rc == 0); op++) {
        r = random() % 10;
        if (r < 4) {
            s = tbx_ph_reserve(ph);
            if (nused == size) {
                if (s != -1) { snprintf(err, nerr, "op %d: a reserve with every hole used gave %d", op, s); rc = -1; }
            } else if ((s < 0) || (s >= size) || used[s]) {
                snprintf(err, nerr, "op %d: a reserve gave %d", op, s); rc = -1;
            } else {
                used[s] = 1; nused++;
            }
        } else if (r < 8) {
            s = (random() % (size + 4)) - 2;  //** Some are out of range and some aren't in use
            tbx_ph_release(ph, s);
            if ((s >= 0) && (s < size) && used[s]) { used[s] = 0; nused--; }
        } else {
            tbx_ph_iter_t pi = tbx_ph_iter_init(ph);
            memset(seen, 0, size);
            k = 0;
            while ((s = tbx_ph_next(&pi)) != -1) {
                if ((s < 0) || (s >= size) || !used[s] || seen[s]) { snprintf(err, nerr, "op %d: an iteration gave %d", op, s); rc = -1; break; }
                seen[s] = 1; k++;
            }
            if ((rc == 0) && (k != nused)) { snprintf(err, nerr, "op %d: an iteration found %d of %d", op, k, nused); rc = -1; }
            if ((rc == 0) && (tbx_ph_next(&pi) != -1)) { snprintf(err, nerr, "op %d: next after the end wasn't -1", op); rc = -1; }
        }
        if ((rc == 0) && ((tbx_ph_used(ph) != nused) || (tbx_ph_free(ph) != size - nused))) {
            snprintf(err, nerr, "op %d: used=%d and free=%d, wanted %d and %d", op, tbx_ph_used(ph), tbx_ph_free(ph), nused, size - nused); rc = -1;
        }
    }

    tbx_ph_destroy(ph);
    free(used);
    free(seen);
    return(rc);
}

//*******************************************************************************
// A coop's shelves hold ITEM byte items
//*******************************************************************************

#define ITEM 16
#define NLIVE 40

static void *shelf_new(void *arg, int size)
{
    char *d;

    tbx_type_malloc_clear(d, char, size*ITEM);
    return(d);
}

static void shelf_free(void *arg, int size, void *d)
{
    tbx_free(d);
}

//*******************************************************************************
// The coop model.  Each live item holds a tag that has to stay intact.
//*******************************************************************************

typedef struct {
    tbx_pc_t *pc;
    tbx_pch_t live[NLIVE];
    int tag[NLIVE];
    int nlive;
    int next_tag;
    int max_shelves;
    char err[256];
} coop_model_t;

static int _live_index(coop_model_t *m, void *data)
{
    int i;

    for (i=0; i<m->nlive; i++) {
        if (tbx_pch_data(&(m->live[i])) == data) return(i);
    }
    return(-1);
}

static int _coop_reserve(coop_model_t *m)
{
    tbx_pch_t h;
    void *d;

    if (m->nlive == NLIVE) return(0);

    h = tbx_pch_reserve(m->pc);
    d = tbx_pch_data(&h);
    if ((d == NULL) || (_live_index(m, d) >= 0)) {
        snprintf(m->err, sizeof(m->err), "a reserve gave %p, which is %s", d, (d == NULL) ? "NULL" : "already in use");
        return(-1);
    }
    m->live[m->nlive] = h;
    m->tag[m->nlive] = m->next_tag++;
    memcpy(d, &(m->tag[m->nlive]), sizeof(int));
    m->nlive++;
    if (m->pc->nshelves > m->max_shelves) m->max_shelves = m->pc->nshelves;
    return(0);
}

//** Releases live item i, then releases it again through a copy of its handle, which has to be rejected
static int _coop_release(coop_model_t *m, int i)
{
    tbx_pch_t copy;
    int t, rc, before;

    memcpy(&t, tbx_pch_data(&(m->live[i])), sizeof(int));
    if (t != m->tag[i]) {
        snprintf(m->err, sizeof(m->err), "an item's tag is %d, wanted %d", t, m->tag[i]);
        return(-1);
    }
    copy = m->live[i];
    rc = tbx_pch_release(m->pc, &(m->live[i]));
    if (rc != 0) {
        snprintf(m->err, sizeof(m->err), "a release returned %d", rc);
        return(-1);
    }
    m->live[i] = m->live[m->nlive-1];
    m->tag[i] = m->tag[m->nlive-1];
    m->nlive--;

    before = m->pc->nused;
    rc = tbx_pch_release(m->pc, &copy);
    if ((rc != -1) || (m->pc->nused != before)) {
        snprintf(m->err, sizeof(m->err), "a 2nd release through a copy returned %d and the count went from %d to %d", rc, before, m->pc->nused);
        return(-1);
    }
    return(0);
}

static int _coop_iterate(coop_model_t *m, int change)
{
    tbx_pc_iter_t it;
    tbx_pch_t h;
    char seen[NLIVE];
    int i, k, n;

    it = tbx_pc_iter_init(m->pc);
    memset(seen, 0, sizeof(seen));
    k = 0;
    while ((h = tbx_pc_next(&it)).data != NULL) {
        i = _live_index(m, h.data);
        if (i < 0) {
            snprintf(m->err, sizeof(m->err), "an iteration%s gave %p, which isn't in use", (change) ? " with changes" : "", h.data);
            return(-1);
        }
        if (change) {  //** Release and reserve after the 3rd so shelves are freed and made again
            if (++k == 3) {
                for (n=0; (n<6) && (m->nlive>0); n++) {
                    if (_coop_release(m, random() % m->nlive) != 0) return(-1);
                }
                n = random() % 8;
                while (n-- > 0) {
                    if (_coop_reserve(m) != 0) return(-1);
                }
            }
        } else {
            if (seen[i]) {
                snprintf(m->err, sizeof(m->err), "an iteration gave item %d twice", i);
                return(-1);
            }
            seen[i] = 1;
            k++;
        }
    }

    if ((change == 0) && (k != m->nlive)) {
        snprintf(m->err, sizeof(m->err), "an iteration found %d of %d", k, m->nlive);
        return(-1);
    }
    return(0);
}

//*******************************************************************************
// coop_model - Random operations on a coop with 4 item shelves
//*******************************************************************************

static void coop_model(int nops)
{
    coop_model_t m;
    int op, r, rc;

    memset(&m, 0, sizeof(m));
    m.next_tag = 1;
    m.pc = tbx_pc_new("pigeon_test", 4, ITEM, NULL, shelf_new, shelf_free);

    rc = 0;
    for (op=0; (op<nops) && (rc == 0); op++) {
        r = random() % 20;
        if (r < 8) {
            rc = _coop_reserve(&m);
        } else if (r < 16) {
            if (m.nlive > 0) rc = _coop_release(&m, random() % m.nlive);
        } else {
            rc = _coop_iterate(&m, (r == 19) ? 1 : 0);
        }
        if ((rc == 0) && (m.pc->nused != m.nlive)) {
            snprintf(m.err, sizeof(m.err), "the count is %d, wanted %d", m.pc->nused, m.nlive);
            rc = -1;
        }
    }
    check(rc == 0, "coop: op %d: %s", op-1, m.err);

    while ((rc == 0) && (m.nlive > 0)) rc = _coop_release(&m, 0);
    check((m.max_shelves >= 5) && (m.pc->nshelves == 1) && (m.pc->nused == 0),
        "coop: it got up to %d shelves and has %d with %d in use once everything's released, wanted at least 5, then 1 with 0", m.max_shelves, m.pc->nshelves, m.pc->nused);

    tbx_pc_destroy(m.pc);
}

//*******************************************************************************
// rejected_test - Releases the coop rejects leave its count alone, so the next reserve works.  A count that kept
//     dropping made a reserve look for shelf -1.
//*******************************************************************************

static void rejected_test(void)
{
    tbx_pc_t *pc = tbx_pc_new("pigeon_test", 4, ITEM, NULL, shelf_new, shelf_free);
    tbx_pch_t h[5], saved, copy, h2;
    int i, rc, nbad;

    for (i=0; i<5; i++) h[i] = tbx_pch_reserve(pc);  //** Shelf 0 is full and shelf 1 has 1
    saved = h[0];
    tbx_pch_release(pc, &h[0]);
    nbad = 0;
    for (i=0; i<8; i++) {
        copy = saved;
        rc = tbx_pch_release(pc, &copy);
        if (rc != -1) nbad++;
    }
    check((nbad == 0) && (pc->nused == 4), "rejected: %d of 8 releases of a released hole weren't rejected and the count is %d, wanted 0 and 4", nbad, pc->nused);
    if (pc->nused < 0) {  //** A reserve would look for shelf -1, so it isn't tried
        check(0, "rejected: the next reserve isn't tried with the count at %d", pc->nused);
    } else {
        h2 = tbx_pch_reserve(pc);
        check((h2.shelf >= 0) && (h2.shelf < pc->nshelves) && (h2.data != NULL) && (pc->nused == 5),
            "rejected: the next reserve gave shelf %d hole %d and the count is %d, wanted a valid hole and 5", h2.shelf, h2.hole, pc->nused);
    }

    tbx_pc_destroy(pc);
}

//*******************************************************************************
// remade_test - An iterator on shelf 1 when that shelf empties, is freed and is made again by a reserve has to
//     go on with the new shelf
//*******************************************************************************

static void remade_test(void)
{
    tbx_pc_t *pc = tbx_pc_new("pigeon_test", 4, ITEM, NULL, shelf_new, shelf_free);
    tbx_pch_t h[6], p;
    tbx_pc_iter_t it;
    int i, n_mid, n_end;

    for (i=0; i<5; i++) h[i] = tbx_pch_reserve(pc);  //** Shelf 0 is full and shelf 1 has 1
    it = tbx_pc_iter_init(pc);
    for (i=0; i<5; i++) p = tbx_pc_next(&it);          //** The iterator is on shelf 1
    tbx_pch_release(pc, &h[4]);                          //** Shelf 1 empties and is freed
    n_mid = pc->nshelves;
    for (i=4; i<6; i++) h[i] = tbx_pch_reserve(pc);    //** Shelf 0 is full again, so shelf 1 is made again
    n_end = pc->nshelves;
    p = tbx_pc_next(&it);
    check((n_mid == 1) && (n_end == 2) && (p.shelf == 1) && (p.data != NULL),
        "remade: shelves went to %d and then %d, and next gave shelf %d hole %d, wanted 1, 2 and shelf 1", n_mid, n_end, p.shelf, p.hole);

    tbx_pc_destroy(pc);
}

//*******************************************************************************

int main(int argc, char **argv)
{
    int sizes[] = { 1, 2, 3, 7, 64 };
    char err[256];
    int i;

    setvbuf(stdout, NULL, _IOLBF, 0);
    apr_initialize();
    srandom(1);

    for (i=0; i<5; i++) {
        err[0] = '\0';
        check(hole_model(sizes[i], 100000, err, sizeof(err)) == 0, "holes: %d of them: %s", sizes[i], err);
    }
    coop_model(300000);
    rejected_test();
    remade_test();

    apr_terminate();

    printf("RESULT: %s (%d wrong of %d)\n", (n_wrong == 0) ? "PASS" : "FAIL", n_wrong, n_checks);
    return((n_wrong == 0) ? 0 : 1);
}
