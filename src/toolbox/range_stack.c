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
//  Routines for managing an ordered list of lo:hi ranges, kept as int64_t[2]s
//***********************************************************************

#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <tbx/append_printf.h>
#include <tbx/fmttypes.h>
#include <tbx/range_stack.h>
#include <tbx/string_token.h>
#include <tbx/stack.h>
#include <tbx/type_malloc.h>

static void _range_stack_merge(tbx_stack_t **range_stack_ptr, int overlap_only, int64_t *new_rng);

//*******************************************************************************
// _range_value - Parses a whole token as one of a range's values.  Returns 1 if it's an int64_t, 0 otherwise
//*******************************************************************************

static int _range_value(const char *token, int64_t *value)
{
    char *end;

    if (*token == '\0') return(0);
    errno = 0;
    *value = strtoll(token, &end, 10);
    return(((*end == '\0') && (errno == 0)) ? 1 : 0);
}

//*******************************************************************************
// tbx_range_stack_string2range - Converts a string of lo:hi ranges, each ending with range_delimiter (it's
//    optional on the last one), to a range stack.  The ranges are added like tbx_range_stack_merge() does, or
//    tbx_range_stack_overlap() if overlap_only is set.  Returns NULL if the string is NULL or empty, or any
//    range isn't two integers with lo <= hi.
//*******************************************************************************

tbx_stack_t *tbx_range_stack_string2range(const char *string, const char *range_delimiter, int overlap_only)
{
    tbx_stack_t *range_stack = NULL;
    char *token, *bstate;
    int64_t *rng;
    int fin, good;

    if (string == NULL) return(NULL);
    token = tbx_stk_strdup(string);
    bstate = NULL;

    do {
        tbx_type_malloc(rng, int64_t, 2);
        good = 0;
        if (_range_value(tbx_stk_escape_string_token((bstate==NULL) ? token : NULL, ":", '\\', 0, &bstate, &fin), &rng[0]) == 0) break;
        if (_range_value(tbx_stk_escape_string_token(NULL, range_delimiter, '\\', 0, &bstate, &fin), &rng[1]) == 0) break;
        if (rng[0] > rng[1]) break;
        good = 1;
        _range_stack_merge(&range_stack, overlap_only, rng);
    } while (fin == 0);

    tbx_free(token);
    if (!good) {  //** A bad range so throw it all away
        tbx_free(rng);
        if (range_stack) tbx_stack_free(range_stack, 1);
        range_stack = NULL;
    }

    return(range_stack);
}

//*******************************************************************************
// tbx_range_stack_range2string - Returns the ranges as a string of lo:hi entries, each followed by
//    range_delimiter.  The caller frees it with tbx_free().  A NULL stack gives NULL and an empty one "".
//*******************************************************************************

char *tbx_range_stack_range2string(tbx_stack_t *range_stack, const char *range_delimiter)
{
    int64_t *rng;
    tbx_stack_ele_t *cptr;
    char *string;
    int used, bufsize;

    if (range_stack == NULL) return(NULL);

    //** An int64_t takes up to 20 characters, so each entry is at most 41 plus the delimiter.  And then the NULL
    bufsize = tbx_stack_count(range_stack)*(2*20 + 1 + strlen(range_delimiter)) + 1;
    tbx_type_malloc(string, char, bufsize);
    string[0] = 0;
    used = 0;
    cptr = tbx_stack_get_current_ptr(range_stack);
    tbx_stack_move_to_top(range_stack);
    while ((rng = tbx_stack_get_current_data(range_stack)) != NULL) {
        tbx_append_printf(string, &used, bufsize, I64T":" I64T "%s", rng[0], rng[1], range_delimiter);
        tbx_stack_move_down(range_stack);
    }

    tbx_stack_move_to_ptr(range_stack, cptr);

    return(string);
}

//*******************************************************************************
//  _range_collapse - Collapses the byte ranges.  Starts processing
//    from the current range and iterates if needed.
//*******************************************************************************

static void _range_collapse(tbx_stack_t *range_stack)
{
    int64_t *rng, *trng, hi1;
    int more;

    trng = tbx_stack_get_current_data(range_stack);  //** This is the range just expanded
    hi1 = trng[1]+1;

    tbx_stack_move_down(range_stack);
    more = 1;
    while (((rng = tbx_stack_get_current_data(range_stack)) != NULL) && (more == 1)) {
        if (hi1 >= rng[0]) { //** Got an overlap so collapse
            if (rng[1] > trng[1]) {
                trng[1] = rng[1];
                more = 0;  //** Kick out this is the last range
            }
            tbx_stack_delete_current(range_stack, 0, 1);
        } else {
            more = 0;
        }
    }
}

//*******************************************************************************
// _range_stack_merge_only - Adds and merges the range w/ existing ranges.
//*******************************************************************************

static void _range_stack_merge_only(tbx_stack_t **range_stack_ptr, int64_t *new_rng)
{
    int64_t *rng, *prng;
    int64_t lo, hi;
    tbx_stack_t *range_stack;

    if (!(*range_stack_ptr)) *range_stack_ptr = tbx_stack_new();
    range_stack = *range_stack_ptr;

    //** If an empty stack can handle it quickly
    if (tbx_stack_count(range_stack) == 0) {
        tbx_stack_push(range_stack, new_rng);
        return;
    }


    //** Find the insertion point
    lo = new_rng[0]; hi = new_rng[1];
    tbx_stack_move_to_top(range_stack);
    prng = NULL;
    while ((rng = tbx_stack_get_current_data(range_stack)) != NULL) {
        if (lo <= rng[0]) break;  //** Got it
        prng = rng;
        tbx_stack_move_down(range_stack);
    }

    if ((prng != NULL) && (lo <= prng[1]+1)) { //** Expand prev range
        if (prng[1] < hi) {
            prng[1] = hi;  //** Extend the range
            if (rng != NULL) {  //** Move back before collapsing.  Otherwise we're at the end and we've already extended the range
                tbx_stack_move_up(range_stack);
                _range_collapse(range_stack);
            }
        }
        tbx_free(new_rng);
    } else if (rng != NULL) {  //** Check if overlap on curr range
        if (rng[0] <= hi+1) {  //** Got an overlap
            tbx_free(new_rng);
            rng[0] = lo;
            if (rng[1] < hi) {  //** Expanding on the hi side so need to check for collapse
                rng[1] = hi;
                _range_collapse(range_stack);
            }
        } else {  //** No overlap.  This is a new range to insert
            tbx_stack_insert_above(range_stack, new_rng);
        }
    } else {  //** Adding to the end
        tbx_stack_move_to_bottom(range_stack);
        tbx_stack_insert_below(range_stack, new_rng);
    }

    return;
}

//*******************************************************************************
// _range_stack_overlap_only - Adds the range, sorted by lo, unless an existing range already covers all of
//     it, in which case it's freed.  Nothing is merged: adjacent and partly overlapping ranges are kept as
//     separate entries, and so is an existing range the new one covers.
//*******************************************************************************

static void _range_stack_overlap_only(tbx_stack_t **range_stack_ptr, int64_t *new_rng)
{
    int64_t *rng;
    int64_t lo, hi;
    tbx_stack_t *range_stack;

    if (!(*range_stack_ptr)) *range_stack_ptr = tbx_stack_new();
    range_stack = *range_stack_ptr;

    //** If an empty stack can handle it quickly
    if (tbx_stack_count(range_stack) == 0) {
        tbx_stack_push(range_stack, new_rng);
        return;
    }

    //** Find the insertion point
    lo = new_rng[0]; hi = new_rng[1];
    tbx_stack_move_to_top(range_stack);
    while ((rng = tbx_stack_get_current_data(range_stack)) != NULL) {
        if ((lo >= rng[0]) && (hi <= rng[1])) { //** Complete overlap so kick out
            tbx_free(new_rng);
            return;
        }
        if (lo <= rng[0]) { //** Insert here
            tbx_stack_insert_above(range_stack, new_rng);
            return;
        }
        tbx_stack_move_down(range_stack);
    }

    //** It goes after all the others
    tbx_stack_move_to_bottom(range_stack);
    tbx_stack_insert_below(range_stack, new_rng);

    return;
}

//*******************************************************************************
// _range_stack_merge - Lightweight wrapper
//*******************************************************************************

static void _range_stack_merge(tbx_stack_t **range_stack_ptr, int overlap_only, int64_t *new_rng)
{
    if (overlap_only) {
        _range_stack_overlap_only(range_stack_ptr, new_rng);
    } else {
        _range_stack_merge_only(range_stack_ptr, new_rng);
    }
}

//*******************************************************************************
// tbx_range_stack_merge - Adds and merges the range w/ existing ranges, so the stack is sorted and no two
//    ranges overlap or touch.  new_rng is a tbx_type_malloc()ed int64_t[2] that the stack takes over: it's
//    either kept or freed.  The stack is made if *range_stack_ptr is NULL.
//*******************************************************************************

void tbx_range_stack_merge(tbx_stack_t **range_stack_ptr, int64_t *new_rng)
{
    _range_stack_merge(range_stack_ptr, 0, new_rng);
}

//*******************************************************************************
// tbx_range_stack_merge2 - Same as tbx_range_stack_merge() with the range given as lo and hi
//*******************************************************************************

void tbx_range_stack_merge2(tbx_stack_t **range_stack_ptr, int64_t lo, int64_t hi)
{
    int64_t *rng;

    tbx_type_malloc(rng, int64_t, 2);
    rng[0] = lo; rng[1] = hi;
    _range_stack_merge(range_stack_ptr, 0, rng);
    return;
}

//*******************************************************************************
// tbx_range_stack_overlap - Adds the range to the stack, sorted by lo, unless an existing range already
//    covers all of it.  Partial overlaps are kept as separate ranges.  new_rng is a tbx_type_malloc()ed
//    int64_t[2] that the stack takes over: it's either kept or freed.  The stack is made if
//    *range_stack_ptr is NULL.
//*******************************************************************************

void tbx_range_stack_overlap(tbx_stack_t **range_stack_ptr, int64_t *new_rng)
{
    _range_stack_merge(range_stack_ptr, 1, new_rng);
}

//*******************************************************************************
// tbx_range_stack_overlap2 - Same as tbx_range_stack_overlap() with the range given as lo and hi
//*******************************************************************************

void tbx_range_stack_overlap2(tbx_stack_t **range_stack_ptr, int64_t lo, int64_t hi)
{
    int64_t *rng;

    tbx_type_malloc(rng, int64_t, 2);
    rng[0] = lo; rng[1] = hi;
    _range_stack_merge(range_stack_ptr, 1, rng);
    return;
}
