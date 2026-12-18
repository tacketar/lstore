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

#define _log_module_index 175

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <tbx/assert_result.h>
#include <tbx/log.h>
#include <tbx/range_stack.h>
#include <tbx/stack.h>
#include <tbx/type_malloc.h>
#include <tbx/atomic_counter.h>

//** Checks tbx_range_stack_string2range() and tbx_range_stack_range2string() in both modes, with bad input and with
//** an empty stack.  Prints "  WRONG  ..." for each failed check, then RESULT: PASS|FAIL (n wrong of N).

int n_checks = 0;

//*******************************************************************************
//  _do_test - out is NULL when the input has to be rejected
//*******************************************************************************

int _do_test(int i, char *in, char *out, int overlap_only)
{
    int err;
    char *final;
    tbx_stack_t *r;

    err = 0;
    n_checks++;
    r = tbx_range_stack_string2range(in, ";", overlap_only);
    final = tbx_range_stack_range2string(r, ";");
    if ((final != out) && ((final == NULL) || (out == NULL) || (strcmp(final, out) != 0))) {
        err = 1;
        printf("  WRONG  i=%d %s input=%s output=%s correct=%s\n", i, (overlap_only) ? "overlap" : "merge", in,
            (final) ? final : "NULL", (out) ? out : "NULL");
    }

    if (final) tbx_free(final);
    if (r) tbx_stack_free(r, 1);

    return(err);
}

//*******************************************************************************
//  _empty_test - An empty stack prints as ""
//*******************************************************************************

int _empty_test()
{
    int err;
    char *final;
    tbx_stack_t *r;

    n_checks++;
    r = tbx_stack_new();
    final = tbx_range_stack_range2string(r, ";");
    err = ((final == NULL) || (final[0] != '\0')) ? 1 : 0;
    if (err) printf("  WRONG  empty stack output=%s correct=\"\"\n", (final) ? final : "NULL");
    if (final) tbx_free(final);
    tbx_stack_free(r, 1);

    return(err);
}


//*******************************************************************************
//*******************************************************************************

int main(int argc, char **argv)
{
    int err;

    setvbuf(stdout, NULL, _IOLBF, 0);  //** So the WRONG lines aren't lost if a later check crashes

    err = 0;
    err += _do_test(0, "100:200;", "100:200;", 0);
    err += _do_test(1, "100:200;150:200;", "100:200;", 0);
    err += _do_test(2, "100:200;150:210;", "100:210;", 0);
    err += _do_test(3, "100:200;50:101;", "50:200;", 0);
    err += _do_test(4, "100:200;50:99;", "50:200;", 0);
    err += _do_test(5, "100:200;50:98;", "50:98;100:200;", 0);
    err += _do_test(6, "100:200;50:98;95:101;", "50:200;", 0);
    err += _do_test(7, "100:200;50:98;99:99;", "50:200;", 0);
    err += _do_test(8, "101:200;50:98;99:99;", "50:99;101:200;", 0);
    err += _do_test(9, "101:200;50:75;20:100;", "20:200;", 0);
    err += _do_test(10, "100:200;50:75;77:98", "50:75;77:98;100:200;", 0);
    err += _do_test(11, "100:200;50:75;77:98;76:99", "50:200;", 0);

    err += _do_test(12, "100:200;", "100:200;", 1);
    err += _do_test(13, "100:200;150:200;", "100:200;", 1);
    err += _do_test(14, "100:200;150:210;", "100:200;150:210;", 1);
    err += _do_test(15, "150:210;100:200;", "100:200;150:210;", 1);
    err += _do_test(16, "100:125;150:210;100:200;", "100:200;100:125;150:210;", 1);
    err += _do_test(17, "100:125;150:210;100:200;160:200;", "100:200;100:125;150:210;", 1);
    err += _do_test(18, "100:125;150:210;100:200;160:200;75:80;", "75:80;100:200;100:125;150:210;", 1);
    err += _do_test(19, "100:125;150:210;100:200;160:200;75:85;80:200;", "75:85;80:200;100:200;100:125;150:210;", 1);
    err += _do_test(20, "100:125;150:210;100:200;160:200;75:85;80:200;90:99;", "75:85;80:200;100:200;100:125;150:210;", 1);
    err += _do_test(21, "100:125;150:210;100:200;160:200;75:85;80:150;160:200;", "75:85;80:150;100:200;100:125;150:210;", 1);

    //** Bad input is rejected as a whole
    err += _do_test(22, "", NULL, 0);
    err += _do_test(23, "100:200;abc", NULL, 0);
    err += _do_test(24, "100:200;300", NULL, 0);
    err += _do_test(25, "100:200;300:", NULL, 0);
    err += _do_test(26, "100:200;300:250;", NULL, 0);
    err += _do_test(27, "100:200x;", NULL, 1);
    err += _do_test(28, "100:200;;", NULL, 0);
    err += _empty_test();

    printf("RESULT: %s (%d wrong of %d)\n", (err == 0) ? "PASS" : "FAIL", err, n_checks);
    return((err == 0) ? 0 : 1);
}

