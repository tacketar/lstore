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

#define _log_module_index 112

#include <ctype.h>
#include <errno.h>
#include <math.h>
#include <stdio.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

#include "tbx/assert_result.h"
#include "tbx/fmttypes.h"
#include "tbx/string_token.h"
#include "tbx/type_malloc.h"

// Forward declarations
static unsigned int escape_count(char *special_chars, char escape_char, char *data);
static int64_t split_token_into_number_and_scale(char *token);

char NULL_TERMINATOR = '\0';

//***************************************************************
// tbx_stk_strndup - Internal version of strndup using the
//      tbx_malloc calls.  Like strndup() it reads at most n bytes
//      of s, so s doesn't have to be terminated within them.
//***************************************************************

char *tbx_stk_strndup(const char *s, size_t n)
{
    size_t len;
    char *str;

    len = strnlen(s, n);
    tbx_type_malloc(str, char, len+1);
    memcpy(str, s, len);
    str[len] = '\0';

    return(str);
}

//***************************************************************
// tbx_stk_strdup - Internal version of strdup using the
//      tbx_malloc calls.
//***************************************************************

char *tbx_stk_strdup(const char *s)
{
    size_t len;
    char *str;

    len = strlen(s);

    tbx_type_malloc(str, char, len+1);
    strcpy(str, s);

    return(str);
}

//***************************************************************
// tbx_stk_strncpy - Safe version of strncpy() routine.  Copies at most size-1 characters, and no more than
//    fit in dest's n_dest bytes, and always terminates dest.  With no room at all dest is left alone.
//***************************************************************

char *tbx_stk_strncpy(char *dest, const char *src, size_t size, size_t n_dest)
{
    if (size > n_dest) size = n_dest;
    if (size == 0) return(dest);
    strncpy(dest, src, size-1);
    dest[size-1] = '\0';

    return(dest);
}

//***************************************************************
// tbx_stk_strncat - Safe version of strncat() routine.  Appends at most n_cat characters of src, and no more
//    than fit in dest's n_dest bytes, and always terminates dest.
//***************************************************************

char *tbx_stk_strncat(char *dest, const char *src, size_t n_cat, size_t n_dest)
{
    size_t len, max, n;

    if (n_dest == 0) return(dest);
    len = strnlen(dest, n_dest);
    if (len >= n_dest) {  //** It isn't terminated in its buffer so there's no room
        dest[n_dest-1] = '\0';
        return(dest);
    }

    max = n_dest - len - 1;
    if (n_cat > max) n_cat = max;
    n = strnlen(src, n_cat);
    memcpy(dest+len, src, n);
    dest[len+n] = '\0';

    return(dest);
}


//***************************************************************
// tbx_stk_string_remove_space - Removes the spaces from the string
//   Returns the new strlen
//***************************************************************

int tbx_stk_string_remove_space(char *str)
{
    int i, j = 0;

    if (str == NULL) return -1;

    for (i=0; str[i] != '\0'; i++) {
        if (!isspace((unsigned char)str[i])) {
            if (j!=i) str[j] = str[i];
            j++;
        }
    }

    if (j != i) str[j] = '\0';

    return(j);
}

//***************************************************************
// tbx_stk_string2args - Converts a string to argc/argv
//***************************************************************

int tbx_stk_string2args(char *str, int *argc, char ***eargv)
{
    int i, n, fin;
    char *bstate, **argv;

    n = 100;
    tbx_type_malloc_clear(argv, char *, n);

    i = 0;
    argv[i] = tbx_stk_string_token(str, " ", &bstate, &fin);
    while (fin == 0) {
        i++;
        if (i==n) {
            n += 10;
            tbx_type_realloc(argv, char *, n);
        }
        argv[i] = tbx_stk_string_token(NULL, " ", &bstate, &fin);
    }

    *argc = i;
    if (i == 0) {
        *argv = NULL;
    } else {
        tbx_type_realloc(argv, char *, i);
    }

    *eargv = argv;
    return(0);
}

//*****************************************************************
// string_token - Same as strtok_r except that instead of returing
//   a NULL it returns a '\0' which won't cause sscanf to barf.
//   IF no more strings exist finished == 1;
//*****************************************************************

char *tbx_stk_string_token(char *str, const char *sep, char **last, int *finished)
{
    char *token = strtok_r(str, sep, last);

    if (token == NULL) {
        token = &NULL_TERMINATOR;
        *finished = 1;
    } else {
        *finished = 0;
    }

    return(token);
}

//*****************************************************************
// argv2format - Converts an argument with \n, \t, etc to a proper
//     format for passing to printf.  A '\' that isn't followed by one
//     of them is kept as is.  The caller frees the result.
//*****************************************************************

char *tbx_stk_argv2format(char *arg)
{
    int i, j, k, n;
    char special[] = { 'a', 'b', 'f', 'n', 'r', 't', 'v', '\\' };
    char replace[] = { '\a', '\b', '\f', '\n', '\r', '\t', '\v', '\\' };
    char *str = tbx_stk_strdup(arg);

    n = strlen(arg);
    j = 0;
    for (i=0; i<n; i++) {
        if ((arg[i] == '\\') && (i+1 < n)) {
            for (k=0; k<8; k++) {
                if (arg[i+1] == special[k]) break;
            }
            if (k<8) {  //** Got one so replace both characters
                str[j] = replace[k];
                j++;
                i++;
                continue;
            }
        }
        str[j] = arg[i];
        j++;
    }

    str[j] = 0;
    return(str);
}


//*****************************************************************
// escape_string_token_to_end - Returns the rest of the string as one token.  If compress_delims is set the
//   delims at its beginning and end are dropped, but not an escaped one or the ones in between.  An escape
//   character keeps the one after it, and a trailing one is kept as is.  It's always the last token so
//   finished is set to 1 and last to NULL.
//*****************************************************************

char *tbx_stk_escape_string_token_to_end(char *str, const char *delims, char escape_char, int compress_delims, char **last, int *finished)
{
    int n, n_end, ndata;
    char *ptr, *token;

    ptr = (str == NULL) ? *last : str;
    *finished = 1;
    *last = NULL;
    if (ptr == NULL) return(&NULL_TERMINATOR);

    ndata = strlen(ptr);

    //** Skip any beginning delims
    n = 0;
    if (compress_delims != 0) {
        while ((n < ndata) && (index(delims, ptr[n]) != NULL)) {
            n++;
        }
    }

    //** This is where the token starts
    token = &(ptr[n]);

    //** Find where it ends.  Without compress_delims that's the end of the string.  Otherwise it's after the last
    //** character that isn't a delim, counting an escaped character and its escape as one
    n_end = ndata;
    if (compress_delims != 0) {
        n_end = n;
        while (n < ndata) {
            if ((ptr[n] == escape_char) && (n+1 < ndata)) {
                n += 2;
                n_end = n;
            } else if (index(delims, ptr[n]) == NULL) {
                n++;
                n_end = n;
            } else {
                n++;
            }
        }
    }

    ptr[n_end] = '\0';
    return(token);
}

//*****************************************************************
// escape_string_token - Same as string_token except it supports
//   parsing escape sequences.
//*****************************************************************

char *tbx_stk_escape_string_token(char *str, const char *delims, char escape_char, int compress_delims, char **last, int *finished)
{
    int n, ndata;
    char *ptr, *token;

    ptr = (str == NULL) ? *last : str;
    if (ptr == NULL) {
        *finished = 1;
        *last = NULL;
        return(&NULL_TERMINATOR);
    }

    ndata = strlen(ptr);

    //** Skip any beginning delims
    n = 0;
    if (compress_delims != 0) {
        while ((n < ndata) && (index(delims, ptr[n]) != NULL)) {
            n++;
        }
    }

    //** This is where the token starts
    token = &(ptr[n]);

    //** Cycle trough until we find the next delim.  An escape keeps the character after it, and a trailing one is kept as is
    while ((n < ndata) && (index(delims, ptr[n]) == NULL)) {
        if ((ptr[n] == escape_char) && (n+1 < ndata)) n++;
        n++;
    }

    //** Now null terminate the token
    ptr[n] = '\0';

    //** Update the state
    if (n >= (ndata-1)) {
        *last = NULL;
        *finished = 1;
    } else {   //** Update the location to the next char
        *last = &(ptr[n+1]);
        *finished = 0;
    }

    return(token);
}

//***********************************************************************
// escape_strchr - Same as strchr but supports escaping of text
//***********************************************************************

char *tbx_stk_escape_strchr(char escape_char, char *data, char match)
{
    int n, ndata;

    //** Cycle trough until we find a match
    ndata = strlen(data);
    n = 0;
    while ((n < ndata) && (data[n] != match)) {
        if (data[n] == escape_char) n++;
        n++;
    }

    if (n >= ndata) return(NULL);
    return(&(data[n]));
}


//***********************************************************************
// escape_count - Counts the number of escape characters
//***********************************************************************

static unsigned int escape_count(char *special_chars, char escape_char, char *data)
{
    unsigned int i, count;

    count = 0;
    for (i=0; data[i] != '\0'; i++) {
        if ((data[i] == escape_char) || (index(special_chars, data[i]) != NULL)) count++;
    }

    return(count);
}

//***********************************************************************
//  escape_text - Simple routine to escape text in a string
//***********************************************************************

char *tbx_stk_escape_text(char *special_chars, char escape_char, char *data)
{
    char *str;
    unsigned int n, i, j, nchar;

    n = escape_count(special_chars, escape_char, data);

    nchar = strlen(data);
    size_t output_len = nchar + n + 1;
    tbx_type_malloc_clear(str, char, output_len);

    j = 0;
    for (i=0; i<nchar; i++) {
        if ((data[i] == escape_char) || (index(special_chars, data[i]) != NULL)) {
           FATAL_UNLESS(j < output_len);
            str[j] = escape_char;
            j++;
        }

       FATAL_UNLESS(j < output_len);
        str[j] = data[i];
        j++;
    }

   FATAL_UNLESS(j < output_len);
    str[j] = '\0';

    return(str);
}

//***********************************************************************
//  unescape_text - Removes the escape text in a string
//***********************************************************************

char *tbx_stk_unescape_text(char escape_char, char *data)
{
    char *str;
    int ndata, i, j;

    ndata = strlen(data);
    tbx_type_malloc_clear(str, char, ndata + 1);

    j = 0;
    i = 0;
    while (j<ndata) {
        if (escape_char == data[j]) {
            j++;
            if (j<ndata) {
                str[i] = data[j];
                j++;
            }
        } else {
            str[i] = data[j];
            j++;
        }

        i++;
    }

    str[i] = '\0';
    return(str);
}

//***********************************************************************
//  unescape_strndup - Duplicates a string up to the len characters removing escape sequences
//     Specify len = -1 to dup the whole string
//***********************************************************************

char *tbx_stk_unescape_strndup(char escape_char, char *data, int len)
{
    char *str;
    int ndata, i, j;

    ndata = len;
    if (len == -1) ndata = strlen(data);
    tbx_type_malloc_clear(str, char, ndata + 1);

    j = 0;
    i = 0;
    while ((j<ndata) && (data[j] != '\0')) {
        if (escape_char == data[j]) {
            j++;
            if ((j<ndata) && (data[j] != '\0')) {
                str[i] = data[j];
                j++;
            }
        } else {
            str[i] = data[j];
            j++;
        }

        i++;
    }

    str[i] = '\0';
    return(str);
}


//***********************************************************************
// split_token_into_number_and_scale - Splits the token into
//    the number portion of the string and returns the scale factor.
//    The scale is K, M, G, T, P or E, in either case, for powers of 1000,
//    or with an i after it, like Ki, for powers of 1024.  A b is 1.  They go
//    up to E since tbx_stk_pretty_print_int_with_scale() uses them all.
//    NOTE:  The provided token is MODIFIED!
//***********************************************************************

static int64_t split_token_into_number_and_scale(char *token)
{
    int len = strlen(token);
    int64_t base = 1000;

    if (len == 0) return(1);  //** Nothing to do

    //** See which base we are using
    if ((token[len-1] == 'I') || (token[len-1] == 'i')) {
        base = 1024;
        token[len-1] = 0;
        len--;
        if (len == 0) return(base);
    }

    //** Now pick of the scale
    switch (token[len-1]) {
    case 'b' :
        base = 1;
        token[len-1] = 0;
        break;
    case 'K':
    case 'k':
        token[len-1] = 0;
        break;
    case 'M':
    case 'm':
        base = base * base;
        token[len-1] = 0;
        break;
    case 'G':
    case 'g':
        base = base * base * base;
        token[len-1] = 0;
        break;
    case 'T':
    case 't':
        base = base * base * base * base;
        token[len-1] = 0;
        break;
    case 'P':
    case 'p':
        base = base * base * base * base * base;
        token[len-1] = 0;
        break;
    case 'E':
    case 'e':
        base = base * base * base * base * base * base;  //** 1000^6 and 1024^6 still fit in an int64_t
        token[len-1] = 0;
        break;
    default :
        base = 1;
    }

    return(base);
}

//***********************************************************************
// string_get_integer - Parses the string and returns the integer.
//      The string can include a scale unit
//
//      A value too big for an int64_t, either the number or once it's
//      scaled, is an error.  Like strtoll() it returns INT64_MAX, or
//      INT64_MIN if it's negative, and sets errno to ERANGE.  errno is left
//      alone otherwise.  The error is logged and printed on stderr.  A string
//      without a number is 0.
//***********************************************************************

int64_t tbx_stk_string_get_integer(char *value)
{
    char string[100];
    int64_t scale, n;
    int save_errno = errno;

    strncpy(string, value, sizeof(string)-1);
    string[sizeof(string)-1] = '\0';
    scale = split_token_into_number_and_scale(string);
    errno = 0;
    n = strtoll(string, NULL, 10);
    if ((errno != ERANGE) && (n <= INT64_MAX / scale) && (n >= INT64_MIN / scale)) {
        errno = save_errno;
        return(n * scale);
    }

    n = (n < 0) ? INT64_MIN : INT64_MAX;
    log_printf(0, "ERROR: %s is too big for a 64-bit integer.  Using " I64T "\n", value, n);
    fprintf(stderr, "ERROR: %s is too big for a 64-bit integer.  Using " I64T "\n", value, n);
    errno = ERANGE;
    return(n);
}

//***********************************************************************
// string_get_double - Parses the string and returns the double.
//      The string can include a scale unit.  A string without a number is 0.
//***********************************************************************

double tbx_stk_string_get_double(char *value)
{
    char string[100];
    double scale, n;

    strncpy(string, value, sizeof(string)-1);
    string[sizeof(string)-1] = '\0';
    scale = split_token_into_number_and_scale(string);
    n = 0;  //** sscanf() leaves it alone if there's no number
    sscanf(string, "%lf", &n);
    n = scale * n;

    return(n);
}

//***********************************************************************
//  _time_add - Adds the number in str times mult to *dt.  str is all digits.  Returns 0, or -1 if there's
//     no number or the total doesn't fit in an apr_time_t
//***********************************************************************

static int _time_add(apr_time_t *dt, const char *str, int64_t mult)
{
    int64_t t;

    if (str[0] == '\0') return(-1);
    errno = 0;
    t = strtoll(str, NULL, 10);
    if ((errno == ERANGE) || (t > (INT64_MAX - *dt) / mult)) return(-1);
    *dt += t * mult;
    return(0);
}

//***********************************************************************
//   tbx_stk_string_get_time - Parses the string using the time format
//     converts it to apr_time_t format.  Each number is followed by its
//     unit: d, h, m, s or u (microseconds).  A bare number at the end is
//     microseconds.  An unknown unit, one with no number before it, or a
//     total too big for an apr_time_t is an error: it's logged and printed
//     on stderr and 0 is returned.  errno is left alone.
//***********************************************************************

apr_time_t tbx_stk_string_get_time(char *value)
{
    char string[100];
    char unit;
    int i, j, n, save_errno;
    int64_t mult;
    apr_time_t dt;

    strncpy(string, value, sizeof(string)-1);
    string[sizeof(string)-1] = '\0';
    n = strlen(string);

    save_errno = errno;
    dt = 0;
    j = 0;
    for (i=0; i<n; i++) {
        if (!isdigit((unsigned char)string[i])) {
            unit = string[i];
            string[i] = 0;
            switch (unit) {
            case 'D':
            case 'd':
                mult = apr_time_from_sec(24*3600);
                break;
            case 'H':
            case 'h':
                mult = apr_time_from_sec(3600);
                break;
            case 'M':
            case 'm':
                mult = apr_time_from_sec(60);
                break;
            case 'S':
            case 's':
                mult = apr_time_from_sec(1);
                break;
            case 'U':
            case 'u':
                mult = 1;
                break;
            default:
                log_printf(0, "Invalid Time specification: %c\n", unit);
                fprintf(stderr, "Invalid Time specification: %c\n", unit);
                errno = save_errno;
                return(0);
            }
            if (_time_add(&dt, string+j, mult) != 0) goto bad_number;

            j = i+1;
        }
    }

    //** Check if we have a bare number if so assume it's in apr_time_t format already
    if ((j<n) && (_time_add(&dt, string+j, 1) != 0)) goto bad_number;

    errno = save_errno;
    return(dt);

bad_number:
    log_printf(0, "Invalid Time specification: %s has a unit with no number before it or is too big\n", value);
    fprintf(stderr, "Invalid Time specification: %s has a unit with no number before it or is too big\n", value);
    errno = save_errno;
    return(0);
}

//***********************************************************************
//  pretty_print_int_with_scale - Stores the integer as a string using
//     the largest divisible scale factor. Buffer is used to
//     hold the converted number and must have 21 characters, or 23 with
//     fixed_size.
//     With fixed_size the unit is padded to 2 characters, so 5000 is "5K "
//     and 5 is "5  ", the way 5120 is "5Ki".
//
//     NOTE: If buffer==NULL then a new string is created and returned
//           which must be freed.
//***********************************************************************

char *tbx_stk_pretty_print_int_with_scale_full(int64_t value, char *buffer, int fixed_size)
{
    int64_t base, n;
    int i;
    char *unit="\0KMGTPE";

    if (value == 0) {  //** Every base divides 0 but it has no unit
        base = 1;
    } else if ((value % 1000) == 0) {
        base = 1000;
    } else if ((value % 1024) == 0) {
        base = 1024;
    } else {
        base = 1;
    }

    if (buffer == NULL) tbx_type_malloc(buffer, char, 30);

    if (base == 1) {  //** No unit
        sprintf(buffer, (fixed_size) ? I64T "  " : I64T, value);
        return(buffer);
    }

    //** The base divides it and it isn't 0, so there's always a unit and it's at most E
    n = value;
    for (i=0; i<7; i++) {
        if ((n % base) != 0) break;
        n = n / base;
    }

    if (base == 1024) {
        sprintf(buffer, I64T "%ci", n, unit[i]);
    } else {
        sprintf(buffer, (fixed_size) ? I64T "%c " : I64T "%c", n, unit[i]);
    }

    return(buffer);
}


//***********************************************************************

char *tbx_stk_pretty_print_int_with_scale(int64_t value, char *buffer)
{
    return(tbx_stk_pretty_print_int_with_scale_full(value, buffer, 0));
}

//***********************************************************************
//  pretty_print_double_with_scale - Stores the double as a string using
//     the largest divisible scale factor. Buffer is used to
//     hold the converted number and must have enough characters to store
//     the double.
//
//     base is either 1, 1000, or 1024.  The largest unit is E, so a bigger
//     value has more digits.  30 characters hold any value under 1e21.
//
//     NOTE: If buffer==NULL then a new string, big enough for any double,
//           is created and returned which must be freed.
//***********************************************************************

#define PP_DOUBLE_MAX 330  //** "%lf" of the biggest double is 316 characters, then a unit and padding

char *tbx_stk_pretty_print_double_with_scale_full(int base, double value, char *buffer, int fixed_size)
{
    double n;
    int i;
    char *unit="\0KMGTPE";

    if (buffer == NULL) {
        tbx_type_malloc(buffer, char, PP_DOUBLE_MAX);
    }

    if (base == 1) {
        sprintf(buffer, "%lf", value);
        return(buffer);
    }

    n = value;
    for (i=0; i<6; i++) {  //** Stops at E
        if (fabs(n) < base) {
            if (fabs(n) < 1000) break;
        }
        n = n / base;
    }


    if (base == 1024) {
        if (i == 0) {
            if (fixed_size) {
                sprintf(buffer, "%7.3lf  ", n);
            } else {
                sprintf(buffer, "%.3lf", n);
            }
        } else {
            if (fixed_size) {
                sprintf(buffer, "%7.3lf%ci", n, unit[i]);
            } else {
                sprintf(buffer, "%.3lf%ci", n, unit[i]);
            }
        }
    } else {
        if (i == 0) {
            if (fixed_size) {
                sprintf(buffer, "%7.3lf ", n);
            } else {
                sprintf(buffer, "%.3lf", n);
            }
        } else {
            if (fixed_size) {
                sprintf(buffer, "%7.3lf%c", n, unit[i]);
            } else {
                sprintf(buffer, "%.3lf%c", n, unit[i]);
            }
        }
    }

    return(buffer);
}

//***********************************************************************

char *tbx_stk_pretty_print_double_with_scale(int base, double value, char *buffer)
{
    return(tbx_stk_pretty_print_double_with_scale_full(base, value, buffer, 0));
}

//***********************************************************************
//
//  tbx_stk_pretty_print_time - Takes an APR time and prints it to the
//     supplied string in a parsable simple format.  By default days
//     are not printed unless use_days=1.
//
//     NOTE: If buffer==NULL then a new string is created and returned
//           which must be freed.
//
//***********************************************************************

char *tbx_stk_pretty_print_time(apr_time_t dt, int use_days, char *buffer)
{
    int days, hours, min, sec, usec;

    if (buffer == NULL) {
        tbx_type_malloc(buffer, char, 50);
    }

    hours  = apr_time_sec(dt) / 3600;
    min = (apr_time_sec(dt) / 60) % 60;
    sec = apr_time_sec(dt) % 60;
    usec = dt % apr_time_from_sec(1);

    if (use_days) {
        days = hours / 24;
        hours = hours % 24;

        sprintf(buffer, "%dd%02dh%02dm%02ds%06du", days, hours, min, sec,usec);
    } else {
        sprintf(buffer, "%dh%02dm%02ds%06du", hours, min, sec,usec);
    }

    return(buffer);
}

//***********************************************************************
// string_trim - Trims the spaces, not other whitespace, around a string.  It's done in place and the
//    trimmed string, which starts inside str, is returned
//***********************************************************************

char *tbx_stk_string_trim(char *str)
{
    char *start, *end;

    start = str;
    while (*start == ' ') start++;

    end = start + strlen(start);
    while ((end > start) && (end[-1] == ' ')) end--;
    *end = '\0';

    return(start);
}

