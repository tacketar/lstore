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

#define _log_module_index 102

#include <stdio.h>
#include <stdarg.h>
#include <stdlib.h>

#include "tbx/append_printf.h"
#include "tbx/type_malloc.h"

//***************************************************************************
// append_printf_valist - Does the work for tbx_append_printf(), which describes
//     the return value and how *used changes.
//***************************************************************************

static int append_printf_valist(char *buffer, int *used, int nbytes, const char *fmt, va_list args)
{
    int n, nleft;

    nleft = nbytes - *used;
    if (nleft <= 0) return(-1);

    n = vsnprintf(&(buffer[*used]), nleft, fmt, args);
    if (n < 0) {  //** Bad format so drop anything it added
        buffer[*used] = '\0';
        return(n);
    }

    *used = *used + n;

    if (*used >= nbytes) n = -n;

    return(n);
}

//***************************************************************************
// tbx_append_printf - Appends data to the end of a string and also updates the
//     length.  Returns the number of characters appended.  If it doesn't all
//     fit in the nbytes buffer it's cut off, still NULL terminated, and a
//     negative value is returned.  *used still counts all of it, so it ends up
//     at nbytes or more and later appends do nothing and return -1.  Check for
//     *used >= nbytes before using *used as the length.  If the format fails a
//     negative value is returned and the string and *used don't change.
//***************************************************************************

int tbx_append_printf(char *buffer, int *used, int nbytes, const char *fmt, ...)
{
    int n;
    va_list args;

    va_start(args, fmt);
    n = append_printf_valist(buffer, used, nbytes, fmt, args);
    va_end(args);

    return(n);
}

//***************************************************************************
// tbx_alloc_append_printf - Appends data to the end of a string and automatically grows
//     the buffer and updates the length.  If *nbytes is 0 the buffer is allocated.
//     The buffer at least doubles when it grows.  Returns the number of characters
//     appended, or a negative value if the format is bad.
//***************************************************************************

int tbx_alloc_append_printf(char **buffer, int *used, int *nbytes, const char *fmt, ...)
{
    va_list args, acopy;
    int n, need;

    //** See how much room it takes.  vsnprintf() uses up its va_list so it gets a copy
    va_start(args, fmt);
    va_copy(acopy, args);
    n = vsnprintf(NULL, 0, fmt, acopy);
    va_end(acopy);
    if (n < 0) {
        va_end(args);
        return(n);
    }

    //** Make room for it and the NULL terminator
    need = *used + n + 1;
    if (*nbytes == 0) {
        *nbytes = (need > 256) ? need : 256;
        tbx_type_malloc(*buffer, char, *nbytes);
    } else if (need > *nbytes) {
        *nbytes = (need > 2*(*nbytes)) ? need : 2*(*nbytes);
        tbx_type_realloc(*buffer, char, *nbytes);
    }

    n = append_printf_valist(*buffer, used, *nbytes, fmt, args);
    va_end(args);

    return(n);
}
