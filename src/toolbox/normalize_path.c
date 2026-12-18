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

#include <string.h>
#include <stdlib.h>
#include <sys/types.h>
#include <regex.h>
#include <tbx/normalize_path.h>
#include <tbx/type_malloc.h>

//*****************************************************************************************
// tbx_normalize_check_make - Makes the regex tbx_path_is_normalized() uses.  Returns NULL if it can't be compiled
//*****************************************************************************************

regex_t *tbx_normalize_check_make(void)
{
    int err;
    regex_t *r;

    tbx_type_malloc(r, regex_t, 1);

    err = regcomp(r, "(^\\./)|(^\\.\\./)|(/\\.\\./)|(/\\./)|(//)|(/$)|(/\\.$)|(/\\.\\.$)", REG_NOSUB|REG_EXTENDED);
    if (err) {
        tbx_free(r);
        return(NULL);
    }

    return(r);
}

//*****************************************************************************************
// tbx_normalize_check_destroy - Destroys a regex from tbx_normalize_check_make()
//*****************************************************************************************

void tbx_normalize_check_destroy(regex_t *r)
{
    if (r) {
        regfree(r);
        tbx_free(r);
    }
}

//*****************************************************************************************
// tbx_path_is_normalized - Quickly determines if the given path is in normalized form.
//    Since this is just a check the path can be relative or absolute.  Returns 1 if it is and 0 if it
//    isn't or the check fails
//*****************************************************************************************

int tbx_path_is_normalized(regex_t *r, const char *path)
{
    int err;
    regmatch_t pmatch[1];

    err = regexec(r, path, 0, pmatch, 0);
    return((err == REG_NOMATCH) ? 1 : 0);
}

//*****************************************************************************************
// tbx_normalize_path - Normalizes an absolute path into buffer, which has to hold strlen(path)+1 bytes and
//     can't be path itself.  Repeated '/'s, "." and a trailing '/' are dropped, and each ".." removes the
//     name before it.  This is by name only: nothing is looked up, so a symlink isn't followed.  Returns
//     buffer, or NULL if the path isn't absolute or a ".." goes above the root.
//*****************************************************************************************

char *tbx_normalize_path(const char *path, char *buffer)
{
    int i, dpos, spos, n;

    if (path[0] != '/') return(NULL);

    dpos = 0;  //** buffer[0:dpos-1] has the names so far, each with its leading '/'
    i = 0;
    while (path[i] != '\0') {
        //** We start on a '/' so see if there are any more
        i++;
        while (path[i] == '/') i++;
        if (path[i] == '\0') break;  //** Kick out

        spos = i; //** This is the 1st char in the token after the last '/'

        //** Now find the next '/'
        i++;
        while ((path[i] != '/') && (path[i] != '\0')) i++;

        //** The token exists between [spos:i-1]
        n = i-spos;
        if ((n == 1) && (path[spos] == '.')) { //** Match: /./
            continue;  //** Just drop the token
        } else if ((n == 2) && (path[spos] == '.') && (path[spos+1] == '.')) { //** Match: /../
            //** Drop the last name by backing up to its '/'.  buffer starts with one if it has anything
            if (dpos == 0) return(NULL);  //** Above the root
            do {
                dpos--;
            } while (buffer[dpos] != '/');
        } else { //** Just a normal token to store
            memcpy(buffer + dpos, path + spos - 1, n+1);  //** Copy over the initial '/'
            dpos += n+1;  //** And the destination pos
        }
    }

    if (dpos == 0) {  //** It's the root
        buffer[0] = '/';
        buffer[1] = '\0';
    } else {
        buffer[dpos] = '\0';
    }

    return(buffer);
}

