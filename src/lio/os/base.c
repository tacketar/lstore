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
// Routines for managing the segment loading framework
//***********************************************************************

#define _log_module_index 154

#include <tbx/apr_pool_wrapper.h>
#include <apr_thread_mutex.h>
#include <errno.h>
#include <libgen.h>
#include <regex.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <string.h>
#include <sys/stat.h>
#include <lio/lio.h>
#include <tbx/assert_result.h>
#include <tbx/atomic_counter.h>
#include <tbx/fmttypes.h>
#include <tbx/log.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
#include <tbx/varint.h>
#include <time.h>
#include <unistd.h>

#include "os.h"

tbx_notify_t *os_notify_handle = NULL;   //** Generic notify handler for use by the OS

//***********************************************************************
// lio_os_glob2regex - Converts a string in shell glob notation to regex
//***********************************************************************

char *lio_os_glob2regex(const char *glob)
{
    char *reg;
    int i, j, n, n_regex;

    n = strlen(glob);
    n_regex = 2*n + 10;
    tbx_type_malloc(reg, char, n_regex);

    j = 0;
    reg[j] = '^';
    j++;

    switch (glob[0]) {
    case ('.') :
        reg[j] = '\\';
        reg[j+1] = '.';
        j+=2;
        break;
    case ('*') :
        reg[j] = '.';
        reg[j+1] = '*';
        j+=2;
        break;
    case ('?') :
        reg[j] = '.';
        j++;
        break;
    default  :
        reg[j] = glob[0];
        j++;
        break;
    }

    for (i=1; i<n; i++) {
        switch (glob[i]) {
        case ('.') :
            reg[j] = '\\';
            reg[j+1] = '.';
            j+=2;
            break;
        case ('*') :
            if (glob[i-1] == '\\') {
                reg[j] = '*';
                j++;
            } else {
                reg[j] = '.';
                reg[j+1] = '*';
                j+=2;
            }
            break;
        case ('?') :
            reg[j] = (glob[i-1] == '\\') ? '?' : '.';
            j++;
            break;
        default    :
            reg[j] = glob[i];
            j++;
            break;
        }

        if (j>= n_regex-2) {
            n_regex *= 2;
            tbx_type_realloc(reg, char, n_regex);
        }

    }

    reg[j] = '$';
    reg[j+1] = 0;
    j += 2;

    tbx_type_realloc(reg, char, j);
    return(reg);
}

//***********************************************************************
// lio_os_globregex_parse - Parses a glob or regex and returns a compiled regex for use
//   The format of the string is :
//          glob:<glob expression>
//          regex:<regex expression>
//***********************************************************************

int lio_os_globregex_parse(regex_t *regex, const char *text)
{
    const char *rx;
    char *g;
    int err;

    g = NULL;
    if (strncmp(text, "glob:", 5) == 0) {
        g = lio_os_glob2regex(text + 5);
        rx = g;
    } else if (strncmp(text, "regex:", 6) == 0) {
        rx = text + 6;
    } else {
        log_printf(0, "ERROR: Missing expression type: %s\n", text);
        return(-1);
    }

    err = regcomp(regex, rx, REG_NOSUB|REG_EXTENDED);
    if (err) {
        log_printf(0, "ERROR: regcomp error=%d regex=%s\n", err,  rx);
    }

    if (g) tbx_free(g);

    return(err);
}

//***********************************************************************
// check_for_glob - Returns 1 if a glob character exists in the string
//   NOTE: If we have an escap characer, '\', we consider the string to
//         have a glob character and just let regcomp do the unescaping.
//***********************************************************************

int check_for_glob(char *glob)
{
    char *ptr;

    for (ptr = glob; *ptr != 0; ptr++) {
        if (*ptr == '\\') {  //** Escape char acter so kip it
            ptr++;
        } else if ((*ptr == '*') || (*ptr == '?') || (*ptr == '[') || (*ptr == ']')) {
            return(1);
        }
    }

    return(0);
}

//***********************************************************************
// lio_os_regex_is_fixed - Returns 1 if the regex is a fixed path otherwise 0
//***********************************************************************

int lio_os_regex_is_fixed(lio_os_regex_table_t *regex)
{

    if (regex->n == 0) return(1);
    if (regex->n == 1) return(regex->regex_entry[0].fixed);

    return(0);
}

//***********************************************************************
// lio_os_path_glob2regex_full - Converts a path glob to a regex table
//***********************************************************************

lio_os_regex_table_t *lio_os_path_glob2regex_full(const char *path, int is_literal)
{
    lio_os_regex_table_t *table;
    char *bstate, *p2, *frag, *f2, *ufrag;
    int i, j, n, fin, err, rerr;
    char regex_error[1024];

    if (path == NULL) {
        fprintf(stderr, "lio_os_path_glob2regex: ERROR! Mising path!\n");
        return(NULL);
    }

    p2 = (is_literal == 0) ? tbx_stk_strdup(path) : tbx_stk_escape_text("\\[].*", '\\', (char *)path);

    //** Determine the max number of path fragments
    j = 1;
    n = strlen(p2);
    for (i=0; i<n; i++) {
        if (p2[i] == '/') j++;
    }

    log_printf(15, "START path=%s max_frags=%d\n", path, j);

    //** Make the  table space.  There's at most one entry per fragment, and the check for a trailing fixed
    //** fragment at the end looks at the entry after the last one used, so leave room for it too.
    table = os_regex_table_create(j+1);


    //** Cycle through the fragments converting them
    i = 0;
    frag = tbx_stk_escape_string_token(p2, "/", '\\', 1, &bstate, &fin);
    fin = 0;
    table->regex_entry[0].expression = NULL;
    while (frag[0] != 0 ) {
        if (check_for_glob(frag) == 0) {
            ufrag = tbx_stk_unescape_strndup('\\', frag, -1);
            if (table->regex_entry[i].expression != NULL) {
                n = strlen(table->regex_entry[i].expression);
                table->regex_entry[i].fixed_prefix = n;
                n = n + strlen(frag) + 2;
                tbx_type_malloc(f2, char, n);
                snprintf(f2, n, "%s/%s", table->regex_entry[i].expression, ufrag);
                tbx_free(ufrag);
                tbx_free(table->regex_entry[i].expression);
                table->regex_entry[i].expression = f2;
            } else {
                table->regex_entry[i].fixed_prefix = 0;
                table->regex_entry[i].expression = ufrag;
            }

            table->regex_entry[i].fixed = 1;
        } else {
            if (table->regex_entry[i].fixed == 1) i++;

            table->regex_entry[i].expression = lio_os_glob2regex(frag);
            log_printf(15, "   i=%d glob=%s  regex=%s\n", i, frag, table->regex_entry[i].expression);
            err = regcomp(&(table->regex_entry[i].compiled), table->regex_entry[i].expression, REG_NOSUB|REG_EXTENDED);
            if (err != 0) {
                regex_error[0] = 0;
                rerr = regerror(err, &(table->regex_entry[i].compiled), regex_error, sizeof(regex_error));
                log_printf(0, "lio_os_path_glob2regex: Error with fragment %s err=%d rerr=%d regerror=%s\n", table->regex_entry[i].expression, err, rerr, regex_error);
                lio_os_regex_table_destroy(table);
                tbx_free(p2);
                return(NULL);
            }

            i++;
        }

        frag = tbx_stk_escape_string_token(NULL, "/", '\\', 1, &bstate, &fin);
    }

    table->n = (table->regex_entry[i].fixed == 1) ? i+1 : i; //** Adjust the table size

    if (tbx_log_level() >= 15) {
        for (i=0; i<table->n; i++) {
            log_printf(15, "i=%d fixed=%d frag=%s fixed_prefix=%d\n", i, table->regex_entry[i].fixed, table->regex_entry[i].expression, table->regex_entry[i].fixed_prefix);
        }
    }
    tbx_free(p2);
    return(table);
}

//***********************************************************************
// lio_os_path_glob2regex - Converts a path glob to a regex table
//***********************************************************************

lio_os_regex_table_t *lio_os_path_glob2regex(const char *path)
{
    return(lio_os_path_glob2regex_full(path, lio_gc->path_is_literal));
}

//***********************************************************************
// os_regex_table_create - Creates a regex table
//***********************************************************************

lio_os_regex_table_t *os_regex_table_create(int n)
{
    lio_os_regex_table_t *table;

    tbx_type_malloc_clear(table, lio_os_regex_table_t, 1);
    if ( n> 0) tbx_type_malloc_clear(table->regex_entry, lio_os_regex_entry_t, n);
    table->n = n;

    return(table);
}

//***********************************************************************
// lio_os_regex2table - Creates a regex table from the regular expression
//***********************************************************************

lio_os_regex_table_t *lio_os_regex2table(char *regex)
{
    int err;
    lio_os_regex_table_t *table;

    table = os_regex_table_create(1);

    table->regex_entry[0].expression = tbx_stk_strdup(regex);
    err = regcomp(&(table->regex_entry[0].compiled), table->regex_entry[0].expression, REG_NOSUB|REG_EXTENDED);
    if (err != 0) {
        log_printf(0, "Error with fragment %s err=%d\n", regex, err);
        table->regex_entry[0].fixed = 1;  //** Nothing was compiled so there's nothing to free
        lio_os_regex_table_destroy(table);
        return(NULL);
    }

    return(table);
}

//***********************************************************************
// lio_os_path_regex2table - Creates a path regex table from a regular expression for the whole path.  It's split at
//    each '/' into one entry per path level, and each level has to match the whole name, so ^ and $ are added if
//    missing.  Levels without any regex characters are matched as is, like the fixed parts of a glob.  Returns NULL
//    if a level isn't a valid regex.
//***********************************************************************

lio_os_regex_table_t *lio_os_path_regex2table(const char *path)
{
    lio_os_regex_table_t *table;
    lio_os_regex_entry_t *re;
    char *p2, *frag, *bstate, *f2;
    int i, j, n, err, head, tail;

    if (path == NULL) return(NULL);

    //** At most one entry per level, plus the one after the last that's looked at for a trailing fixed level
    j = 1;
    for (i=0; path[i] != '\0'; i++) {
        if (path[i] == '/') j++;
    }
    table = os_regex_table_create(j+1);

    p2 = tbx_stk_strdup(path);
    i = 0;
    for (frag = strtok_r(p2, "/", &bstate); frag != NULL; frag = strtok_r(NULL, "/", &bstate)) {
        re = &(table->regex_entry[i]);
        if (strpbrk(frag, ".[]()*+?{}|^$\\") == NULL) {  //** Nothing special so it's fixed
            if (re->expression != NULL) {  //** Add it to the fixed levels before it
                n = strlen(re->expression);
                re->fixed_prefix = n;
                n = n + strlen(frag) + 2;
                tbx_type_malloc(f2, char, n);
                snprintf(f2, n, "%s/%s", re->expression, frag);
                tbx_free(re->expression);
                re->expression = f2;
            } else {
                re->fixed_prefix = 0;
                re->expression = tbx_stk_strdup(frag);
            }
            re->fixed = 1;
        } else {
            if (re->fixed == 1) { i++; re = &(table->regex_entry[i]); }

            n = strlen(frag);
            head = (frag[0] == '^') ? 0 : 1;
            tail = ((frag[n-1] == '$') && ((n < 2) || (frag[n-2] != '\\'))) ? 0 : 1;
            tbx_type_malloc(re->expression, char, n + 3);
            snprintf(re->expression, n+3, "%s%s%s", (head) ? "^" : "", frag, (tail) ? "$" : "");
            err = regcomp(&(re->compiled), re->expression, REG_NOSUB|REG_EXTENDED);
            if (err != 0) {
                log_printf(0, "Error with fragment %s err=%d\n", re->expression, err);
                re->fixed = 1;   //** Nothing was compiled so there's nothing to free
                table->n = i+1;
                lio_os_regex_table_destroy(table);
                tbx_free(p2);
                return(NULL);
            }
            i++;
        }
    }

    table->n = (table->regex_entry[i].fixed == 1) ? i+1 : i;
    tbx_free(p2);
    return(table);
}

//***********************************************************************
// lio_os_regex_table_destroy - Destroys a regex table
//***********************************************************************

void lio_os_regex_table_destroy(lio_os_regex_table_t *table)
{
    int i;
    lio_os_regex_entry_t *re;

    if (table == NULL) return;  //** Kick out if not regex

    if (table->regex_entry != NULL) {
        for (i=0; i<table->n; i++) {
            re = &(table->regex_entry[i]);
            tbx_free(re->expression);
            if (re->fixed == 0) {
                regfree(&(re->compiled));
            }
        }

        tbx_free(table->regex_entry);
    }

    tbx_free(table);
}

//***********************************************************************
//  lio_os_path_split - Splits the path into a basename and dirname
//***********************************************************************

void lio_os_path_split(const char *mypath, char **dir, char **file)
{
    int i, n;
    char *c;
    char *path, *ptr;

    *file = NULL;
    path = (char *)mypath;

again:
    if (path[0] == '.') {
        if (path[1] == '.') {
            if (path[2] == '\0') {
                *dir = tbx_stk_strdup(".");
                if (*file) tbx_free(*file);
                *file = tbx_stk_strdup("..");
                goto finished;
            }
        } else if (path[1] == '\0') {
            *dir = tbx_stk_strdup(".");
            if (*file) tbx_free(*file);
            *file = tbx_stk_strdup(".");
            goto finished;
        }
    } else if ((path[0] == '/') && (path[1] == '\0')) {
        *dir = tbx_stk_strdup("/");
        if (*file) tbx_free(*file);
        *file = tbx_stk_strdup("/");
        goto finished;
    }

    c = rindex(path, '/');
    if (c == NULL) {
        *dir = tbx_stk_strdup(".");
        if (*file) tbx_free(*file);
        *file = tbx_stk_strdup(path);
        goto finished;
    }

    //** See if we terminate with a "/"
    if (*file) tbx_free(*file);
    *file = tbx_stk_strdup(c + 1);
    i = strlen(*file);
    if (i>0) {
        n = i;
        while ((*file)[n-1] == '/') n--;
        if (n != i) {
            tbx_free(*file);
            *file = NULL;
            i = c - path + n;
            ptr = tbx_stk_strndup(path, i);
            if (path != mypath) tbx_free(path);
            path = ptr;
            goto again;
        }
    } else {
        i = c - path;
        n = i;
        while (path[n-1] == '/') n--;
        if (n != i) {
            ptr = tbx_stk_strndup(path, i);
            if (path != mypath) tbx_free(path);
            path = ptr;
            goto again;
        } else {
            ptr = tbx_stk_strndup(path, i);
            if (path != mypath) tbx_free(path);
            path = ptr;
            path[n] = '\0';
            c = rindex(path, '/');
            if (*file != NULL) tbx_free(*file);
            *file = (c) ? tbx_stk_strdup(c + 1) : NULL;
        }
    }

    if (c == NULL) {
        *dir = tbx_stk_strdup(".");
        if (*file != NULL) tbx_free(*file);
        *file = (path != mypath) ? tbx_stk_strdup(path) : tbx_stk_strdup(mypath);
    } else {
        i = c - path;
        while ((i>0) && (path[i-1] == '/')) i--;
        if (i == 0) {
            *dir = tbx_stk_strdup("/");
        } else {
            tbx_type_malloc(*dir, char, i+1); memcpy(*dir, path, i); (*dir)[i] = '\0';
        }
    }

finished:
    if (mypath != path) tbx_free(path);
    return;
}

//***********************************************************************
// os_regex_table_pack - Packs a regex table into the buffer and returns
//   the number of chars used or a negative value representing the needed space
//***********************************************************************

int os_regex_table_pack(lio_os_regex_table_t *regex, unsigned char *buffer, int bufsize)
{
    int i, err, n, bpos, len;

    if (regex == NULL) {
        n = tbx_zigzag_encode(0, buffer);
        return(n);
    }

    err = 0;
    bpos = 0;
    n = -1;
    if ((bpos + 4) < bufsize) n = tbx_zigzag_encode(regex->n, &(buffer[bpos]));
    if (n < 0) {
        err = 1;
        n=4;
    }
    bpos += n;

    for (i=0; i<regex->n; i++) {
        log_printf(5, "level=%d fixed=%d fixed_prefix=%d expression=%s bpos=%d\n", i, regex->regex_entry[i].fixed, regex->regex_entry[i].fixed_prefix, regex->regex_entry[i].expression, bpos);
        n = -1;
        if ((bpos + 4) < bufsize) n = tbx_zigzag_encode(regex->regex_entry[i].fixed, &(buffer[bpos]));
        if (n < 0) {
            err = 1;
            n=4;
        }
        bpos += n;

        n = -1;
        if ((bpos + 4) < bufsize) n = tbx_zigzag_encode(regex->regex_entry[i].fixed_prefix, &(buffer[bpos]));
        if (n < 0) {
            err = 1;
            n=4;
        }
        bpos += n;

        len = strlen(regex->regex_entry[i].expression);
        n = -1;
        if ((bpos + 4) < bufsize) n = tbx_zigzag_encode(len, &(buffer[bpos]));
        if (n < 0) {
            err = 1;
            n=4;
        }
        bpos += n;
        if ((bpos+len) < bufsize) {
            memcpy(&(buffer[bpos]), regex->regex_entry[i].expression, len);
        } else {
            log_printf(5, "ERROR buffer to small!  exp=%s bpos=%d bufsize=%d exp_len=%d\n", regex->regex_entry[i].expression, bpos, bufsize, len);
            err = 1;
        }
        bpos += len;
    }

    if (err == 1) bpos = -bpos;

    log_printf(5, "nbytes used=%d\n", bpos);

    return(bpos);
}

//***********************************************************************
// os_regex_table_unpack - UnPacks a regex table from the buffer and returns
//   the regex table and also the number of characters used.  An empty table
//   is returned as NULL.  On failure NULL is returned and used is 0.
//***********************************************************************

lio_os_regex_table_t *os_regex_table_unpack(unsigned char *buffer, int bufsize, int *used)
{
    int i, err, n, bpos;
    int64_t value;
    lio_os_regex_table_t *regex;

    bpos = 0;
    n = tbx_zigzag_decode(&(buffer[bpos]), bufsize, &value);
    log_printf(5, "n_levels=" I64T " n=%d bufsize=%d\n", value, n, bufsize);

    if (n < 0) {
        *used = 0;
        return(NULL);
    }
    if (value == 0) {
        *used = n;
        return(NULL);
    }
    bpos += n;
    bufsize -= n;
    if ((value < 0) || (value > bufsize)) {  //** Every entry takes at least a byte
        *used = 0;
        return(NULL);
    }

    regex = os_regex_table_create(value);

    for (i=0; i<regex->n; i++) {
        n = tbx_zigzag_decode(&(buffer[bpos]), bufsize, &value);
        log_printf(5, "i=%d n=%d fixed=" I64T "\n", i, n, value);
        if (n < 0) goto fail;
        regex->regex_entry[i].fixed = value;
        bpos += n;
        bufsize -= n;

        n = tbx_zigzag_decode(&(buffer[bpos]), bufsize, &value);
        log_printf(5, "i=%d n=%d fixed_prefix=" I64T "\n", i, n, value);
        if (n < 0) goto fail;
        regex->regex_entry[i].fixed_prefix = value;
        bpos += n;
        bufsize -= n;

        n = tbx_zigzag_decode(&(buffer[bpos]), bufsize, &value);
        log_printf(5, "i=%d n=%d exp_len=" I64T " bufsize=%d bpos=%d\n", i, n, value, bufsize, bpos);
        if (n < 0) goto fail;
        bpos += n;
        bufsize -= n;

        if ((value >= 0) && (value <= bufsize)) {
            tbx_type_malloc(regex->regex_entry[i].expression, char, value+1);
            memcpy(regex->regex_entry[i].expression, &(buffer[bpos]), value);
            regex->regex_entry[i].expression[value] = 0;
            if (regex->regex_entry[i].fixed == 0) {
                err = regcomp(&(regex->regex_entry[i].compiled), regex->regex_entry[i].expression, REG_NOSUB|REG_EXTENDED);
                if (err != 0) goto fail;
            }
        } else {
            log_printf(5, "ERROR! Buffer short! level=%d fixed=%d fixed_prefix=%d expression_len=" I64T " bpos=%d bufsize=%d\n", i, regex->regex_entry[i].fixed, regex->regex_entry[i].fixed_prefix, value, bpos, bufsize);
            goto fail;
        }
        bpos += value;
        bufsize -= value;

        log_printf(5, "level=%d fixed=%d fixed_prefix=%d expression=%s bpos=%d\n", i, regex->regex_entry[i].fixed, regex->regex_entry[i].fixed_prefix, regex->regex_entry[i].expression, bpos);
    }

    *used = bpos;
    return(regex);

fail:
    lio_os_regex_table_destroy(regex);
    *used = 0;
    return(NULL);
}

//***********************************************************************
// os_local_filetype_stat - Determines the file type and also returns
//     the stat of the object and also what it's linked to if requested.
//
//     NOTE: It's safe to have both stat objects be the same struct
//           stat_link is ONLY used if the path is a symlink!
//***********************************************************************

int os_local_filetype_stat(const char *path, struct stat *stat_link, struct stat *stat_object)
{
    int err, ftype;

    ftype = 0;
    err = lstat(path, stat_object);  //** Assume it's not a symlink
    if (err == 0) {
        if (S_ISLNK(stat_object->st_mode)) {
            if (stat_object->st_nlink > 1) ftype = OS_OBJECT_HARDLINK_FLAG;
            *stat_link = *stat_object;  //** Got a symlink so track it
            err = stat(path, stat_object);
            ftype |= OS_OBJECT_SYMLINK_FLAG;
        }

        if (err == 0) {
            ftype |= lio_mode2os_flags(stat_object->st_mode);
            if (S_ISREG(stat_object->st_mode)) {
                if (stat_object->st_nlink > 1) ftype |= OS_OBJECT_HARDLINK_FLAG;
                if (S_IXUSR & stat_object->st_mode) ftype |= OS_OBJECT_EXEC_FLAG;
            }
        } else {
            ftype |= OS_OBJECT_FILE_FLAG|OS_OBJECT_BROKEN_LINK_FLAG;  //** Broken link so flag it as a file anyhow
        }
//QWERT    } else {
//QWERT        log_printf(1, "lstat error!  fname=%s errno=%d\n", path, errno);
    }

    return(ftype);
}

//***********************************************************************
// lio_os_removable_name - Returns 1 if the path ends in the name of an object and 0 if it's the root, or ends in . or ..
//    which aren't an entry that can be removed
//***********************************************************************

int lio_os_removable_name(const char *path)
{
    int n, start;

    n = strlen(path);
    while ((n > 0) && (path[n-1] == '/')) n--;
    start = n;
    while ((start > 0) && (path[start-1] != '/')) start--;

    if (n == start) return(0);
    if ((n - start == 1) && (path[start] == '.')) return(0);
    if ((n - start == 2) && (path[start] == '.') && (path[start+1] == '.')) return(0);
    return(1);
}

//***********************************************************************
// lio_os_local_filetype - Determines the file type
//***********************************************************************

int lio_os_local_filetype(const char *path)
{
    struct stat s;

    return(os_local_filetype_stat(path, &s, &s));
}

//***********************************************************************
// osrs_log_warm_if_needed - checks the attribute and if it's an attribute
//      the warmer cares about it logs it.
//***********************************************************************

void os_log_warm_if_needed(tbx_notify_t *olog, lio_creds_t *creds, char *fname, int ftype, int n_keys, char **key, int *v_size)
{
    int i;
    char *etext;

    //** We only get realpaths so unset the symlink flag if set
    if (ftype & OS_OBJECT_SYMLINK_FLAG) ftype = ftype ^ OS_OBJECT_SYMLINK_FLAG;

    for (i=0; i<n_keys; i++) {
        if (strncmp("system.", key[i], 7) == 0) {
            if (strcmp("exnode.data", key[i]+7) == 0) {
                etext = tbx_stk_escape_text(OS_FNAME_ESCAPE, '\\', fname);
                notify_printf(olog, 1, creds, "ATTR_WRITE(system.exnode.data, %d, %s)\n", ftype, etext);
                if (etext) tbx_free(etext);
            } else if (strcmp("exnode", key[i]+7) == 0) {
                etext = tbx_stk_escape_text(OS_FNAME_ESCAPE, '\\', fname);
                notify_printf(olog, 1, creds, "ATTR_WRITE(system.exnode, %d, %s)\n", ftype, etext);
                if (etext) tbx_free(etext);
            } else if (strcmp("write_errors", key[i]+7) == 0) {
                etext = tbx_stk_escape_text(OS_FNAME_ESCAPE, '\\', fname);
                if (v_size[i] < 0) {
                    notify_printf(olog, 1, creds, "ATTR_REMOVE(system.write_errors, %d, %s)\n", ftype, fname);
                } else {
                    notify_printf(olog, 1, creds, "ATTR_WRITE(system.write_errors, %d, %s)\n", ftype, fname);
                }
                if (etext) tbx_free(etext);
            }
        }
    }
}
