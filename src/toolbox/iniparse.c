#define _log_module_index 109

//#define _DISABLE_LOG 1

#include <apr_time.h>
#include <errno.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "tbx/append_printf.h"
#include "tbx/atomic_counter.h"
#include "tbx/iniparse.h"
#include "tbx/io.h"
#include "tbx/log.h"
#include "tbx/random.h"
#include "tbx/stack.h"
#include "tbx/string_token.h"
#include "tbx/type_malloc.h"

#define BUFMAX 8192
#define MAX_INCLUDE_DEPTH 1024  //** Most includes that can be nested.  This also stops include loops
#define MAX_PARAM_PASSES 20  //** Most passes over the parameters before it's called a parameter loop
#define MAX_PARAM_VALUE (1024*1024)  //** Longest a value can get from substitutions.  This stops runaway parameter loops
#define LINE_TOO_LONG 1      //** Line reading errors
#define LINE_READ_ERROR 2
#define PARAMS "_parameters"
#define VAR_DECLARE '$'
#define  VAR_RANDOM "RANDOM"

#define KV_DELIMS " \t=\r\n"  //** Separate a key and its value.  Blanks are spaces and tabs
#define NAME_DELIMS " \t\n"   //** End an include's file name or path

#define HINT_OPS_SIZE 5
static const char *hint_ops[] = { "--ini-hint-add", "--ini-hint-remove", "--ini-hint-replace", "--ini-hint-default", "--ini-hint-merge" };

typedef struct {
    FILE *fd;
    char *name;   //** Include file name for messages.  NULL for the top level
    char buffer[BUFMAX];
    int used;
    char *text;
    char *text_pos;
} bfile_entry_t;

typedef struct {  //** Used for Reading the ini file
    bfile_entry_t *curr;
    tbx_stack_t *stack;
    tbx_stack_t *include_paths;
    const char *jail_prefix;
    char jail_real[PATH_MAX];  //** The jail with any symlinks resolved
    int n_jail_len;
    int error;
} bfile_t;

struct tbx_inip_element_t {  //** Key/Value pair
    int substitution_check;
    char *key;
    char *value;
    struct tbx_inip_element_t *next;
};

struct tbx_inip_group_t {  //** Group
    int substitution_check;
    int n_kv_substitution_check;
    char *group;
    tbx_inip_element_t *list;
    struct tbx_inip_group_t *next;
};

struct tbx_inip_file_t {  //File
    tbx_inip_group_t *tree;
    int n_groups;
    int n_substitution_checks;
    int params_applied;  //** Parameters are resolved: it was loaded resolved or tbx_inip_apply_params() was called
    int param_errors;    //** and the errors it found the last time
    tbx_atomic_int_t ref_count;
    int auto_free_string;
    char *string;
};

struct tbx_inip_hint_t {  //** Overriding hint
    char *section;
    char *key;
    char *value;
    int op;
    int section_rank;
    int key_rank;
};

// Accessors
void tbx_inip_string_auto_destroy(tbx_inip_file_t *ifd) {
    ifd->auto_free_string = 1;
}

tbx_inip_file_t *tbx_inip_dup(tbx_inip_file_t *ifd) {
    tbx_atomic_inc(ifd->ref_count);
    return(ifd);
}
tbx_inip_element_t * tbx_inip_ele_first(tbx_inip_group_t *group) {
    return group->list;
}

char *tbx_inip_ele_get_key(tbx_inip_element_t *ele) {
    return ((ele) == NULL) ? NULL : (ele)->key;
}

char *tbx_inip_ele_get_value(tbx_inip_element_t *ele) {
    return ((ele) == NULL) ? NULL : (ele)->value;
}

tbx_inip_element_t *tbx_inip_ele_next(tbx_inip_element_t *ele) {
    return ((ele) == NULL) ? NULL : (ele)->next;
}
tbx_inip_group_t *tbx_inip_group_first(tbx_inip_file_t *inip) {
    return inip->tree;
}
char *tbx_inip_group_get(tbx_inip_group_t *g) {
    return g->group;
}
tbx_inip_group_t *tbx_inip_group_next(tbx_inip_group_t *g) {
    return ((g) == NULL) ? NULL : (g)->next;
}
int tbx_inip_group_count(tbx_inip_file_t *inip) {
    return inip->n_groups;
}
void tbx_inip_group_free(tbx_inip_group_t *g) {
    tbx_free(g->group);
}
void tbx_inip_group_set(tbx_inip_group_t *ig, char *value) {
    ig->group = value;
}

static tbx_inip_element_t *_find_key(tbx_inip_group_t *group, const char *name);

//***********************************************************************
// _param_find - Returns the parameter's element or NULL if it's not
//     defined.  Every [_parameters] section is searched and the last
//     definition wins, the same as for other keys.
//***********************************************************************

static tbx_inip_element_t *_param_find(tbx_inip_file_t *fd, const char *name)
{
    tbx_inip_group_t *g;
    tbx_inip_element_t *ele, *found;

    found = NULL;
    for (g = fd->tree; g != NULL; g = g->next) {
        if (strcmp(g->group, PARAMS) != 0) continue;
        ele = _find_key(g, name);
        if (ele) found = ele;
    }

    return(found);
}

//***********************************************************************
// substitute_params - Performs the parameter substitution. If a
//     substitution occurred a pointer to a newly malloced string is
//     returned.  Otherwise NULL is returned.  A name that isn't a parameter
//     is looked up in the environment.  A '$' that isn't followed by a '{' is
//     kept as is.  An undefined name is an error and is kept as is too, and
//     so is a "${" without a '}'.  If the result would be MAX_PARAM_VALUE
//     bytes or more it's an error and NULL is returned.
//***********************************************************************

static char *substitute_params(tbx_inip_file_t *fd, char *text, int *error, int report_error)
{
    char *start, *end, *last, *dest, *c, *value, *newtext, *textend, *vtmp, *param;
    int n, ndest, nmax, changed;
    uint32_t rnd;
    tbx_inip_element_t *pele;

    if (error) *error = 0;
    if (index(text, VAR_DECLARE) == NULL) return(NULL);  //** Nothing to do

    textend = text + strlen(text);
    nmax = textend - text + 1;
    tbx_type_malloc(dest, char, nmax);
    last = text;
    changed = 0;
    ndest = 0;
    do {
        value = NULL;
        start = index(last, VAR_DECLARE);
        if (start == NULL) {
            start = textend;
            end = textend-1;
            goto finished;
        }
        if (start > text) { //** check if we have an escape char
            if (start[-1] == '\\') {
                end = start++;
                goto finished;
            }
        }

        //** Do another substitution
        //** Next character should be '{' otherwise it's just a '$'
        if (start[1] != '{') {
            end = start++;
            goto finished;
        }

        //** Now scan for the '}'
        end = NULL;
        n = 0;
        for (c=start+2; c[0] != 0; c++) {
            if (c[0] == '}') {
                end = c;
                break;
            }
            n++;
        }
        if (end == NULL) {  //** No '}' so the rest is kept as is
            if (report_error) fprintf(stderr, "iniparse:  ERROR missing } in a substitution! text=%.100s\n", text);
            if (error) *error = 1;
            start = textend;
            end = textend-1;
            goto finished;
        }

        //** Copy the parameter over
        tbx_type_malloc(param, char, n+1);
        memcpy(param, start+2, n);
        param[n] = 0;

        //** Look up the parameter
        if (strcmp(param, VAR_RANDOM) == 0) {  //** Random number from 0 to 2^31-1
            rnd = 0;
            tbx_random_get_bytes(&rnd, sizeof(rnd));
            tbx_type_malloc(value, char, 20);
            snprintf(value, 20, "%u", (unsigned int)(rnd & 0x7FFFFFFF));
        } else if ((pele = _param_find(fd, param)) != NULL) {    //** Look it up
            value = tbx_stk_strdup((pele->value) ? pele->value : "");
        } else if ((vtmp = getenv(param)) != NULL) {  //** Not a parameter so see if it's an environment variable
            value = tbx_stk_strdup(vtmp);
        } else {
            if (report_error) fprintf(stderr, "iniparse:  ERROR undefined parameter! parm=%s\n", param);
            if (error) *error = 1;
            start = end + 1;  //** Undefined so it's kept as is
        }
        tbx_free(param);

finished:
        n = ndest + start - last + 1;
        if (value) n += strlen(value);
        if (n > MAX_PARAM_VALUE) {  //** Too big so probably a parameter loop
            if (report_error) fprintf(stderr, "iniparse:  ERROR substitutions make a value over %d bytes!  Is there a parameter loop? text=%.100s\n", MAX_PARAM_VALUE, text);
            if (error) *error = 1;
            if (value) tbx_free(value);
            tbx_free(dest);
            return(NULL);
        }
        if (n > nmax) {
            nmax = 2*n;
            tbx_type_realloc(dest, char, nmax);
        }
        //** Copy the prefix
        n = start - last;
        strncpy(dest+ndest, last, n);
        ndest += n;
        dest[ndest] = 0;

        //** Do the substitution
        if (value) {
            //** And the substitution
            strncpy(dest+ndest, value, nmax-ndest);
            ndest += strlen(value);
            dest[ndest] = 0;
            tbx_free(value);
            changed = 1;
        }

        last = end+1;
    } while (last[0] != 0);

    if (changed) {
        newtext = dest;
    } else {
        newtext = NULL;
        tbx_free(dest);
    }

    return(newtext);
}

//***********************************************************************
// resolve_params - Resolves the parameters in every [_parameters] section
//***********************************************************************

static int resolve_params(tbx_inip_file_t  *fd)
{
    int loop, n, changed, error, n_errors;
    char *str;
    tbx_inip_group_t  *g;
    tbx_inip_element_t  *ele;

    n_errors = 0;

    //** We need to loop over the params repeatedly reapplying the substitutions until
    //** nothing is done or we encounter a loop.  Parameters that are still changing
    //** after MAX_PARAM_PASSES passes are in a loop.
    n = 0;
    for (loop=0; loop<MAX_PARAM_PASSES; loop++) {
        n = 0;
        for (g = tbx_inip_group_first(fd); g != NULL; g = tbx_inip_group_next(g)) {
            if (strcmp(g->group, PARAMS) != 0) continue;

            for (ele = tbx_inip_ele_first(g); ele != NULL; ele = tbx_inip_ele_next(ele)) {
                changed = 0;
                if ((str = substitute_params(fd, ele->key, &error, 1)) != NULL) {
                    changed = 1;
                    tbx_free(ele->key);
                    ele->key = str;
                }
                n_errors += error;
                if ((str = substitute_params(fd, ele->value, &error, 1)) != NULL) {
                    changed = 1;
                    tbx_free(ele->value);
                    ele->value = str;
                }
                n_errors += error;

                n += changed;
                if ((changed) && (loop == MAX_PARAM_PASSES-1)) {
                    fprintf(stderr, "iniparse:  ERROR parameter %.100s is still changing after %d passes!  Is there a parameter loop?\n", ele->key, MAX_PARAM_PASSES);
                }
            }
        }

        if (n == 0) break;  //** Nothing done so kick out
    }

    if (n > 0) n_errors++;  //** Still changing so it's a loop

    return(n_errors);
}


//***********************************************************************
// tbx_inip_apply_params - Applies the parameters to all the groups and elements
//***********************************************************************

int tbx_inip_apply_params(tbx_inip_file_t  *fd)
{
    tbx_inip_group_t  *g;
    tbx_inip_element_t  *ele;
    char *str;
    int n_errors, error;

    fd->n_substitution_checks = 0;  //** Flag that we've applied the param substitutions
    fd->params_applied = 1;

    n_errors = resolve_params(fd);

    for (g = tbx_inip_group_first(fd); g != NULL; g = tbx_inip_group_next(g)) {
        if (g->substitution_check) {
            if ((str = substitute_params(fd, g->group, &error, 1)) != NULL) {
                tbx_free(g->group);
                g->group = str;
            }
            n_errors += error;
        }

        if (g->n_kv_substitution_check) {
            for (ele = tbx_inip_ele_first(g); ele != NULL; ele = tbx_inip_ele_next(ele)) {
                if (ele->substitution_check) {
                    if ((str = substitute_params(fd, ele->key, &error, 1)) != NULL) {
                        tbx_free(ele->key);
                        ele->key = str;
                    }
                    n_errors += error;
                    if ((str = substitute_params(fd, ele->value, &error, 1)) != NULL) {
                        tbx_free(ele->value);
                        ele->value = str;
                    }
                    n_errors += error;
                }
            }
        }
    }

    fd->n_substitution_checks = 0;  //** No need to run this again
    fd->param_errors = n_errors;

    return(n_errors);
}

//***********************************************************************
// _jail_set - Sets the jail prefix for includes.  The jail is used with
//     any symlinks resolved since it's compared with resolved include paths.
//     No jail means no includes are allowed and "/" allows everything.
//***********************************************************************

static void _jail_set(bfile_t *bfd, const char *jail_prefix)
{
    bfd->jail_prefix = jail_prefix;
    if ((jail_prefix) && (strlen(jail_prefix) > 1)) {
        if (realpath(jail_prefix, bfd->jail_real) != NULL) bfd->jail_prefix = bfd->jail_real;
    }
    bfd->n_jail_len = (bfd->jail_prefix) ? strlen(bfd->jail_prefix) : 0;
}

//***********************************************************************
// _jail_check - Checks if the opened file resides in the jail prefix and
//     returns 1 if it does and 0 otherwise.  The path checked is the one
//     the kernel has for the open file so changing a symlink after the open
//     can't fool it.  Without /proc the file's name is used.
//***********************************************************************

static int _jail_check(FILE *fd, const char *fname, const char *jail_prefix, int n_jail_len)
{
    char rpath[PATH_MAX+1], fdpath[64];
    char *rp;
    ssize_t n;

    if (n_jail_len == 0) return(0); //** No include files are allowed
    if (n_jail_len == 1) return(1); //** Everything matches a "/"

    snprintf(fdpath, sizeof(fdpath), "/proc/self/fd/%d", fileno(fd));
    n = readlink(fdpath, rpath, PATH_MAX);
    if ((n > 0) && (n < PATH_MAX)) {
        rpath[n] = '\0';
        rp = rpath;
    } else if (access("/proc/self/fd", F_OK) != 0) {  //** No /proc so go by the name
        rp = realpath(fname, rpath);
    } else {
        rp = NULL;
    }
    if (!rp) return(0);  //** No valid path so kick out

    if (strncmp(rp, jail_prefix, n_jail_len) != 0) return(0); //** No match so kick out

    //** Got a possible match if we made it here
    if (jail_prefix[n_jail_len-1] == '/') {  //** Jail has a terminating '/' so no need to check further
        return(1);
    } else if ((rp[n_jail_len] == '\0') || (rp[n_jail_len] == '/')) { //** The jail itself or something under it and not a similarly spelled name
        return(1);
    }

    return(0);
}

//***********************************************************************
// bfile_fopen - Opens the requested file.  An absolute path is opened as
//     is.  A relative one is looked for in each include path in turn: the
//     config file's directory when it was read from a file, then the CWD,
//     then the %include_path directories in the order given.  The 1st one
//     found in the jail is used.  If none is found NULL is returned.
//***********************************************************************

static FILE *bfile_fopen(tbx_stack_t *include_paths, char *fname, const char *jail_prefix, int n_jail_len)
{
    FILE *fd;
    char fullpath[BUFMAX];
    char *path;

    if (fname[0] == '/') { //** Absolute path so just try and open it
        fd = tbx_io_fopen(fname, "r");
        if (fd) { //** Check the path
            if (_jail_check(fd, fname, jail_prefix, n_jail_len)) return(fd);
            tbx_io_fclose(fd);
            return(NULL);
        }
        return(NULL);
    }

    //** Relative path so cycle through the prefixes
    tbx_stack_move_to_top(include_paths);
    while ((path = tbx_stack_get_current_data(include_paths)) != NULL) {
        snprintf(fullpath, BUFMAX, "%s/%s", path, fname);
        fd = tbx_io_fopen(fullpath, "r");
        log_printf(15, "checking path=%s fname=%s fullpath=%s fd=%p\n", path, fname, fullpath, fd);
        if (fd != NULL) { //** Found a possible match so check if it's in the jail
            if (_jail_check(fd, fullpath, jail_prefix, n_jail_len)) return(fd);
            tbx_io_fclose(fd);  //** Not in the jail so try another prefix
        }

        tbx_stack_move_down(include_paths);
    }

    return(NULL);
}

//***********************************************************************
// _dir_of - Cuts the file name off the path, leaving its directory.  A
//     file in "/" leaves "/".
//***********************************************************************

static void _dir_of(char *path)
{
    char *c = rindex(path, '/');

    if (c == path) {
        c[1] = '\0';
    } else if (c) {
        c[0] = '\0';
    }
}

//***********************************************************************
// _entry_free - Closes the entry's file, unless it's stdin, and frees it
//***********************************************************************

static void _entry_free(bfile_entry_t *entry)
{
    if ((entry->fd) && (entry->fd != stdin)) tbx_io_fclose(entry->fd);
    if (entry->name) tbx_free(entry->name);
    tbx_free(entry);
}

//***********************************************************************
// bfile_cleanup - Cleans up and closes all the open files on error
//***********************************************************************

static void bfile_cleanup(tbx_stack_t *stack)
{
    bfile_entry_t *entry;

    if (!stack) return;

    while ((entry = (bfile_entry_t *)tbx_stack_pop(stack)) != NULL) {
        _entry_free(entry);
    }
}

//***********************************************************************
// _is_continued - Returns 1 if the n characters in s end in a '\' and a
//     newline.  The '\' can't be escaped itself so it takes an odd number
//     of them.
//***********************************************************************

static int _is_continued(const char *s, int n)
{
    int i;

    if ((n < 2) || (s[n-1] != '\n')) return(0);
    for (i=n-2; (i>=0) && (s[i] == '\\'); i--) {}
    return((((n-2) - i) % 2) == 1);
}

//***********************************************************************
//  _fetch_text - Fetches the next line of text.  A "\r\n" line ending is
//     read as a "\n".  A line ending in a '\' is joined with the next line.
//     Returns NULL at the end of the text.  If the line doesn't fit in the
//     buffer *bad is set to LINE_TOO_LONG and NULL is returned.
//***********************************************************************

static char *_fetch_text(char *buf, int bsize, bfile_entry_t *entry, int *bad)
{
    char *c = entry->text_pos;
    int n;

    *bad = 0;
    if (c == NULL) return(NULL);

    n = 0;
    while (1) {
        if (*c == '\0') {  //** End of the text.  This also drops a continuation on the last line
           buf[n] = '\0';
           entry->text_pos = NULL;
           return(buf);
        } else if (n == bsize-1) {  //** No room left for the NULL terminator
           *bad = LINE_TOO_LONG;
           return(NULL);
        }

        buf[n] = *c;
        n++;
        c++;
        if (buf[n-1] == '\n') {
            if ((n >= 2) && (buf[n-2] == '\r')) {  //** A "\r\n" ending is a "\n"
                buf[n-2] = '\n';
                n--;
            }
            if (_is_continued(buf, n)) {  //** Continued so the next line replaces the '\' and newline
                n -= 2;
            } else {
                buf[n] = '\0';  //** Make sure to NULL terminate
                entry->text_pos = c;
                return(buf);
            }
        }
    }
}

//***********************************************************************
//  fgets_multiline - Same as fgets but a "\r\n" line ending is read as a
//     "\n" and a line ending in a '\' is joined with the next line like
//     _fetch_text does.  Returns NULL at EOF.  If the line doesn't fit in
//     the buffer *bad is set to LINE_TOO_LONG, or to LINE_READ_ERROR if
//     reading fails, and NULL is returned.
//***********************************************************************

static char *fgets_multiline(char *s, int size, FILE *stream, int *bad)
{
    int n, c;

    *bad = 0;
    n = 0;

    do {
        //** Get the next line
        if (fgets(s + n, size - n, stream) == NULL) {  //** Nothing left
            if (ferror(stream)) {
                *bad = LINE_READ_ERROR;
                return(NULL);
            }
            if (n == 0) return(NULL);
            s[n] = '\0';  //** The file ended after a continuation so drop the continuation
            return(s);
        }
        n += strlen(s + n);

        if ((n == 0) || (s[n-1] != '\n')) {  //** No newline so it's the last line or it didn't fit
            c = getc(stream);
            if (c == EOF) {
                if (!ferror(stream)) return(s);
                *bad = LINE_READ_ERROR;
                return(NULL);
            }
            ungetc(c, stream);
            *bad = LINE_TOO_LONG;
            return(NULL);
        }

        if ((n >= 2) && (s[n-2] == '\r')) {  //** A "\r\n" ending is a "\n"
            s[n-2] = '\n';
            s[n-1] = '\0';
            n--;
        }

        if (!_is_continued(s, n)) return(s);  //** Not continued so we're done

        n -= 2;  //** Continued so the next line replaces the '\' and newline
    } while (1);
}

//***********************************************************************
// _directive - Returns where the directive's argument starts if the line,
//     after any blanks, is the directive followed by a blank or the end of
//     the line, and NULL otherwise
//***********************************************************************

static char *_directive(char *line, const char *name)
{
    int n = strlen(name);

    while ((*line == ' ') || (*line == '\t')) line++;
    if (strncmp(line, name, n) != 0) return(NULL);
    if ((line[n] == ' ') || (line[n] == '\t') || (line[n] == '\n') || (line[n] == '\0')) return(line + n);
    return(NULL);
}

//***********************************************************************
// _unescape - Drops the '\' escapes from the string in place.  A '\' keeps
//     the character after it, and a trailing one is dropped.
//***********************************************************************

static char *_unescape(char *str)
{
    char *r = str, *w = str;

    while (*r) {
        if (*r == '\\') {
            r++;
            if (*r == '\0') break;
        }
        *w++ = *r++;
    }
    *w = '\0';

    return(str);
}

//***********************************************************************
// _get_line - Reads a line of text from the file.  An %include or
//     %include_path can have blanks before it and its argument is separated
//     from it by blanks.  A blank or '#' in the argument is escaped with a
//     '\', and the escapes are dropped before it's used.  Without a jail an include is an error and nothing
//     is opened.  An include's lines come next, then the rest of the file.
//***********************************************************************

static char * _get_line(bfile_t *bfd, int *err)
{
    bfile_entry_t *entry;
    char *comment;
    char *fname, *last, *arg;
    int fin, bad, read_errno;

    *err = bfd->error;
    if (bfd->error != 0) return(NULL);  //** Already hit an error so stop reading
    if (bfd->curr == NULL) return(NULL);

    if (bfd->curr->used == 1) return(bfd->curr->buffer);

again:
    comment = (bfd->curr->text) ? _fetch_text(bfd->curr->buffer, BUFMAX, bfd->curr, &bad) : fgets_multiline(bfd->curr->buffer, BUFMAX, bfd->curr->fd, &bad);
    read_errno = errno;
    if (comment) { log_printf(15, "_get_line: fgets=%s\n", comment); }

    if (bad) {
        fname = (bfd->curr->name) ? bfd->curr->name : "the config";
        if (bad == LINE_TOO_LONG) {
            log_printf(0, "_get_line: ERROR: a line in %s is too long.  The limit is %d bytes including the newline\n", fname, BUFMAX-1);
            fprintf(stderr, "_get_line: ERROR: a line in %s is too long.  The limit is %d bytes including the newline\n", fname, BUFMAX-1);
        } else {
            log_printf(0, "_get_line: ERROR: problem reading %s: %s\n", fname, strerror(read_errno));
            fprintf(stderr, "_get_line: ERROR: problem reading %s: %s\n", fname, strerror(read_errno));
        }
        *err = -1;
        bfd->error = -1;
        return(NULL);
    }

    if (comment == NULL) {  //** EOF
        _entry_free(bfd->curr);

        bfd->curr = (bfile_entry_t *) tbx_stack_pop(bfd->stack);
        if (bfd->curr == NULL) return(NULL);   //** EOF
        goto again;  //** Back to the file that included it
    }

    //** Remove any comments
    comment = tbx_stk_escape_strchr('\\', bfd->curr->buffer, '#');
    if (comment != NULL) comment[0] = '\0';

    if ((arg = _directive(bfd->curr->buffer, "%include")) != NULL) { //** In include so open it and read from it
        fname = _unescape(tbx_stk_escape_string_token(arg, NAME_DELIMS, '\\', 1, &last, &fin));
        log_printf(10, "_get_line: Opening include file %s\n", fname);

        if (fname[0] == '\0') {  //** No file name
            log_printf(-1, "_get_line: ERROR: %%include without a file name in %s\n", (bfd->curr->name) ? bfd->curr->name : "the config");
            fprintf(stderr, "_get_line: ERROR: %%include without a file name in %s\n", (bfd->curr->name) ? bfd->curr->name : "the config");
            *err = -1;
            bfd->error = -1;
            return(NULL);
        }

        if (bfd->n_jail_len == 0) {  //** No jail so no includes.  The file isn't opened since that could block
            log_printf(-1, "_get_line: ERROR: includes aren't allowed here: %s\n", fname);
            fprintf(stderr, "_get_line: ERROR: includes aren't allowed here: %s\n", fname);
            *err = -1;
            bfd->error = -1;
            return(NULL);
        }

        if (tbx_stack_count(bfd->stack) >= MAX_INCLUDE_DEPTH) {  //** Too deep so probably an include loop
            log_printf(-1, "_get_line: ERROR: includes are nested more than %d deep at %s.  Is there an include loop?\n", MAX_INCLUDE_DEPTH, fname);
            fprintf(stderr, "_get_line: ERROR: includes are nested more than %d deep at %s.  Is there an include loop?\n", MAX_INCLUDE_DEPTH, fname);
            *err = -1;
            bfd->error = -1;
            return(NULL);
        }

        tbx_type_malloc(entry, bfile_entry_t, 1);
        entry->fd = bfile_fopen(bfd->include_paths, fname, bfd->jail_prefix, bfd->n_jail_len);
        if (entry->fd == NULL) {  //** Can't open the file
            log_printf(-1, "_get_line: Problem opening include file !%s!\n", fname);
            fprintf(stderr, "_get_line: Problem opening include file !%s!\n", fname);
            tbx_free(entry);
            *err = -1;
            bfd->error = -1;
            return(NULL);
        }
        entry->name = tbx_stk_strdup(fname);
        entry->used = 0;
        tbx_stack_push(bfd->stack, (void *)bfd->curr);
        bfd->curr = entry;

        goto again;  //** Read from the include
    } else if ((arg = _directive(bfd->curr->buffer, "%include_path")) != NULL) { //** Add an include path to the search list
        fname = _unescape(tbx_stk_escape_string_token(arg, NAME_DELIMS, '\\', 1, &last, &fin));
        log_printf(10, "_get_line: Adding include path %s\n", fname);
        if (fname[0] == '\0') {  //** No path
            log_printf(-1, "_get_line: ERROR: %%include_path without a path in %s\n", (bfd->curr->name) ? bfd->curr->name : "the config");
            fprintf(stderr, "_get_line: ERROR: %%include_path without a path in %s\n", (bfd->curr->name) ? bfd->curr->name : "the config");
            *err = -1;
            bfd->error = -1;
            return(NULL);
        }
        tbx_stack_move_to_bottom(bfd->include_paths);
        tbx_stack_insert_below(bfd->include_paths, tbx_stk_strdup(fname));
        goto again;  //** Loop back and get another line
    }

    log_printf(15, "_get_line: buffer=%s\n", bfd->curr->buffer);
    bfd->curr->used = 1;
    return(bfd->curr->buffer);
}


//***********************************************************************
// _group_start - Returns where the section heading starts if the line is
//     one and NULL otherwise.  A heading's first non-blank character is a
//     '['.  Anywhere else a '[' is just part of the text.
//***********************************************************************

static char *_group_start(char *text)
{
    char *c = text;

    while ((*c == ' ') || (*c == '\t')) c++;
    return((*c == '[') ? c : NULL);
}

//***********************************************************************
// new_ele - Makes a new Key/value element
//***********************************************************************
static tbx_inip_element_t *new_ele(char *key, char *val)
{
    tbx_inip_element_t *ele;

    tbx_type_malloc(ele,  tbx_inip_element_t, 1);
    ele->substitution_check = (index(key, VAR_DECLARE) == NULL) ? 0 : 1;
    ele->substitution_check += (index(val, VAR_DECLARE) == NULL) ? 0 : 1;
    ele->key = key;
    ele->value = val;
    ele->next = NULL;
    return(ele);
}

//***********************************************************************
//  _parse_ele - Parses the next key and value in the section and returns
//     NULL at the next section or the end.  The key and value are separated
//     by an '=' or blanks, which are spaces and tabs, and blanks around them
//     are dropped.  A key followed by an '=' is kept even with
//     nothing after it, as an empty value.  A key by itself is dropped, no
//     matter what follows it on the line.
//***********************************************************************

static tbx_inip_element_t *_parse_ele(bfile_t *bfd)
{
    char *text, *key, *val, *last, *isgroup, *eq;
    int fin, err;
    tbx_inip_element_t *ele;

    while ((text = _get_line(bfd, &err)) != NULL) {
        isgroup = _group_start(text);  //** Start of a new group
        if (isgroup != NULL) {
            log_printf(15, "_parse_ele: New group! text=%s\n", text);
            return(NULL);
        }

        bfd->curr->used = 0;

        eq = tbx_stk_escape_strchr('\\', text, '=');  //** The 1st '=' if any.  Taking the key doesn't move it
        key = tbx_stk_escape_string_token(text, KV_DELIMS, '\\', 1, &last, &fin);
        log_printf(15, "_parse_ele: key=!%s!\n", key);
        if (key[0] == '\0') continue;  //** Blank line

        val = (fin == 0) ? tbx_stk_escape_string_token_to_end(NULL, KV_DELIMS, '\\', 1, &last, &fin) : "";
        if ((val[0] == '\0') && ((eq == NULL) || (eq < key))) continue;  //** No value and no '=' after the key

        ele = new_ele(tbx_stk_strdup(key), tbx_stk_strdup(val));
        log_printf(15, "_parse_ele: key=%s value=%s\n", ele->key, ele->value);
        return(ele);
    }

    if (text) log_printf(15, "_parse_ele: END text=%s\n", text);

    return(NULL);

}

//***********************************************************************
//  _parse_group - Parses the group
//***********************************************************************

static void _parse_group(bfile_t *bfd, tbx_inip_group_t *group)
{
    tbx_inip_element_t *ele, *prev;

    ele = _parse_ele(bfd);
    if (ele) group->n_kv_substitution_check += ele->substitution_check;
    group->list = ele;
    if (!ele) return;

    prev = ele;
    ele = _parse_ele(bfd);
    while (ele != NULL) {
        group->n_kv_substitution_check += ele->substitution_check;
        prev->next = ele;
        prev = ele;
        ele = _parse_ele(bfd);
    }
}

//***********************************************************************
// new_group
//***********************************************************************

static tbx_inip_group_t *new_group(char *name)
{
    tbx_inip_group_t *g;

    tbx_type_malloc(g, tbx_inip_group_t, 1);
    g->substitution_check = (index(name, VAR_DECLARE) == NULL) ? 0 : 1;
    g->n_kv_substitution_check = g->substitution_check;
    g->group = name;
    g->list = NULL;
    g->next = NULL;
    return(g);
}

//***********************************************************************
// _trim_blanks - Drops the spaces and tabs at both ends of the string
//***********************************************************************

static char *_trim_blanks(char *str)
{
    char *end;

    while ((*str == ' ') || (*str == '\t')) str++;
    end = str + strlen(str);
    while ((end > str) && ((end[-1] == ' ') || (end[-1] == '\t'))) end--;
    *end = '\0';

    return(str);
}

//***********************************************************************
//  _next_group - Retrieves the next group from the input file.  Blanks
//     around the section name are dropped.
//***********************************************************************

static tbx_inip_group_t *_next_group(bfile_t *bfd)
{
    char *text, *start, *end;
    tbx_inip_group_t *g;
    int err;

    while ((text = _get_line(bfd, &err)) != NULL) {
        bfd->curr->used = 0;

        start = _group_start(text);
        if (start != NULL) {   //** Got a match!
            end = tbx_stk_escape_strchr('\\', start, ']');
            if (end == NULL) {
                fprintf(stderr, "_next_group: ERROR: missing ] for group heading.  Parsing line: %s\n", text);
                log_printf(0, "_next_group: ERROR: missing ] for group heading.  Parsing line: %s\n", text);
                bfd->error = 1;
                return(NULL);
            }

            end[0] = '\0';  //** Terminate the ending point
            start++;  //** Move the starting point to the next character

            text = _trim_blanks(start); //** Trim the whitespace
            g = new_group(tbx_stk_strdup(text));
            log_printf(15, "_next_group: group=%s\n", g->group);
            _parse_group(bfd, g);
            return(g);
        }
    }

    return(NULL);
}

//***********************************************************************
//  _free_element - Frees an individual key/value pair
//***********************************************************************

static void _free_element(tbx_inip_element_t *ele)
{
    tbx_free(ele->key);
    tbx_free(ele->value);
    tbx_free(ele);
}

//***********************************************************************
//  _free_list - Frees memory associated with the list
//***********************************************************************

static void _free_list(tbx_inip_element_t *ele)
{
    tbx_inip_element_t *next;

    while (ele != NULL) {
        next = ele->next;
        log_printf(15, "_free_list:   key=%s value=%s\n", ele->key, ele->value);
        _free_element(ele);
        ele = next;
    }

}


//***********************************************************************
//  _free_group - Frees the memory associated with a group structure
//***********************************************************************

static void _free_group(tbx_inip_group_t *group)
{
    log_printf(15, "_free_group: group=%s\n", group->group);
    _free_list(group->list);
    tbx_free(group->group);
    tbx_free(group);
}

//***********************************************************************
// tbx_inip_destroy - Destroys an inip structure
//***********************************************************************

void tbx_inip_destroy(tbx_inip_file_t *inip)
{
    tbx_inip_group_t *group, *next;

    if (inip == NULL) return;

    //** See if we are the last reference before closing
    if (tbx_atomic_dec(inip->ref_count) > 0) return;

    group = inip->tree;
    while (group != NULL) {
        next = group->next;
        _free_group(group);
        group = next;
    }

    if ((inip->auto_free_string) && (inip->string)) tbx_free(inip->string);

    tbx_free(inip);

    return;
}

//***********************************************************************
//  _find_key - Scans the group for the given key and returns the last
//       matching element
//***********************************************************************

static tbx_inip_element_t *_find_key(tbx_inip_group_t *group, const char *name)
{
    tbx_inip_element_t *ele, *found;

    if (group == NULL) return(NULL);

    found = NULL;
    for (ele = group->list; ele != NULL; ele = ele->next) {
        if (strcmp(ele->key, name) == 0) found = ele;
    }

    return(found);
}

//***********************************************************************
//  tbx_inip_find_key - Scans the group for the given key and returns the value
//***********************************************************************

char *tbx_inip_find_key(tbx_inip_group_t *group, const char *name)
{
    tbx_inip_element_t *ele;

    ele = _find_key(group, name);
    if (ele == NULL) return(NULL);

    return(ele->value);
}


//***********************************************************************
//  tbx_inip_group_find - Scans the tree for the given group and returns
//      the last one encountered
//***********************************************************************

tbx_inip_group_t *tbx_inip_group_find(tbx_inip_file_t *inip, const char *name)
{
    tbx_inip_group_t *group, *found;

    found = NULL;
    for (group = tbx_inip_group_first(inip); group != NULL; group = tbx_inip_group_next(group)) {
        if (strcmp(group->group, name) == 0) found = group;
    }

    return(found);
}

//***********************************************************************
//  tbx_inip_group_name_count - Returns how many groups have the given name.
//      The lookups only use the last one.
//***********************************************************************

int tbx_inip_group_name_count(tbx_inip_file_t *inip, const char *name)
{
    tbx_inip_group_t *group;
    int n;

    if ((inip == NULL) || (name == NULL)) return(0);

    n = 0;
    for (group = tbx_inip_group_first(inip); group != NULL; group = tbx_inip_group_next(group)) {
        if ((group->group != NULL) && (strcmp(group->group, name) == 0)) n++;
    }

    return(n);
}

//***********************************************************************
//  tbx_inip_key_count - Returns how many times the key appears in the
//      group.  The lookups only use the last one.
//***********************************************************************

int tbx_inip_key_count(tbx_inip_group_t *group, const char *key)
{
    tbx_inip_element_t *ele;
    int n;

    if ((group == NULL) || (key == NULL)) return(0);

    n = 0;
    for (ele = group->list; ele != NULL; ele = ele->next) {
        if ((ele->key != NULL) && (strcmp(ele->key, key) == 0)) n++;
    }

    return(n);
}

//***********************************************************************
//  _find_group_key - Returns the element pointer for the given group/key
//       combination
//***********************************************************************

static tbx_inip_element_t *_find_group_key(tbx_inip_file_t *inip, const char *group_name, const char *key)
{
    log_printf(15, "_find_group_key: Looking for group=%s key=%s!\n", group_name, key);

    tbx_inip_group_t *g = tbx_inip_group_find(inip, group_name);
    if (g == NULL) {
        log_printf(15, "_find_group_key: group=%s key=%s Can't find group!\n", group_name, key);
        return(NULL);
    }

    log_printf(15, "_find_group_key: Found group=%s\n", group_name);

    tbx_inip_element_t *ele = _find_key(g, key);

    if (ele != NULL) {
        log_printf(15, "_find_group_key: group=%s key=%s value=%s\n", group_name, key, ele->value);
    }

    return(ele);
}

//***********************************************************************
// tbx_inip_get_* - Routines for getting group/key values
//***********************************************************************

int64_t tbx_inip_get_integer(tbx_inip_file_t *inip, const char *group, const char *key, int64_t def)
{
    tbx_inip_element_t *ele = _find_group_key(inip, group, key);
    if (ele == NULL) return(def);

    return(tbx_stk_string_get_integer(ele->value));
}

//***********************************************************************

double tbx_inip_get_double(tbx_inip_file_t *inip, const char *group, const char *key, double def)
{
    tbx_inip_element_t *ele = _find_group_key(inip, group, key);
    if (ele == NULL) return(def);

    return(tbx_stk_string_get_double(ele->value));
}

//***********************************************************************

apr_time_t tbx_inip_get_time(tbx_inip_file_t *inip, const char *group, const char *key, char *def)
{
    char *value = def;
    tbx_inip_element_t *ele = _find_group_key(inip, group, key);
    if (ele != NULL) value = ele->value;

    return(tbx_stk_string_get_time(value));
}

//***********************************************************************

char *tbx_inip_get_string_full(tbx_inip_file_t *inip, const char *group, const char *key, char *def, int *error)
{
    char *sub = NULL;
    char *value = def;
    char *ret;

    if (error) *error = 0;
    tbx_inip_element_t *ele = _find_group_key(inip, group, key);
    if (ele != NULL) {
        value = ele->value;
    } else if (def != NULL) {
        sub = substitute_params(inip, def, error, (error) ? 0 : 1);
        value = (sub) ? sub : def;
    }

    if (value == NULL) return(NULL);
    ret = tbx_stk_strdup(value);
    if (sub) tbx_free(sub);

    return(ret);
}

char *tbx_inip_get_string(tbx_inip_file_t *inip, const char *group, const char *key, char *def)
{
    return(tbx_inip_get_string_full(inip, group, key, def, NULL));
}

//***********************************************************************
//  inip_load - Loads the .ini file pointed to by the file descriptor
//    fd - File descriptor containing data to parse
//    text - Parse the data contained in the character array
//
//    NOTE:  Either fd or text should be non-NULL but not both.  With
//    neither NULL is returned.
//***********************************************************************

static tbx_inip_file_t *inip_load(FILE *fd, const char *text, const char *prefix, const char *hints_string, int resolve_params, const char *jail_prefix)
{
    tbx_inip_file_t *inip;
    tbx_inip_group_t *group, *prev;
    bfile_t bfd;
    bfile_entry_t *entry;
    tbx_stack_t *hints = NULL;
    char *hstr = NULL;
    int argc;
    char **argv = NULL;

    if ((fd == NULL) && (text == NULL)) return(NULL);  //** Nothing to parse

    tbx_type_malloc_clear(entry, bfile_entry_t, 1);
    entry->fd = fd;
    entry->text = (char *)text;
    entry->text_pos = (char *)text;

    //** Load the hints
    if (hints_string) {
        hints = tbx_stack_new();
        hstr = tbx_stk_strdup(hints_string);
        tbx_stk_string2args(hstr, &argc, &argv);
        tbx_inip_hint_options_parse(hints, argv, &argc);
        if (argv) tbx_free(argv);
        tbx_free(hstr);
    }

    if (fd) rewind(fd);

    entry->used = 0;
    bfd.error = 0;
    bfd.curr = entry;
    _jail_set(&bfd, jail_prefix);
    bfd.stack = tbx_stack_new();
    bfd.include_paths = tbx_stack_new();
    tbx_stack_push(bfd.include_paths, tbx_stk_strdup("."));  //** Includes are looked for in the CWD
    if (prefix) tbx_stack_push(bfd.include_paths, tbx_stk_strdup(prefix));  //** but 1st in the config's directory

    tbx_type_malloc_clear(inip, tbx_inip_file_t, 1);

    group = _next_group(&bfd);
    inip->tree = NULL;
    inip->n_groups = 0;
    if (text) inip->string = (char *)text;
    tbx_atomic_set(inip->ref_count, 1);

    prev = NULL;
    while (group != NULL) {
        inip->n_substitution_checks += group->n_kv_substitution_check;
        if (inip->tree == NULL) inip->tree = group;
        if (prev != NULL) {
            prev->next = group;
        }
        prev = group;
        inip->n_groups++;

        group = _next_group(&bfd);
    }

    if (bfd.error != 0) {  //** Got an internal parsing error
        if (bfd.curr) tbx_stack_push(bfd.stack, bfd.curr);
        bfile_cleanup(bfd.stack);
        tbx_inip_destroy(inip);
        inip = NULL;
    }

    tbx_stack_free(bfd.stack, 1);
    tbx_stack_free(bfd.include_paths, 1);

    if (inip && resolve_params) {
        inip->params_applied = 1;  //** Even with nothing to substitute so merges are resolved right away
        if (inip->n_substitution_checks) {
            if (tbx_inip_apply_params(inip) != 0) {  //** Apply the parameters
                tbx_inip_destroy(inip);   //** Got an undefined substition error
                inip = NULL;
            }
        }
    }

    if (hints) {
        if (inip) {
            tbx_inip_hint_list_apply(inip, hints);  //** Apply the hints after the parameters so they see the final section names
            if (resolve_params) {  //** and then substitute the parameters in what they added.  A merge may have done it already
                if (inip->n_substitution_checks) tbx_inip_apply_params(inip);
                if (inip->param_errors != 0) {
                    tbx_inip_destroy(inip);
                    inip = NULL;
                }
            }
        }
        tbx_inip_hint_list_destroy(hints);     //** and cleanup
    }

    return(inip);
}

//***********************************************************************
//  tbx_inip_file_read_jail - Reads a .ini file from disk using a prefix jail
//     for handling include files
//***********************************************************************

tbx_inip_file_t *tbx_inip_file_read_jail(const char *fname, int resolve_params, const char *jail_prefix)
{
    FILE *fd;
    char *prefix;
    char rpath[PATH_MAX];

    log_printf(15, "Parsing file %s\n", fname);
    if(!strcmp(fname, "-")) {
        fd = stdin;
    } else {
        fd = tbx_io_fopen(fname, "r");
    }
    if (fd == NULL) {  //** Can't open the file
        log_printf(-1, "Problem opening file %s, errorno: %d\n", fname, errno);
        return(NULL);
    }

    prefix = realpath(fname, rpath);
    if (prefix != NULL) _dir_of(prefix);  //** Includes are also looked for in the config's directory

    tbx_inip_file_t *ret = inip_load(fd, NULL, prefix, NULL, resolve_params, jail_prefix);

    return ret;
}

//***********************************************************************
//  tbx_inip_file_read - Reads a .ini file from disk
//***********************************************************************

tbx_inip_file_t *tbx_inip_file_read(const char *fname, int resolve_params)
{
    return(tbx_inip_file_read_jail(fname, resolve_params, "/"));
}

//***********************************************************************
//  tbx_inip_string_read - Loads a string and parses it into a INI structure
//***********************************************************************

tbx_inip_file_t *tbx_inip_string_read(const char *text, int resolve_params)
{
    return(inip_load(NULL, text, NULL, NULL, resolve_params, "/"));
}

//***********************************************************************
//  tbx_inip_string_read_with_hints_string - Loads a string and parses it into a INI structure
//     and applies supplied hints string
//***********************************************************************

tbx_inip_file_t *tbx_inip_string_read_with_hints_string(const char *text, const char *hints_string, int resolve_params)
{
    return(inip_load(NULL, text, NULL, hints_string, resolve_params, "/"));
}

//***********************************************************************
//  tbx_inip_string_read_jail - Loads a string and parses it into a INI structure
//     using the jail prefix to limit include scope.  With a NULL jail any
//     include fails the load, so it's for text from someone else.
//***********************************************************************
tbx_inip_file_t *tbx_inip_string_read_jail(const char *text, int resolve_params, const char *jail_prefix)
{
    return(inip_load(NULL, text, NULL, NULL, resolve_params, jail_prefix));
}

//***********************************************************************
// inip_convert2string_jail - Loads the file and resolves all dependencies
//     and converts it to a string isolated to the jail prefix for include files.
//     With neither a file nor text it's an error.
//***********************************************************************

static int inip_convert2string_jail(FILE *fd_in, const char *text_in, char **text_out, int *nbytes, const char *prefix, const char *jail_prefix)
{
    bfile_t bfd;
    bfile_entry_t *entry;
    char *text, *line;
    int n_total, n_max, n, err;

    if ((fd_in == NULL) && (text_in == NULL)) {  //** Nothing to convert
        *text_out = NULL;
        *nbytes = 0;
        return(-1);
    }

    tbx_type_malloc_clear(entry, bfile_entry_t, 1);
    entry->fd = fd_in;
    entry->text = (char *)text_in;
    entry->text_pos = (char *)text_in;

    if (fd_in) rewind(fd_in);

    entry->used = 0;
    bfd.curr = entry;
    _jail_set(&bfd, jail_prefix);
    bfd.stack = tbx_stack_new();
    bfd.error = 0;
    bfd.include_paths = tbx_stack_new();
    tbx_stack_push(bfd.include_paths, tbx_stk_strdup("."));  //** Includes are looked for in the CWD
    if (prefix) tbx_stack_push(bfd.include_paths, tbx_stk_strdup(prefix));  //** but 1st in the config's directory


    n_max = 10*1024;
    tbx_type_malloc(text, char, n_max);
    n_total = 0;
    while ((line = _get_line(&bfd, &err)) != NULL) {
        bfd.curr->used = 0;
        n = strlen(line);
        if ((n_total+n+1) > n_max) {  //** Make room for the line and a newline
            while ((n_total+n+1) > n_max) n_max = 1.5*n_max;
            tbx_type_realloc(text, char, n_max);
        }

        if (n > 0) {
            memcpy(text + n_total, line, n);
            n_total += n;
            if (line[n-1] != '\n') {  //** See if we need to a a CR to the end of the line due to a comment
                text[n_total] = '\n';
                n_total++;
            }
        }
    }

    if (bfd.error != 0) {  //** Got an internal parsing error
        if (bfd.curr) tbx_stack_push(bfd.stack, bfd.curr);
        bfile_cleanup(bfd.stack);
    }

    tbx_stack_free(bfd.stack, 1);
    tbx_stack_free(bfd.include_paths, 1);

    tbx_type_realloc(text, char, n_total+1);
    text[n_total] = '\0';
    if (err != 0) {
        tbx_free(text);
        text = NULL;
        n_total = 0;
    }

    *nbytes = n_total;
    *text_out = text;
    return(err);
}

//***********************************************************************
//  tbx_inip_file2string_jail - Loads a INI file resolving dependencies and
//     converts it to a string using a jail prefix for includes
//***********************************************************************

int tbx_inip_file2string_jail(const char *fname, char **text_out, int *nbytes, const char *jail_prefix)
{
    FILE *fd;
    char *prefix;
    char rpath[PATH_MAX];
    int i;

    log_printf(15, "Parsing file %s\n", fname);

    *text_out = NULL; *nbytes = 0;
    if(!strcmp(fname, "-")) {
        fd = stdin;
    } else {
        fd = tbx_io_fopen(fname, "r");
    }
    if (fd == NULL) {  //** Can't open the file
        log_printf(-1, "Problem opening file %s, errorno: %d\n", fname, errno);
        return(-1);
    }

    prefix = realpath(fname, rpath);
    if (prefix != NULL) _dir_of(prefix);  //** Includes are also looked for in the config's directory

    i = inip_convert2string_jail(fd, NULL, text_out, nbytes, prefix, jail_prefix);

    return(i);
}

//***********************************************************************
//  tbx_inip_file2string - Loads a INI file resolving dependencies and
//     converts it to a string.
//***********************************************************************

int tbx_inip_file2string(const char *fname, char **text_out, int *nbytes)
{
    return(tbx_inip_file2string_jail(fname, text_out, nbytes, "/"));
}

//***********************************************************************
//  tbx_inip_text2string_jail - Resolves the dependencies in INI text and
//     converts it to a string localizing include scope to the jail prefix
//***********************************************************************

int tbx_inip_text2string_jail(const char *text, char **text_out, int *nbytes, const char *jail_prefix)
{
    return(inip_convert2string_jail(NULL, text, text_out, nbytes, NULL, jail_prefix));
}

//***********************************************************************
//  tbx_inip_text2string - Resolves the dependencies in INI text and
//     converts it to a string.
//***********************************************************************

int tbx_inip_text2string(const char *text, char **text_out, int *nbytes)
{
    return(inip_convert2string_jail(NULL, text, text_out, nbytes, NULL, "/"));
}

//***********************************************************************
//  tbx_inip_serialize - Converts the INI file structure to a string
//***********************************************************************

char *tbx_inip_serialize(tbx_inip_file_t *fd)
{
    tbx_inip_group_t *group;
    tbx_inip_element_t *ele;
    char *text;
    int used, nbytes;

    used = 0;
    nbytes = 10*1024;
    tbx_type_malloc(text, char, nbytes);

    group = fd->tree;
    while (group != NULL) {
        tbx_alloc_append_printf(&text, &used, &nbytes, "[%s]\n", group->group);
        ele = group->list;
        while (ele) {
            tbx_alloc_append_printf(&text, &used, &nbytes, "%s=%s\n", ele->key, ele->value);
            ele = ele->next;
        }

        tbx_alloc_append_printf(&text, &used, &nbytes, "\n");
        group = group->next;
    }

    return(text);
}

//-----------------------------------------------------------------------
//           ------- Hint routines are below --------
//-----------------------------------------------------------------------

//***********************************************************************
// tbx_inip_hint_new - Creates a hint
//***********************************************************************

tbx_inip_hint_t *tbx_inip_hint_new(int op, char *section, int section_rank, char *key, int key_rank, char *value)
{
    tbx_inip_hint_t *h;

    tbx_type_malloc(h, tbx_inip_hint_t, 1);
    h->op = op;
    h->section = (section) ? tbx_stk_strdup(section) : NULL;
    h->section_rank = section_rank;
    h->key = (key) ? tbx_stk_strdup(key) : NULL;
    h->key_rank = key_rank;
    h->value = (value) ? tbx_stk_strdup(value) : NULL;

    return(h);
}

//***********************************************************************
// tbx_inip_hint_destroy - Destroys a hint
//***********************************************************************

void tbx_inip_hint_destroy(tbx_inip_hint_t *h)
{
    if (h->section) tbx_free(h->section);
    if (h->key) tbx_free(h->key);
    if (h->value) tbx_free(h->value);
    tbx_free(h);
}

//***********************************************************************
// tbx_inip_hint_list_destroy - Destroys a hint list
//***********************************************************************

void tbx_inip_hint_list_destroy(tbx_stack_t *list)
{
    tbx_inip_hint_t *h;

    for (h = tbx_stack_top_first(list); h != NULL; h = tbx_stack_next_down(list)) {
        tbx_inip_hint_destroy(h);
    }

    tbx_stack_free(list, 0);
}

//***********************************************************************
// tbx_inip_hint_parse - Parses a hint string and creates a new hint.
//    Returns NULL if the hint is malformed.
//    Format: section[:rank]/key[:rank]=value
//            section[:rank]/key[:rank]   (Only for removing a key)
//            section[:rank]
//    The value is everything after the first '=' and can be empty.  For a
//    merge the whole text is the file name.
//***********************************************************************

static tbx_inip_hint_t *tbx_inip_hint_parse(int op, char *text)
{
    tbx_inip_hint_t *h;
    char *base, *section, *key, *value, *c;
    int srank, krank;

    base = tbx_stk_strdup(text);

    h = NULL;
    key = value = NULL;
    srank = krank = 0;

    //** A merge is just the file name
    if (op == TBX_INIP_HINT_MERGE) {
        if (base[0] == '\0') {
            log_printf(-1, "ERROR parsing INI hint. Missing the file name: %s\n", text);
            goto done;
        }
        h = tbx_inip_hint_new(op, base, 0, NULL, 0, NULL);
        goto done;
    }

    //** Split off the key:rank=value if any
    c = index(base, '/');
    if (c) {
        c[0] = '\0';
        key = c + 1;
        c = index(key, '=');
        if (c) {
            c[0] = '\0';
            value = c + 1;
        }
        c = index(key, ':');
        if (c) {
            c[0] = '\0';
            krank = atol(c + 1);
        }
    }

    //** And the section:rank
    section = base;
    c = index(section, ':');
    if (c) {
        c[0] = '\0';
        srank = atol(c + 1);
    }

    if (section[0] == '\0') {
        log_printf(-1, "ERROR parsing INI hint. Missing the section: %s\n", text);
        goto done;
    }
    if ((key) && (key[0] == '\0')) {
        log_printf(-1, "ERROR parsing INI hint. Missing the key: %s\n", text);
        goto done;
    }
    if ((key) && (!value) && ((op == TBX_INIP_HINT_ADD) || (op == TBX_INIP_HINT_REPLACE) || (op == TBX_INIP_HINT_DEFAULT))) {
        log_printf(-1, "ERROR parsing INI hint. Missing the =value: %s\n", text);
        goto done;
    }

    h = tbx_inip_hint_new(op, section, srank, key, krank, value);
done:
    tbx_free(base);
    return(h);
}

//***********************************************************************
// tbx_inip_hint_options_parse - Sift through the provided argv/argc
//    and pluck out the hint options compacting the argv array and adjust argc
//***********************************************************************

void tbx_inip_hint_options_parse(tbx_stack_t *list, char **argv, int *argc)
{
    int i, op, n, hit;
    tbx_inip_hint_t *h;

    n = 0;
    i = 0;
    while (i<*argc) {  //** Loop over all the args
        hit = 0;
        for (op=0; op<HINT_OPS_SIZE; op++) {  //** See if we find a match
            if (strcmp(hint_ops[op], argv[i]) == 0) {  //** If so store it
                if ((i+1) >= *argc) {  //** Given last without its value so there's nothing to apply.  This also parses
                                       //** hints from config files so it's dropped instead of quitting
                    fprintf(stderr, "Missing the value for option %s!  Ignoring it\n", argv[i]);
                } else {
                    h = tbx_inip_hint_parse(op, argv[i+1]);
                    if (h) {
                        tbx_stack_move_to_bottom(list);
                        tbx_stack_insert_below(list, h);
                    } else {
                        fprintf(stderr, "Can't parse the value for option %s %s!  Ignoring it\n", argv[i], argv[i+1]);
                    }
                }
                hit = 1;
                break;
            }
        }

        if (hit == 1) {  //** Got a hit
            i = i + 2;   //** so only update the arg index
        } else {  //** No hit
            if (n != i) argv[n] = argv[i];  //** Slide the args down if needed
            n++;   //** Update the new running total of args
            i++;   //** and the global arg position
        }
    }

    *argc = n;  //** Record the new arg count
    return;
}


//***********************************************************************
// hint_add - Applies the add hint.  A section or key with rank N is added
//    before the current Nth match, or after the last match if there are
//    only N-1.  Rank 0 adds it before the first match and rank -1 after the
//    last one.  With no matches at all rank 0, 1 or -1 adds it at the end.
//    Adding a key creates a missing section only for section rank 0 or -1.
//    Anything added with parameters is flagged for tbx_inip_apply_params().
//***********************************************************************

static int hint_add(tbx_inip_file_t *fd, tbx_inip_hint_t *h)
{
    int n, gr_match, kr_match;
    tbx_inip_group_t *g, *group, *pg, *gprev;
    tbx_inip_element_t *k, *key, *pk, *kprev;

    gr_match = kr_match = 0;

    //** Find the section
    group = pg = gprev = NULL;
    n = 0;
    for (g = fd->tree; g != NULL; g = g->next) {
        if (strcmp(g->group, h->section) == 0) {
            n++;
            group = g;
            gprev = pg;
            if ((n == h->section_rank) || (0 == h->section_rank)) {
                gr_match = 1;
                break;
            }
        }
        pg = g;
    }

    if (n == 0) {  //** No matching section so it goes at the end
        if ((h->section_rank == 0) || (h->section_rank == -1) || ((h->key == NULL) && (h->section_rank == 1))) {
            gr_match = 1;
            group = NULL;
            gprev = pg;
        }
    } else if (gr_match == 0) {   //** Have matches but not the requested rank
        if (h->section_rank == -1) {
            gr_match = 1;
            if (h->key == NULL) { //** Adding a section so it goes after the last match
                gprev = group;
                group = group->next;
            }
        } else if ((h->key == NULL) && ((h->section_rank-1) == n)) {  //** Adding the next section after the last match
            gr_match = 1;
            gprev = group;
            group = group->next;
        }
    }

    if (gr_match == 0) return(1);  //** No match so kick out

    //** And the key
    key = pk = kprev = NULL;
    if ((h->key) && (group)) {
        n = 0;
        for (k = group->list; k != NULL; k = k->next) {
            if (strcmp(k->key, h->key) == 0) {
                n++;
                key = k;
                kprev = pk;
                if ((n == h->key_rank) || (0 == h->key_rank)) {
                    kr_match = 1;
                    break;
                }
            }
            pk = k;
        }
        if (kr_match == 0) {
            if ((n == 0) && ((h->key_rank == 0) || (h->key_rank == 1) || (h->key_rank == -1))) {  //** No matching key so it goes at the end
                kr_match = 1;
                key = NULL;
                kprev = pk;
            } else if ((n > 0) && (((h->key_rank-1) == n) || (h->key_rank == -1))) {  //** Goes after the last match
                kr_match = 1;
                kprev = key;
                key = key->next;
            }
        }

        if (kr_match == 0) return(1);  //** No match so kick out

    }

    if ((!group) || (!h->key)) { //** Add the section before group
        g = new_group(tbx_stk_strdup(h->section));
        if (gprev) {
            gprev->next = g;
        } else {
            fd->tree = g;
        }
        g->next = group;
        group = g;
        fd->n_groups++;
        fd->n_substitution_checks += g->n_kv_substitution_check;
    }

    //** Make the new key
    if (h->key) {
        k = new_ele(tbx_stk_strdup(h->key), tbx_stk_strdup(h->value));
        if (kprev) {
            kprev->next = k;
        } else {
            group->list = k;
        }
        k->next = key;
        group->n_kv_substitution_check += k->substitution_check;
        fd->n_substitution_checks += k->substitution_check;
    }

    return(0);
}


//***********************************************************************
// hint_remove - Applies the remove hint
//***********************************************************************

static int hint_remove(tbx_inip_file_t *fd, tbx_inip_hint_t *h, int check_only)
{
    int n, gr_match, kr_match;
    tbx_inip_group_t *g, *group, *pg, *gprev;
    tbx_inip_element_t *k, *key, *pk, *kprev;

    gr_match = kr_match = 0;

    //** Find the section
    group = pg = gprev = NULL;
    n = 0;
    for (g = fd->tree; g != NULL; g = g->next) {
        if (strcmp(g->group, h->section) == 0) {
            n++;
            group = g;
            gprev = pg;
            if ((n == h->section_rank) || (0 == h->section_rank)) {
                gr_match = 1;
                break;
            }
        }
        pg = g;
    }

    //** We found a match but maybe not the one we want
    if ((group) && (gr_match == 0) && (h->section_rank == -1)) gr_match = 1;

    if (gr_match == 0) return(1);  //** No match so kick out

    //** And the key
    key = pk = kprev = NULL;
    if ((h->key) && (group)) {
        n = 0;
        for (k = group->list; k != NULL; k = k->next) {
            if (strcmp(k->key, h->key) == 0) {
                n++;
                key = k;
                kprev = pk;
                if ((n == h->key_rank) || (0 == h->key_rank)) {
                    kr_match = 1;
                    break;
                }
            }
            pk = k;
        }
        if ((kr_match == 0) && (h->key_rank == -1) && (key)) kr_match = 1;

        if (kr_match == 0) return(1);  //** No match so kick out
    }

    if (check_only) return(0);

    if (h->key) {  //** Just delete the key
        if (kprev) {
            kprev->next = key->next;
        } else {
            group->list = key->next;
        }
        _free_element(key);
    } else {  //** Delete the entire group
        if (gprev) {
            gprev->next = group->next;
        } else {
            fd->tree = group->next;
        }
        _free_group(group);
        fd->n_groups--;
    }

    return(0);
}

//***********************************************************************
// hint_merge - Merges another INI file with this one.  No deduplication
//     is done. A straight merge of the 2 INI trees is done.  The merged
//     file's parameters are substituted along with the original's so each
//     can use the other's.  If the original's parameters were already
//     applied they're applied again right away, so later hints see the
//     merged sections' names.  Otherwise it's done the next time
//     tbx_inip_apply_params() is called.
//***********************************************************************

static int hint_merge(tbx_inip_file_t *fd, tbx_inip_hint_t *h)
{
    tbx_inip_file_t *fd2;
    tbx_inip_group_t *group;

    //** Load the other file
    fd2 = tbx_inip_file_read(h->section, 0);
    if (!fd2) return(1);

    //** Merge it in at the end of the original
    if (fd->tree == NULL) {
        fd->tree = fd2->tree;
    } else {
        group = fd->tree;
        while (group->next) {
            group = group->next;
        }
        group->next = fd2->tree;
    }
    fd->n_groups += fd2->n_groups;
    fd->n_substitution_checks += fd2->n_substitution_checks;

    //** And clear it for cleanup
    fd2->tree = NULL;
    tbx_inip_destroy(fd2);

    if ((fd->params_applied) && (fd->n_substitution_checks)) {
        if (tbx_inip_apply_params(fd) != 0) return(1);
    }

    return(0);
}

//***********************************************************************
// tbx_inip_hint_apply - Applies the hint to the current INI
//    file descriptor.  A section or key without a rank is the 1st match
//    for an add.  For a remove, replace or default it's the last match,
//    which is the one lookups return.  Parameters in the values it adds are
//    substituted the next time tbx_inip_apply_params() is called.
//***********************************************************************

int tbx_inip_hint_apply(tbx_inip_file_t *fd, tbx_inip_hint_t *h)
{
    int err;
    tbx_inip_hint_t last;

    //** Every hint needs a section.  Adding a key also needs a value
    if (!h->section) return(1);
    if ((h->key) && (!h->value) && ((h->op == TBX_INIP_HINT_ADD) || (h->op == TBX_INIP_HINT_REPLACE) || (h->op == TBX_INIP_HINT_DEFAULT))) return(1);

    //** The same hint with no rank meaning the last match
    last = *h;
    if (last.section_rank == 0) last.section_rank = -1;
    if (last.key_rank == 0) last.key_rank = -1;

    err = 1;
    switch(h->op) {
        case TBX_INIP_HINT_ADD:
            err = hint_add(fd, h);
            break;
        case TBX_INIP_HINT_REMOVE:
            err = hint_remove(fd, &last, 0);
            break;
        case TBX_INIP_HINT_REPLACE:
            hint_remove(fd, &last, 0);
            err = hint_add(fd, &last);
            break;
        case TBX_INIP_HINT_DEFAULT:
            err = (hint_remove(fd, &last, 1) != 0) ? hint_add(fd, &last) : 0;
            break;
        case TBX_INIP_HINT_MERGE:
            err = hint_merge(fd, h);
            break;
    }

    return(err);
}

//***********************************************************************
// tbx_inip_hint_list_apply - Applies the hint list to the current INI
//    file descriptor
//***********************************************************************

int tbx_inip_hint_list_apply(tbx_inip_file_t *fd, tbx_stack_t *list)
{
    tbx_inip_hint_t *h;
    int n;

    n = 0;
    for (h=tbx_stack_top_first(list); h!=NULL; h=tbx_stack_next_down(list)) {
        n += tbx_inip_hint_apply(fd, h);
    }
    return(n);
}

//***********************************************************************
// tbx_inip_print_hint_options - Prints the hint options format to the FD
//***********************************************************************

void tbx_inip_print_hint_options(FILE *fd)
{
    fprintf(fd, "    INI_OPTIONS - Override configuration options. Multiple options are allowed and applied in the order given.\n");
    fprintf(fd, "       --ini-hint-add     INI_ARG  - Add the option\n");
    fprintf(fd, "       --ini-hint-remove  INI_ARG  - Remove the option\n");
    fprintf(fd, "       --ini-hint-replace INI_ARG  - Replace the option if it exists otherwise add it\n");
    fprintf(fd, "       --ini-hint-default INI_ARG  - Only add the option if it doesn't exist\n");
    fprintf(fd, "       --ini-hint-merge   INI-file - Merge another INI file after processing. No deduplication is done.\n");
    fprintf(fd, "\n");
    fprintf(fd, "       INI_ARG format: section[:index]/key[:index]=value\n");
    fprintf(fd, "          section - INI Section name\n");
    fprintf(fd, "          key     - Key within the INI section\n");
    fprintf(fd, "          value   - Key value\n");
    fprintf(fd, "          index   - Which section or key to target. Since sections and keys are not unique\n");
    fprintf(fd, "                    this allows you to select a specific one. The special value -1 ensures the\n");
    fprintf(fd, "                    last option is selected with numbering starting at 1.  Without an index\n");
    fprintf(fd, "                    an add targets the 1st match and the others the last one, which is the\n");
    fprintf(fd, "                    one that's used.\n");
    fprintf(fd, "\n");
}
