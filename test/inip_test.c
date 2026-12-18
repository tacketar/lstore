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

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <fcntl.h>
#include <ftw.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/inotify.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include <apr_general.h>
#include <tbx/iniparse.h>
#include <tbx/random.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>

//** Checks the INI parser in src/toolbox/iniparse.c, which reads every LStore config.  Parameters: substituted values
//** and names past 1 KB, empty values, escapes, defaults and ${RANDOM}, which mustn't touch the process's random().
//** Environment variables are used for names that aren't parameters, also in lio_init()'s order.  An undefined name is
//** kept as is, even next to a defined one, and fails a resolved load, and so does a "${" without a '}', and
//** tbx_inip_get_string_full() always sets its error.  Lines: the longest that fit (8191 bytes with the newline) load
//** from text and from files, and a byte more fails the load, also in an include and in tbx_inip_text2string() and
//** tbx_inip_file2string().  Only a '[' that's the 1st non-blank character starts a section.  A '\' ending a line joins
//** it to the next the same way in text and files, unless the '\' is escaped.  A key followed by an '=' is kept with an
//** empty value, even as the last line with no newline, while a key by itself is dropped whatever follows it.  Tabs
//** separate like spaces, around the '=', a key, a section name and an include's file name or path, while a tab inside
//** a value is kept.  "\r\n" line endings read like "\n", also for continuations, includes and an include path.
//** Converting to a string past the starting buffer.  Includes in the jail by absolute and relative path and through a
//** symlink load, and a relative one is looked for in the config's directory before the CWD, while a symlink or .. out
//** of it, or a sibling whose name starts with the jail's, fail the load, as does an %include without a file name or an
//** %include_path without a path, and includes nested more than 1024 deep fail it quickly (the 1024 deep check needs
//** 1200 open files, or it's skipped).  Without a jail an include fails the load without the file being opened, which
//** inotify checks.  50000 includes of an empty file in a row load.  %include and %include_path can be indented,
//** without an argument they fail the load, and a blank or '#' in their argument is escaped with a '\', which is
//** dropped.  Hints: add, remove, replace, default and merge with every rank, values with '=' in them, bad hints
//** skipped without stopping the rest, and the group count.  Without a rank remove, replace and default use the last
//** match, the one lookups return.  Parameter loops fail the load within seconds, long chains resolve, substituted
//** values are capped at 1 MB and a '$' without a '{' is kept.  Every [_parameters] section is used, the last
//** definition winning.  Parameters in hints are substituted, with the hints seeing the substituted section names, also
//** in lio_init()'s order, and with a merged file that has its own [_parameters] or uses the original's.  Hints after a
//** merge see the merged sections' substituted names.  Reading a directory fails, and a jail given through a symlink
//** works.  Also dup and destroy, integers, serialize, also of 1000 sections and a 32 KB value, and reading stdin
//** without closing it.  Its files go in a directory it makes in $HT_WORK (or $TMPDIR or /tmp) and removes.  Prints
//** "  WRONG  ..." for each failed check, then RESULT: PASS|FAIL (n wrong of N).  The parser's own error messages go to
//** stderr.  It takes under a second.  Give part names to run only those.

#define LOOP_SECONDS 10   //** Most a parameter or include loop can take to fail the load

static int n_checks = 0;
static int n_wrong = 0;
static char flat_buf[65536];

//*******************************************************************************
// check - Counts the check and prints it if it failed
//*******************************************************************************

static void check(int ok, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static void check(int ok, const char *fmt, ...)
{
    va_list args;

    n_checks++;
    if (!ok) {
        n_wrong++;
        printf("  WRONG  ");
        va_start(args, fmt);
        vprintf(fmt, args);
        va_end(args);
        printf("\n");
    }
}

//*******************************************************************************
//  Helpers
//*******************************************************************************

//** Returns a malloc'ed string from the format
static char *fmt(const char *format, ...) __attribute__((format(printf, 1, 2)));
static char *fmt(const char *format, ...)
{
    va_list args;
    char *s;
    int n;

    va_start(args, format);
    n = vasprintf(&s, format, args);
    va_end(args);
    if (n < 0) { fprintf(stderr, "out of memory\n"); abort(); }
    return(s);
}

//** Returns a malloc'ed string of n copies of c
static char *rep(int c, int n)
{
    char *s = malloc(n+1);

    if (!s) { fprintf(stderr, "out of memory\n"); abort(); }
    memset(s, c, n);
    s[n] = '\0';
    return(s);
}

static void wfile(const char *fname, const char *text)
{
    FILE *fd = fopen(fname, "w");

    if (!fd) { printf("  WRONG  can't write %s\n", fname); n_wrong++; return; }
    fputs(text, fd);
    fclose(fd);
}

static void mkdirs(const char *path)
{
    char p[PATH_MAX];
    char *c;

    snprintf(p, sizeof(p), "%s", path);
    for (c = p + 1; *c; c++) {
        if (*c == '/') { *c = '\0'; mkdir(p, 0700); *c = '/'; }
    }
    mkdir(p, 0700);
}

static int rm_one(const char *path, const struct stat *sb, int type, struct FTW *ftw)
{
    return(remove(path));
}

static void rm_tree(const char *path)
{
    nftw(path, rm_one, 16, FTW_DEPTH | FTW_PHYS);
}

//** A tbx_inip_get_string() result or "(load failed)", which has to be freed with tbx_free()
static char *get(tbx_inip_file_t *f, const char *group, const char *key)
{
    return((f) ? tbx_inip_get_string(f, group, key, "") : tbx_stk_strdup("(load failed)"));
}

//** Flattens the tree into "[a] k=v j=w [b] ..." for comparisons
static char *flat(tbx_inip_file_t *f)
{
    int n = 0;
    tbx_inip_group_t *g;
    tbx_inip_element_t *e;

    if (!f) return("(NULL)");
    flat_buf[0] = '\0';
    for (g = tbx_inip_group_first(f); g; g = tbx_inip_group_next(g)) {
        n += snprintf(flat_buf+n, sizeof(flat_buf)-n, "%s[%s]", (n ? " " : ""), tbx_inip_group_get(g));
        for (e = tbx_inip_ele_first(g); e; e = tbx_inip_ele_next(e)) {
            n += snprintf(flat_buf+n, sizeof(flat_buf)-n, " %s=%s", tbx_inip_ele_get_key(e), (tbx_inip_ele_get_value(e)) ? tbx_inip_ele_get_value(e) : "(null)");
        }
    }
    return(flat_buf);
}

static int count_groups(tbx_inip_file_t *f)
{
    int n = 0;
    tbx_inip_group_t *g;

    for (g = tbx_inip_group_first(f); g; g = tbx_inip_group_next(g)) n++;
    return(n);
}

//** Applies the hints to the text and compares the result
static void hint_case(const char *text, const char *hints, const char *want)
{
    tbx_inip_file_t *f = tbx_inip_string_read_with_hints_string(text, hints, 1);

    check(strcmp(flat(f), want) == 0, "hints '%s': got '%s' want '%s'", hints, flat(f), want);
    if (f) {
        check(tbx_inip_group_count(f) == count_groups(f), "hints '%s': group count %d but %d groups", hints, tbx_inip_group_count(f), count_groups(f));
        tbx_inip_destroy(f);
    }
}

static double now_sec(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return(ts.tv_sec + ts.tv_nsec/1e9);
}

//*******************************************************************************
// subst - Parameter substitution
//*******************************************************************************

static void part_subst(void)
{
    tbx_inip_file_t *f;
    char *text, *x, *q, *v, *a, *b, *end;
    long la, r1;

    //** Substitution results past 1024 bytes
    x = rep('x', 5000);
    text = fmt("[_parameters]\nbig = %s\nsmall = ab\n[sec]\nk = ${big}-${big}\nj = pre${small}post\n", x);
    f = tbx_inip_string_read(text, 1);
    v = get(f, "sec", "k");
    check((strlen(v) == 10001) && (v[5000] == '-') && (strspn(v, "x") == 5000), "big substitution: k is %zu bytes", strlen(v));
    tbx_free(v);
    v = get(f, "sec", "j");
    check(strcmp(v, "preabpost") == 0, "small substitution: j=%s", v);
    tbx_free(v);
    tbx_inip_destroy(f);
    free(text);

    //** A parameter name past 1024 bytes, defined and not
    x[2000] = '\0';
    text = fmt("[_parameters]\n%s = found\n[sec]\nk = <${%s}>\n", x, x);
    f = tbx_inip_string_read(text, 1);
    v = get(f, "sec", "k");
    check(strcmp(v, "<found>") == 0, "long parameter name: k=%.40s", v);
    tbx_free(v);
    tbx_inip_destroy(f);
    free(text);
    q = rep('q', 3000);
    text = fmt("[sec]\nk = ${%s}\n", q);
    f = tbx_inip_string_read(text, 1);
    check(f == NULL, "undefined long parameter: should fail the load");
    tbx_inip_destroy(f);
    free(text);
    free(q);
    free(x);

    //** An empty value with text around it
    f = tbx_inip_string_read("[_parameters]\nempty =\n[sec]\nk = ${empty}xyz\nj = a${empty}\n", 1);
    v = get(f, "sec", "k");
    check(strcmp(v, "xyz") == 0, "empty parameter then text: k=%s", v);
    tbx_free(v);
    v = get(f, "sec", "j");
    check(strcmp(v, "a") == 0, "text then empty parameter: j=%s", v);
    tbx_free(v);
    tbx_inip_destroy(f);

    //** Escaped and default values
    f = tbx_inip_string_read("[_parameters]\np = val\n[sec]\nk = \\${p}\n", 1);
    v = get(f, "sec", "k");
    check(strcmp(v, "\\${p}") == 0, "escaped: k=%s", v);
    tbx_free(v);
    v = (f) ? tbx_inip_get_string(f, "sec", "missing", "d-${p}-d") : tbx_stk_strdup("(load failed)");
    check(strcmp(v, "d-val-d") == 0, "default: %s", v);
    tbx_free(v);
    tbx_inip_destroy(f);

    //** RANDOM
    f = tbx_inip_string_read("[sec]\nk = ${RANDOM}\nj = ${RANDOM}\n", 1);
    a = get(f, "sec", "k");
    b = get(f, "sec", "j");
    la = strtol(a, &end, 10);
    check((*a != '\0') && (*end == '\0') && (la >= 0) && (la <= 2147483647L), "RANDOM: k=%s", a);
    check(strcmp(a, b) != 0, "RANDOM: k=%s j=%s should differ", a, b);
    tbx_free(a);
    tbx_free(b);
    srandom(1234);
    r1 = random();
    srandom(1234);
    a = (f) ? tbx_inip_get_string(f, "sec", "missing", "${RANDOM}") : NULL;
    check(random() == r1, "RANDOM: changed the process's random() sequence");
    tbx_free(a);
    tbx_inip_destroy(f);

    //** A "${" without a '}' fails the load
    f = tbx_inip_string_read("[_parameters]\np = val\n[a]\nk = ${p\n", 1);
    check(f == NULL, "${ without a }: should fail, got %s", flat(f));
    tbx_inip_destroy(f);
    f = tbx_inip_string_read("[_parameters]\np = val\n[a]\nk = ${p} and ${\n", 1);
    check(f == NULL, "${ without a } after a parameter: should fail, got %s", flat(f));
    tbx_inip_destroy(f);

    //** tbx_inip_get_string_full() always sets its error
    f = tbx_inip_string_read("[_parameters]\np = val\n[a]\nk = 1\n", 1);
    if (f) {
        const char *defs[] = { NULL, "${p}", "${undefined}", "${p", NULL };
        const char *dwant[] = { "1", "val", "${undefined}", "${p" };
        int derr[] = { 0, 0, 1, 1 };
        for (int i=0; i<4; i++) {
            int err = 12345;
            v = tbx_inip_get_string_full(f, "a", (i == 0) ? "k" : "missing", (char *)defs[i], &err);
            check((v != NULL) && (strcmp(v, dwant[i]) == 0) && (err == derr[i]), "get_string_full case %d: got %s err=%d want %s err=%d", i, (v) ? v : "(NULL)", err, dwant[i], derr[i]);
            tbx_free(v);
        }
        tbx_inip_destroy(f);
    } else {
        check(0, "get_string_full: load failed");
    }
}

//*******************************************************************************
// lines - Line lengths and continuations
//*******************************************************************************

static void part_lines(void)
{
    tbx_inip_file_t *f;
    char *text, *v, *out, *x, *y, *esc;
    char name[] = "seg\\";
    char ftext[65536];
    int nb, rc, i;

    //** Longest lines that fit, from text and a file.  "k = " and the value are 8190 bytes, then the newline
    x = rep('v', 8190-4);
    text = fmt("[a]\nk = %s\n[b]\nj = 2\n", x);
    f = tbx_inip_string_read(text, 1);
    v = get(f, "a", "k");
    check(strlen(v) == 8186, "text line at the limit: k is %zu bytes", strlen(v));
    tbx_free(v);
    check(f && (tbx_inip_group_find(f, "b") != NULL), "text line at the limit: [b] missing");
    tbx_inip_destroy(f);
    wfile("lim.cfg", text);
    f = tbx_inip_file_read("lim.cfg", 1);
    v = get(f, "a", "k");
    check(strlen(v) == 8186, "file line at the limit: k is %zu bytes", strlen(v));
    tbx_free(v);
    tbx_inip_destroy(f);
    free(text);
    free(x);

    //** A last line at the limit with no newline
    x = rep('w', 8191-4);
    text = fmt("[a]\nk = %s", x);
    f = tbx_inip_string_read(text, 1);
    v = get(f, "a", "k");
    check(strlen(v) == 8187, "text last line at the limit: k is %zu bytes", strlen(v));
    tbx_free(v);
    tbx_inip_destroy(f);
    wfile("lim2.cfg", text);
    f = tbx_inip_file_read("lim2.cfg", 1);
    v = get(f, "a", "k");
    check(strlen(v) == 8187, "file last line at the limit: k is %zu bytes", strlen(v));
    tbx_free(v);
    tbx_inip_destroy(f);
    free(text);

    //** One byte over fails, from text and a file and when converting
    text = fmt("[a]\nk = %s\n[b]\nj = 2\n", x);
    f = tbx_inip_string_read(text, 1);
    check(f == NULL, "text line over the limit: should fail, got %.60s", flat(f));
    tbx_inip_destroy(f);
    wfile("over.cfg", text);
    f = tbx_inip_file_read("over.cfg", 1);
    check(f == NULL, "file line over the limit: should fail");
    tbx_inip_destroy(f);
    rc = tbx_inip_text2string(text, &out, &nb);
    check((rc != 0) && (out == NULL) && (nb == 0), "text2string line over the limit: rc=%d nb=%d", rc, nb);
    tbx_free(out);
    rc = tbx_inip_file2string("over.cfg", &out, &nb);
    check((rc != 0) && (out == NULL) && (nb == 0), "file2string line over the limit: rc=%d nb=%d", rc, nb);
    tbx_free(out);
    free(text);
    free(x);

    //** A long line in an include file
    wfile("over_main.cfg", "[m]\nx = 1\n%include over.cfg\n");
    f = tbx_inip_file_read("over_main.cfg", 1);
    check(f == NULL, "include with a line over the limit: should fail");
    tbx_inip_destroy(f);

    //** Continuations give the same in text and a file
    const char *same[] = { "[a]\nk = one \\\ntwo \\\nthree\nj = 3\n\n\nl = \\\n",
                           "[a]\nk = 1\nl = x\\\n",              //** At the end
                           "[a]\nk = x\\\\\nj = 2\n",            //** An escaped '\' isn't a continuation
                           "[a]\nk = x\\\\\\\nmore\nj = 2\n",    //** But an escaped one then a '\' is
                           "[a]\nk = \\\n\\\n\\\nv\nj = 2\n",    //** Lines that are just a '\'
                           "[a]\nk = 1 # c \\\nj = 2\n",         //** A continued comment
                           NULL };
    const char *want[] = { "[a] k=one two three j=3 l=", "[a] k=1 l=x", "[a] k=x\\\\ j=2", "[a] k=x\\\\more j=2", "[a] k=v j=2", "[a] k=1", NULL };
    for (i=0; same[i]; i++) {
        wfile("same.cfg", same[i]);
        f = tbx_inip_file_read("same.cfg", 1);
        snprintf(ftext, sizeof(ftext), "%s", flat(f));
        tbx_inip_destroy(f);
        f = tbx_inip_string_read(same[i], 1);
        check(strcmp(ftext, flat(f)) == 0, "text and file differ for continuation case %d: file %s, text %s", i, ftext, flat(f));
        check(strcmp(flat(f), want[i]) == 0, "continuation case %d: got %s want %s", i, flat(f), want[i]);
        tbx_inip_destroy(f);
    }
    rc = tbx_inip_text2string("[a]\nk = 1 \\\n2\n", &out, &nb);
    check((rc == 0) && out && (strcmp(out, "[a]\nk = 1 2\n") == 0), "text2string continuation: %s", (out) ? out : "(NULL)");
    tbx_free(out);

    //** A name ending in a '\', escaped the way segments write it
    esc = tbx_stk_escape_text("=", '\\', name);
    text = fmt("[segment]\nname=%s\ntype=linear\n", esc);
    f = tbx_inip_string_read(text, 1);
    v = get(f, "segment", "type");
    check(strcmp(v, "linear") == 0, "escaped name ending in a backslash: type=%s tree %s", v, flat(f));
    tbx_free(v);
    tbx_inip_destroy(f);
    free(text);
    tbx_free(esc);

    //** A continued line that's too long when joined, in text and a file
    x = rep('a', 5000);
    y = rep('b', 5000);
    text = fmt("[a]\nk = %s\\\n%s\n", x, y);
    wfile("cont3.cfg", text);
    f = tbx_inip_file_read("cont3.cfg", 1);
    check(f == NULL, "joined file line over the limit: should fail");
    tbx_inip_destroy(f);
    f = tbx_inip_string_read(text, 1);
    check(f == NULL, "joined text line over the limit: should fail");
    tbx_inip_destroy(f);
    free(text);
    free(x);
    free(y);

    //** Joined lines right at the limit
    x = rep('a', 4000);
    y = rep('b', 8190-4-4000);
    text = fmt("[a]\nk = %s\\\n%s\n[b]\nj = 2\n", x, y);
    wfile("cont4.cfg", text);
    f = tbx_inip_file_read("cont4.cfg", 1);
    v = get(f, "a", "k");
    check(strlen(v) == 8186, "file joined line at the limit: k is %zu bytes", strlen(v));
    tbx_free(v);
    tbx_inip_destroy(f);
    f = tbx_inip_string_read(text, 1);
    v = get(f, "a", "k");
    check(strlen(v) == 8186, "text joined line at the limit: k is %zu bytes", strlen(v));
    tbx_free(v);
    tbx_inip_destroy(f);
    free(text);
    free(x);
    free(y);

    //** Only a '[' that's the 1st non-blank character starts a section
    f = tbx_inip_string_read("[a]\nhost = [::1]:6711\nport = 1\nlist = a[1] b[2]\n  [b]\nj = 2\n\t[c]\nl = 3\n", 1);
    check(strcmp(flat(f), "[a] host=[::1]:6711 port=1 list=a[1] b[2] [b] j=2 [c] l=3") == 0, "'[' in values: got %s", flat(f));
    check(f && (tbx_inip_group_count(f) == 3), "'[' in values: group count %d", (f) ? tbx_inip_group_count(f) : -1);
    tbx_inip_destroy(f);
    f = tbx_inip_string_read("k = [x]\n[a]\nj = 1\n", 1);
    check(strcmp(flat(f), "[a] j=1") == 0, "'[' in a value before the 1st section: got %s", flat(f));
    tbx_inip_destroy(f);

    //** A key followed by an '=' is kept with an empty value, even at the end with no newline.  A key by itself is
    //** dropped whatever follows it, so it doesn't clear an earlier value.  The same in text and a file
    const char *keys[] = { "[a]\nk=\nj=2\n", "[a]\nk=", "[a]\nk =", "[a]\nk=v\nk=", "[a]\nk\nj=2\n", "[a]\nk=v\nk\n",
                           "[a]\nk=v\nk \n", "[a]\nk=v\nk\t\n", "[a]\nk=v\r\nk\r\n", "[a]\nk=v\nk", "[a]\n=v\n", "[a]\nk v\n", NULL };
    const char *kwant[] = { "[a] k= j=2", "[a] k=", "[a] k=", "[a] k=v k=", "[a] j=2", "[a] k=v",
                            "[a] k=v", "[a] k=v", "[a] k=v", "[a] k=v", "[a]", "[a] k=v", NULL };
    for (i=0; keys[i]; i++) {
        wfile("keys.cfg", keys[i]);
        f = tbx_inip_file_read("keys.cfg", 1);
        snprintf(ftext, sizeof(ftext), "%s", flat(f));
        tbx_inip_destroy(f);
        f = tbx_inip_string_read(keys[i], 1);
        check(strcmp(ftext, flat(f)) == 0, "text and file differ for key case %d: file %s, text %s", i, ftext, flat(f));
        check(strcmp(flat(f), kwant[i]) == 0, "key case %d: got %s want %s", i, flat(f), kwant[i]);
        tbx_inip_destroy(f);
    }

    //** Tabs separate like spaces: around the '=', before a key, around a section name and between a key and a value.  A
    //** tab inside a value is kept
    const char *tabs = "[\ta\t]\nk\t=\tv\n\tj\t=\t2\t\nl\tw\nm = x\ty\t# c\n";
    wfile("tabs.cfg", tabs);
    f = tbx_inip_file_read("tabs.cfg", 1);
    check(strcmp(flat(f), "[a] k=v j=2 l=w m=x\ty") == 0, "file with tabs: got %s", flat(f));
    tbx_inip_destroy(f);
    f = tbx_inip_string_read(tabs, 1);
    check(strcmp(flat(f), "[a] k=v j=2 l=w m=x\ty") == 0, "text with tabs: got %s", flat(f));
    v = get(f, "a", "k");
    check(strcmp(v, "v") == 0, "text with tabs: k=%s", v);
    tbx_free(v);
    tbx_inip_destroy(f);

    //** "\r\n" line endings read like "\n", also for continuations and in a converted string
    const char *crlf = "[a]\r\nk = one \\\r\ntwo\r\nj=2 # c\r\n[b]\r\nl=3\r\n";
    wfile("crlf.cfg", crlf);
    f = tbx_inip_file_read("crlf.cfg", 1);
    check(strcmp(flat(f), "[a] k=one two j=2 [b] l=3") == 0, "file with \\r\\n endings: got %s", flat(f));
    tbx_inip_destroy(f);
    f = tbx_inip_string_read(crlf, 1);
    check(strcmp(flat(f), "[a] k=one two j=2 [b] l=3") == 0, "text with \\r\\n endings: got %s", flat(f));
    tbx_inip_destroy(f);
    rc = tbx_inip_text2string(crlf, &out, &nb);
    check((rc == 0) && out && (strcmp(out, "[a]\nk = one two\nj=2 \n[b]\nl=3\n") == 0), "text2string with \\r\\n endings: %s", (out) ? out : "(NULL)");
    tbx_free(out);

    //** Empty lines, blank text and comments
    f = tbx_inip_string_read("\n\n[a]\n\nk = 1 # comment\n#[b]\n", 1);
    check(strcmp(flat(f), "[a] k=1") == 0, "blank lines and comments: got %s", flat(f));
    tbx_inip_destroy(f);
    f = tbx_inip_string_read("", 1);
    check(f && (tbx_inip_group_first(f) == NULL) && (tbx_inip_group_count(f) == 0), "empty text: got %s", flat(f));
    tbx_inip_destroy(f);
}

//*******************************************************************************
// convert - tbx_inip_text2string() and tbx_inip_file2string()
//*******************************************************************************

static void part_convert(void)
{
    char *text, *out, *x;
    int n, nb, rc, i;

    //** 9000 bytes of short lines then a 7000 byte one
    x = rep('v', 7000);
    text = malloc(30000);
    n = sprintf(text, "[sec]\n");
    for (i=0; i<900; i++) n += sprintf(text+n, "k%03d = 12\n", i);
    n += sprintf(text+n, "long = %s\n", x);
    rc = tbx_inip_text2string(text, &out, &nb);
    check((rc == 0) && (nb == n) && out && (strcmp(out, text) == 0), "text2string 16 KB: rc=%d nbytes=%d want %d", rc, nb, n);
    tbx_free(out);
    free(x);

    //** Lines with comments get a newline
    rc = tbx_inip_text2string("[a]\nk = 1 # c\nj = 2", &out, &nb);
    check((rc == 0) && out && (strcmp(out, "[a]\nk = 1 \nj = 2\n") == 0), "text2string comments: %s", (out) ? out : "(NULL)");
    tbx_free(out);

    //** Lines just under the limit, many times the starting size
    n = 0;
    for (i=0; i<3; i++) {
        x = rep('a'+i, 8000);
        n += sprintf(text+n, "k%d = %s\n", i, x);
        free(x);
    }
    wfile("conv.cfg", text);
    rc = tbx_inip_file2string("conv.cfg", &out, &nb);
    check((rc == 0) && (nb == n) && out && (strcmp(out, text) == 0), "file2string 24 KB: rc=%d nbytes=%d want %d", rc, nb, n);
    tbx_free(out);
    free(text);
}

//*******************************************************************************
// include - Includes, the jail and include loops
//*******************************************************************************

static void part_include(void)
{
    tbx_inip_file_t *f;
    char cwd[PATH_MAX], jail[PATH_MAX+16], jail2[PATH_MAX+16], main_cfg[PATH_MAX+32], inc[PATH_MAX+64], fname[64];
    char *out, *text;
    int nb, rc, i;
    double t;

    mkdirs("jail/sub");
    mkdirs("jail-other");
    wfile("jail-other/inc.cfg", "[secret]\ns = 1\n");
    wfile("jail/sub/in.cfg", "[inside]\ni = 1\n");
    if (symlink("../jail-other/inc.cfg", "jail/link.cfg") != 0) check(0, "can't make jail/link.cfg");
    if (symlink("sub/in.cfg", "jail/goodlink.cfg") != 0) check(0, "can't make jail/goodlink.cfg");
    if (!getcwd(cwd, sizeof(cwd))) { check(0, "getcwd failed"); return; }
    snprintf(jail, sizeof(jail), "%s/jail", cwd);
    snprintf(main_cfg, sizeof(main_cfg), "%s/main.cfg", jail);

    //** Includes inside the jail, by absolute path, relative path and a symlink inside it
    text = fmt("[main]\nb = 2\n%%include %s/sub/in.cfg\n%%include sub/in.cfg\n%%include goodlink.cfg\n", jail);
    wfile(main_cfg, text);
    free(text);
    rc = tbx_inip_file2string_jail(main_cfg, &out, &nb, jail);
    check((rc == 0) && out && (strcmp(out, "[main]\nb = 2\n[inside]\ni = 1\n[inside]\ni = 1\n[inside]\ni = 1\n") == 0), "includes in the jail: rc=%d %s", rc, (out) ? out : "(NULL)");
    tbx_free(out);
    f = tbx_inip_file_read_jail(main_cfg, 1, jail);
    check(f && (count_groups(f) == 4), "file_read_jail includes in the jail: got %s", flat(f));
    tbx_inip_destroy(f);

    //** Includes and an include path with "\r\n" line endings
    wfile("jail/sub/crlf.cfg", "[crlf]\r\nc = 1\r\n");
    text = fmt("[main]\r\n%%include %s/sub/crlf.cfg\r\n%%include_path %s/sub\r\n%%include crlf.cfg\r\n", jail, jail);
    wfile(main_cfg, text);
    free(text);
    f = tbx_inip_file_read_jail(main_cfg, 1, jail);
    check(strcmp(flat(f), "[main] [crlf] c=1 [crlf] c=1") == 0, "includes with \\r\\n endings: got %s", flat(f));
    tbx_inip_destroy(f);

    //** Tabs around an include's file name and an include path
    text = fmt("[main]\n%%include\t%s/sub/crlf.cfg\t\n%%include_path\t%s/sub\t\n%%include\tcrlf.cfg\n", jail, jail);
    wfile(main_cfg, text);
    free(text);
    f = tbx_inip_file_read_jail(main_cfg, 1, jail);
    check(strcmp(flat(f), "[main] [crlf] c=1 [crlf] c=1") == 0, "includes with tabs: got %s", flat(f));
    tbx_inip_destroy(f);

    //** A relative include is looked for in the config's directory before the CWD
    wfile("order.cfg", "[order]\nfrom = cwd\n");
    wfile("jail/order.cfg", "[order]\nfrom = config_dir\n");
    wfile(main_cfg, "[main]\n%include order.cfg\n");
    f = tbx_inip_file_read_jail(main_cfg, 1, "/");
    check(strcmp(flat(f), "[main] [order] from=config_dir") == 0, "include order: got %s", flat(f));
    tbx_inip_destroy(f);

    //** A symlink, .. and a path to a sibling that starts with the jail's name
    const char *bad[] = { "%s/link.cfg", "%s/../jail-other/inc.cfg", "%s-other/inc.cfg", "link.cfg", NULL };
    for (i=0; bad[i]; i++) {
        snprintf(inc, sizeof(inc), bad[i], jail);
        text = fmt("[main]\nb = 2\n%%include %s\n", inc);
        wfile(main_cfg, text);
        free(text);
        rc = tbx_inip_file2string_jail(main_cfg, &out, &nb, jail);
        check((rc != 0) && (out == NULL), "include %s: should be outside the jail, rc=%d %s", bad[i], rc, (out) ? out : "(NULL)");
        tbx_free(out);
        f = tbx_inip_file_read_jail(main_cfg, 1, jail);
        check(f == NULL, "file_read_jail include %s: should fail, got %s", bad[i], flat(f));
        tbx_inip_destroy(f);
    }

    //** The jail with a trailing '/', and the whole filesystem
    snprintf(jail2, sizeof(jail2), "%s/", jail);
    wfile(main_cfg, "[main]\nb = 2\n%include sub/in.cfg\n");
    rc = tbx_inip_file2string_jail(main_cfg, &out, &nb, jail2);
    check((rc == 0) && out, "jail with a trailing /: rc=%d", rc);
    tbx_free(out);
    wfile(main_cfg, "[main]\nb = 2\n%include link.cfg\n");
    rc = tbx_inip_file2string_jail(main_cfg, &out, &nb, "/");
    check((rc == 0) && out && strstr(out, "[secret]"), "jail of /: rc=%d", rc);
    tbx_free(out);
    rc = tbx_inip_file2string_jail(main_cfg, &out, &nb, jail2);
    check((rc != 0) && (out == NULL), "symlink out of a jail with a trailing /: rc=%d", rc);
    tbx_free(out);

    //** A missing include, and one without a file name
    f = tbx_inip_string_read("[a]\nk = 1\n%include no-such-file.cfg\n[b]\nj = 2\n", 1);
    check(f == NULL, "missing include: should fail");
    tbx_inip_destroy(f);
    f = tbx_inip_string_read("[a]\nk = 1\n%include   \n[b]\nj = 2\n", 1);
    check(f == NULL, "include without a file name: should fail, got %s", flat(f));
    tbx_inip_destroy(f);
    rc = tbx_inip_text2string("[a]\n%include \n", &out, &nb);
    check((rc != 0) && (out == NULL), "text2string include without a file name: rc=%d", rc);
    tbx_free(out);
    f = tbx_inip_string_read("[a]\nk = 1\n%include_path  \n[b]\nj = 2\n", 1);
    check(f == NULL, "include path without a path: should fail, got %s", flat(f));
    tbx_inip_destroy(f);

    //** Without a jail an include fails the load and the file isn't even opened, since opening a FIFO would block.
    //** inotify sees any open of the file, which a read with a jail shows
    wfile("noopen.cfg", "[x]\nj = 2\n");
    text = fmt("[a]\nk = 1\n%%include %s/noopen.cfg\n", cwd);
    int ifd = inotify_init1(IN_NONBLOCK);
    int wd = (ifd >= 0) ? inotify_add_watch(ifd, "noopen.cfg", IN_OPEN) : -1;
    char ev[4096];
    if (wd < 0) {
        check(0, "can't watch noopen.cfg with inotify");
    } else {
        f = tbx_inip_string_read_jail(text, 1, NULL);
        check(f == NULL, "include without a jail: should fail, got %s", flat(f));
        tbx_inip_destroy(f);
        rc = tbx_inip_text2string_jail(text, &out, &nb, NULL);
        check((rc != 0) && (out == NULL), "text2string include without a jail: rc=%d", rc);
        tbx_free(out);
        check(read(ifd, ev, sizeof(ev)) <= 0, "include without a jail: the file was opened");
        f = tbx_inip_string_read_jail(text, 1, "/");
        check(strcmp(flat(f), "[a] k=1 [x] j=2") == 0, "include with a jail: got %s", flat(f));
        tbx_inip_destroy(f);
        check(read(ifd, ev, sizeof(ev)) > 0, "include with a jail: inotify didn't see the open");
    }
    if (ifd >= 0) close(ifd);
    free(text);

    //** Many includes in a row that add no lines, which mustn't use up the stack
    wfile("empty.cfg", "");
    text = malloc(50000*20 + 64);
    nb = sprintf(text, "[a]\n");
    for (i=0; i<50000; i++) nb += sprintf(text+nb, "%%include empty.cfg\n");
    sprintf(text+nb, "k = 1\n");
    f = tbx_inip_string_read(text, 1);
    check(strcmp(flat(f), "[a] k=1") == 0, "50000 includes of an empty file: got %s", flat(f));
    tbx_inip_destroy(f);
    free(text);

    //** %include and %include_path can be indented, and without an argument they fail the load
    text = fmt("[a]\n  %%include_path %s/jail/sub\n\t%%include in.cfg\n  %%include\t%s/jail/sub/in.cfg\n", cwd, cwd);
    f = tbx_inip_string_read(text, 1);
    check(strcmp(flat(f), "[a] [inside] i=1 [inside] i=1") == 0, "indented includes: got %s", flat(f));
    tbx_inip_destroy(f);
    free(text);
    //** A blank or '#' in an include's name or path is escaped with a '\', and the escapes are dropped
    mkdirs("esc dir");
    wfile("esc dir/my file.cfg", "[sp]\ns = 1\n");
    wfile("esc dir/a#b.cfg", "[hash]\nh = 1\n");
    text = fmt("[a]\n%%include %s/esc\\ dir/my\\ file.cfg\n%%include_path %s/esc\\ dir\n%%include a\\#b.cfg\n", cwd, cwd);
    f = tbx_inip_string_read(text, 1);
    check(strcmp(flat(f), "[a] [sp] s=1 [hash] h=1") == 0, "escaped include names: got %s", flat(f));
    tbx_inip_destroy(f);
    free(text);
    const char *bare[] = { "[a]\nk = 1\n%include\n", "[a]\nk = 1\n%include_path\n", "[a]\nk = 1\n  %include  \n", "[a]\nk = 1\n%include", NULL };
    for (i=0; bare[i]; i++) {
        f = tbx_inip_string_read(bare[i], 1);
        check(f == NULL, "bare include case %d: should fail, got %s", i, flat(f));
        tbx_inip_destroy(f);
    }

    //** Include loops fail quickly
    wfile("self.cfg", "[a]\nk = 1\n%include self.cfg\n");
    wfile("loop_a.cfg", "[a]\nk = 1\n%include loop_b.cfg\n");
    wfile("loop_b.cfg", "[b]\nj = 2\n%include loop_a.cfg\n");
    const char *loops[] = { "self.cfg", "loop_a.cfg", NULL };
    for (i=0; loops[i]; i++) {
        t = now_sec();
        f = tbx_inip_file_read(loops[i], 1);
        t = now_sec() - t;
        check(f == NULL, "include loop %s: should fail", loops[i]);
        check(t < LOOP_SECONDS, "include loop %s: took %.1fs", loops[i], t);
        tbx_inip_destroy(f);
        rc = tbx_inip_file2string(loops[i], &out, &nb);
        check((rc != 0) && (out == NULL), "file2string include loop %s: rc=%d", loops[i], rc);
        tbx_free(out);
    }

    //** Includes nested 1024 deep load and one more fails.  Each nested include keeps its file open
    struct rlimit rl;
    getrlimit(RLIMIT_NOFILE, &rl);
    if ((rl.rlim_cur != RLIM_INFINITY) && (rl.rlim_cur < 1200)) {
        rl.rlim_cur = ((rl.rlim_max == RLIM_INFINITY) || (rl.rlim_max >= 1200)) ? 1200 : rl.rlim_max;
        setrlimit(RLIMIT_NOFILE, &rl);
        getrlimit(RLIMIT_NOFILE, &rl);
    }
    if ((rl.rlim_cur != RLIM_INFINITY) && (rl.rlim_cur < 1200)) {
        printf("  SKIP  1024 nested includes: the open file limit is %ld\n", (long)rl.rlim_cur);
        return;
    }
    for (i=2; i<=1025; i++) {
        snprintf(fname, sizeof(fname), "deep%d.cfg", i);
        text = fmt("[d%d]\nk = %d\n%%include deep%d.cfg\n", i, i, i+1);
        wfile(fname, text);
        free(text);
    }
    wfile("deep1026.cfg", "[d1026]\nk = 1026\n");
    wfile("deep_top.cfg", "[top]\n%include deep3.cfg\n");    //** deep3.cfg to deep1026.cfg are 1024 nested includes
    f = tbx_inip_file_read("deep_top.cfg", 1);
    check(f && (count_groups(f) == 1025), "1024 nested includes: got %d groups", (f) ? count_groups(f) : -1);
    tbx_inip_destroy(f);
    wfile("deep_top.cfg", "[top]\n%include deep2.cfg\n");    //** And from deep2.cfg 1025
    f = tbx_inip_file_read("deep_top.cfg", 1);
    check(f == NULL, "1025 nested includes: should fail");
    tbx_inip_destroy(f);
}

//*******************************************************************************
// hints - The hint operations and ranks
//*******************************************************************************

static void part_hints(void)
{
    tbx_inip_file_t *f;
    tbx_inip_hint_t *h;
    char cwd[PATH_MAX], hints[PATH_MAX+64], *v;
    const char *two = "[a]\nk = 1\n[b]\nk = 2\n";
    const char *three = "[a]\nk = 1\n[b]\nk = 2\n[a]\nk = 3\n";

    //** Keys
    hint_case(two, "--ini-hint-add a/new=v", "[a] k=1 new=v [b] k=2");
    hint_case(two, "--ini-hint-add a/new:1=v", "[a] k=1 new=v [b] k=2");
    hint_case(two, "--ini-hint-add a/new:-1=v", "[a] k=1 new=v [b] k=2");
    hint_case(two, "--ini-hint-add a/new:2=v", "[a] k=1 [b] k=2");
    hint_case(two, "--ini-hint-add a/k=x", "[a] k=x k=1 [b] k=2");
    hint_case(two, "--ini-hint-add a/k:1=x", "[a] k=x k=1 [b] k=2");
    hint_case(two, "--ini-hint-add a/k:2=x", "[a] k=1 k=x [b] k=2");
    hint_case(two, "--ini-hint-add a/k:-1=x", "[a] k=1 k=x [b] k=2");
    hint_case(two, "--ini-hint-add a/k:3=x", "[a] k=1 [b] k=2");
    hint_case(two, "--ini-hint-add a/k=", "[a] k= k=1 [b] k=2");
    hint_case(two, "--ini-hint-add a/k=abc==", "[a] k=abc== k=1 [b] k=2");
    hint_case(two, "--ini-hint-add a/url=http://h:80/p?x=1&y=2", "[a] k=1 url=http://h:80/p?x=1&y=2 [b] k=2");
    hint_case(two, "--ini-hint-replace a/k=abc=", "[a] k=abc= [b] k=2");
    hint_case(two, "--ini-hint-default a/k=9 --ini-hint-default a/j=8", "[a] k=1 j=8 [b] k=2");
    hint_case(two, "--ini-hint-remove a/k", "[a] [b] k=2");
    hint_case(two, "--ini-hint-remove a/nokey", "[a] k=1 [b] k=2");

    //** Sections
    hint_case(two, "--ini-hint-add new/key=v", "[a] k=1 [b] k=2 [new] key=v");
    hint_case(two, "--ini-hint-add new:-1/key=v", "[a] k=1 [b] k=2 [new] key=v");
    hint_case(two, "--ini-hint-add new:1/key=v", "[a] k=1 [b] k=2");
    hint_case(two, "--ini-hint-add new", "[a] k=1 [b] k=2 [new]");
    hint_case(two, "--ini-hint-add new:1", "[a] k=1 [b] k=2 [new]");
    hint_case(two, "--ini-hint-add new:-1", "[a] k=1 [b] k=2 [new]");
    hint_case(two, "--ini-hint-add new:2", "[a] k=1 [b] k=2");
    hint_case(two, "--ini-hint-add a", "[a] [a] k=1 [b] k=2");
    hint_case(two, "--ini-hint-add a:1", "[a] [a] k=1 [b] k=2");
    hint_case(two, "--ini-hint-add a:2", "[a] k=1 [a] [b] k=2");
    hint_case(two, "--ini-hint-add a:-1", "[a] k=1 [a] [b] k=2");
    hint_case(two, "--ini-hint-add b:-1", "[a] k=1 [b] k=2 [b]");
    hint_case(two, "--ini-hint-add b", "[a] k=1 [b] [b] k=2");
    hint_case(two, "--ini-hint-add a:3", "[a] k=1 [b] k=2");
    hint_case(three, "--ini-hint-add a:2/j=v", "[a] k=1 [b] k=2 [a] k=3 j=v");
    hint_case(three, "--ini-hint-add a:-1/j=v", "[a] k=1 [b] k=2 [a] k=3 j=v");
    hint_case(three, "--ini-hint-add a:3", "[a] k=1 [b] k=2 [a] k=3 [a]");

    //** Without a rank remove, replace and default use the last match, the one lookups return
    const char *twokeys = "[a]\nk = 1\nk = 2\n";
    hint_case(three, "--ini-hint-replace a/k=x", "[a] k=1 [b] k=2 [a] k=x");
    hint_case(three, "--ini-hint-replace a:1/k=x", "[a] k=x [b] k=2 [a] k=3");
    hint_case(three, "--ini-hint-remove a/k", "[a] k=1 [b] k=2 [a]");
    hint_case(three, "--ini-hint-remove a:1/k", "[a] [b] k=2 [a] k=3");
    hint_case(three, "--ini-hint-remove a", "[a] k=1 [b] k=2");
    hint_case(three, "--ini-hint-remove a:1", "[b] k=2 [a] k=3");
    hint_case(three, "--ini-hint-default a/k=9", "[a] k=1 [b] k=2 [a] k=3");
    hint_case("[a]\nj = 1\n[b]\n[a]\nk = 3\n", "--ini-hint-default a/j=9", "[a] j=1 [b] [a] k=3 j=9");
    hint_case(twokeys, "--ini-hint-replace a/k=x", "[a] k=1 k=x");
    hint_case(twokeys, "--ini-hint-replace a/k:1=x", "[a] k=x k=2");
    hint_case(twokeys, "--ini-hint-remove a/k", "[a] k=1");
    hint_case(twokeys, "--ini-hint-remove a/k:1", "[a] k=2");
    f = tbx_inip_string_read_with_hints_string(three, "--ini-hint-replace a/k=x", 1);
    v = get(f, "a", "k");
    check(strcmp(v, "x") == 0, "replace with [a] twice: lookup got %s", v);
    tbx_free(v);
    tbx_inip_destroy(f);
    hint_case(two, "--ini-hint-remove a", "[b] k=2");
    hint_case(two, "--ini-hint-remove b --ini-hint-remove a", "");
    hint_case(two, "--ini-hint-remove b --ini-hint-remove a --ini-hint-add z/q=1", "[z] q=1");
    hint_case("", "--ini-hint-add a/k=1", "[a] k=1");
    hint_case("", "--ini-hint-add a:-1/k=1", "[a] k=1");
    hint_case("", "--ini-hint-add a", "[a]");

    //** Bad hints are skipped without stopping the rest
    hint_case(two, "--ini-hint-add a/key", "[a] k=1 [b] k=2");
    hint_case(two, "--ini-hint-add a/ --ini-hint-add a/x=1", "[a] k=1 x=1 [b] k=2");
    hint_case(two, "--ini-hint-add : --ini-hint-add a/x=1", "[a] k=1 x=1 [b] k=2");
    hint_case(two, "--ini-hint-add /k=1 --ini-hint-replace a/key --ini-hint-default a/key --ini-hint-add a/x=1", "[a] k=1 x=1 [b] k=2");
    hint_case(two, "--ini-hint-add a/x=1 --ini-hint-add", "[a] k=1 x=1 [b] k=2");

    //** Merges, by a name, a relative and an absolute path, and a name with a ':'
    wfile("m.cfg", "[m]\nx = 1\n[n]\ny = 2\n");
    mkdirs("mdir");
    wfile("mdir/m2.cfg", "[m2]\nz = 3\n");
    wfile("mdir/a:1.cfg", "[m3]\nw = 4\n");
    hint_case("", "--ini-hint-merge m.cfg", "[m] x=1 [n] y=2");
    hint_case(two, "--ini-hint-merge m.cfg", "[a] k=1 [b] k=2 [m] x=1 [n] y=2");
    hint_case(two, "--ini-hint-merge no-such.cfg --ini-hint-add a/x=1", "[a] k=1 x=1 [b] k=2");
    if (getcwd(cwd, sizeof(cwd))) {
        snprintf(hints, sizeof(hints), "--ini-hint-merge %s/mdir/m2.cfg", cwd);
        hint_case(two, hints, "[a] k=1 [b] k=2 [m2] z=3");
    }
    hint_case(two, "--ini-hint-merge mdir/m2.cfg", "[a] k=1 [b] k=2 [m2] z=3");
    hint_case(two, "--ini-hint-merge mdir/a:1.cfg --ini-hint-merge m.cfg", "[a] k=1 [b] k=2 [m3] w=4 [m] x=1 [n] y=2");

    //** The public API with a hint that has no value or section
    f = tbx_inip_string_read(two, 1);
    h = tbx_inip_hint_new(TBX_INIP_HINT_ADD, "a", 0, "nv", 0, NULL);
    check(tbx_inip_hint_apply(f, h) != 0, "hint_new add with no value: should fail");
    tbx_inip_hint_destroy(h);
    h = tbx_inip_hint_new(TBX_INIP_HINT_REMOVE, NULL, 0, "k", 0, NULL);
    check(tbx_inip_hint_apply(f, h) != 0, "hint_new with no section: should fail");
    tbx_inip_hint_destroy(h);
    check(strcmp(flat(f), "[a] k=1 [b] k=2") == 0, "hint_new bad hints changed the tree: %s", flat(f));
    tbx_inip_destroy(f);

    //** Loads that fail with hints
    f = tbx_inip_string_read_with_hints_string("[a]\nk = ${undefined}\n", "--ini-hint-add a/x=1", 1);
    check(f == NULL, "load error with hints: should fail");
    tbx_inip_destroy(f);
    f = tbx_inip_string_read_with_hints_string("[a\nk = 1\n", "--ini-hint-add a/x=1", 1);
    check(f == NULL, "missing ] with hints: should fail");
    tbx_inip_destroy(f);
}

//*******************************************************************************
// misc - dup and destroy, counts, integers, serialize and stdin
//*******************************************************************************

static void part_misc(void)
{
    tbx_inip_file_t *f, *f2;
    char *v;
    int pfd[2], saved;

    //** dup and destroy
    f = tbx_inip_string_read("[a]\nk = 1\n", 1);
    f2 = tbx_inip_dup(f);
    tbx_inip_destroy(f);
    v = get(f2, "a", "k");
    check(strcmp(v, "1") == 0, "after 1 of 2 destroys: k=%s", v);
    tbx_free(v);
    tbx_inip_destroy(f2);

    //** Group counts
    f = tbx_inip_string_read("[a]\nk = 1\n[b]\n[c]\n", 1);
    check(f && (tbx_inip_group_count(f) == 3), "group count %d", (f) ? tbx_inip_group_count(f) : -1);
    tbx_inip_destroy(f);

    //** Integers, empty values and serialize
    f = tbx_inip_string_read("[a]\nk =\nj = 42\nx = 1.5\n", 1);
    if (!f) { check(0, "integers: load failed"); return; }
    check(tbx_inip_get_integer(f, "a", "j", 7) == 42, "integer j");
    check(tbx_inip_get_integer(f, "a", "none", 7) == 7, "integer default");
    v = tbx_inip_serialize(f);
    check(strcmp(v, "[a]\nk=\nj=42\nx=1.5\n\n") == 0, "serialize: %s", v);
    tbx_free(v);
    tbx_inip_destroy(f);

    //** Serializing many times the starting buffer, in short lines and one long value
    for (int big=0; big<2; big++) {
        char *text = malloc(100000), *want = malloc(100000), *x = rep('x', 8000);
        int nt = 0, nw = 0;
        if (big) {  //** A 32 KB value from parameters
            sprintf(text, "[_parameters]\nbig = %s\n[a]\nk = ${big}${big}${big}${big}\n", x);
            nw = sprintf(want, "[_parameters]\nbig=%s\n\n[a]\nk=%s%s%s%s\n\n", x, x, x, x, x);
        } else {    //** 1000 sections, about 25 KB
            for (int i=0; i<1000; i++) {
                nt += sprintf(text+nt, "[g%d]\nkey_%d = value_%d\n", i, i, i);
                nw += sprintf(want+nw, "[g%d]\nkey_%d=value_%d\n\n", i, i, i);
            }
        }
        f = tbx_inip_string_read(text, 1);
        v = (f) ? tbx_inip_serialize(f) : NULL;
        check(v && (strcmp(v, want) == 0), "serialize %s: %zu bytes want %d", (big) ? "a 32 KB value" : "1000 sections", (v) ? strlen(v) : 0, nw);
        tbx_free(v);
        tbx_inip_destroy(f);
        free(text);
        free(want);
        free(x);
    }

    //** Reading from stdin leaves it open
    if (pipe(pfd) != 0) { check(0, "pipe failed"); return; }
    if (write(pfd[1], "[s]\nk = 1\n", 10) != 10) check(0, "pipe write failed");
    close(pfd[1]);
    saved = dup(0);
    dup2(pfd[0], 0);
    close(pfd[0]);
    f = tbx_inip_file_read("-", 1);
    check(strcmp(flat(f), "[s] k=1") == 0, "stdin: got %s", flat(f));
    tbx_inip_destroy(f);
    check(fcntl(0, F_GETFD) != -1, "stdin was closed");
    dup2(saved, 0);
    close(saved);
    clearerr(stdin);
}

//*******************************************************************************
// params - Parameter loops, chains, the size cap and a lone '$'
//*******************************************************************************

static void part_params(void)
{
    tbx_inip_file_t *f;
    char *text, *v, *big;
    int n, i, refs;
    double t;

    //** Loops fail the load quickly
    const char *loops[] = { "[_parameters]\nx = ${x}\n[a]\nk = <${x}>\n",
                            "[_parameters]\nx = ${x}${x}\n[a]\nk = ${x}\n",
                            "[_parameters]\na = ${b}${b}\nb = ${a}${a}\n[s]\nk = ${a}\n",
                            "[_parameters]\na = ${b}\nb = ${a}\n[s]\nk = ${a}\n",
                            NULL };
    for (i=0; loops[i]; i++) {
        t = now_sec();
        f = tbx_inip_string_read(loops[i], 1);
        t = now_sec() - t;
        check(f == NULL, "parameter loop %d: should fail, got %.60s", i, flat(f));
        check(t < LOOP_SECONDS, "parameter loop %d: took %.1fs", i, t);
        tbx_inip_destroy(f);
    }

    //** Chains that need many passes still resolve, in either order
    text = malloc(4096);
    n = sprintf(text, "[_parameters]\n");
    for (i=1; i<15; i++) n += sprintf(text+n, "p%d = ${p%d}\n", i, i+1);
    sprintf(text+n, "p15 = end\n[s]\nk = ${p1}\n");
    f = tbx_inip_string_read(text, 1);
    v = get(f, "s", "k");
    check(strcmp(v, "end") == 0, "15 deep chain: k=%s", v);
    tbx_free(v);
    tbx_inip_destroy(f);
    n = sprintf(text, "[_parameters]\np15 = end\n");
    for (i=14; i>0; i--) n += sprintf(text+n, "p%d = ${p%d}\n", i, i+1);
    sprintf(text+n, "[s]\nk = ${p1}\n");
    f = tbx_inip_string_read(text, 1);
    v = get(f, "s", "k");
    check(strcmp(v, "end") == 0, "15 deep backward chain: k=%s", v);
    tbx_free(v);
    tbx_inip_destroy(f);
    free(text);

    //** The 1 MB cap on substituted values
    big = rep('b', 1000);
    for (refs=900; refs<=1100; refs += 200) {
        text = malloc(20000);
        n = sprintf(text, "[_parameters]\nbig = %s\n[s]\nk = ", big);
        for (i=0; i<refs; i++) n += sprintf(text+n, "${big}");
        sprintf(text+n, "\n");
        f = tbx_inip_string_read(text, 1);
        if (refs < 1000) {
            v = get(f, "s", "k");
            check(strlen(v) == (size_t)refs*1000, "%d refs: k is %zu bytes", refs, strlen(v));
            tbx_free(v);
        } else {
            check(f == NULL, "%d refs: over the cap so it should fail", refs);
        }
        tbx_inip_destroy(f);
        free(text);
    }
    free(big);

    //** Every [_parameters] section is used and the last definition wins
    f = tbx_inip_string_read("[_parameters]\np = 1\nq = ${r}\n[a]\nk = ${p}\nj = ${q}\n[_parameters]\np = 2\nr = val\n", 1);
    v = get(f, "a", "k");
    check(strcmp(v, "2") == 0, "2 [_parameters] sections: k=%s want 2", v);
    tbx_free(v);
    v = get(f, "a", "j");
    check(strcmp(v, "val") == 0, "2 [_parameters] sections: j=%s want val", v);
    tbx_free(v);
    tbx_inip_destroy(f);
    wfile("p2.cfg", "[_parameters]\nsecond = 2\n");
    f = tbx_inip_string_read("[_parameters]\nh = host1\n%include p2.cfg\n[lio]\nk = ${h}\nj = ${second}\n", 1);
    check(strcmp(flat(f), "[_parameters] h=host1 [_parameters] second=2 [lio] k=host1 j=2") == 0, "[_parameters] from an include: got %s", flat(f));
    tbx_inip_destroy(f);

    //** Environment variables, for a resolved load and in lio_init()'s order.  A parameter with the same name wins
    setenv("INIP_TEST_ENV", "envval", 1);
    f = tbx_inip_string_read("[_parameters]\np = val\n[a]\nk = ${INIP_TEST_ENV}/${p}\n", 1);
    v = get(f, "a", "k");
    check(strcmp(v, "envval/val") == 0, "environment variable: k=%s", v);
    tbx_free(v);
    tbx_inip_destroy(f);
    f = tbx_inip_string_read("[_parameters]\np = val\n[a]\nk = ${INIP_TEST_ENV}/${p}\n", 0);
    n = (f) ? tbx_inip_apply_params(f) : -1;
    v = get(f, "a", "k");
    check((strcmp(v, "envval/val") == 0) && (n == 0), "environment variable in lio_init()'s order: k=%s errors=%d", v, n);
    tbx_free(v);
    tbx_inip_destroy(f);
    f = tbx_inip_string_read("[_parameters]\nINIP_TEST_ENV = param\n[a]\nk = ${INIP_TEST_ENV}\n", 1);
    v = get(f, "a", "k");
    check(strcmp(v, "param") == 0, "parameter and environment variable: k=%s", v);
    tbx_free(v);
    tbx_inip_destroy(f);
    unsetenv("INIP_TEST_ENV");

    //** An undefined name is kept as is, also next to a defined one, and is an error
    f = tbx_inip_string_read("[_parameters]\np = val\n[a]\nk = ${undefined}/x-${p}\n", 0);
    n = (f) ? tbx_inip_apply_params(f) : -1;
    v = get(f, "a", "k");
    check((strcmp(v, "${undefined}/x-val") == 0) && (n == 1), "undefined next to a parameter: k=%s errors=%d", v, n);
    tbx_free(v);
    tbx_inip_destroy(f);
    f = tbx_inip_string_read("[_parameters]\np = val\n[a]\nk = ${undefined}/x-${p}\n", 1);
    check(f == NULL, "undefined next to a parameter in a resolved load: should fail, got %s", flat(f));
    tbx_inip_destroy(f);

    //** A '$' without a '{' is just a '$'
    f = tbx_inip_string_read("[_parameters]\np = val\n[a]\nk = cost $5 ${p}\nj = $${p}\nl = a$\nm = $\n", 1);
    check(strcmp(flat(f), "[_parameters] p=val [a] k=cost $5 val j=$val l=a$ m=$") == 0, "lone $: got %s", flat(f));
    tbx_inip_destroy(f);
}

//*******************************************************************************
// hintparams - Parameters in hints
//*******************************************************************************

static void part_hintparams(void)
{
    tbx_inip_file_t *f;
    tbx_inip_hint_t *h;
    char *v;
    int i, nerr;
    const char *params = "[_parameters]\np = val\n[a]\nk = 1\n";

    hint_case(params, "--ini-hint-add a/h=${p}", "[_parameters] p=val [a] k=1 h=val");
    hint_case(params, "--ini-hint-replace a/k=<${p}>", "[_parameters] p=val [a] k=<val>");
    hint_case(params, "--ini-hint-add new/h=${p}", "[_parameters] p=val [a] k=1 [new] h=val");
    hint_case(params, "--ini-hint-add a/h=$5", "[_parameters] p=val [a] k=1 h=$5");
    hint_case(params, "--ini-hint-add a/h=\\${p}", "[_parameters] p=val [a] k=1 h=\\${p}");
    hint_case(params, "--ini-hint-add a/h=${undefined}", "(NULL)");

    //** Hints see the sections after their names are substituted
    hint_case("[_parameters]\nn = foo\n[cool-${n}]\nk = 1\n", "--ini-hint-add cool-foo/j=2", "[_parameters] n=foo [cool-foo] k=1 j=2");
    hint_case("[_parameters]\nn = foo\n[cool-${n}]\nk = ${n}\n", "--ini-hint-replace cool-foo/k=${n}${n}", "[_parameters] n=foo [cool-foo] k=foofoo");

    //** lio_init()'s order: read without resolving, apply the hints, then the parameters
    const char *texts[] = { "[_parameters]\nc = cache-direct\n[lio]\ntimeout = 60\n",
                            "[_parameters]\nc = cache-direct\nt = 60\n[lio]\ntimeout = ${t}\n",
                            "[lio]\ntimeout = 60\n",
                            NULL };
    const char *want[] = { "cache-direct", "cache-direct", "${c}", NULL };
    for (i=0; texts[i]; i++) {
        f = tbx_inip_string_read(texts[i], 0);
        if (!f) { check(0, "lio order case %d: load failed", i); continue; }
        h = tbx_inip_hint_new(TBX_INIP_HINT_REPLACE, "lio", 0, "cache", 0, "${c}");
        tbx_inip_hint_apply(f, h);
        tbx_inip_hint_destroy(h);
        nerr = tbx_inip_apply_params(f);
        v = get(f, "lio", "cache");
        check(strcmp(v, want[i]) == 0, "lio order case %d: cache=%s want %s", i, v, want[i]);
        check((nerr == 0) == (i < 2), "lio order case %d: %d errors", i, nerr);
        tbx_free(v);
        tbx_inip_destroy(f);
    }

    //** And merging a file that has its own [_parameters]
    wfile("pmerge.cfg", "[_parameters]\nother = 2\n[m]\nx = ${other}\n");
    f = tbx_inip_string_read("[_parameters]\nh = host1\n[lio]\nk = ${h}\n", 0);
    if (!f) { check(0, "lio order merge: load failed"); return; }
    h = tbx_inip_hint_new(TBX_INIP_HINT_MERGE, "pmerge.cfg", 0, NULL, 0, NULL);
    check(tbx_inip_hint_apply(f, h) == 0, "lio order merge: the merge failed");
    tbx_inip_hint_destroy(h);
    nerr = tbx_inip_apply_params(f);
    check(nerr == 0, "lio order merge: %d errors", nerr);
    check(strcmp(flat(f), "[_parameters] h=host1 [lio] k=host1 [_parameters] other=2 [m] x=2") == 0, "lio order merge: got %s", flat(f));
    tbx_inip_destroy(f);

    //** A merged file using the original's parameters, in lio_init()'s order and in a resolved load
    wfile("puses.cfg", "[lio]\ncache = ${c}\n");
    f = tbx_inip_string_read("[_parameters]\nc = cache-direct\n[lio]\ntimeout = 60\n", 0);
    if (!f) { check(0, "lio order merge using the original's parameters: load failed"); return; }
    h = tbx_inip_hint_new(TBX_INIP_HINT_MERGE, "puses.cfg", 0, NULL, 0, NULL);
    check(tbx_inip_hint_apply(f, h) == 0, "lio order merge using the original's parameters: the merge failed");
    tbx_inip_hint_destroy(h);
    nerr = tbx_inip_apply_params(f);
    check(nerr == 0, "lio order merge using the original's parameters: %d errors", nerr);
    check(strcmp(flat(f), "[_parameters] c=cache-direct [lio] timeout=60 [lio] cache=cache-direct") == 0, "lio order merge using the original's parameters: got %s", flat(f));
    tbx_inip_destroy(f);
    hint_case("[_parameters]\nc = cd\n[lio]\nt = 1\n", "--ini-hint-merge puses.cfg", "[_parameters] c=cd [lio] t=1 [lio] cache=cd");

    //** Hints after a merge see the merged sections' substituted names, and an undefined parameter in it fails the load
    wfile("pnames.cfg", "[cool-${n}]\nk = 1\n");
    hint_case("[_parameters]\nn = foo\n", "--ini-hint-merge pnames.cfg --ini-hint-add cool-foo/j=2", "[_parameters] n=foo [cool-foo] k=1 j=2");
    wfile("pundef.cfg", "[m]\nx = ${nope}\n");
    hint_case("[a]\nk = 1\n", "--ini-hint-merge pundef.cfg", "(NULL)");
}

//*******************************************************************************
// readerr - Read errors and a jail given through a symlink
//*******************************************************************************

static void part_readerr(void)
{
    tbx_inip_file_t *f;
    char cwd[PATH_MAX], jail[PATH_MAX+16], j2[PATH_MAX+16], main_cfg[PATH_MAX+32];
    char *out, *text;
    int nb, rc, trail;

    //** Directories can't be read
    mkdirs("mdir");
    f = tbx_inip_string_read("[a]\nk = 1\n%include mdir\n[b]\nj = 2\n", 1);
    check(f == NULL, "include of a directory: should fail, got %s", flat(f));
    tbx_inip_destroy(f);
    f = tbx_inip_file_read("mdir", 1);
    check(f == NULL, "reading a directory: should fail, got %s", flat(f));
    tbx_inip_destroy(f);
    rc = tbx_inip_file2string("mdir", &out, &nb);
    check((rc != 0) && (out == NULL), "file2string of a directory: rc=%d", rc);
    tbx_free(out);
    rc = tbx_inip_text2string("[a]\n%include mdir\n", &out, &nb);
    check((rc != 0) && (out == NULL), "text2string including a directory: rc=%d", rc);
    tbx_free(out);

    //** A jail given through a symlink
    if (!getcwd(cwd, sizeof(cwd))) { check(0, "getcwd failed"); return; }
    mkdirs("realjail");
    mkdirs("outside");
    if (symlink("realjail", "linkjail") != 0) check(0, "can't make linkjail");
    wfile("realjail/inc.cfg", "[inc]\ni = 1\n");
    wfile("outside/x.cfg", "[secret]\ns = 1\n");
    if (symlink("../outside/x.cfg", "realjail/out.cfg") != 0) check(0, "can't make realjail/out.cfg");
    snprintf(jail, sizeof(jail), "%s/linkjail", cwd);
    snprintf(main_cfg, sizeof(main_cfg), "%s/main.cfg", jail);
    for (trail=0; trail<2; trail++) {
        snprintf(j2, sizeof(j2), "%s%s", jail, (trail) ? "/" : "");
        wfile(main_cfg, "[m]\nb = 2\n%include inc.cfg\n");
        rc = tbx_inip_file2string_jail(main_cfg, &out, &nb, j2);
        check((rc == 0) && out && strstr(out, "[inc]"), "symlinked jail %s: include rejected rc=%d", j2, rc);
        tbx_free(out);
        f = tbx_inip_file_read_jail(main_cfg, 1, j2);
        check(f && (count_groups(f) == 2), "file_read_jail symlinked jail %s: got %s", j2, flat(f));
        tbx_inip_destroy(f);
        wfile(main_cfg, "[m]\nb = 2\n%include out.cfg\n");
        rc = tbx_inip_file2string_jail(main_cfg, &out, &nb, j2);
        check((rc != 0) && (out == NULL), "symlinked jail %s: escape through a symlink allowed", j2);
        tbx_free(out);
    }
    text = fmt("%s/realjail", cwd);
    wfile(main_cfg, "[m]\nb = 2\n%include inc.cfg\n");
    rc = tbx_inip_file2string_jail(main_cfg, &out, &nb, text);
    check((rc == 0) && out, "real jail: rc=%d", rc);
    tbx_free(out);
    free(text);
}

//*******************************************************************************

typedef struct {
    const char *name;
    void (*fn)(void);
} part_t;

static part_t parts[] = {
    { "subst", part_subst },
    { "lines", part_lines },
    { "convert", part_convert },
    { "include", part_include },
    { "hints", part_hints },
    { "misc", part_misc },
    { "params", part_params },
    { "hintparams", part_hintparams },
    { "readerr", part_readerr }
};

int main(int argc, char **argv)
{
    int i, j, np;
    char *base, *work;

    setvbuf(stdout, NULL, _IOLBF, 0);  //** So the WRONG lines aren't lost if a later check crashes
    np = sizeof(parts) / sizeof(part_t);
    for (i=1; i<argc; i++) {
        for (j=0; j<np; j++) if (strcmp(argv[i], parts[j].name) == 0) break;
        if (j == np) {
            printf("inip_test [part ...]\n    With no parts it runs them all.  The parts:");
            for (j=0; j<np; j++) printf(" %s", parts[j].name);
            printf("\n");
            return(1);
        }
    }

    //** Make the directory for the files
    base = getenv("HT_WORK");
    if ((!base) || (base[0] == '\0')) base = getenv("TMPDIR");
    if ((!base) || (base[0] == '\0')) base = "/tmp";
    mkdirs(base);
    work = fmt("%s/inip_test.XXXXXX", base);
    if ((mkdtemp(work) == NULL) || (chdir(work) != 0)) {
        printf("Can't make or use the work directory %s\n", work);
        free(work);
        return(1);
    }

    apr_initialize();
    tbx_random_startup();  //** So ${RANDOM} doesn't leave the random number pool behind

    for (j=0; j<np; j++) {
        if (argc > 1) {
            for (i=1; i<argc; i++) if (strcmp(argv[i], parts[j].name) == 0) break;
            if (i == argc) continue;
        }
        parts[j].fn();
    }

    tbx_random_shutdown();
    apr_terminate();

    if (chdir("/") != 0) printf("Can't leave %s\n", work);
    rm_tree(work);
    free(work);

    printf("RESULT: %s (%d wrong of %d)\n", (n_wrong == 0) ? "PASS" : "FAIL", n_wrong, n_checks);
    return((n_wrong == 0) ? 0 : 1);
}
