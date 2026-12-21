//** Storing attributes and counting names, against the server's object service code in-process.  Run it through osl.sh,
//** which makes a fresh base directory each time:
//**   osl.sh osattr plain 0 1     the object service itself
//**   osl.sh osattr tc 0 1        through the attribute cache (os_timecache) over it.  The test adds the options for that
//** store   An attribute that doesn't fit on the disk, faked with a file size limit, has to fail and keep the value it
//**         had, alone or with others in the same call, and leave nothing behind.  One set through an attribute link
//**         changes the target and stays a link.  Every negative size removes the attribute.
//** append  os.append.<attribute> adds to the attribute, making it if needed, and a failed one adds nothing.
//** stamp   os.timestamp.<attribute> stores the time and the value given, cut short if it's long, and needs an attribute.
//** names   A remove reports how many names the file had, and fails if it's already gone.
//** inode   A remove given the wrong inode is ESTALE and removes nothing.  lio_remove_gop() then looks again, even if the
//**         attribute cache had the old inode.
//** self    Moving a file onto itself, directly or through a symlinked directory, does nothing and leaves no stash.
//** dirs    A directory removed while things are made, linked and moved in it.  What worked is still there with its
//**         attributes, so is a directory that's kept, and nothing is left where the attributes are set aside.
//** newlink A file's name and attributes never go missing while it gets its first hard link
//** swapdir An empty directory replaced by another while things are made in it.  What worked is still there with its
//**         attributes and nothing's left at the stash.  Then moves that aren't allowed, which have to change nothing
//** race    A file linked and removed at the same time.  Either the link fails or it keeps the attributes, and the remove
//**         can only report it was the last name if the link failed.
//** usage: osattr -c cfg plain|tc SECS THREADS   (SECS and THREADS are ignored)
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <signal.h>
#include <errno.h>
#include <unistd.h>
#include <dirent.h>
#include <sys/stat.h>
#include <sys/resource.h>
#include <gop/gop.h>
#include <gop/opque.h>
#include <lio/lio.h>
#include <lio/os.h>
#include <tbx/type_malloc.h>
#include <tbx/iniparse.h>
void _tm_free(void *ptr);  //** What LStore returns is from its tracked malloc so it's freed with its free
#undef tbx_free
#define tbx_free _tm_free
#include "lio.h"
#include "os.h"
#include "authn.h"

#define OKST(e) ((e) == OP_STATE_SUCCESS)
#define BIG 200000
static lio_creds_t *cr; static int nwrong = 0, nchk = 0, next_inode = 5000;
static char BASE[4096], big[BIG+1];

static void check(const char *what, int ok, const char *fmt, ...)
{
    va_list ap;
    nchk++; if (!ok) nwrong++;
    printf("  %-74s %s  ", what, ok ? "OK   " : "WRONG");
    va_start(ap, fmt); vprintf(fmt, ap); va_end(ap); printf("\n");
}

static int set(const char *p, const char *key, const char *v, int n) { return(OKST(lio_setattr(lio_gc, cr, (char *)p, NULL, (char *)key, (void *)v, n))); }

static void want(const char *p, const char *key, const char *w, const char *what)  //** A NULL w is a missing attribute
{
    char *v = NULL; int vs = -1000000, ok;
    ok = OKST(lio_getattr(lio_gc, cr, (char *)p, NULL, (char *)key, (void **)&v, &vs));
    if (!ok || (vs < 0)) vs = 0;
    check(what, (w) ? (v && (vs == (int)strlen(w)) && (memcmp(v, w, vs) == 0)) : (vs == 0), "size %d: %.20s", vs, (v && vs) ? v : "");
    if (v) tbx_free(v);
}

static void gone(const char *p, const char *key, const char *what)  //** Not there at all, not even with an empty value
{
    char *v = NULL; int vs = -1000, ok;
    ok = OKST(lio_getattr(lio_gc, cr, (char *)p, NULL, (char *)key, (void **)&v, &vs));
    check(what, ok && (vs < 0), "size %d: %.20s", vs, (v && (vs > 0)) ? v : "");
    if (v) tbx_free(v);
}

static int mk(const char *p)
{
    char ino[32];
    int ok = OKST(gop_sync_exec(os_create_object(lio_gc->os, cr, (char *)p, OS_OBJECT_FILE_FLAG, "me")));
    snprintf(ino, sizeof(ino), "%d", next_inode++);
    return(ok && set(p, "system.inode", ino, strlen(ino)));
}

static int hl(const char *a, const char *b) { return(OKST(gop_sync_exec(os_hardlink_object(lio_gc->os, cr, (char *)a, (char *)b, "me")))); }

static void names(const char *p, int n, const char *what)
{
    gop_op_status_t s = gop_sync_exec_status(os_remove_object(lio_gc->os, cr, (char *)p));
    check(what, OKST(s.op_status) && (s.error_code == n), "status=%d names=%d", s.op_status, s.error_code);
}

static void limit(int on)  //** Writes past 100000 bytes fail with it on
{
    static rlim_t full; struct rlimit r;
    getrlimit(RLIMIT_FSIZE, &r); if (on) full = r.rlim_cur;
    r.rlim_cur = (on) ? 100000 : full; setrlimit(RLIMIT_FSIZE, &r);
}

static int files(const char *d)  //** How many files are in a directory on disk
{
    char p[8192]; DIR *dp; int n = 0;
    snprintf(p, sizeof(p), "%s/file%s", BASE, d);
    if ((dp = opendir(p)) == NULL) return(-1);
    while (readdir(dp)) n++;
    closedir(dp); return(n-2);
}

static void store()
{
    char *keys[] = { "user.a", "user.x", "user.b" }; void *vals[] = { "newa", big, "newb" }; int vs[] = { 4, BIG, 4 }, ok, n; char p[8192]; struct stat s;
    char *sp[] = { "/t" }, *k[] = { "user.v" }, *d[] = { "user.l" }; os_fd_t *fd;

    printf("A value that doesn't fit\n");
    check("make the file", mk("/f") && set("/f", "user.x", "original", 8), "%d", 1); want("/f", "user.x", "original", "   its value");
    check("   a shorter one replaces it", set("/f", "user.x", "two", 3), "%d", 1); want("/f", "user.x", "two", "   its value");
    n = files("/_^FA^_/_^FA^_f");
    limit(1); ok = set("/f", "user.x", big, BIG); limit(0);
    check("the set fails", !ok, "%d", ok); want("/f", "user.x", "two", "   the old value is still there");
    limit(1); ok = set("/f", "user.new", big, BIG); limit(0);
    check("a new attribute fails", !ok, "%d", ok); want("/f", "user.new", NULL, "   it isn't there");
    check("nothing's left in the attribute directory", files("/_^FA^_/_^FA^_f") == n, "%d files, was %d", files("/_^FA^_/_^FA^_f"), n);
    limit(1); ok = OKST(gop_sync_exec(os_set_multiple_attrs_immediate(lio_gc->os, cr, "/f", keys, vals, vs, 3))); limit(0);
    check("setting it with 2 that fit fails", !ok, "%d", ok); want("/f", "user.x", "two", "   the old value is still there"); want("/f", "user.b", "newb", "   the one after it was set");
    check("it fits without the limit", set("/f", "user.x", big, BIG), "%d", 1); want("/f", "user.x", big, "   its value");
    check("an empty value", set("/f", "user.x", "", 0), "%d", 1); want("/f", "user.x", NULL, "   its value");

    printf("Negative sizes remove it\n");
    {
        int neg[] = { -1, -2, -3, -14, -1000 }, i; char what[64];
        for (i=0; i<5; i++) {
            snprintf(what, sizeof(what), "   a size of %d", neg[i]);
            check(what, set("/f", "user.r", "x", 1) && set("/f", "user.r", NULL, neg[i]), "%d", 0); gone("/f", "user.r", "      it's gone");
        }
    }

    printf("Through an attribute link\n");
    mk("/t"); set("/t", "user.v", "target", 6);
    gop_sync_exec(os_open_object(lio_gc->os, cr, "/f", OS_MODE_READ_IMMEDIATE, "me", &fd, 5));
    ok = OKST(gop_sync_exec(os_symlink_multiple_attrs(lio_gc->os, cr, sp, k, fd, d, 1)));
    gop_sync_exec(os_close_object(lio_gc->os, fd));
    check("make the link", ok, "%d", ok); check("   set it", set("/f", "user.l", "changed", 7), "%d", 1); want("/t", "user.v", "changed", "   the target has the value");
    snprintf(p, sizeof(p), "%s/file/_^FA^_/_^FA^_f/user.l", BASE); check("   it's still a link", (lstat(p, &s) == 0) && S_ISLNK(s.st_mode), "mode=%o", (int)s.st_mode);
}

static void append()
{
    int ok;
    printf("os.append\n");
    check("set it", mk("/a") && set("/a", "user.x", "first", 5), "%d", 1); want("/a", "user.x", "first", "   its value");
    check("append", set("/a", "os.append.user.x", "-SECOND", 7), "%d", 1); want("/a", "user.x", "first-SECOND", "   both are there");
    check("   nothing", set("/a", "os.append.user.x", "", 0), "%d", 1); want("/a", "user.x", "first-SECOND", "   no change");
    check("   to one that's missing", set("/a", "os.append.user.y", "only", 4), "%d", 1); want("/a", "user.y", "only", "   it's made");
    limit(1); ok = set("/a", "os.append.user.x", big, BIG); limit(0);
    check("   one that doesn't fit fails", !ok, "%d", ok); want("/a", "user.x", "first-SECOND", "   and adds nothing");
}

static void stamp()
{
    char id[6] = { 'm', 'e', 'X', 'X', 'X', 'X' }, *v = NULL, *p; int vs = -1000000, ok;

    printf("os.timestamp\n");
    check("set one, with a value that isn't terminated", mk("/s") && set("/s", "os.timestamp.user.t", id, 2), "%d", 1);
    ok = OKST(lio_getattr(lio_gc, cr, "/s", NULL, "user.t", (void **)&v, &vs)); p = (v) ? strchr(v, '|') : NULL;
    check("   it's the time and the value", ok && p && (strcmp(p, "|me") == 0) && (atol(v) > 1000000000), "%.30s", (v) ? v : ""); if (v) tbx_free(v);
    check("a long value", set("/s", "os.timestamp.user.t", big, 2000), "%d", 1); v = NULL; vs = -1000000;
    ok = OKST(lio_getattr(lio_gc, cr, "/s", NULL, "user.t", (void **)&v, &vs)); p = (v) ? strchr(v, '|') : NULL;
    check("   it's cut short", ok && p && (vs == 511) && (strspn(p+1, "b") == strlen(p+1)) && (p + 1 + strlen(p+1) == v + vs), "size %d", vs); if (v) tbx_free(v);
}

static void counts()
{
    char cmd[9000];
    printf("The names a remove reports\n");
    check("make them", mk("/n1") && hl("/n1", "/n2") && hl("/n2", "/n3") && mk("/n4"), "%d", 1);
    names("/n1", 3, "1st of 3"); names("/n3", 2, "2nd"); want("/n2", "os.link_count", "1", "   the last one's link count");
    names("/n2", 1, "the last"); check("one that's gone fails", !OKST(gop_sync_exec(os_remove_object(lio_gc->os, cr, "/n2"))), "%d", 1); names("/n4", 1, "a file with 1 name");
    snprintf(cmd, sizeof(cmd), "test -z \"$(find '%s/hardlink' -type f)\"", BASE);
    check("the hardlink directory is empty", system(cmd) == 0, "%d", 1);
}

static void inode()
{
    gop_op_status_t s; char p[8192]; FILE *fd;

    printf("Removing a file with a given inode\n");
    check("make it", mk("/i") && set("/i", "system.inode", "777", 3) && hl("/i", "/i2"), "%d", 1);
    s = gop_sync_exec_status(os_remove_object_inode(lio_gc->os, cr, "/i", "778"));
    check("the wrong one is ESTALE", !OKST(s.op_status) && (s.error_code == ESTALE) && (lio_exists(lio_gc, cr, "/i") > 0), "status=%d error=%d", s.op_status, s.error_code);
    s = gop_sync_exec_status(os_create_object(lio_gc->os, cr, "/idir", OS_OBJECT_DIR_FLAG, "me"));
    s = gop_sync_exec_status(os_remove_object_inode(lio_gc->os, cr, "/idir", "777"));
    check("so is a directory", !OKST(s.op_status) && (s.error_code == ESTALE) && (lio_exists(lio_gc, cr, "/idir") > 0), "status=%d error=%d", s.op_status, s.error_code);
    s = gop_sync_exec_status(os_remove_object_inode(lio_gc->os, cr, "/i", "777"));
    check("the right one works", OKST(s.op_status) && (s.error_code == 2) && (lio_exists(lio_gc, cr, "/i") == 0), "status=%d error=%d", s.op_status, s.error_code);
    want("/i2", "system.inode", "777", "   the other name's inode, now cached");
    snprintf(p, sizeof(p), "%s/file/_^FA^_/_^FA^_i2/system.inode", BASE); fd = fopen(p, "w"); if (fd) { fprintf(fd, "779"); fclose(fd); }
    check("lio_remove_gop() after it changed on disk", OKST(gop_sync_exec(lio_remove_gop(lio_gc, cr, "/i2", NULL, 0))) && (lio_exists(lio_gc, cr, "/i2") == 0), "%d", 1);
}

static void self()
{
    char *t[][2] = { {"/m", "/m"}, {"/md/m", "/ml/m"}, {"/ml/m", "/md/m"}, {"/md/ms", "/ml/ms"}, {"/md/h1", "/ml/h1"} }; int i, n, nd; gop_op_status_t s; char cmd[9000];

    printf("Moving onto itself\n");
    gop_sync_exec(os_create_object(lio_gc->os, cr, "/md", OS_OBJECT_DIR_FLAG, "me")); set("/md", "system.inode", "4000", 4);
    check("make them", mk("/m") && mk("/md/m") && mk("/md/h1") && hl("/md/h1", "/md/h2") && OKST(gop_sync_exec(os_symlink_object(lio_gc->os, cr, "/md", "/ml", "me"))) && OKST(gop_sync_exec(os_symlink_object(lio_gc->os, cr, "/md/m", "/md/ms", "me"))), "%d", 1);
    for (i=0; i<5; i++) {
        if (i < 2) set(t[i][0], "user.k", "kept", 4);
        n = files("/"); nd = files("/md"); snprintf(cmd, sizeof(cmd), "   os_replace_object() %s %s", t[i][0], t[i][1]);
        s = gop_sync_exec_status(os_replace_object(lio_gc->os, cr, t[i][0], t[i][1], "/stash"));
        check(cmd, OKST(s.op_status) && (s.error_code == 0) && (n == files("/")) && (nd == files("/md")) && (lio_exists(lio_gc, cr, t[i][0]) > 0), "status=%d stashed=%d", s.op_status, s.error_code);
        snprintf(cmd, sizeof(cmd), "   os_move_object() %s %s", t[i][0], t[i][1]);
        s = gop_sync_exec_status(os_move_object(lio_gc->os, cr, t[i][0], t[i][1]));
        check(cmd, OKST(s.op_status) && (n == files("/")) && (nd == files("/md")) && (lio_exists(lio_gc, cr, t[i][0]) > 0), "status=%d", s.op_status);
    }
    want("/m", "user.k", "kept", "   it has its attributes"); want("/md/m", "user.k", "kept", "   so does the other");
    check("a missing one fails", !OKST(gop_sync_exec(os_move_object(lio_gc->os, cr, "/nope", "/nope"))), "%d", 1);
}

static void race()
{
    int i, n = 400, only = 0, none = 0, both = 0, lost = 0, last = 0, gone = 0; char a[32], b[32]; gop_opque_t *q; gop_op_generic_t *rm, *ln; gop_op_status_t rs, ls;
    char *v; int vs;

    printf("A file linked and removed at once\n");
    for (i=0; i<n; i++) {
        snprintf(a, sizeof(a), "/r%d", i); snprintf(b, sizeof(b), "/h%d", i);
        if (!mk(a) || !set(a, "user.keep", "kept", 4)) { check("make it", 0, "%s", a); continue; }
        rm = os_remove_object(lio_gc->os, cr, a); ln = os_hardlink_object(lio_gc->os, cr, a, b, "me");
        gop_set_auto_destroy(rm, 0); gop_set_auto_destroy(ln, 0);
        q = gop_opque_new(); opque_start_execution(q);
        if (i & 1) { gop_opque_add(q, rm); usleep((i%16)*10); gop_opque_add(q, ln); } else { gop_opque_add(q, ln); usleep((i%16)*10); gop_opque_add(q, rm); }
        opque_waitall(q); rs = gop_get_status(rm); ls = gop_get_status(ln); gop_opque_free(q, OP_DESTROY);
        if (lio_exists(lio_gc, cr, a) > 0) both++;
        if (lio_exists(lio_gc, cr, b) > 0) {
            only++; v = NULL; vs = -100;
            if (!OKST(lio_getattr(lio_gc, cr, b, NULL, "user.keep", (void **)&v, &vs)) || (vs != 4)) lost++;
            if (v) tbx_free(v);
            if (OKST(rs.op_status) && (rs.error_code != 2)) last++;
        } else {
            none++;
            if (OKST(ls.op_status) || (rs.error_code != 1)) gone++;
        }
    }
    printf("  %d files: the link was made for %d\n", n, only);
    check("each file was removed", both == 0, "%d weren't", both);
    check("a link that worked has the attributes", lost == 0, "%d lost them", lost);
    check("   and the remove reported the other name", last == 0, "%d didn't", last);
    check("a link that failed left nothing, and the remove was the last name", gone == 0, "%d wrong", gone);
}

//** 1 if it's there and has the attribute
static int kept(const char *p)
{
    char *v = NULL; int vs = -100, ok;
    ok = (lio_exists(lio_gc, cr, (char *)p) > 0) && OKST(lio_getattr(lio_gc, cr, (char *)p, NULL, "user.keep", (void **)&v, &vs)) && (vs == 4);
    if (v) tbx_free(v);
    return(ok);
}

static int mkd(const char *p)  //** The attribute cache needs the inode
{
    char ino[32];
    snprintf(ino, sizeof(ino), "%d", next_inode++);
    return(OKST(gop_sync_exec(os_create_object(lio_gc->os, cr, (char *)p, OS_OBJECT_DIR_FLAG, "me"))) && set(p, "system.inode", ino, strlen(ino)) && set(p, "user.keep", "kept", 4));
}

static void dirs()
{
    enum { NF = 8, N = 500 }; char *bad[] = { "/dd/.", "/dd/./", "/dd/..", "/" }, d[32], p[NF][64], src[32], other[32], cmd[9000], ino[NF][32], *key[] = { "system.inode", "user.keep" }; void *val[NF][2]; int vs[NF][2];
    int i, j, made = 0, lost = 0, removed = 0, stripped = 0, wrong = 0, msrc = 0, left = -1, dots = 0; gop_op_generic_t *g[NF], *rm; gop_op_status_t s; FILE *fd;

    printf("A directory removed while it's used\n");
    check("make the files", mk("/ds") && set("/ds", "user.keep", "kept", 4), "%d", 1); snprintf(other, sizeof(other), "/ds");
    for (i=0; i<N; i++) {
        snprintf(d, sizeof(d), "/D%d", i); snprintf(src, sizeof(src), "/dm%d", i);
        if (!mkd(d) || !mk(src) || !set(src, "user.keep", "kept", 4)) { check("make it", 0, "%s", d); continue; }
        for (j=0; j<NF; j++) {
            snprintf(p[j], sizeof(p[j]), "%s/f%d", d, j);
            if (j == 1) g[j] = os_move_object(lio_gc->os, cr, src, p[j]);
            else if (j == 3) g[j] = os_hardlink_object(lio_gc->os, cr, other, p[j], "me");
            else {
                vs[j][0] = snprintf(ino[j], sizeof(ino[j]), "%d", next_inode++); val[j][0] = ino[j]; val[j][1] = "kept"; vs[j][1] = 4;
                g[j] = os_create_object_with_attrs(lio_gc->os, cr, p[j], (j == 5) ? OS_OBJECT_DIR_FLAG : OS_OBJECT_FILE_FLAG, "me", key, val[j], vs[j], 2);
            }
        }
        rm = os_remove_object(lio_gc->os, cr, d);
        if (i & 1) { gop_start_execution(rm); usleep((i%64)*8); }
        for (j=0; j<NF; j++) { gop_start_execution(g[(i+j)%NF]); if (!(i & 1) && (j == 0)) { usleep((i%32)*3); gop_start_execution(rm); } }
        for (j=0; j<NF; j++) {
            gop_waitall(g[j]); s = gop_get_status(g[j]); gop_free(g[j], OP_DESTROY); p[j][63] = OKST(s.op_status);
        }
        gop_waitall(rm); s = gop_get_status(rm); gop_free(rm, OP_DESTROY);
        for (j=0; j<NF; j++) {
            if (p[j][63]) { made++; if (!kept(p[j])) lost++; }
            else { if (lio_exists(lio_gc, cr, p[j]) > 0) wrong++; if ((j == 1) && !kept(src)) msrc++; }
        }
        if (OKST(s.op_status)) { removed++; if (lio_exists(lio_gc, cr, d) > 0) wrong++; } else if (!kept(d)) stripped++;
        for (j=0; j<NF; j++) if (lio_exists(lio_gc, cr, p[j]) > 0) gop_sync_exec(os_remove_object(lio_gc->os, cr, p[j]));
        if (lio_exists(lio_gc, cr, src) > 0) gop_sync_exec(os_remove_object(lio_gc->os, cr, src));
        if ((lio_exists(lio_gc, cr, d) > 0) && !OKST(gop_sync_exec(os_remove_object(lio_gc->os, cr, d)))) wrong++;
    }
    printf("  %d of %d directories were removed, and %d things were made in them\n", removed, N, made);
    check("what was made is still there with its attributes", lost == 0, "%d aren't", lost);
    check("a directory that wasn't removed kept its attributes", stripped == 0, "%d lost them", stripped);
    check("a file that couldn't be moved in kept its name and attributes", msrc == 0, "%d didn't", msrc);
    check("what failed isn't there, and they can all be removed after", wrong == 0, "%d wrong", wrong);
    check("the hard linked file has its attributes", kept(other), "%d", 1);
    snprintf(cmd, sizeof(cmd), "find '%s' -name '*rmdir-*' | wc -l", BASE); fd = popen(cmd, "r"); if (fd) { if (fscanf(fd, "%d", &left) != 1) left = -1; pclose(fd); }
    check("nothing was left set aside", left == 0, "%d", left);

    check("make a directory", mkd("/dd"), "%d", 1);
    for (j=0; j<4; j++) { s = gop_sync_exec_status(os_remove_object(lio_gc->os, cr, bad[j])); if (OKST(s.op_status) || (s.error_code != EINVAL)) dots++; }
    check("removing /dd/. /dd/./ /dd/.. and / is EINVAL", dots == 0, "%d aren't", dots); check("   it kept its attributes", kept("/dd"), "%d", 1);
    check("   a file can be made in it", mk("/dd/f"), "%d", 1); s = gop_sync_exec_status(os_remove_object(lio_gc->os, cr, "/dd")); check("   and then it's ENOTEMPTY", !OKST(s.op_status) && (s.error_code == ENOTEMPTY) && kept("/dd"), "error=%d", s.error_code);
    snprintf(cmd, sizeof(cmd), "rm -rf '%s/file/de/_^FA^_'", BASE); check("a directory that has lost its attributes", OKST(gop_sync_exec(os_create_object(lio_gc->os, cr, "/de", OS_OBJECT_DIR_FLAG, "me"))) && (system(cmd) == 0), "%d", 1);
    check("   can be removed", OKST(gop_sync_exec(os_remove_object(lio_gc->os, cr, "/de"))) && (lio_exists(lio_gc, cr, "/de") == 0), "%d", 1);
}

static void newlink()
{
    enum { NL = 10, N = 300 }; char a[32], b[32], *v[NL], *key = "user.keep"; int vs[NL]; gop_op_generic_t *e[NL], *g[NL], *l; gop_op_status_t s;
    int i, k, name = 0, attr = 0, made = 0;

    printf("A file looked up while it gets its first hard link\n");
    for (i=0; i<N; i++) {
        snprintf(a, sizeof(a), "/nl%d", i); snprintf(b, sizeof(b), "/nm%d", i);
        if (!mk(a) || !set(a, "user.keep", "kept", 4)) { check("make it", 0, "%s", a); continue; }
        l = os_hardlink_object(lio_gc->os, cr, a, b, "me");
        for (k=0; k<NL; k++) {
            v[k] = NULL; vs[k] = -100;
            e[k] = os_exists(lio_gc->os, cr, a); g[k] = os_get_multiple_attrs_immediate(lio_gc->os, cr, a, &key, (void **)&v[k], &vs[k], 1);
        }
        for (k=0; k<NL; k++) { gop_start_execution(e[k]); gop_start_execution(g[k]); if (k == (i%NL)) gop_start_execution(l); }
        for (k=0; k<NL; k++) {
            gop_waitall(e[k]); s = gop_get_status(e[k]); if (!OKST(s.op_status) || (s.error_code == 0)) name++; gop_free(e[k], OP_DESTROY);
            gop_waitall(g[k]); s = gop_get_status(g[k]); if (!OKST(s.op_status) || (v[k] == NULL) || (vs[k] != 4)) attr++; gop_free(g[k], OP_DESTROY);
            if (v[k]) tbx_free(v[k]);
        }
        gop_waitall(l); if (OKST(gop_get_status(l).op_status) && kept(a) && kept(b)) made++; gop_free(l, OP_DESTROY);
    }
    check("the name was always there", name == 0, "%d of %d lookups missed it", name, N*NL);
    check("so were the attributes", attr == 0, "%d of %d fetches missed them", attr, N*NL);
    check("the links were made", made == N, "%d of %d", made, N);
}

static void swapdir()
{
    enum { NF = 6, N = 500 }; char d[32], src[32], in[64], st[32], p[NF][64], ino[NF][32], *key[] = { "system.inode", "user.keep" }; void *val[NF][2]; int vs[NF][2], ok[NF];
    struct { char *src, *dest; int err; } t[] = { {"/sf", "/sd", EISDIR}, {"/sd", "/sf", ENOTDIR}, {"/sd", "/sn", ENOTEMPTY}, {"/sf", "/sn", EISDIR}, {"/snone", "/sf", ENOENT}, {"/snone", "/sd", ENOENT}, {"/sn", "/sn/sub", EINVAL} };
    int i, j, made = 0, lost = 0, swapped = 0, bad = 0, why = 0, stash = 0, strip = 0, old = 0, left = -1, n; gop_op_generic_t *g[NF], *mv; gop_op_status_t s; FILE *fd; char cmd[9000], *v;

    printf("An empty directory replaced while things are made in it\n");
    for (i=0; i<N; i++) {
        snprintf(d, sizeof(d), "/sd%d", i); snprintf(src, sizeof(src), "/ss%d", i); snprintf(in, sizeof(in), "%s/in", src); snprintf(st, sizeof(st), "/st%d", i);
        if (!mkd(d) || !mkd(src) || !mk(in) || !set(in, "user.keep", "kept", 4) || !set(d, "user.which", "dest", 4) || !set(src, "user.which", "src", 3)) { check("make it", 0, "%s", d); continue; }
        for (j=0; j<NF; j++) {
            snprintf(p[j], sizeof(p[j]), "%s/f%d", d, j); vs[j][0] = snprintf(ino[j], sizeof(ino[j]), "%d", next_inode++); val[j][0] = ino[j]; val[j][1] = "kept"; vs[j][1] = 4;
            g[j] = os_create_object_with_attrs(lio_gc->os, cr, p[j], (j == 3) ? OS_OBJECT_DIR_FLAG : OS_OBJECT_FILE_FLAG, "me", key, val[j], vs[j], 2);
        }
        mv = os_replace_object(lio_gc->os, cr, src, d, st);
        if (i & 1) { gop_start_execution(mv); usleep((i%64)*8); }
        for (j=0; j<NF; j++) { gop_start_execution(g[j]); if (!(i & 1) && (j == 0)) { usleep((i%32)*3); gop_start_execution(mv); } }
        for (j=0; j<NF; j++) { gop_waitall(g[j]); ok[j] = OKST(gop_get_status(g[j]).op_status); gop_free(g[j], OP_DESTROY); if (ok[j]) { made++; if (!kept(p[j])) lost++; } else if (lio_exists(lio_gc, cr, p[j]) > 0) bad++; }
        gop_waitall(mv); s = gop_get_status(mv); gop_free(mv, OP_DESTROY);
        v = NULL; n = -100; lio_getattr(lio_gc, cr, d, NULL, "user.which", (void **)&v, &n);
        if (OKST(s.op_status)) {
            swapped++; snprintf(in, sizeof(in), "%s/in", d); if (!kept(in) || (lio_exists(lio_gc, cr, src) > 0)) bad++;
            if (!v || strcmp(v, "src")) old++;
        } else {
            if (s.error_code != ENOTEMPTY) why++;
            if (!kept(in) || !kept(src) || !v || strcmp(v, "dest")) strip++;
        }
        if (v) tbx_free(v);
        if (lio_exists(lio_gc, cr, st) > 0) stash++;
    }
    printf("  %d of %d directories were replaced, and %d things were made in them\n", swapped, N, made);
    check("what was made is still there with its attributes", lost == 0, "%d aren't", lost);
    check("a replaced directory has what the new one had", old == 0, "%d don't", old);
    check("one that wasn't replaced is ENOTEMPTY", why == 0, "%d aren't", why);
    check("   and both kept what they had", strip == 0, "%d didn't", strip);
    check("what failed isn't there", bad == 0, "%d wrong", bad);
    check("nothing is at the stash", stash == 0, "%d are", stash);
    snprintf(cmd, sizeof(cmd), "find '%s' -name '*rmdir-*' | wc -l", BASE); fd = popen(cmd, "r"); if (fd) { if (fscanf(fd, "%d", &left) != 1) left = -1; pclose(fd); }
    check("nothing was left set aside", left == 0, "%d", left);

    printf("Moves that aren't allowed\n");
    check("make them", mk("/sf") && set("/sf", "user.keep", "kept", 4) && mkd("/sd") && mkd("/sn") && mk("/sn/in") && set("/sn/in", "user.keep", "kept", 4) && mkd("/sn/sub"), "%d", 1);
    for (i=0; i<(int)(sizeof(t)/sizeof(t[0])); i++) {
        for (j=0; j<2; j++) {
            s = gop_sync_exec_status((j == 0) ? os_replace_object(lio_gc->os, cr, t[i].src, t[i].dest, "/sstash") : os_move_object(lio_gc->os, cr, t[i].src, t[i].dest));
            n = kept("/sf") && kept("/sd") && kept("/sn") && kept("/sn/in") && kept("/sn/sub") && (lio_exists(lio_gc, cr, "/sstash") == 0) && (lio_exists(lio_gc, cr, "/snone") == 0);
            snprintf(cmd, 128, "%s %s to %s", (j == 0) ? "replace" : "move", t[i].src, t[i].dest);
            check(cmd, !OKST(s.op_status) && (s.error_code == t[i].err) && n, "status=%d error=%d want=%d all there=%d", s.op_status, s.error_code, t[i].err, n);
            if (!n) return;  //** The rest would be wrong too
        }
    }
}

int main(int argc, char **argv)
{
    char *tch[] = { "--ini-hint-replace", "lio/os=os_timecache", "--ini-hint-add", "os_timecache/type=os_timecache",
                    "--ini-hint-add", "os_timecache/os_child=osl", "--ini-hint-add", "os_timecache/entry_timeout=60",
                    "--ini-hint-add", "os_timecache/cleanup_interval=120" };
    char **av, *mode, *s;
    int i, ac, tc = 0;

    for (i=1; i<argc; i++) if (strcmp(argv[i], "tc") == 0) tc = 1;
    av = malloc(sizeof(char *) * (argc + 11)); ac = 0; av[ac++] = argv[0];
    if (tc) for (i=0; i<10; i++) av[ac++] = tch[i];
    for (i=1; i<argc; i++) av[ac++] = argv[i];
    av[ac] = NULL;
    lio_init(&ac, &av);
    if ((ac < 2) || ((strcmp(av[1], "plain") != 0) && (strcmp(av[1], "tc") != 0))) { printf("usage: osattr -c cfg plain|tc SECS THREADS\n"); return(1); }
    setvbuf(stdout, NULL, _IOLBF, 0); signal(SIGXFSZ, SIG_IGN); memset(big, 'b', BIG);
    mode = av[1]; cr = lio_gc->creds;
    s = tbx_inip_get_string(lio_gc->ifd, "osl", "base_path", NULL);
    if (!s) { printf("No base_path in the osl section\n"); return(1); }
    snprintf(BASE, sizeof(BASE), "%s", s); tbx_free(s);
    set("/", "system.inode", "4999", 4);

    store(); append(); stamp(); counts(); inode(); self(); race(); dirs(); newlink(); swapdir();

    //** Last since they used to read past the key
    check("os.timestamp without an attribute fails", !set("/a", "os.timestamp", "x", 1) && !set("/a", "os.timestamp.", "x", 1), "%d", 1);
    check("os.append without an attribute fails", !set("/a", "os.append", "x", 1) && !set("/a", "os.append.", "x", 1), "%d", 1);

    printf("RESULT %s: %s (%d wrong of %d)\n", mode, (nwrong ? "FAIL" : "PASS"), nwrong, nchk);
    lio_shutdown();
    return((nwrong) ? 1 : 0);
}
