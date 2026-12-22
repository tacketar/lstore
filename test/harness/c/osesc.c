//** Paths, attribute names and attribute links that lead somewhere they shouldn't, against the server's object service
//** code in-process.  Run it through osl.sh, which makes a fresh base directory each time:
//**   osl.sh osesc plain 0 1     the object service itself
//**   osl.sh osesc tc 0 1        through the attribute cache (os_timecache) over it.  The test adds the options for that
//** The namespace is BASE/file, where BASE is the object service's base_path.  The test makes on disk what the API
//** can't: BASE/outside, a directory outside the namespace with an attribute user.v=outside, and these attribute links.
//**   /               user.v=root
//**   /d1/d2          a directory two levels down, like the harness's areas, with user.v=dir
//**   /d1/d2/esc      a symlink to ../../.., which leads to BASE
//**   /d1/d2/ad/c     a file in a directory, with user.v=child and a link user.l -> secret/target
//**   /d1/d2/al       a file with user.v=own and links i -> ad/c/user.v and b -> ../../../file/d1/d2/ad/c/user.v (out
//**                   and back in) to c's value, o -> ../../../outside/user.v and p -> /../outside/user.v that lead out,
//**                   k -> ad/.. with the key .., s -> /user.v (the root's), n -> user.v (the directory's: no / means
//**                   where the holder is) and c -> al, which names no attribute
//** Paths above the root, or through esc, have to be refused every way they can be looked up, while ones that go out
//** and come back in resolve to where they land.  Attribute names with a /, or that are . or .., have to be refused by
//** every call that takes one, and links that lead out of the namespace can't be followed.  Links have to resolve like
//** on the server, and the attribute cache can't store a value where a wrong resolution would put it.
//** plain also checks links against the path ACLs (osl/pacl.cfg) for acl_reader, osacl's other account: it can only
//** read /osesc_ro and can't use anything in /osesc_none.  Through al's links x (/osesc_ro's exnode), y
//** (/osesc_none/f's exnode) and t (/osesc_none/f's user.v) it has to get a read-only exnode or nothing, and writes
//** have to fail.  The attribute cache doesn't keep values apart by account, so tc leaves those out.
//** attrdir: in plain, acl_reader can't remove, create or move attributes of /osesc_ro, which it can only read, by
//** their paths in its attribute directory, and can't resolve or open a symlink to one.
//** fsck: in plain, acl_reader can have a missing attribute directory reported but can't repair or remove the object,
//** and tester can repair it.
//** warmlist: listings of files only, like the warmer's, which with piter_enable read the attributes without opening
//** the object.  They have to resolve links, refuse ones that lead out and apply the path ACL filter.  osl.sh PITER=1
//** turns piter_enable on.
//** chain: chains of attribute links made with the API.  21 resolve, 22 are refused, and 22 whose last link's raw
//** target is a host path outside the namespace can't read or write it.
//** The bare os.attr_type and os.attr_link are checked last, since without the fix they read past the key.
//** usage: osesc -c cfg plain|tc SECS THREADS   (SECS and THREADS are ignored)
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <unistd.h>
#include <errno.h>
#include <dirent.h>
#include <sys/stat.h>
#include <gop/gop.h>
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
static lio_creds_t *cr, rd; static int nwrong = 0, nchk = 0, next_inode = 5000;
static char BASE[4096];
static int ltypes = OS_OBJECT_ANY_FLAG;  //** The object types listings ask for
static const char *D = "/d1/d2", *AD = "/d1/d2/ad", *C = "/d1/d2/ad/c", *F = "/d1/d2/al", *LNK = "/d1/d2/esc";
static const char *FDIR = "/d1/d2/_^FA^_/_^FA^_al", *CDIR = "/d1/d2/ad/_^FA^_/_^FA^_c";  //** Their attribute directories
//** A key that climbs from al's attribute directory to the outside directory's attribute
static const char *OUTKEY = "../../../../../outside/_^FA^_/user.v";
static const char *EX = "[segment-1]\nread_cap = ibp://depot/r\nwrite_cap = ibp://depot/w\nmanage_cap = ibp://depot/m\n";

static void check(const char *what, int ok, const char *fmt, ...)
{
    va_list ap;
    nchk++; if (!ok) nwrong++;
    printf("  %-74s %s  ", what, ok ? "OK   " : "WRONG");
    va_start(ap, fmt); vprintf(fmt, ap); va_end(ap); printf("\n");
}

static void get(lio_creds_t *c, const char *p, const char *key, char *b, int n)  //** The value, or (none)
{
    char *v = NULL; int vs = -(n-1);
    if (OKST(lio_getattr(lio_gc, c, (char *)p, NULL, (char *)key, (void **)&v, &vs)) && v && (vs > 0)) snprintf(b, n, "%.*s", vs, v); else snprintf(b, n, "(none)");
    if (v) tbx_free(v);
}

static int set(lio_creds_t *c, const char *p, const char *key, const char *v)
{
    return(OKST(lio_setattr(lio_gc, c, (char *)p, NULL, (char *)key, (void *)v, strlen(v))));
}

static void want(lio_creds_t *c, const char *p, const char *key, const char *w, const char *what)  //** w "*" is any value
{
    char b[256];
    get(c, p, key, b, sizeof(b));
    check(what, (w[0] == '*') ? (strcmp(b, "(none)") != 0) : (strcmp(b, w) == 0), "got %s", b);
}

static int count(const char *s, const char *w) { int n = 0; while ((s = strstr(s, w)) != NULL) { n++; s += strlen(w); } return(n); }

static void capsof(const char *v, char *b, int n)  //** An exnode described by its caps
{
    if (strcmp(v, "(none)") == 0) { snprintf(b, n, "(none)"); return; }
    snprintf(b, n, "r=%d w=%d m=%d", count(v, "read_cap"), count(v, "write_cap"), count(v, "manage_cap"));
}

static void wantcaps(lio_creds_t *c, const char *p, const char *key, const char *w, const char *what)
{
    char v[512], b[64];
    get(c, p, key, v, sizeof(v)); capsof(v, b, sizeof(b));
    check(what, strcmp(b, w) == 0, "got %s", b);
}

//** Lists glob as c getting key, and returns the value for the entry that's path, or (none)
static void lget(lio_creds_t *c, const char *glob, const char *path, const char *key, char *b, int n)
{
    lio_os_regex_table_t *rx = lio_os_path_glob2regex((char *)glob);
    char *keys[1], *fname; void *vals[1] = { NULL }; int vs[1] = { -(n-1) }, plen;
    os_object_iter_t *it;
    keys[0] = (char *)key; snprintf(b, n, "(none)");
    it = lio_create_object_iter_alist(lio_gc, c, rx, NULL, ltypes, 0, keys, vals, vs, 1);
    while (it && (lio_next_object(lio_gc, it, &fname, &plen) > 0)) {
        if ((strcmp(fname, path) == 0) && vals[0] && (vs[0] > 0)) snprintf(b, n, "%.*s", vs[0], (char *)vals[0]);
        if (vals[0]) { tbx_free(vals[0]); vals[0] = NULL; }
        vs[0] = -(n-1);
        tbx_free(fname);
    }
    if (it) lio_destroy_object_iter(lio_gc, it); else snprintf(b, n, "(listing failed)");
    lio_os_regex_table_destroy(rx);
}

static os_fd_t *op(lio_creds_t *c, const char *p)  //** NULL if it can't be opened
{
    os_fd_t *fd = NULL;
    if (!OKST(gop_sync_exec(os_open_object(lio_gc->os, c, (char *)p, OS_MODE_READ_IMMEDIATE, "me", &fd, 5)))) return(NULL);
    return(fd);
}

//** The attribute cache needs a system.inode on everything.  The lio layer sets one on a create, the object service doesn't
static void mk(const char *p, int type, const char *v)  //** Made by tester, with user.v=v unless v is NULL
{
    char ino[32];
    if ((strcmp(p, "/") != 0) && !OKST(gop_sync_exec(os_create_object(lio_gc->os, cr, (char *)p, type, "me")))) printf("can't make %s\n", p);
    snprintf(ino, sizeof(ino), "%d", next_inode++);
    if (!set(cr, p, "system.inode", ino)) printf("can't set %s's system.inode\n", p);
    if (v && !set(cr, p, "user.v", v)) printf("can't set %s's user.v\n", p);
}

static void dlink(const char *adir, const char *name, const char *target)  //** An attribute link made on disk
{
    char p[8192];
    snprintf(p, sizeof(p), "%s/file%s/%s", BASE, adir, name);
    if (symlink(target, p) != 0) printf("can't make %s: %s\n", p, strerror(errno));
}

static void dread(const char *rel, char *b, int n)  //** A file under BASE, or (none)
{
    char p[8192]; FILE *fd; size_t k;
    snprintf(p, sizeof(p), "%s/%s", BASE, rel);
    snprintf(b, n, "(none)");
    if ((fd = fopen(p, "r")) == NULL) return;
    k = fread(b, 1, n-1, fd); b[k] = '\0'; fclose(fd);
}

static void dwrite(const char *rel, const char *v)
{
    char p[8192]; FILE *fd;
    snprintf(p, sizeof(p), "%s/%s", BASE, rel);
    if ((fd = fopen(p, "w")) == NULL) { printf("can't write %s\n", p); return; }
    fputs(v, fd); fclose(fd);
}

static void dlist(const char *rel, char *b, int n)  //** What's in a directory under BASE, sorted by readdir
{
    char p[8192]; DIR *d; struct dirent *e; int k = 0;
    snprintf(p, sizeof(p), "%s/%s", BASE, rel);
    b[0] = '\0';
    if ((d = opendir(p)) == NULL) { snprintf(b, n, "(can't open)"); return; }
    while ((e = readdir(d)) != NULL) {
        if ((strcmp(e->d_name, ".") == 0) || (strcmp(e->d_name, "..") == 0)) continue;
        k += snprintf(b + k, (k < n) ? n - k : 0, "%s%s", (k == 0) ? "" : " ", e->d_name);
    }
    closedir(d);
}

//** Every way of looking it up has to fail
static void refused(const char *p)
{
    struct stat s; char rp[OS_PATH_MAX], w[256]; int r;
    r = lio_stat(lio_gc, cr, (char *)p, &s, NULL, 0, 0); snprintf(w, sizeof(w), "   stat %s fails", p); check(w, r != 0, "err=%d", r);
    r = lio_stat(lio_gc, cr, (char *)p, &s, NULL, 1, 0); snprintf(w, sizeof(w), "   lstat %s fails", p); check(w, r != 0, "err=%d", r);
    r = lio_exists(lio_gc, cr, (char *)p); snprintf(w, sizeof(w), "   %s doesn't exist", p); check(w, r == 0, "ftype=%d", r);
    rp[0] = 0; r = lio_realpath(lio_gc, cr, (char *)p, rp); snprintf(w, sizeof(w), "   realpath %s fails", p); check(w, r != 0, "%s", (r == 0) ? rp : "failed");
}

//** It has to work and have the given realpath
static void works(const char *p, const char *rpw)
{
    struct stat s; char rp[OS_PATH_MAX], w[256]; int r;
    r = lio_stat(lio_gc, cr, (char *)p, &s, NULL, 0, 0); snprintf(w, sizeof(w), "   stat %s works", p); check(w, r == 0, "err=%d", r);
    r = lio_exists(lio_gc, cr, (char *)p); snprintf(w, sizeof(w), "   %s exists", p); check(w, r != 0, "ftype=%d", r);
    rp[0] = 0; r = lio_realpath(lio_gc, cr, (char *)p, rp); snprintf(w, sizeof(w), "   realpath %s is %s", p, rpw); check(w, (r == 0) && (strcmp(rp, rpw) == 0), "%s", (r == 0) ? rp : "failed");
}

static void paths()
{
    char p[256];
    printf("Paths above the root\n");
    refused("/.."); refused("/../"); refused("/../hardlink"); refused("/../outside"); refused("/../file/.."); refused("/d1/../..");
    snprintf(p, sizeof(p), "%s/../../..", D); refused(p);
    snprintf(p, sizeof(p), "%s/../../../hardlink", D); refused(p);
    printf("Through %s, which leads out\n", LNK);
    refused(LNK);
    snprintf(p, sizeof(p), "%s/hardlink", LNK); refused(p);
    snprintf(p, sizeof(p), "%s/outside", LNK); refused(p);
    snprintf(p, sizeof(p), "%s/file/..", LNK); refused(p);
    snprintf(p, sizeof(p), "%s/.", LNK); refused(p);
    snprintf(p, sizeof(p), "%s/..", LNK); refused(p);
    printf("Out and back in, so they're in the namespace\n");
    snprintf(p, sizeof(p), "%s/file", LNK); works(p, "/");
    snprintf(p, sizeof(p), "%s/file/d1", LNK); works(p, "/d1");
    works("/../file", "/"); works("/../file/d1", "/d1");
    printf("Inside\n");
    works("/", "/"); works("/d1/..", "/"); works("/d1", "/d1"); works(D, D);
    snprintf(p, sizeof(p), "%s/..", D); works(p, "/d1");
    works("/d1/.", "/d1"); works("/d1/./d2/..", "/d1");
}

static void names()
{
    char b[256], b2[256], g[256], *src[1], *ks[1], *kd[1], *ko[1], *kn[1], *kv[1]; void *vv[1]; int vs[1], ok;
    os_fd_t *fd;

    printf("Attributes and links that stay in, which still work\n");
    want(cr, F, "user.v", "own", "   al's own value");
    want(cr, C, "user.v", "child", "   c's own value");
    want(cr, F, "user.i", "child", "   al's link i to c's value");
    want(cr, F, "user.b", "child", "   al's link b, out and back in to c's value");
    want(cr, C, "os.attr_link.user.l", "secret/target", "   os.attr_link of c's link");
    want(cr, C, "os.attr_type.user.v", "*", "   os.attr_type of c's value");
    snprintf(g, sizeof(g), "%s/*", AD); lget(cr, g, C, "user.v", b, sizeof(b));
    check("   listing ad gets c's value", strcmp(b, "child") == 0, "got %s", b);

    printf("Names that aren't attribute names\n");
    want(cr, AD, "_^FA^_c/user.v", "(none)", "   c's value through ad's attribute directory");
    want(cr, F, OUTKEY, "(none)", "   a key climbing to the outside directory's user.v");
    want(cr, F, "..", "(none)", "   the key ..");
    want(cr, F, ".", "(none)", "   the key .");
    want(cr, AD, "os.attr_link._^FA^_c/user.l", "(none)", "   os.attr_link of c's link through ad");
    want(cr, AD, "os.attr_type._^FA^_c/user.v", "(none)", "   os.attr_type of c's value through ad");
    lget(cr, AD, AD, "_^FA^_c/user.v", b, sizeof(b));
    check("   listing ad itself with c's value through it", strcmp(b, "(none)") == 0, "got %s", b);

    printf("Links that lead out\n");
    want(cr, F, "user.o", "(none)", "   al's relative link o to the outside directory");
    want(cr, F, "user.p", "(none)", "   al's absolute link p with .. to the outside directory");
    want(cr, F, "user.k", "(none)", "   al's link k with the key ..");

    printf("Changes\n");
    ok = set(cr, AD, "_^FA^_c/user.v", "changed"); check("   setting c's value through ad fails", !ok, "set=%d", ok);
    ok = set(cr, F, "user.o", "changed"); check("   setting through al's link o to the outside directory fails", !ok, "set=%d", ok);
    ok = set(cr, F, OUTKEY, "changed"); check("   setting the key climbing to the outside directory fails", !ok, "set=%d", ok);
    ok = set(cr, F, "../user.stray", "changed"); check("   setting a key starting with ../ fails", !ok, "set=%d", ok);
    fd = op(cr, AD);
    if (fd == NULL) {
        check("   opening ad", 0, "failed");
    } else {
        src[0] = (char *)C; ks[0] = "user.v"; kd[0] = "_^FA^_c/user.x";
        ok = OKST(gop_sync_exec(os_symlink_multiple_attrs(lio_gc->os, cr, src, ks, fd, kd, 1)));
        check("   making a link in c's attributes through ad fails", !ok, "made=%d", ok);
        src[0] = (char *)C; ks[0] = ".."; kd[0] = "user.y";
        ok = OKST(gop_sync_exec(os_symlink_multiple_attrs(lio_gc->os, cr, src, ks, fd, kd, 1)));
        check("   making a link to the key .. fails", !ok, "made=%d", ok);
        ko[0] = "_^FA^_c/user.v"; kn[0] = "user.moved";
        ok = OKST(gop_sync_exec(os_move_multiple_attrs(lio_gc->os, cr, fd, ko, kn, 1)));
        check("   moving c's value out through ad fails", !ok, "moved=%d", ok);
        kv[0] = "_^FA^_c/user.v"; vv[0] = NULL; vs[0] = -2;
        ok = OKST(gop_sync_exec(os_set_multiple_attrs(lio_gc->os, cr, fd, kv, vv, vs, 1)));
        check("   removing c's value through ad (v_size -2) fails", !ok, "removed=%d", ok);
        gop_sync_exec(os_close_object(lio_gc->os, fd));
    }
    want(cr, C, "user.v", "child", "      c's value is unchanged");
    want(cr, C, "user.x", "(none)", "      c has no user.x");
    dread("outside/_^FA^_/user.v", b, sizeof(b)); check("      the outside value is unchanged", strcmp(b, "outside") == 0, "%s", b);
    dlist("outside/_^FA^_", b, sizeof(b)); check("      and nothing was added next to it", strcmp(b, "user.v") == 0, "%s", b);
    dlist("", b2, sizeof(b2)); check("      or in the base directory", (count(b2, " ") == 2) && strstr(b2, "file") && strstr(b2, "hardlink") && strstr(b2, "outside"), "%s", b2);
    dread("file/d1/d2/_^FA^_/user.stray", b, sizeof(b)); check("      and there's no user.stray on d2", strcmp(b, "(none)") == 0, "%s", b);
}

//** Caches what a wrong resolution could find, then reads each link twice
static void resolve()
{
    char b[256], w[128]; const char *key[3] = { "user.s", "user.n", "user.c" }, *wv[3] = { "root", "dir", "(none)" }, *what[3];
    int i, k;

    what[0] = "s -> /user.v, the root's"; what[1] = "n -> user.v, the directory's"; what[2] = "c -> al, which names no attribute";
    printf("al's links resolve like on the server, and nothing's stored where a wrong resolution would put it\n");
    get(cr, "/", "user.v", b, sizeof(b)); get(cr, D, "user.v", b, sizeof(b)); get(cr, F, "user.v", b, sizeof(b));
    for (i=0; i<3; i++) {
        for (k=0; k<2; k++) {
            snprintf(w, sizeof(w), "   %s, read %d", what[i], k+1);
            want(cr, F, key[i], wv[i], w);
        }
        if (i == 1) {  //** Before c, which crashed the cache when it was wrong
            want(cr, "/", "user.v", "root", "      the root's own user.v");
            want(cr, D, "user.v", "dir", "      the directory's own user.v");
        }
    }
    want(cr, F, "user.v", "own", "      al's own user.v");
}

static void acl()
{
    char b[256], *sp[3], *sk[3], *dk[3]; int ok;
    os_fd_t *fd;

    mk("/osesc_ro", OS_OBJECT_FILE_FLAG, "ro"); set(cr, "/osesc_ro", "system.exnode", EX);
    mk("/osesc_none", OS_OBJECT_DIR_FLAG, NULL);
    mk("/osesc_none/f", OS_OBJECT_FILE_FLAG, "secret"); set(cr, "/osesc_none/f", "system.exnode", EX);
    fd = op(cr, F); ok = 0;
    if (fd) {
        sp[0] = "/osesc_ro"; sk[0] = "system.exnode"; dk[0] = "user.x";
        sp[1] = "/osesc_none/f"; sk[1] = "system.exnode"; dk[1] = "user.y";
        sp[2] = "/osesc_none/f"; sk[2] = "user.v"; dk[2] = "user.t";
        ok = OKST(gop_sync_exec(os_symlink_multiple_attrs(lio_gc->os, cr, sp, sk, fd, dk, 3)));
        gop_sync_exec(os_close_object(lio_gc->os, fd));
    }
    if (!ok) printf("can't make al's links x, y and t\n");

    printf("acl_reader, which can only read /osesc_ro and can't use anything in /osesc_none\n");
    want(&rd, "/osesc_none/f", "user.v", "(none)", "   it can't read /osesc_none/f's user.v");
    wantcaps(&rd, "/osesc_none/f", "system.exnode", "(none)", "   or its exnode");
    wantcaps(&rd, "/osesc_ro", "system.exnode", "r=1 w=0 m=0", "   it reads /osesc_ro's exnode without the write and manage caps");
    want(&rd, F, "user.v", "own", "   it reads al's own user.v");
    want(&rd, F, "user.t", "(none)", "   through al's link t it can't read /osesc_none/f's user.v");
    wantcaps(&rd, F, "user.y", "(none)", "   through y it can't read /osesc_none/f's exnode");
    wantcaps(&rd, F, "user.x", "r=1 w=0 m=0", "   through x /osesc_ro's exnode is read-only");
    lget(&rd, F, F, "user.x", b, sizeof(b)); capsof(b, b, sizeof(b));
    check("   listing al gets x read-only", strcmp(b, "r=1 w=0 m=0") == 0, "got %s", b);
    lget(&rd, F, F, "user.y", b, sizeof(b)); capsof(b, b, sizeof(b));
    check("   and y not at all", strcmp(b, "(none)") == 0, "got %s", b);
    ok = set(&rd, F, "user.t", "acl_reader's"); check("   setting /osesc_none/f's user.v through t fails", !ok, "set=%d", ok);
    want(cr, "/osesc_none/f", "user.v", "secret", "      and it's unchanged");
    ok = set(&rd, F, "user.x", "acl_reader's"); check("   setting /osesc_ro's exnode through x fails", !ok, "set=%d", ok);
    wantcaps(cr, "/osesc_ro", "system.exnode", "r=1 w=1 m=1", "      and it's unchanged");
    printf("tester, which can use both\n");
    wantcaps(cr, F, "user.x", "r=1 w=1 m=1", "   gets all of /osesc_ro's exnode through x");
    want(cr, F, "user.t", "secret", "   and /osesc_none/f's user.v through t");
}

static void rmlink()
{
    int ok;
    printf("Removing %s\n", LNK);
    ok = OKST(gop_sync_exec(lio_remove_gop(lio_gc, cr, (char *)LNK, NULL, 0)));
    check("   by name fails, since it can't be looked up", !ok, "removed=%d", ok);
    ok = OKST(gop_sync_exec(lio_remove_gop(lio_gc, cr, (char *)LNK, NULL, OS_OBJECT_SYMLINK_FLAG)));
    check("   as a symlink works", ok, "removed=%d", ok);
}

//** A chain of n links made with the API on file p: user.a0 -> user.a1 -> ... -> user.a(n-1) -> tkey on tpath
static void mkchain(const char *p, int n, const char *tpath, const char *tkey)
{
    char key[32], next[32], *sp[1], *ks[1], *kd[1]; os_fd_t *fd = NULL; int i;
    mk(p, OS_OBJECT_FILE_FLAG, NULL);
    if (!OKST(gop_sync_exec(os_open_object(lio_gc->os, cr, (char *)p, OS_MODE_READ_IMMEDIATE, "me", &fd, 5)))) { printf("can't open %s\n", p); return; }
    for (i=0; i<n; i++) {
        snprintf(key, sizeof(key), "user.a%d", i); snprintf(next, sizeof(next), "user.a%d", i+1);
        sp[0] = (char *)((i == n-1) ? tpath : p); ks[0] = (i == n-1) ? (char *)tkey : next; kd[0] = key;
        if (!OKST(gop_sync_exec(os_symlink_multiple_attrs(lio_gc->os, cr, sp, ks, fd, kd, 1)))) printf("can't make %s's %s\n", p, key);
    }
    gop_sync_exec(os_close_object(lio_gc->os, fd));
}

static void chain()
{
    char b[256], host[8192];
    printf("Chains of attribute links.  Past the depth limit what's left is a link that wasn't checked\n");
    mkchain("/d1/d2/ch21", 21, C, "user.v");
    want(cr, "/d1/d2/ch21", "user.a0", "child", "   21 links to c's user.v resolve");
    mkchain("/d1/d2/ch22", 22, C, "user.v");
    want(cr, "/d1/d2/ch22", "user.a0", "(none)", "   22 links are too many");
    snprintf(host, sizeof(host), "%s/outside/_^FA^_", BASE);   //** The last link's raw target is this host path
    mkchain("/d1/d2/chout", 22, host, "user.v");
    want(cr, "/d1/d2/chout", "user.a0", "(none)", "   22 links whose last leads out can't read it");
    check("   or write it", !set(cr, "/d1/d2/chout", "user.a0", "written"), "%d", 0);
    dread("outside/_^FA^_/user.v", b, sizeof(b));
    check("      the outside value is unchanged", strcmp(b, "outside") == 0, "%s", b);
    if (strcmp(b, "outside") != 0) dwrite("outside/_^FA^_/user.v", "outside");
}

//** Listings of files only, with no symlinks, like the warmer's.  With piter_enable they read the attributes without
//** opening the object, and that has to check and resolve them like any other read
static void warmlist(int tc)
{
    char b[256], host[8192], *sp[1], *sk[1], *dk[1]; os_fd_t *fd;

    printf("Listing files only, like the warmer\n");
    ltypes = OS_OBJECT_FILE_FLAG|OS_OBJECT_NO_SYMLINK_FLAG|OS_OBJECT_NO_BROKEN_LINK_FLAG;
    lget(cr, F, F, "user.v", b, sizeof(b)); check("   al's own user.v", strcmp(b, "own") == 0, "got %s", b);
    lget(cr, F, F, "user.i", b, sizeof(b)); check("   i -> ad/c/user.v resolves", strcmp(b, "child") == 0, "got %s", b);
    lget(cr, F, F, "user.o", b, sizeof(b)); check("   o, which leads out, gets nothing", strcmp(b, "(none)") == 0, "got %s", b);
    snprintf(host, sizeof(host), "%s/outside/_^FA^_", BASE); sp[0] = host; sk[0] = "user.v"; dk[0] = "user.h";
    fd = op(cr, F);
    if (!fd || !OKST(gop_sync_exec(os_symlink_multiple_attrs(lio_gc->os, cr, sp, sk, fd, dk, 1)))) printf("can't make al's link h\n");
    if (fd) gop_sync_exec(os_close_object(lio_gc->os, fd));
    lget(cr, F, F, "user.h", b, sizeof(b)); check("   h, whose raw target is the host path of outside's user.v, gets nothing", strcmp(b, "(none)") == 0, "got %s", b);
    lget(cr, "/d1/d2/chout", "/d1/d2/chout", "user.a0", b, sizeof(b)); check("   chout's 22 links get nothing", strcmp(b, "(none)") == 0, "got %s", b);
    if (!tc) {
        lget(&rd, "/osesc_ro", "/osesc_ro", "system.exnode", b, sizeof(b)); capsof(b, b, sizeof(b));
        check("   acl_reader gets /osesc_ro's exnode read-only", strcmp(b, "r=1 w=0 m=0") == 0, "got %s", b);
        lget(&rd, F, F, "user.x", b, sizeof(b)); capsof(b, b, sizeof(b));
        check("   and through x", strcmp(b, "r=1 w=0 m=0") == 0, "got %s", b);
        lget(&rd, F, F, "user.y", b, sizeof(b)); capsof(b, b, sizeof(b));
        check("   and nothing through y", strcmp(b, "(none)") == 0, "got %s", b);
    }
    ltypes = OS_OBJECT_ANY_FLAG;
}

//** fsck on /osesc_ro with its attribute directory moved aside.  acl_reader can only read it, so it can have the
//** problem reported but can't fix it either way.  tester can.  Last, since an unfixed remove deletes /osesc_ro
static void fsck()
{
    char fa[8192], saved[8300], ff[8192]; struct stat st; int r, there;

    snprintf(fa, sizeof(fa), "%s/file/_^FA^_/_^FA^_osesc_ro", BASE); snprintf(saved, sizeof(saved), "%s.saved", fa);
    snprintf(ff, sizeof(ff), "%s/file/osesc_ro", BASE);
    printf("fsck on /osesc_ro with its attribute directory gone\n");
    if (rename(fa, saved) != 0) { printf("can't move %s aside: %s\n", fa, strerror(errno)); return; }
    r = gop_sync_exec_status(os_fsck_object(lio_gc->os, &rd, "/osesc_ro", OS_OBJECT_FILE_FLAG, OS_FSCK_MANUAL)).error_code;
    check("   acl_reader can have it reported", (r == OS_FSCK_MISSING_ATTR) && (stat(fa, &st) != 0), "fsck=%d", r);
    r = gop_sync_exec_status(os_fsck_object(lio_gc->os, &rd, "/osesc_ro", OS_OBJECT_FILE_FLAG, OS_FSCK_REPAIR)).error_code;
    there = (stat(fa, &st) == 0);
    check("   but can't repair it", !there, "fsck=%d attribute directory made=%d", r, there);
    if (there) rmdir(fa);
    r = gop_sync_exec_status(os_fsck_object(lio_gc->os, &rd, "/osesc_ro", OS_OBJECT_FILE_FLAG, OS_FSCK_REMOVE)).error_code;
    there = (lstat(ff, &st) == 0);
    check("   or remove it", there, "fsck=%d still there=%d", r, there);
    if (!there) return;
    r = gop_sync_exec_status(os_fsck_object(lio_gc->os, cr, "/osesc_ro", OS_OBJECT_FILE_FLAG, OS_FSCK_REPAIR)).error_code;
    there = (stat(fa, &st) == 0);
    check("   tester can repair it", (r == OS_FSCK_GOOD) && there, "fsck=%d attribute directory made=%d", r, there);
    if (there) rmdir(fa);
    rename(saved, fa);
}

//** acl_reader can only read /osesc_ro, but the path of its attribute directory, /_^FA^_/_^FA^_osesc_ro, is under the
//** default rule.  Namespace calls can't be used on paths in an attribute directory, directly or through a symlink
static void attrdir()
{
    const char *AD0 = "/_^FA^_/_^FA^_osesc_ro"; char p1[512], b[OS_PATH_MAX]; int ok; os_fd_t *fd;   //** realpath fills OS_PATH_MAX

    printf("acl_reader and the paths in /osesc_ro's attribute directory\n");
    want(cr, "/osesc_ro", "user.v", "ro", "   /osesc_ro's user.v to start");
    snprintf(p1, sizeof(p1), "%s/user.v", AD0);
    ok = OKST(gop_sync_exec(os_remove_object(lio_gc->os, &rd, p1)));
    check("   removing user.v by its path fails", !ok, "removed=%d", ok);
    want(cr, "/osesc_ro", "user.v", "ro", "      it's still there");
    snprintf(p1, sizeof(p1), "%s/user.new", AD0);
    ok = OKST(gop_sync_exec(os_create_object(lio_gc->os, &rd, p1, OS_OBJECT_FILE_FLAG, "me")));
    check("   creating an attribute by its path fails", !ok, "created=%d", ok);
    snprintf(p1, sizeof(p1), "%s/system.exnode", AD0);
    ok = OKST(gop_sync_exec(os_move_object(lio_gc->os, &rd, p1, "/osesc_stolen")));
    check("   moving the exnode out fails", !ok, "moved=%d", ok);
    wantcaps(cr, "/osesc_ro", "system.exnode", "r=1 w=1 m=1", "      it's still there");
    gop_sync_exec(os_symlink_object(lio_gc->os, &rd, p1, "/osesc_peek", "me"));   //** A link can dangle, so it can be made
    ok = OKST(gop_sync_exec(lio_gc->os->realpath(lio_gc->os, &rd, "/osesc_peek", b)));
    check("   a symlink to the exnode can't be resolved", !ok, "realpath=%d %s", ok, ok ? b : "");
    fd = op(&rd, "/osesc_peek");
    check("   or opened", fd == NULL, "opened=%d", fd != NULL);
    if (fd) gop_sync_exec(os_close_object(lio_gc->os, fd));
    ok = OKST(gop_sync_exec(os_remove_object(lio_gc->os, &rd, "/osesc_peek")));
    check("   but it can be removed", ok, "removed=%d", ok);
}

int main(int argc, char **argv)
{
    char *tch[] = { "--ini-hint-replace", "lio/os=os_timecache", "--ini-hint-add", "os_timecache/type=os_timecache",
                    "--ini-hint-add", "os_timecache/os_child=osl", "--ini-hint-add", "os_timecache/entry_timeout=60",
                    "--ini-hint-add", "os_timecache/cleanup_interval=120" };
    char b[256], p[8192], *s, **av, *mode;
    int i, ac, tc = 0;

    for (i=1; i<argc; i++) if (strcmp(argv[i], "tc") == 0) tc = 1;
    av = malloc(sizeof(char *) * (argc + 11)); ac = 0; av[ac++] = argv[0];
    if (tc) for (i=0; i<10; i++) av[ac++] = tch[i];
    for (i=1; i<argc; i++) av[ac++] = argv[i];
    av[ac] = NULL;
    lio_init(&ac, &av);
    if ((ac < 2) || ((strcmp(av[1], "plain") != 0) && (strcmp(av[1], "tc") != 0))) { printf("usage: osesc -c cfg plain|tc SECS THREADS\n"); return(1); }
    setvbuf(stdout, NULL, _IOLBF, 0);
    mode = av[1]; cr = lio_gc->creds;
    rd = *cr;  //** The other account.  It's never destroyed so it can share the strings it doesn't change
    rd.id = "acl_reader"; rd.id_len = strlen(rd.id); rd.account = rd.id; rd.account_len = rd.id_len;
    rd.descriptive_id = "acl_reader:osesc"; rd.descriptive_id_len = strlen(rd.descriptive_id);
    s = tbx_inip_get_string(lio_gc->ifd, "osl", "base_path", NULL);
    if (!s) { printf("No base_path in the osl section\n"); return(1); }
    snprintf(BASE, sizeof(BASE), "%s", s); tbx_free(s);
    printf("%s: base %s, object service %s\n", mode, BASE, lio_gc->os->type);
    if (tc) check("the attribute cache is in use", strcmp(lio_gc->os->type, "os_timecache") == 0, "os=%s", lio_gc->os->type);

    //** What the API can make
    mk("/", 0, "root"); mk("/d1", OS_OBJECT_DIR_FLAG, NULL); mk(D, OS_OBJECT_DIR_FLAG, "dir");
    mk(AD, OS_OBJECT_DIR_FLAG, NULL); mk(C, OS_OBJECT_FILE_FLAG, "child"); mk(F, OS_OBJECT_FILE_FLAG, "own");
    gop_sync_exec(os_symlink_object(lio_gc->os, cr, "../../..", (char *)LNK, "me"));
    snprintf(p, sizeof(p), "%s/file%s", BASE, LNK); i = readlink(p, b, sizeof(b)-1); b[(i > 0) ? i : 0] = '\0';
    if (strcmp(b, "../../..") != 0) printf("can't make %s -> ../../..\n", LNK);
    //** and what it can't
    snprintf(p, sizeof(p), "%s/outside", BASE); mkdir(p, 0755);
    snprintf(p, sizeof(p), "%s/outside/_^FA^_", BASE); mkdir(p, 0755);
    dwrite("outside/_^FA^_/user.v", "outside");
    dlink(CDIR, "user.l", "secret/target");
    dlink(FDIR, "user.i", "ad/c/user.v"); dlink(FDIR, "user.b", "../../../file/d1/d2/ad/c/user.v");
    dlink(FDIR, "user.o", "../../../outside/user.v"); dlink(FDIR, "user.p", "/../outside/user.v"); dlink(FDIR, "user.k", "ad/..");
    dlink(FDIR, "user.s", "/user.v"); dlink(FDIR, "user.n", "user.v"); dlink(FDIR, "user.c", "al");

    if (tc) {  //** A value changed on disk has to keep coming from the cache, or the cache isn't being tested
        get(cr, C, "user.v", b, sizeof(b));
        dwrite("file/d1/d2/ad/_^FA^_/_^FA^_c/user.v", "disk");
        get(cr, C, "user.v", b, sizeof(b));
        check("reads come from the attribute cache", strcmp(b, "child") == 0, "got %s after changing it on disk", b);
        dwrite("file/d1/d2/ad/_^FA^_/_^FA^_c/user.v", "child");
    }

    paths();
    names();
    resolve();
    if (!tc) acl();
    rmlink();
    chain();
    warmlist(tc);
    if (!tc) attrdir();
    if (!tc) fsck();

    printf("The bare prefixes, with no attribute after them\n");
    want(cr, AD, "os.attr_type", "(none)", "   os.attr_type");
    want(cr, AD, "os.attr_link", "(none)", "   os.attr_link");

    printf("RESULT %s: %s (%d wrong of %d)\n", mode, (nwrong ? "FAIL" : "PASS"), nwrong, nchk);
    lio_shutdown();
    return((nwrong) ? 1 : 0);
}
