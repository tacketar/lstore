//** Path ACLs on a local object service for an account that can only read an object, or only see its name.  The
//** objects are each their own path ACL prefix.  The account check says 1, the name's visible, when the access asked
//** for isn't allowed and the path's exactly the prefix.  The attribute check turned that into full access, for writes
//** too, and the open only failed on 0.  So acl_reader could overwrite attributes on /osacl_ro, which it can only
//** read, and open it for writing.  On /osacl_none it could read everything, the exnode and the data in the metadata
//** included, and overwrite it all.  And setting or clearing the exec bit only took read access.  Hardlinking only took
//** read access to the source, so acl_reader could link /osacl_ro to a name where it can write and change it through that.
//** Now seeing the name allows opening it for reading and reading its attributes, but not the exnode or the data.
//** Hardlinking takes write access to the source.  Copying an attribute checked for write access to the source instead
//** of the destination, so acl_reader couldn't copy one from /osacl_ro to its own file.
//** usage: osacl -c cfg visible SECS THREADS   (run through osl.sh, which ignores SECS and THREADS here)
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <unistd.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include <lio/os.h>
#include <tbx/type_malloc.h>
void _tm_free(void *ptr);  //** What LStore returns is from its tracked malloc so it's freed with its free
#undef tbx_free
#define tbx_free _tm_free
#include "lio.h"
#include "os.h"
#include "authn.h"

#define OKST(e) ((e) == OP_STATE_SUCCESS)
static lio_object_service_fn_t *os; static lio_creds_t *cr, rd; static int nwrong = 0, nchk = 0;

static void check(const char *what, int ok, const char *fmt, ...)
{
    va_list ap;
    nchk++; if (!ok) nwrong++;
    printf("  %-74s %s  ", what, ok ? "OK   " : "WRONG");
    va_start(ap, fmt); vprintf(fmt, ap); va_end(ap); printf("\n");
}

static os_fd_t *op(lio_creds_t *c, const char *p, int mode)  //** NULL if it can't be opened
{
    os_fd_t *fd = NULL;
    if (!OKST(gop_sync_exec(os_open_object(os, c, (char *)p, mode, "me", &fd, 5)))) return(NULL);
    return(fd);
}

static int get(lio_creds_t *c, os_fd_t *fd, const char *key, char *b, int n)  //** 1 and the value in b if it's returned
{
    void *val = NULL; int v = -(n-1);
    b[0] = '\0';
    gop_sync_exec(os_get_attr(os, c, fd, (char *)key, &val, &v));
    if ((val == NULL) || (v <= 0)) { if (val) tbx_free(val); return(0); }
    memcpy(b, val, v); b[v] = '\0'; tbx_free(val);
    return(1);
}

static int set(lio_creds_t *c, os_fd_t *fd, const char *key, const char *val)
{
    return(OKST(gop_sync_exec(os_set_attr(os, c, fd, (char *)key, (void *)val, strlen(val)))));
}

static int exists(const char *p) { return((gop_sync_exec_status(os_exists(os, cr, (char *)p)).error_code != 0) ? 1 : 0); }

static int is_exec(const char *p) { return((gop_sync_exec_status(os_exists(os, cr, (char *)p)).error_code & OS_OBJECT_EXEC_FLAG) ? 1 : 0); }

static void mkobj(const char *p)  //** Made by tester with an attribute, an exnode and data in the metadata
{
    os_fd_t *fd;
    if (!OKST(gop_sync_exec(os_create_object(os, cr, (char *)p, OS_OBJECT_FILE_FLAG, "me")))) printf("can't make %s\n", p);
    fd = op(cr, p, OS_MODE_WRITE_IMMEDIATE);
    if (!fd) { printf("can't open %s\n", p); return; }
    set(cr, fd, "user.x", "orig"); set(cr, fd, "system.exnode", "the exnode"); set(cr, fd, "system.exnode.data", "the data");
    gop_sync_exec(os_close_object(os, fd));
}

int main(int argc, char **argv)
{
    const char *obj[2] = { "/osacl_ro", "/osacl_none" }, *what[2] = { "can only read", "can only see" };
    char b[128], b2[128], msg[256], *key[2] = { "user.x", "system.exnode" }, *fname; void *val[2]; int sz[2], i, k, plen, nseen, ok;
    os_fd_t *fd, *fd2; os_object_iter_t *it; lio_os_regex_table_t *rx;

    lio_init(&argc, &argv); os = lio_gc->os; cr = lio_gc->creds;
    rd = *cr;  //** The other account.  It's never destroyed so it can share the strings it doesn't change
    rd.id = "acl_reader"; rd.id_len = strlen(rd.id); rd.account = rd.id; rd.account_len = rd.id_len;
    rd.descriptive_id = "acl_reader:osacl"; rd.descriptive_id_len = strlen(rd.descriptive_id);

    for (i=0; i<2; i++) mkobj(obj[i]);
    gop_sync_exec(os_create_object(os, &rd, "/osacl_open", OS_OBJECT_FILE_FLAG, "me"));

    for (i=0; i<2; i++) {
        printf("acl_reader on %s, which it %s\n", obj[i], what[i]);
        fd = op(&rd, obj[i], OS_MODE_WRITE_IMMEDIATE);
        check("   opening it for writing fails", fd == NULL, "opened=%d", fd ? 1 : 0);
        if (fd) gop_sync_exec(os_close_object(os, fd));
        fd = op(&rd, obj[i], OS_MODE_WRITE_BLOCKING);
        check("   so's opening it with a write lock", fd == NULL, "opened=%d", fd ? 1 : 0);
        if (fd) gop_sync_exec(os_close_object(os, fd));
        fd = op(&rd, obj[i], OS_MODE_READ_IMMEDIATE);
        check("   opening it for reading works", fd != NULL, "opened=%d", fd ? 1 : 0);
        if (!fd) continue;
        ok = get(&rd, fd, "user.x", b, sizeof(b));
        check("   reading user.x works", ok && !strcmp(b, "orig"), "got=%d %s", ok, b);
        ok = get(&rd, fd, "system.exnode", b, sizeof(b));
        check((i == 0) ? "   so does reading the exnode" : "   reading the exnode fails", (i == 0) ? (ok && !strcmp(b, "the exnode")) : !ok, "got=%d %s", ok, b);
        ok = get(&rd, fd, "system.exnode.data", b, sizeof(b));
        check((i == 0) ? "   and the data in the metadata" : "   so does reading the data in the metadata", (i == 0) ? (ok && !strcmp(b, "the data")) : !ok, "got=%d %s", ok, b);
        for (k=0; k<3; k++) {
            ok = set(&rd, fd, (k == 0) ? "user.x" : (k == 1) ? "system.exnode" : "system.exnode.data", "acl_reader's");
            snprintf(msg, sizeof(msg), "   overwriting %s fails", (k == 0) ? "user.x" : (k == 1) ? "the exnode" : "the data in the metadata");
            check(msg, !ok, "set=%d", ok);
        }
        gop_sync_exec(os_close_object(os, fd));
        fd = op(cr, obj[i], OS_MODE_READ_IMMEDIATE);
        get(cr, fd, "user.x", b, sizeof(b)); get(cr, fd, "system.exnode", b2, sizeof(b2));
        check("      and they're unchanged", !strcmp(b, "orig") && !strcmp(b2, "the exnode"), "user.x=%s exnode=%s", b, b2);
        gop_sync_exec(os_close_object(os, fd));
        ok = OKST(gop_sync_exec(os_object_exec_modify(os, &rd, (char *)obj[i], 1)));
        check("   setting the exec bit fails", !ok && !is_exec(obj[i]), "set=%d exec=%d", ok, is_exec(obj[i]));
        gop_sync_exec(os_object_exec_modify(os, cr, (char *)obj[i], 1));
        ok = OKST(gop_sync_exec(os_object_exec_modify(os, &rd, (char *)obj[i], 0)));
        check("   so does clearing it", !ok && is_exec(obj[i]), "cleared=%d exec=%d", ok, is_exec(obj[i]));
        ok = OKST(gop_sync_exec(os_hardlink_object(os, &rd, (char *)obj[i], "/osacl_hl", "me")));
        check("   hardlinking it to /osacl_hl, where acl_reader can write, fails", !ok && !exists("/osacl_hl"), "linked=%d exists=%d", ok, exists("/osacl_hl"));
        fd = op(&rd, "/osacl_hl", OS_MODE_WRITE_IMMEDIATE);  //** If it's there try changing the object through it
        if (fd) { set(&rd, fd, "system.exnode", "acl_reader's"); gop_sync_exec(os_close_object(os, fd)); }
        fd = op(cr, obj[i], OS_MODE_WRITE_IMMEDIATE);
        get(cr, fd, "system.exnode", b, sizeof(b));
        check("      so it can't change the exnode through another name", !strcmp(b, "the exnode"), "exnode=%s", b);
        if (strcmp(b, "the exnode")) set(cr, fd, "system.exnode", "the exnode");  //** Put it back for the checks after this
        gop_sync_exec(os_close_object(os, fd));
        if (exists("/osacl_hl")) gop_sync_exec(os_remove_object(os, cr, "/osacl_hl"));
    }

    printf("acl_reader listing /osacl_* with user.x and the exnode\n");
    rx = lio_os_path_glob2regex("/osacl_*"); nseen = 0;
    val[0] = val[1] = NULL; sz[0] = sz[1] = -100;
    it = os_create_object_iter_alist(os, &rd, rx, NULL, OS_OBJECT_ANY_FLAG, 0, key, val, sz, 2);
    while (it && (os_next_object(os, it, &fname, &plen) > 0)) {
        if (!strcmp(fname, "/osacl_none")) {
            nseen++;
            check("   /osacl_none is listed with user.x and without the exnode", val[0] && (sz[0] == 4) && !strncmp(val[0], "orig", 4) && (val[1] == NULL),
                "user.x=%.*s exnode=%s", (sz[0] > 0) ? sz[0] : 0, val[0] ? (char *)val[0] : "", val[1] ? "returned" : "not returned");
        } else if (!strcmp(fname, "/osacl_ro")) {
            nseen++;
            check("   /osacl_ro is listed with both", val[0] && val[1], "user.x=%s exnode=%s", val[0] ? "returned" : "not returned", val[1] ? "returned" : "not returned");
        }
        tbx_free(fname);
        for (k=0; k<2; k++) { if (val[k]) tbx_free(val[k]); val[k] = NULL; sz[k] = -100; }
    }
    if (it) os_destroy_object_iter(os, it);
    lio_os_regex_table_destroy(rx);
    check("   both are listed", nseen == 2, "listed=%d", nseen);

    printf("Others\n");
    ok = OKST(gop_sync_exec(os_object_exec_modify(os, &rd, "/osacl_open", 1)));
    check("   acl_reader sets the exec bit on its own file", ok && is_exec("/osacl_open"), "set=%d exec=%d", ok, is_exec("/osacl_open"));
    ok = OKST(gop_sync_exec(os_hardlink_object(os, &rd, "/osacl_open", "/osacl_hl", "me")));
    check("   acl_reader hardlinks its own file to /osacl_hl", ok && exists("/osacl_hl"), "linked=%d exists=%d", ok, exists("/osacl_hl"));
    if (exists("/osacl_hl")) gop_sync_exec(os_remove_object(os, &rd, "/osacl_hl"));
    fd2 = op(&rd, "/osacl_open", OS_MODE_WRITE_IMMEDIATE); set(&rd, fd2, "user.x", "acl_reader's");
    for (i=0; i<2; i++) {
        fd = op(&rd, obj[i], OS_MODE_READ_IMMEDIATE);
        ok = OKST(gop_sync_exec(os_copy_attr(os, &rd, fd2, "user.x", fd, "user.x")));
        gop_sync_exec(os_close_object(os, fd));
        fd = op(cr, obj[i], OS_MODE_READ_IMMEDIATE); get(cr, fd, "user.x", b, sizeof(b)); gop_sync_exec(os_close_object(os, fd));
        snprintf(msg, sizeof(msg), "   acl_reader can't copy its file's user.x over %s's", obj[i]);
        check(msg, !ok && !strcmp(b, "orig"), "copied=%d user.x=%s", ok, b);
    }
    fd = op(&rd, obj[0], OS_MODE_READ_IMMEDIATE);
    ok = OKST(gop_sync_exec(os_copy_attr(os, &rd, fd, "user.x", fd2, "user.y"))) && get(&rd, fd2, "user.y", b, sizeof(b));
    check("   but it can copy one it can read to its own file", ok && !strcmp(b, "orig"), "copied=%d user.y=%s", ok, b);
    gop_sync_exec(os_close_object(os, fd)); gop_sync_exec(os_close_object(os, fd2));
    fd = op(cr, "/osacl_none", OS_MODE_WRITE_IMMEDIATE); ok = 0;
    if (fd) { ok = set(cr, fd, "user.x", "tester's") && get(cr, fd, "system.exnode", b, sizeof(b)) && !strcmp(b, "the exnode"); gop_sync_exec(os_close_object(os, fd)); }
    check("   tester opens /osacl_none for writing, sets user.x and reads the exnode", fd && ok, "opened=%d ok=%d", fd ? 1 : 0, ok);

    for (i=0; i<2; i++) gop_sync_exec(os_remove_object(os, cr, (char *)obj[i]));
    gop_sync_exec(os_remove_object(os, cr, "/osacl_open"));
    printf("RESULT visible: %s (%d wrong of %d)\n", (nwrong ? "FAIL" : "PASS"), nwrong, nchk);
    lio_shutdown();
    return((nwrong) ? 1 : 0);
}
