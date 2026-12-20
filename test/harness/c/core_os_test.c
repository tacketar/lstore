//** The object calls in src/lio/lio_core_os.c, and lio_fsck's repairs.  Everything's made in dir, which has to exist.
//**   fsckdel   lio_fsck_gop() removing an object with no owner, no exnode, or an exnode that doesn't parse
//**   fsckfix   Replacing a missing or bad exnode with the parent's leaves an empty file that passes the check
//**   fsckstop  Stopping a scan early.  LeakSanitizer reports anything it doesn't free
//**   badex     An object whose exnode doesn't parse can't be opened, or used as the parent of a new file, but can be
//**             checked and removed
//**   movedir   A directory can only be moved over one that's empty, and FIFOs and sockets count
//**   moveover  Moving over the last name of a hard linked file, with leak checking
//**   symlink   A symlink has the file's error counts
//**   rmfetch   A file isn't removed if its exnode can't be fetched, since that would orphan its data.  One without an
//**             exnode can be removed
//**   hardrace  Removing both names of hard linked files at once, with a listing and one at a time, has one remove of
//**             each see it's the last name, since that's the one that removes the data
//**             It's done as with an older LServer, whose remove doesn't report how many names there were, and then
//**             with the count
//**   linkrm    A file gets or loses another name between the remove's checks and the remove.  The data has to stay for a
//**             new link, and one that's the last name after all is removed as the last.  Same with the exnode and file
//**             type given by a listing
//**   fsempty   lio_fs_dir_is_empty() with each kind of object in the directory, and glob characters in its name
//**   swaprm    The name becomes a different file between getting the exnode and the remove.  What's there now gets
//**             removed and the file that was renamed keeps its data.  Same if it becomes a symlink or directory.
//**             If a symlink or directory becomes a file then the file's data goes too
//**   fsckrace  A file is replaced or written between lio_fsck looking at it and the repair.  A delete leaves the new
//**             file alone and reports the problem, so does storing an owner or exnode, and a size repair ends up with the size the file has now
//**   linkerr   A link that fails says why, also with an LServer that doesn't, and the source is still a normal file
//**   linkdir   Things made or repaired through a symlinked directory use the directory's inode, owner and timestamp and
//**             not the link's.  The inode DB is only checked if the LServer has one
//**   rmdot     Removing dir/. or dir/.. is refused and the directory keeps its attributes
//**   moverace  Something shows up at the destination after a move has looked, or an empty directory being replaced gets a
//**             file.  A replaced file's data is removed, a directory with something in it stays, and nothing is left
//**             under another name.  Also two files moved to the same new name at once
//**   fscklink  lio_fsck on a symlink without its links to the target's exnode, size and data.  A repair links them
//**             again.  It never gives the link an exnode of its own, or changes the target's size
//**   mkpath    lio_mkpath_gop()'s extra attributes go on the object made and not the directories above it
//**   rmerr     A remove that fails says why
//**   moveself  Moving something onto itself, by the same name or through a symlinked directory, does nothing
//**   noretry   A failed os.append isn't tried again, since it could have been done.  Anything else is
//**   moveslash Moving to and from names that end in a slash, which have to be directories
//**   moveglob  Moving over directories with glob characters in the name.  Only what's in that directory counts
//**   movelong  Moving over files with names up to the longest that can be made
//**   linkfail  A symlink whose attributes can't be set isn't left behind
//**   special   The local end of a FIFO is kept if removing the FIFO fails, and removed if it works
//**   fsckfail  A failure fetching the attributes changes nothing, no matter the repair mode, and a repair that can't be
//**             stored is still reported as a problem
//**   badglob   A scan with a glob that isn't valid can't be started
//**   sockstat  A socket's size is 0
//**   linkstat  lio_stat() following a symlink is what it points to, otherwise it's the link, and a broken one is -ENOENT
//**   bothdata  The check and the repair both report a file with data in the exnode and in the metadata
//** usage: core_os_test LIO_COMMON_OPTIONS dir [case]      Default: all the cases
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <errno.h>
#include <unistd.h>
#include <sys/stat.h>
#include <apr_time.h>
#include <tbx/atomic_counter.h>
#include <gop/gop.h>
#include <gop/opque.h>
#include <lio/lio.h>
#include <lio/os.h>
#include <lio/fs.h>
#include <tbx/type_malloc.h>

#define NOPARSE "%include /no_such_file"   //** Exnodes can't have includes

static int nchecks = 0, nwrong = 0;
static char dir[OS_PATH_MAX-256];
#define CHECK(ok, ...) do { nchecks++; if (!(ok)) { nwrong++; printf("    WRONG  "); printf(__VA_ARGS__); printf("\n"); } } while (0)

//** Returns the full path.  The last 8 can be used at the same time
static char *P(const char *name)
{
    static char buf[8][OS_PATH_MAX];
    static int slot = 0;

    slot = (slot + 1) % 8;
    snprintf(buf[slot], OS_PATH_MAX, "%s/%s", dir, name);
    return(buf[slot]);
}

static int make(const char *name, int ftype)
{
    return(gop_sync_exec(lio_create_gop(lio_gc, lio_gc->creds, P(name), ftype, NULL, NULL, NULL, NULL, NULL, 0)) == OP_STATE_SUCCESS);
}

static int rm(const char *name) { return(gop_sync_exec(lio_remove_gop(lio_gc, lio_gc->creds, P(name), NULL, 0)) == OP_STATE_SUCCESS); }
static int there(const char *name) { return(lio_exists(lio_gc, lio_gc->creds, P(name)) > 0); }

//** A NULL val removes the attribute
static void set(const char *name, char *key, char *val)
{
    int err = lio_setattr(lio_gc, lio_gc->creds, P(name), NULL, key, val, (val) ? (int)strlen(val) : -1);
    CHECK(err == OP_STATE_SUCCESS, "can't set %s on %s", key, name);
}

//** Compares the attribute with want, where NULL is missing
static void attr_is(const char *name, char *key, const char *want)
{
    char *val = NULL;
    int n = -lio_gc->max_attr;

    lio_getattr(lio_gc, lio_gc->creds, P(name), NULL, key, (void **)&val, &n);
    CHECK((want && val) ? (strcmp(want, val) == 0) : (want == val), "%s of %s is %s instead of %s", key, name, (val) ? val : "missing", (want) ? want : "missing");
    if (val) tbx_free(val);
}

static int fsck(const char *name, int owner_mode, int exnode_mode)
{
    return(gop_sync_exec_status(lio_fsck_gop(lio_gc, lio_gc->creds, P(name), 0, owner_mode, NULL, exnode_mode)).error_code);
}

//-------------------------------------------------------------------------
static void do_fsckdel()
{
    struct { char *key, *val; int owner_mode, exnode_mode; } t[] = {
        { "system.owner",  NULL,    LIO_FSCK_DELETE, LIO_FSCK_MANUAL },
        { "system.exnode", NULL,    LIO_FSCK_MANUAL, LIO_FSCK_DELETE }, { "system.exnode", NOPARSE, LIO_FSCK_MANUAL, LIO_FSCK_DELETE },
        { "system.exnode", "junk",  LIO_FSCK_MANUAL, LIO_FSCK_DELETE } };
    int i, err;

    for (i=0; i<(int)(sizeof(t)/sizeof(t[0])); i++) {
        CHECK(make("fsckdel", OS_OBJECT_FILE_FLAG), "can't make the file");
        set("fsckdel", t[i].key, t[i].val);
        err = fsck("fsckdel", LIO_FSCK_MANUAL, LIO_FSCK_MANUAL);
        CHECK(err != LIO_FSCK_GOOD, "%s %s isn't a problem", t[i].key, (t[i].val) ? t[i].val : "missing");
        CHECK(there("fsckdel"), "just checking it removed it");
        err = fsck("fsckdel", t[i].owner_mode, t[i].exnode_mode);
        CHECK(err == LIO_FSCK_GOOD, "removing it with %s %s returned %d", t[i].key, (t[i].val) ? t[i].val : "missing", err);
        CHECK(!there("fsckdel"), "it's still there with %s %s", t[i].key, (t[i].val) ? t[i].val : "missing");
    }
}

//-------------------------------------------------------------------------
static void do_fsckfix()
{
    char *bad[] = { NULL, NOPARSE, "junk" };
    int i, err;

    for (i=0; i<3; i++) {
        CHECK(make("fsckfix", OS_OBJECT_FILE_FLAG), "can't make the file");
        set("fsckfix", "system.exnode", bad[i]);
        err = fsck("fsckfix", LIO_FSCK_MANUAL, LIO_FSCK_PARENT|LIO_FSCK_SIZE_REPAIR);
        CHECK(err == LIO_FSCK_GOOD, "repairing a %s exnode returned %d", (bad[i]) ? "bad" : "missing", err);
        attr_is("fsckfix", "system.exnode.size", "0");
        err = fsck("fsckfix", LIO_FSCK_MANUAL, LIO_FSCK_MANUAL);
        CHECK(err == LIO_FSCK_GOOD, "the repaired file's check returned %d", err);
        CHECK(rm("fsckfix"), "can't remove it");
    }

    //** A size that isn't a number is the same as a missing one
    CHECK(make("fsckfix", OS_OBJECT_FILE_FLAG), "can't make the file");
    set("fsckfix", "system.exnode.size", "junk");
    err = fsck("fsckfix", LIO_FSCK_MANUAL, LIO_FSCK_MANUAL);
    CHECK(err == (LIO_FSCK_MISSING_EXNODE_SIZE|LIO_FSCK_SIZE_MISMATCH), "the check with a junk size returned %d", err);
    err = fsck("fsckfix", LIO_FSCK_MANUAL, LIO_FSCK_SIZE_REPAIR);
    CHECK(err == LIO_FSCK_GOOD, "repairing a junk size returned %d", err);
    attr_is("fsckfix", "system.exnode.size", "0");
    CHECK(rm("fsckfix"), "can't remove it");
}

//-------------------------------------------------------------------------
static void do_fsckstop()
{
    lio_fsck_iter_t *it;
    char name[64], *fname = NULL;
    int i, err, ftype;

    for (i=0; i<20; i++) {
        snprintf(name, sizeof(name), "fsckstop%d", i);
        CHECK(make(name, OS_OBJECT_FILE_FLAG), "can't make %s", name);
        set(name, "system.owner", NULL);
    }
    it = lio_create_fsck_iter(lio_gc, lio_gc->creds, P("fsckstop*"), LIO_FSCK_MANUAL, NULL, LIO_FSCK_MANUAL);
    err = lio_next_fsck(lio_gc, it, &fname, &ftype);
    CHECK(err == LIO_FSCK_MISSING_OWNER, "the first one returned %d", err);
    if (fname) tbx_free(fname);
    lio_destroy_fsck_iter(lio_gc, it);
    for (i=0; i<20; i++) {
        snprintf(name, sizeof(name), "fsckstop%d", i);
        CHECK(rm(name), "can't remove %s", name);
    }
}

//-------------------------------------------------------------------------
static void do_badex()
{
    lio_fd_t *fd = NULL;
    int err;

    CHECK(make("badex", OS_OBJECT_FILE_FLAG), "can't make the file");
    set("badex", "system.exnode", NOPARSE);
    err = gop_sync_exec(lio_open_gop(lio_gc, lio_gc->creds, P("badex"), LIO_READ_MODE, NULL, &fd, 60));
    CHECK(err != OP_STATE_SUCCESS, "opened it");
    err = fsck("badex", LIO_FSCK_MANUAL, LIO_FSCK_MANUAL);
    CHECK(err == LIO_FSCK_MISSING_EXNODE, "checking it returned %d", err);
    CHECK(rm("badex"), "can't remove it");
    CHECK(!there("badex"), "it's still there");

    CHECK(make("badexdir", OS_OBJECT_DIR_FLAG), "can't make the directory");
    set("badexdir", "system.exnode", NOPARSE);
    CHECK(!make("badexdir/file", OS_OBJECT_FILE_FLAG), "made a file using it");
    CHECK(!there("badexdir/file"), "the file that failed is there");
    CHECK(rm("badexdir"), "can't remove the directory");
}

//-------------------------------------------------------------------------
static void do_movedir()
{
    struct { const char *what; int ftype; } t[] = { {"nothing", 0}, {"a file", OS_OBJECT_FILE_FLAG}, {"a directory", OS_OBJECT_DIR_FLAG},
        {"a FIFO", OS_OBJECT_FIFO_FLAG}, {"a socket", OS_OBJECT_SOCKET_FLAG} };
    gop_op_status_t status;
    int i, ok;

    for (i=0; i<5; i++) {
        CHECK(make("mvsrc", OS_OBJECT_DIR_FLAG) && make("mvdest", OS_OBJECT_DIR_FLAG), "can't make the directories");
        if (t[i].ftype) CHECK(make("mvdest/obj", t[i].ftype), "can't make %s", t[i].what);
        status = gop_sync_exec_status(lio_move_object_gop(lio_gc, lio_gc->creds, P("mvsrc"), P("mvdest")));
        ok = (status.op_status == OP_STATE_SUCCESS);
        CHECK(ok == (t[i].ftype == 0), "moving over a directory with %s %s, error=%d", t[i].what, (ok) ? "worked" : "failed", status.error_code);
        if (t[i].ftype) {
            CHECK(status.error_code == ENOTEMPTY, "the error with %s is %d", t[i].what, status.error_code);
            CHECK(there("mvdest/obj"), "%s is gone", t[i].what);
            rm("mvdest/obj");
        }
        rm("mvsrc"); rm("mvdest");
    }

    CHECK(make("mvdest", OS_OBJECT_DIR_FLAG), "can't make the directory");
    status = gop_sync_exec_status(lio_move_object_gop(lio_gc, lio_gc->creds, P("nothere"), P("mvdest")));
    CHECK((status.op_status != OP_STATE_SUCCESS) && (status.error_code == ENOENT), "moving a missing one over a directory: status=%d error=%d", status.op_status, status.error_code);
    CHECK(rm("mvdest"), "the directory is gone");
}

//-------------------------------------------------------------------------
static void do_moveover()
{
    CHECK(make("hard1", OS_OBJECT_FILE_FLAG) && make("over", OS_OBJECT_FILE_FLAG), "can't make the files");
    CHECK(gop_sync_exec(lio_link_gop(lio_gc, lio_gc->creds, 0, P("hard1"), P("hard2"), NULL)) == OP_STATE_SUCCESS, "can't link it");
    CHECK(rm("hard1"), "can't remove the 1st name");
    CHECK(gop_sync_exec(lio_move_object_gop(lio_gc, lio_gc->creds, P("over"), P("hard2"))) == OP_STATE_SUCCESS, "can't move over the last name");
    CHECK(there("hard2") && !there("over"), "the move didn't happen");
    CHECK(rm("hard2"), "can't remove it");
}

//-------------------------------------------------------------------------
static void do_symlink()
{
    CHECK(make("errfile", OS_OBJECT_FILE_FLAG), "can't make the file");
    CHECK(gop_sync_exec(lio_link_gop(lio_gc, lio_gc->creds, 1, P("errfile"), P("errlink"), NULL)) == OP_STATE_SUCCESS, "can't link it");
    set("errfile", "system.write_errors", "1");
    set("errfile", "system.soft_errors", "2");
    set("errfile", "system.hard_errors", "3");
    attr_is("errlink", "system.write_errors", "1");
    attr_is("errlink", "system.soft_errors", "2");
    attr_is("errlink", "system.hard_errors", "3");
    CHECK(rm("errlink") && rm("errfile"), "can't remove them");
}

//-------------------------------------------------------------------------
//** Fails fetching system.exnode, like a timeout would
static gop_op_generic_t *(*real_get_attr)(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *fd, char *key, void **val, int *v_size);
static gop_op_generic_t *fail_get_attr(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *fd, char *key, void **val, int *v_size)
{
    if (strcmp(key, "system.exnode") == 0) return(gop_dummy(gop_failure_status));
    return(real_get_attr(os, creds, fd, key, val, v_size));
}

static lio_os_get_multiple_attrs_immediate_fn_t real_get_multi;
static gop_op_generic_t *fail_get_exnode(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, char **key, void **val, int *v_size, int n)
{
    int i;
    for (i=0; i<n; i++) if (strcmp(key[i], "system.exnode") == 0) return(gop_dummy(gop_failure_status));
    return(real_get_multi(os, creds, path, key, val, v_size, n));
}

static void do_rmfetch()
{
    CHECK(make("rmfetch", OS_OBJECT_FILE_FLAG), "can't make the file");
    real_get_attr = lio_gc->os->get_attr;
    lio_gc->os->get_attr = fail_get_attr;
    real_get_multi = lio_gc->os->get_multiple_attrs_immediate;
    lio_gc->os->get_multiple_attrs_immediate = fail_get_exnode;
    CHECK(!rm("rmfetch"), "removed it without the exnode");
    lio_gc->os->get_attr = real_get_attr;
    lio_gc->os->get_multiple_attrs_immediate = real_get_multi;
    CHECK(there("rmfetch"), "it's gone");
    CHECK(rm("rmfetch"), "can't remove it");

    CHECK(make("rmnone", OS_OBJECT_FILE_FLAG), "can't make the file");
    set("rmnone", "system.exnode", NULL);
    CHECK(rm("rmnone") && !there("rmnone"), "can't remove one without an exnode");
}

//-------------------------------------------------------------------------
//** Counts the removes that see the last name.  The wait after getting the count gives other removes time to get it too
static tbx_atomic_int_t nlast;
static gop_op_generic_t *slow_get_multi(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, char **key, void **val, int *v_size, int n)
{
    gop_op_status_t status;

    if (strcmp(key[0], "os.link_count") != 0) return(real_get_multi(os, creds, path, key, val, v_size, n));
    status = gop_sync_exec_status(real_get_multi(os, creds, path, key, val, v_size, n));
    if (val[0] && (atoi(val[0]) == 1)) tbx_atomic_inc(nlast);
    usleep(50000);
    return(gop_dummy(status));
}

//** Counts the removes that are told it's the last name, or acts like an older LServer that doesn't say.  If it's set
//** hook is called right before the remove
static lio_os_remove_object_fn_t real_remove;
#ifndef OLD_LIB
static lio_os_remove_object_inode_fn_t real_remove_inode;
#endif
static tbx_atomic_int_t ntold;
static int old_server = 0;
static void (*hook)();
static gop_op_generic_t *count_remove_inode(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, char *inode)
{
    gop_op_status_t status;
    void (*fn)() = hook;

    hook = NULL;
    if (fn) fn();
#ifndef OLD_LIB
    if (inode) {
        status = gop_sync_exec_status(real_remove_inode(os, creds, path, inode));
    } else
#endif
    status = gop_sync_exec_status(real_remove(os, creds, path));
    if ((status.op_status == OP_STATE_SUCCESS) && (status.error_code == 1)) tbx_atomic_inc(ntold);
    if (old_server) status.error_code = 0;
    return(gop_dummy(status));
}

static gop_op_generic_t *count_remove(lio_object_service_fn_t *os, lio_creds_t *creds, char *path) { return(count_remove_inode(os, creds, path, NULL)); }

static void hook_removes(int on)
{
    if (on) real_remove = lio_gc->os->remove_object;
    lio_gc->os->remove_object = (on) ? count_remove : real_remove;
#ifndef OLD_LIB
    if (on) real_remove_inode = lio_gc->os->remove_object_inode;
    lio_gc->os->remove_object_inode = (on) ? count_remove_inode : real_remove_inode;
#endif
}

static void do_hardrace()
{
    lio_os_regex_table_t *rp;
    gop_opque_t *q;
    char a[64], b[64];
    int i, mode, nl, n = 10;

    real_get_multi = lio_gc->os->get_multiple_attrs_immediate;
    hook_removes(1);
    for (mode=0; mode<4; mode++) {
        old_server = (mode < 2);
#ifndef OLD_LIB
        tbx_atomic_set(lio_gc->remove_counts_names, 0);
#endif
        CHECK(make("race", OS_OBJECT_DIR_FLAG), "can't make the directory");
        for (i=0; i<n; i++) {
            snprintf(a, sizeof(a), "race/f%d_a", i); snprintf(b, sizeof(b), "race/f%d_b", i);
            CHECK(make(a, OS_OBJECT_FILE_FLAG), "can't make %s", a);
            CHECK(gop_sync_exec(lio_link_gop(lio_gc, lio_gc->creds, 0, P(a), P(b), NULL)) == OP_STATE_SUCCESS, "can't link %s", b);
        }
        tbx_atomic_set(nlast, 0); tbx_atomic_set(ntold, 0);
        lio_gc->os->get_multiple_attrs_immediate = slow_get_multi;
        if ((mode & 1) == 0) {
            rp = lio_os_path_glob2regex(P("race/*"));
            CHECK(gop_sync_exec(lio_remove_regex_gop(lio_gc, lio_gc->creds, rp, NULL, OS_OBJECT_ANY_FLAG, 0, 10)) == OP_STATE_SUCCESS, "the remove failed");
            lio_os_regex_table_destroy(rp);
        } else {
            q = gop_opque_new();
            for (i=0; i<n; i++) {
                snprintf(a, sizeof(a), "race/f%d_a", i); snprintf(b, sizeof(b), "race/f%d_b", i);
                gop_opque_add(q, lio_remove_gop(lio_gc, lio_gc->creds, P(a), NULL, 0));
                gop_opque_add(q, lio_remove_gop(lio_gc, lio_gc->creds, P(b), NULL, 0));
            }
            CHECK(opque_waitall(q) == OP_STATE_SUCCESS, "a remove failed");
            gop_opque_free(q, OP_DESTROY);
        }
        lio_gc->os->get_multiple_attrs_immediate = real_get_multi;
        nl = (old_server) ? tbx_atomic_get(nlast) : tbx_atomic_get(ntold);
        CHECK(nl == n, "%s%s: the last name was seen for %d of %d files", (mode & 1) ? "separate" : "listing", (old_server) ? ", older LServer" : "", nl, n);
        CHECK(rm("race"), "can't remove the directory");
    }
    old_server = 0;
    hook_removes(0);
}

//-------------------------------------------------------------------------
#define LSIZE (2*1024*1024+100)   //** Past what's kept in the metadata
static char *lbuf;

static int io(const char *name, int writing)
{
    lio_fd_t *fd = NULL;
    char *b;
    int n, ok;

    if (gop_sync_exec(lio_open_gop(lio_gc, lio_gc->creds, P(name), lio_fopen_flags((writing) ? "w" : "r"), NULL, &fd, 60)) != OP_STATE_SUCCESS) return(0);
    tbx_type_malloc_clear(b, char, LSIZE);
    if (writing) {
        n = lio_write(fd, lbuf, LSIZE, 0, NULL);
        ok = (n == LSIZE);
    } else {
        n = lio_read(fd, b, LSIZE, 0, NULL);
        ok = ((n == LSIZE) && (memcmp(b, lbuf, LSIZE) == 0));
    }
    tbx_free(b);
    if (gop_sync_exec(lio_close_gop(fd)) != OP_STATE_SUCCESS) ok = 0;
    return(ok);
}

static void add_name() { CHECK(gop_sync_exec(lio_link_gop(lio_gc, lio_gc->creds, 0, P("lr1"), P("lr2"), NULL)) == OP_STATE_SUCCESS, "can't add the link"); }
static void drop_name() { CHECK(gop_sync_exec(real_remove(lio_gc->os, lio_gc->creds, P("lr2"))) == OP_STATE_SUCCESS, "can't remove the other name"); }

static void do_linkrm()
{
    lio_os_regex_table_t *rp;
    int i, listing, mode;

    tbx_type_malloc(lbuf, char, LSIZE);
    for (i=0; i<LSIZE; i++) lbuf[i] = i*7 + i/4096;
    hook_removes(1);
    for (listing=0; listing<2; listing++) {
        for (mode=0; mode<3; mode++) {  //** A new 2nd name, a new 3rd one, and losing the 2nd one
            CHECK(io("lr1", 1), "can't write the file");
            if (mode == 1) CHECK(gop_sync_exec(lio_link_gop(lio_gc, lio_gc->creds, 0, P("lr1"), P("lr3"), NULL)) == OP_STATE_SUCCESS, "can't make the 1st link");
            if (mode == 2) add_name();
            tbx_atomic_set(ntold, 0);
            hook = (mode == 2) ? drop_name : add_name;
            if (listing) {
                rp = lio_os_path_glob2regex(P("lr1"));
                CHECK(gop_sync_exec(lio_remove_regex_gop(lio_gc, lio_gc->creds, rp, NULL, OS_OBJECT_ANY_FLAG, 0, 10)) == OP_STATE_SUCCESS, "the remove failed");
                lio_os_regex_table_destroy(rp);
            } else {
                CHECK(rm("lr1"), "the remove failed");
            }
            CHECK((hook == NULL) && !there("lr1"), "listing=%d mode=%d: it's still there", listing, mode);
            if (mode == 2) {
                CHECK(tbx_atomic_get(ntold) == 1, "listing=%d: the last name wasn't removed as the last", listing);
                continue;
            }
            CHECK(tbx_atomic_get(ntold) == 0, "listing=%d mode=%d: it was removed as the last name", listing, mode);
            CHECK(io("lr2", 0), "listing=%d mode=%d: the link's data is gone", listing, mode);
            CHECK(rm("lr2"), "can't remove the link");
            if (mode == 1) CHECK(rm("lr3"), "can't remove the other link");
            CHECK(tbx_atomic_get(ntold) == 1, "listing=%d mode=%d: the last name wasn't removed as the last", listing, mode);
        }
    }
    hook_removes(0);
    tbx_free(lbuf);
}

//-------------------------------------------------------------------------
static int swap_to = 0;  //** 0=another file, 1=symlink, 2=empty directory
static char *swap_ex;    //** The new file's exnode
static void swap_name()
{
    CHECK(gop_sync_exec(lio_move_object_gop(lio_gc, lio_gc->creds, P("sw"), P("swkeep"))) == OP_STATE_SUCCESS, "can't rename it");
    if (swap_to == 2) {
        CHECK(make("sw", OS_OBJECT_DIR_FLAG), "can't make the directory");
    } else if (swap_to == 1) {
        CHECK(gop_sync_exec(lio_link_gop(lio_gc, lio_gc->creds, 1, P("swkeep"), P("sw"), NULL)) == OP_STATE_SUCCESS, "can't make the link");
    } else {
        CHECK(io("sw", 1), "can't write the new file");
    }
}

//** What it was is replaced by a file
static void swap_file()
{
    int vs = -100000;

    CHECK(gop_sync_exec(lio_move_object_gop(lio_gc, lio_gc->creds, P("sw"), P("swkeep"))) == OP_STATE_SUCCESS, "can't rename it");
    CHECK(io("sw", 1), "can't write the new file");
    swap_ex = NULL;
    lio_getattr(lio_gc, lio_gc->creds, P("sw"), NULL, "system.exnode", (void **)&swap_ex, &vs);
    CHECK(swap_ex != NULL, "no exnode");
}

//** Returns 1 if the data of the exnode can be read
static int has_data(char *ex)
{
    char size[64];
    int ok;

    snprintf(size, sizeof(size), "%d", LSIZE);
    CHECK(make("swdata", OS_OBJECT_FILE_FLAG), "can't make the file");
    set("swdata", "system.exnode", ex);
    set("swdata", "system.exnode.size", size);
    ok = io("swdata", 0);
    CHECK(rm("swdata"), "can't remove it");
    return(ok);
}

static void do_swaprm()
{
    lio_os_regex_table_t *rp;
    int i, listing;

    tbx_type_malloc(lbuf, char, LSIZE);
    for (i=0; i<LSIZE; i++) lbuf[i] = i*5 + i/4096;
    hook_removes(1);
    for (swap_to=0; swap_to<3; swap_to++) {
        for (listing=0; listing<2; listing++) {
            CHECK(io("sw", 1), "can't write the file");
            hook = swap_name;
            if (listing) {
                rp = lio_os_path_glob2regex(P("sw"));
                CHECK(gop_sync_exec(lio_remove_regex_gop(lio_gc, lio_gc->creds, rp, NULL, OS_OBJECT_ANY_FLAG, 0, 10)) == OP_STATE_SUCCESS, "the remove failed");
                lio_os_regex_table_destroy(rp);
            } else {
                CHECK(rm("sw"), "the remove failed");
            }
            CHECK((hook == NULL) && !there("sw"), "listing=%d to=%d: the name is still there", listing, swap_to);
            CHECK(io("swkeep", 0), "listing=%d to=%d: the renamed file's data is gone", listing, swap_to);
            CHECK(rm("swkeep"), "can't remove the renamed file");
        }
    }

    //** A directory or symlink becomes a file, which goes along with its data
    CHECK(io("swtarget", 1), "can't write the target");
    for (i=0; i<2; i++) {
        for (listing=0; listing<2; listing++) {
            if (i == 0) {
                CHECK(make("sw", OS_OBJECT_DIR_FLAG), "can't make the directory");
            } else {
                CHECK(gop_sync_exec(lio_link_gop(lio_gc, lio_gc->creds, 1, P("swtarget"), P("sw"), NULL)) == OP_STATE_SUCCESS, "can't make the link");
            }
            swap_ex = NULL;
            hook = swap_file;
            if (listing) {
                rp = lio_os_path_glob2regex(P("sw"));
                CHECK(gop_sync_exec(lio_remove_regex_gop(lio_gc, lio_gc->creds, rp, NULL, OS_OBJECT_ANY_FLAG, 0, 10)) == OP_STATE_SUCCESS, "the remove failed");
                lio_os_regex_table_destroy(rp);
            } else {
                CHECK(rm("sw"), "the remove failed");
            }
            CHECK((hook == NULL) && !there("sw") && there("swkeep"), "listing=%d link=%d: wrong one removed", listing, i);
            CHECK(io("swtarget", 0), "listing=%d link=%d: the target's data is gone", listing, i);
            if (swap_ex) {
                CHECK(!has_data(swap_ex), "listing=%d link=%d: the new file's data was left behind", listing, i);
                tbx_free(swap_ex);
            }
            CHECK(rm("swkeep"), "can't remove the old one");
        }
    }
    CHECK(rm("swtarget"), "can't remove the target");
    hook_removes(0);
    tbx_free(lbuf);
}

//-------------------------------------------------------------------------
//** Replaces fr, or writes to it.  It's done after the check's fetch, or right before the remove
static int fr_write = 0, fr_new = 0;
static void change_fr()
{
    if (fr_write) {
        CHECK(io("fr", 1), "can't write the file");
    } else {
        CHECK(gop_sync_exec(lio_move_object_gop(lio_gc, lio_gc->creds, P("fr"), P("frold"))) == OP_STATE_SUCCESS, "can't rename it");
        if (fr_new == 0) {
            CHECK(io("fr", 1), "can't write the new file");
        } else {
            CHECK(make("fr", (fr_new == 1) ? OS_OBJECT_FILE_FLAG : OS_OBJECT_DIR_FLAG), "can't make the new one");
        }
    }
}

static int nfetch;
static gop_op_generic_t *change_get_multi(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, char **key, void **val, int *v_size, int n)
{
    gop_op_status_t status = gop_sync_exec_status(real_get_multi(os, creds, path, key, val, v_size, n));

    if ((strcmp(key[0], "system.owner") == 0) && (nfetch++ == 0)) change_fr();
    return(gop_dummy(status));
}

static void do_fsckrace()
{
    char *key[] = { "system.owner", "system.exnode", "system.exnode" };
    char *bad[] = { NULL, NULL, NOPARSE };
    char want[64];
    char *owner;
    int i, k, late, err, vs;

    tbx_type_malloc(lbuf, char, LSIZE);
    for (i=0; i<LSIZE; i++) lbuf[i] = i*11 + i/4096;
    hook_removes(1);
    real_get_multi = lio_gc->os->get_multiple_attrs_immediate;

    fr_write = 0;
    for (k=0; k<3; k++) {
        for (fr_new=0; fr_new<3; fr_new+=2) {
            for (late=0; late<2; late++) {
                CHECK(make("fr", OS_OBJECT_FILE_FLAG), "can't make the file");
                set("fr", key[k], bad[k]);
                nfetch = 0;
                if (late) hook = change_fr; else lio_gc->os->get_multiple_attrs_immediate = change_get_multi;
                err = fsck("fr", (k == 0) ? LIO_FSCK_DELETE : LIO_FSCK_MANUAL, (k == 0) ? LIO_FSCK_MANUAL : LIO_FSCK_DELETE);
                lio_gc->os->get_multiple_attrs_immediate = real_get_multi;
                CHECK((late) ? (hook == NULL) : (nfetch > 0), "it wasn't changed");
                hook = NULL;
                CHECK(err == ((k == 0) ? LIO_FSCK_MISSING_OWNER : LIO_FSCK_MISSING_EXNODE), "delete k=%d new=%d late=%d: returned %d", k, fr_new, late, err);
                CHECK(there("fr") && there("frold"), "delete k=%d new=%d late=%d: the new one was removed", k, fr_new, late);
                if ((fr_new == 0) && there("fr")) CHECK(io("fr", 0), "delete k=%d late=%d: the new file's data is gone", k, late);
                if (there("fr")) CHECK(rm("fr"), "can't remove the new one");
                if (there("frold")) CHECK(rm("frold"), "can't remove the old one");
            }
        }
    }

    //** The same with the repairs that store something
    for (k=0; k<3; k++) {
        fr_new = 0;
        CHECK(make("fr", OS_OBJECT_FILE_FLAG), "can't make the file");
        set("fr", key[k], bad[k]);
        nfetch = 0;
        lio_gc->os->get_multiple_attrs_immediate = change_get_multi;
        err = gop_sync_exec_status(lio_fsck_gop(lio_gc, lio_gc->creds, P("fr"), 0, (k == 0) ? LIO_FSCK_USER : LIO_FSCK_MANUAL, "somebody",
            (k == 0) ? LIO_FSCK_MANUAL : LIO_FSCK_PARENT)).error_code;
        lio_gc->os->get_multiple_attrs_immediate = real_get_multi;
        CHECK((err == ((k == 0) ? LIO_FSCK_MISSING_OWNER : LIO_FSCK_MISSING_EXNODE)) && (nfetch > 0), "store k=%d: returned %d", k, err);
        owner = NULL; vs = -1000;
        lio_getattr(lio_gc, lio_gc->creds, P("fr"), NULL, "system.owner", (void **)&owner, &vs);
        CHECK((owner) && (strcmp(owner, "somebody") != 0), "store k=%d: the new file's owner is %s", k, (owner) ? owner : "missing");
        if (owner) tbx_free(owner);
        CHECK(io("fr", 0), "store k=%d: the new file's data is gone", k);
        CHECK(rm("fr") && rm("frold"), "can't remove them");
    }

    snprintf(want, sizeof(want), "%d", LSIZE);
    for (i=0; i<3; i++) {  //** Written, replaced by one with data, and one with data replaced by an empty one
        fr_write = (i == 0); fr_new = (i == 2);
        if (i == 2) { CHECK(io("fr", 1), "can't write the file"); } else { CHECK(make("fr", OS_OBJECT_FILE_FLAG), "can't make the file"); }
        set("fr", "system.exnode.size", "77");
        nfetch = 0;
        lio_gc->os->get_multiple_attrs_immediate = change_get_multi;
        err = fsck("fr", LIO_FSCK_MANUAL, LIO_FSCK_SIZE_REPAIR);
        lio_gc->os->get_multiple_attrs_immediate = real_get_multi;
        CHECK((err == LIO_FSCK_GOOD) && (nfetch > 0), "size i=%d: returned %d", i, err);
        attr_is("fr", "system.exnode.size", (i == 2) ? "0" : want);
        if (i != 2) CHECK(io("fr", 0), "size i=%d: the data is gone", i);
        CHECK(rm("fr"), "can't remove it");
        if (i) CHECK(rm("frold"), "can't remove the old one");
    }
    hook_removes(0);
    tbx_free(lbuf);
}

//-------------------------------------------------------------------------
static gop_op_generic_t *(*real_set_attr)(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *fd, char *key, void *val, int v_size);
static lio_os_set_multiple_attrs_immediate_fn_t real_set_multi;
static int nset;
static gop_op_generic_t *lost_set_attr(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *fd, char *key, void *val, int v_size)  //** It's done but the answer's lost
{
    nset++;
    gop_sync_exec(real_set_attr(os, creds, fd, key, val, v_size));
    return(gop_dummy(gop_failure_status));
}
static gop_op_generic_t *lost_set_multi(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, char **key, void **val, int *v_size, int n)
{
    nset++;
    gop_sync_exec(real_set_multi(os, creds, path, key, val, v_size, n));
    return(gop_dummy(gop_failure_status));
}

static void do_noretry()
{
    char *keys[] = { "user.b", "os.append.user.a" };
    void *vals[] = { "x", "+3" };
    int vs[] = { 1, 2 };

    CHECK(make("nr", OS_OBJECT_FILE_FLAG), "can't make the file");
    set("nr", "user.a", "1");
    real_set_attr = lio_gc->os->set_attr;
    real_set_multi = lio_gc->os->set_multiple_attrs_immediate;
    lio_gc->os->set_attr = lost_set_attr;
    lio_gc->os->set_multiple_attrs_immediate = lost_set_multi;
    nset = 0; lio_setattr(lio_gc, lio_gc->creds, P("nr"), NULL, "os.append.user.a", "+2", 2);
    CHECK(nset == 1, "the append was sent %d times", nset);
    nset = 0; lio_multiple_setattr_op(lio_gc, lio_gc->creds, P("nr"), NULL, keys, vals, vs, 2);
    CHECK(nset == 1, "2 with an append were sent %d times", nset);
    nset = 0; lio_setattr(lio_gc, lio_gc->creds, P("nr"), NULL, "user.c", "y", 1);
    CHECK(nset == 2, "a normal one was sent %d times", nset);
    lio_gc->os->set_attr = real_set_attr;
    lio_gc->os->set_multiple_attrs_immediate = real_set_multi;
    attr_is("nr", "user.a", "1+2+3");
    CHECK(rm("nr"), "can't remove it");
}

//-------------------------------------------------------------------------
static void do_fsempty()
{
    int types[] = { OS_OBJECT_FILE_FLAG, OS_OBJECT_DIR_FLAG, OS_OBJECT_FIFO_FLAG, OS_OBJECT_SOCKET_FLAG };
    char *name[] = { "fe", "fe[12]", "fe*", "fe?" };
    char in[64];
    lio_fs_t *fs = lio_fs_create(lio_gc->ifd, "lfs", lio_gc, getuid(), getgid());
    int i, n;

    CHECK(fs != NULL, "can't make the FS");
    if (fs == NULL) return;

    //** These match the globs above, so they'd be counted if the names were used as one
    CHECK(make("fe1", OS_OBJECT_DIR_FLAG) && make("fe1/in", OS_OBJECT_FILE_FLAG), "can't make the other directory");
    for (i=0; i<4; i++) {
        CHECK(make(name[i], OS_OBJECT_DIR_FLAG), "can't make %s", name[i]);
        n = lio_fs_dir_is_empty(fs, NULL, P(name[i])); CHECK(n == 1, "%s is empty: %d", name[i], n);
        snprintf(in, sizeof(in), "%s/in", name[i]);
        CHECK(make(in, types[i]), "can't make %s", in);
        n = lio_fs_dir_is_empty(fs, NULL, P(name[i])); CHECK(n == 0, "%s holds type %d: %d", name[i], types[i], n);
        CHECK(rm(in), "can't remove %s", in);
        CHECK(gop_sync_exec(lio_link_gop(lio_gc, lio_gc->creds, 1, "nowhere", P(in), NULL)) == OP_STATE_SUCCESS, "can't make the link %s", in);
        n = lio_fs_dir_is_empty(fs, NULL, P(name[i])); CHECK(n == 0, "%s holds a broken link: %d", name[i], n);
        CHECK(rm(in) && rm(name[i]), "can't remove %s", name[i]);
    }
    CHECK(rm("fe1/in") && rm("fe1"), "can't remove the other directory");
    lio_fs_destroy(fs);
}

//-------------------------------------------------------------------------
static int mv(const char *a, const char *b)  //** Returns the error or 0
{
    gop_op_status_t s = gop_sync_exec_status(lio_move_object_gop(lio_gc, lio_gc->creds, P(a), P(b)));
    return((s.op_status == OP_STATE_SUCCESS) ? 0 : ((s.error_code) ? s.error_code : -1));
}

static void do_moveself()
{
    char *t[][2] = { {"ms/f", "ms/f"}, {"ms/f", "msl/f"}, {"msl/f", "ms/f"}, {"ms/f", "ms/./f"}, {"ms/d", "ms/d"}, {"ms/d", "msl/d/"},
                     {"ms/e", "msl/e"}, {"ms/l", "msl/l"}, {"ms", "ms"}, {"msl", "msl"} };
    int i, err;

    tbx_type_malloc(lbuf, char, LSIZE);
    for (i=0; i<LSIZE; i++) lbuf[i] = i*3 + i/4096;
    CHECK(make("ms", OS_OBJECT_DIR_FLAG) && make("ms/d", OS_OBJECT_DIR_FLAG) && make("ms/d/in", OS_OBJECT_FILE_FLAG) && make("ms/e", OS_OBJECT_DIR_FLAG), "can't make the directories");
    CHECK(gop_sync_exec(lio_link_gop(lio_gc, lio_gc->creds, 1, P("ms"), P("msl"), NULL)) == OP_STATE_SUCCESS, "can't link the directory");
    CHECK(gop_sync_exec(lio_link_gop(lio_gc, lio_gc->creds, 1, P("ms/f"), P("ms/l"), NULL)) == OP_STATE_SUCCESS, "can't link the file");
    CHECK(io("ms/f", 1), "can't write the file");
    for (i=0; i<(int)(sizeof(t)/sizeof(t[0])); i++) {
        err = mv(t[i][0], t[i][1]);
        CHECK(err == 0, "%s to %s: error=%d", t[i][0], t[i][1], err);
        CHECK(there("ms/f") && there("ms/d/in") && there("ms/e") && there("ms/l") && there("msl"), "%s to %s: something's gone", t[i][0], t[i][1]);
    }
    CHECK(io("ms/f", 0), "the file's data is gone");
    err = mv("ms/none", "msl/none"); CHECK(err != 0, "a missing one worked");

    //** Same file name in another directory isn't the same
    CHECK(make("ms/e/f", OS_OBJECT_FILE_FLAG), "can't make the other file");
    err = mv("ms/f", "msl/e/f"); CHECK((err == 0) && !there("ms/f") && io("ms/e/f", 0), "over another file: error=%d", err);
    CHECK(rm("msl") && rm("ms/l") && rm("ms/e/f") && rm("ms/e") && rm("ms/d/in") && rm("ms/d") && rm("ms"), "can't remove them");
    tbx_free(lbuf);
}

static void do_moveslash()
{
    char *t[][2] = { {"sl1", "sl2/"}, {"sl1/", "sl2"}, {"sl1//", "sl2//"} };
    int i, exists, err;

    for (i=0; i<3; i++) {
        for (exists=0; exists<2; exists++) {
            CHECK(make("sl1", OS_OBJECT_DIR_FLAG) && make("sl1/in", OS_OBJECT_FILE_FLAG), "can't make the directory");
            if (exists) CHECK(make("sl2", OS_OBJECT_DIR_FLAG), "can't make the destination");
            err = mv(t[i][0], t[i][1]);
            CHECK((err == 0) && there("sl2/in") && !there("sl1"), "%s to %s exists=%d: error=%d", t[i][0], t[i][1], exists, err);
            rm("sl1/in"); rm("sl1"); rm("sl2/in"); rm("sl2");
        }
    }

    //** A name with a slash can't be a file or a symlink, even one to a directory
    CHECK(make("slf", OS_OBJECT_FILE_FLAG) && make("slf2", OS_OBJECT_FILE_FLAG) && make("sld", OS_OBJECT_DIR_FLAG), "can't make them");
    CHECK(gop_sync_exec(lio_link_gop(lio_gc, lio_gc->creds, 1, P("sld"), P("sll"), NULL)) == OP_STATE_SUCCESS, "can't make the link");
    err = mv("slf", "slnew/"); CHECK((err == ENOTDIR) && there("slf") && !there("slnew"), "a file to a new name/: error=%d", err);
    err = mv("slf", "slf2/"); CHECK((err == ENOTDIR) && there("slf"), "a file to a file/: error=%d", err);
    err = mv("slf/", "slnew"); CHECK((err == ENOTDIR) && there("slf"), "a file/: error=%d", err);
    err = mv("sll/", "slnew"); CHECK((err == ENOTDIR) && there("sll"), "a link/ to a directory: error=%d", err);
    err = mv("sld", "sll/"); CHECK((err == ENOTDIR) && there("sld") && there("sll"), "a directory to a link/: error=%d", err);
    CHECK(rm("sll") && rm("slf") && rm("slf2") && rm("sld"), "can't remove them");
}

//-------------------------------------------------------------------------
static void do_moveglob()
{
    char *name[] = { "g[1]", "g*q", "g?z", "g\\w", "g.+(x", "plain" };
    char *other[] = { "g1", "gxq", "gxz", "gw", "gx+(x", "plainx" };   //** What the name matches as a glob or regex
    char obj[128];
    int i, n = sizeof(name)/sizeof(name[0]);
    gop_op_status_t status;

    for (i=0; i<n; i++) {
        CHECK(make("gsrc", OS_OBJECT_DIR_FLAG) && make(name[i], OS_OBJECT_DIR_FLAG) && make(other[i], OS_OBJECT_DIR_FLAG), "can't make %s", name[i]);
        snprintf(obj, sizeof(obj), "%s/obj", name[i]);
        CHECK(make(obj, OS_OBJECT_FILE_FLAG), "can't make %s", obj);
        status = gop_sync_exec_status(lio_move_object_gop(lio_gc, lio_gc->creds, P("gsrc"), P(name[i])));
        CHECK((status.op_status != OP_STATE_SUCCESS) && (status.error_code == ENOTEMPTY), "moving over a full %s: status=%d error=%d", name[i], status.op_status, status.error_code);
        CHECK(there(obj), "%s is gone", obj);
        rm(obj);

        snprintf(obj, sizeof(obj), "%s/obj", other[i]);
        CHECK(make(obj, OS_OBJECT_FILE_FLAG), "can't make %s", obj);
        status = gop_sync_exec_status(lio_move_object_gop(lio_gc, lio_gc->creds, P("gsrc"), P(name[i])));
        CHECK(status.op_status == OP_STATE_SUCCESS, "moving over an empty %s next to a full %s failed, error=%d", name[i], other[i], status.error_code);
        rm(obj); rm(other[i]); rm(name[i]); rm("gsrc");
    }
}

//-------------------------------------------------------------------------
static void do_movelong()
{
    char name[256], *inode, *got;
    int n, vs;

    for (n=234; n<=249; n+=(n < 237) ? 1 : 6) {
        memset(name, 'n', n); name[n] = '\0';
        CHECK(make(name, OS_OBJECT_FILE_FLAG) && make("lsrc", OS_OBJECT_FILE_FLAG), "can't make the files, n=%d", n);
        inode = got = NULL;
        vs = -1000; lio_getattr(lio_gc, lio_gc->creds, P("lsrc"), NULL, "system.inode", (void **)&inode, &vs);
        CHECK(gop_sync_exec(lio_move_object_gop(lio_gc, lio_gc->creds, P("lsrc"), P(name))) == OP_STATE_SUCCESS, "can't move over a %d character name", n);
        vs = -1000; lio_getattr(lio_gc, lio_gc->creds, P(name), NULL, "system.inode", (void **)&got, &vs);
        CHECK(inode && got && (strcmp(inode, got) == 0), "it wasn't replaced, n=%d", n);
        if (inode) tbx_free(inode);
        if (got) tbx_free(got);
        CHECK(rm(name), "can't remove it, n=%d", n);
        if (there("lsrc")) rm("lsrc");
    }
}

//-------------------------------------------------------------------------
static gop_op_generic_t *fail_symlink_attrs(lio_object_service_fn_t *os, lio_creds_t *creds, char **src_path, char **key_src, os_fd_t *fd_dest, char **key_dest, int n)
{
    return(gop_dummy(gop_failure_status));
}

static void do_linkfail()
{
    lio_os_symlink_multiple_attrs_fn_t real = lio_gc->os->symlink_multiple_attrs;

    CHECK(make("lfile", OS_OBJECT_FILE_FLAG), "can't make the file");
    lio_gc->os->symlink_multiple_attrs = fail_symlink_attrs;
    CHECK(gop_sync_exec(lio_link_gop(lio_gc, lio_gc->creds, 1, P("lfile"), P("llink"), NULL)) != OP_STATE_SUCCESS, "the link worked");
    lio_gc->os->symlink_multiple_attrs = real;
    CHECK(!there("llink"), "the link is there");
    CHECK(there("lfile"), "the file is gone");
    CHECK(rm("lfile"), "can't remove the file");
}

//-------------------------------------------------------------------------
//** Drops the error like an older LServer
static lio_os_hardlink_object_fn_t real_hardlink;
static gop_op_generic_t *noerr_hardlink(lio_object_service_fn_t *os, lio_creds_t *creds, char *src, char *dest, char *id)
{
    gop_op_status_t status = gop_sync_exec_status(real_hardlink(os, creds, src, dest, id));
    status.error_code = 0;
    return(gop_dummy(status));
}
static lio_os_symlink_object_fn_t real_symlink;
static gop_op_generic_t *noerr_symlink(lio_object_service_fn_t *os, lio_creds_t *creds, char *src, char *dest, char *id)
{
    gop_op_status_t status = gop_sync_exec_status(real_symlink(os, creds, src, dest, id));
    status.error_code = 0;
    return(gop_dummy(status));
}

static void do_linkerr()
{
    struct { int sym; const char *src, *dest; int err; } t[] = { {1, "le", "le2", EEXIST}, {0, "le", "le2", EEXIST}, {0, "le", "le", EEXIST}, {0, "lenone", "lenew", ENOENT},
        {1, "le", "leno/a", ENOENT}, {0, "le", "leno/a", ENOENT}, {0, "ledir", "lenew", EPERM} };
    gop_op_status_t s;
    int i, old;

    CHECK(make("le", OS_OBJECT_FILE_FLAG) && make("le2", OS_OBJECT_FILE_FLAG) && make("ledir", OS_OBJECT_DIR_FLAG), "can't make them");
    real_hardlink = lio_gc->os->hardlink_object;
    real_symlink = lio_gc->os->symlink_object;
    for (old=0; old<2; old++) {
        if (old) { lio_gc->os->hardlink_object = noerr_hardlink; lio_gc->os->symlink_object = noerr_symlink; }
        for (i=0; i<(int)(sizeof(t)/sizeof(t[0])); i++) {
            s = gop_sync_exec_status(lio_link_gop(lio_gc, lio_gc->creds, t[i].sym, P(t[i].src), P(t[i].dest), NULL));
            CHECK((s.op_status != OP_STATE_SUCCESS) && (s.error_code == t[i].err), "old=%d sym=%d %s to %s: status=%d error=%d", old, t[i].sym, t[i].src, t[i].dest, s.op_status, s.error_code);
        }
    }
    lio_gc->os->hardlink_object = real_hardlink;
    lio_gc->os->symlink_object = real_symlink;
    CHECK((lio_exists(lio_gc, lio_gc->creds, P("le")) & OS_OBJECT_HARDLINK_FLAG) == 0, "the source is a hard link now");
    CHECK(there("le") && there("le2") && there("ledir") && !there("lenew"), "something's missing or was made");
    CHECK(rm("le") && rm("le2") && rm("ledir"), "can't remove them");
}

//-------------------------------------------------------------------------
static gop_op_generic_t *fail_remove(lio_object_service_fn_t *os, lio_creds_t *creds, char *path) { return(gop_dummy(gop_failure_status)); }
static gop_op_generic_t *fail_remove_inode(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, char *inode) { return(gop_dummy(gop_failure_status)); }

static void do_special()
{
    char local[OS_PATH_MAX], *inode = NULL;
    int vs = -1000;
    FILE *fd;

    CHECK(make("fifo", OS_OBJECT_FIFO_FLAG), "can't make the FIFO");
    lio_getattr(lio_gc, lio_gc->creds, P("fifo"), NULL, "system.inode", (void **)&inode, &vs);
    CHECK(inode != NULL, "no inode");
    if (inode == NULL) return;
    snprintf(local, sizeof(local), "%s%s", lio_gc->special_file_prefix, inode);
    tbx_free(inode);
    fd = fopen(local, "w");
    CHECK(fd != NULL, "can't make %s", local);
    if (fd) fclose(fd);

    hook_removes(1);
    lio_gc->os->remove_object = fail_remove;
#ifndef OLD_LIB
    lio_gc->os->remove_object_inode = fail_remove_inode;
#endif
    CHECK(!rm("fifo"), "the remove worked");
    hook_removes(0);
    CHECK(access(local, F_OK) == 0, "the failed remove removed the local end");
    CHECK(rm("fifo"), "can't remove it");
    CHECK(access(local, F_OK) != 0, "the local end is still there");
    unlink(local);
}

//-------------------------------------------------------------------------
static void do_bothdata()
{
    lio_fd_t *fd = NULL;
    int err;

    CHECK(make("both", OS_OBJECT_FILE_FLAG), "can't make the file");
    CHECK(gop_sync_exec(lio_open_gop(lio_gc, lio_gc->creds, P("both"), LIO_WRITE_MODE, NULL, &fd, 60)) == OP_STATE_SUCCESS, "can't open it");
    if (fd == NULL) return;
    CHECK(gop_sync_exec(lio_truncate_gop(fd, 2*1024*1024)) == OP_STATE_SUCCESS, "can't grow it");
    CHECK(gop_sync_exec(lio_close_gop(fd)) == OP_STATE_SUCCESS, "can't close it");
    err = fsck("both", LIO_FSCK_MANUAL, LIO_FSCK_MANUAL);
    CHECK(err == LIO_FSCK_GOOD, "the check before returned %d", err);
    set("both", "system.exnode.data", "abc");
    err = fsck("both", LIO_FSCK_MANUAL, LIO_FSCK_MANUAL);
    CHECK(err == LIO_FSCK_SIZE_MISMATCH, "the check returned %d", err);
    err = fsck("both", LIO_FSCK_MANUAL, LIO_FSCK_SIZE_REPAIR);
    CHECK(err == LIO_FSCK_SIZE_MISMATCH, "the repair returned %d", err);
    CHECK(rm("both"), "can't remove it");
}

//-------------------------------------------------------------------------
static gop_op_generic_t *fail_get_multi(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, char **key, void **val, int *v_size, int n)
{
    return(gop_dummy(gop_failure_status));
}

static gop_op_generic_t *fail_set_attr(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *fd, char *key, void *val, int v_size)
{
    return(gop_dummy(gop_failure_status));
}

static char *fetch(const char *name, char *key)
{
    char *val = NULL;
    int vs = -lio_gc->max_attr;

    lio_getattr(lio_gc, lio_gc->creds, P(name), NULL, key, (void **)&val, &vs);
    return(val);
}

static void do_fsckfail()
{
    char *key[] = { "system.owner", "system.inode", "system.exnode", "system.exnode.size" };
    int problem[] = { LIO_FSCK_MISSING_OWNER, LIO_FSCK_MISSING_INODE, LIO_FSCK_MISSING_EXNODE, LIO_FSCK_MISSING_EXNODE_SIZE };
    int mode[][2] = { {LIO_FSCK_MANUAL, LIO_FSCK_MANUAL}, {LIO_FSCK_PARENT, LIO_FSCK_MANUAL}, {LIO_FSCK_MANUAL, LIO_FSCK_PARENT|LIO_FSCK_SIZE_REPAIR},
        {LIO_FSCK_MANUAL, LIO_FSCK_DELETE}, {LIO_FSCK_DELETE, LIO_FSCK_MANUAL} };
    char *before[4], *after;
    int i, j, err;
    lio_os_get_multiple_attrs_immediate_fn_t get_multi = lio_gc->os->get_multiple_attrs_immediate;
    lio_os_set_attr_fn_t set_attr = lio_gc->os->set_attr;

    CHECK(make("healthy", OS_OBJECT_FILE_FLAG), "can't make the file");
    for (j=0; j<4; j++) before[j] = fetch("healthy", key[j]);
    for (i=0; i<5; i++) {
        lio_gc->os->get_multiple_attrs_immediate = fail_get_multi;
        err = fsck("healthy", mode[i][0], mode[i][1]);
        lio_gc->os->get_multiple_attrs_immediate = get_multi;
        CHECK(err == LIO_FSCK_ERROR, "owner=%d exnode=%d with a failed fetch returned %d", mode[i][0], mode[i][1], err);
        CHECK(there("healthy"), "owner=%d exnode=%d with a failed fetch removed it", mode[i][0], mode[i][1]);
        for (j=0; j<4; j++) {
            after = fetch("healthy", key[j]);
            CHECK(before[j] && after && (strcmp(before[j], after) == 0), "owner=%d exnode=%d with a failed fetch changed %s", mode[i][0], mode[i][1], key[j]);
            if (after) tbx_free(after);
        }
    }
    for (j=0; j<4; j++) if (before[j]) tbx_free(before[j]);
    if (there("healthy")) CHECK(rm("healthy"), "can't remove it");

    //** The LServer doesn't allow removing the inode so that's skipped
    for (j=0; j<4; j++) {
        if (j == 1) continue;
        CHECK(make("nostore", OS_OBJECT_FILE_FLAG), "can't make the file");
        set("nostore", key[j], NULL);
        lio_gc->os->set_attr = fail_set_attr;
        err = fsck("nostore", LIO_FSCK_PARENT, LIO_FSCK_PARENT|LIO_FSCK_SIZE_REPAIR);
        lio_gc->os->set_attr = set_attr;
        CHECK(err == problem[j], "a repair of %s that can't be stored returned %d instead of %d", key[j], err, problem[j]);
        err = fsck("nostore", LIO_FSCK_PARENT, LIO_FSCK_PARENT|LIO_FSCK_SIZE_REPAIR);
        CHECK(err == LIO_FSCK_GOOD, "repairing %s returned %d", key[j], err);
        err = fsck("nostore", LIO_FSCK_MANUAL, LIO_FSCK_MANUAL);
        CHECK(err == LIO_FSCK_GOOD, "the check after repairing %s returned %d", key[j], err);
        CHECK(rm("nostore"), "can't remove it");
    }
}

//-------------------------------------------------------------------------
static void do_badglob()
{
    lio_fsck_iter_t *it = lio_create_fsck_iter(lio_gc, lio_gc->creds, P("x["), LIO_FSCK_MANUAL, NULL, LIO_FSCK_MANUAL);

    CHECK(it == NULL, "made the iterator");
    if (it) lio_destroy_fsck_iter(lio_gc, it);
}

//-------------------------------------------------------------------------
static void do_sockstat()
{
    struct stat st;

    CHECK(make("sock", OS_OBJECT_SOCKET_FLAG), "can't make the socket");
    CHECK(lio_stat(lio_gc, lio_gc->creds, P("sock"), &st, NULL, 1, 0) == 0, "can't stat it");
    CHECK(S_ISSOCK(st.st_mode) && (st.st_size == 0), "mode=%o size=%ld", (int)st.st_mode, (long)st.st_size);
    CHECK(rm("sock"), "can't remove it");
}

//-------------------------------------------------------------------------
static void do_linkstat()
{
    char *name[] = { "lsfile", "lsdir", "lsnone" };
    struct stat t, s;
    char *lnk;
    int i, err;

    CHECK(make("lsfile", OS_OBJECT_FILE_FLAG) && make("lsdir", OS_OBJECT_DIR_FLAG), "can't make them");
    for (i=0; i<3; i++) {
        CHECK(gop_sync_exec(lio_link_gop(lio_gc, lio_gc->creds, 1, P(name[i]), P("lslink"), NULL)) == OP_STATE_SUCCESS, "can't link %s", name[i]);
        lnk = NULL;
        CHECK((lio_stat(lio_gc, lio_gc->creds, P("lslink"), &s, &lnk, 1, 0) == 0) && S_ISLNK(s.st_mode), "the link to %s: mode=%o", name[i], (int)s.st_mode);
        CHECK(lnk && (s.st_size == (off_t)strlen(lnk)), "the link's target or size, %s", name[i]);
        if (lnk) tbx_free(lnk);
        lnk = NULL;
        err = lio_stat(lio_gc, lio_gc->creds, P("lslink"), &s, &lnk, 0, 0);
        if (i == 2) {
            CHECK((err == -ENOENT) && (lnk == NULL), "following a broken link returned %d", err);
        } else {
            CHECK((err == 0) && (lnk != NULL), "following the link to %s returned %d", name[i], err);
            CHECK(lio_stat(lio_gc, lio_gc->creds, P(name[i]), &t, NULL, 1, 0) == 0, "can't stat %s", name[i]);
            CHECK((s.st_mode == t.st_mode) && (s.st_ino == t.st_ino) && (s.st_size == t.st_size) && (s.st_nlink == t.st_nlink) && (s.st_mtime == t.st_mtime), "following the link to %s differs: mode=%o", name[i], (int)s.st_mode);
        }
        if (lnk) tbx_free(lnk);
        CHECK(rm("lslink"), "can't remove the link");
    }
    CHECK(rm("lsfile") && rm("lsdir"), "can't remove them");
}

//-------------------------------------------------------------------------
//-------------------------------------------------------------------------
static void do_rmdot()
{
    const char *p[] = { "rd/.", "rd/./", "rd/..", "rd/../." };
    char *owner, *ex;
    int i, vs;
    gop_op_status_t s;

    CHECK(make("rd", OS_OBJECT_DIR_FLAG), "can't make the directory");
    for (i=0; i<4; i++) {
        s = gop_sync_exec_status(lio_remove_gop(lio_gc, lio_gc->creds, P(p[i]), NULL, 0));
        CHECK((s.op_status != OP_STATE_SUCCESS) && (s.error_code == EINVAL), "%s: status=%d error=%d", p[i], s.op_status, s.error_code);
    }
    owner = ex = NULL;
    vs = -1000; lio_getattr(lio_gc, lio_gc->creds, P("rd"), NULL, "system.owner", (void **)&owner, &vs);
    vs = -100000; lio_getattr(lio_gc, lio_gc->creds, P("rd"), NULL, "system.exnode", (void **)&ex, &vs);
    CHECK(owner && ex, "it lost its attributes");
    if (owner) tbx_free(owner);
    if (ex) tbx_free(ex);
    CHECK(make("rd/f", OS_OBJECT_FILE_FLAG) && rm("rd/f") && rm("rd"), "can't use or remove it");
}

//-------------------------------------------------------------------------
static char *attr(const char *name, char *key)  //** The caller frees it
{
    char *v = NULL;
    int vs = -10000;

    lio_getattr(lio_gc, lio_gc->creds, P(name), NULL, key, (void **)&v, &vs);
    return(v);
}

//** The LServer's inode DB has to have the path for the inode the object has
static void in_db(const char *name)
{
    char key[128], want[OS_PATH_MAX], *ino, *v, *c;

    if (!lio_gc->tracks_inodes) return;
    ino = attr(name, "system.inode");
    CHECK(ino != NULL, "%s has no inode", name);
    if (ino == NULL) return;
    snprintf(key, sizeof(key), "os.inode.lookup.%s", ino);
    tbx_free(ino);
    v = attr(".", key);
    snprintf(want, sizeof(want), "PATH: %s", P(name));
    c = (v) ? strstr(v, want) : NULL;
    CHECK((c) && (isspace(c[strlen(want)]) || (c[strlen(want)] == '\0')), "the inode DB has %s for %s", (v) ? v : "nothing", name);
    if (v) tbx_free(v);
}

static void do_linkdir()
{
    char *before[2], *after[2];
    const char *d[] = { "ld", "ldl" };
    int i, old_update, err;

    CHECK(make("ld", OS_OBJECT_DIR_FLAG), "can't make the directory");
    CHECK(gop_sync_exec(lio_link_gop(lio_gc, lio_gc->creds, 1, P("ld"), P("ldl"), NULL)) == OP_STATE_SUCCESS, "can't link it");
    CHECK(make("ldl/f", OS_OBJECT_FILE_FLAG) && make("ldl/d", OS_OBJECT_DIR_FLAG) && make("ldl/d/f", OS_OBJECT_FILE_FLAG) && make("ld/g", OS_OBJECT_FILE_FLAG), "can't make them");
    in_db("ld/f"); in_db("ld/d"); in_db("ld/d/f"); in_db("ld/g");

    //** The directory's time changes and the link's doesn't
    old_update = lio_gc->update_parent;
    for (i=0; i<2; i++) before[i] = attr(d[i], "system.modify_data");
    sleep(2);
    lio_gc->update_parent = 1;
    CHECK(make("ldl/h", OS_OBJECT_FILE_FLAG), "can't make the file");
    lio_gc->update_parent = old_update;
    for (i=0; i<2; i++) after[i] = attr(d[i], "system.modify_data");
    CHECK(before[0] && after[0] && (strcmp(before[0], after[0]) != 0), "the directory's time didn't change");
    CHECK(before[1] && after[1] && (strcmp(before[1], after[1]) == 0), "the link's time changed");
    for (i=0; i<2; i++) { if (before[i]) tbx_free(before[i]); if (after[i]) tbx_free(after[i]); }

    set("ld", "system.owner", "dirowner");
    set("ldl", "system.owner", "linkowner");
    set("ld/f", "system.owner", NULL);
    err = fsck("ldl/f", LIO_FSCK_PARENT, LIO_FSCK_MANUAL);
    CHECK(err == LIO_FSCK_GOOD, "the owner repair returned %d", err);
    attr_is("ld/f", "system.owner", "dirowner");

    CHECK(rm("ldl"), "can't remove the link");
    in_db("ld/f"); in_db("ld/d/f");
    CHECK(rm("ld/d/f") && rm("ld/d") && rm("ld/f") && rm("ld/g") && rm("ld/h") && rm("ld"), "can't remove them");
}

//-------------------------------------------------------------------------
//** mr_mode is what's done right before the move gets to the LServer: 0=a file shows up at the dest, 1=a directory with
//** a file in it does, 2=a file's made in the directory that's there
static lio_os_move_object_fn_t real_move;
static lio_os_replace_object_fn_t real_replace, real_stash;
static int mr_mode, mr_fire = 0;
static void mr_change()
{
    int vs = -100000;

    if (!mr_fire) return;
    mr_fire = 0;
    if (mr_mode == 0) {
        CHECK(io("mrd", 1), "can't write the file");
        swap_ex = NULL; lio_getattr(lio_gc, lio_gc->creds, P("mrd"), NULL, "system.exnode", (void **)&swap_ex, &vs);
        CHECK(swap_ex != NULL, "no exnode");
    } else {
        if (mr_mode == 1) CHECK(make("mrd", OS_OBJECT_DIR_FLAG), "can't make the directory");
        CHECK(make("mrd/in", OS_OBJECT_FILE_FLAG), "can't make the file in it");
    }
}
static gop_op_generic_t *mr_move(lio_object_service_fn_t *os, lio_creds_t *c, char *a, char *b) { mr_change(); return(real_move(os, c, a, b)); }
static gop_op_generic_t *mr_replace(lio_object_service_fn_t *os, lio_creds_t *c, char *a, char *b, char *t) { mr_change(); return(real_replace(os, c, a, b, t)); }
static gop_op_generic_t *mr_stash(lio_object_service_fn_t *os, lio_creds_t *c, char *a, char *b, char *t) { mr_change(); return(real_stash(os, c, a, b, t)); }

static tbx_atomic_int_t mr_nrm;
static gop_op_generic_t *mr_remove(lio_object_service_fn_t *os, lio_creds_t *c, char *path, char *inode) { tbx_atomic_inc(mr_nrm); return(real_remove_inode(os, c, path, inode)); }

static int n_left()  //** How many stashes there are
{
    lio_os_regex_table_t *rp = lio_os_path_glob2regex(P("mr*mv*"));
    os_object_iter_t *it = lio_create_object_iter(lio_gc, lio_gc->creds, rp, NULL, OS_OBJECT_ANY_FLAG, NULL, 0, NULL, 0);
    char *f;
    int pl, n = 0;

    while (lio_next_object(lio_gc, it, &f, &pl) > 0) { n++; printf("    left: %s\n", f); tbx_free(f); }
    lio_destroy_object_iter(lio_gc, it);
    lio_os_regex_table_destroy(rp);
    return(n);
}

static void do_moverace()
{
    gop_op_generic_t *a, *b;
    char n1[32], n2[32], n3[32];
    int i, err, both = 0, wrong = 0;

    tbx_type_malloc(lbuf, char, LSIZE);
    for (i=0; i<LSIZE; i++) lbuf[i] = i*11 + i/4096;
    real_move = lio_gc->os->move_object; real_replace = lio_gc->os->replace_object; real_stash = lio_gc->os->move_object_stash;
    lio_gc->os->move_object = mr_move; lio_gc->os->replace_object = mr_replace; lio_gc->os->move_object_stash = mr_stash;

    //** The 1st time nothing's been replaced yet so it's done with the normal move message, and then with the replace one
    for (i=0; i<2; i++) {
        CHECK(io("mrs", 1), "can't write the source");
        mr_mode = 0; mr_fire = 1; err = mv("mrs", "mrd");
        CHECK((err == 0) && !mr_fire && !there("mrs") && io("mrd", 0), "i=%d a file shows up: error=%d", i, err);
        if (swap_ex) { CHECK(!has_data(swap_ex), "i=%d the replaced file's data was left behind", i); tbx_free(swap_ex); swap_ex = NULL; }
        CHECK(make("mrs", OS_OBJECT_FILE_FLAG), "can't make it");
        err = mv("mrs", "mrd"); CHECK((err == 0) && rm("mrd"), "replacing a file: error=%d", err);
    }
    for (i=0; i<2; i++) {
        CHECK(make("mrs", (i) ? OS_OBJECT_DIR_FLAG : OS_OBJECT_FILE_FLAG), "can't make the source");
        mr_mode = 1; mr_fire = 1; err = mv("mrs", "mrd");
        CHECK((err == ((i) ? ENOTEMPTY : EISDIR)) && there("mrs") && there("mrd/in"), "dir=%d over a directory that shows up: error=%d", i, err);
        CHECK(rm("mrs") && rm("mrd/in") && rm("mrd"), "can't remove them");
    }
    CHECK(make("mrs", OS_OBJECT_DIR_FLAG) && make("mrd", OS_OBJECT_DIR_FLAG), "can't make the directories");
    mr_mode = 2; mr_fire = 1; err = mv("mrs", "mrd");
    CHECK((err == ENOTEMPTY) && there("mrs") && there("mrd/in"), "over a directory that gets a file: error=%d", err);
    CHECK(rm("mrd/in"), "can't remove the file");
    err = mv("mrs", "mrd"); CHECK((err == 0) && !there("mrs") && rm("mrd"), "over an empty directory: error=%d", err);
    lio_gc->os->move_object = real_move; lio_gc->os->replace_object = real_replace; lio_gc->os->move_object_stash = real_stash;

    real_remove_inode = lio_gc->os->remove_object_inode; lio_gc->os->remove_object_inode = mr_remove;
    for (i=0; i<100; i++) {
        snprintf(n1, sizeof(n1), "mra%d", i); snprintf(n2, sizeof(n2), "mrb%d", i); snprintf(n3, sizeof(n3), "mrt%d", i);
        CHECK(make(n1, OS_OBJECT_FILE_FLAG) && make(n2, OS_OBJECT_FILE_FLAG), "can't make the files");
        tbx_atomic_set(mr_nrm, 0);
        a = lio_move_object_gop(lio_gc, lio_gc->creds, P(n1), P(n3)); b = lio_move_object_gop(lio_gc, lio_gc->creds, P(n2), P(n3));
        gop_start_execution(a); gop_start_execution(b); gop_waitall(a); gop_waitall(b);
        if ((gop_get_status(a).op_status == OP_STATE_SUCCESS) && (gop_get_status(b).op_status == OP_STATE_SUCCESS)) {
            both++;
            if (tbx_atomic_get(mr_nrm) != 1) wrong++;
        }
        gop_free(a, OP_DESTROY); gop_free(b, OP_DESTROY);
        CHECK(!there(n1) && !there(n2) && rm(n3), "i=%d: wrong files left", i);
    }
    lio_gc->os->remove_object_inode = real_remove_inode;
    CHECK((both == 100) && (wrong == 0), "two files moved to a new name at once: both worked %d times, and %d times the replaced one wasn't removed once", both, wrong);
    CHECK(n_left() == 0, "a stash was left behind");
    tbx_free(lbuf);
}

//-------------------------------------------------------------------------
static void do_fscklink()
{
    struct { int owner_mode, exnode_mode; } t[] = { {LIO_FSCK_PARENT, LIO_FSCK_PARENT}, {LIO_FSCK_PARENT, LIO_FSCK_PARENT|LIO_FSCK_SIZE_REPAIR}, {LIO_FSCK_PARENT, LIO_FSCK_SIZE_REPAIR}, {LIO_FSCK_MANUAL, LIO_FSCK_MANUAL}, {LIO_FSCK_DELETE, LIO_FSCK_DELETE} };
    char size[64], *ex, *lex, *sz;
    int i, d, err, n;

    tbx_type_malloc(lbuf, char, LSIZE);
    for (i=0; i<LSIZE; i++) lbuf[i] = i*17 + i/4096;
    snprintf(size, sizeof(size), "%d", LSIZE);
    CHECK(io("flt", 1) && make("fld", OS_OBJECT_DIR_FLAG), "can't make the targets");
    ex = attr("flt", "system.exnode");
    for (d=0; d<2; d++) {
        for (i=0; i<(int)(sizeof(t)/sizeof(t[0])); i++) {
            //** Just the link itself, without any of the attributes lio_link_gop() adds
            CHECK(gop_sync_exec(lio_gc->os->symlink_object(lio_gc->os, lio_gc->creds, P((d) ? "fld" : "flt"), P("fll"), NULL)) == OP_STATE_SUCCESS, "can't make the link");
            err = fsck("fll", t[i].owner_mode, t[i].exnode_mode);
            n = (t[i].owner_mode == LIO_FSCK_DELETE);
            if ((t[i].exnode_mode & ~LIO_FSCK_SIZE_REPAIR) == LIO_FSCK_MANUAL) {  //** The exnode isn't repaired
                CHECK(err & LIO_FSCK_MISSING_EXNODE, "dir=%d check: the missing exnode isn't reported: %d", d, err);
            } else if (n) {
                CHECK((err == 0) && !there("fll"), "dir=%d delete: %d", d, err);
            } else {
                CHECK(err == 0, "dir=%d mode=%d: repair=%d", d, t[i].exnode_mode, err);
                CHECK(fsck("fll", LIO_FSCK_MANUAL, LIO_FSCK_MANUAL) == 0, "dir=%d mode=%d: still a problem", d, t[i].exnode_mode);
                if (!d) {
                    lex = attr("fll", "system.exnode");
                    CHECK(ex && lex && (strcmp(ex, lex) == 0), "dir=%d mode=%d: the link doesn't have the target's exnode", d, t[i].exnode_mode);
                    if (lex) tbx_free(lex);
                    CHECK(io("fll", 0), "dir=%d mode=%d: can't read through the link", d, t[i].exnode_mode);
                }
            }
            sz = attr("flt", "system.exnode.size");
            CHECK(sz && (strcmp(sz, size) == 0) && io("flt", 0), "dir=%d mode=%d: the target's size is %s", d, t[i].exnode_mode, (sz) ? sz : "missing");
            if (sz) tbx_free(sz);
            lex = attr("fld", "system.exnode"); CHECK(lex != NULL, "the directory lost its exnode"); if (lex) tbx_free(lex);
            if (there("fll")) CHECK(rm("fll"), "can't remove the link");
        }
    }
    if (ex) tbx_free(ex);
    CHECK(rm("flt") && rm("fld"), "can't remove the targets");
    tbx_free(lbuf);
}

//-------------------------------------------------------------------------
static void do_mkpath()
{
    const char *key[] = { "user.mkpath" }, *val[] = { "made" };
    int vs[] = { 4 };
    const char *dirs[] = { "mp", "mp/a", "mp/a/b" };
    char *v;
    int i;

    CHECK(gop_sync_exec(lio_mkpath_gop(lio_gc, lio_gc->creds, P("mp/a/b/f"), OS_OBJECT_FILE_FLAG, NULL, NULL, key, val, vs, 1)) == OP_STATE_SUCCESS, "mkpath failed");
    for (i=0; i<3; i++) {
        v = attr(dirs[i], "user.mkpath");
        CHECK(v == NULL, "%s got the new object's attribute", dirs[i]);
        if (v) tbx_free(v);
    }
    v = attr("mp/a/b/f", "user.mkpath");
    CHECK(v && (strcmp(v, "made") == 0), "the object doesn't have it");
    if (v) tbx_free(v);
    CHECK(rm("mp/a/b/f") && rm("mp/a/b") && rm("mp/a") && rm("mp"), "can't remove them");
}

//-------------------------------------------------------------------------
static int rm_err(const char *name, int ftype)
{
    gop_op_status_t s = gop_sync_exec_status(lio_remove_gop(lio_gc, lio_gc->creds, P(name), NULL, ftype));
    return((s.op_status == OP_STATE_SUCCESS) ? 0 : ((s.error_code) ? s.error_code : -1));
}

static void do_rmerr()
{
    lio_fs_t *fs = lio_fs_create(lio_gc->ifd, "lfs", lio_gc, getuid(), getgid());
    struct { const char *name; int ftype, err; } t[] = { {"re_none", 0, ENOENT}, {"re_none", OS_OBJECT_FILE_FLAG, ENOENT}, {"re_none", OS_OBJECT_DIR_FLAG, ENOENT}, {"re_none/f", 0, ENOENT},
        {"re", 0, ENOTEMPTY}, {"re", OS_OBJECT_DIR_FLAG, ENOTEMPTY} };
    int i, err;

    CHECK(make("re", OS_OBJECT_DIR_FLAG) && make("re/f", OS_OBJECT_FILE_FLAG), "can't make them");
    for (i=0; i<(int)(sizeof(t)/sizeof(t[0])); i++) {
        err = rm_err(t[i].name, t[i].ftype); CHECK(err == t[i].err, "%s type=%d: error=%d instead of %d", t[i].name, t[i].ftype, err, t[i].err);
    }
    err = lio_fs_unlink(fs, NULL, P("re_none")); CHECK(err == -ENOENT, "unlink of a missing file: %d", err);
    err = lio_fs_rmdir(fs, NULL, P("re_none")); CHECK(err == -ENOENT, "rmdir of a missing directory: %d", err);
    err = lio_fs_rmdir(fs, NULL, P("re")); CHECK(err == -ENOTEMPTY, "rmdir of one with a file: %d", err);
    CHECK((lio_fs_unlink(fs, NULL, P("re/f")) == 0) && (lio_fs_rmdir(fs, NULL, P("re")) == 0) && !there("re"), "can't remove them");
    lio_fs_destroy(fs);
}

int main(int argc, char **argv)
{
    struct { const char *name; void (*fn)(); } c[] = { {"moverace", do_moverace}, {"rmerr", do_rmerr}, {"fscklink", do_fscklink}, {"mkpath", do_mkpath}, {"fsckdel", do_fsckdel}, {"fsckfix", do_fsckfix}, {"fsckstop", do_fsckstop}, {"badex", do_badex},
        {"movedir", do_movedir}, {"moveover", do_moveover}, {"symlink", do_symlink}, {"rmfetch", do_rmfetch},
        {"hardrace", do_hardrace}, {"moveglob", do_moveglob}, {"movelong", do_movelong}, {"linkfail", do_linkfail}, {"special", do_special},
        {"bothdata", do_bothdata}, {"fsckfail", do_fsckfail}, {"badglob", do_badglob}, {"sockstat", do_sockstat}, {"linkstat", do_linkstat}, {"linkrm", do_linkrm}, {"moveslash", do_moveslash}, {"fsempty", do_fsempty},
        {"swaprm", do_swaprm}, {"moveself", do_moveself}, {"noretry", do_noretry}, {"fsckrace", do_fsckrace}, {"linkerr", do_linkerr}, {"linkdir", do_linkdir}, {"rmdot", do_rmdot} };
    lio_path_tuple_t tuple;
    int i, found = 0;

    setvbuf(stdout, NULL, _IOLBF, 0);
    lio_init(&argc, &argv);
    if ((argc != 2) && (argc != 3)) {
        fprintf(stderr, "usage: core_os_test LIO_COMMON_OPTIONS dir [case]\n");
        lio_shutdown();
        return(2);
    }
    tuple = lio_path_resolve(lio_gc->auto_translate, argv[1]);
    if (tuple.is_lio <= 0) {
        fprintf(stderr, "Not an LStore path: %s\n", argv[1]);
        lio_path_release(&tuple);
        lio_shutdown();
        return(2);
    }
    snprintf(dir, sizeof(dir), "%s", tuple.path);
    lio_path_release(&tuple);

    for (i=0; i<(int)(sizeof(c)/sizeof(c[0])); i++) {
        if ((argc == 3) && (strcmp(argv[2], c[i].name) != 0)) continue;
        printf("  %s\n", c[i].name);
        c[i].fn();
        found = 1;
    }
    if (!found) { fprintf(stderr, "Unknown case: %s\n", argv[2]); nwrong++; }

    printf("RESULT core_os_test: %s (%d checks, %d wrong)\n", (nwrong == 0) ? "PASS" : "FAIL", nchecks, nwrong);
    lio_shutdown();
    return((nwrong == 0) ? 0 : 1);
}
