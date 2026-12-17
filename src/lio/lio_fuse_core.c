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

#define _log_module_index 212

#include "config.h"

#include <sys/types.h>
#include <sys/acl.h>

#include <apr_hash.h>
#include <apr_network_io.h>
#include <tbx/apr_pool_wrapper.h>
#include <apr_thread_cond.h>
#include <apr_thread_mutex.h>
#include <apr_thread_proc.h>
#include <apr_time.h>
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <gop/gop.h>
#include <gop/mq.h>
#include <grp.h>
#include <lio/segment.h>
#include <lio/core.h>
#include <lio/fs.h>
#include <pwd.h>
#include <stdint.h>
#include <stdio.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/types.h>
#include <dirent.h>
#include <tbx/append_printf.h>
#include <tbx/apr_wrapper.h>
#include <tbx/assert_result.h>
#include <tbx/iniparse.h>
#include <tbx/log.h>
#include <tbx/random.h>
#include <tbx/siginfo.h>
#include <tbx/stack.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
#include <time.h>
#include <unistd.h>
#include <zlib.h>

#include "blacklist.h"
#include "osaz/fake.h"
#include "cache.h"
#include "ex3.h"
#include "ex3/types.h"
#include "lio.h"
#include "lio_fuse.h"
#include "os.h"
#include "rs.h"

#if defined(HAVE_SYS_XATTR_H)
#include <sys/xattr.h>
#elif defined(HAVE_ATTR_XATTR_H)
#include <attr/xattr.h>
#endif

//** A hard linked regular file
#define LFS_HL_FILE(ftype) (((ftype) & (OS_OBJECT_FILE_FLAG|OS_OBJECT_HARDLINK_FLAG|OS_OBJECT_SYMLINK_FLAG|OS_OBJECT_DIR_FLAG)) == (OS_OBJECT_FILE_FLAG|OS_OBJECT_HARDLINK_FLAG))

#ifdef HAS_FUSE3
    #define FILLER(fn, buf, dentry, stat, off, plus)  fn(buf, dentry, stat, off, plus)
    //** Hard linked files are listed without their attributes so the kernel asks for them using lfs_stat(), which
    //** tracks them.  See lfs_hl_note()
    #define LFS_DIR_PLUS(ftype) (LFS_HL_FILE(ftype) ? 0 : FUSE_FILL_DIR_PLUS)
    #define LFS_INIT() void *lfs_init(struct fuse_conn_info *conn, struct fuse_config *cfg)
    #define LFS_READDIR() int lfs_readdir(const char *dname, void *buf, fuse_fill_dir_t filler, off_t off, struct fuse_file_info *fi, enum fuse_readdir_flags flags)
#else
    #define FILLER(fn, buf, dentry, stat, off, plus)  fn(buf, dentry, stat, off)
    #define LFS_DIR_PLUS(ftype) 0
    #define LFS_INIT() void *lfs_init(struct fuse_conn_info *conn)
    #define LFS_READDIR() int lfs_readdir(const char *dname, void *buf, fuse_fill_dir_t filler, off_t off, struct fuse_file_info *fi)
#endif

//** These sre for using a shadow file system for sanity checking LFS results
//#define LFS_SHADOW
#ifdef LFS_SHADOW
    typedef struct {
        lio_fd_t *fd;
        int sfd;
    } shadow_fd_t;

    typedef struct {
        char *dentry;
        struct stat sbuf;
        int matched;
    } shadow_dentry_t;

    typedef struct {
        DIR *dir;
        tbx_stack_t *stack;
        char *fname;
    } shadow_dir_t;

    #define SHADOW_MIRROR_PREFIX "/accre/new_lserver/alan/minio"
    #define SHADOW_MIRROR_PREFIX_LEN strlen(SHADOW_MIRROR_PREFIX)
    #define SHADOW_MOUNT_PREFIX "/tmp/shadow"
    #define SHADOW_MANGLE_FNAME(sfname, fname, is_shadow) \
        char sfname[OS_PATH_MAX]; \
        int is_shadow = 0; \
        if (strncmp(SHADOW_MIRROR_PREFIX, fname, SHADOW_MIRROR_PREFIX_LEN) == 0) { \
            is_shadow = 1; \
            snprintf(sfname, OS_PATH_MAX, SHADOW_MOUNT_PREFIX "%s", fname); \
        } \
        log_printf(0, "SHADOW: is_shadow=%d fname=%s sfname=%s\n", is_shadow, fname, sfname)
    #define SHADOW_GET_FD(handle) ((shadow_fd_t *)(handle))->fd
    #define SHADOW_CREATE_FD(handle) tbx_type_malloc_clear(handle, shadow_fd_t, 1)
    #define SHADOW_CODE(code) code
    #define SHADOW_ERROR(...) log_printf(0, "SHADOW_ERROR: " __VA_ARGS__)
    #define  SHADOW_GENERIC_COMPARE(fname, lerr, shadow_cmd) \
        SHADOW_MANGLE_FNAME(sfname, fname, is_shadow); \
        int serr = shadow_cmd;              \
        if (is_shadow) { \
            if ((lerr != 0) && (serr == -1)) {   \
                if (-lerr != errno) { SHADOW_ERROR("fname=%s lerr=%d serrno=%d\n", fname, lerr, errno); } \
            } else if ((lerr != 0) || (serr != 0)) { \
                SHADOW_ERROR("fname=%s MISMATCH lerr=%d serr=%d serrno=%d\n", fname, lerr, serr, errno); \
            } \
        }
    #define  SHADOW_GENERIC_COMPARE_DUAL(fname1, fname2, lerr, shadow_cmd) \
        SHADOW_MANGLE_FNAME(sfname1, fname1, is_shadow1); \
        SHADOW_MANGLE_FNAME(sfname2, fname2, is_shadow2); \
        int is_shadow12 = is_shadow1 + is_shadow2; \
        int serr; \
        if (is_shadow12 == 0) { \
            serr = shadow_cmd;              \
            if ((lerr != 0) && (serr == -1)) {   \
                if (-lerr != errno) { SHADOW_ERROR("fname1=%s fname2=%s lerr=%d serrno=%d\n", fname1, fname2, lerr, errno); } \
            } else if ((lerr != 0) || (serr != 0)) { \
                SHADOW_ERROR("fname1=%s fname2=%s MISMATCH lerr=%d serr=%d serrno=%d\n", fname1, fname2, lerr, serr, errno); \
            } \
        } else if (is_shadow12 == 1) { \
                SHADOW_ERROR("WARNING(is_shadow12=1 SKIPPING) fname1=%s fname2=%s\n", fname1, fname2); \
        }
#else
    #define SHADOW_GET_FD(handle) (lio_fd_t *)handle
    #define SHADOW_CREATE_FD(handle)
    #define SHADOW_ERROR(...)
    #define SHADOW_CODE(code)
    #define SHADOW_GENERIC_COMPARE(fname, lerr, shadow_cmd)
    #define SHADOW_GENERIC_COMPARE_DUAL(fname1, fname2, lerr, shadow_cmd)
#endif

typedef struct {
    char *dentry;
    struct stat stat;
    int plus;           //** FILLER flags
} lfs_dir_entry_t;

typedef struct {
    char *fname;
    ex_id_t sid;
    int ref_count;
    int remove_on_close;
}  lio_fuse_open_file_t;

typedef struct {
    lio_fuse_t *lfs;
    lio_fs_dir_iter_t *fsit;
    tbx_stack_t *stack;
    int state;
    SHADOW_CODE(shadow_dir_t *sdir;)
} lfs_dir_iter_t;

typedef struct {
    char *original;
    char *mapping;
} lfs_pending_delete_t;

lio_file_handle_t *_lio_get_file_handle(lio_config_t *lc, ex_id_t vid);


//***********************************************************************
//  Shadow Helper routines
//***********************************************************************

SHADOW_CODE(
    //***********************************************************************

    void shadow_stat_compare(const char *fname, int serrno, int serr, struct stat *shadow_stat, int err, struct stat *sbuf)
    {
        //** Check if an error occurred and if so compare them
        if ((serr<0) && (err<0)) {
            if (-serrno != err) { SHADOW_ERROR("fname=%s lerr=%d serr=%d errno=%d\n", fname, err, serr, errno); }
            return;
        }

        //** No error so compare the structs
        if ((shadow_stat->st_mode & S_IFMT) != (sbuf->st_mode & S_IFMT)) { SHADOW_ERROR("fname=%s st_mode: shadow=%o lio=%o\n", fname, (shadow_stat->st_mode & S_IFMT), (sbuf->st_mode & S_IFMT)); }
        if (shadow_stat->st_mode & S_IFREG) { //** It's a normal file so compare the sizes
            if (shadow_stat->st_size != sbuf->st_size) { SHADOW_ERROR("fname=%s st_size: shadow=%lu lio=%lu\n", fname, shadow_stat->st_size, sbuf->st_size); }
        }
    }

    //***********************************************************************

    void shadow_closedir(lfs_dir_iter_t *ldir)
    {
        shadow_dir_t *sdir = ldir->sdir;
        shadow_dentry_t *dentry;

        if (!sdir) return;

        closedir(sdir->dir);
        tbx_stack_move_to_top(sdir->stack);
        while ((dentry = tbx_stack_pop(sdir->stack)) != NULL) {
            if (dentry->matched != 1) { SHADOW_ERROR("prefix_fname=%s dentry=%s MISSING from LIO\n", sdir->fname, dentry->dentry); }
            if (dentry->dentry) tbx_free(dentry->dentry);
            tbx_free(dentry);
        }
        tbx_stack_free(sdir->stack, 1);

        tbx_free(sdir->fname);
        tbx_free(sdir);
    }

    //***********************************************************************

    void shadow_opendir(const char *fname, lfs_dir_iter_t *ldir)
    {
        shadow_dir_t *sdir;
        DIR *d;
        struct dirent *de;
        shadow_dentry_t *dentry;
        char dename[OS_PATH_MAX];
        SHADOW_MANGLE_FNAME(sfname, fname, is_shadow);

        if (is_shadow == 0) return;

        //** Try and open the directory and sanity check they both got the same initial result
        d = opendir(sfname);
        if (ldir->fsit == NULL) {
            if (d) {
                SHADOW_ERROR("fname=%s ldir=NULL and sdir!=NULL\n", fname);
                closedir(d);
            }
            return;
        } else if (d == NULL) {
            SHADOW_ERROR("fname=%s ldir!=NULL and sdir=NULL\n", fname);
            return;
        }

        //** If we made it here then both LIO and shadow can open the directory so we need to slurp in all the entries
        //** since the order returned is random for comparison via lfs_readdir() calls
        tbx_type_malloc_clear(sdir, shadow_dir_t, 1);
        ldir->sdir = sdir;
        sdir->dir = d;
        sdir->stack = tbx_stack_new();
        sdir->fname = tbx_stk_strdup(fname);

        while ((de = readdir(d)) != NULL) {
            tbx_type_malloc_clear(dentry, shadow_dentry_t, 1);
            dentry->dentry = tbx_stk_strdup(de->d_name);
            snprintf(dename, OS_PATH_MAX, "%s/%s", sfname, de->d_name);
            stat(dename, &(dentry->sbuf));
            tbx_stack_push(sdir->stack, dentry);
        }
    }

    //***********************************************************************

    void shadow_readdir(lfs_dir_iter_t *ldir, lfs_dir_entry_t *lde)
    {
        shadow_dir_t *sdir = ldir->sdir;
        shadow_dentry_t *sde;
        char dename[OS_PATH_MAX];

        if (!sdir) return;

        tbx_stack_move_to_top(sdir->stack);
        while ((sde = tbx_stack_get_current_data(sdir->stack)) != NULL) {
            if (strcmp(sde->dentry, lde->dentry) == 0) { //** Got a match
                sde->matched = 1;
                snprintf(dename, OS_PATH_MAX, "%s/%s(READDIR)", sdir->fname, sde->dentry);
                shadow_stat_compare(dename, 0, 0, &(sde->sbuf), 0, &(lde->stat));
                return;
            }
            tbx_stack_move_down(sdir->stack);
        }

        //** If we made it here the dentry was missing
        SHADOW_ERROR("MISSING dentry from shadow! fname=%s/%s\n", sdir->fname, lde->dentry);
    }

    //***********************************************************************

    void shadow_listxattr(const char *fname, char *list, size_t size, int err)
    {

        char slist[2*size];
        char *sattr;
        int nl;
        int pos;
        int len;
        int ssize;
        int i;
        char *lattr[2048];  //** A hack buf this is for testing only
        SHADOW_MANGLE_FNAME(sfname, fname, is_shadow);

        if (is_shadow == 0) return;

        //** Do the shadow call
        ssize = listxattr(sfname, slist, 2*size);

        //** Check for errors
        if ((ssize == -1) && (err < 0)) {
            if (errno != -err) { SHADOW_ERROR("fname=%s MISMATCH errno lerr=%d ssize=%d serrno=%d\n", fname, err, ssize, errno); }
        } else if ((ssize == -1) || (err<0)) {
            SHADOW_ERROR("fname=%s MISMATCH lerr=%d ssize=%d serrno=%d\n", fname, err, ssize, errno);
        }

        //** Both have results so need to do a comparision
        //** Scan the LIO list and determine the offsets
        nl = 0;
        for (pos = 0; pos<(int)size; pos++) {
            lattr[nl] = list + pos;
            nl++;
            len = strlen(list + pos);
            pos += len + 1;
        }

        //** Do the same for the shadow but do a lio check.  Yes it's O(n) but it's a test.
        for (pos = 0; pos<ssize; pos++) {
            sattr = slist + pos;
            len = strlen(sattr);
            pos += len + 1;

            for (i=0; i<nl; i++) {
                if ((lattr[i]) && (strcmp(lattr[i], sattr) == 0)) {
                    lattr[i] = NULL;
                    goto match;
                }
            }
            SHADOW_ERROR("fname=%s MISSING sattr=%s\n", fname, sattr);
    match: continue;
        }

        //** Now see if any were missing from LIO
        for (i=0; i<nl; i++) {
            if (lattr[i]) { SHADOW_ERROR("fname=%s MISSING lattr=%s\n", fname, lattr[i]); }
        }
    }
)

//***********************************************************************

lio_os_authz_local_t *_get_fuse_ug(lio_fuse_t *lfs, lio_os_authz_local_t *ug, struct fuse_context *fc)
{

    if (lfs->fs_checks_acls == 0) {
        ug->valid_guids = 0;  //** FIXME
        ug->uid = fc->uid; ug->gid[0] = fc->gid; ug->n_gid = 1;
    } else {
        lio_fs_fill_os_authz_local(lfs->fs, ug, fc->uid, fc->gid);
    }
    return(ug);
}

//*************************************************************************

void _lfs_hint_release(lio_fuse_t *lfs, lio_os_authz_local_t *ug)
{
    if (lfs->fs_checks_acls == 0) return;

    lio_fs_hint_release(lfs->fs, ug);
}

//*************************************************************************
// lfs_get_context - Returns the LFS context.  If none is available it aborts
//*************************************************************************

lio_fuse_t *lfs_get_context()
{
    lio_fuse_t *lfs;
    struct fuse_context *ctx;
    ctx = fuse_get_context();

   FATAL_UNLESS(NULL != ctx);

    lfs = (lio_fuse_t*)ctx->private_data;
   FATAL_UNLESS(NULL != lfs);

    return(lfs);
}

//*************************************************************************
// lfs_pending_delete_destroy - Cleanup the pending delete files.
//      NOTE: We don't try and clean up any dangling mappings.  They can be done
//            manually external to LFS as needed at any time.
//*************************************************************************

void lfs_pending_delete_destroy(lio_fuse_t *lfs)
{
    lfs_pending_delete_t *map;
    apr_ssize_t hlen;
    apr_hash_index_t *hi;

    //** Each one is in the table twice, by its original path and its mapping, so both have to go before it's freed.
    //** Removing the other one can break the iteration, so start over each time.
    apr_thread_mutex_lock(lfs->lock);
    while ((hi = apr_hash_first(NULL, lfs->pending_delete_table)) != NULL) {
       apr_hash_this(hi, NULL, &hlen, (void **)&map);
       apr_hash_set(lfs->pending_delete_table, map->original, APR_HASH_KEY_STRING, NULL);
       apr_hash_set(lfs->pending_delete_table, map->mapping, APR_HASH_KEY_STRING, NULL);
       tbx_free(map->original);
       tbx_free(map->mapping);
       tbx_free(map);
    }
    apr_thread_mutex_unlock(lfs->lock);

    if (lfs->pending_delete_prefix) tbx_free(lfs->pending_delete_prefix);
}

//*************************************************************************
// lfs_pending_delete_mapping_get - Returns the pending delete file's temporary location
//     If the file isn't in a pending delete state it just returns the orignal path.
//     If it is remapped the path returned should be freed by the calling routine
//*************************************************************************

char *lfs_pending_delete_mapping_get(lio_fuse_t *lfs, const char *path)
{
    lfs_pending_delete_t *map;
    char *mpath;

    //** If disabled return
    if (lfs->enable_pending_delete_relocate == 0) return((char *)path);

    //** See if there is anything to do
    if (tbx_atomic_get(lfs->n_pending_delete) == 0) return((char *)path);

    apr_thread_mutex_lock(lfs->lock);
    if (apr_hash_count(lfs->pending_delete_table) == 0) {
        apr_thread_mutex_unlock(lfs->lock);
        return((char *)path);
    }

    map = apr_hash_get(lfs->pending_delete_table, path, APR_HASH_KEY_STRING);
    if (map) {
        mpath = tbx_stk_strdup(map->mapping);
    } else {
        mpath = (char *)path;
    }
    apr_thread_mutex_unlock(lfs->lock);

    return(mpath);
}

//*************************************************************************
// lfs_pending_delete_mapping_remove - Removes the path from the pending delete table
//*************************************************************************

void lfs_pending_delete_mapping_remove(lio_fuse_t *lfs, const char *path)
{
    lfs_pending_delete_t *map;

    apr_thread_mutex_lock(lfs->lock);

    map = apr_hash_get(lfs->pending_delete_table, path, APR_HASH_KEY_STRING);
    if (map) {
        //** Remove mappings in both directions
        apr_hash_set(lfs->pending_delete_table, map->original, APR_HASH_KEY_STRING, NULL);
        apr_hash_set(lfs->pending_delete_table, map->mapping, APR_HASH_KEY_STRING, NULL);
        if (map->original) tbx_free(map->original);
        if (map->mapping) tbx_free(map->mapping);
        tbx_free(map);
    }

    //** Update the count
    tbx_atomic_set(lfs->n_pending_delete, apr_hash_count(lfs->pending_delete_table));

    apr_thread_mutex_unlock(lfs->lock);
}

//*************************************************************************
// lfs_pending_delete_mapping_add - Adds the path to the pending delete table
//    and moves the file
//*************************************************************************

int lfs_pending_delete_mapping_add(lio_fuse_t *lfs, const char *path, const char *mapping)
{
    lfs_pending_delete_t *map;

    apr_thread_mutex_lock(lfs->lock);

    map = apr_hash_get(lfs->pending_delete_table, path, APR_HASH_KEY_STRING);
    if (map) {
        notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "ERROR: lfs_pending_delete_mapping_add -- Mapping already exists: current.path=%s current.mapping=%s  new.path=%s new.mapping=%s\n", map->original, map->mapping, path, mapping);
        apr_thread_mutex_unlock(lfs->lock);
        return(1);
    }

    tbx_type_malloc(map, lfs_pending_delete_t, 1);

    //** We add both forward and reverse mappings because FUSE will give up ifthe parent director is removed
    map->original = tbx_stk_strdup(path);
    map->mapping = tbx_stk_strdup(mapping);
    apr_hash_set(lfs->pending_delete_table, map->original, APR_HASH_KEY_STRING, map);
    apr_hash_set(lfs->pending_delete_table, map->mapping, APR_HASH_KEY_STRING, map);

    //** Update the count
    tbx_atomic_set(lfs->n_pending_delete, apr_hash_count(lfs->pending_delete_table));

    apr_thread_mutex_unlock(lfs->lock);

    return(0);
}

//*************************************************************************
//  lfs_pending_delete_relocate_object - Relocates the .fuse_hidden object
//*************************************************************************

int lfs_pending_delete_relocate_object(lio_fuse_t *lfs, const char *oldname, const char *newname)
{
    char mapping[OS_PATH_MAX];
    uint32_t n;
    int err = 0;

    //** Make the mapping name
    tbx_random_get_bytes(&n, sizeof(n));
    snprintf(mapping, OS_PATH_MAX-1, "%s/" TT ".%u.%s", lfs->pending_delete_prefix, time(NULL), n, lfs->id);
    mapping[OS_PATH_MAX-1] = '\0';

    //** Do the move
    err = lio_fs_rename(lfs->fs , NULL, oldname, mapping);
    if (err != 0) return(err);

    //** Update the mapping table
    err = lfs_pending_delete_mapping_add(lfs, newname, mapping);

    return(err);
}

//*************************************************************************
// lfs_pending_delete_remove_object - Does the actual removal of the pending delete
//   The original path is where FUSE thinks the file resides and the mapping is where
//   it was stored
//*************************************************************************

int lfs_pending_delete_remove_object(lio_fuse_t *lfs, const char *original, char *mapping)
{
    int err;

    err = lio_fs_object_remove(lfs->fs, NULL, mapping, OS_OBJECT_FILE_FLAG);

    lfs_pending_delete_mapping_remove(lfs, original);

    return(err);
}

#ifdef HAS_FUSE3
//*************************************************************************
// Hard linked files and the kernel's attribute cache
//
//   The high-level API gives each name of a hard linked file its own inode in the kernel, and each one caches its
//   own attributes, including the size, for attr_timeout.  So a change made using one name isn't seen using another
//   until they time out.  To fix that the names of hard linked files the kernel got the attributes for in the last
//   attr_timeout are kept, by inode.  When the file's changed using one name the kernel's told to drop what it has
//   for the others, which also drops their cached data.  The kernel then asks again using lfs_stat(), which adds the
//   name back.  lfs_stat() is how the kernel gets the attributes except for listing a directory, and lfs_readdir()
//   leaves them out for hard linked files.
//
//   Dropping them waits on any of the other name's pages that are locked by a request in progress.  A write locks
//   them until it's done, and its own change can be waiting on dropping this name.  So:
//     - Names with a write in progress are skipped.  The kernel drops their attributes when the write's done.
//     - The dropping is done by a few threads of its own, and each change waits only for its own names.
//     - A change waits at most LFS_HL_MAX_WAIT.  The kernel drops the attributes before the pages so it doesn't
//       have to wait for the pages, just for the kernel to be told, which takes microseconds.  Waiting longer only
//       slows down a mount with a single thread, where a request holding the pages can't run until the change is done.
//*************************************************************************

#define LFS_HL_THREADS 4
#define LFS_HL_MAX_WAIT (APR_USEC_PER_SEC/100)

typedef struct lfs_hl_s lfs_hl_t;
typedef struct lfs_hl_name_s lfs_hl_name_t;
struct lfs_hl_name_s {      //** A name the kernel got the attributes for
    char *name;
    apr_time_t expire;      //** When the kernel's copy has timed out
    lfs_hl_name_t *next;
};

typedef struct {            //** The names for an inode
    ex_id_t ino;
    lfs_hl_name_t *names;
} lfs_hl_inode_t;

typedef struct {            //** Writes in progress using a name
    char *name;
    int n;
} lfs_hl_writing_t;

typedef struct lfs_hl_batch_s lfs_hl_batch_t;
struct lfs_hl_batch_s {     //** The names to drop for a change
    lfs_hl_name_t *names;
    int waiting;            //** The change is waiting for it.  If not the thread doing it frees it
    int done;
    lfs_hl_batch_t *next;
};

struct lfs_hl_s {
    struct fuse *fuse;
    apr_pool_t *mpool;
    apr_thread_mutex_t *lock;
    apr_thread_cond_t *todo_cond;   //** Signals a new batch
    apr_thread_cond_t *done_cond;   //** Signals a finished one
    apr_thread_t *thread[LFS_HL_THREADS];
    apr_hash_t *table;              //** lfs_hl_inode_t's by inode
    apr_hash_t *writing;            //** lfs_hl_writing_t's by name
    tbx_atomic_int_t n_inodes;      //** So changes can skip the lock when there's nothing
    lfs_hl_batch_t *todo;           //** Oldest first
    lfs_hl_batch_t *todo_last;
    apr_time_t keep;                //** How long a name's kept
    apr_time_t max_wait;            //** The longest a change waits for the names to be dropped
    apr_time_t next_sweep;
    int shutdown;
};

//*************************************************************************

static void _lfs_hl_names_free(lfs_hl_name_t *hn)
{
    lfs_hl_name_t *next;

    for ( ; hn != NULL; hn = next) {
        next = hn->next;
        tbx_free(hn->name);
        tbx_free(hn);
    }
}

//*************************************************************************

static void _lfs_hl_batch_free(lfs_hl_batch_t *b)
{
    _lfs_hl_names_free(b->names);
    tbx_free(b);
}

//*************************************************************************
// _lfs_hl_prune - Removes the names that have timed out and returns how many are left.  NOTE: hl->lock must be held
//*************************************************************************

static int _lfs_hl_prune(lfs_hl_inode_t *hi, apr_time_t now)
{
    lfs_hl_name_t **hp, *hn;
    int n = 0;

    hp = &(hi->names);
    while ((hn = *hp) != NULL) {
        if (hn->expire < now) {
            *hp = hn->next;
            hn->next = NULL;
            _lfs_hl_names_free(hn);
        } else {
            hp = &(hn->next);
            n++;
        }
    }

    return(n);
}

//*************************************************************************
// _lfs_hl_inode_remove - Removes the inode and its names.  NOTE: hl->lock must be held
//*************************************************************************

static void _lfs_hl_inode_remove(lfs_hl_t *hl, lfs_hl_inode_t *hi)
{
    apr_hash_set(hl->table, &(hi->ino), sizeof(ex_id_t), NULL);
    _lfs_hl_names_free(hi->names);
    tbx_free(hi);
    tbx_atomic_set(hl->n_inodes, apr_hash_count(hl->table));
}

//*************************************************************************
// lfs_hl_thread - Tells the kernel to drop what it has for the names in each batch
//*************************************************************************

static void *lfs_hl_thread(apr_thread_t *th, void *arg)
{
    lfs_hl_t *hl = (lfs_hl_t *)arg;
    lfs_hl_batch_t *b;
    lfs_hl_name_t *hn;

    apr_thread_mutex_lock(hl->lock);
    while (hl->shutdown == 0) {
        if (hl->todo == NULL) {
            apr_thread_cond_wait(hl->todo_cond, hl->lock);
            continue;
        }

        b = hl->todo;
        hl->todo = b->next;
        if (hl->todo == NULL) hl->todo_last = NULL;

        for (hn = b->names; hn != NULL; hn = hn->next) {
            if (apr_hash_get(hl->writing, hn->name, APR_HASH_KEY_STRING)) continue;  //** Its pages are locked until the write's done
            apr_thread_mutex_unlock(hl->lock);
            fuse_invalidate_path(hl->fuse, hn->name);  //** It's fine if FUSE doesn't have the name anymore
            apr_thread_mutex_lock(hl->lock);
        }

        b->done = 1;
        if (b->waiting) {
            apr_thread_cond_broadcast(hl->done_cond);
        } else {
            _lfs_hl_batch_free(b);
        }
    }
    apr_thread_mutex_unlock(hl->lock);

    return(NULL);
}

//*************************************************************************
// lfs_hl_note - Adds a name of a hard linked file that the kernel's getting the attributes for
//*************************************************************************

static void lfs_hl_note(lio_fuse_t *lfs, const char *fname, ex_id_t ino)
{
    lfs_hl_t *hl = lfs->hl;
    lfs_hl_inode_t *hi;
    lfs_hl_name_t *hn;
    apr_hash_index_t *hidx;
    apr_time_t now;

    if ((hl == NULL) || (fname == NULL)) return;

    now = apr_time_now();
    apr_thread_mutex_lock(hl->lock);

    //** Every so often clean out the ones nobody's asked about
    if (now > hl->next_sweep) {
        hl->next_sweep = now + hl->keep;
        for (hidx = apr_hash_first(NULL, hl->table); hidx != NULL; hidx = apr_hash_next(hidx)) {
            apr_hash_this(hidx, NULL, NULL, (void **)&hi);
            if (_lfs_hl_prune(hi, now) == 0) _lfs_hl_inode_remove(hl, hi);  //** Removing the current entry is safe
        }
    }

    hi = apr_hash_get(hl->table, &ino, sizeof(ex_id_t));
    if (hi == NULL) {
        tbx_type_malloc_clear(hi, lfs_hl_inode_t, 1);
        hi->ino = ino;
        apr_hash_set(hl->table, &(hi->ino), sizeof(ex_id_t), hi);
        tbx_atomic_set(hl->n_inodes, apr_hash_count(hl->table));
    }

    for (hn = hi->names; hn != NULL; hn = hn->next) {
        if (strcmp(hn->name, fname) == 0) break;
    }
    if (hn == NULL) {
        tbx_type_malloc_clear(hn, lfs_hl_name_t, 1);
        hn->name = tbx_stk_strdup(fname);
        hn->next = hi->names;
        hi->names = hn;
    }
    hn->expire = now + hl->keep;

    apr_thread_mutex_unlock(hl->lock);
}

//*************************************************************************
// lfs_hl_changed - The file was changed using fname, which can be NULL, so have the kernel drop what it has for the
//     inode's other names.  The kernel takes care of the name used.  If wait is set it waits for them to be
//     dropped, up to hl->max_wait, so whatever's done after the change sees it.
//*************************************************************************

static void lfs_hl_changed(lio_fuse_t *lfs, ex_id_t ino, const char *fname, int wait)
{
    lfs_hl_t *hl = lfs->hl;
    lfs_hl_inode_t *hi;
    lfs_hl_name_t **hp, *hn;
    lfs_hl_batch_t *b;
    apr_time_t now, deadline;

    if ((hl == NULL) || (tbx_atomic_get(hl->n_inodes) == 0)) return;

    now = apr_time_now();
    apr_thread_mutex_lock(hl->lock);
    hi = apr_hash_get(hl->table, &ino, sizeof(ex_id_t));
    if (hi == NULL) {
        apr_thread_mutex_unlock(hl->lock);
        return;
    }

    //** Move the other names to a batch
    _lfs_hl_prune(hi, now);
    b = NULL;
    hp = &(hi->names);
    while ((hn = *hp) != NULL) {
        if ((fname) && (strcmp(hn->name, fname) == 0)) {
            hp = &(hn->next);
            continue;
        }
        *hp = hn->next;
        if (b == NULL) tbx_type_malloc_clear(b, lfs_hl_batch_t, 1);
        hn->next = b->names;
        b->names = hn;
    }
    if (hi->names == NULL) _lfs_hl_inode_remove(hl, hi);

    if (b == NULL) {
        apr_thread_mutex_unlock(hl->lock);
        return;
    }

    b->waiting = wait;
    if (hl->todo_last) {
        hl->todo_last->next = b;
    } else {
        hl->todo = b;
    }
    hl->todo_last = b;
    apr_thread_cond_signal(hl->todo_cond);

    if (wait) {
        deadline = now + hl->max_wait;
        while ((b->done == 0) && (hl->shutdown == 0) && ((now = apr_time_now()) < deadline)) {
            apr_thread_cond_timedwait(hl->done_cond, hl->lock, deadline - now);
        }
        if (b->done) {
            _lfs_hl_batch_free(b);
        } else {
            b->waiting = 0;  //** Gave up so the thread doing it frees it
        }
    }

    apr_thread_mutex_unlock(hl->lock);
}

//*************************************************************************
// lfs_hl_changed_path - Same as lfs_hl_changed() for a change made using just the path
//*************************************************************************

static void lfs_hl_changed_path(lio_fuse_t *lfs, const char *fname, const char *mpath)
{
    struct stat sbuf;
    int ftype;

    if ((lfs->hl == NULL) || (tbx_atomic_get(lfs->hl->n_inodes) == 0)) return;  //** Skip the stat if there's nothing to do

    if (lio_fs_stat_full(lfs->fs, NULL, mpath, &sbuf, &ftype, NULL, 1, lfs->no_cache_stat_if_file) != 0) return;
    if (LFS_HL_FILE(ftype)) lfs_hl_changed(lfs, sbuf.st_ino, fname, 1);
}

//*************************************************************************
// lfs_hl_write_begin/end - Bracket a write using fname of a hard linked file.  See the notes above.
//*************************************************************************

static void lfs_hl_write_begin(lio_fuse_t *lfs, const char *fname)
{
    lfs_hl_t *hl = lfs->hl;
    lfs_hl_writing_t *w;

    apr_thread_mutex_lock(hl->lock);
    w = apr_hash_get(hl->writing, fname, APR_HASH_KEY_STRING);
    if (w == NULL) {
        tbx_type_malloc_clear(w, lfs_hl_writing_t, 1);
        w->name = tbx_stk_strdup(fname);
        apr_hash_set(hl->writing, w->name, APR_HASH_KEY_STRING, w);
    }
    w->n++;
    apr_thread_mutex_unlock(hl->lock);
}

static void lfs_hl_write_end(lio_fuse_t *lfs, const char *fname)
{
    lfs_hl_t *hl = lfs->hl;
    lfs_hl_writing_t *w;

    apr_thread_mutex_lock(hl->lock);
    w = apr_hash_get(hl->writing, fname, APR_HASH_KEY_STRING);
    w->n--;
    if (w->n == 0) {
        apr_hash_set(hl->writing, w->name, APR_HASH_KEY_STRING, NULL);
        tbx_free(w->name);
        tbx_free(w);
    }
    apr_thread_mutex_unlock(hl->lock);
}

//*************************************************************************
// lfs_hl_rename - FUSE moves the kernel's inode to the new name so do the same with the names kept
//*************************************************************************

static void lfs_hl_rename(lio_fuse_t *lfs, const char *oldname, const char *newname)
{
    lfs_hl_t *hl = lfs->hl;
    apr_hash_index_t *hidx;
    lfs_hl_inode_t *hi;
    lfs_hl_name_t *hn;
    char *name;
    int n_old, n_new;

    if ((hl == NULL) || (tbx_atomic_get(hl->n_inodes) == 0)) return;

    n_old = strlen(oldname);
    n_new = strlen(newname);
    apr_thread_mutex_lock(hl->lock);
    for (hidx = apr_hash_first(NULL, hl->table); hidx != NULL; hidx = apr_hash_next(hidx)) {
        apr_hash_this(hidx, NULL, NULL, (void **)&hi);
        for (hn = hi->names; hn != NULL; hn = hn->next) {
            if ((strncmp(hn->name, oldname, n_old) != 0) || ((hn->name[n_old] != '\0') && (hn->name[n_old] != '/'))) continue;  //** Not it or under it
            tbx_type_malloc(name, char, n_new + strlen(hn->name + n_old) + 1);
            sprintf(name, "%s%s", newname, hn->name + n_old);
            tbx_free(hn->name);
            hn->name = name;
        }
    }
    apr_thread_mutex_unlock(hl->lock);
}

//*************************************************************************
// lfs_hl_create - Sets up tracking the names of hard linked files.  Not needed if the kernel doesn't cache attributes
//*************************************************************************

static lfs_hl_t *lfs_hl_create(struct fuse *fuse, double attr_timeout)
{
    lfs_hl_t *hl;
    int i;

    if ((fuse == NULL) || (attr_timeout <= 0)) return(NULL);

    tbx_type_malloc_clear(hl, lfs_hl_t, 1);
    hl->fuse = fuse;
    hl->max_wait = attr_timeout * APR_USEC_PER_SEC;
    hl->keep = hl->max_wait + APR_USEC_PER_SEC;  //** The kernel times it from when it gets the reply so add some slack
    if (hl->max_wait > LFS_HL_MAX_WAIT) hl->max_wait = LFS_HL_MAX_WAIT;
    hl->next_sweep = apr_time_now() + hl->keep;
    tbx_apr_pool_create(&(hl->mpool), NULL);
    apr_thread_mutex_create(&(hl->lock), APR_THREAD_MUTEX_DEFAULT, hl->mpool);
    apr_thread_cond_create(&(hl->todo_cond), hl->mpool);
    apr_thread_cond_create(&(hl->done_cond), hl->mpool);
    hl->table = apr_hash_make(hl->mpool);
    hl->writing = apr_hash_make(hl->mpool);
    for (i=0; i<LFS_HL_THREADS; i++) {
        tbx_thread_create_assert(&(hl->thread[i]), NULL, lfs_hl_thread, (void *)hl, hl->mpool);
    }

    return(hl);
}

//*************************************************************************
// lfs_hl_destroy - Stops tracking names
//*************************************************************************

static void lfs_hl_destroy(lfs_hl_t *hl)
{
    apr_hash_index_t *hidx;
    lfs_hl_inode_t *hi;
    lfs_hl_batch_t *b;
    apr_status_t val;
    int i;

    apr_thread_mutex_lock(hl->lock);
    hl->shutdown = 1;
    apr_thread_cond_broadcast(hl->todo_cond);
    apr_thread_mutex_unlock(hl->lock);
    for (i=0; i<LFS_HL_THREADS; i++) {
        apr_thread_join(&val, hl->thread[i]);
    }

    while ((b = hl->todo) != NULL) {  //** Nobody's waiting on these anymore
        hl->todo = b->next;
        _lfs_hl_batch_free(b);
    }
    while ((hidx = apr_hash_first(NULL, hl->table)) != NULL) {
        apr_hash_this(hidx, NULL, NULL, (void **)&hi);
        _lfs_hl_inode_remove(hl, hi);
    }

    apr_thread_cond_destroy(hl->todo_cond);
    apr_thread_cond_destroy(hl->done_cond);
    apr_thread_mutex_destroy(hl->lock);
    tbx_apr_pool_destroy(hl->mpool);
    tbx_free(hl);
}

#else
    #define lfs_hl_note(lfs, fname, ino)
    #define lfs_hl_changed(lfs, ino, fname, wait)
    #define lfs_hl_changed_path(lfs, fname, mpath)
    #define lfs_hl_rename(lfs, oldname, newname)
#endif

//*************************************************************************
// lfs_symlink_size_update - If it's a symlink then adjust the size to match
//     what's returned by readlink.
//
//     NOTE: flink can be NULL and is freed
//*************************************************************************

void lfs_symlink_size_update(lio_fuse_t *lfs, struct stat *sbuf, char *flink)
{
    if (flink == NULL) return;

    if (flink[0] == '/') {  //** The mount point is added
        sbuf->st_size += lfs->mount_point_len;
    } else if (strncmp(flink, OS_SL_OOB_MAGIC, OS_SL_OOB_MAGIC_LEN) == 0) {  //** And the magic prefix is removed
        sbuf->st_size -= OS_SL_OOB_MAGIC_LEN;
    }
    tbx_free(flink);
}

//*************************************************************************
// lfs_open_fname - Returns the name to use for an open file.  FUSE passes a NULL path with the file handle when it
//     can't make one, like for a removed file that's still open after its directory is removed.  Then the open
//     file's current name is used, which is where it was moved to until it's closed.
//*************************************************************************

static const char *lfs_open_fname(const char *fname, struct fuse_file_info *fi)
{
    lio_fd_t *fd;

    if (fname) return(fname);
    if ((fi == NULL) || (fi->fh == 0)) return(NULL);
    fd = SHADOW_GET_FD(fi->fh);
    return(fd->fh->fname);  //** Old names are kept until it's closed so this is safe without a lock
}

//*************************************************************************
// lfs_stat - Does a stat on the file/dir
//*************************************************************************

int lfs_stat(const char *fname, struct stat *sbuf, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err, ftype;
    char *flink;
    char *mpath;

    if (fname == NULL) {  //** FUSE has no path for it so it has to be an open file
        if ((fi == NULL) || (fi->fh == 0)) return(-ESTALE);
        return(lio_fs_fstat(lfs->fs, SHADOW_GET_FD(fi->fh), sbuf));
    }

    mpath = lfs_pending_delete_mapping_get(lfs, fname);

    flink = NULL;
    err = lio_fs_stat_full(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), mpath, sbuf, &ftype, &flink, 1, lfs->no_cache_stat_if_file);
    _lfs_hint_release(lfs, &ug);

    if (err == 0) {
        lfs_symlink_size_update(lfs, sbuf, flink);
        if (LFS_HL_FILE(ftype)) lfs_hl_note(lfs, fname, sbuf->st_ino);  //** The kernel's getting attributes for this name
    }

    SHADOW_CODE(
        SHADOW_MANGLE_FNAME(sfname, fname, is_shadow);
        if (is_shadow) {
            struct stat shadow_stat;
            int serr = stat(sfname, &shadow_stat);
            shadow_stat_compare(fname, errno, serr, &shadow_stat, err, sbuf);
        }
    )

    if (mpath != fname) tbx_free(mpath);
    return(err);
}

//*************************************************************************

int lfs_stat2(const char *fname, struct stat *stat)
{
    return(lfs_stat(fname, stat, NULL));
}

//*************************************************************************
// lfs_closedir - Closes the opendir file handle
//*************************************************************************

int lfs_closedir(const char *fname, struct fuse_file_info *fi)
{
    lfs_dir_iter_t *dit = (lfs_dir_iter_t *)fi->fh;
    lfs_dir_entry_t *de;

    if (dit == NULL) return(-EBADF);

    SHADOW_CODE(shadow_closedir(dit);)

    if (dit->stack) {
        //** Cyle through releasing all the entries
        while ((de = (lfs_dir_entry_t *)tbx_stack_pop(dit->stack)) != NULL) {
            log_printf(15, "fname=%s\n", de->dentry);
            tbx_log_flush();
            tbx_free(de->dentry);
            tbx_free(de);
        }

        tbx_stack_free(dit->stack, 0);
    }

    if (dit->fsit) lio_fs_closedir(dit->fsit);
    tbx_free(dit);

    return(0);
}

//*************************************************************************
// lfs_opendir - FUSE opendir call
//*************************************************************************

int lfs_opendir(const char *fname, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = lfs_get_context();
    lfs_dir_iter_t *dit;
    lio_os_authz_local_t ug;

    tbx_type_malloc_clear(dit, lfs_dir_iter_t, 1);
    dit->lfs = lfs;
    dit->fsit = lio_fs_opendir(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), fname, 1);
    _lfs_hint_release(lfs, &ug);

    SHADOW_CODE(shadow_opendir(fname, dit);)

    if (dit->fsit == NULL) {
        tbx_free(dit);
        return(-EACCES);
    }

    dit->stack = tbx_stack_new();
    dit->state = 0;

    //** Compose our reply
    fi->fh = (uint64_t)dit;
    return(0);
}

//*************************************************************************
// lfs_readdir - Returns the next file in the directory
//*************************************************************************

LFS_READDIR()
{
    lfs_dir_iter_t *dit = (lfs_dir_iter_t *)fi->fh;
    lfs_dir_entry_t *de;
    char *flink;
    int n, i, err, ftype;
    struct stat stbuf;
    apr_time_t now;
    double dt;
    int off2 = off;

    log_printf(1, "dname=%s off=%d stack_size=%d\n", dname, off2, tbx_stack_count(dit->stack));
    tbx_log_flush();
    now = apr_time_now();

    if (dit == NULL) {
        return(-EBADF);
    }

    off++;  //** This is the *next* slot to get where the stack top is off=1

    memset(&stbuf, 0, sizeof(stbuf));
    n = tbx_stack_count(dit->stack);
    tbx_stack_move_to_bottom(dit->stack);  //** Go from the bottom up.
    if (n>=off) { //** Rewind
        for (i=n; i>off; i--) tbx_stack_move_up(dit->stack);

        de = tbx_stack_get_current_data(dit->stack);
        while (de != NULL) {
            log_printf(2, "dname=%s off=" XOT "\n", de->dentry, off);
            if (FILLER(filler, buf, de->dentry, &(de->stat), off, de->plus) == 1) {
                dt = apr_time_now() - now;
                dt /= APR_USEC_PER_SEC;
                log_printf(1, "dt=%lf\n", dt);
                return(0);
            }

            SHADOW_CODE(shadow_readdir(dit, de);)
            off++;
            tbx_stack_move_down(dit->stack);
            de = tbx_stack_get_current_data(dit->stack);
        }
    }

    log_printf(15, "dname=%s switching to iter\n", dname);

    for (;;) {
        //** If we made it here then grab the next file and look it up.
        tbx_type_malloc(de, lfs_dir_entry_t, 1);
        flink = NULL;
        err = lio_fs_readdir(dit->fsit, &(de->dentry), &(de->stat), &flink, &ftype);
        if (err != 0) {   //** Nothing left to process
            tbx_free(de);
            return((err == 1) ? 0 : -EIO);
        }
        de->plus = LFS_DIR_PLUS(ftype);
        lfs_symlink_size_update(dit->lfs, &(de->stat), flink);

        tbx_stack_move_to_bottom(dit->stack);
        tbx_stack_insert_below(dit->stack, de);

        if (FILLER(filler, buf, de->dentry, &(de->stat), off, de->plus) == 1) {
            dt = apr_time_now() - now;
            dt /= APR_USEC_PER_SEC;
            log_printf(15, "BUFFER FULL dt=%lf\n", dt);
            return(0);
        }

        SHADOW_CODE(shadow_readdir(dit, de);)
        off++;
    }

    return(0);
}

//*************************************************************************
// lfs_mknod - Makes a regular file
//*************************************************************************

int lfs_mknod(const char *fname, mode_t mode, dev_t rdev)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err;

    _get_fuse_ug(lfs, &ug, fuse_get_context());
    err = lio_fs_mknod(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), fname, mode, rdev);
    _lfs_hint_release(lfs, &ug);

    SHADOW_GENERIC_COMPARE(fname, err, mknod(sfname, mode, rdev));
    return(err);
}

//*************************************************************************
// lfs_chmod - Currently this only changes the exec bit for a FILE
//*************************************************************************

#ifdef HAS_FUSE3
int lfs_chmod(const char *fname, mode_t mode, struct fuse_file_info *fi)
#else
int lfs_chmod(const char *fname, mode_t mode)
#endif
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err;
    char *mpath;

#ifdef HAS_FUSE3
    fname = lfs_open_fname(fname, fi);  //** FUSE has no path when the open file's directory is gone
    if (fname == NULL) return(-ESTALE);
#endif

    mpath = lfs_pending_delete_mapping_get(lfs, fname);
    err = lio_fs_chmod(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), mpath, mode);
    _lfs_hint_release(lfs, &ug);

    SHADOW_GENERIC_COMPARE(fname, err, chmod(sfname, mode));

    if (mpath != fname) tbx_free(mpath);
    return(err);
}

//*************************************************************************
// lfs_chown - This routine isn't actually implemented but the error code can
//     returned can be controlled via a setting in the FS including
//     a silent failure
//*************************************************************************

#ifdef HAS_FUSE3
int lfs_chown(const char *fname, uid_t owner, gid_t group, struct fuse_file_info *fi)
#else
int lfs_chown(const char *fname, uid_t owner, gid_t group)
#endif
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err;
    char *mpath;

#ifdef HAS_FUSE3
    fname = lfs_open_fname(fname, fi);  //** FUSE has no path when the open file's directory is gone
    if (fname == NULL) return(-ESTALE);
#endif

    mpath = lfs_pending_delete_mapping_get(lfs, fname);
    err = lio_fs_chown(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), mpath, owner, group);
    _lfs_hint_release(lfs, &ug);

    SHADOW_GENERIC_COMPARE(fname, err, chown(sfname, owner, group));

    if (mpath != fname) tbx_free(mpath);
    return(err);
}

//*************************************************************************
// lfs_mkdir - Makes a directory
//*************************************************************************

int lfs_mkdir(const char *fname, mode_t mode)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err;

    err = lio_fs_mkdir(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), fname, mode);
    _lfs_hint_release(lfs, &ug);

    SHADOW_GENERIC_COMPARE(fname, err, mkdir(sfname, mode));

    return(err);
}

//*****************************************************************
//  lfs_unlink - Remove a file
//*****************************************************************

int lfs_unlink(const char *fname)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err;
    char *mpath, *cptr;

    mpath = lfs_pending_delete_mapping_get(lfs, fname);
    if (mpath != fname) { //** We have a pending delete removal
        err = lfs_pending_delete_remove_object(lfs, fname, mpath);
        if (mpath) tbx_free(mpath);
    } else {
        err = lio_fs_object_remove(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), fname, OS_OBJECT_FILE_FLAG);
        _lfs_hint_release(lfs, &ug);
        if (err != 0) { //** We have an error so let's see if it could be a race issue with a .fuse_hidden file
            cptr = rindex(fname, '/');
            if (strncmp(cptr, "/.fuse_hidden", 13) == 0) {
                err = 0;   //** Probably a false positive so go ahead and clear it
                notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "SOFT_ERROR: Most likely the .fuse_hidden file was deleted on close before FUSE tried. Ignoring. fname=%s\n", fname);
            }
        }
    }

    SHADOW_GENERIC_COMPARE(fname, err, unlink(sfname));

    return(err);
}

//*****************************************************************
//  lfs_rmdir - Remove a directory
//*****************************************************************

int lfs_rmdir(const char *fname)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err;

    err = lio_fs_object_remove(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), fname, OS_OBJECT_DIR_FLAG);
    _lfs_hint_release(lfs, &ug);

    SHADOW_GENERIC_COMPARE(fname, err, rmdir(sfname));

    return(err);
}

//*****************************************************************
// lfs_flock - Performas a lock operation on the file
//*****************************************************************

int lfs_flock(const char *fname, struct fuse_file_info *fi, int lock_type)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_fd_t *fd = SHADOW_GET_FD(fi->fh);
    int err;

    err = lio_fs_flock(lfs->fs, fd, lock_type);
    return(err);
}

//*****************************************************************
// lfs_open - Opens a file for I/O
//*****************************************************************

int lfs_open(const char *fname, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_fd_t *fd;
    lio_os_authz_local_t ug;
    char *mpath;

    mpath = lfs_pending_delete_mapping_get(lfs, fname);

    fd = lio_fs_open(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), mpath, lio_open_flags(fi->flags, 0));
    _lfs_hint_release(lfs, &ug);
    fi->fh = (uint64_t)fd;

    SHADOW_CODE(
        SHADOW_MANGLE_FNAME(sfname, fname, is_shadow);
        shadow_fd_t *sfd;
        int lerr = errno;
        tbx_type_malloc_clear(sfd, shadow_fd_t, 1);
        sfd->sfd = -1;

        if (is_shadow) {
            sfd->sfd = open(sfname, fi->flags);
            sfd->fd = fd;
            fi->fh = (uint64_t)sfd;

            if ((fd == NULL) && (sfd->sfd == -1)) { //** Both failed so check the errno
                if (lerr != errno) {
                    SHADOW_ERROR("fname=%s flags=%d lfd=%p sfd=%d lerr=%d serr=%d\n", fname, fi->flags, fd, sfd->sfd, lerr, errno);
                }
            } else if (!(fd && sfd->fd)) { //** 1 failed but not both
               SHADOW_ERROR("fname=%s flags=%d lfd=%p sfd=%d lerr=%d serr=%d\n", fname, fi->flags, fd, sfd->sfd, lerr, errno);
            }
            errno = lerr;
        }
    )

    if (mpath != fname) tbx_free(mpath);
    if (!fd) return(-errno);  //On error lio_fs_open sets the error code in errno

    lfs_open_cache_reads(lfs, fd, fi->flags);
    if (fi->flags & O_TRUNC) lfs_hl_changed(lfs, fd->fh->ino, fname, 1);  //** Other names of a hard linked file

    return(0);
}

//*****************************************************************
// lfs_open_cache_reads - With the writeback cache the kernel fills its pages by reading through whatever handle it
//    has, including one opened O_WRONLY.  So a write only handle has to be able to read.  The user still can't, since
//    the kernel fails a read() on an O_WRONLY descriptor before it gets here.  It's what libfuse's passthrough does too.
//*****************************************************************

void lfs_open_cache_reads(lio_fuse_t *lfs, lio_fd_t *fd, int flags)
{
#ifdef FUSE_CAP_WRITEBACK_CACHE
    if (((flags & O_ACCMODE) == O_WRONLY) && (lfs->conn) && (CAP_GET_WANT(lfs->conn, FUSE_CAP_WRITEBACK_CACHE))) fd->mode |= LIO_READ_MODE;
#endif
}

//*****************************************************************
// lfs_release - Closes a file
//*****************************************************************

int lfs_release(const char *fname, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_fd_t *fd = SHADOW_GET_FD(fi->fh);
    ex_id_t ino = fd->fh->ino;
    int wrote = fd->mode & LIO_WRITE_MODE;
    int err;

    //** Check if we need to flag it as to remove on close by looking to see if it's in the trash LFS prefix
    //** FUSE will abandon removing it if the parent directory is remoaved first.
    if (strncmp(lfs->pending_delete_prefix, fd->fh->fname, lfs->pending_delete_prefix_len) == 0) {
        if (fd->fh->fname[lfs->pending_delete_prefix_len] == '/') {
            lio_fs_object_remove(lfs->fs, NULL, fd->fh->fname, OS_OBJECT_FILE_FLAG);
            lfs_pending_delete_mapping_remove(lfs, fd->fh->fname);
        }
    }

    err = lio_fs_close(lfs->fs, fd);

    //** Closing updates the modify time so other names of a hard linked file need it.  Nothing to wait for since
    //** the kernel doesn't wait for the release
    if (wrote) lfs_hl_changed(lfs, ino, fname, 0);

    SHADOW_CODE(
        shadow_fd_t *sfd = (shadow_fd_t *)fi->fh;
        int serr = close(sfd->sfd);
        if (sfd->sfd) {
            if ((serr == -1) && (err != 0)) {
                SHADOW_ERROR("fname=%s lfd=%p sfd=%d lerr=%d serr=%d\n", fname, fd, sfd->sfd, err, errno);
            } else if (!((serr == 0) && (err == 0))) {
                SHADOW_ERROR("fnam=%s lfd=%p sfd=%d lerr=%d serr=%d\n", fname, fd, sfd->sfd, err, errno);
            }
        }
        tbx_free(sfd);
    )

    return(err);
}

//*****************************************************************
// lfs_read - Reads data from a file
//    NOTE: Uses the LFS readahead hints
//*****************************************************************

int lfs_read(const char *fname, char *buf, size_t size, off_t off, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_fd_t *fd = SHADOW_GET_FD(fi->fh);
    int err;

    SHADOW_CODE( //** We do the read 1st so the user gets the data from LStore
        int serrno;
        int serr;
        shadow_fd_t *sfd = (shadow_fd_t *)fi->fh;
        if (sfd->sfd >= 0) {
            serr = pread(sfd->sfd, buf, size, off);
            serrno = errno;
        }
    )
    err = lio_fs_pread(lfs->fs, fd, buf, size, off);

    SHADOW_CODE(
        if ((sfd->sfd >= 0) && (serr != err)) {
            SHADOW_ERROR("fname=%s lfd=%p sfd=%d off=" XOT " size=" ST " lerr=%d serr=%d serrno=%d\n", fname, fd, sfd->sfd, off, size, err, serr, serrno);
        }
    )

    return(err);
}

//*****************************************************************
// lfs_write - Writes data to a file
//*****************************************************************

int lfs_write(const char *fname, const char *buf, size_t size, off_t off, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_fd_t *fd = SHADOW_GET_FD(fi->fh);
    int err;

    //** fcntl(F_SETFL) can turn O_APPEND on or off after the open.  FUSE doesn't pass that along but each write() has
    //** the file's current flags.  Writes of cached or mmap'd pages don't, so they leave it alone.
    if ((fi->writepage == 0) && (((fi->flags & O_APPEND) != 0) != ((fd->mode & LIO_APPEND_MODE) != 0))) lio_append_enable(fd, fi->flags & O_APPEND);

#ifdef HAS_FUSE3
    int hl_write = ((lfs->hl) && (fname) && (fd->ftype & OS_OBJECT_HARDLINK_FLAG));
    if (hl_write) lfs_hl_write_begin(lfs, fname);
#endif

    err = lio_fs_pwrite(lfs->fs, fd, buf, size, off);

    //** Other names of a hard linked file.  Writes of cached pages aren't from a write() so there's nothing to wait for
    if (err > 0) lfs_hl_changed(lfs, fd->fh->ino, fname, (fi->writepage == 0));

#ifdef HAS_FUSE3
    if (hl_write) lfs_hl_write_end(lfs, fname);
#endif

    SHADOW_CODE(
        shadow_fd_t *sfd = (shadow_fd_t *)fi->fh;
        if (sfd->sfd >= 0) {
            int serr = pwrite(sfd->sfd, buf, size, off);
            if (serr != err) {
                SHADOW_ERROR("fname=%s lfd=%p sfd=%d off=" XOT " size=" ST " lerr=%d serr=%d serrno=%d\n", fname, fd, sfd->sfd, off, size, err, serr, errno);
            }
        }
    )

    return(err);
}

//*****************************************************************
// lfs_flush - Flushes any data to backing store
//*****************************************************************

int lfs_flush(const char *fname, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_fd_t *fd = SHADOW_GET_FD(fi->fh);   //** There is no flush for a open() call just for fopen() calls

    return(lio_fs_flush(lfs->fs, fd));
}


//*****************************************************************
// lfs_copy_file_range - Copies data between files
//*****************************************************************

//** SHADOW_UNSUPPORTED
ssize_t lfs_copy_file_range(const char *path_in,  struct fuse_file_info *fi_in,  off_t offset_in,
                            const char *path_out, struct fuse_file_info *fi_out, off_t offset_out, size_t size, int flags)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_fd_t *fd_in, *fd_out;
    ssize_t err;

    log_printf(1, "START copy_file_range src=%s dest=%s\n", path_in, path_out);

    SHADOW_ERROR("WARNING: UNSUPPORTED call! fin=%s fout=%s\n", path_in, path_out);

    fd_in = SHADOW_GET_FD(fi_in->fh);
    if (fd_in == NULL) {
        log_printf(0, "ERROR: Got a null LFS fd_in handle\n");
        return(-EBADF);
    }

    fd_out = SHADOW_GET_FD(fi_out->fh);
    if (fd_out == NULL) {
        log_printf(0, "ERROR: Got a null LFS fd_out handle\n");
        return(-EBADF);
    }

    err = lio_fs_copy_file_range(lfs->fs, fd_in, offset_in, fd_out, offset_out, size);
    if (err > 0) lfs_hl_changed(lfs, fd_out->fh->ino, path_out, 1);  //** Other names of a hard linked file

    return(err);
}

//*****************************************************************
// lfs_fsync - Flushes any data to backing store
//*****************************************************************

int lfs_fsync(const char *fname, int datasync, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_fd_t *fd = SHADOW_GET_FD(fi->fh);
    int err;

    err = lio_fs_flush(lfs->fs, fd);
    SHADOW_GENERIC_COMPARE(fname, err, fsync(((shadow_fd_t *)fi->fh)->sfd));

    return(err);
}

//*************************************************************************
// lfs_rename_flags_check - Checks the renameat2() flags for both APIs.  Returns 0 if the rename can go ahead or
//     the -errno.  LIO can't swap 2 names in one step so RENAME_EXCHANGE isn't supported.  RENAME_WHITEOUT is only
//     for overlayfs.  The kernel checks RENAME_NOREPLACE using what it has cached, so it's checked again in case
//     another client made it.  It could still be made between the check and the move.
//*************************************************************************

int lfs_rename_flags_check(lio_fuse_t *lfs, const char *newname, unsigned int flags)
{
    if (flags & ~RENAME_NOREPLACE) return(-EINVAL);
    if ((flags & RENAME_NOREPLACE) && (lio_fs_exists(lfs->fs, newname) > 0)) return(-EEXIST);
    return(0);
}

//*************************************************************************
// lfs_rename - Renames a file
//*************************************************************************

int lfs_rename(const char *oldname, const char *newname, unsigned int flags)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err;
    char *cptr;

    err = lfs_rename_flags_check(lfs, newname, flags);
    if (err) return(err);

    //** See if this is a .fuse_hidden rename
    cptr = rindex(newname, '/');
    if ((lfs->enable_pending_delete_relocate == 1) && (strncmp(cptr, "/.fuse_hidden", 13) == 0)) {
        err = lfs_pending_delete_relocate_object(lfs, oldname, newname);
    } else {
        err = lio_fs_rename(lfs->fs,  _get_fuse_ug(lfs, &ug, fuse_get_context()), oldname, newname);
        _lfs_hint_release(lfs, &ug);
    }
    if (err == 0) lfs_hl_rename(lfs, oldname, newname);

    SHADOW_GENERIC_COMPARE_DUAL(oldname, newname, err, rename(sfname1, sfname2));

    return(err);
}

//*****************************************************************

int lfs_rename2(const char *oldname, const char *newname)
{
    return(lfs_rename(oldname, newname, 0));
}

//*****************************************************************
// lfs_truncate - Truncate the file
//*****************************************************************

int lfs_truncate(const char *fname, off_t new_size)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err;
    char *mpath;

    mpath = lfs_pending_delete_mapping_get(lfs, fname);
    err = lio_fs_truncate(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), mpath, new_size);
    _lfs_hint_release(lfs, &ug);
    if (err == 0) lfs_hl_changed_path(lfs, fname, mpath);  //** Other names of a hard linked file

    SHADOW_GENERIC_COMPARE(fname, err, truncate(sfname, new_size));

    if (mpath != fname) tbx_free(mpath);
    return(err);
}

//*****************************************************************
// lfs_ftruncate - Truncate the file associated with the FD
//*****************************************************************

int lfs_ftruncate(const char *fname, off_t new_size, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_fd_t *fd = (fi) ? (lio_fd_t *)fi->fh : NULL;
    int err;

    if (fd) {
        err = lio_fs_ftruncate(lfs->fs, fd, new_size);
        if (err == 0) lfs_hl_changed(lfs, fd->fh->ino, fname, 1);  //** Other names of a hard linked file
        SHADOW_GENERIC_COMPARE(fname, err, ftruncate(((shadow_fd_t *)fi->fh)->sfd, new_size));
    } else {
        err = lfs_truncate(fname, new_size);
    }

    return(err);
}


//*****************************************************************
// lfs_utimens - Sets the access and mod times in ns
//*****************************************************************

//** SHADOW_UNSUPPORTED
int lfs_utimens(const char *fname, const struct timespec tv[2], struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err;
    char *mpath;

    if ((fi) && (fi->fh)) {  //** Use the open file so the time is kept when it's closed
        err = lio_fs_futimens(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), SHADOW_GET_FD(fi->fh), tv);
        _lfs_hint_release(lfs, &ug);
        return(err);
    }

    fname = lfs_open_fname(fname, fi);  //** FUSE has no path when the open file's directory is gone
    if (fname == NULL) return(-ESTALE);

    mpath = lfs_pending_delete_mapping_get(lfs, fname);

    SHADOW_ERROR("WARNING: UNSUPPORTED call! fname=%s\n", fname);

    err = lio_fs_utimens(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), mpath, tv);
    _lfs_hint_release(lfs, &ug);

    if (mpath != fname) tbx_free(mpath);
    return(err);
}

//*****************************************************************

int lfs_utimens2(const char *fname, const struct timespec tv[2])
{
    return(lfs_utimens(fname, tv, NULL));
}

//*****************************************************************
// lfs_listxattr - Lists the extended attributes
//    These are currently defined as the user.* attributes
//*****************************************************************

int lfs_listxattr(const char *fname, char *list, size_t size)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err;
    char *mpath;

    mpath = lfs_pending_delete_mapping_get(lfs, fname);
    err = lio_fs_listxattr(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), mpath, list, size);
    _lfs_hint_release(lfs, &ug);
    if (mpath != fname) tbx_free(mpath);

    SHADOW_CODE(shadow_listxattr(fname, list, size, err);)
    return(err);
}

//*****************************************************************
// lfs_getxattr - Gets an extended attribute
//*****************************************************************

#if defined(HAVE_XATTR)
#  if ! defined(__APPLE__)
int lfs_getxattr(const char *fname, const char *name, char *buf, size_t size)
#  else
int lfs_getxattr(const char *fname, const char *name, char *buf, size_t size, uint32_t dummy)
#  endif
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err;
    char *mpath;

    mpath = lfs_pending_delete_mapping_get(lfs, fname);

    err = lio_fs_getxattr(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), mpath, name, buf, size);
    _lfs_hint_release(lfs, &ug);

    if (mpath != fname) tbx_free(mpath);

    SHADOW_CODE(
        char sbuf[size+1];
        SHADOW_MANGLE_FNAME(sfname, fname, is_shadow);
        if (is_shadow) {
            int serr = getxattr(sfname, name, sbuf, size+1);
            if ((serr == -1) && (err < 0)) {
                if (errno != -err) { SHADOW_ERROR("fname=%s attr=%s lerr=%d serr=%d\n", fname, name, err, errno); }
            } else if ((serr == -1) || (err < 0)) {
                SHADOW_ERROR("fname=%s mismatch attr=%s lerr=%d serr=%d serrno=%d\n", fname, name, err, serr, errno);
            } else if (serr != err) {
                SHADOW_ERROR("fname=%s size mismatch attr=%s lsize=%d ssize=%d\n", fname, name, err, serr);
            } else if (serr > 0) {
                if (memcmp(buf, sbuf, serr) != 0) { SHADOW_ERROR("fname=%s value mismatch attr=%s lval=%s sval=%s\n", fname, name, buf, sbuf); }
            }
        }
    )

    return(err);
}
#endif //HAVE_XATTR

//*****************************************************************
// lfs_setxattr - Sets a extended attribute
//*****************************************************************

#if defined(HAVE_XATTR)
#  if ! defined(__APPLE__)
int lfs_setxattr(const char *fname, const char *name, const char *fval, size_t size, int flags)
#  else
int lfs_setxattr(const char *fname, const char *name, const char *fval, size_t size, int flags, uint32_t dummy)
#  endif
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err;
    char *mpath;

    mpath = lfs_pending_delete_mapping_get(lfs, fname);  //** A removed file that's still open was moved
    err = lio_fs_setxattr(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), mpath, name, fval, size, flags);
    _lfs_hint_release(lfs, &ug);
    if (mpath != fname) tbx_free(mpath);

    SHADOW_GENERIC_COMPARE(fname, err, setxattr(sfname, name, fval, size, flags));

    return(err);
}

//*****************************************************************
// lfs_removexattr - Removes an extended attribute
//*****************************************************************

int lfs_removexattr(const char *fname, const char *name)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err;
    char *mpath;

    mpath = lfs_pending_delete_mapping_get(lfs, fname);  //** A removed file that's still open was moved
    err = lio_fs_removexattr(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), mpath, name);
    _lfs_hint_release(lfs, &ug);
    if (mpath != fname) tbx_free(mpath);

    SHADOW_GENERIC_COMPARE(fname, err, removexattr(sfname, name));

    return(err);
}
#endif //HAVE_XATTR

//*************************************************************************
// lfs_hardlink - Creates a hardlink to an existing file
//*************************************************************************

int lfs_hardlink(const char *oldname, const char *newname)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err;

    err = lio_fs_hardlink(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), oldname, newname);
    _lfs_hint_release(lfs, &ug);

    SHADOW_GENERIC_COMPARE_DUAL(oldname, newname, err, link(sfname1, sfname2));

    return(err);
}

//*****************************************************************
//  lfs_readlink - Reads the object symlink
//     NOTE: This does not check if this file has been "removed" since
//           it FUSE directly opens the target and not the symlink.
//           This means removing the symlink is fine.
//*****************************************************************

int lfs_readlink(const char *fname, char *buf, size_t bsize)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int n, err;
    char flink[OS_PATH_MAX];

    err = lio_fs_readlink(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), fname, buf, bsize);
    _lfs_hint_release(lfs, &ug);

    SHADOW_CODE(
        SHADOW_MANGLE_FNAME(sfname, fname, is_shadow);
        char sbuf[OS_PATH_MAX];
        int serr;

        if (is_shadow) {
            serr = readlink(sfname, sbuf, OS_PATH_MAX);
            if ((serr == -1) && (err < 0)) {
                if (errno != -err) { SHADOW_ERROR("fname=%s lerr=%d serr=%d\n", fname, err, errno); }
            } else if ((serr == -1) || (err < 0)) {
                SHADOW_ERROR("fname=%s mismatch lerr=%d serr=%d\n", fname, err, errno);
            } else if (serr != err) {
                SHADOW_ERROR("fname=%s size mismatch lsize=%d ssize=%d\n", fname, err, serr);
            } else if (serr > 0) {
                sbuf[serr] = '\0';
                if ((buf[0] == '/') && (sbuf[0] == '/')) { //** Absolute paths
                    if (strcmp(buf, sbuf + strlen(SHADOW_MOUNT_PREFIX)) != 0) { SHADOW_ERROR("fname=%s link mismatch llink=%s slink=%s\n", fname, buf, sbuf); }
                } else if (strcmp(buf, sbuf) != 0) {
                    SHADOW_ERROR("fname=%s link mismatch llink=%s slink=%s\n", fname, buf, sbuf);
                }
            }
        }
    )

    if (err < 0) return(err);

    if (buf[0] == '/') { //** Absolute path so need to prepend the mount path
        if (lfs->mount_point_len != 0) {
            flink[OS_PATH_MAX-1] = 0;
            n = snprintf(flink, OS_PATH_MAX, "%s%s", lfs->mount_point, buf);
            memcpy(buf, flink, n+1);
        }
    } else if (strncmp(buf, OS_SL_OOB_MAGIC, OS_SL_OOB_MAGIC_LEN) == 0) {
        strcpy(flink, buf + OS_SL_OOB_MAGIC_LEN);
        strcpy(buf, flink);
    }

    return(0);
}

//*****************************************************************
//  lfs_symlink - Makes a symbolic link
//*****************************************************************

int lfs_symlink(const char *link, const char *newname)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    const char *link2;
    char abslink[OS_PATH_MAX];
    int err;

    log_printf(1, "link=%s newname=%s\n", link, newname);
    tbx_log_flush();

    //** If the link is an absolute path we need to peel off the mount point to the get attribs to link correctly
    //** We only support symlinks within LFS
    link2 = link;
    if (link[0] == '/') { //** Got an abs symlink
        if (strncmp(link, lfs->mount_point, lfs->mount_point_len) == 0) { //** abs symlink w/in LFS
            link2 = &(link[lfs->mount_point_len]);
        } else {  //** It's out of bounds of LFS so need to munge it to let FS know
            snprintf(abslink, sizeof(abslink)-1, "%s%s", OS_SL_OOB_MAGIC, link); abslink[sizeof(abslink)-1] = '\0';
            link2 = abslink;
        }
    }

    err = lio_fs_symlink(lfs->fs, _get_fuse_ug(lfs, &ug, fuse_get_context()), link2, newname);
    _lfs_hint_release(lfs, &ug);

    SHADOW_CODE(
        SHADOW_MANGLE_FNAME(snewname, newname, is_shadow);
        char slink[OS_PATH_MAX];
        int serr;

        if (is_shadow) {
            if (link[0] == '/') { //** Got an abs symlink
                snprintf(slink, OS_PATH_MAX, SHADOW_MOUNT_PREFIX "/%s", link2);
                serr = symlink(slink, snewname);
            } else {
                serr = symlink(link2, snewname);
            }

            if (!((serr == 0) && (err == 0))) { SHADOW_ERROR("link=%s newname=%s lerr=%d serr=%d\n", link, newname, err, errno); }
        }
    )

    return(err);
}

//*************************************************************************
// lfs_statfs - Returns the files system size
//*************************************************************************

//** SHADOW_UNSUPPORTED
int lfs_statvfs(const char *fname, struct statvfs *sfs)
{
    lio_fuse_t *lfs = lfs_get_context();
    lio_os_authz_local_t ug;
    int err;

    SHADOW_ERROR("WARNING: UNSUPPORTED call! fname=%s\n", fname);

    err =  lio_fs_statvfs(lfs->fs,  _get_fuse_ug(lfs, &ug, fuse_get_context()), fname, sfs);
    _lfs_hint_release(lfs, &ug);
    return(err);
}

//*************************************************************************
// lio_fuse_cap_fn - Dumps the fuse CAP info
//*************************************************************************

void lio_fuse_cap_info(void *arg, FILE *fd)
{
    lio_fuse_t *lfs = arg;

    fprintf(fd, "#FUSE version: %d.%d\n", FUSE_MAJOR_VERSION, FUSE_MINOR_VERSION);
    fprintf(fd, "#FUSE protocol version: %d.%d\n", lfs->conn->proto_major, lfs->conn->proto_minor);
#ifdef HAS_FUSE3
    fprintf(fd, "#FUSE max_read = %d # 0 == no limit.  Must be specified on the command line, -o max_read=<nn> and on the connection\n\n", lfs->conn->max_read);
#endif

    fprintf(fd, "#---- FUSE Caps -- capable - want -------\n");
#ifdef FUSE_CAP_ASYNC_READ
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_ASYNC_READ);
#endif
#ifdef FUSE_CAP_POSIX_LOCKS
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_POSIX_LOCKS);
#endif
#ifdef FUSE_CAP_ATOMIC_O_TRUNC
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_ATOMIC_O_TRUNC);
#endif
#ifdef FUSE_CAP_EXPORT_SUPPORT
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_EXPORT_SUPPORT);
#endif
#ifdef FUSE_CAP_DONT_MASK
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_DONT_MASK);
#endif
#ifdef FUSE_CAP_SPLICE_WRITE
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_SPLICE_WRITE);
#endif
#ifdef FUSE_CAP_SPLICE_MOVE
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_SPLICE_MOVE);
#endif
#ifdef FUSE_CAP_SPLICE_READ
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_SPLICE_READ);
#endif
#ifdef FUSE_CAP_FLOCK_LOCKS
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_FLOCK_LOCKS);
#endif
#ifdef FUSE_CAP_IOCTL_DIR
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_IOCTL_DIR);
#endif
#ifdef FUSE_CAP_AUTO_INVAL_DATA
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_AUTO_INVAL_DATA);
#endif
#ifdef FUSE_CAP_READDIRPLUS
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_READDIRPLUS);
#endif
#ifdef FUSE_CAP_READDIRPLUS_AUTO
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_READDIRPLUS_AUTO);
#endif
#ifdef FUSE_CAP_ASYNC_DIO
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_ASYNC_DIO);
#endif
#ifdef FUSE_CAP_WRITEBACK_CACHE
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_WRITEBACK_CACHE);
#endif
#ifdef FUSE_CAP_NO_OPEN_SUPPORT
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_NO_OPEN_SUPPORT);
#endif
#ifdef FUSE_CAP_PARALLEL_DIROPS
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_PARALLEL_DIROPS);
#endif
#ifdef FUSE_CAP_POSIX_ACL
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_POSIX_ACL);
#endif
#ifdef FUSE_CAP_HANDLE_KILLPRIV
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_HANDLE_KILLPRIV);
#endif
#ifdef FUSE_CAP_CACHE_SYMLINKS
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_CACHE_SYMLINKS);
#endif
#ifdef FUSE_CAP_NO_OPENDIR_SUPPORT
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_NO_OPENDIR_SUPPORT);
#endif
#ifdef FUSE_CAP_EXPLICIT_INVAL_DATA
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_EXPLICIT_INVAL_DATA);
#endif
#ifdef FUSE_CAP_EXPIRE_ONLY
    CAP_PRINTF(fd, lfs->conn, FUSE_CAP_EXPIRE_ONLY);
#endif
#ifdef FUSE_IOCTL_COMPAT
    CAP_PRINTF(fd, lfs->conn, FUSE_IOCTL_COMPAT);
#endif
    fprintf(fd, "\n");

}

//*************************************************************************
// lio_fuse_info_fn - Signal handler to dump info
//*************************************************************************

void lio_fuse_info_fn(void *arg, FILE *fd)
{
    lio_fuse_t *lfs = arg;
    char ppbuf[100];
    int n;

    fprintf(fd, "---------------------------------- LFS config start --------------------------------------------\n");
    fprintf(fd, "[%s]\n", lfs->lfs_section);
    fprintf(fd, "mount_point = %s\n", lfs->mount_point);
    fprintf(fd, "enable_osaz_acl_mappings = %d\n", lfs->enable_osaz_acl_mappings);
    fprintf(fd, "enable_copy_file_range = %d\n", lfs->enable_copy_file_range);
    fprintf(fd, "fs_checks_acls = %d  # Should only be 0 if running lio_fuse since the kernel handles ACL checking\n", lfs->fs_checks_acls);
    fprintf(fd, "no_cache_stat_if_file = %d\n", lfs->no_cache_stat_if_file);
    if (lfs->enable_flock) {
        fprintf(fd, "# flock() is ENABLED\n");
    } else {
        fprintf(fd, "# flock() is DISABLED\n");
    }
    if (lfs->enable_copy_file_range) {
        fprintf(fd, "# copy_file_range() is ENABLED\n");
    } else {
        fprintf(fd, "# copy_file_range() is DISABLED\n");
    }
    fprintf(fd, "max_write = %s\n", tbx_stk_pretty_print_double_with_scale(1024, lfs->conn->max_write, ppbuf));
#ifdef HAS_FUSE3
    fprintf(fd, "max_read = %s\n", tbx_stk_pretty_print_double_with_scale(1024, lfs->conn->max_read, ppbuf));
    if (lfs->fuse_cfg) {
        fprintf(fd, "use_ino = %d\n", lfs->fuse_cfg->use_ino);
    } else {
        fprintf(fd, "# use_ino is disabled since lfs->fuse_cfg = NULL\n");
    }
#endif
    fprintf(fd, "max_readahead = %s\n", tbx_stk_pretty_print_double_with_scale(1024, lfs->conn->max_readahead, ppbuf));
    fprintf(fd, "max_background = %d\n", lfs->conn->max_background);
    fprintf(fd, "congestion_threshold = %d\n", lfs->conn->congestion_threshold);
#ifdef FUSE_CAP_WRITEBACK_CACHE
    fprintf(fd, "enable_writeback_cache = %d\n", CAP_GET_WANT(lfs->conn, FUSE_CAP_WRITEBACK_CACHE));
#endif
    fprintf(fd, "enable_pending_delete_relocate = %d\n", lfs->enable_pending_delete_relocate);
    fprintf(fd, "pending_delete_prefix = %s\n", lfs->pending_delete_prefix);
    n = tbx_atomic_get(lfs->n_pending_delete);
    fprintf(fd, "n_pending_delete = %d\n", n);
#ifdef HAS_FUSE3
    if (lfs->hl) fprintf(fd, "hardlink_inodes_tracked = %d\n", (int)tbx_atomic_get(lfs->hl->n_inodes));
#endif
    fprintf(fd, "use_lowlevel_api = %d\n", lfs->use_lowlevel_api);
    if (lfs->use_lowlevel_api) lfs_ll_print_fuse_info(arg, fd);
    fprintf(fd, "\n");

    lio_fuse_cap_info(arg, fd);
}

//*************************************************************************
//  lio_fuse_init - Creates a lowlevel fuse handle for use
//     Note that this function should be called by FUSE and the return value of this function
//     overwrites the .private_data field of the fuse context. This function returns the
//     lio fuse handle (lio_fuse_t *lfs) on success and NULL on failure.
//
//     This function calls lio_init(...) itself, no need to call it beforehand.
//
//*************************************************************************

void *lfs_init_real(struct fuse_config *fuse_cfg, struct fuse_conn_info *conn, lio_fuse_init_args_t *init_args)
{
    lio_fuse_t *lfs;
    char *section =  "lfs";
    ex_off_t n;
    int err;

    lio_init(&init_args->lio_argc, &init_args->lio_argv); //This sets the global lio_gc, it also uses a reference count to safely handle extra calls to init
    init_args->lc = lio_gc;

    log_printf(15, "START mount=%s\n", init_args->mount_point);

    //** See if we need to change the CWD
    if (init_args->lio_argc > 1) {
        if (strcmp(init_args->lio_argv[1], "-C") == 0) {
            if (chdir(init_args->lio_argv[2]) != 0) {
                fprintf(stderr, "ERROR setting CWD=%s.  errno=%d\n", init_args->lio_argv[2], errno);
                log_printf(0, "ERROR setting CWD=%s.  errno=%d\n", init_args->lio_argv[2], errno);
            } else {
                log_printf(0, "Setting CWD=%s\n", init_args->lio_argv[2]);
            }
        }
    }

    tbx_type_malloc_clear(lfs, lio_fuse_t, 1);

    lfs->fuse_cfg = fuse_cfg;  //** Can be NULL
    lfs->lc = init_args->lc;
    lfs->conn = conn;
    lfs->lfs_section = tbx_stk_strdup(section);
    lfs->mount_point = tbx_stk_strdup(init_args->mount_point);
    lfs->mount_point_len = strlen(init_args->mount_point);

    //** Most of the heavy lifting is done in the filesystem object
    lfs->fs = lio_fs_create(lfs->lc->ifd, section, lfs->lc, getuid(), getgid());
    lio_fs_real_paths_set(lfs->fs, 1);  //** The kernel's already resolved any symlinks
    lfs->fs_checks_acls = tbx_inip_get_integer(lfs->lc->ifd, section, "fs_checks_acls", 1);
    lfs->enable_osaz_acl_mappings = tbx_inip_get_integer(lfs->lc->ifd, section, "enable_osaz_acl_mappings", 0);
    lfs->no_cache_stat_if_file = tbx_inip_get_integer(lfs->lc->ifd, section, "no_cache_stat_if_file", 1);
    lfs->enable_flock = (lfs_fops.flock == NULL) ? 0 : 1;
    lfs->enable_copy_file_range = (lfs_fops.copy_file_range == NULL) ? 0 : 1;

#ifdef FUSE_CAP_WRITEBACK_CACHE
    n = tbx_inip_get_integer(lfs->lc->ifd, section, "enable_writeback_cache", 0);
    if (n == 1) {
        if (CAP_GET_CAPABLE(conn,FUSE_CAP_WRITEBACK_CACHE)) {
            CAP_SET_WANT(conn, FUSE_CAP_WRITEBACK_CACHE); //** Enable writeback cache
        } else {
            log_printf(0, "WARNING: FUSE_CAP_WRITEBACK_CACHE not supported by the kernel but requested!\n");
            fprintf(stderr, "WARNING: FUSE_CAP_WRITEBACK_CACHE not supported by the kernel but requested!\n");
        }
    }
#endif
#ifdef FUSE_CAP_POSIX_ACL
    if (lfs->enable_osaz_acl_mappings) {
        if (CAP_GET_CAPABLE(conn, FUSE_CAP_POSIX_ACL)) {
            CAP_SET_WANT(conn, FUSE_CAP_POSIX_ACL);  //** enable POSIX ACLs
        } else {
            log_printf(0, "WARNING: FUSE_CAP_POSIX_ACL not supported by the kernel but requested!\n");
            fprintf(stderr, "WARNING: FUSE_CAP_POSIX_ACL not supported by the kernel but requested!\n");
        }
    }
#endif

    n = tbx_inip_get_integer(lfs->lc->ifd, section, "max_write", -1);
    if (n > -1) conn->max_write = n;
    n = tbx_inip_get_integer(lfs->lc->ifd, section, "congestion_threshold", -1);
    if (n > -1) conn->congestion_threshold = n;
    n = tbx_inip_get_integer(lfs->lc->ifd, section, "max_background", -1);
    if (n > -1) conn->max_background = n;

#ifdef HAS_FUSE3
    n = tbx_inip_get_integer(lfs->lc->ifd, section, "max_read", -1);
    if (n > -1) conn->max_read = n;

    if (lfs->fuse_cfg) lfs->fuse_cfg->use_ino = tbx_inip_get_integer(lfs->lc->ifd, section, "use_ino", 0);
#endif
    n = tbx_inip_get_integer(lfs->lc->ifd, section, "max_readahead", -1);
    if (n > -1) conn->max_readahead = n;

    tbx_apr_pool_create(&(lfs->mpool), NULL);

    //** Get the pending_delete info and set it up
    lfs->enable_pending_delete_relocate = tbx_inip_get_integer(lfs->lc->ifd, section, "enable_pending_delete_relocate", 1);
    lfs->pending_delete_prefix = tbx_inip_get_string(lfs->lc->ifd, section, "pending_delete_prefix", "/.lfs");
    lfs->pending_delete_prefix_len = strlen(lfs->pending_delete_prefix);
    apr_thread_mutex_create(&(lfs->lock), APR_THREAD_MUTEX_DEFAULT, lfs->mpool);
    lfs->pending_delete_table = apr_hash_make(lfs->mpool);
    if (lfs->enable_pending_delete_relocate) {
        if (lio_exists(lfs->lc, lfs->lc->creds, lfs->pending_delete_prefix) == 0) {
            err = lio_fs_mkdir(lfs->fs, NULL, lfs->pending_delete_prefix, 0);
            if (err != 0) {
                fprintf(stderr, "ERROR: err=%d Unable to make pending_delete directory: %s\n", err, lfs->pending_delete_prefix);
                log_printf(0, "ERROR: err=%d Unable to make pending_delete directory: %s\n", err, lfs->pending_delete_prefix);
                notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "ERROR: err=%d Unable to make pending_delete directory: %s\n", err, lfs->pending_delete_prefix);
                exit(1);
            }
        }
    }

    //** Get the default host ID for opens
    char hostname[1024];
    apr_gethostname(hostname, sizeof(hostname), lfs->mpool);
    lfs->id = tbx_stk_strdup(hostname);

    // TODO: find a cleaner way to get fops here
    //lfs->fops = ctx->fuse->fuse_fs->op;
    lfs->fops = lfs_fops;

    tbx_siginfo_handler_add(SIGUSR1, lio_fuse_info_fn, lfs);

    log_printf(15, "END\n");
    return(lfs); //
}

//** See macro for actual definition
LFS_INIT()
{
    struct fuse_config *fuse_cfg = NULL;
    lio_fuse_init_args_t *init_args;
    struct fuse_context *ctx;
    lio_fuse_t *lfs;

#ifdef HAS_FUSE3
    fuse_cfg = cfg;   //** Pass in the FUSE config if available
#endif

    ctx = fuse_get_context();
    init_args = (lio_fuse_init_args_t*)ctx->private_data;

    lfs = lfs_init_real(fuse_cfg, conn,init_args);

#ifdef HAS_FUSE3
    if (lfs && cfg) lfs->hl = lfs_hl_create(ctx->fuse, cfg->attr_timeout);
#endif

    return(lfs);
}

//*************************************************************************
// lfs_destroy - Destroy a fuse object
//
//    (handles shuting down lio as appropriate, no need to call lio_shutdown() externally)
//
//*************************************************************************

void lfs_destroy(void *private_data)
{
    lio_fuse_t *lfs;

    log_printf(0, "shutting down\n");
    tbx_log_flush();

    lfs = (lio_fuse_t*)private_data;
    if (lfs == NULL) {
        log_printf(0,"lio_fuse_destroy: Error, the lfs handle is null, unable to shutdown cleanly. Perhaps lfs creation failed?");
        return;
    }

    tbx_siginfo_handler_remove(SIGUSR1, lio_fuse_info_fn, lfs);

#ifdef HAS_FUSE3
    if (lfs->hl) lfs_hl_destroy(lfs->hl);
#endif

    lio_fs_destroy(lfs->fs);  //** Destroy the file system handler

    lfs_pending_delete_destroy(lfs);

    //** Clean up everything else
    if (lfs->lfs_section) tbx_free(lfs->lfs_section);
    if (lfs->id) tbx_free(lfs->id);
    tbx_free(lfs->mount_point);
    tbx_apr_pool_destroy(lfs->mpool);
    tbx_free(lfs);

    lio_shutdown(); // Reference counting in this function protects against shutdown if lio is still in use elsewhere
}

//********************************************************
// Here's the FUSE operatsions structure
//********************************************************

struct fuse_operations lfs_fops = { //All lfs instances should use the same functions so statically initialize
    .init = lfs_init,
    .destroy = lfs_destroy,

    .opendir = lfs_opendir,
    .releasedir = lfs_closedir,
    .readdir = lfs_readdir,
#ifdef HAS_FUSE3
    .truncate = lfs_ftruncate,
    .getattr = lfs_stat,
    .utimens = lfs_utimens,
    .rename = lfs_rename,
#if FUSE_MINOR_VERSION > 4
    .copy_file_range = lfs_copy_file_range,
#endif
#else
    .truncate = lfs_truncate,
    .ftruncate = lfs_ftruncate,
    .getattr = lfs_stat2,
    .utimens = lfs_utimens2,
    .rename = lfs_rename2,
#endif
    .chmod = lfs_chmod,
    .chown = lfs_chown,
    .mknod = lfs_mknod,
    .mkdir = lfs_mkdir,
    .unlink = lfs_unlink,
    .rmdir = lfs_rmdir,
    .flock = lfs_flock,
    .open = lfs_open,
    .release = lfs_release,
    .read = lfs_read,
    .write = lfs_write,
    .flush = lfs_flush,
    .fsync = lfs_fsync,
    .link = lfs_hardlink,
    .readlink = lfs_readlink,
    .symlink = lfs_symlink,
    .statfs = lfs_statvfs,

#ifdef HAVE_XATTR
    .listxattr = lfs_listxattr,
    .getxattr = lfs_getxattr,
    .setxattr = lfs_setxattr,
    .removexattr = lfs_removexattr,
#endif
};

