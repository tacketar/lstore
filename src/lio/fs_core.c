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

//******************************************************************************
//
//  fs_core provides the core logic for implementing a file system type interface
//  It's deisgned to be foundation for the FUSE library and other 3rd party APIs
//  providing similar functionality.
//
//  NOTE: It assumes all paths are LIO relative so any mount prefix should be
//        removed before being passed in.  There are just a handful of calls
//        that require need further filename processing and all relate to
//        absolute symbolic link paths.  The API calls needing further processing
//        are: lio_fs_stat, lio_fs_readlink, lio_fs_symlink, lio_fs_readdir
//
//        lio_fs_stat, lio_fs_readlink, and lio_fs_readdir all need to have the
//        symlink that's returned checked if it's an absolute path.  If so the
//        the mount point needs to be prepended and additionally for lio_fs_stat
//        the stat.st_size needs to include the new prepended link.
//
//        lio_fs_symlink needs to have the mount point removed if it's an
//        absolute path.
//
//******************************************************************************

#define _log_module_index 212

#include "config.h"

#include <sys/types.h>
#include <sys/acl.h>

#include <openssl/md5.h>
#include <tbx/chksum.h>

#include <apr_hash.h>
#include <apr_network_io.h>
#include <tbx/apr_pool_wrapper.h>
#include <apr_thread_mutex.h>
#include <apr_time.h>
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <gop/gop.h>
#include <gop/mq.h>
#include <grp.h>
#include <limits.h>
#include <lio/visibility.h>
#include <lio/fs.h>
#include <lio/segment.h>
#include <pwd.h>
#include <stdint.h>
#include <stdio.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/fsuid.h>
#include <tbx/apr_wrapper.h>
#include <tbx/append_printf.h>
#include <tbx/atomic_counter.h>
#include <tbx/assert_result.h>
#include <tbx/iniparse.h>
#include <tbx/log.h>
#include <tbx/lio_monitor.h>
#include <tbx/io.h>
#include <tbx/random.h>
#include <tbx/siginfo.h>
#include <tbx/stack.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
#include <tbx/que.h>
#include <time.h>
#include <unistd.h>
#include <zlib.h>

#include "blacklist.h"
#include "osaz/fake.h"
#include "cache.h"
#include "ex3.h"
#include "ex3/types.h"
#include "ex3/system.h"
#include "lio.h"
#include "misc_stats.h"
#include "os.h"
#include "rs.h"

#if defined(HAVE_SYS_XATTR_H)
#include <sys/xattr.h>
#elif defined(HAVE_ATTR_XATTR_H)
#include <attr/xattr.h>
#endif

lio_file_handle_t *_lio_get_file_handle(lio_config_t *lc, ex_id_t ino);
void _lio_file_handle_set_fname(lio_file_handle_t *fh, const char *fname);

//#define fs_lock(fs)  log_printf(0, "fs_lock\n"); tbx_log_flush(); apr_thread_mutex_lock((fs)->lock)
//#define fs_unlock(fs) log_printf(0, "fs_unlock\n");  tbx_log_flush(); apr_thread_mutex_unlock((fs)->lock)
#define fs_lock(fs)    apr_thread_mutex_lock((fs)->lock)
#define fs_unlock(fs)  apr_thread_mutex_unlock((fs)->lock)

#define LIO_FS_TAPE_ATTR "system.tape"

static tbx_atomic_int_t _fs_atomic_counter = 0;

#define NOTIFY_LOG

// Original macros
#ifndef NOTIFY_LOG
#define FS_MON_OBJ_CREATE(fmt, ...) tbx_mon_object_t mo; \
                               tbx_monitor_obj_create(tbx_monitor_object_fill(&mo, MON_INDEX_FS, tbx_atomic_counter(&_fs_atomic_counter)), fmt, __VA_ARGS__); \
                               tbx_monitor_thread_group(&mo, MON_MY_THREAD)
#define FS_MON_OBJ_CREATE_IRATE(size, ...) tbx_mon_object_t mo; \
                               tbx_monitor_obj_create_irate(tbx_monitor_object_fill(&mo, MON_INDEX_FS, tbx_atomic_counter(&_fs_atomic_counter)), size, __VA_ARGS__); \
                               tbx_monitor_thread_group(&mo, MON_MY_THREAD)
#define FS_MON_OBJ_DESTROY() tbx_monitor_thread_ungroup(&mo, MON_MY_THREAD); tbx_monitor_obj_destroy(&mo)
#define FS_MON_OBJ_MESSAGE(...) tbx_monitor_obj_message(&mo, __VA_ARGS__)
#define FS_MON_OBJ_DESTROY_MESSAGE(...) tbx_monitor_thread_ungroup(&mo, MON_MY_THREAD); tbx_monitor_obj_destroy_message(&mo, __VA_ARGS__)
#define FS_MON_OBJ_MESSAGE_ERROR(...) FS_MON_OBJ_MESSAGE(...)
#define FS_MON_OBJ_DESTROY_MESSAGE_ERROR(...) FS_MON_OBJ_DESTROY_MESSAGE(...)

// New macros
#else
#define FS_MON_OBJ_CREATE(...) tbx_mon_object_t mo; \
                               char _fs_label[OS_PATH_MAX]; \
                               snprintf(_fs_label, OS_PATH_MAX, __VA_ARGS__); \
                               tbx_monitor_obj_create(tbx_monitor_object_fill(&mo, MON_INDEX_FS, tbx_atomic_counter(&_fs_atomic_counter)), _fs_label); \
                               tbx_monitor_thread_group(&mo, MON_MY_THREAD)
#define FS_MON_OBJ_CREATE_IRATE(size, ...) tbx_mon_object_t mo; \
                               char _fs_label[OS_PATH_MAX]; \
                               snprintf(_fs_label, OS_PATH_MAX, __VA_ARGS__); \
                               tbx_monitor_obj_create_irate(tbx_monitor_object_fill(&mo, MON_INDEX_FS, tbx_atomic_counter(&_fs_atomic_counter)), size, "%s", _fs_label); \
                               tbx_monitor_thread_group(&mo, MON_MY_THREAD)
#define FS_MON_OBJ_DESTROY() tbx_monitor_thread_ungroup(&mo, MON_MY_THREAD); tbx_monitor_obj_destroy(&mo)
#define FS_MON_OBJ_MESSAGE(...) tbx_monitor_obj_message(&mo, __VA_ARGS__)
#define FS_MON_OBJ_DESTROY_MESSAGE(...) tbx_monitor_thread_ungroup(&mo, MON_MY_THREAD); tbx_monitor_obj_destroy_message(&mo, __VA_ARGS__)
#define FS_MON_OBJ_MESSAGE_ERROR(...) tbx_monitor_obj_message(&mo, __VA_ARGS__); notify_monitor_printf(fs->lc->notify, 1, fs->lc->creds, "fsid=" LU " label=%s -- ", mo.id, _fs_label, __VA_ARGS__);
#define FS_MON_OBJ_DESTROY_MESSAGE_ERROR(...) tbx_monitor_thread_ungroup(&mo, MON_MY_THREAD); tbx_monitor_obj_destroy_message(&mo, __VA_ARGS__); notify_monitor_printf(fs->lc->notify, 1, fs->lc->creds, "fsid=" LU " label=%s -- ", mo.id, _fs_label, __VA_ARGS__);

#endif

#define _inode_key_size_core 8
#define _inode_key_size_security 11
#define _inode_key_os_realpath_index 7

//** NOTE: lio_fs_stat uses the array just for the system.inode which it assumes is stored in the 1st slot. Any changes need to be coordinated with the lio_stat calls!!!!
static char *_inode_keys[] = { "system.inode", "system.modify_data", "system.modify_attr", "system.exnode.size", "os.type", "os.link_count", "os.link",  "os.realpath", "system.posix_acl_default", "security.selinux", "system.posix_acl_access" };

#define _tape_key_size  2
static char *_tape_keys[] = { "system.owner", "system.exnode" };

typedef struct {
    char *dentry;
    int ftype;
    struct stat stat;
} fs_dir_entry_t;

typedef struct {
    char *fname;
    char *prev_fname;  //** Name before it was moved
    ex_id_t sid;
    int ref_count;
    int remove_on_close;
    int ftype;
    int special;
    int move_count;  //** Number of moves in progress.  It can't be closed until they finish since the name is changing
}  fs_open_file_t;

typedef struct {  //** This is the que structure for prefetching
    char *dentry;
    char *symlink;
    int ftype;
    struct stat stat;
} fs_dentry_stat_t;

#define INODE_MAX_ATTRS 32
struct lio_fs_dir_iter_t {
    lio_fs_t *fs;
    os_object_iter_t *it;
    lio_os_regex_table_t *path_regex;
    apr_pool_t *mpool;
    apr_thread_t *worker_thread;
    tbx_que_t *pipe;
    char *val[INODE_MAX_ATTRS];
    int v_size[INODE_MAX_ATTRS];
    char *dot_path;
    char *dotdot_path;
    fs_dir_entry_t dot_de;
    fs_dir_entry_t dotdot_de;
    tbx_mon_object_t mo;
    int state;
    int stat_symlink;
    int iter_err;  //** Set by the readdir thread if the listing failed
};

#define UG_GLOBAL 0
#define UG_UID    1
#define UG_FSUID  2

//** This is the 1-liner to relase the creds if not local
#define _fs_release_ug(fs, ug_used, ug_local) if ((ug_used) == (ug_local)) osaz_ug_hint_release(fs->osaz, fs->lc->creds, ug_used)

char *_ug_mode_string[] = { "global", "uid", "fsuid" };

#define FS_SLOT_FOPEN         0
#define FS_SLOT_FCLOSE        1
#define FS_SLOT_OPENDIR       2
#define FS_SLOT_CLOSEDIR      3
#define FS_SLOT_READDIR       4
#define FS_SLOT_BG_READDIR    5
#define FS_SLOT_STAT          6
#define FS_SLOT_CHOWN         7
#define FS_SLOT_CHMOD         8
#define FS_SLOT_FLOCK         9
#define FS_SLOT_MKDIR        10
#define FS_SLOT_RMDIR        11
#define FS_SLOT_RENAME       12
#define FS_SLOT_REMOVE       13
#define FS_SLOT_CREATE       14
#define FS_SLOT_GETXATTR     15
#define FS_SLOT_SETXATTR     16
#define FS_SLOT_RMXATTR      17
#define FS_SLOT_LISTXATTR    18
#define FS_SLOT_SYMLINK      19
#define FS_SLOT_HARDLINK     20
#define FS_SLOT_FLUSH        21
#define FS_SLOT_TRUNCATE     22
#define FS_SLOT_FREAD_OPS    23
#define FS_SLOT_FWRITE_OPS   24
#define FS_SLOT_FREAD_BYTES  25
#define FS_SLOT_FWRITE_BYTES 26
#define FS_SLOT_IO_DT        27
#define FS_SLOT_SIZE         28

static char *_fs_stat_name[] = { "FOPEN", "FCLOSE", "OPENDIR", "CLOSEDIR", "READDIR", "BG_READDIR", "STAT", "CHOWN",
     "CHMOD", "FLOCK", "MKDIR", "RMDIR", "RENAME", "REMOVE", "CREATE", "GETXATTR", "SETXATTR", "RMXATTR", "LISTXATTR",
     "SYMLINK", "HARDLINK", "FLUSH", "TRUNCATE", "FREAD_OPS", "FWRITE_OPS", "FREAD_SIZE", "FWRITE_SIZE", "R/W TIME" };

typedef struct {
    tbx_stats_t op[FS_SLOT_SIZE];
} fs_stats_t;

struct lio_fs_t {
    int enable_tape;
    int enable_osaz_acl_mappings;
    int enable_osaz_secondary_gids;
    int enable_nfs4;
    int enable_fuse_hacks;
    int enable_internal_lock_mode;     //** 0=no persistent locking, 1=Use normal R/W locks, 2=Just use R locks for tracking
    int fs_checks_acls;                //** For LFS the kernel can do all the perm checking
    int osaz_allows_all;               //** The AuthZ is the fake one so every check passes
    int internal_locks_max_wait;
    int user_locks_max_wait;
    int xattr_error_for_hard_errors;
    int ug_mode;
    int shutdown;
    int n_merge;
    int enable_security_attr_checks;
    int _inode_key_size;
    int acl_key_start;   //** Index in stat_keys of the attributes the OSAZ added
    int enable_fifo;
    int enable_socket;
    int readdir_prefetch_size;
    int chown_errno;               //** Currently chown isn't supported on the client so this controls what to do
    int real_paths;                //** All the paths have already had their symlinks resolved, see lio_fs_real_paths_set()
    ex_off_t copy_bufsize;
    lio_config_t *lc;
    apr_pool_t *mpool;
    apr_thread_mutex_t *lock;
    apr_hash_t *open_files;
    tbx_stack_t *moving;   //** Paths being moved or removed
    tbx_stack_t *busy;     //** Files being opened or closed
    char *pending_delete_prefix;
    int pending_delete_prefix_len;
    char *id;
    lio_segment_rw_hints_t *rw_hints;
    lio_os_authz_t *osaz;
    char *authz_section;
    char *fs_section;
    char *rw_lock_attr_string;
    char **stat_keys;
    int n_stat_keys;  //FIXME
    regex_t rw_lock_attr_regex;
    lio_os_authz_local_t ug;
    fs_stats_t stats;
};

//*************************************************************************
// fs OSAZ Wrapper routines.  Basically they just force getting the
//    realpath before passing to the OSAZ
//*************************************************************************

void fs_osaz_attr_filter_apply(lio_fs_t *fs, const char *key, int mode, char **value, int *len, osaz_attr_filter_t filter)
{
    void *v_out;
    int len_out;

    if (filter == NULL) return;

    filter(fs->osaz, (char *)key, mode, *value, *len, &v_out, &len_out);
    tbx_free(*value);
    *value = v_out;
    *len = len_out;
    return;
}

//***********************************************************************

void lio_fs_hint_release(lio_fs_t *fs, lio_os_authz_local_t *ug)
{
    osaz_ug_hint_release(fs->osaz, fs->lc->creds, ug);
}

//***********************************************************************

void lio_fs_fill_os_authz_local(lio_fs_t *fs, lio_os_authz_local_t *ug, uid_t uid, gid_t gid)
{
    struct passwd pwd;
    struct passwd *result;
    char buf[32*1024];
    int blen = sizeof(buf);

    ug->valid_guids = 1;
    ug->uid = uid; //** This is needed for checking for a hint
    ug->n_gid = 1;
    ug->gid[0] = gid;

    log_printf(10, "uid=%d gid=%d\n", uid, gid);

    //** check if we just want to use the primary GID
    if (fs->enable_osaz_secondary_gids == 0) {
oops:
        ug->gid[0] = gid; ug->n_gid = 1;

        //** See if we've already done the mapping
        if (osaz_ug_hint_get(fs->osaz, fs->lc->creds, ug) == 0) return;
        osaz_ug_hint_set(fs->osaz, fs->lc->creds, ug);  //** Make the hint
        return;
    }

    //** See if we've already done the mapping.  The GIDs are all the groups the user's in, so they're the same for any
    //** caller with the UID.  n_gid=0 says to use the hint's GIDs whatever the caller's GID is
    ug->n_gid = 0;
    if (osaz_ug_hint_get(fs->osaz, fs->lc->creds, ug) == 0) return;

    //** If we made it here then no hint exists so we have to make it
    //** we're using the all the groups the user is a member of
    if ((getpwuid_r(uid, &pwd, buf, blen, &result) != 0) || (result == NULL)) {
        goto oops;  //** Buffer was to small or the UID wasn't found so do the fallback
    }
    ug->n_gid = OS_AUTHZ_MAX_GID;
    if (getgrouplist(result->pw_name, result->pw_gid, ug->gid, &(ug->n_gid)) < 0) {
        goto oops;
    }
    osaz_ug_hint_set(fs->osaz, fs->lc->creds, ug);  //** Make the hint
}

//***********************************************************************

lio_os_authz_local_t *lio_fs_new_os_authz_local(lio_fs_t *fs, uid_t uid, gid_t gid)
{
    lio_os_authz_local_t *ug;

    tbx_type_malloc_clear(ug, lio_os_authz_local_t, 1);
    lio_fs_fill_os_authz_local(fs, ug, uid, gid);
    return(ug);
}

//***********************************************************************

void lio_fs_destroy_os_authz_local(lio_fs_t *fs, lio_os_authz_local_t *ug)
{
    if (ug) tbx_free(ug);
}

//***********************************************************************

lio_os_authz_local_t *_fs_get_ug(lio_fs_t *fs, lio_os_authz_local_t *my_ug, lio_os_authz_local_t *dummy_ug)
{
    gid_t fsuid;

    if (my_ug) return(my_ug);

    switch (fs->ug_mode) {
    case UG_GLOBAL:
        lio_fs_fill_os_authz_local(fs, dummy_ug, fs->ug.uid, fs->ug.gid[0]);
        break;
    case UG_UID:
        lio_fs_fill_os_authz_local(fs, dummy_ug, getuid(), getgid());
        break;
    case UG_FSUID:
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-result"
        fsuid = setfsuid(-1); setfsuid(fsuid);
#pragma GCC diagnostic pop
        lio_fs_fill_os_authz_local(fs, dummy_ug, fsuid, getgid());
        break;
    }
    return(dummy_ug);
}


//***********************************************************************

int lio_fs_realpath(lio_fs_t *fs, const char *path, char *realpath)
{
    int err, v_size;

    v_size = OS_PATH_MAX;
    err = lio_getattr(fs->lc, fs->lc->creds, (char *)path, fs->id, "os.realpath", (void **)&realpath, &v_size);
    if (err != OP_STATE_SUCCESS) {
        return(-ENOATTR);
    }

    return(0);
}

//***********************************************************************
// lio_fs_real_paths_set - Controls if we need to resolve any symlinks in the paths.
//     If they've already been resolved, for example by the kernel with FUSE, then
//     we can skip the extra calls to the LServer.
//***********************************************************************

void lio_fs_real_paths_set(lio_fs_t *fs, int state)
{
    fs->real_paths = state;
}

//***********************************************************************
// fs_real_path - Returns the path with all the symlinks resolved.  The file itself
//     doesn't have to exist.  If the path can't be resolved NULL is returned.
//
//     NOTE: The returned path should be freed
//***********************************************************************

char *fs_real_path(lio_fs_t *fs, const char *path)
{
    char rpath[OS_PATH_MAX];

    if (fs->real_paths) return(tbx_stk_strdup(path));
    if (lio_realpath(fs->lc, fs->lc->creds, path, rpath) != 0) return(NULL);

    return(tbx_stk_strdup(rpath));
}

//***********************************************************************
// fs_real_name - Returns the name with all the symlinked directories resolved.
//     Unlike fs_real_path() if the object itself is a symlink it's left alone.
//     If the directory can't be resolved the original name is returned.
//
//     NOTE: The returned name should be freed
//***********************************************************************

char *fs_real_name(lio_fs_t *fs, const char *fname)
{
    char rpath[OS_PATH_MAX];
    char *dir, *file, *name;
    int n;

    if (fs->real_paths) return(tbx_stk_strdup(fname));

    name = NULL;
    lio_os_path_split(fname, &dir, &file);
    if ((file) && (file[0] != '\0') && (strcmp(file, "/") != 0) && (strcmp(file, ".") != 0) && (strcmp(file, "..") != 0)) {
        if (lio_realpath(fs->lc, fs->lc->creds, dir, rpath) == 0) {
            if (strcmp(rpath, "/") == 0) rpath[0] = '\0';
            n = strlen(rpath) + 1 + strlen(file) + 1;
            tbx_type_malloc(name, char, n);
            snprintf(name, n, "%s/%s", rpath, file);
        }
    }
    if (dir) tbx_free(dir);
    if (file) tbx_free(file);

    return((name) ? name : tbx_stk_strdup(fname));
}

//***********************************************************************
// fs_open_ftype - Returns the file type if it's open using the name and 0 otherwise
//***********************************************************************

int fs_open_ftype(lio_fs_t *fs, const char *path)
{
    fs_open_file_t *fop;
    int ftype = 0;

    fs_lock(fs);
    fop = apr_hash_get(fs->open_files, path, APR_HASH_KEY_STRING);
    if (fop) ftype = fop->ftype;
    fs_unlock(fs);

    return(ftype);
}

//***********************************************************************

int lio_fs_is_open(lio_fs_t *fs, const char *path)
{
    char *rname;
    int ftype;

    ftype = fs_open_ftype(fs, path);
    if (ftype == 0) {  //** The open files are tracked by their real names so try that
        rname = fs_real_path(fs, path);
        if (rname) {
            ftype = fs_open_ftype(fs, rname);
            tbx_free(rname);
        }
    }

    return(ftype);
}

//***********************************************************************

int lio_fs_exists(lio_fs_t *fs, const char *path)
{
    int ftype;

    //** If it's open we know it exists and it's ftype already
    ftype = fs_open_ftype(fs, path);
    if (ftype != 0) return(ftype);

    return(lio_exists(fs->lc, fs->lc->creds, (char *)path));
}


//***********************************************************************
// The path ACL checks.  The path ACLs go by path, so a symlink's own path would give whatever access its directory
// has.  A link in a directory we can write, to a file we can only read, would then open it for writing.  So it's
// where the path leads that's checked, its realpath, like the server does.  What's done to the link itself, like
// lstat(), readlink() or removing it, checks the link's own entry instead: its directory's realpath and its name.
//***********************************************************************

//***********************************************************************
// _fs_entry_path - Stores the path's own entry in epath.  A symlink at the end isn't followed but any in the
//   directories are.  It's fs_real_name() for the ACL checks, which can't fall back to the name given.
//   Returns 0, or -1 if it can't be resolved.
//***********************************************************************

static int _fs_entry_path(lio_fs_t *fs, const char *path, char *epath)
{
    char rdir[OS_PATH_MAX];
    char *dir, *file;
    int err;

    if (fs->real_paths) {  //** They've already been resolved
        snprintf(epath, OS_PATH_MAX, "%s", path);
        return(0);
    }

    dir = file = NULL;
    lio_os_path_split(path, &dir, &file);
    if ((file == NULL) || (file[0] == '\0') || (strcmp(file, "/") == 0) || (strcmp(file, ".") == 0) || (strcmp(file, "..") == 0)) {
        err = lio_fs_realpath(fs, path, epath);  //** It's a directory so there's no link to stop at
    } else {
        err = lio_realpath(fs->lc, fs->lc->creds, dir, rdir);
        if (err == 0) snprintf(epath, OS_PATH_MAX, "%s/%s", (strcmp(rdir, "/") == 0) ? "" : rdir, file);
    }
    if (dir) tbx_free(dir);
    if (file) tbx_free(file);

    return((err == 0) ? 0 : -1);
}

//***********************************************************************
// fs_osaz_link_access - Checks access to the path itself.  If it's a symlink it's not followed.  See above
//***********************************************************************

static int fs_osaz_link_access(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *path, int mode)
{
    char epath[OS_PATH_MAX];
    lio_os_authz_local_t dug, *ug_used;
    int err;

    if (fs->fs_checks_acls == 0) return(2);

    if (_fs_entry_path(fs, path, epath) != 0) return(0);

    ug_used = _fs_get_ug(fs, ug, &dug);
    err = osaz_object_access(fs->osaz, fs->lc->creds, ug_used, epath, mode);
    _fs_release_ug(fs, ug_used, &dug);
    return(err);
}

//***********************************************************************

int fs_osaz_object_create(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *path)
{
    char realpath[OS_PATH_MAX];
    char *parent_dir, *file;
    lio_os_authz_local_t dug, *ug_used;
    int err;

    if (fs->fs_checks_acls == 0) return(1);

    //** The object shouldn't exist so make sure we can access the parent
    lio_os_path_split(path, &parent_dir, &file);
    if (file) tbx_free(file);

    if (lio_fs_realpath(fs, parent_dir, realpath) != 0) {
        if (parent_dir) tbx_free(parent_dir);
        return(0);
    }
    if (parent_dir) tbx_free(parent_dir);

    ug_used = _fs_get_ug(fs, ug, &dug);
    err = osaz_object_create(fs->osaz, fs->lc->creds, ug_used, realpath);
    _fs_release_ug(fs, ug_used, &dug);
    return(err);
}

//***********************************************************************

int fs_osaz_object_remove(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *path)
{
    char realpath[OS_PATH_MAX];
    lio_os_authz_local_t dug, *ug_used;
    int err;

    if (fs->fs_checks_acls == 0) return(2);

    if (lio_fs_realpath(fs, path, realpath) != 0) return(0);  //** It's not there
    if (_fs_entry_path(fs, path, realpath) != 0) return(0);    //** It's the link that's removed, not what it points to

    ug_used = _fs_get_ug(fs, ug, &dug);
    err = osaz_object_remove(fs->osaz, fs->lc->creds, ug_used, realpath);
    _fs_release_ug(fs, ug_used, &dug);
    return(err);
}

//***********************************************************************

int fs_osaz_object_access(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *path, int mode)
{
    char realpath[OS_PATH_MAX];
    lio_os_authz_local_t dug, *ug_used;
    int err;

    if (fs->fs_checks_acls == 0) return(2);

    if (lio_fs_realpath(fs, path, realpath) != 0) return(0);

    ug_used = _fs_get_ug(fs, ug, &dug);
    err = osaz_object_access(fs->osaz, fs->lc->creds, ug_used, realpath, mode);  //** Where it leads.  See above
    _fs_release_ug(fs, ug_used, &dug);
    return(err);
}

//***********************************************************************

int fs_osaz_attr_create(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *path, const char *key)
{
    char realpath[OS_PATH_MAX];
    lio_os_authz_local_t dug, *ug_used;
    int err;

    if (fs->fs_checks_acls == 0) return(2);

    if (lio_fs_realpath(fs, path, realpath) != 0) return(0);

    ug_used = _fs_get_ug(fs, ug, &dug);
    err = osaz_attr_create(fs->osaz, fs->lc->creds, ug_used, realpath, key);
    _fs_release_ug(fs, ug_used, &dug);
    return(err);
}

//***********************************************************************

int fs_osaz_attr_remove(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *path, const char *key)
{
    char realpath[OS_PATH_MAX];
    lio_os_authz_local_t dug, *ug_used;
    int err;

    if (fs->fs_checks_acls == 0) return(2);

    if (lio_fs_realpath(fs, path, realpath) != 0) return(0);

    ug_used = _fs_get_ug(fs, ug, &dug);
    err = osaz_attr_remove(fs->osaz, fs->lc->creds, ug_used, realpath, key);
    _fs_release_ug(fs, ug_used, &dug);
    return(err);
}

//***********************************************************************

int fs_osaz_attr_access(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *path, const char *key, int mode, osaz_attr_filter_t *filter)
{
    char realpath[OS_PATH_MAX];
    lio_os_authz_local_t dug, *ug_used;
    int err;

    *filter = NULL;
    if (fs->fs_checks_acls == 0) return(2);

    if (lio_fs_realpath(fs, path, realpath) != 0) return(0);

    ug_used = _fs_get_ug(fs, ug, &dug);
    err = osaz_attr_access(fs->osaz, fs->lc->creds, ug_used, realpath, key, mode, filter);
    _fs_release_ug(fs, ug_used, &dug);
    return(err);
}

//*************************************************************************
// _fs_parse_inode_vals - Parses the inode values received
//   NOTE: All the val[*] strings are free'ed!
//*************************************************************************

int _fs_parse_stat_vals(lio_fs_t *fs, char *fname, struct stat *stat, char **val, int *v_size, char **symlink, int stat_symlink, int get_lock)
{
    char *slink;
    char rpath[OS_PATH_MAX];
    int ftype, i;
    ex_id_t ino;

    //** Do the normal parse
    slink = NULL;
    lio_parse_stat_vals(fname, stat, val, v_size, &slink, &ftype);

    //** Now update the fields based on the requested symlink behavior
    if (slink) {
        if (stat_symlink == 1) {
            stat->st_size = strlen(slink);
            osaz_get_acl(fs->osaz, fs->lc->creds, val, v_size, fname, OS_OBJECT_FILE_FLAG, NULL, 0, &(stat->st_uid), &(stat->st_gid), &(stat->st_mode), 0, NULL);
        } else { //** Get the symlink target values
            ino = 0;
            if (lio_get_symlink_inode(fs->lc, fs->lc->creds, fname, rpath, 1, &ino) == 0) {
                stat->st_ino = ino;

                //** Get the UID/GID from the target
                osaz_get_acl(fs->osaz, fs->lc->creds, val, v_size, rpath, ftype, NULL, 0, &(stat->st_uid), &(stat->st_gid), &(stat->st_mode), 0, NULL);
            } else {
                //** Get the UID/GID from the symlink path
                osaz_get_acl(fs->osaz, fs->lc->creds, val, v_size, fname, ftype, NULL, 0, &(stat->st_uid), &(stat->st_gid), &(stat->st_mode), 0, NULL);
            }
       }
    } else {
        //** Get the UID/GID from the fname
        osaz_get_acl(fs->osaz, fs->lc->creds, val, v_size, fname, ftype, NULL, 0, &(stat->st_uid), &(stat->st_gid), &(stat->st_mode), 0, NULL);
    }

    if (symlink) {
        *symlink = slink;
    } else if (slink) {
        tbx_free(slink);
    }

    //** Free up the extra attributes used to seed the OS cache
    for (i=7; i<fs->_inode_key_size; i++) {
        if (val[i]) {
            tbx_free(val[i]);
            val[i] = NULL;
        }
    }

    //** Size
    if (ftype & OS_OBJECT_DIR_FLAG) return(ftype);  //** No need to update the size on a directory
    if (stat_symlink && (ftype & OS_OBJECT_SYMLINK_FLAG)) return(ftype);  //** No need to update the size if they don't want it

    //** Normal file so see if it's open and if so update the size
    lio_update_stat_open_file_size(fs->lc, stat->st_ino, stat, 1);

    return(ftype);
}

//*************************************************************************
// lio_fs_same_namespace - checks 2 fs structs and returns if they are use
//     the same LStore namespace.  Returns 1 if they are and 0 if they differ
//*************************************************************************

int lio_fs_same_namespace(lio_fs_t *fs1, lio_fs_t *fs2)
{
    int same;

    same = (fs1->lc->uuid == fs2->lc->uuid) ? 1 : 0;
    return(same);
}

//*************************************************************************
// lio_fs_access - Returns if the uid/gid has perms to perform the operation
//*************************************************************************

int lio_fs_access(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, int mode)
{
    int n, os_mode;

    //** See if it's a simple object existence check
    if (mode == F_OK) {
        n = lio_fs_exists(fs, fname);
        return(((n>0) ? 0 : -1));
    }

    //** Got to actually check the perms
    os_mode = 0;
    if (mode & R_OK) os_mode |= OS_MODE_READ_IMMEDIATE;
    if (mode & W_OK) os_mode |= OS_MODE_WRITE_IMMEDIATE;
    n = (os_mode) ? fs_osaz_object_access(fs, ug, fname, os_mode) : 2;
    if (n == 2) {
        if (mode & X_OK) {
           n = lio_fs_exists(fs, fname);
           if ((n & OS_OBJECT_EXEC_FLAG) == 0) n = 0;
        }
    }

    return(((n>0) ? 0 : -1));
}

//*************************************************************************
// lio_fs_stat_full - Does a stat on the file/dir.  If stat_symlink is 1 a symlink itself is used, like lstat().
//    Otherwise it's what the link points to, like stat(), and a broken link is -ENOENT.  Either way symlink, if
//    given, gets the link.
//*************************************************************************

int lio_fs_stat_full(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, struct stat *stat, int *ftype, char **symlink, int stat_symlink, int no_cache_stat_if_file)
{
    char *val[fs->_inode_key_size];
    int v_size[fs->_inode_key_size], i, err, lflags;
    char rpath[OS_PATH_MAX];
    fs_open_file_t *fop;
    ex_id_t inode = 0;
    int hit, ocl_slot;

    FS_MON_OBJ_CREATE("FS_STAT: fname=%s", fname);

    //** Incr the counter
    TBX_STATS_INC(fs->stats.op[FS_SLOT_STAT].submitted);

    //** If we can't access it flag it as complete w/o an error and return.  With stat_symlink it's lstat() so it's the
    //** link's own access that's checked
    err = (stat_symlink) ? fs_osaz_link_access(fs, ug, fname, OS_MODE_READ_IMMEDIATE) : fs_osaz_object_access(fs, ug, fname, OS_MODE_READ_IMMEDIATE);
    if (err == 0) {
        TBX_STATS_INC(fs->stats.op[FS_SLOT_STAT].finished);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EACCES/ENOENT");
        if (lio_fs_exists(fs, fname) > 0) return(-EACCES);
        return(-ENOENT);
    }

    //** If we made it here we can access the file so fetch the attrs
    //** Get the inode if it exists
    //** Assumes the system.inode is in slot 0 in the _inode_keys
    v_size[0] = -fs->lc->max_attr;
    val[0] = NULL;
    err = lio_get_multiple_attrs(fs->lc, fs->lc->creds, fname, fs->id, fs->stat_keys, (void **)val, v_size, 1, 0);
    hit = 0;
    if (err == OP_STATE_SUCCESS) {
        hit = 1;
        if (val[0] != NULL) {
            sscanf(val[0], XIDT, &inode);
            tbx_free(val[0]);
        }
        ocl_slot = inode % fs->lc->open_close_lock_size;
        apr_thread_mutex_lock(fs->lc->open_close_lock[ocl_slot]);
    }

    for (i=0; i<fs->_inode_key_size; i++) v_size[i] = -fs->lc->max_attr;

    if (fs->enable_internal_lock_mode == 0) {
        err = lio_get_multiple_attrs(fs->lc, fs->lc->creds, fname, fs->id, fs->stat_keys, (void **)val, v_size, fs->_inode_key_size, no_cache_stat_if_file);
    } else {
        fs_lock(fs);
        fop = apr_hash_get(fs->open_files, fname, APR_HASH_KEY_STRING);
        fs_unlock(fs);
        if ((fop == NULL) && (fs->enable_internal_lock_mode == 1) && (lio_realpath(fs->lc, fs->lc->creds, fname, rpath) == 0)) { //** If it's a symlink check if we have the target open otherwise we'll wait on our own lock
            fs_lock(fs);
            fop = apr_hash_get(fs->open_files, rpath, APR_HASH_KEY_STRING);
            fs_unlock(fs);
        }
        if (fop) { //** We have the file open so no need to lock it
            err = lio_get_multiple_attrs(fs->lc, fs->lc->creds, fname, fs->id, fs->stat_keys, (void **)val, v_size, fs->_inode_key_size, no_cache_stat_if_file);
        } else {
            lflags = (no_cache_stat_if_file) ? (OS_MODE_NO_CACHE_INFO_IF_FILE|OS_MODE_BLOCK_ONLY_IF_FILE) : 0;
            err = lio_get_multiple_attrs_lock(fs->lc, fs->lc->creds, fname, fs->id, fs->stat_keys, (void **)val, v_size, fs->_inode_key_size, lflags);
        }
    }

    if (err != OP_STATE_SUCCESS) {
        if (hit == 1) {  //** Unlock if needed
            apr_thread_mutex_unlock(fs->lc->open_close_lock[ocl_slot]);
        }

        TBX_STATS_INC(fs->stats.op[FS_SLOT_STAT].finished);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_STAT].errors);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ENOENT");
        return(-ENOENT);
    }

    //** The whole remote fetch and merging with open files is locked to
    //** keep quickly successive stat calls to not get stale information
    *ftype = _fs_parse_stat_vals(fs, (char *)fname, stat, val, v_size, symlink, 1, 1);

    if (hit == 1) {  //** Unlock if needed
        apr_thread_mutex_unlock(fs->lc->open_close_lock[ocl_slot]);
    }

    TBX_STATS_INC(fs->stats.op[FS_SLOT_STAT].finished);

    //** If they want what the link points to then stat that instead.  A broken link's realpath is still a link
    if ((*ftype & OS_OBJECT_SYMLINK_FLAG) && (stat_symlink != 1)) {
        FS_MON_OBJ_DESTROY_MESSAGE("following the symlink");
        err = (lio_realpath(fs->lc, fs->lc->creds, fname, rpath) == 0) ? lio_fs_stat_full(fs, ug, rpath, stat, ftype, NULL, 1, no_cache_stat_if_file) : -ENOENT;
        if ((err == 0) && (*ftype & OS_OBJECT_SYMLINK_FLAG)) err = -ENOENT;
        if ((err != 0) && (symlink) && (*symlink)) {
            tbx_free(*symlink);
            *symlink = NULL;
        }
        return(err);
    }

    FS_MON_OBJ_DESTROY_MESSAGE("size=" XOT, stat->st_size);

    return(0);
}

//*************************************************************************
// lio_fs_stat - Does a stat on the file/dir.
//*************************************************************************

int lio_fs_stat(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, struct stat *stat, char **symlink, int stat_symlink, int no_cache_stat_if_file)
{
    int ftype;
    return(lio_fs_stat_full(fs, ug, fname, stat, &ftype, symlink, stat_symlink, no_cache_stat_if_file));
}

//*************************************************************************
// lio_fs_fadvise - Same as posix_fadvise()
//   Currently this does nothing.
//*************************************************************************

int lio_fs_fadvise(lio_fs_t *fs, lio_fd_t *fd, off_t offset, off_t len, int advice)
{
    return(0);
}

//*************************************************************************
// lio_fs_dir_is_empty - Determines if the directory is empty
//    Returns  1 if the directory is empty
//             0 contains objects
//            -1 Can't access or the listing failed
//*************************************************************************

int lio_fs_dir_is_empty(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *path)
{
    int err;

    FS_MON_OBJ_CREATE("FS_DIR_IS_EMPTY: fname=%s", path);

    if (fs_osaz_object_access(fs, ug, path, OS_MODE_READ_IMMEDIATE) != 2) {
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EACCES");
        return(-1);
    }

    err = lio_dir_empty(fs->lc, fs->lc->creds, (char *)path);
    if (err < 0) {
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ERROR: listing failed");
        return(-1);
    }

    FS_MON_OBJ_DESTROY();
    return((err == 0) ? 1 : 0);
}

//*************************************************************************
// fs_readdir_thread  - Handles the prefetching of dentries
//*************************************************************************

void *fs_readdir_thread(apr_thread_t *th, void *data)
{
    lio_fs_dir_iter_t *dit = data;
    fs_dentry_stat_t de;
    char *fname;
    int prefix_len, ftype;

    //** Cycle until we hit the end or told to stop
    while (tbx_que_get_finished(dit->pipe) == 0) {
        tbx_monitor_thread_group(&(dit->mo), MON_MY_THREAD);
        ftype = lio_next_object(dit->fs->lc, dit->it, &fname, &prefix_len);
        tbx_monitor_thread_ungroup(&(dit->mo), MON_MY_THREAD);
        if (ftype <= 0) { //** No more files
            if (ftype < 0) {  //** The listing failed.  lio_fs_readdir() reports it once the entries we got are used up
                log_printf(1, "ERROR getting the next object! ftype=%d\n", ftype);
                dit->iter_err = ftype;
            }
            break;
        }

        de.dentry = tbx_stk_strdup(fname+prefix_len+1);
        de.ftype = ftype;
        _fs_parse_stat_vals(dit->fs, fname, &(de.stat), dit->val, dit->v_size, &(de.symlink), dit->stat_symlink, 1);
        tbx_free(fname);

        TBX_STATS_INC(dit->fs->stats.op[FS_SLOT_BG_READDIR].submitted);
        if (tbx_que_put(dit->pipe, &de, TBX_QUE_BLOCK) != 0) { //** Got an error which means we're got an finished command
            if (de.dentry) tbx_free(de.dentry);
            if (de.symlink) tbx_free(de.symlink);
        }
        TBX_STATS_INC(dit->fs->stats.op[FS_SLOT_BG_READDIR].finished);
    }

    tbx_que_set_finished(dit->pipe);

    return(NULL);
}

//*************************************************************************
// lio_fs_closedir - Closes the opendir file handle
//*************************************************************************

int lio_fs_closedir(lio_fs_dir_iter_t *dit)
{
    fs_dentry_stat_t de;
    apr_status_t value;

    if (dit == NULL) return(-EBADF);

    TBX_STATS_INC(dit->fs->stats.op[FS_SLOT_CLOSEDIR].submitted);

    if (dit->worker_thread) {  //** Tell the worker to stop and wait for it to complete
        tbx_que_set_finished(dit->pipe);  //** Make sure it's flaged as done
        //** Fetch everything available
        while (tbx_que_get(dit->pipe, &de, TBX_QUE_BLOCK) == 0) {
            if (de.dentry) tbx_free(de.dentry);
            if (de.symlink) tbx_free(de.symlink);
        }

        apr_thread_join(&value, dit->worker_thread);  //** Wait for it to complete

        tbx_que_destroy(dit->pipe);
        tbx_apr_pool_destroy(dit->mpool);
    }

    tbx_monitor_obj_destroy(&(dit->mo));

    TBX_STATS_INC(dit->fs->stats.op[FS_SLOT_CLOSEDIR].finished);

    if (dit->dot_path) tbx_free(dit->dot_path);
    if (dit->dotdot_path) tbx_free(dit->dotdot_path);

    if (dit->it) lio_destroy_object_iter(dit->fs->lc, dit->it);
    lio_os_regex_table_destroy(dit->path_regex);

    tbx_free(dit);

    return(0);
}

//*************************************************************************
// lio_fs_opendir - opendir call
//*************************************************************************

lio_fs_dir_iter_t *lio_fs_opendir(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, int stat_symlink)
{
    lio_fs_dir_iter_t *dit;
    char path[OS_PATH_MAX];
    char *dir, *file, *fname_escaped;
    int i;

    if (fs_osaz_object_access(fs, ug, fname, OS_MODE_READ_IMMEDIATE) != 2) {
        TBX_STATS_INC(fs->stats.op[FS_SLOT_OPENDIR].errors);
        return(NULL);
    }

    tbx_type_malloc_clear(dit, lio_fs_dir_iter_t, 1);

    for (i=0; i<fs->_inode_key_size; i++) {
        dit->v_size[i] = -fs->lc->max_attr;
        dit->val[i] = NULL;
    }

    dit->fs = fs;
    dit->stat_symlink = stat_symlink;

    //Convert the path to a literal 1st to handle escape sequences
    fname_escaped = tbx_stk_escape_text("\\[].*", '\\', (char *)fname);
    snprintf(path, OS_PATH_MAX, "%s/*", fname_escaped);  //** Now append the wildcard
    if (fname_escaped) tbx_free(fname_escaped); //** Cleanup
    dit->path_regex = lio_os_path_glob2regex(path);
    tbx_monitor_obj_create(tbx_monitor_object_fill(&(dit->mo), MON_INDEX_FS, tbx_atomic_counter(&_fs_atomic_counter)), "FS_OPENDIR: fname=%s", fname);
    tbx_monitor_thread_group(&(dit->mo), MON_MY_THREAD);

    dit->it = lio_create_object_iter_alist(dit->fs->lc, dit->fs->lc->creds, dit->path_regex, NULL, OS_OBJECT_ANY_FLAG, 0, fs->stat_keys, (void **)dit->val, dit->v_size, fs->_inode_key_size);
    if (dit->it == NULL) {
        tbx_monitor_thread_ungroup(&(dit->mo), MON_MY_THREAD);
        lio_fs_closedir(dit);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_OPENDIR].errors);
        return(NULL);
    }

    TBX_STATS_INC(fs->stats.op[FS_SLOT_OPENDIR].submitted);

    dit->state = 0;

    //** Add "."  It has to be a directory, or a symlink to one.  The closedir() frees dit so ungroup first.
    dit->dot_path = tbx_stk_strdup(fname);
    if ((lio_fs_stat_full(fs, ug, fname, &(dit->dot_de.stat), &(dit->dot_de.ftype), NULL, 1, 0) != 0) || ((dit->dot_de.ftype & OS_OBJECT_DIR_FLAG) == 0)) {
        TBX_STATS_INC(fs->stats.op[FS_SLOT_OPENDIR].errors);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_OPENDIR].finished);
        tbx_monitor_thread_ungroup(&(dit->mo), MON_MY_THREAD);
        lio_fs_closedir(dit);
        return(NULL);
    }

    //** And ".."
    if (strcmp(fname, "/") != 0) {
        lio_os_path_split((char *)fname, &dir, &file);
        dit->dotdot_path = dir;
        tbx_free(file);
    } else {
        dit->dotdot_path = tbx_stk_strdup(fname);
    }

    log_printf(2, "dot=%s dotdot=%s\n", dit->dot_path, dit->dotdot_path);

    if (lio_fs_stat_full(fs, ug, dit->dotdot_path, &(dit->dotdot_de.stat), &(dit->dotdot_de.ftype), NULL, 1, 0) != 0) {
        tbx_monitor_thread_ungroup(&(dit->mo), MON_MY_THREAD);
        lio_fs_closedir(dit);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_OPENDIR].errors);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_OPENDIR].finished);
        return(NULL);
    }

    //** Make the prefetch pool and thread
    assert_result(tbx_apr_pool_create(&(dit->mpool), NULL), APR_SUCCESS);
    dit->pipe = tbx_que_create(fs->readdir_prefetch_size, sizeof(fs_dentry_stat_t));
    tbx_thread_create_assert(&(dit->worker_thread), NULL, fs_readdir_thread, (void *)dit, dit->mpool);

    TBX_STATS_INC(fs->stats.op[FS_SLOT_OPENDIR].finished);
    tbx_monitor_thread_ungroup(&(dit->mo), MON_MY_THREAD);

    return(dit);
}

//*************************************************************************
// lio_fs_readdir - Returns the next file in the directory
//*************************************************************************

int lio_fs_readdir(lio_fs_dir_iter_t *dit, char **dentry, struct stat *stat, char **symlink, int *ftype)
{
    fs_dentry_stat_t de;

    if (dit == NULL) {
        return(-EBADF);
    }

    TBX_STATS_INC(dit->fs->stats.op[FS_SLOT_READDIR].submitted);

    //** See if we are dealing with "." or ".."
    if (dit->state == 0) {
        *dentry = tbx_stk_strdup(".");
        *stat = dit->dot_de.stat;
        if (ftype) *ftype = dit->dot_de.ftype;
    } else if (dit->state == 1) {
        *dentry = tbx_stk_strdup("..");
        *stat = dit->dotdot_de.stat;
        if (ftype) *ftype = dit->dotdot_de.ftype;
    }

    tbx_monitor_obj_message(&(dit->mo), "FS_READDIR");
    dit->state++;
    if (dit->state <= 2) {  //** See if we have an early kickout
        TBX_STATS_INC(dit->fs->stats.op[FS_SLOT_READDIR].finished);
        return(0);
    }
    //** If we made it here then grab the next file and look it up.
    if (tbx_que_get(dit->pipe, &de, TBX_QUE_BLOCK) == 0) {
        *stat = de.stat;
        if (ftype) *ftype = de.ftype;
        if (symlink) {
            *symlink = de.symlink;
        } else if (de.symlink) {
            tbx_free(de.symlink);
        }
        *dentry = de.dentry;
        TBX_STATS_INC(dit->fs->stats.op[FS_SLOT_READDIR].finished);

        return(0);
    }

    TBX_STATS_INC(dit->fs->stats.op[FS_SLOT_READDIR].finished);

    //** The readdir thread set this before marking the pipe finished
    if (dit->iter_err < 0) return(-EIO);  //** The listing failed so this isn't the real end

    return(1);
}


//*************************************************************************
// _fs_in_group - Returns 1 if the user's in the group.  The ug may just have the primary GID so this checks all of them
//*************************************************************************

static int _fs_in_group(lio_os_authz_local_t *ug, gid_t gid)
{
    struct passwd pwd, *result;
    char buf[32*1024];
    gid_t *list;
    int i, n, max, found;

    if (ug->gid[0] == gid) return(1);
    for (i=0; (i<ug->n_gid) && (i<OS_AUTHZ_MAX_GID); i++) {
        if (ug->gid[i] == gid) return(1);
    }

    if ((getpwuid_r(ug->uid, &pwd, buf, sizeof(buf), &result) != 0) || (result == NULL)) return(0);

    found = 0;
    for (max=256; max<=64*1024; max=4*max) {
        n = max;
        tbx_type_malloc(list, gid_t, max);
        if (getgrouplist(result->pw_name, result->pw_gid, list, &n) >= 0) {
            for (i=0; i<n; i++) {
                if (list[i] == gid) found = 1;
            }
            max = 64*1024;  //** Got them all so kick out
        }
        tbx_free(list);
    }

    return(found);
}

//*************************************************************************
// _fs_chmod_check - Checks if the caller can change the mode the way Linux does.  It has to be the owner or root.
//    Anyone else can only clear the setuid and setgid bits, since the kernel does that for whoever writes to the file.
//    The setgid bit is dropped if the owner isn't in the file's group.  Returns 0 if it's allowed or -errno
//*************************************************************************

static int _fs_chmod_check(lio_os_authz_local_t *ug, uid_t owner, gid_t group, mode_t old, mode_t *mode)
{
    mode_t sbits = S_ISUID|S_ISGID;

    if (ug->uid == 0) return(0);

    if (ug->uid != owner) {
        if ((*mode != old) && ((*mode & ~old) == 0) && ((*mode | sbits) == (old | sbits))) return(0);
        return(-EPERM);
    }

    if ((*mode & S_ISGID) && (!_fs_in_group(ug, group))) *mode &= ~S_ISGID;
    return(0);
}

//*************************************************************************
// _fs_chown_check - Checks if the caller can change the owner and group the way Linux does.  Only root can change the
//    owner.  The owner can change the group to one it's in.  Returns 0 if it's allowed or -errno
//*************************************************************************

static int _fs_chown_check(lio_os_authz_local_t *ug, uid_t owner, gid_t group, uid_t new_owner, gid_t new_group)
{
    if (ug->uid == 0) return(0);
    if ((ug->uid != owner) || (new_owner != owner)) return(-EPERM);
    if ((new_group != group) && (!_fs_in_group(ug, new_group))) return(-EPERM);
    return(0);
}

//*************************************************************************
// _fs_perms_attr_denied - Returns 1 if it's the attribute with the owner and mode and the caller isn't root.  Changing
//    it directly would get around what chmod and chown allow.  It applies to every path since the object could be moved
//    to where it's used.
//*************************************************************************

static int _fs_perms_attr_denied(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *name)
{
    lio_os_authz_local_t dug, *ug_used;
    char *attr;
    int denied;

    attr = osaz_perms_attr(fs->osaz, NULL);
    if ((attr == NULL) || (strcmp(attr, name) != 0)) return(0);

    ug_used = _fs_get_ug(fs, ug, &dug);
    denied = (ug_used->uid != 0) ? 1 : 0;
    _fs_release_ug(fs, ug_used, &dug);
    return(denied);
}

//*************************************************************************
// fs_modify_perms - Helper to modify the uid/gid/mode if supported by the OSAZ.  Either the mode or the uid and gid are
//    given.  Returns 0 on success, 1 if it's not supported for the object, and -errno otherwise
//*************************************************************************

int fs_modify_perms(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, uid_t *uid, gid_t *gid, mode_t *mode)
{
    lio_os_authz_local_t dug, *ug_used;
    char rpath[OS_PATH_MAX];
    uid_t _uid, new_uid;
    gid_t _gid, new_gid;
    uid_t _u_keep = -1;   //** These are special values passed the chown which mean no change
    gid_t _g_keep = -1;
    mode_t _mode, new_mode;
    int err, ftype, n;
    int v_size[2];
    char *val[2];
    char *keys[2];
    char *attr;
    char perms[64];
    int no_cache_stat_if_file = 0;  //NOTE: Setting this to 0 can lead to stale MD when using os_timecache

    if (osaz_perms_attr(fs->osaz, NULL) == NULL) return(1);  //** Not supported

    //** chown isn't supposed to follow a symlink and a symlink doesn't have an owner of its own
    if ((mode == NULL) && (lio_fs_exists(fs, fname) & OS_OBJECT_SYMLINK_FLAG)) return(1);

    if (lio_fs_realpath(fs, fname, rpath) != 0) return(-ENOENT);
    attr = osaz_perms_attr(fs->osaz, rpath);
    if (attr == NULL) return(1);  //** Not supported for this path

    keys[0] = attr;
    keys[1] = "os.type";
    val[0] = val[1] = NULL;
    v_size[0] = v_size[1] = -fs->lc->max_attr;

    err = lio_get_multiple_attrs(fs->lc, fs->lc->creds, rpath, fs->id, keys, (void **)&val, v_size, 2, no_cache_stat_if_file);
    ftype = 0;
    if (val[1]) {
        if (v_size[1] > 0) sscanf(val[1], "%d", &ftype);
        tbx_free(val[1]);
    }
    if ((err != OP_STATE_SUCCESS) || (ftype == 0)) {  //** We don't know who the owner is
        if (val[0]) tbx_free(val[0]);
        return(-EREMOTEIO);
    }

    _mode = ftype_lio2posix(ftype);  //** Initialize the file type bits in the mode
    _uid = _gid = 0;
    osaz_perms_decode(fs->osaz, rpath, ftype, val[0], v_size[0], &_uid, &_gid, &_mode);
    if (val[0]) tbx_free(val[0]);

    //** Make the change if it's allowed
    ug_used = _fs_get_ug(fs, ug, &dug);
    new_uid = _uid;
    new_gid = _gid;
    new_mode = _mode;
    if (mode) {
        new_mode = (_mode & S_IFMT) | (*mode & 07777);
        err = _fs_chmod_check(ug_used, _uid, _gid, _mode, &new_mode);
    } else {
        if ((uid) && (*uid != _u_keep)) new_uid = *uid;
        if ((gid) && (*gid != _g_keep)) new_gid = *gid;
        if ((ug_used->uid != 0) && (!fs_osaz_object_access(fs, ug_used, rpath, OS_MODE_WRITE_IMMEDIATE))) {
            err = -EACCES;
        } else {
            err = _fs_chown_check(ug_used, _uid, _gid, new_uid, new_gid);
        }
        if (!S_ISDIR(_mode)) {  //** Linux clears these even for root
            new_mode &= ~S_ISUID;
            if (_mode & S_IXGRP) new_mode &= ~S_ISGID;
        }
    }
    _fs_release_ug(fs, ug_used, &dug);
    if (err != 0) return(err);

    //** Store it back
    n = osaz_perms_encode(fs->osaz, rpath, ftype, perms, sizeof(perms), new_uid, new_gid, new_mode);
    err = lio_setattr(fs->lc, fs->lc->creds, rpath, fs->id, (char *)attr, (void *)perms, n);
    if (err != OP_STATE_SUCCESS) {
        return(-EREMOTEIO);
    }

    return(0);
}

//*************************************************************************
// lio_fs_object_create
//*************************************************************************

int lio_fs_object_create(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, mode_t mode, int mkpath)
{
    int err, n, exec_mode, slot;
    gop_op_status_t status;
    const char *attr;
    int v_size[1];
    char *v_array[1];
    char *a_array[1];
    char val[64];
    int n_extra;
    lio_os_authz_local_t dug, *ug_used;
    int os_mode = lio_mode2os_flags(mode);

    FS_MON_OBJ_CREATE("FS_OBJECT_CREATE: fname=%s mode=%d", fname, mode);

    if ((os_mode & OS_OBJECT_FIFO_FLAG) && (fs->enable_fifo == 0)) { FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EOPNOTSUPP: FIFO"); return(-EOPNOTSUPP); }
    if ((os_mode & OS_OBJECT_SOCKET_FLAG) && (fs->enable_socket == 0)) { FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EOPNOTSUPP: SOCKET"); return(-EOPNOTSUPP); }

    slot = (os_mode & OS_OBJECT_FILE_FLAG) ? FS_SLOT_CREATE : FS_SLOT_MKDIR;

    //** Make sure it doesn't exists
    n = lio_fs_exists(fs, fname);
    if (n != 0) {  //** File already exists
        log_printf(15, "File already exist! fname=%s\n", fname);
        TBX_STATS_INC(fs->stats.op[slot].errors);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EEXIST");
        return(-EEXIST);
    }

    if (fs_osaz_object_create(fs, ug, fname) != 1) {
        TBX_STATS_INC(fs->stats.op[slot].errors);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EACCES");
        return(-EACCES);
    }

    //** If we made it here it's a new file or dir
    //** Create the new object

    //** See if we should store the perms
    attr = osaz_perms_attr(fs->osaz, fname);  //** This is not as flexible as I'd like it but should work for Hammerspace
    v_array[0] = NULL;
    a_array[0] = NULL;
    n_extra = 0;
    if (attr) {
        ug_used = _fs_get_ug(fs, ug, &dug);
        v_size[0] = osaz_perms_encode(fs->osaz, fname, os_mode, val, sizeof(val), ug_used->uid, ug_used->gid[0], mode);
        _fs_release_ug(fs, ug_used, &dug);
        v_array[0] = val;
        a_array[0] = (char *)attr;
        n_extra = 1;
    }
    TBX_STATS_INC(fs->stats.op[slot].submitted);
    if (mkpath == 0) {
        status = gop_sync_exec_status(lio_create_gop(fs->lc, fs->lc->creds, (char *)fname, os_mode, NULL, fs->id, (const char **)a_array, (const char **)v_array, v_size, n_extra));
    } else {
        status = gop_sync_exec_status(lio_mkpath_gop(fs->lc, fs->lc->creds, (char *)fname, os_mode, NULL, fs->id, (const char **)a_array, (const char **)v_array, v_size, n_extra));
    }
    if (status.op_status != OP_STATE_SUCCESS) {
        log_printf(1, "Error creating object! fname=%s\n", fname);
        TBX_STATS_INC(fs->stats.op[slot].finished);
        TBX_STATS_INC(fs->stats.op[slot].errors);
        if (strlen(fname) > 3900) {  //** Probably a path length issue
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ENAMETOOLONG");
            return(-ENAMETOOLONG);
        }
        if (status.error_code == 0) {
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EREMOTEIO");
            return(-EREMOTEIO);
        } else {
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ERROR: errno=%d", status.error_code);
            return(-status.error_code);
        }
    }

    err = 0;
    exec_mode = ((S_IXUSR|S_IXGRP|S_IXOTH) & mode) ? 1 : 0;
    if (exec_mode) {
        status = gop_sync_exec_status(os_object_exec_modify(fs->lc->os, fs->lc->creds, (char *)fname, exec_mode));
        if (status.op_status != OP_STATE_SUCCESS) {
            TBX_STATS_INC(fs->stats.op[slot].finished);
            TBX_STATS_INC(fs->stats.op[slot].errors);
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EACCES-EXEC");
            return(-EACCES);
        }
    }

    TBX_STATS_INC(fs->stats.op[slot].finished);
    FS_MON_OBJ_DESTROY();

    return(err);
}

//*************************************************************************
// lio_fs_mknod - Makes a regular file
//*************************************************************************

int lio_fs_mknod(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, mode_t mode, dev_t rdev)
{
    return(lio_fs_object_create(fs, ug, fname, mode, 0));
}

//*************************************************************************
// lio_fs_chmod - Changes the exec bit for a FILE.  If the OSAZ keeps the mode for the object then all of it's changed,
//     and only the owner or root can do that.  Either way the caller needs write access.
//*************************************************************************

int lio_fs_chmod(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, mode_t mode)
{
    gop_op_status_t status;
    int exec_mode, err = 0;

    FS_MON_OBJ_CREATE("FS_CHMOD: fname=%s mode=%d", fname, mode);
    TBX_STATS_INC(fs->stats.op[FS_SLOT_CHMOD].submitted);

    //** Make sure we can access it
    if (!fs_osaz_object_access(fs, ug, fname, OS_MODE_WRITE_IMMEDIATE)) {
        log_printf(0, "Invalid access: path=%s\n", fname);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EACCES");
        TBX_STATS_INC(fs->stats.op[FS_SLOT_CHMOD].finished);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_CHMOD].errors);
        return(-EACCES);
    }

    //** See if we support changing the perms
    err = fs_modify_perms(fs, ug, fname, NULL, NULL, &mode);
    if (err < 0) {
        log_printf(5, "Can't change the mode: path=%s err=%d\n", fname, err);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ERROR=%d", -err);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_CHMOD].finished);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_CHMOD].errors);
        return(err);
    }
    err = 0;

    exec_mode = ((S_IXUSR|S_IXGRP|S_IXOTH) & mode) ? 1 : 0;
    status = gop_sync_exec_status(os_object_exec_modify(fs->lc->os, fs->lc->creds, (char *)fname, exec_mode));
    TBX_STATS_INC(fs->stats.op[FS_SLOT_CHMOD].finished);

    if (status.op_status != OP_STATE_SUCCESS) {
        err = -EACCES;
        TBX_STATS_INC(fs->stats.op[FS_SLOT_CHMOD].errors);
    }

    FS_MON_OBJ_DESTROY_MESSAGE("err=%d\n", err);

    return(err);
}

//*************************************************************************
// lio_fs_chown - Changes the owner and group if the OSAZ keeps them for the
//     object.  See _fs_chown_check() for who can.  Otherwise, or if it's a
//     symlink, we just throw an error determined by the config file.
//*************************************************************************

int lio_fs_chown(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname,  uid_t owner, gid_t group)
{
    int err;

    FS_MON_OBJ_CREATE("FS_CHOWN: fname=%s owner=%u gid=%u", fname, owner, group);

    TBX_STATS_INC(fs->stats.op[FS_SLOT_CHOWN].submitted);
    err = fs_modify_perms(fs, ug, fname, &owner, &group, NULL);
    TBX_STATS_INC(fs->stats.op[FS_SLOT_CHOWN].finished);
    if (err == 1) {
        err = -fs->chown_errno;
        TBX_STATS_INC(fs->stats.op[FS_SLOT_CHOWN].errors);
    } else if (err != 0) {
        TBX_STATS_INC(fs->stats.op[FS_SLOT_CHOWN].errors);
    }

    FS_MON_OBJ_DESTROY_MESSAGE("err=%d\n", err);

    return(err);
}

//*************************************************************************
// lio_fs_mkdir - Makes a directory
//*************************************************************************

int lio_fs_mkdir(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, mode_t mode)
{
    mode |= S_IFDIR;
    return(lio_fs_object_create(fs, ug, fname, mode, 0));
}

//*************************************************************************
// lio_fs_mkpath - Makes all the paths in the path
//*************************************************************************

int lio_fs_mkpath(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, mode_t mode, int mkpath)
{
    mode |= S_IFDIR;
    return(lio_fs_object_create(fs, ug, fname, mode, mkpath));
}

//*************************************************************************
// _fs_path_len - Returns the path length ignoring any trailing slashes
//*************************************************************************

int _fs_path_len(const char *path)
{
    int n = strlen(path);

    while ((n > 1) && (path[n-1] == '/')) n--;
    return(n);
}

//*************************************************************************
// _fs_path_inside - Returns 1 if fname is the path or it's inside it and 0 otherwise
//*************************************************************************

int _fs_path_inside(const char *path, const char *fname)
{
    int n = _fs_path_len(path);

    return((strncmp(path, fname, n) == 0) && ((fname[n] == '\0') || (fname[n] == '/')));
}

//*************************************************************************
// _fs_path_add - Adds the path to the list, either fs->moving or fs->busy.
//     Returns the entry to use when removing it
//
//     NOTE: The fs lock should be held
//*************************************************************************

char *_fs_path_add(tbx_stack_t *list, const char *path)
{
    char *entry = tbx_stk_strdup(path);

    tbx_stack_push(list, entry);
    return(entry);
}

//*************************************************************************
// _fs_path_remove - Removes the entry from the list
//
//     NOTE: The fs lock should be held
//*************************************************************************

void _fs_path_remove(tbx_stack_t *list, char *entry)
{
    char *e;

    for (e = tbx_stack_top_first(list); e; e = tbx_stack_next_down(list)) {
        if (e == entry) {
            tbx_stack_delete_current(list, 0, 1);
            return;
        }
    }
}

//*************************************************************************
// _fs_path_is_moving - Returns 1 if the path, something inside it, or a directory it's in is being moved
//
//     NOTE: The fs lock should be held
//*************************************************************************

int _fs_path_is_moving(lio_fs_t *fs, const char *path)
{
    char *e;

    for (e = tbx_stack_top_first(fs->moving); e; e = tbx_stack_next_down(fs->moving)) {
        if ((_fs_path_inside(path, e)) || (_fs_path_inside(e, path))) return(1);
    }

    return(0);
}

//*************************************************************************
// _fs_path_is_busy - Returns 1 if the path is being opened or closed.  If recurse is set then any file inside it counts as well
//
//     NOTE: The fs lock should be held
//*************************************************************************

int _fs_path_is_busy(lio_fs_t *fs, const char *path, int recurse)
{
    char *e;

    for (e = tbx_stack_top_first(fs->busy); e; e = tbx_stack_next_down(fs->busy)) {
        if ((recurse) ? _fs_path_inside(path, e) : (strcmp(path, e) == 0)) return(1);
    }

    return(0);
}

//*************************************************************************
// _fs_wait - Releases the fs lock for a bit to let others finish what they're doing
//*************************************************************************

void _fs_wait(lio_fs_t *fs)
{
    fs_unlock(fs);
    usleep(1000);
    fs_lock(fs);
}

//*************************************************************************
// _fs_moving_start - Waits until no one else is moving, opening, or closing any of the paths and
//     keeps it that way until _fs_moving_finish() is called.  If recurse is set then anything
//     inside the paths counts as well.
//
//     NOTE: The fs lock should be held.  It's released while waiting.
//*************************************************************************

void _fs_moving_start(lio_fs_t *fs, const char **path, char **moving, int n, int recurse)
{
    int i;

    //** Wait for any other moves to finish
    for (i=0; i<n; i++) {
        if (_fs_path_is_moving(fs, path[i])) {
            _fs_wait(fs);
            i = -1;  //** Have to check them all again
        }
    }

    for (i=0; i<n; i++) moving[i] = _fs_path_add(fs->moving, path[i]);  //** This keeps any more from being opened or closed

    //** Some files may already be in the process of being opened or closed using the current name
    //** so we have to wait for them to finish.
    for (i=0; i<n; i++) {
        if (_fs_path_is_busy(fs, path[i], recurse)) {
            _fs_wait(fs);
            i = -1;
        }
    }
}

//*************************************************************************
// _fs_moving_finish - Lets others use the paths
//
//     NOTE: The fs lock should be held
//*************************************************************************

void _fs_moving_finish(lio_fs_t *fs, char **moving, int n)
{
    int i;

    for (i=0; i<n; i++) _fs_path_remove(fs->moving, moving[i]);
}

//*************************************************************************
// _fs_open_file_rename - Changes the name of an open file
//
//     NOTE: The fs lock should be held
//*************************************************************************

void _fs_open_file_rename(lio_fs_t *fs, fs_open_file_t *fop, const char *fname)
{
    fs_open_file_t *other;
    lio_file_handle_t *fh;

    if (apr_hash_get(fs->open_files, fop->fname, APR_HASH_KEY_STRING) == fop) apr_hash_set(fs->open_files, fop->fname, APR_HASH_KEY_STRING, NULL);

    other = apr_hash_get(fs->open_files, fname, APR_HASH_KEY_STRING);
    if (other) {  //** Something else was just opened using the name.  It's being replaced so there's nothing for it to remove
        apr_hash_set(fs->open_files, fname, APR_HASH_KEY_STRING, NULL);
        other->remove_on_close = 0;
    }

    if (fop->prev_fname) tbx_free(fop->prev_fname);
    fop->prev_fname = fop->fname;
    fop->fname = tbx_stk_strdup(fname);
    apr_hash_set(fs->open_files, fop->fname, APR_HASH_KEY_STRING, fop);

    if (fop->special) return;

    //** We also need to change the low level file handle
    lio_lock(fs->lc);
    fh = _lio_get_file_handle(fs->lc, fop->sid);
    if (fh) {
        apr_thread_mutex_lock(fh->lock);
        _lio_file_handle_set_fname(fh, fname);
        apr_thread_mutex_unlock(fh->lock);
    }
    lio_unlock(fs->lc);
}

//*************************************************************************
// _fs_move_start - Returns all the open files for the path, which could be a directory.
//     They're flagged as being moved so they can't be closed until _fs_move_finish() is called.
//
//     NOTE: The fs lock should be held
//*************************************************************************

tbx_stack_t *_fs_move_start(lio_fs_t *fs, const char *path)
{
    apr_hash_index_t *hi;
    fs_open_file_t *fop;
    tbx_stack_t *files;

    files = tbx_stack_new();
    for (hi=apr_hash_first(NULL, fs->open_files); hi; hi = apr_hash_next(hi)) {
        apr_hash_this(hi, NULL, NULL, (void **)&fop);
        if (_fs_path_inside(path, fop->fname)) {
            fop->move_count++;
            tbx_stack_push(files, fop);
        }
    }

    return(files);
}

//*************************************************************************
// _fs_move_rename - Changes the names of the files to reflect the move
//
//     NOTE: The fs lock should be held
//*************************************************************************

void _fs_move_rename(lio_fs_t *fs, tbx_stack_t *files, const char *oldname, const char *newname)
{
    fs_open_file_t *fop;
    char fname[OS_PATH_MAX];

    for (fop = tbx_stack_top_first(files); fop; fop = tbx_stack_next_down(files)) {
        if (_fs_path_inside(oldname, fop->fname)) {
            snprintf(fname, OS_PATH_MAX, "%.*s%s", _fs_path_len(newname), newname, fop->fname + _fs_path_len(oldname));
            _fs_open_file_rename(fs, fop, fname);
        }
    }
}

//*************************************************************************
// _fs_move_finish - Lets the files be closed
//
//     NOTE: The fs lock should be held
//*************************************************************************

void _fs_move_finish(lio_fs_t *fs, tbx_stack_t *files)
{
    fs_open_file_t *fop;

    while ((fop = tbx_stack_pop(files)) != NULL) {
        fop->move_count--;
    }

    tbx_stack_free(files, 0);
}

//*************************************************************************
// fs_move_object - Does the actual move and keeps the open file info in sync
//*************************************************************************

int fs_move_object(lio_fs_t *fs, const char *oldname, const char *newname)
{
    tbx_stack_t *files, *replaced;
    fs_open_file_t *fop;
    gop_op_status_t status;

    //** Any open files need to be moved as well
    fs_lock(fs);
    files = _fs_move_start(fs, oldname);
    replaced = _fs_move_start(fs, newname);
    _fs_move_rename(fs, files, oldname, newname);
    fs_unlock(fs);

    //** Do the move
    status = gop_sync_exec_status(lio_move_object_gop(fs->lc, fs->lc->creds, (char *)oldname, (char *)newname));

    fs_lock(fs);
    if (status.op_status != OP_STATE_SUCCESS) {  //** It failed so put everything back
        _fs_move_rename(fs, files, newname, oldname);
        for (fop = tbx_stack_top_first(replaced); fop; fop = tbx_stack_next_down(replaced)) {
            if (apr_hash_get(fs->open_files, fop->fname, APR_HASH_KEY_STRING) == NULL) apr_hash_set(fs->open_files, fop->fname, APR_HASH_KEY_STRING, fop);
        }
    }
    _fs_move_finish(fs, files);
    _fs_move_finish(fs, replaced);
    fs_unlock(fs);

    if (status.op_status == OP_STATE_SUCCESS) return(0);
    return((status.error_code != 0) ? -status.error_code : -EREMOTEIO);
}

//*************************************************************************
//  _fs_pending_delete_relocate_object - Relocates the .fuse_hidden object
//*************************************************************************

int _fs_pending_delete_relocate_object(lio_fs_t *fs, const char *fname)
{
    char mapping[OS_PATH_MAX];
    uint32_t n;
    int err = 0;

    if (fs->pending_delete_prefix == NULL) return(0);  //** Not enabled so kick out
    if (strncmp(fs->pending_delete_prefix, fname, fs->pending_delete_prefix_len) == 0) return(0); //** Already tagged for removal

    //** Make the mapping name
    tbx_random_get_bytes(&n, sizeof(n));
    snprintf(mapping, OS_PATH_MAX-1, "%s/" TT ".%u.%s", fs->pending_delete_prefix, time(NULL), n, fs->id);
    mapping[OS_PATH_MAX-1] = '\0';

    //** Make sure we can access it
    if (!(fs_osaz_object_remove(fs, NULL, fname) && fs_osaz_object_create(fs, NULL, mapping))) return(-EACCES);

    //** Do the move. We don't use lio_fs_rename() since it waits for any moves to finish and our caller is already moving it
    err = fs_move_object(fs, fname, mapping);

    return(err);
}

//*****************************************************************
// fs_actual_remove - Does the actual removal
//*****************************************************************

int fs_actual_remove(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, int ftype)
{
    gop_op_status_t status;

    status = gop_sync_exec_status(lio_remove_gop(fs->lc, fs->lc->creds, (char *)fname, NULL, 0));

    if (status.op_status == OP_STATE_SUCCESS) {
        return(0);
    } else if (status.error_code > 0) {  //** An older LServer doesn't tell us why
        return(-status.error_code);
    } else if ((ftype & OS_OBJECT_DIR_FLAG) > 0) { //** Most likey the dirs not empty
        return(-ENOTEMPTY);
    }

    return(-EREMOTEIO);  //** Probably an expired exnode but through an error anyway
}

//*****************************************************************
//  lio_fs_object_remove - Removes a file or directory
//*****************************************************************

int lio_fs_object_remove(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, int ftype)
{
    fs_open_file_t *fop;
    const char *path[2];
    char *moving[2], *rname;
    int err, slot;

    FS_MON_OBJ_CREATE("FS_OBJECT_REMOVE: fname=%s ftype=%d", fname,ftype);

    slot = (ftype & OS_OBJECT_FILE_FLAG) ? FS_SLOT_REMOVE : FS_SLOT_RMDIR;

    //** Make sure we can access it
    if (!fs_osaz_object_remove(fs, ug, fname)) {
        err = (lio_fs_exists(fs, fname) == 0) ? ENOENT : EACCES;  //** It also fails if it's missing
        log_printf(0, "Invalid access: path=%s errno=%d\n", fname, err);
        TBX_STATS_INC(fs->stats.op[slot].errors);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("%s", strerror(err));
        return(-err);
    }

    //** Check if it's open.  If so do a delayed removal
    TBX_STATS_INC(fs->stats.op[slot].submitted);
    rname = fs_real_name(fs, fname);  //** The open files are tracked by their real names
    path[0] = rname; path[1] = fname;
    fs_lock(fs);
    _fs_moving_start(fs, path, moving, 2, 0);
    fop = apr_hash_get(fs->open_files, rname, APR_HASH_KEY_STRING);
    if (fop != NULL) {
        TBX_STATS_INC(fs->stats.op[slot].errors);
        TBX_STATS_INC(fs->stats.op[slot].finished);
        fop->remove_on_close = 1;
        fop->move_count++;
        fs_unlock(fs);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("In use. Remove on close");
        err = _fs_pending_delete_relocate_object(fs, rname);
        fs_lock(fs);
        fop->move_count--;
        _fs_moving_finish(fs, moving, 2);
        fs_unlock(fs);
        tbx_free(rname);
        return(0);
    }
    _fs_moving_finish(fs, moving, 2);
    fs_unlock(fs);

    err = fs_actual_remove(fs, ug, rname, ftype);
    tbx_free(rname);
    if (err) {
        TBX_STATS_INC(fs->stats.op[slot].errors);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("error=%d", err);
    } else {
        FS_MON_OBJ_DESTROY();
    }

    TBX_STATS_INC(fs->stats.op[slot].finished);

    return(err);
}


//*****************************************************************
//  lio_fs_unlink - Remove a file
//*****************************************************************

int lio_fs_unlink(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname)
{
    return(lio_fs_object_remove(fs, ug, fname, OS_OBJECT_FILE_FLAG));
}

//*****************************************************************
//  lio_fs_rmdir - Remove a directory
//*****************************************************************

int lio_fs_rmdir(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname)
{
    return(lio_fs_object_remove(fs, ug, fname, OS_OBJECT_DIR_FLAG));
}

//*****************************************************************
// lio_fs_flock - Locks an open file
//*****************************************************************

int lio_fs_flock(lio_fs_t *fs, lio_fd_t *fd, int lock_type)
{
    int rw_lock, err, i;
    gop_op_status_t status;
    char *type[] = {"READ", "WRITE", "UNLOCK", "READ_NB", "WRITE_NB", "UNLOCK_NB" };

    if (lock_type & LOCK_SH) {
        rw_lock = OS_MODE_READ_BLOCKING;
        i = 0;
    } else if (lock_type & LOCK_EX) {
        rw_lock = OS_MODE_WRITE_BLOCKING;
        i = 1;
    } else if (lock_type & LOCK_UN) {
        rw_lock = OS_MODE_UNLOCK;
        i = 2;
    } else {
        TBX_STATS_INC(fs->stats.op[FS_SLOT_FLOCK].errors);
        FS_MON_OBJ_CREATE("FS_FLOCK: fname=%s Invalid type:%d", fd->path, lock_type);
        FS_MON_OBJ_DESTROY();
        log_printf(0, "ERROR: Invalid lock type:%d fname=%s\n", lock_type, fd->path);
        errno = EINVAL;  //** We don't handle non-blocking requests
        return(-1);
    }

    if (lock_type & LOCK_NB) {
        rw_lock += OS_MODE_NONBLOCKING;
        i += 3;
    }

    FS_MON_OBJ_CREATE("FS_FLOCK: fname=%s type:%s", fd->path, type[i]);

    TBX_STATS_INC(fs->stats.op[FS_SLOT_FLOCK].submitted);
    status = gop_sync_exec_status(lio_flock_gop(fd, rw_lock, fs->id, fs->user_locks_max_wait));
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FLOCK].finished);
    err = 0;
    if (status.op_status == OP_STATE_FAILURE) {
        TBX_STATS_INC(fs->stats.op[FS_SLOT_FLOCK].errors);
        if (lock_type & LOCK_NB) {
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EWOULDBLOCK");
            err = -EWOULDBLOCK;
        } else {
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EINTR");
            err = -EINTR;
        }
    } else {
       FS_MON_OBJ_DESTROY();
    }

    return(err);
}

//*****************************************************************
// _fs_open_file_path - Returns the path to use for tracking an open file.
//     Normally this is what was opened.  But if another thread renamed, removed, or
//     replaced the file while we were opening it, the path could now be a different file.
//     In that case we need to use the file's current name.
//
//     NOTE: The fs lock should be held
//*****************************************************************

const char *_fs_open_file_path(lio_fs_t *fs, lio_fd_t *fd)
{
    lio_file_handle_t *fh = fd->fh;
    fs_open_file_t *fop;

    if (strcmp(fh->fname, fd->path) == 0) return(fd->path);  //** If fname is a symlink this is what it points to
    if (fh->remove_on_close) return(fh->fname);              //** It's already been removed

    fop = apr_hash_get(fs->open_files, fh->fname, APR_HASH_KEY_STRING);  //** See if it was moved
    if ((fop) && (fop->sid == fh->sid) && (fop->prev_fname) && (strcmp(fop->prev_fname, fd->path) == 0)) return(fh->fname);

    fop = apr_hash_get(fs->open_files, fd->path, APR_HASH_KEY_STRING);   //** See if the path is another file
    if ((fop) && (fop->sid != fh->sid)) return(fh->fname);

    return(fd->path);  //** It's a hard link
}

//*****************************************************************
// _fs_open_finish - Cleans up from fs_open_start()
//
//     NOTE: The fs lock should be held
//*****************************************************************

void _fs_open_finish(lio_fs_t *fs, char *rpath, char **opening)
{
    if (opening[0]) _fs_path_remove(fs->busy, opening[0]);
    if (opening[1]) _fs_path_remove(fs->busy, opening[1]);
    if (rpath) tbx_free(rpath);
}

//*****************************************************************
// fs_open_start - Returns the real path to use for opening and tracking the file.
//     It also keeps the file from being moved or removed until _fs_open_finish() is called.
//
//     If the path can't be resolved NULL is returned.  We can't use the original path in
//     this case.  If the symlink is fixed before we open the file we'd be tracking it using the symlink.
//*****************************************************************

char *fs_open_start(lio_fs_t *fs, const char *fname, char **opening)
{
    char *rpath;

    opening[0] = opening[1] = NULL;

    //** NOTE: We skip this if using locks.  In that case the open could be waiting for another thread to close
    //**       the file and the close would be waiting on the move.
    if (fs->enable_internal_lock_mode != 0) return(fs_real_path(fs, fname));

    fs_lock(fs);
    for (;;) {
        while (_fs_path_is_moving(fs, fname)) _fs_wait(fs);
        opening[0] = _fs_path_add(fs->busy, fname);  //** This keeps a symlink from being changed while we use it
        fs_unlock(fs);

        rpath = fs_real_path(fs, fname);

        fs_lock(fs);
        if (rpath == NULL) {
            _fs_open_finish(fs, NULL, opening);
            break;
        }
        if (strcmp(rpath, fname) == 0) break;  //** No symlinks
        if (_fs_path_is_moving(fs, rpath) == 0) {
            opening[1] = _fs_path_add(fs->busy, rpath);
            break;
        }

        //** It's being moved so we need to start over after it's done.  We can't make others wait on us
        //** while we're waiting or we could end up waiting on each other
        _fs_path_remove(fs->busy, opening[0]);
        while (_fs_path_is_moving(fs, rpath)) _fs_wait(fs);
        tbx_free(rpath);
    }
    fs_unlock(fs);

    return(rpath);
}

//*****************************************************************
// fs_open_changed - Returns 1 if the file's real path is different than when
//     we started opening it and 0 otherwise.
//*****************************************************************

int fs_open_changed(lio_fs_t *fs, const char *fname, const char *rpath)
{
    char *now;
    int changed;

    if (strcmp(rpath, fname) == 0) return(0);  //** There aren't any symlinks

    now = fs_real_path(fs, fname);
    if (now == NULL) return(0);
    changed = (strcmp(now, rpath) != 0);
    tbx_free(now);

    return(changed);
}

//*****************************************************************
// _fs_open_denied_errno - Works out the errno for an open the permission check turned down.
//     A missing object or directory fails the check too, and those get ENOENT or ENOTDIR.
//*****************************************************************

static int _fs_open_denied_errno(lio_fs_t *fs, const char *fname, int create)
{
    char *parent_dir, *file;
    int ftype;

    if (lio_fs_exists(fs, fname) != 0) return(EACCES);  //** It's there so it's a real permission problem
    if (!create) return(ENOENT);

    //** Creating it so look at the directory it goes in
    lio_os_path_split(fname, &parent_dir, &file);
    if (file) tbx_free(file);
    ftype = (parent_dir) ? lio_fs_exists(fs, parent_dir) : OS_OBJECT_DIR_FLAG;
    if (parent_dir) tbx_free(parent_dir);

    if (ftype == 0) return(ENOENT);
    if ((ftype & OS_OBJECT_DIR_FLAG) == 0) return(ENOTDIR);
    return(EACCES);
}

//*************************************************************************
// _fs_open_perms - Gets the owner and mode to store if the open makes the file.  If new_mode is NULL the mode's what
//    would be reported without it, plus the exec bits if they were asked for.
//    Returns the number of attributes, which is 0 if they aren't kept for the path.  val should be 64 bytes or more
//*************************************************************************

static int _fs_open_perms(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *rpath, int lflags, const mode_t *new_mode, const char **attr, char *val, int *v_size)
{
    lio_os_authz_local_t dug, *ug_used;
    uid_t uid;
    gid_t gid;
    mode_t mode;
    int ftype;

    *attr = osaz_perms_attr(fs->osaz, rpath);
    if (*attr == NULL) return(0);

    ftype = (lflags & LIO_FIFO_MODE) ? OS_OBJECT_FIFO_FLAG : ((lflags & LIO_SOCKET_MODE) ? OS_OBJECT_SOCKET_FLAG : OS_OBJECT_FILE_FLAG);
    if (lflags & LIO_EXEC_MODE) ftype |= OS_OBJECT_EXEC_FLAG;

    uid = gid = 0;
    mode = ftype_lio2posix(ftype);
    osaz_perms_decode(fs->osaz, rpath, ftype, NULL, 0, &uid, &gid, &mode);
    mode |= S_IRUSR|S_IWUSR;  //** Whoever makes it can use it
    if (lflags & LIO_EXEC_MODE) mode |= (mode & (S_IRUSR|S_IRGRP|S_IROTH)) >> 2;  //** Whoever can read it can run it
    if (new_mode) mode = (mode & S_IFMT) | (*new_mode & 07777);

    ug_used = _fs_get_ug(fs, ug, &dug);
    *v_size = osaz_perms_encode(fs->osaz, rpath, ftype, val, 64, ug_used->uid, ug_used->gid[0], mode);
    _fs_release_ug(fs, ug_used, &dug);
    return(1);
}

//*****************************************************************
// lio_fs_open - Opens a file for I/O
//*****************************************************************

static lio_fd_t *_fs_open(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, int lflags, const mode_t *new_mode)
{
    lio_fd_t *fd;
    fs_open_file_t *fop;
    const char *path;
    const char *name;
    char *opening[2], *rpath;
    char target[OS_PATH_MAX], lpath[OS_PATH_MAX];
    gop_op_status_t status;
    int os_mode, again, err, ftype, oflags, recheck, n_checks, is_there, separate_create, submitted, links, n_extra;
    const char *attr_extra[1], *val_extra[1];
    int v_size_extra[1];
    char perms[64];
    const int max_checks = 10;  //** For when what we're opening keeps being made and removed while we check it
    const int max_links = 40;   //** Broken links followed before it's ELOOP, like Linux

    log_printf(10, "fname=%s lflags=%d O_RDONLY=%d O_WRONLY=%d O_RDWR=%d LIO_READ=%d LIO_WRITE=%d\n", fname, lflags, O_RDONLY, O_WRONLY, O_RDWR, LIO_READ_MODE, LIO_WRITE_MODE);

    FS_MON_OBJ_CREATE("FS_OPEN: fname=%s lflags=%d", fname, lflags);

    //** A FIFO or socket's local end is opened at the end, once the path isn't held.  See below
    lflags |= LIO_DEFER_SPECIAL_MODE;

    if (fs->enable_internal_lock_mode == 1) {
        lflags |= LIO_ILOCK_MODE;  //** Add the internal lock mode
    } else if (fs->enable_internal_lock_mode == 2) { //** Just use tracking so downgrade an write lock
        lflags |= LIO_ILOCK_TRACK_MODE;  //** Add the internal tracking lock mode
    }

    os_mode = (lflags & LIO_WRITE_MODE) ? OS_MODE_WRITE_IMMEDIATE : OS_MODE_READ_IMMEDIATE;
    n_checks = 0;
    submitted = 0;
    is_there = 0;  //** With O_CREAT we start by assuming it's being made.  That's the usual case and saves a lookup
    //** If the checks matter, or the owner's stored for new files, we need to know if the open's going to make it.
    separate_create = (((fs->fs_checks_acls != 0) && (fs->osaz_allows_all == 0)) || (osaz_perms_attr(fs->osaz, NULL) != NULL)) ? 1 : 0;
    name = fname;  //** What's checked and opened.  If it's a broken link this switches to what it points to.  See below
    links = 0;

check_again:
    //** Make sure we can access it.  O_CREAT without O_EXCL on a file that's there just opens it, like open(), so
    //** then it's the file's own access that's checked.  Otherwise it's the create access for its directory.  The open
    //** is told which it is, so if someone else makes or removes it in between, the open fails instead of doing the
    //** other, and we check again.  oflags has what the open is given.  If every check passes, and the owner isn't stored,
    //** none of that's needed.
    //** A broken link is like open(), where O_CREAT makes what it points to and it's ENOENT otherwise.  The open does that
    //** itself.  But with O_EXCL added the open fails on the link, and it's what it points to that needs checking.  So
    //** when a check or the open fails, and it's because it's a broken link, we switch to what it points to.  That's
    //** only looked up once something's failed, so a normal open doesn't pay for it.
    oflags = lflags;
    if ((lflags & LIO_CREATE_MODE) && (is_there == 0)) {
        if (!fs_osaz_object_create(fs, ug, name)) {
            //** They can't make it.  But if it's there and they didn't ask for O_EXCL it's just opened
            if ((lflags & LIO_EXCL_MODE) == 0) {
                ftype = lio_fs_exists(fs, name);
                if (ftype & OS_OBJECT_BROKEN_LINK_FLAG) goto follow_link;  //** It's where it points that's made
                if (ftype & OS_OBJECT_DIR_FLAG) {
                    log_printf(0, "It's a directory: path=%s\n", name);
                    err = EISDIR;
                    goto denied;
                } else if (ftype != 0) {
                    is_there = 1;
                    goto check_again;
                }
            }
            log_printf(0, "Invalid access for create: path=%s\n", name);
            err = _fs_open_denied_errno(fs, name, 1);
            goto denied;
        }
        if (((lflags & LIO_EXCL_MODE) == 0) && (separate_create)) oflags |= LIO_EXCL_MODE;  //** Don't open one someone else made
    } else {
        if (!fs_osaz_object_access(fs, ug, name, os_mode)) {
            if (lio_fs_exists(fs, name) & OS_OBJECT_BROKEN_LINK_FLAG) goto follow_link;  //** The link's own access doesn't matter
            err = _fs_open_denied_errno(fs, name, 0);
            if ((is_there) && (err == ENOENT) && (n_checks < max_checks)) {  //** Removed since we looked, so it's made after all
                n_checks++;
                is_there = 0;
                goto check_again;
            }
            log_printf(0, "Invalid access: path=%s\n", name);
            goto denied;
        }
        if ((lflags & LIO_CREATE_MODE) && (separate_create)) oflags &= ~LIO_CREATE_MODE;  //** Don't make one if someone removes it
    }

    //** Ok we can access the file if we made it here
    if (submitted == 0) TBX_STATS_INC(fs->stats.op[FS_SLOT_FOPEN].submitted);
    submitted = 1;
    fd = NULL;
    status = gop_failure_status;
    do {  //** If it fails because a symlink was changed then we try again
        again = 0;
        rpath = fs_open_start(fs, name, opening);  //** This keeps it from being moved until it's added to the open files
        if (rpath == NULL) break;

        n_extra = 0;
        if (oflags & LIO_CREATE_MODE) {  //** Store who owns it if that's kept
            n_extra = _fs_open_perms(fs, ug, rpath, oflags, new_mode, &attr_extra[0], perms, &v_size_extra[0]);
            val_extra[0] = perms;
        }
        status = gop_sync_exec_status(lio_open_attrs_gop(fs->lc, fs->lc->creds, rpath, oflags, fs->id, &fd, fs->internal_locks_max_wait, attr_extra, val_extra, v_size_extra, n_extra));
        log_printf(2, "fname=%s name=%s rpath=%s fd=%p\n", fname, name, rpath, fd);
        if (fd == NULL) {
            again = fs_open_changed(fs, name, rpath);
            fs_lock(fs);
            _fs_open_finish(fs, rpath, opening);
            fs_unlock(fs);
        }
    } while (again);

    //** If someone else made or removed it after we checked, the open did nothing, so check it again
    if ((fd == NULL) && (oflags != lflags)) {
        if (is_there) {
            recheck = (status.error_code == -ENOENT);
            if ((recheck) && (lio_fs_exists(fs, name) & OS_OBJECT_BROKEN_LINK_FLAG)) goto follow_link;
        } else {
            recheck = (status.error_code == -EEXIST);
        }
        n_checks++;
        if ((recheck) && (n_checks < max_checks)) {
            log_printf(1, "It was made or removed while we checked it.  Checking again.  path=%s n_checks=%d\n", name, n_checks);
            is_there = (is_there) ? 0 : 1;
            goto check_again;
        }
    }

    if (fd == NULL) {  //** The open's error code is a negative errno.  If there isn't one it's a remote problem
        log_printf(0, "Failed opening file!  path=%s errno=%d\n", fname, status.error_code);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_FOPEN].finished);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_FOPEN].errors);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("open failed errno=%d", status.error_code);
        if (status.error_code != 0) {
            errno = (status.error_code < 0) ? -status.error_code : status.error_code;
        } else {
            errno = (rpath == NULL) ? ENOENT : EREMOTEIO;  //** No rpath means a symlink in the path couldn't be followed
        }
        return(NULL);
    }

    fs_lock(fs);
    path = _fs_open_file_path(fs, fd);
    fop = apr_hash_get(fs->open_files, path, APR_HASH_KEY_STRING);
    if ((fop) && (fop->sid != fd->fh->sid)) {  //** It's a different file which means it was replaced without us knowing about it
        apr_hash_set(fs->open_files, path, APR_HASH_KEY_STRING, NULL);
        fop->remove_on_close = 0;
        fop = NULL;
    }
    if (fop == NULL) {
        tbx_type_malloc_clear(fop, fs_open_file_t, 1);
        fop->fname = tbx_stk_strdup(path);
        fop->sid = fd->fh->sid;
        fop->ftype = fd->ftype;
        if (fd->fh->is_special) fop->special = 1;  //** Its local end isn't open yet
        apr_hash_set(fs->open_files, fop->fname, APR_HASH_KEY_STRING, fop);
    }
    fop->ref_count++;
    fd->fs_fop = fop;

    //** The name the file handle is using could have been closed after we opened the file, see _fs_switch_to_other_name().
    if (apr_hash_get(fs->open_files, fd->fh->fname, APR_HASH_KEY_STRING) == NULL) {
        lio_lock(fs->lc);
        apr_thread_mutex_lock(fd->fh->lock);
        if (fd->fh->remove_on_close == 0) _lio_file_handle_set_fname(fd->fh, fop->fname);
        apr_thread_mutex_unlock(fd->fh->lock);
        lio_unlock(fs->lc);
    }

    _fs_open_finish(fs, rpath, opening);
    fs_unlock(fs);

    //** Now a FIFO or socket's local end.  Opening a FIFO waits for its other end.  A remove or rename of the path
    //** waits while it's held, and new opens of it wait for them.  So if it were still held the other end couldn't be
    //** opened from this process.
    if (fd->fh->is_special) {
        err = lio_open_special_end(fd);
        if (err != 0) {
            log_printf(0, "Failed opening the local end!  path=%s errno=%d\n", fname, err);
            TBX_STATS_INC(fs->stats.op[FS_SLOT_FOPEN].finished);
            TBX_STATS_INC(fs->stats.op[FS_SLOT_FOPEN].errors);
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("local end failed errno=%d", err);
            lio_fs_close(fs, fd);
            errno = -err;
            return(NULL);
        }
    }

    //** See if we have WQ enabled
    if (fs->n_merge > 0) lio_wq_enable(fd, fs->n_merge);

    TBX_STATS_INC(fs->stats.op[FS_SLOT_FOPEN].finished);
    FS_MON_OBJ_DESTROY();
    errno = 0;
    return(fd);

follow_link:  //** name is a broken link so it's what it points to that's checked and opened
    if (links >= max_links) {
        log_printf(0, "Too many links: fname=%s name=%s\n", fname, name);
        err = ELOOP;
        goto denied;
    }
    links++;
    if (lio_symlink_target(fs->lc, fs->lc->creds, name, target) != 0) {  //** It's not a link now so look again
        is_there = 0;
        goto check_again;
    }
    if (lio_realpath(fs->lc, fs->lc->creds, target, lpath) != 0) {  //** It points into a directory that's not there.  This works on a missing name, unlike lio_fs_realpath()
        log_printf(0, "The link's target can't be reached: fname=%s name=%s target=%s\n", fname, name, target);
        err = ENOENT;
        goto denied;
    }
    log_printf(1, "Following the broken link: fname=%s name=%s target=%s\n", fname, name, lpath);
    name = lpath;
    is_there = 0;
    goto check_again;

denied:  //** Failed an access check.  err has the errno
    if (submitted) TBX_STATS_INC(fs->stats.op[FS_SLOT_FOPEN].finished);  //** It was counted as submitted when it was tried
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FOPEN].errors);
    FS_MON_OBJ_DESTROY_MESSAGE_ERROR("denied errno=%d", err);
    errno = err;
    return(NULL);
}

//*************************************************************************

lio_fd_t *lio_fs_open(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, int lflags)
{
    return(_fs_open(fs, ug, fname, lflags, NULL));
}

//*************************************************************************
// lio_fs_open_mode - Same as lio_fs_open() but with the mode for a file it makes, like open().  It's used as is, so
//    the caller applies its umask.  If the OSAZ doesn't keep the mode for the path only the exec bit matters.
//*************************************************************************

lio_fd_t *lio_fs_open_mode(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, int lflags, mode_t mode)
{
    if (lflags & LIO_CREATE_MODE) {
        lflags &= ~LIO_EXEC_MODE;
        if (mode & (S_IXUSR|S_IXGRP|S_IXOTH)) lflags |= LIO_EXEC_MODE;
    }
    return(_fs_open(fs, ug, fname, lflags, &mode));
}

//*****************************************************************
// _fs_open_by_other_name - Returns the entry for another name, i.e. a hard
//     link, being used to access the file or NULL if there isn't one.
//
//     NOTE: The fs lock should be held
//*****************************************************************

fs_open_file_t *_fs_open_by_other_name(lio_fs_t *fs, lio_fd_t *fd, fs_open_file_t *fop)
{
    apr_hash_index_t *hi;
    fs_open_file_t *other;

    if (fd->fh->ref_count <= 1) return(NULL);  //** We're the only one using it so no need to search

    for (hi=apr_hash_first(NULL, fs->open_files); hi; hi = apr_hash_next(hi)) {
        apr_hash_this(hi, NULL, NULL, (void **)&other);
        if ((other != fop) && (other->sid == fop->sid)) return(other);
    }

    return(NULL);
}

//*****************************************************************
// _fs_switch_to_other_name - All the hard links share the same file handle and
//     it uses one of the names to update the metadata.  The name being closed
//     can now be removed or renamed without us knowing about it so if the file
//     is open using another name make sure the handle isn't using this one.
//
//     Returns 1 if the file is open using another name and 0 otherwise
//
//     NOTE: The fs lock should be held
//*****************************************************************

int _fs_switch_to_other_name(lio_fs_t *fs, lio_fd_t *fd, fs_open_file_t *fop)
{
    lio_file_handle_t *fh = fd->fh;
    fs_open_file_t *other;

    other = _fs_open_by_other_name(fs, fd, fop);
    if (other == NULL) return(0);

    lio_lock(fs->lc);
    apr_thread_mutex_lock(fh->lock);
    if (strcmp(fh->fname, fop->fname) == 0) {
        //** If the handle is going to remove the name then it has to keep using it, unless we're the one removing it
        if ((fh->remove_on_close == 0) || (fop->remove_on_close)) {
            _lio_file_handle_set_fname(fh, other->fname);
            fh->remove_on_close = 0;
        }
    }
    apr_thread_mutex_unlock(fh->lock);
    lio_unlock(fs->lc);

    return(1);
}

//*****************************************************************
// _fs_link_count - Returns the number of names the file has
//*****************************************************************

int _fs_link_count(lio_fs_t *fs, const char *fname)
{
    char *key[2] = { "os.link_count", "system.exnode" };  //** The exnode is never cached so this makes sure the count comes from the LServer
    char *val[2];
    int v_size[2];
    int n = 0;

    val[0] = val[1] = NULL;
    v_size[0] = v_size[1] = -fs->lc->max_attr;
    lio_get_multiple_attrs(fs->lc, fs->lc->creds, fname, fs->id, key, (void **)val, v_size, 2, 1);
    if (val[0]) {
        sscanf(val[0], "%d", &n);
        tbx_free(val[0]);
    }
    if (val[1]) tbx_free(val[1]);

    return(n);
}

//*****************************************************************
// _fs_wait_for_moves - Wait for any moves to finish since the name is changing
//
//     NOTE: The fs lock should be held.  It's released while waiting.
//*****************************************************************

void _fs_wait_for_moves(lio_fs_t *fs, fs_open_file_t *fop)
{
    while (((fop->ref_count == 1) && (fop->move_count > 0)) || (_fs_path_is_moving(fs, fop->fname))) _fs_wait(fs);
}

//*****************************************************************
// _fs_remove_on_close - Flags the file handle to remove the file when it's closed.
//
//     Returns 1 if the handle is already removing a different name
//*****************************************************************

int _fs_remove_on_close(lio_fs_t *fs, lio_fd_t *fd, fs_open_file_t *fop)
{
    lio_file_handle_t *fh = fd->fh;
    int in_use = 0;

    lio_lock(fs->lc);
    apr_thread_mutex_lock(fh->lock);
    if (strcmp(fh->fname, fop->fname) != 0) {
        if (fh->remove_on_close) {
            in_use = 1;
        } else {
            _lio_file_handle_set_fname(fh, fop->fname);
        }
    }
    fh->remove_on_close = 1;
    apr_thread_mutex_unlock(fh->lock);
    lio_unlock(fs->lc);

    return(in_use);
}

//*****************************************************************
// lio_fs_close - Closes a file
//*****************************************************************

int lio_fs_close(lio_fs_t *fs, lio_fd_t *fd)
{
    fs_open_file_t *fop;
    char *fname, *closing;
    int err, n_links, remove_name;

    n_links = remove_name = 0;
    closing = NULL;

    FS_MON_OBJ_CREATE("FS_CLOSE: fname=%s", fd->path);
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FCLOSE].submitted);

    //** We lock overthe whole close process to make sure an immediate stat call
    //** doesn't get stale information.
    //** NOTE: We can't look it up using fh->fname since all the hard links share it.
    fs_lock(fs);
    fop = fd->fs_fop;
    if (fop) {
        _fs_wait_for_moves(fs, fop);

        //** If we're going to remove it but it's also open using another name then we need to see if it's a hard link.
        //** It's kept in the open files while we check so that nobody else tries to remove it.
        if ((fop->ref_count == 1) && (fop->remove_on_close) && (_fs_open_by_other_name(fs, fd, fop))) {
            fname = tbx_stk_strdup(fop->fname);
            fs_unlock(fs);
            n_links = _fs_link_count(fs, fname);
            fs_lock(fs);
            tbx_free(fname);
            _fs_wait_for_moves(fs, fop);
        }

        fop->ref_count--;
        if (fop->ref_count > 0) {
            fop = NULL;  //** The name is still being used
        } else {  //** Last one so remove it.
            if (apr_hash_get(fs->open_files, fop->fname, APR_HASH_KEY_STRING) == fop) apr_hash_set(fs->open_files, fop->fname, APR_HASH_KEY_STRING, NULL);

            if (fop->remove_on_close == 0) {
                _fs_switch_to_other_name(fs, fd, fop);
            } else if ((n_links > 1) && (_fs_switch_to_other_name(fs, fd, fop))) {
                remove_name = 1;   //** It's also open as a hard link so we just get rid of this name
            } else {  //** Nothing else is using it so remove it when the file handle is closed
                remove_name = _fs_remove_on_close(fs, fd, fop);
            }
        }

        //** This keeps it from being moved or removed while we're storing any changes
        closing = _fs_path_add(fs->busy, fd->fh->fname);
    }
    fs_unlock(fs);

    err = gop_sync_exec(lio_close_gop(fd)); // ** Close it but keep track of the error

    if (remove_name) {
        if (gop_sync_exec(lio_remove_gop(fs->lc, fs->lc->creds, fop->fname, NULL, 0)) != OP_STATE_SUCCESS) err = OP_STATE_FAILURE;
    }

    if (closing) {
        fs_lock(fs);
        _fs_path_remove(fs->busy, closing);
        fs_unlock(fs);
    }

    if (fop) {
        if (fop->prev_fname) tbx_free(fop->prev_fname);
        tbx_free(fop->fname);
        tbx_free(fop);
    }

    if (err != OP_STATE_SUCCESS) {
        log_printf(0, "Failed closing file!\n");
        TBX_STATS_INC(fs->stats.op[FS_SLOT_FCLOSE].errors);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_FCLOSE].finished);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EREMOTEIO");
        return(-EREMOTEIO);
    }

    TBX_STATS_INC(fs->stats.op[FS_SLOT_FCLOSE].finished);
    FS_MON_OBJ_DESTROY();
    return(0);
}

//*****************************************************************
// _fs_open_file_is_moving - Returns 1 if the open file is being moved and 0 otherwise
//
//     NOTE: The fs lock should be held
//*****************************************************************

int _fs_open_file_is_moving(lio_fs_t *fs, fs_open_file_t *fop)
{
    return((fop->move_count > 0) || (_fs_path_is_moving(fs, fop->fname)));
}

//*****************************************************************
// _fs_open_file_by_inode - Returns the open file using the inode or NULL if it's not open
//
//     NOTE: The fs lock should be held
//*****************************************************************

fs_open_file_t *_fs_open_file_by_inode(lio_fs_t *fs, ex_id_t ino)
{
    lio_file_handle_t *fh;
    fs_open_file_t *fop = NULL;

    lio_lock(fs->lc);
    fh = _lio_get_file_handle(fs->lc, ino);
    if (fh) {
        fop = apr_hash_get(fs->open_files, fh->fname, APR_HASH_KEY_STRING);
        if ((fop) && (fop->sid != fh->sid)) fop = NULL;  //** The name is being used by something else
    }
    lio_unlock(fs->lc);

    return(fop);
}

//*****************************************************************
// fs_open_file_stat - Does a stat on the open file.  The file could've been renamed or
//     removed after it was opened so it uses the file's current name and keeps it from
//     being moved until it's done.
//
//     NOTE: The fs lock should be held and the file isn't being moved.  The lock is released on return
//*****************************************************************

int fs_open_file_stat(lio_fs_t *fs, lio_os_authz_local_t *ug, fs_open_file_t *fop, ex_id_t ino, struct stat *sbuf, int no_cache_stat_if_file)
{
    char *busy;
    int err, ftype;

    busy = _fs_path_add(fs->busy, fop->fname);
    fs_unlock(fs);

    err = lio_fs_stat_full(fs, ug, busy, sbuf, &ftype, NULL, 1, no_cache_stat_if_file);

    fs_lock(fs);
    _fs_path_remove(fs->busy, busy);
    fs_unlock(fs);

    //** Make sure it's the same file.  Another client could have replaced it
    if ((err == 0) && ((ex_id_t)sbuf->st_ino != ino)) err = -ENOENT;

    return(err);
}

//*****************************************************************
// lio_fs_fd_path_hold - Returns the open file's current name, for running path based
//     calls on an open file like fchmod().  That's where it was renamed or moved to if
//     it was removed.  The file can't be moved again until lio_fs_fd_path_release() is
//     called, so don't rename or remove anything in between.
//*****************************************************************

const char *lio_fs_fd_path_hold(lio_fs_t *fs, lio_fd_t *fd)
{
    fs_open_file_t *fop = fd->fs_fop;
    char *busy;

    if (fop == NULL) return(fd->path);

    fs_lock(fs);
    while (_fs_open_file_is_moving(fs, fop)) _fs_wait(fs);
    busy = _fs_path_add(fs->busy, fop->fname);
    fs_unlock(fs);

    return(busy);
}

//*****************************************************************
// lio_fs_fd_path_release - Lets the file be moved again after lio_fs_fd_path_hold()
//*****************************************************************

void lio_fs_fd_path_release(lio_fs_t *fs, lio_fd_t *fd, const char *path)
{
    if (fd->fs_fop == NULL) return;

    fs_lock(fs);
    _fs_path_remove(fs->busy, (char *)path);
    fs_unlock(fs);
}

//*****************************************************************
// lio_fs_fstat - Does a stat on the open file.
//*****************************************************************

int lio_fs_fstat(lio_fs_t *fs, lio_fd_t *fd, struct stat *sbuf)
{
    fs_open_file_t *fop = fd->fs_fop;
    int ftype;

    if (fop == NULL) return(lio_fs_stat_full(fs, NULL, fd->path, sbuf, &ftype, NULL, 1, 0));

    fs_lock(fs);
    while (_fs_open_file_is_moving(fs, fop)) _fs_wait(fs);
    return(fs_open_file_stat(fs, NULL, fop, fd->fh->ino, sbuf, 0));
}

//*****************************************************************
// lio_fs_stat_open_inode - Does a stat on the inode if it's an open file.
//     Returns -ENOENT if it's not open
//*****************************************************************

int lio_fs_stat_open_inode(lio_fs_t *fs, lio_os_authz_local_t *ug, ex_id_t ino, struct stat *sbuf, int no_cache_stat_if_file)
{
    fs_open_file_t *fop;

    fs_lock(fs);
    while ((fop = _fs_open_file_by_inode(fs, ino)) != NULL) {  //** It could be closed while we're waiting
        if (_fs_open_file_is_moving(fs, fop) == 0) return(fs_open_file_stat(fs, ug, fop, ino, sbuf, no_cache_stat_if_file));
        _fs_wait(fs);
    }
    fs_unlock(fs);

    return(-ENOENT);
}

//***********************************************************************
// lio_fs_seek - Sets the file position
//***********************************************************************

off_t lio_fs_seek(lio_fs_t *fs, lio_fd_t *fd, off_t offset, int whence)
{
    if (fd->fh->is_special) return(-ESPIPE);  //** A FIFO or socket has no position, like a pipe

    return(lio_seek(fd, offset, whence));
}

//***********************************************************************
// lio_fs_tell - Return the current position
//***********************************************************************

off_t lio_fs_tell(lio_fs_t *fs, lio_fd_t *fd)
{
    return(lio_tell(fd));
}

//***********************************************************************
// lio_fs_size - Return the file size
//***********************************************************************

off_t lio_fs_size(lio_fs_t *fs, lio_fd_t *fd)
{
    return(lio_size_fh(fd->fh));
}

//*****************************************************************
// lio_fs_pread - Reads data from a file using the give offset
//    NOTE: Uses the FS readahead hints
//          if off < 0 then the current buffer position is used
//*****************************************************************

ssize_t lio_fs_pread(lio_fs_t *fs, lio_fd_t *fd, char *buf, size_t size, off_t off)
{
    ex_off_t nbytes;
    apr_time_t now;
    double dt;

    ex_off_t t1, t2, dti;
    t1 = size;
    t2 = off;

    if (fd == NULL) {
        log_printf(0, "ERROR: Got a null file desriptor\n");
        return(-EBADF);
    }

    FS_MON_OBJ_CREATE_IRATE(size, "FS_PREAD: off=" OT " size=" ST, off, size);
    log_printf(2, "fname=%s size=" XOT " off=" XOT " fd=%p\n", fd->path, t1, t2, fd);

    if (size > SSIZE_MAX) {  //** No buffer is that big so Linux fails it too.  lio_read() would get a negative size
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EFAULT");
        return(-EFAULT);
    }

    if ((off >= 0) && (fd->fh->is_special)) {  //** A FIFO or socket has no position, like a pipe
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ESPIPE");
        return(-ESPIPE);
    }

    tbx_monitor_obj_reference(&mo, &(fd->fh->mo));

    now = apr_time_now();

    //** Do the read op
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FREAD_OPS].submitted);
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_FREAD_BYTES].submitted, size);
    nbytes = lio_read(fd, buf, size, off, fs->rw_hints);
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FREAD_OPS].finished);
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_FREAD_BYTES].finished, size);
    dti = apr_time_now() - now;
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_IO_DT].submitted, dti);
    segment_lock(fd->fh->seg);
    fd->tally_dt[0] += dti;
    segment_unlock(fd->fh->seg);

    dt = apr_time_now() - now;
    dt /= APR_USEC_PER_SEC;
    log_printf(2, "END fname=%s seg=" XIDT " size=" XOT " off=%zu nbytes=" XOT " dt=%lf\n", fd->path, segment_id(fd->fh->seg), t1, t2, nbytes, dt);
    tbx_log_flush();

    FS_MON_OBJ_DESTROY();
    return(nbytes);
}

//*****************************************************************
// lio_fs_readv - Does a IOvec Read operation
//*****************************************************************

ssize_t lio_fs_readv(lio_fs_t *fs, lio_fd_t *fd, const struct iovec *iov, int iovcnt, off_t offset)
{
    ex_off_t n, nbytes, dti;
    int i;
    apr_time_t now;

    nbytes = 0;
    for (i=0; i<iovcnt; i++) {  //** The total has to fit in a ssize_t.  These are the errors Linux gives
        if (iov[i].iov_len > SSIZE_MAX) return(-EINVAL);
        if (iov[i].iov_len > (size_t)(SSIZE_MAX - nbytes)) return(-EFAULT);  //** No buffers are that big
        nbytes += iov[i].iov_len;
    }

    FS_MON_OBJ_CREATE_IRATE(nbytes, "FS_READV: n_iov=%d off=" OT " size=" XOT, iovcnt, offset, nbytes);
    if ((offset >= 0) && (fd->fh->is_special)) {  //** A FIFO or socket has no position, like a pipe
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ESPIPE");
        return(-ESPIPE);
    }
    tbx_monitor_obj_reference(&mo, &(fd->fh->mo));

    now = apr_time_now();
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FREAD_OPS].submitted);
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_FREAD_BYTES].submitted, nbytes);
    n = lio_readv(fd, (struct iovec *)iov, iovcnt, nbytes, offset, NULL);
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FREAD_OPS].finished);
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_FREAD_BYTES].finished, nbytes);
    dti = apr_time_now() - now;
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_IO_DT].submitted, dti);
    segment_lock(fd->fh->seg);
    fd->tally_dt[0] += dti;
    segment_unlock(fd->fh->seg);

    FS_MON_OBJ_DESTROY();

    return(n);  //** This can be less than what was asked for if we hit the EOF
}

//*****************************************************************
// lio_fs_read - Normal reading from the current file position
//*****************************************************************

ssize_t lio_fs_read(lio_fs_t *fs, lio_fd_t *fd, char *buf, size_t size)
{
    return(lio_fs_pread(fs, fd, buf, size, -1));
}

//*****************************************************************
// _fs_rw_ex_error - The return for lio_fs_read_ex() and lio_fs_write_ex().  The errnos the I/O's own checks give are
//    passed back, like EINVAL for a bad range.  Any other failure, like one from a depot, is EIO.
//*****************************************************************

static int _fs_rw_ex_error(gop_op_status_t status)
{
    if (status.op_status == OP_STATE_SUCCESS) return(0);
    if ((status.error_code == -EINVAL) || (status.error_code == -EBADF) || (status.error_code == -EFBIG)) return(status.error_code);
    return(-EIO);
}

//*****************************************************************
// lio_fs_read_ex - Performs a multi-offset, ie gather, read
//*****************************************************************

int lio_fs_read_ex(lio_fs_t *fs, lio_fd_t *fd, int n_ex_iov, ex_tbx_iovec_t *ex_iov, const struct iovec *iov, int iovcnt, size_t iov_nbytes, off_t iov_off)
{
    tbx_tbuf_t tbuf;
    gop_op_status_t status;
    apr_time_t now;
    ex_off_t dti;

    FS_MON_OBJ_CREATE_IRATE(iov_nbytes, "FS_READ_EX: n_ex=%d n_iov=%d off[0]=" OT " size=" XOT, n_ex_iov, iovcnt, (n_ex_iov > 0) ? ex_iov[0].offset : 0, iov_nbytes);  //** There may not be any ranges
    tbx_monitor_obj_reference(&mo, &(fd->fh->mo));

    tbx_tbuf_vec(&tbuf, iov_nbytes, iovcnt, (struct iovec *)iov);

    now = apr_time_now();
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FREAD_OPS].submitted);
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_FREAD_BYTES].submitted, iov_nbytes);
    status = gop_sync_exec_status(lio_read_ex_gop(fd, n_ex_iov, ex_iov, &tbuf, iov_off, NULL));
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FREAD_OPS].finished);
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_FREAD_BYTES].finished, iov_nbytes);
    dti = apr_time_now() - now;
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_IO_DT].submitted, dti);
    segment_lock(fd->fh->seg);
    fd->tally_dt[0] += dti;
    segment_unlock(fd->fh->seg);

    FS_MON_OBJ_DESTROY();

    return(_fs_rw_ex_error(status));
}

//*****************************************************************
// lio_fs_pwrite - Writes data to a file
//    NOTE: Uses the FS readahead hints
//          if off < 0 then the current buffer position is used
//*****************************************************************

ssize_t lio_fs_pwrite(lio_fs_t *fs, lio_fd_t *fd, const char *buf, size_t size, off_t off)
{
    ex_off_t nbytes;
    apr_time_t now;
    double dt;

    ex_off_t t1, t2, dti;
    t1 = size;
    t2 = off;

    if (fd == NULL) {
        log_printf(0, "ERROR: Got a null LFS handle\n");
        return(-EBADF);
    }

    FS_MON_OBJ_CREATE_IRATE(size, "FS_PWRITE: off=" OT " size=" ST, off, size);

    log_printf(2, "fname=%s size=" XOT " off=" XOT " fd=%p\n", fd->path, t1, t2, fd);
    tbx_log_flush();

    if (size > SSIZE_MAX) {  //** No buffer is that big so Linux fails it too.  lio_write() would get a negative size
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EFAULT");
        return(-EFAULT);
    }

    if ((off >= 0) && (fd->fh->is_special)) {  //** A FIFO or socket has no position, like a pipe
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ESPIPE");
        return(-ESPIPE);
    }

    tbx_monitor_obj_reference(&mo, &(fd->fh->mo));

    now = apr_time_now();

    //** Do the write op
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FWRITE_OPS].submitted);
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_FWRITE_BYTES].submitted, size);
    nbytes = lio_write(fd, (char *)buf, size, off, fs->rw_hints);
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FWRITE_OPS].finished);
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_FWRITE_BYTES].finished, size);
    dti = apr_time_now() - now;
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_IO_DT].finished, dti);
    segment_lock(fd->fh->seg);
    fd->tally_dt[1] += dti;
    segment_unlock(fd->fh->seg);

    dt = apr_time_now() - now;

    dt /= APR_USEC_PER_SEC;
    log_printf(2, "END fname=%s seg=" XIDT " size=" XOT " off=" XOT " nbytes=" XOT " dt=%lf\n", fd->path, segment_id(fd->fh->seg), t1, t2, nbytes, dt);
    tbx_log_flush();

    FS_MON_OBJ_DESTROY();

    return(nbytes);
}

//*****************************************************************
// lio_fs_write - Normal writinging from the current file position
//*****************************************************************

ssize_t lio_fs_write(lio_fs_t *fs, lio_fd_t *fd, const char *buf, size_t size)
{
    return(lio_fs_pwrite(fs, fd, buf, size, -1));
}

//*****************************************************************
// lio_fs_writev - Does a IOvec write operation
//*****************************************************************

ssize_t lio_fs_writev(lio_fs_t *fs, lio_fd_t *fd, const struct iovec *iov, int iovcnt, off_t offset)
{
    ex_off_t n, nbytes, dti;
    int i;
    apr_time_t now;

    nbytes = 0;
    for (i=0; i<iovcnt; i++) {  //** The total has to fit in a ssize_t.  These are the errors Linux gives
        if (iov[i].iov_len > SSIZE_MAX) return(-EINVAL);
        if (iov[i].iov_len > (size_t)(SSIZE_MAX - nbytes)) return(-EFAULT);  //** No buffers are that big
        nbytes += iov[i].iov_len;
    }

    FS_MON_OBJ_CREATE_IRATE(nbytes, "FS_WRITEV: n_iov=%d off=" OT " size=" XOT, iovcnt, offset, nbytes);
    if ((offset >= 0) && (fd->fh->is_special)) {  //** A FIFO or socket has no position, like a pipe
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ESPIPE");
        return(-ESPIPE);
    }
    tbx_monitor_obj_reference(&mo, &(fd->fh->mo));

    now = apr_time_now();
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FWRITE_OPS].submitted);
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_FWRITE_BYTES].submitted, nbytes);
    n = lio_writev(fd, (struct iovec *)iov, iovcnt, nbytes, offset, NULL);
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FWRITE_OPS].finished);
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_FWRITE_BYTES].finished, nbytes);
    dti = apr_time_now() - now;
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_IO_DT].finished, dti);
    segment_lock(fd->fh->seg);
    fd->tally_dt[1] += dti;
    segment_unlock(fd->fh->seg);

    FS_MON_OBJ_DESTROY();

    return(n);  //** This is the error if it failed
}

//*****************************************************************
// lio_fs_write_ex - Performs a multi-offset, ie scatter,  write
//*****************************************************************

int lio_fs_write_ex(lio_fs_t *fs, lio_fd_t *fd, int n_ex_iov, ex_tbx_iovec_t *ex_iov, const struct iovec *iov, int iovcnt, size_t iov_nbytes, off_t iov_off)
{
    tbx_tbuf_t tbuf;
    gop_op_status_t status;
    apr_time_t now;
    ex_off_t dti;

    FS_MON_OBJ_CREATE_IRATE(iov_nbytes, "FS_WRITE_EX: n_ex=%d n_iov=%d off[0]=" OT " size=" XOT, n_ex_iov, iovcnt, (n_ex_iov > 0) ? ex_iov[0].offset : 0, iov_nbytes);  //** There may not be any ranges
    tbx_monitor_obj_reference(&mo, &(fd->fh->mo));

    tbx_tbuf_vec(&tbuf, iov_nbytes, iovcnt, (struct iovec *)iov);

    now = apr_time_now();
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FWRITE_OPS].submitted);
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_FWRITE_BYTES].submitted, iov_nbytes);
    status = gop_sync_exec_status(lio_write_ex_gop(fd, n_ex_iov, ex_iov, &tbuf, iov_off, NULL));
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FWRITE_OPS].finished);
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_FWRITE_BYTES].finished, iov_nbytes);
    dti = apr_time_now() - now;
    TBX_STATS_ADD(fs->stats.op[FS_SLOT_IO_DT].finished, dti);
    segment_lock(fd->fh->seg);
    fd->tally_dt[1] += dti;
    segment_unlock(fd->fh->seg);

    FS_MON_OBJ_DESTROY();

    return(_fs_rw_ex_error(status));
}

//*****************************************************************
// lio_fs_flush - Flushes any data to backing store
//*****************************************************************

int lio_fs_flush(lio_fs_t *fs, lio_fd_t *fd)
{
    int err;
    gop_op_status_t status;
    apr_time_t now;
    double dt;

    now = apr_time_now();

    if (fd == NULL) {
        return(-EBADF);
    }

    log_printf(2, "START fname=%s\n", fd->path);

    FS_MON_OBJ_CREATE("FS_FLUSH");
    tbx_monitor_obj_reference(&mo, &(fd->fh->mo));

    TBX_STATS_INC(fs->stats.op[FS_SLOT_FLUSH].submitted);
    status = gop_sync_exec_status(lio_flush_gop(fd, 0, -1));
    err = status.op_status;
    TBX_STATS_INC(fs->stats.op[FS_SLOT_FLUSH].finished);
    segment_lock(fd->fh->seg);
    fd->tally_dt[2] += (apr_time_now() - now);
    fd->tally_ops[2]++;
    segment_unlock(fd->fh->seg);

    if (err != OP_STATE_SUCCESS) {
        TBX_STATS_INC(fs->stats.op[FS_SLOT_FLUSH].errors);
        if (status.error_code == -EINVAL) {  //** A FIFO or socket, like fsync()
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EINVAL");
            return(-EINVAL);
        }
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EIO");
        return(-EIO);
    }

    FS_MON_OBJ_DESTROY();

    dt = apr_time_now() - now;
    dt /= APR_USEC_PER_SEC;
    log_printf(2, "END fname=%s dt=%lf\n", fd->path, dt);
    tbx_log_flush();

    return(0);
}


//*****************************************************************
// lio_fs_copy_file_range - Copies data between files
//*****************************************************************

ex_off_t lio_fs_copy_file_range(lio_fs_t *fs, lio_fd_t *fd_in, off_t offset_in, lio_fd_t *fd_out, off_t offset_out, size_t size)
{
    int err;
    gop_op_status_t status;
    ex_off_t ssize, nbytes;

    if (fd_in == NULL) {
        log_printf(0, "ERROR: Got a null LFS fd_in handle\n");
        return(-EBADF);
    }

    if (fd_out == NULL) {
        log_printf(0, "ERROR: Got a null LFS fd_out handle\n");
        return(-EBADF);
    }

    log_printf(2, "START copy_file_range src=%s dest=%s\n", fd_in->path, fd_out->path);

    //** Like copy_file_range() the source has to be open for reading and the destination for writing, but not
    //** appending, or it's EBADF.  That comes before the offsets, like Linux.  Before, the copy was done anyway, so a
    //** handle opened read only could be written.  FUSE never sends these since the kernel checks first.
    if (((fd_in->mode & LIO_READ_MODE) == 0) || ((fd_out->mode & LIO_WRITE_MODE) == 0) || (fd_out->mode & LIO_APPEND_MODE)) {
        log_printf(1, "ERROR: Bad handle mode! src=%s mode=%d dest=%s mode=%d\n", fd_in->path, fd_in->mode, fd_out->path, fd_out->mode);
        return(-EBADF);
    }

    //** Like copy_file_range() a negative offset is EINVAL, even with nothing to copy.  The copy fails it and that came
    //** back as EIO.  Before that, a small file's copy read or wrote the memory in front of its data.
    if ((offset_in < 0) || (offset_out < 0)) {
        log_printf(1, "ERROR: Negative offset! src=%s dest=%s offset_in=" OT " offset_out=" OT "\n", fd_in->path, fd_out->path, offset_in, offset_out);
        return(-EINVAL);
    }

    //** Only what's in the source can be copied.  Like copy_file_range() we return how much that was, so it comes up
    //** short at the end of the source and is 0 past it, which tells the caller it's done.
    ssize = lio_size(fd_in);
    nbytes = (offset_in < ssize) ? ssize - offset_in : 0;
    if (size < (size_t)nbytes) nbytes = size;

    //** Like a write, it's EFBIG if the destination starts at or past the biggest a file can be, even with nothing to
    //** copy, and it's cut short if it crosses it.  Otherwise the copy fails it and that's EIO.
    if (offset_out >= fd_out->lc->max_file_size) {
        log_printf(1, "ERROR: Past max_file_size! dest=%s offset_out=" OT "\n", fd_out->path, offset_out);
        return(-EFBIG);
    }
    if (nbytes > fd_out->lc->max_file_size - offset_out) nbytes = fd_out->lc->max_file_size - offset_out;
    if (nbytes == 0) return(0);

    FS_MON_OBJ_CREATE_IRATE(size, "FS_COPY_FILE_RANGE: fin=%s fout=%s off_in=" OT " off_out=" OT " size=" ST, fd_in->fh->fname, fd_out->fh->fname, offset_in, offset_out, size);
    tbx_monitor_obj_reference(&mo, &(fd_in->fh->mo));
    tbx_monitor_obj_reference(&mo, &(fd_out->fh->mo));

    //** Do the copy op.  The errnos the copy's own checks give are passed back, like EINVAL for overlapping ranges in
    //** the same file.  Any other failure, like one from a depot, is EIO.
    status = gop_sync_exec_status(lio_cp_lio2lio_gop(fd_in, fd_out, 0, NULL, offset_in, offset_out, nbytes, 0, fs->rw_hints));
    if (status.op_status != OP_STATE_SUCCESS) {
        err = ((status.error_code == -EINVAL) || (status.error_code == -EFBIG) || (status.error_code == -EBADF)) ? status.error_code : -EIO;
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ERROR=%d", -err);
        return(err);
    }

    FS_MON_OBJ_DESTROY();
    return(nbytes);

}

//*************************************************************************
// fs_move_back - Moves an open file that we were going to replace back to its original name
//*************************************************************************

void fs_move_back(lio_fs_t *fs, fs_open_file_t *fop, const char *fname)
{
    char *tmp;
    int err;

    fs_lock(fs);
    tmp = tbx_stk_strdup(fop->fname);
    fs_unlock(fs);

    err = fs_move_object(fs, tmp, fname);
    if (err) {
        log_printf(0, "ERROR: Failed to move the file back! err=%d temp=%s fname=%s\n", err, tmp, fname);
        notify_printf(fs->lc->notify, 1, fs->lc->creds, "ERROR: FS_RENAME Failed to move the file back! err=%d temp=%s fname=%s\n", err, tmp, fname);
    }

    tbx_free(tmp);
}

//*************************************************************************
// _fs_same_file - Returns 1 if the 2 paths are the same name, or hard links of the same file, and 0 otherwise
//    or if it's missing
//*************************************************************************

static int _fs_same_file(lio_fs_t *fs, const char *a, const char *b)
{
    char rpath[OS_PATH_MAX];
    ex_id_t ia, ib;

    if (strcmp(a, b) == 0) return(lio_fs_exists(fs, a) > 0);
    if ((lio_fs_exists(fs, b) & OS_OBJECT_HARDLINK_FLAG) == 0) return(0);
    if (lio_get_symlink_inode(fs->lc, fs->lc->creds, a, rpath, 0, &ia) != 0) return(0);
    if (lio_get_symlink_inode(fs->lc, fs->lc->creds, b, rpath, 0, &ib) != 0) return(0);
    return(ia == ib);
}

//*************************************************************************
// lio_fs_rename_allowed - Returns 1 if the user can rename oldname to newname and 0 otherwise
//*************************************************************************

int lio_fs_rename_allowed(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *oldname, const char *newname)
{
    return((fs_osaz_object_remove(fs, ug, oldname) && fs_osaz_object_create(fs, ug, newname)) ? 1 : 0);
}

//***********************************************************************
// lio_fs_create_allowed - Returns 1 if the user can make fname, which is the same as being able to remove
//     it from its directory, and 0 otherwise
//***********************************************************************

int lio_fs_create_allowed(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname)
{
    return((fs_osaz_object_create(fs, ug, fname)) ? 1 : 0);
}

//*************************************************************************
// lio_fs_rename - Renames a file.  Like rename(), if both names are the same file nothing is done.
//*************************************************************************

int lio_fs_rename(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *oldname, const char *newname)
{
    fs_open_file_t *dest;
    tbx_stack_t *files;
    const char *path[4];
    char *moving[4], *rold, *rnew;
    int err, relocated, ftype, same;

    log_printf(2, "oldname=%s newname=%s\n", oldname, newname);

    FS_MON_OBJ_CREATE("FS_RENAME: old=%s new=%s", oldname, newname);

    //** Make sure we can access it
    if (!lio_fs_rename_allowed(fs, ug, oldname, newname)) {
        TBX_STATS_INC(fs->stats.op[FS_SLOT_RENAME].errors);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EACCES");
        return(-EACCES);
    }


    TBX_STATS_INC(fs->stats.op[FS_SLOT_RENAME].submitted);

    //** The open files are tracked by their real names
    rold = fs_real_name(fs, oldname);
    rnew = fs_real_name(fs, newname);
    path[0] = rold; path[1] = rnew;
    path[2] = oldname; path[3] = newname;

    //** Wait for any other moves to finish and then flag all the open files we're moving.
    //** This also keeps them from being closed until we're done.
    fs_lock(fs);
    _fs_moving_start(fs, path, moving, 4, 1);
    files = _fs_move_start(fs, rold);
    dest = (strcmp(rold, rnew) == 0) ? NULL : apr_hash_get(fs->open_files, rnew, APR_HASH_KEY_STRING);
    if (dest) dest->move_count++;
    fs_unlock(fs);

    //** If we're replacing an open file then handle it the same as removing an open file.
    //** It's moved out of the way and gets removed when it's closed
    err = relocated = 0;
    same = _fs_same_file(fs, rold, rnew);
    if ((dest) && (!same)) {
        ftype = lio_fs_exists(fs, rold);
        if (ftype == 0) {
            err = -ENOENT;
        } else if ((ftype & OS_OBJECT_DIR_FLAG) && ((ftype & OS_OBJECT_SYMLINK_FLAG) == 0)) {  //** Can't replace a file with a directory
            err = -ENOTDIR;
        } else {
            err = _fs_pending_delete_relocate_object(fs, rnew);
        }
        fs_lock(fs);
        relocated = strcmp(dest->fname, rnew);
        fs_unlock(fs);
    }

    //** Do the move
    if ((err == 0) && (!same)) {
        err = fs_move_object(fs, rold, rnew);
        if (relocated) {
            if ((err) && (lio_fs_exists(fs, rnew) == 0)) {
                fs_move_back(fs, dest, rnew);
            } else {
                fs_lock(fs);
                dest->remove_on_close = 1;
                fs_unlock(fs);
            }
        }
    }

    //** Let them be closed
    fs_lock(fs);
    _fs_move_finish(fs, files);
    if (dest) dest->move_count--;
    _fs_moving_finish(fs, moving, 4);
    fs_unlock(fs);

    tbx_free(rold);
    tbx_free(rnew);

    if (err) {
        TBX_STATS_INC(fs->stats.op[FS_SLOT_RENAME].errors);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ERROR");
    } else {
        FS_MON_OBJ_DESTROY();
    }
    TBX_STATS_INC(fs->stats.op[FS_SLOT_RENAME].finished);

    return(err);
}

//*****************************************************************
// lio_fs_lio2local - Copy a local file to LStore
//*****************************************************************

int lio_fs_copy_lio2local(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *src_lio_fname, const char *dest_local_fname, int bufsize, char *buffer, ex_off_t offset, ex_off_t len, lio_copy_hint_t hints, lio_segment_rw_hints_t *rw_hints)
{
    lio_fd_t *sfd;
    FILE *dfd;
    char *buf2;
    int err, ftype;
    struct stat sbuf;


    //** Set things up
    sfd = lio_fs_open(fs, ug, src_lio_fname, LIO_READ_MODE);
    if (!sfd) {
        log_printf(1, "ERROR: Failed opening lio file: %s\n", src_lio_fname);
        return(-1);
    }

    dfd = tbx_io_fopen(dest_local_fname, "w");
    if (!dfd) {
        lio_fs_close(fs, sfd);
        log_printf(1, "ERROR: Failed opening destination local file: %s\n", dest_local_fname);
        return(-1);
    }

    //** Check the buffer
    buf2 = buffer;
    if (buffer == NULL) { //** Need to make our own buffer
        if (bufsize <= 0) bufsize = fs->copy_bufsize;
        tbx_fudge_align_size(bufsize, 2*getpagesize());
        tbx_malloc_align(buf2, getpagesize(), bufsize);
        TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FS_LIO2LOCAL].submitted);
    }

    //** Now do the actual copy
    err = gop_sync_exec(lio_cp_lio2local_gop(sfd, dfd, bufsize, buf2, offset, len, hints, rw_hints));
    if (err == OP_STATE_SUCCESS) { //** See if we need to set the exec bits
        err = 0;
        ftype = lio_fs_exists(fs, src_lio_fname);
        if (stat(dest_local_fname, &sbuf) == 0) {
            if (ftype & OS_OBJECT_EXEC_FLAG)  {  //** Whoever can read it can run it
                if (sbuf.st_mode & S_IRUSR) sbuf.st_mode |= S_IXUSR;
                if (sbuf.st_mode & S_IRGRP) sbuf.st_mode |= S_IXGRP;
                if (sbuf.st_mode & S_IROTH) sbuf.st_mode |= S_IXOTH;
            } else {  //** The source isn't executable so none of the exec bits should be set
                sbuf.st_mode &= ~(S_IXUSR|S_IXGRP|S_IXOTH);
            }
            chmod(dest_local_fname, sbuf.st_mode & 07777);
        }
    } else {
        err = -1;
    }

    //** Clean up
    if (buf2 != buffer) {
        TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FS_LIO2LOCAL].finished);
        tbx_free(buf2);
    }
    lio_fs_close(fs, sfd);
    tbx_io_fclose(dfd);

    return(err);
}

//*****************************************************************
// lio_fs_local2lio - Copy an LStore file to the local file system
//*****************************************************************

int lio_fs_copy_local2lio(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *src_local_fname, const char *dest_lio_fname, int bufsize, char *buffer, ex_off_t offset, ex_off_t len, int do_truncate, lio_copy_hint_t hints, lio_segment_rw_hints_t *rw_hints)
{
    lio_fd_t *dfd;
    FILE *sfd;
    char *buf2;
    int err, exec_mode;
    struct stat sbuf;

    //** Set things up
    sfd = tbx_io_fopen(src_local_fname, "r");
    if (!sfd) {
        log_printf(1, "ERROR: Failed opening local src file: %s\n", src_local_fname);
        return(-1);
    }

    //** Open it for writing so the write access is checked.  do_truncate handles any truncating.
    dfd = lio_fs_open(fs, ug, dest_lio_fname, LIO_WRITE_MODE|LIO_CREATE_MODE);
    if (!dfd) {
        tbx_io_fclose(sfd);
        log_printf(1, "ERROR: Failed opening destination lio file: %s\n", dest_lio_fname);
        return(-1);
    }

    //** Check the buffer
    buf2 = buffer;
    if (buffer == NULL) { //** Need to make our own buffer
        if (bufsize <= 0) bufsize = fs->copy_bufsize;
        tbx_fudge_align_size(bufsize, 2*getpagesize());
        tbx_malloc_align(buf2, getpagesize(), bufsize);
        TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FS_LOCAL2LIO].submitted);
    }

    //** Now do the actual copy
    err = gop_sync_exec(lio_cp_local2lio_gop(sfd, dfd, bufsize, buf2, offset, len, do_truncate, hints, rw_hints));
    if (err == OP_STATE_SUCCESS) { //** See if we need to set the exec bits
        err = 0;
        stat(src_local_fname, &sbuf);
        exec_mode = (sbuf.st_mode & (S_IXUSR|S_IXGRP|S_IXOTH)) ? 1 : 0;
        gop_sync_exec(os_object_exec_modify(fs->lc->os, fs->lc->creds, (char *)dest_lio_fname, exec_mode));
    } else {
        err = -1;
    }

    //** Clean up
    if (buf2 != buffer) {
        tbx_free(buf2);
        TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FS_LOCAL2LIO].finished);
    }
    tbx_io_fclose(sfd);
    if (lio_fs_close(fs, dfd) != 0) err = -1;  //** The data may not get written until now

    return(err);
}

//*****************************************************************
// lio_fs_lio2lio - Copy an LStore file to another LStore file
//*****************************************************************

int lio_fs_copy_lio2lio(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *src_lio_fname, const char *dest_lio_fname, int bufsize, char *buffer, ex_off_t offset, ex_off_t len, lio_copy_hint_t hints, lio_segment_rw_hints_t *rw_hints)
{
    lio_fd_t *dfd;
    lio_fd_t *sfd;
    char *buf2;
    int err, exec_mode, ftype;

    //** Set things up
    sfd = lio_fs_open(fs, ug, src_lio_fname, LIO_READ_MODE);
    if (!sfd) {
        log_printf(1, "ERROR: Failed opening liosrc file: %s\n", src_lio_fname);
        return(-1);
    }

    //** The data goes in at offset, so create the destination if needed but don't truncate it
    dfd = lio_fs_open(fs, ug, dest_lio_fname, LIO_WRITE_MODE|LIO_CREATE_MODE);
    if (!dfd) {
        lio_fs_close(fs, sfd);
        log_printf(1, "ERROR: Failed opening destination lio file: %s\n", dest_lio_fname);
        return(-1);
    }

    //** Check the buffer
    buf2 = buffer;
    if (buffer == NULL) { //** Need to make our own buffer
        if (bufsize <= 0) bufsize = fs->copy_bufsize;
        tbx_fudge_align_size(bufsize, 2*getpagesize());
        tbx_malloc_align(buf2, getpagesize(), bufsize);
        TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FS_LIO2LIO].submitted);
    }

    //** Now do the actual copy
    err = gop_sync_exec(lio_cp_lio2lio_gop(sfd, dfd, bufsize, buf2, 0, offset, len, hints, rw_hints));
    if (err == OP_STATE_SUCCESS) { //** See if we need to set the exec bits
        err = 0;
        ftype = lio_fs_exists(fs, src_lio_fname);
        exec_mode = (ftype & OS_OBJECT_EXEC_FLAG) ? 1 : 0;
        gop_sync_exec(os_object_exec_modify(fs->lc->os, fs->lc->creds, (char *)dest_lio_fname, exec_mode));
    } else {
        err = -1;
    }

    //** Clean up
    if (buf2 != buffer) {
        tbx_free(buf2);
        TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FS_LIO2LIO].finished);
    }
    lio_fs_close(fs, sfd);
    if (lio_fs_close(fs, dfd) != 0) err = -1;  //** The data may not get written until now

    return(err);
}

//*****************************************************************
// _fs_copy_perms - Sets the owner and mode to store if the copy makes the destination, if they're kept for it.
//    It's owned by the caller and has the source's rwx bits.
//*****************************************************************

static void _fs_copy_perms(lio_fs_t *fs, lio_os_authz_local_t *ug, lio_cp_file_t *cp)
{
    char rpath[OS_PATH_MAX];
    const char *dest;
    struct stat sbuf;
    mode_t mode;
    int err;

    if (osaz_perms_attr(fs->osaz, NULL) == NULL) return;  //** Not used so skip the lookups

    dest = (lio_realpath(fs->lc, fs->lc->creds, cp->dest_tuple.path, rpath) == 0) ? rpath : cp->dest_tuple.path;
    if (osaz_perms_attr(fs->osaz, dest) == NULL) return;

    memset(&sbuf, 0, sizeof(sbuf));
    if (cp->src_tuple.is_lio) {
        err = lio_fs_stat(fs, ug, cp->src_tuple.path, &sbuf, NULL, 0, 0);
    } else {
        err = stat(cp->src_tuple.path, &sbuf);
    }
    mode = sbuf.st_mode & 0777;
    cp->n_create = _fs_open_perms(fs, ug, dest, LIO_FILE_MODE, (err == 0) ? &mode : NULL, &(cp->create_attr), cp->create_val, &(cp->create_size));
}

//*****************************************************************
// lio_fs_copy_gop - Copy file operation
//*****************************************************************

gop_op_generic_t *lio_fs_copy_gop(lio_fs_t *fs, lio_os_authz_local_t *ug, int src_is_lio, const char *src_fname, int dest_is_lio, const char *dest_fname, ex_off_t bufsize, int enable_local2local, lio_copy_hint_t cp_hints, lio_segment_rw_hints_t *rw_hints)
{
    lio_cp_file_t *cp;
    gop_op_generic_t *gop;

    //** Go ahead and sanity check that the user has the appropriate perms.
    //** Ideally this would be done at the time of the copy to get better parallel performance.
    if (src_is_lio) { //** Check if we have read access
        if (fs_osaz_object_access(fs, ug, src_fname, OS_MODE_READ_IMMEDIATE) == 0) {
            log_printf(1, "ERROR: Read access denied for src_fname=%s\n", src_fname);
            return(gop_dummy(gop_failure_status));
        }
    }
    if (dest_is_lio) { //** Check if we have read access
        if (fs_osaz_object_create(fs, ug, dest_fname) == 0) {
            log_printf(1, "ERROR: Create access denied for dest_fname=%s\n", dest_fname);
            return(gop_dummy(gop_failure_status));
        }
    }

    //** Now make the copy struct
    tbx_type_malloc_clear(cp, lio_cp_file_t, 1);
    cp->src_tuple.creds = fs->lc->creds;
    cp->src_tuple.lc = fs->lc;
    cp->src_tuple.is_lio = src_is_lio;
    cp->src_tuple.path = (char *)src_fname;
    cp->dest_tuple.creds = fs->lc->creds;
    cp->dest_tuple.lc = fs->lc;
    cp->dest_tuple.is_lio = dest_is_lio;
    cp->dest_tuple.path = (char *)dest_fname;
    cp->bufsize = (bufsize <= 0) ? fs->copy_bufsize : bufsize;
    cp->enable_local = enable_local2local;
    cp->cp_hints = cp_hints;
    cp->rw_hints = rw_hints;
    if (dest_is_lio) _fs_copy_perms(fs, ug, cp);
    gop = gop_tp_op_new(fs->lc->tpc_unlimited, NULL, lio_file_copy_op, (void *)cp, tbx_free, 1);  //** The op doesn't free it

    return(gop);
}

//*****************************************************************
// lio_fs_copy - Copy a file
//*****************************************************************

int lio_fs_copy(lio_fs_t *fs, lio_os_authz_local_t *ug, int src_is_lio, const char *src_fname, int dest_is_lio, const char *dest_fname, ex_off_t bufsize, int enable_local2local, lio_copy_hint_t cp_hints, lio_segment_rw_hints_t *rw_hints)
{
    int err;

    FS_MON_OBJ_CREATE("FS_COPY: fsrc=%s src_is_lio=%d fdest=%s dest_is_lio=%d cp_hints=%d bufsize=" XOT, src_fname, src_is_lio, dest_fname, dest_is_lio, cp_hints, bufsize);
    err = gop_sync_exec(lio_fs_copy_gop(fs, ug, src_is_lio, src_fname, dest_is_lio, dest_fname, bufsize, enable_local2local, cp_hints, rw_hints));
    FS_MON_OBJ_DESTROY();
    return((err == OP_STATE_SUCCESS) ? 0 : 1);
}

//*****************************************************************
// lio_fs_truncate - Truncate the file
//*****************************************************************

int lio_fs_truncate(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, off_t new_size)
{
    lio_fd_t *fd;
    ex_off_t ts;
    int result;
    gop_op_status_t status;

    if (new_size < 0) {  //** Like truncate()
        TBX_STATS_INC(fs->stats.op[FS_SLOT_TRUNCATE].errors);
        return(-EINVAL);
    }

    FS_MON_OBJ_CREATE("FS_TRUNCATE: fname=%s new_size=" OT, fname, new_size);
    ts = new_size;
    log_printf(15, "fname=%s adjusting size=" XOT "\n", fname, ts);

    //** Make sure we can access it
    if (!fs_osaz_object_access(fs, ug, fname, OS_MODE_WRITE_IMMEDIATE)) {  //** A missing file fails this too.  That's ENOENT, like open()
        log_printf(0, "Invalid access: path=%s\n", fname);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_TRUNCATE].errors);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EACCES");
        return(-_fs_open_denied_errno(fs, fname, 0));
    }

    TBX_STATS_INC(fs->stats.op[FS_SLOT_TRUNCATE].submitted);
    status = gop_sync_exec_status(lio_open_gop(fs->lc, fs->lc->creds, (char *)fname, LIO_RW_MODE, fs->id, &fd, 60));
    if (fd == NULL) {  //** The open's error is a negative errno, like ENOENT if it's not there.  If there isn't one it's EIO
        log_printf(0, "Failed opening file!  path=%s errno=%d\n", fname, status.error_code);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_TRUNCATE].errors);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("open failed errno=%d", status.error_code);
        return((status.error_code < 0) ? status.error_code : -EIO);
    }

    result = 0;
    status = gop_sync_exec_status(lio_truncate_gop(fd, new_size));
    if (status.op_status != OP_STATE_SUCCESS) {
        log_printf(0, "Failed truncating file!  path=%s\n", fname);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_TRUNCATE].errors);
        //** EINVAL is a FIFO or socket and EFBIG past the biggest a file can be, like truncate()
        result = ((status.error_code == -EINVAL) || (status.error_code == -EFBIG)) ? status.error_code : -EIO;
    }

    if (gop_sync_exec(lio_close_gop(fd)) != OP_STATE_SUCCESS) {
        log_printf(0, "Failed closing file!  path=%s\n", fname);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_TRUNCATE].errors);
        result = -EIO;
    }

    TBX_STATS_INC(fs->stats.op[FS_SLOT_TRUNCATE].finished);
    FS_MON_OBJ_DESTROY();
    return(result);
}

//*****************************************************************
// lio_fs_ftruncate - Truncate the file associated with the FD
//*****************************************************************

int lio_fs_ftruncate(lio_fs_t *fs, lio_fd_t *fd, off_t new_size)
{
    gop_op_status_t status;

    if (fd == NULL) {
        log_printf(0, "ERROR: Got a null FS fd handle\n");
        TBX_STATS_INC(fs->stats.op[FS_SLOT_TRUNCATE].errors);
        return(-EBADF);
    }

    if (new_size < 0) {  //** Like ftruncate()
        TBX_STATS_INC(fs->stats.op[FS_SLOT_TRUNCATE].errors);
        return(-EINVAL);
    }

    FS_MON_OBJ_CREATE("FS_FTRUNCATE: fname=%s new_size=" OT, fd->fh->fname, new_size);

    if (fd->mode & LIO_WRITE_MODE) {
        TBX_STATS_INC(fs->stats.op[FS_SLOT_TRUNCATE].submitted);
        status = gop_sync_exec_status(lio_truncate_gop(fd, new_size));
        TBX_STATS_INC(fs->stats.op[FS_SLOT_TRUNCATE].finished);
        FS_MON_OBJ_DESTROY();
        if (status.op_status == OP_STATE_SUCCESS) return(0);

        TBX_STATS_INC(fs->stats.op[FS_SLOT_TRUNCATE].errors);
        //** EINVAL is a FIFO or socket and EFBIG past the biggest a file can be, like ftruncate()
        return(((status.error_code == -EINVAL) || (status.error_code == -EFBIG)) ? status.error_code : -EIO);
    }

    //** Not open for writing.  ftruncate() fails that with EINVAL, not a permission error
    TBX_STATS_INC(fs->stats.op[FS_SLOT_TRUNCATE].errors);
    FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EINVAL");
    return(-EINVAL);
}


//*****************************************************************
// _fs_utimens - Does the work for lio_fs_utimens() and lio_fs_futimens().  On success *mtime
//    has the time that was stored, or is -1 if the call didn't change it.
//*****************************************************************

static int _fs_utimens(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, const struct timespec tv[2], ex_off_t *mtime)
{
    char buf[1024];
    char *key;
    char *val;
    int v_size;
    ex_off_t ts;
    int err;
    osaz_attr_filter_t filter;

    *mtime = -1;
    key = "system.modify_data";
    if (fs_osaz_attr_access(fs, ug, fname, key, OS_MODE_WRITE_IMMEDIATE, &filter) != 2) {
        log_printf(0, "ERROR accessing system.modify_data fname=%s\n", fname);
        return(-EACCES);
    }

    if ((tv) && (tv[1].tv_nsec == UTIME_OMIT)) return(0);  //** There's no access time to set
    ts = ((tv == NULL) || (tv[1].tv_nsec == UTIME_NOW)) ? time(NULL) : tv[1].tv_sec;
    snprintf(buf, 1024, XOT "|%s", ts, fs->id);
    val = buf;
    v_size = strlen(buf);

    err = lio_setattr(fs->lc, fs->lc->creds, (char *)fname, fs->id, key, (void *)val, v_size);
    if (err != OP_STATE_SUCCESS) {
        log_printf(0, "ERROR updating stat! fname=%s\n", fname);
        return(-EBADE);
    }

    *mtime = ts;
    return(0);
}

//*****************************************************************
// lio_fs_utimens - Sets the access and mod times in ns.  Only the mod time is kept, in system.modify_data, which
//    is where stat gets it.  UTIME_NOW and UTIME_OMIT work like they do for utimensat().  If the file is open
//    the time is kept when it's closed unless it's written to first.
//*****************************************************************

int lio_fs_utimens(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, const struct timespec tv[2])
{
    fs_open_file_t *fop;
    char *rpath;
    ex_off_t mtime;
    ex_id_t sid;
    int err, n;

    err = _fs_utimens(fs, ug, fname, tv, &mtime);
    if ((err != 0) || (mtime == -1)) return(err);

    //** See if it's open.  The open files are tracked by their real path
    fs_lock(fs);
    n = apr_hash_count(fs->open_files);
    fs_unlock(fs);
    if (n == 0) return(0);

    rpath = fs_real_path(fs, fname);
    if (rpath == NULL) return(0);
    fs_lock(fs);
    fop = apr_hash_get(fs->open_files, rpath, APR_HASH_KEY_STRING);
    sid = (fop) ? fop->sid : 0;
    fs_unlock(fs);
    tbx_free(rpath);

    if (fop) lio_open_mtime_set(fs->lc, sid, mtime);
    return(0);
}

//*****************************************************************
// lio_fs_futimens - Same as lio_fs_utimens() but for an open file
//*****************************************************************

int lio_fs_futimens(lio_fs_t *fs, lio_os_authz_local_t *ug, lio_fd_t *fd, const struct timespec tv[2])
{
    const char *path;
    ex_off_t mtime;
    int err;

    path = lio_fs_fd_path_hold(fs, fd);
    err = _fs_utimens(fs, ug, path, tv, &mtime);
    lio_fs_fd_path_release(fs, fd, path);

    if ((err == 0) && (mtime != -1)) lio_fd_mtime_set(fd, mtime);
    return(err);
}

//*****************************************************************
// lio_fs_listxattr - Lists the extended attributes
//    These are currently defined as the user.* attributes
//*****************************************************************

int lio_fs_listxattr(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, char *list, size_t size)
{
    char *buf, *key, *val;
    int bpos, bufsize, v_size, n, i, err;
    lio_os_regex_table_t *attr_regex;
    os_attr_iter_t *it;
    os_fd_t *fd;

    bpos= size;

    FS_MON_OBJ_CREATE("FS_LISTXATTR: fname=%s", fname);

    //** Make sure we can access it
    if (!fs_osaz_object_access(fs, ug, fname, OS_MODE_READ_IMMEDIATE)) {
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EACCES");
        TBX_STATS_INC(fs->stats.op[FS_SLOT_LISTXATTR].errors);
        return(-EACCES);
    }

    //** Make an iterator
    TBX_STATS_INC(fs->stats.op[FS_SLOT_LISTXATTR].submitted);
    attr_regex = lio_os_path_glob2regex("user.*");
    err = gop_sync_exec(os_open_object(fs->lc->os, fs->lc->creds, (char *)fname, OS_MODE_READ_IMMEDIATE, fs->id, &fd, fs->lc->timeout));
    if (err != OP_STATE_SUCCESS) {
        log_printf(15, "ERROR: opening file: %s err=%d\n", fname, err);
        lio_os_regex_table_destroy(attr_regex);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_LISTXATTR].finished);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_LISTXATTR].errors);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ENOENT");
        return(-ENOENT);
    }
    it = os_create_attr_iter(fs->lc->os, fs->lc->creds, fd, attr_regex, 0);
    if (it == NULL) {
        log_printf(15, "ERROR creating iterator for fname=%s\n", fname);
        gop_sync_exec(os_close_object(fs->lc->os, fd));
        lio_os_regex_table_destroy(attr_regex);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_LISTXATTR].finished);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_LISTXATTR].errors);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ENOENT");
        return(-ENOENT);
    }

    //** Cycle through the keys
    bufsize = 10*1024;
    tbx_type_malloc_clear(buf, char, bufsize);
    TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_LISTXATTR].submitted);
    val = NULL;
    bpos = 0;

    if (fs->enable_tape == 1)  { //** Add the tape attribute
        strcpy(buf, LIO_FS_TAPE_ATTR);
        bpos = strlen(buf) + 1;
    }
    while (os_next_attr(fs->lc->os, it, &key, (void **)&val, &v_size) == 0) {
        n = strlen(key);
        if ((n+1+bpos) > bufsize) {  //** The name and its NUL
            bufsize = bufsize + n + 10*1024;
            tbx_type_realloc(buf, char, bufsize);
        }

        log_printf(15, "adding key=%s bpos=%d\n", key, bpos);
        for (i=0; ; i++) {
            buf[bpos] = key[i];
            bpos++;
            if (key[i] == 0) break;
        }
        tbx_free(key);

        v_size = 0;
    }

    os_destroy_attr_iter(fs->lc->os, it);
    gop_sync_exec(os_close_object(fs->lc->os, fd));
    lio_os_regex_table_destroy(attr_regex);

    if (size == 0) {
        log_printf(15, "SIZE bpos=%d buf=%s\n", bpos, buf);
    } else if (size >= (size_t)bpos) {
        log_printf(15, "FULL bpos=%d buf=%s\n", bpos, buf);
        memcpy(list, buf, bpos);
    } else {
        log_printf(15, "ERANGE bpos=%d buf=%s\n", bpos, buf);
        bpos = -ERANGE;
    }
    tbx_free(buf);
    TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_LISTXATTR].finished);

    TBX_STATS_INC(fs->stats.op[FS_SLOT_LISTXATTR].finished);
    FS_MON_OBJ_DESTROY();

    return(bpos);
}

//*****************************************************************
// lio_fs_set_tape_attr - Disburse the tape attribute.  Returns 0 on success and -errno otherwise
//*****************************************************************

int lio_fs_set_tape_attr(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, const char *mytape_val, int tape_size)
{
    char *val[_tape_key_size], *tape_val, *bstate, *tmp;
    int v_size[_tape_key_size];
    int n, i, fin, ex_key, err, ftype, nkeys, left;
    lio_exnode_exchange_t *exp;
    lio_exnode_t *ex, *cex;

    //** Make sure we can access it
    if (!fs_osaz_object_access(fs, ug, fname, OS_MODE_WRITE_IMMEDIATE)) {
        log_printf(5, "Can't access! fname=%s\n", fname);
        return(-EACCES);
    }

    tbx_type_malloc(tape_val, char, tape_size+1);
    memcpy(tape_val, mytape_val, tape_size);
    tape_val[tape_size] = 0;  //** Just to be safe with the string/prints routines

    log_printf(15, "fname=%s tape_size=%d\n", fname, tape_size);
    log_printf(15, "Tape attribute follows:\n%s\n", tape_val);

    ftype = lio_fs_exists(fs, fname);
    if (ftype <= 0) {
        log_printf(15, "Failed retrieving inode info!  path=%s\n", fname);
        tbx_free(tape_val);
        return(-ENOENT);
    }

    nkeys = (ftype & OS_OBJECT_SYMLINK_FLAG) ? 1 : _tape_key_size;

    //** The 1st key should be n_keys
    tmp = tbx_stk_string_token(tape_val, "=\n", &bstate, &fin);
    if (strcmp(tmp, "n_keys") != 0) { //*
        log_printf(0, "ERROR parsing tape attribute! Missing n_keys! fname=%s\n", fname);
        log_printf(0, "Tape attribute follows:\n%s\n", mytape_val);
        tbx_free(tape_val);
        return(-EINVAL);
    }

    n = -1;
    sscanf(tbx_stk_string_token(NULL, "=\n", &bstate, &fin), "%d", &n);
    log_printf(15, "fname=%s n=%d nkeys=%d ftype=%d\n", fname, n, nkeys, ftype);
    if (n != nkeys) {
        log_printf(0, "ERROR parsing n_keys size fname=%s\n", fname);
        log_printf(0, "Tape attribute follows:\n%s\n", mytape_val);
        tbx_free(tape_val);
        return(-EINVAL);
    }

    log_printf(15, "nkeys=%d fname=%s ftype=%d\n", nkeys, fname, ftype);

    //** Set all of them to 0 cause the size is used to see if the key was loaded
    for (i=0; i<_tape_key_size; i++) {
        v_size[i] = 0;
    }

    //** Parse the sizes
    for (i=0; i<nkeys; i++) {
        tmp = tbx_stk_string_token(NULL, "=\n", &bstate, &fin);
        if (strcmp(tmp, _tape_keys[i]) == 0) {
            if ((sscanf(tbx_stk_string_token(NULL, "=\n", &bstate, &fin), "%d", &(v_size[i])) != 1) || (v_size[i] < 0)) {
                log_printf(0, "ERROR parsing key=%s size=%d fname=%s\n", tmp, v_size[i], fname);
                log_printf(0, "Tape attribute follows:\n%s\n", mytape_val);
                tbx_free(tape_val);
                return(-EINVAL);
            }
        } else {
            log_printf(0, "ERROR Missing key=%s\n", _tape_keys[i]);
            log_printf(0, "Tape attribute follows:\n%s\n", mytape_val);
            tbx_free(tape_val);
            return(-EINVAL);
        }
    }

    //** The sizes come from the user so make sure the values are all there
    left = tape_val + tape_size - bstate;
    for (i=0; i<nkeys; i++) {
        if (v_size[i] > left) {
            log_printf(0, "ERROR The tape attribute is missing data! key=%s size=%d left=%d fname=%s\n", _tape_keys[i], v_size[i], left, fname);
            tbx_free(tape_val);
            return(-EINVAL);
        }
        left -= v_size[i];
    }

    //** Split out the attributes
    n = 0;
    for (i=0; i<nkeys; i++) {
        val[i] = NULL;
        if (v_size[i] > 0) {
            tbx_type_malloc(val[i], char, v_size[i]+1);
            memcpy(val[i], &(bstate[n]), v_size[i]);
            val[i][v_size[i]] = 0;
            n = n + v_size[i];
            log_printf(15, "fname=%s key=%s val=%s\n", fname, _tape_keys[i], val[i]);
        }
    }

    //** Just need to process the exnode
    ex_key = 1;  //** tape_key index for exnode
    if (v_size[ex_key] > 0) {
        //** If this has a caching segment we need to disable it from being adding
        //** to the global cache table cause there could be multiple copies of the
        //** same segment being serialized/deserialized.
        //** Deserialize it
        exp = lio_exnode_exchange_text_parse(val[ex_key]);
        if (exp == NULL) {
            log_printf(1, "ERROR parsing the exnode text fname=%s\n", fname);
            err = -EINVAL;
            goto finished;
        }
        val[ex_key] = NULL;  //** It's freed with the exchange
        ex = lio_exnode_create();
        cex = NULL;
        err = lio_exnode_deserialize(ex, exp, fs->lc->ess_nocache);
        exnode_exchange_free(exp);
        if (err != 0) {
            log_printf(1, "ERROR parsing parent exnode fname=%s\n", fname);
            err = -EINVAL;
        } else if (gop_sync_exec(lio_exnode_clone_gop(fs->lc->tpc_unlimited, ex, fs->lc->da, &cex, NULL, CLONE_STRUCTURE, fs->lc->timeout)) != OP_STATE_SUCCESS) {
            log_printf(15, "ERROR cloning parent fname=%s\n", fname);
            err = -EREMOTEIO;
        }
        if (err != 0) {
            lio_exnode_exchange_destroy(exp);
            lio_exnode_destroy(ex);
            if (cex) lio_exnode_destroy(cex);
            goto finished;
        }

        //** Serialize it for storage
        lio_exnode_serialize(cex, exp);
        val[ex_key] = exp->text.text;
        v_size[ex_key] = strlen(val[ex_key]);
        exp->text.text = NULL;
        lio_exnode_exchange_destroy(exp);
        lio_exnode_destroy(ex);
        lio_exnode_destroy(cex);
    }

    //** Store them
    err = lio_multiple_setattr_op(fs->lc, fs->lc->creds, (char *)fname, fs->id, _tape_keys, (void **)val, v_size, nkeys);
    if (err != OP_STATE_SUCCESS) {
        log_printf(0, "ERROR updating exnode! fname=%s\n", fname);
        err = -EREMOTEIO;
    } else {
        err = 0;
    }

finished:
    //** Clean up
    tbx_free(tape_val);
    for (i=0; i<nkeys; i++) {
        if (val[i] != NULL) tbx_free(val[i]);
    }

    return(err);
}


//*****************************************************************
// lio_fs_get_tape_attr - Retreives the tape attribute.  tape_size is -1 if it can't be.  It only has the
//    exnode's read caps if that's all the user can get from the exnode itself
//*****************************************************************

void lio_fs_get_tape_attr(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, char **tape_val, int *tape_size)
{
    char *val[_tape_key_size];
    int v_size[_tape_key_size];
    int n, i, j, used, ftype, nkeys;
    osaz_attr_filter_t filter;
    int hmax= 1024;
    char *buffer, header[hmax];

    *tape_val = NULL;
    *tape_size = -1;

    log_printf(15, "START fname=%s\n", fname);

    //** Make sure we can access it.  The exnode's in it so the same rules apply
    if (!fs_osaz_attr_access(fs, ug, fname, "system.exnode", OS_MODE_READ_IMMEDIATE, &filter)) {
        log_printf(5, "Can't access. fname=%s\n",fname);
        return;
    }

    ftype = lio_fs_exists(fs, fname);
    if (ftype <= 0) {
        log_printf(15, "Failed retrieving inode info!  path=%s\n", fname);
        return;
    }

    for (i=0; i<_tape_key_size; i++) {
        val[i] = NULL;
        v_size[i] = -fs->lc->max_attr;
    }

    log_printf(15, "fname=%s ftype=%d\n", fname, ftype);
    nkeys = (ftype & OS_OBJECT_SYMLINK_FLAG) ? 1 : _tape_key_size;
    i = lio_get_multiple_attrs(fs->lc, fs->lc->creds, fname, fs->id, _tape_keys, (void **)val, v_size, nkeys, 0);
    if (i != OP_STATE_SUCCESS) {
        log_printf(15, "Failed retrieving file info!  path=%s\n", fname);
        return;
    }

    if ((nkeys > 1) && (v_size[1] > 0)) fs_osaz_attr_filter_apply(fs, _tape_keys[1], OS_MODE_READ_IMMEDIATE, &val[1], &v_size[1], filter);

    //** Figure out how much space we need
    n = 0;
    used = 0;
    tbx_append_printf(header, &used, hmax, "n_keys=%d\n", nkeys);
    for (i=0; i<nkeys; i++) {
        j = (v_size[i] > 0) ? v_size[i] : 0;
        n = n + 1 + j;
        tbx_append_printf(header, &used, hmax, "%s=%d\n", _tape_keys[i], j);
    }

    //** Copy all the data into the buffer;
    n = n + used;
    tbx_type_malloc_clear(buffer, char, n);
    TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_TAPEXATTR].submitted);
    n = used;
    memcpy(buffer, header, used);
    for (i=0; i<nkeys; i++) {
        if (v_size[i] > 0) {
            memcpy(&(buffer[n]), val[i], v_size[i]);
            n = n + v_size[i];
            tbx_free(val[i]);
        }
    }

    log_printf(15, "END fname=%s\n", fname);

    *tape_val = buffer;
    *tape_size = n;
    return;
}

//*****************************************************************
// _fs_usr1_allowed - Returns 1 if the caller can use lfs.usr1, which writes a dump of the client's state to a file
//    as the client's user.  Only root and the user running the client can.
//*****************************************************************

static int _fs_usr1_allowed(lio_fs_t *fs, lio_os_authz_local_t *ug)
{
    lio_os_authz_local_t dug, *ug_used;
    int ok;

    ug_used = _fs_get_ug(fs, ug, &dug);
    ok = ((ug_used->uid == 0) || (ug_used->uid == getuid())) ? 1 : 0;
    _fs_release_ug(fs, ug_used, &dug);
    return(ok);
}

//*****************************************************************
//  lio_fs_set_usr1 - Uses the provided attr value as a filename
//      to store  the normal SIGUSR1 information
//*****************************************************************

void lio_fs_set_usr1(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *attrname, const char *fout, int v_size)
{
    char fname[OS_PATH_MAX];

    if (v_size >= OS_PATH_MAX) {
        notify_printf(fs->lc->notify, 1, fs->lc->creds, "ERROR: lio_fs_set_usr1 fname is to large!  v_size=%d\n", v_size);
        return;
    }

    memcpy(fname, fout, v_size);
    fname[v_size] = '\0';

    tbx_siginfo_trigger(SIGUSR1, fname);

    return;
}

//*****************************************************************
//  lio_fs_get_usr1 - Returns the normal SIGUSR1 information via an attribute
//*****************************************************************

void lio_fs_get_usr1(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, char *val, int *v_size)
{
    char path[1024];

    //** Make the name we are dumping the data too
    strcpy(path, "/tmp/lfs_usr1.txt");

    //** Kick out if the buffer is to small but specify what we need
    if (*v_size < (int)strlen(path)+50) {
        *v_size = strlen(path)+50;  //** Give us a buffer so the next try will work
        return;
    }

    tbx_siginfo_trigger(SIGUSR1, path);

    sprintf(val, "Dumped: %s\n", path);
    *v_size = strlen(val)+1;

    return;
}


//*****************************************************************
// _fs_get_acl - Gets the object's POSIX or NFSv4 ACL from the OSAZ, along with
//    any attributes it wants for overriding it.
//    Returns the ACL's size, which can be bigger than the buffer, or -errno
//*****************************************************************

static int _fs_get_acl(lio_fs_t *fs, const char *fname, char *buf, size_t size, int get_nfs4)
{
    char *val[fs->_inode_key_size];   //** The OSAZ expects its attributes in the same slots as a stat
    char *use_instead;
    int v_size[fs->_inode_key_size];
    int i, n, start, ftype, err;

    ftype = lio_fs_exists(fs, (char *)fname);
    if (ftype <= 0) {
        log_printf(15, "Failed retrieving inode info!  path=%s\n", fname);
        return(-ENODATA);
    }

    use_instead = NULL;
    start = fs->acl_key_start;
    n = fs->_inode_key_size - start;
    if (n == 0) return(osaz_get_acl(fs->osaz, fs->lc->creds, NULL, NULL, fname, ftype, buf, size, NULL, NULL, NULL, get_nfs4, &use_instead));

    for (i=0; i<fs->_inode_key_size; i++) {
        val[i] = NULL;
        v_size[i] = -fs->lc->max_attr;
    }

    err = lio_get_multiple_attrs(fs->lc, fs->lc->creds, fname, fs->id, fs->stat_keys + start, (void **)(val + start), v_size + start, n, 0);
    if (err == OP_STATE_SUCCESS) {
        err = osaz_get_acl(fs->osaz, fs->lc->creds, val, v_size, fname, ftype, buf, size, NULL, NULL, NULL, get_nfs4, &use_instead);
    } else {  //** Don't use the rule's ACL since there could be an override
        log_printf(1, "ERROR: Failed getting the ACL attributes! fname=%s\n", fname);
        err = -EREMOTEIO;
    }

    for (i=start; i<fs->_inode_key_size; i++) {
        if (val[i]) tbx_free(val[i]);
    }

    return(err);
}

//*****************************************************************
// lio_fs_getxattr - Gets an extended attribute.  Returns its size, or -errno.  If size is 0 nothing's copied.
//   Otherwise it's -ERANGE if the buffer's too small, like getxattr().
//   NOTE: We don't want to record most of the security ACL checks since they are always NULL
//*****************************************************************

int lio_fs_getxattr(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, const char *name, char *buf, size_t size)
{
    osaz_attr_filter_t filter;
    fs_open_file_t *fop;
    os_fd_t *ofd;
    lio_file_handle_t *fh;
    char *val[2];
    char *attrs[2];
    char *rname;
    int v_size[2], err, get_nfs4, na, vs;
    ex_id_t ino;
    gop_op_status_t status;
    int n_readers, n_writers;

    v_size[0] = size;
    FS_MON_OBJ_CREATE("FS_GETXATTR: fname=%s aname=%s", fname, name);

    TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].submitted);

    if (fs->enable_osaz_acl_mappings) {
        get_nfs4 = -1;
        if (strcmp("system.posix_acl_access", name) == 0) {
            get_nfs4 = 0;
        } else if ((fs->enable_nfs4) && (strcmp("system.nfs4_acl", name) == 0)) {  //** If NFS4 isn't enabled it's a normal attr
            get_nfs4 = 1;
        }

        if (get_nfs4 != -1) {
            err = _fs_get_acl(fs, fname, buf, size, get_nfs4);
            if ((size > 0) && (err > 0) && ((size_t)err > size)) err = -ERANGE;
            TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].finished);
            if (err == -EREMOTEIO) {
                TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].errors);
                FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EREMOTEIO");
            } else if (err == -ERANGE) {
                FS_MON_OBJ_DESTROY_MESSAGE("ERANGE");
            } else if (err < 0) {
                FS_MON_OBJ_DESTROY_MESSAGE("ENODATA");
            } else {
                FS_MON_OBJ_DESTROY();
            }
            return(err);
        }
    }

    //** See if this are always empty attrs
    if (fs->enable_security_attr_checks == 0) {
        if (strncmp("system.posix_acl_", name, 17) == 0) {
            if ((strcmp("access", name + 17) == 0) || (strcmp("default", name + 17) == 0)) {
                FS_MON_OBJ_DESTROY_MESSAGE("ENODATA");
                TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].finished);
                return(-ENODATA);
            }
       } else if (strcmp("security.selinux", name) == 0) {
          FS_MON_OBJ_DESTROY_MESSAGE("ENODATA");
          TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].finished);
          return(-ENODATA);
       }
    }

    //** See if we are trying to dump state
    if (strcmp("lfs.usr1", name) == 0) {
        if (!_fs_usr1_allowed(fs, ug)) {
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EPERM");
            TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].errors);
            TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].finished);
            return(-EPERM);
        }
        vs = size;
        lio_fs_get_usr1(fs, ug, name, buf, &vs);
        FS_MON_OBJ_DESTROY();
        TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].finished);
        return(((size > 0) && ((size_t)vs > size)) ? -ERANGE : vs);
    }

    na = 1;
    v_size[0] = -fs->lc->max_attr;  //** Get all of it.  A smaller limit would cut it short without telling us
    attrs[0] = (char *)name;
    val[0] = NULL;
    if ((fs->enable_tape == 1) && (strcmp(name, LIO_FS_TAPE_ATTR) == 0)) {  //** Want the tape backup attr
        //** Make sure we can access it
        if (!fs_osaz_attr_access(fs, ug, fname, "system.exnode", OS_MODE_READ_IMMEDIATE, &filter)) {  //** It has the exnode in it
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EACCES");
            TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].errors);
            TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].finished);
            return(-EACCES);
        }
        lio_fs_get_tape_attr(fs, ug, fname, &val[0], &v_size[0]);
    } else {
        //** Short circuit the Linux Security ACLs we don't support
        if ((strcmp(name, "security.capability") == 0) || (strcmp(name, "security.selinux") == 0)) {
            FS_MON_OBJ_DESTROY_MESSAGE("ENODATA");
            TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].finished);
            return(-ENODATA);
        }

        //** Make sure we can access it
        if (!fs_osaz_attr_access(fs, ug, fname, name, OS_MODE_READ_IMMEDIATE, &filter)) {
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EACCES");
            TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].errors);
            TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].finished);
            return(-EACCES);
        }

        //** See if we throw other errors for files  with unrecoverable blocks
        if (fs->xattr_error_for_hard_errors) {
            //** 1st check if the file is already open. If so snag the hard_errors from there
            rname = fs_real_path(fs, fname);
            fs_lock(fs);
            fop = (rname) ? apr_hash_get(fs->open_files, rname, APR_HASH_KEY_STRING) : NULL;
            if (rname) tbx_free(rname);
            if (fop != NULL) {  //** The file is open so check here 1st
                ino = fop->sid;
                fs_unlock(fs);

                lio_lock(fs->lc);
                fh = _lio_get_file_handle(fs->lc, ino);
                if (fh) {
                    status = gop_sync_exec_status(segment_inspect(fh->seg, fs->lc->da, lio_ifd, INSPECT_HARD_ERRORS, 0, NULL, 1));
                    if (status.error_code > 0) { //** Got a hard error so kick out
                        lio_unlock(fs->lc);
                        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EHARD=%d", fs->xattr_error_for_hard_errors);
                        TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].errors);
                        TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].finished);
                        return(-fs->xattr_error_for_hard_errors);
                    }
                }
                lio_unlock(fs->lc);
            } else {
                fs_unlock(fs);
            }

            //** No errors from a possibly open file so check the attribute
            na = 2;
            attrs[1] = "system.hard_errors";
            val[1] = NULL;
            v_size[1] = -fs->lc->max_attr;
        }

        //** If needed get a read lock
        ofd = NULL;
        if ((fs->enable_internal_lock_mode) && (fs->rw_lock_attr_string) && (regexec(&(fs->rw_lock_attr_regex), name, 0, NULL, 0) == 0)) {
            if (fs->enable_fuse_hacks) {  //** See if we need to hack around FUSE oddities on order of operations
                if (lio_open_file_check(fs->lc, fname, &n_readers, &n_writers)) { //** We already have it open in some form with a lock
                    goto already_have_a_lock;
                }
            }
            err = gop_sync_exec(os_open_object(fs->lc->os, fs->lc->creds, (char *)fname, OS_MODE_READ_BLOCKING, fs->id, &ofd, fs->internal_locks_max_wait));
            if (err != OP_STATE_SUCCESS) {
                log_printf(15, "ERROR opening os object fname=%s attr=%s\n", fname, name);
                FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ENOLCK");
                TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].errors);
                TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].finished);
                return(-ENOLCK);
            }
        }

already_have_a_lock:
        err = lio_get_multiple_attrs(fs->lc, fs->lc->creds, (char *)fname, fs->id, attrs, (void **)val, v_size, na, 0);
        if (ofd) gop_sync_exec(os_close_object(fs->lc->os, ofd));  //** Close it if needed
        if (err != OP_STATE_SUCCESS) {
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ENODATA");
            TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].errors);
            TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].finished);
            return(-ENODATA);
        }

        if ((na>1) && (v_size[1] > 0)) { //** We have hard errors so throw an error
            tbx_free(val[1]);
            if (v_size[0] > 0) tbx_free(val[0]);
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EHARD=%d", fs->xattr_error_for_hard_errors);
            TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].errors);
            TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].finished);
            return(-fs->xattr_error_for_hard_errors);
        }
        fs_osaz_attr_filter_apply(fs, name, OS_MODE_READ_IMMEDIATE, &val[0], &v_size[0], filter);
    }

    err = 0;
    if (v_size[0] < 0) {
        v_size[0] = 0;  //** No attribute
        err = -ENODATA;
    }

    if (size == 0) {
        log_printf(2, "SIZE bpos=%d buf=%.*s\n", v_size[0], v_size[0], val[0]);
    } else if (size >= (size_t)v_size[0]) {
        log_printf(2, "FULL bpos=%d buf=%.*s\n",v_size[0], v_size[0], val[0]);
        if (v_size[0] > 0) memcpy(buf, val[0], v_size[0]);
    } else {
        log_printf(2, "ERANGE bpos=%d buf=%.*s\n", v_size[0], v_size[0], val[0]);
        v_size[0] = 0;
        err = -ERANGE;
    }

    FS_MON_OBJ_DESTROY();
    TBX_STATS_INC(fs->stats.op[FS_SLOT_GETXATTR].finished);

    if (val[0] != NULL) tbx_free(val[0]);
    return((v_size[0] == 0) ? err : v_size[0]);
}

//*****************************************************************
// lio_fs_setxattr - Sets a extended attribute
//*****************************************************************

int lio_fs_setxattr(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, const char *name, const char *fval, size_t size, int flags)
{
    osaz_attr_filter_t filter;
    char *val;
    os_fd_t *ofd;
    int v_size, err, lmode, exists;
    int n_readers, n_writers;

    v_size = size;

    if (strcmp("system.posix_acl_access", name) == 0) return(0);  //** We don't allow setting that now
    if (strcmp("system.exnode", name) == 0) return(0);  //** We don't allow setting the exnode from FUSE
    if (strcmp("system.exnode.data", name) == 0) return(0);  //** We don't allow setting the exnode data from FUSE either
    if ((fs->enable_nfs4) && (strcmp("system.nfs4_acl", name) == 0)) return(0); //** We don't allow setting the NFS4 ACL if we are managing it

    FS_MON_OBJ_CREATE("FS_SETXATTR: fname=%s aname=%s", fname, name);

    TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].submitted);

    if ((_fs_perms_attr_denied(fs, ug, name)) || ((strcmp("lfs.usr1", name) == 0) && (!_fs_usr1_allowed(fs, ug)))) {
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EPERM");
        TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].errors);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].finished);
        return(-EPERM);
    }

    //** If needed get a read lock
    ofd = NULL;
    if ((fs->enable_internal_lock_mode) && (fs->rw_lock_attr_string) && (regexec(&(fs->rw_lock_attr_regex), name, 0, NULL, 0) == 0)) {
        if (fs->enable_fuse_hacks) {  //** See if we need to hack around FUSE oddities on order of operations
            if (lio_open_file_check(fs->lc, fname, &n_readers, &n_writers)) { //** We already have it open in some form with a lock
                goto already_have_a_lock;
            }
        }

        //** See what kind of lock we are getting.  If they just want tracking use a read lock
        lmode = (fs->enable_internal_lock_mode == 1) ? OS_MODE_WRITE_BLOCKING : OS_MODE_READ_BLOCKING;
        err = gop_sync_exec(os_open_object(fs->lc->os, fs->lc->creds, (char *)fname, lmode, fs->id, &ofd, fs->internal_locks_max_wait));
        if (err != OP_STATE_SUCCESS) {
            log_printf(15, "ERROR opening os object fname=%s attr=%s\n", fname, name);
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ENOLCK");
            TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].errors);
            TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].finished);
            return(-ENOLCK);
        }
    }

already_have_a_lock:
    if (flags != 0) { //** Got an XATTR_CREATE/XATTR_REPLACE
        v_size = -fs->lc->max_attr;
        val = NULL;
        err = lio_getattr(fs->lc, fs->lc->creds, (char *)fname, fs->id, (char *)name, (void **)&val, &v_size);
        if (val) tbx_free(val);
        exists = ((err == OP_STATE_SUCCESS) && (v_size >= 0)) ? 1 : 0;  //** A missing attribute is a success with no value
        if (flags == XATTR_CREATE) {
            if (exists) {
                if (ofd) gop_sync_exec(os_close_object(fs->lc->os, ofd));  //** Close it if needed
                FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EEXIST");
                TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].errors);
                TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].finished);
                return(-EEXIST);
            }
        } else if (flags == XATTR_REPLACE) {
            if (!exists) {
                if (ofd) gop_sync_exec(os_close_object(fs->lc->os, ofd));  //** Close it if needed
                FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ENOATTR");
                TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].errors);
                TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].finished);
                return(-ENOATTR);
            }
        }
    }

    v_size = size;
    //** See if we are trying to dump state
    if (strcmp("lfs.usr1", name) == 0) {
        lio_fs_set_usr1(fs, ug, name, fval, v_size);
        if (ofd) gop_sync_exec(os_close_object(fs->lc->os, ofd));  //** Close it if needed
        FS_MON_OBJ_DESTROY();
        TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].finished);
        return(0);
    } else if ((fs->enable_tape == 1) && (strcmp(name, LIO_FS_TAPE_ATTR) == 0)) {  //** Got the tape attribute
        //** Make sure we can access it
        if (!fs_osaz_attr_access(fs, ug, fname, name, OS_MODE_WRITE_IMMEDIATE, &filter)) {
            if (ofd) gop_sync_exec(os_close_object(fs->lc->os, ofd));  //** Close it if needed
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EACCES");
            TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].errors);
            TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].finished);
            return(-EACCES);
        }
        err = lio_fs_set_tape_attr(fs, ug, fname, fval, v_size);
        if (ofd) gop_sync_exec(os_close_object(fs->lc->os, ofd));  //** Close it if needed
        TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].finished);
        if (err != 0) {
            TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].errors);
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ERROR=%d", -err);
        } else {
            FS_MON_OBJ_DESTROY();
        }
        return(err);
    } else {
        //** Make sure we can access it
        if (!fs_osaz_attr_access(fs, ug, fname, name, OS_MODE_WRITE_IMMEDIATE, &filter)) {
            if (ofd) gop_sync_exec(os_close_object(fs->lc->os, ofd));  //** Close it if needed
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EACCES");
            TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].errors);
            TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].finished);
            return(-EACCES);
        }

        err = lio_setattr(fs->lc, fs->lc->creds, (char *)fname, fs->id, (char *)name, (void *)fval, v_size);
        if (err != OP_STATE_SUCCESS) {
            if (ofd) gop_sync_exec(os_close_object(fs->lc->os, ofd));  //** Close it if needed
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ENOENT");
            TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].errors);
            TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].finished);
            return(-ENOENT);
        }
    }

    if (ofd) gop_sync_exec(os_close_object(fs->lc->os, ofd));  //** Close it if needed

    TBX_STATS_INC(fs->stats.op[FS_SLOT_SETXATTR].finished);
    FS_MON_OBJ_DESTROY();

    return(0);
}

//*****************************************************************
// lio_fs_removexattr - Removes an extended attribute
//*****************************************************************

int lio_fs_removexattr(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, const char *name)
{
    int v_size, err, lmode;
    int n_readers, n_writers;
    os_fd_t *ofd;

    FS_MON_OBJ_CREATE("FS_RMXATTR: fname=%s aname=%s", fname, name);

    TBX_STATS_INC(fs->stats.op[FS_SLOT_RMXATTR].submitted);

    //** We don't allow setting these attributes from the FS
    if ((strcmp("system.posix_acl_access", name) == 0) ||
        (strcmp("system.exnode", name) == 0) ||
        (strcmp("system.exnode.data", name) == 0)) {
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EACCES");
        TBX_STATS_INC(fs->stats.op[FS_SLOT_RMXATTR].errors);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_RMXATTR].finished);
        return(-EACCES);
    }

    if (_fs_perms_attr_denied(fs, ug, name)) {
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EPERM");
        TBX_STATS_INC(fs->stats.op[FS_SLOT_RMXATTR].errors);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_RMXATTR].finished);
        return(-EPERM);
    }

    if ((fs->enable_tape == 1) && (strcmp(name, LIO_FS_TAPE_ATTR) == 0)) {  //** Nothing to remove
        FS_MON_OBJ_DESTROY();
        TBX_STATS_INC(fs->stats.op[FS_SLOT_RMXATTR].finished);
        return(0);
    }

    //** Make sure we can access it
    if (!fs_osaz_object_access(fs, ug, fname, OS_MODE_WRITE_IMMEDIATE)) {
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EACCES");
        TBX_STATS_INC(fs->stats.op[FS_SLOT_RMXATTR].errors);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_RMXATTR].finished);
        return(-EACCES);
    }

    //** If needed get a lock
    ofd = NULL;
    if ((fs->enable_internal_lock_mode) && (fs->rw_lock_attr_string) && (regexec(&(fs->rw_lock_attr_regex), name, 0, NULL, 0) == 0)) {
        if (fs->enable_fuse_hacks) {  //** See if we need to hack around FUSE oddities on order of operations
            if (lio_open_file_check(fs->lc, fname, &n_readers, &n_writers)) { //** We already have it open in some form with a lock
                goto already_have_a_lock;
            }
        }

        //** See what kind of lock we are getting.  If they just want tracking use a read lock
        lmode = (fs->enable_internal_lock_mode == 1) ? OS_MODE_WRITE_BLOCKING : OS_MODE_READ_BLOCKING;
        err = gop_sync_exec(os_open_object(fs->lc->os, fs->lc->creds, (char *)fname, lmode, fs->id, &ofd, fs->internal_locks_max_wait));
        if (err != OP_STATE_SUCCESS) {
            log_printf(15, "ERROR opening os object fname=%s attr=%s\n", fname, name);
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ENOLCK");
            TBX_STATS_INC(fs->stats.op[FS_SLOT_RMXATTR].errors);
            TBX_STATS_INC(fs->stats.op[FS_SLOT_RMXATTR].finished);
            return(-ENOLCK);
        }
    }

already_have_a_lock:
    v_size = -1;
    err = lio_setattr(fs->lc, fs->lc->creds, (char *)fname, fs->id, (char *)name, NULL, v_size);
    if (err != OP_STATE_SUCCESS) {
        if (ofd) gop_sync_exec(os_close_object(fs->lc->os, ofd));  //** Close it if needed
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ENOENT");
        TBX_STATS_INC(fs->stats.op[FS_SLOT_RMXATTR].errors);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_RMXATTR].finished);
        return(-ENOENT);
    }

    if (ofd) gop_sync_exec(os_close_object(fs->lc->os, ofd));  //** Close it if needed

    TBX_STATS_INC(fs->stats.op[FS_SLOT_RMXATTR].finished);
    FS_MON_OBJ_DESTROY();

    return(0);
}

//*************************************************************************
// fs_link_error - Returns the error for a link that failed.  Anything that isn't an error a link can give is EIO.
//*************************************************************************

static int fs_link_error(gop_op_status_t status)
{
    switch (status.error_code) {
    case EEXIST:
    case ENOENT:
    case ENOTDIR:
    case EACCES:
    case EPERM:
    case EMLINK:
    case ENAMETOOLONG:
    case ENOSPC:
        return(status.error_code);
    }
    return(EIO);
}

//*************************************************************************
// fs_link_denied - Returns the error for a link that failed the access check, which also fails if something's missing.
//    oldname is NULL for a symlink since its target doesn't matter.
//*************************************************************************

static int fs_link_denied(lio_fs_t *fs, const char *oldname, const char *newname)
{
    char *dir, *file;
    int ftype;

    if ((oldname) && (lio_fs_exists(fs, oldname) == 0)) return(ENOENT);

    lio_os_path_split(newname, &dir, &file);
    ftype = lio_fs_exists(fs, dir);
    if (dir) tbx_free(dir);
    if (file) tbx_free(file);

    if (ftype == 0) return(ENOENT);
    return(((ftype > 0) && ((ftype & OS_OBJECT_DIR_FLAG) == 0)) ? ENOTDIR : EACCES);
}

//*************************************************************************
// lio_fs_hardlink - Creates a hardlink to an existing file
//*************************************************************************

int lio_fs_hardlink(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *oldname, const char *newname)
{
    gop_op_status_t status;
    int err;

    FS_MON_OBJ_CREATE("FS_HARDLINK: oldname=%s newname=%s", oldname, newname);

    //** Make sure we can access it
    if (!(fs_osaz_object_remove(fs, ug, oldname) && fs_osaz_object_create(fs, ug, newname))) {
        err = fs_link_denied(fs, oldname, newname);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("%s", strerror(err));
        TBX_STATS_INC(fs->stats.op[FS_SLOT_HARDLINK].errors);
        return(-err);
    }

    TBX_STATS_INC(fs->stats.op[FS_SLOT_HARDLINK].submitted);

    //** Now do the hard link
    status = gop_sync_exec_status(lio_link_gop(fs->lc, fs->lc->creds, 0, (char *)oldname, (char *)newname, fs->id));
    TBX_STATS_INC(fs->stats.op[FS_SLOT_HARDLINK].finished);
    if (status.op_status != OP_STATE_SUCCESS) {
        err = fs_link_error(status);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("%s", strerror(err));
        TBX_STATS_INC(fs->stats.op[FS_SLOT_HARDLINK].errors);
        return(-err);
    }

    FS_MON_OBJ_DESTROY();

    return(0);
}

//*****************************************************************
//  lio_fs_readlink - Reads the object symlink
//*****************************************************************

int lio_fs_readlink(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, char *buf, size_t bsize)
{
    int v_size, err, i;
    char *val;

    log_printf(15, "fname=%s\n", fname);

    FS_MON_OBJ_CREATE("FS_READLINK: fname=%s", fname);

    //** Make sure we can access it
    if (!fs_osaz_link_access(fs, ug, fname, OS_MODE_READ_IMMEDIATE)) {  //** It's the link that's read, not what it points to
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EACCES");
        return(-EACCES);
    }

    v_size = -fs->lc->max_attr;
    val = NULL;
    err = lio_getattr(fs->lc, fs->lc->creds, (char *)fname, fs->id, "os.link", (void **)&val, &v_size);
    if (err != OP_STATE_SUCCESS) {
        buf[0] = 0;
        if (lio_fs_exists(fs, fname) == 0) {  //** The link's own check doesn't look for it so it can be missing
            FS_MON_OBJ_DESTROY_MESSAGE_ERROR("ENOENT");
            return(-ENOENT);
        }
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EIO");
        return(-EIO);
    } else if (v_size <= 0) {
        buf[0] = 0;
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("EINVAL");
        return(-EINVAL);
    }

    if (val) {
        snprintf(buf, bsize, "%s", (char *)val);
        tbx_free(val);
    } else {
        buf[0] = 0;
    }

    i=bsize;
    log_printf(15, "fname=%s bsize=%d link=%s\n", fname, i, buf);
    tbx_log_flush();

    FS_MON_OBJ_DESTROY();

    return(0);
}

//*****************************************************************
//  lio_fs_symlink - Makes a symbolic link
//*****************************************************************

int lio_fs_symlink(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *link, const char *newname)
{
    gop_op_status_t status;
    int err;

    FS_MON_OBJ_CREATE("FS_SYMLINK: link=%s newname=%s", link, newname);

    //** Make sure we can access it
    if (!fs_osaz_object_create(fs, ug, newname)) {
        err = fs_link_denied(fs, NULL, newname);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("%s", strerror(err));
        TBX_STATS_INC(fs->stats.op[FS_SLOT_SYMLINK].errors);
        return(-err);
    }

    TBX_STATS_INC(fs->stats.op[FS_SLOT_SYMLINK].submitted);

    //** Now do the sym link
    status = gop_sync_exec_status(lio_link_gop(fs->lc, fs->lc->creds, 1, (char *)link, (char *)newname, fs->id));
    if (status.op_status != OP_STATE_SUCCESS) {
        TBX_STATS_INC(fs->stats.op[FS_SLOT_SYMLINK].errors);
        TBX_STATS_INC(fs->stats.op[FS_SLOT_SYMLINK].finished);
        err = fs_link_error(status);
        FS_MON_OBJ_DESTROY_MESSAGE_ERROR("%s", strerror(err));
        return(-err);
    }

    //**See if the OSAZ wants to mangle the UID/GID
    fs_modify_perms(fs, ug, newname, &(ug->uid), &(ug->gid[0]), NULL);

    TBX_STATS_INC(fs->stats.op[FS_SLOT_SYMLINK].finished);
    FS_MON_OBJ_DESTROY();

    return(0);
}

//*************************************************************************
// lio_fs_statvfs - Returns the file system size
//*************************************************************************

int lio_fs_statvfs(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, struct statvfs *sfs)
{
    lio_rs_space_t space;
    char *config;

    FS_MON_OBJ_CREATE("FS_STATVFS");

    memset(sfs, 0, sizeof(struct statvfs));

    //** Get the config
    config = rs_get_rid_config(fs->lc->rs);

    //** And parse it
    space = rs_space(config);
    tbx_free(config);

    sfs->f_bsize = 4096;
    sfs->f_blocks = space.total_up / sfs->f_bsize;;
    sfs->f_bfree = space.free_up / sfs->f_bsize;
    sfs->f_bavail = sfs->f_bfree;
    sfs->f_files = 1;
    sfs->f_ffree = 10*1024*1024;
    sfs->f_namemax = 4096 - 100;

    FS_MON_OBJ_DESTROY();
    return(0);
}

//*************************************************************************
// lio_fs_statfs - Returns the files system size
//*************************************************************************

int lio_fs_statfs(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *fname, struct statfs *sfs)
{
    lio_rs_space_t space;
    char *config;

    FS_MON_OBJ_CREATE("FS_STATFS");

    memset(sfs, 0, sizeof(*sfs));

    //** Get the config
    config = rs_get_rid_config(fs->lc->rs);

    //** And parse it
    space = rs_space(config);
    tbx_free(config);

    sfs->f_bsize = 4096;
    sfs->f_blocks = space.total_up / sfs->f_bsize;;
    sfs->f_bfree = space.free_up / sfs->f_bsize;
    sfs->f_bavail = sfs->f_bfree;
    sfs->f_files = 1;
    sfs->f_ffree = 10*1024*1024;
    sfs->f_frsize = 6*16*1024;
    sfs->f_namelen = 4096 - 100;

    FS_MON_OBJ_DESTROY();
    return(0);
}

//*************************************************************************
// lio_fs_info_fn - Signal handler to dump info
//*************************************************************************

void lio_fs_info_fn(void *arg, FILE *fd)
{
    lio_fs_t *fs = arg;
    char ppbuf1[100];

    fprintf(fd, "---------------------------------- FS config start --------------------------------------------\n");
    fprintf(fd, "[%s]\n", fs->fs_section);
    fprintf(fd, "authz = %s\n", fs->authz_section);
    fprintf(fd, "enable_tape = %d\n", fs->enable_tape);
    fprintf(fd, "enable_osaz_acl_mappings = %d\n", fs->enable_osaz_acl_mappings);
    fprintf(fd, "enable_osaz_secondary_gids = %d\n", fs->enable_osaz_secondary_gids);
    fprintf(fd, "enable_nfs4 = %d\n", fs->enable_nfs4);
    fprintf(fd, "enable_security_attr_checks = %d\n", fs->enable_security_attr_checks);
    fprintf(fd, "enable_fuse_hacks = %d\n", fs->enable_fuse_hacks);
    fprintf(fd, "fs_checks_acls = %d  # Should only be 0 if running lio_fuse and the FUSE kernel supports FUSE_CAP_POSIX_ACL\n", fs->fs_checks_acls);
    fprintf(fd, "chown_errno = %d # Silently fail on chown if 0. Otherwise this is the errno reported. Should be non-negative.\n", fs->chown_errno);
    fprintf(fd, "enable_internal_lock_mode = %d # 0=No locks, 1=Internal R/W locks, 2=Internal shared locks for tracking\n", fs->enable_internal_lock_mode);
    if (fs->enable_internal_lock_mode) fprintf(fd, "internal_locks_max_wait = %d\n", fs->internal_locks_max_wait);
    fprintf(fd, "user_locks_max_wait = %d\n", fs->user_locks_max_wait);
    if (fs->rw_lock_attr_string) fprintf(fd, "rw_lock_attrs = %s\n", fs->rw_lock_attr_string);
    fprintf(fd, "enable_fifo = %d\n", fs->enable_fifo);
    fprintf(fd, "enable_socket = %d\n", fs->enable_socket);
    fprintf(fd, "xattr_error_for_hard_errors = %d\n", fs->xattr_error_for_hard_errors);
    fprintf(fd, "ug_mode = %s\n", _ug_mode_string[fs->ug_mode]);
    fprintf(fd, "readdir_prefetch_size = %d\n", fs->readdir_prefetch_size);
    fprintf(fd, "n_merge = %d\n", fs->n_merge);
    fprintf(fd, "copy_bufsize = %s\n", tbx_stk_pretty_print_double_with_scale(1024, fs->copy_bufsize, ppbuf1));

    fprintf(fd, "\n");
    fprintf(fd, "# FS Op stats ------------------------\n");
    tbx_stats_printf(fd, fs->stats.op, _fs_stat_name, FS_SLOT_SIZE);
    fprintf(fd, "\n");

    //** Print the AuthZ configuration
    osaz_print_running_config(fs->osaz, fd, 1);
}

//*************************************************************************
//  lio_fs_create - Creates a file system handle for use.
//     NOTE: This assumes that lio_init() has already been called
//
//     fd          - INI file to use for getting options.
//     fs_section  - Section from INI for parsing. Defaults to "fs" if NULL
//     lc          - LIO context. if NULL then the global lio_gc is used
//
//*************************************************************************

lio_fs_t *lio_fs_create(tbx_inip_file_t *fd, const char *fs_section, lio_config_t *lc, uid_t uid, gid_t gid)
{
    lio_fs_t *fs;
    char *atype;
    osaz_create_t *osaz_create;
    int i, n, err;

    tbx_type_malloc_clear(fs, lio_fs_t, 1);

    //** Configure the stats for logging
    for (i=0; i<FS_SLOT_SIZE; i++) {
        fs->stats.op[i].type = TBX_STATS_TYPE_COUNT;
    }
    fs->stats.op[FS_SLOT_IO_DT].type = TBX_STATS_TYPE_TIME_2;

    fs->lc = (lc) ? lc : lio_gc;
    fs->fs_section = (fs_section) ? tbx_stk_strdup(fs_section) : tbx_stk_strdup("fs");

    fs->enable_tape = tbx_inip_get_integer(fs->lc->ifd, fs->fs_section, "enable_tape", 0);
    fs->enable_osaz_acl_mappings = tbx_inip_get_integer(fd, fs->fs_section, "enable_osaz_acl_mappings", 0);
    fs->enable_osaz_secondary_gids = tbx_inip_get_integer(fd, fs->fs_section, "enable_osaz_secondary_gids", 0);
    fs->enable_nfs4 = tbx_inip_get_integer(fd, fs->fs_section, "enable_nfs4", 0);
    fs->enable_security_attr_checks = tbx_inip_get_integer(fd, fs->fs_section, "enable_security_attr_checks", 0);
    fs->enable_fifo = tbx_inip_get_integer(fs->lc->ifd, fs->fs_section, "enable_fifo", 0);
    fs->enable_socket = tbx_inip_get_integer(fs->lc->ifd, fs->fs_section, "enable_socket", 0);
    fs->fs_checks_acls = tbx_inip_get_integer(fs->lc->ifd, fs->fs_section, "fs_checks_acls", 1);
    fs->xattr_error_for_hard_errors = tbx_inip_get_integer(fs->lc->ifd, fs->fs_section, "xattr_error_for_hard_errors", 0);
    fs->chown_errno = tbx_inip_get_integer(fs->lc->ifd, fs->fs_section, "chown_errno", ENOSYS);
    atype = tbx_inip_get_string(fd, fs->fs_section, "ug_mode", _ug_mode_string[UG_GLOBAL]);
    fs->ug_mode = UG_GLOBAL;
    if (strcmp(atype, _ug_mode_string[UG_UID]) == 0) {
        fs->ug_mode = UG_UID;
    } else if (strcmp(atype, _ug_mode_string[UG_FSUID]) == 0) {
        fs->ug_mode = UG_FSUID;
    }
    tbx_free(atype);

    fs->enable_fuse_hacks = tbx_inip_get_integer(fs->lc->ifd, fs->fs_section, "enable_fuse_hacks", 0);
    fs->enable_internal_lock_mode = tbx_inip_get_integer(fs->lc->ifd, fs->fs_section, "enable_internal_lock_mode", 0);
    fs->internal_locks_max_wait = 60;     //** Default is to wait 60s if not using locks. It should be immediate in this case
    if (fs->enable_internal_lock_mode) {
        fs->internal_locks_max_wait = tbx_inip_get_integer(fs->lc->ifd, fs->fs_section, "internal_locks_max_wait", 600);
    }

    fs->user_locks_max_wait = tbx_inip_get_integer(fs->lc->ifd, fs->fs_section, "user_locks_max_wait", 600);

    //** See if there are any attributes to not cache (and optionally protect with RW locks if enabled
    fs->rw_lock_attr_string = tbx_inip_get_string(fd, fs->fs_section, "rw_lock_attrs", NULL);
    if (fs->rw_lock_attr_string) {
        if (lio_os_globregex_parse(&(fs->rw_lock_attr_regex), fs->rw_lock_attr_string) != 0) {
            log_printf(0, "ERROR: Failed parsing rw_lock_attr glob/regex! string=%s\n", fs->rw_lock_attr_string);
            fprintf(stderr, "ERROR: Failed parsing rw_lock_attr glob/regex! string=%s\n", fs->rw_lock_attr_string);
            fflush(stderr);
            abort();
        }
    }

    fs->n_merge = tbx_inip_get_integer(fd, fs->fs_section, "n_merge", 0);
    fs->copy_bufsize = tbx_inip_get_integer(fd, fs->fs_section, "copy_bufsize", 10*1024*1024);
    fs->readdir_prefetch_size = tbx_inip_get_integer(fd, fs->fs_section, "readdir_prefetch_size", 1000);

    tbx_apr_pool_create(&(fs->mpool), NULL);
    apr_thread_mutex_create(&(fs->lock), APR_THREAD_MUTEX_DEFAULT, fs->mpool);
    fs->open_files = apr_hash_make(fs->mpool);
    fs->moving = tbx_stack_new();
    fs->busy = tbx_stack_new();

    //** Load the OS AuthZ framework
    fs->authz_section = tbx_inip_get_string(fd, fs->fs_section, "authz", OSAZ_TYPE_FAKE);
    atype = tbx_inip_get_string(fs->lc->ifd, fs->authz_section, "type", OSAZ_TYPE_FAKE);
    osaz_create = lio_lookup_service(fs->lc->ess, OSAZ_AVAILABLE, atype);
    fs->osaz = (*osaz_create)(fs->lc->ess, fd, fs->authz_section, NULL);
    fs->osaz_allows_all = (strcmp(atype, OSAZ_TYPE_FAKE) == 0) ? 1 : 0;
    tbx_free(atype);

    //** See if the OSAZ needs some help with ATTRs
    n = 0;  //** Initialize to 0 since we are seeing if we need to add extra space
    osaz_ns_acl_add(fs->osaz, 0, &n, NULL);
    fs->_inode_key_size = (fs->enable_security_attr_checks) ? _inode_key_size_security : _inode_key_size_core;
    tbx_type_malloc_clear(fs->stat_keys, char *, fs->_inode_key_size+n);
    for (i=0; i<fs->_inode_key_size; i++) fs->stat_keys[i] = _inode_keys[i];
    i = fs->_inode_key_size;
    fs->acl_key_start = i;
    fs->_inode_key_size = fs->_inode_key_size + n;
    osaz_ns_acl_add(fs->osaz, i, &(fs->_inode_key_size), fs->stat_keys);

    //** Get the default host ID for opens
    fs->id = lio_lookup_service(fs->lc->ess, ESS_RUNNING, ESS_ONGOING_HOST_ID);

    //** Make the AuthZ hint.  We really only care about the uid/gids which is a byproduct of setting things up
    lio_fs_fill_os_authz_local(fs, &(fs->ug), uid, gid);
    osaz_ug_hint_release(fs->osaz, fs->lc->creds, &(fs->ug)); //** Got ahead and free the hint since the ugi/gids are in the actual ug struct

    tbx_siginfo_handler_add(SIGUSR1, lio_fs_info_fn, fs);

    //** Make sure we have a location to store open files to be deleted
    fs->pending_delete_prefix = tbx_inip_get_string(fd, fs->fs_section, "pending_delete_prefix", "/.lfs");
    if (fs->pending_delete_prefix) {
        fs->pending_delete_prefix_len = strlen(fs->pending_delete_prefix);
        if (lio_exists(fs->lc, fs->lc->creds, fs->pending_delete_prefix) == 0) {
            err = lio_fs_mkdir(fs, NULL, fs->pending_delete_prefix, 0);
            if (err != 0) {
                fprintf(stderr, "ERROR: err=%d Unable to make pending_delete directory: %s\n", err, fs->pending_delete_prefix);
                log_printf(0, "ERROR: err=%d Unable to make pending_delete directory: %s\n", err, fs->pending_delete_prefix);
                notify_printf(fs->lc->notify, 1, fs->lc->creds, "ERROR: err=%d Unable to make pending_delete directory: %s\n", err, fs->pending_delete_prefix);
                exit(1);
            }
        }
    }

    log_printf(15, "END\n");
    return(fs);
}

//*************************************************************************
// lio_fs_destroy - Destroy a file system object
//*************************************************************************

void lio_fs_destroy(lio_fs_t *fs)
{
    fs_open_file_t *fop;
    apr_hash_index_t *hi;

    log_printf(0, "shutting down\n");
    tbx_log_flush();

    tbx_siginfo_handler_remove(SIGUSR1, lio_fs_info_fn, fs);

    //** Cleanup the open file hash
    for (hi=apr_hash_first(fs->mpool, fs->open_files); hi; hi = apr_hash_next(hi)) {
        apr_hash_this(hi, NULL, NULL, (void **)&fop);
        log_printf(0, "ERROR: LFS_OPEN_FILE: fname=%s sid= " XIDT " ref=%d remove=%d\n", fop->fname, fop->sid, fop->ref_count, fop->remove_on_close);
        if (fop->prev_fname) tbx_free(fop->prev_fname);
        tbx_free(fop->fname);
        tbx_free(fop);
    }
    tbx_stack_free(fs->moving, 1);
    tbx_stack_free(fs->busy, 1);

    //** Release our global hint if used
    osaz_ug_hint_release(fs->osaz, fs->lc->creds, &(fs->ug));

    //** Destroy the OSAZ
    osaz_destroy(fs->osaz);

    //** Clean up everything else
    if (fs->pending_delete_prefix) tbx_free(fs->pending_delete_prefix);
    if (fs->authz_section) tbx_free(fs->authz_section);
    if (fs->fs_section) tbx_free(fs->fs_section);
    if (fs->rw_lock_attr_string) {
        regfree(&(fs->rw_lock_attr_regex));
        tbx_free(fs->rw_lock_attr_string);
    }
    tbx_free(fs->stat_keys);  //** All the attrs are static strings

    apr_thread_mutex_destroy(fs->lock);
    tbx_apr_pool_destroy(fs->mpool);

    if (fs->rw_hints) tbx_free(fs->rw_hints);
    tbx_free(fs);
}
