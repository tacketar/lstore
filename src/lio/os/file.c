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
// Simple file backed object storage service implementation
//***********************************************************************

#define _log_module_index 155

#include <apr.h>
#include <apr_errno.h>
#include <apr_hash.h>
#include <apr_network_io.h>
#include <tbx/apr_pool_wrapper.h>
#include <apr_thread_cond.h>
#include <apr_thread_mutex.h>
#include <apr_time.h>
#include <dirent.h>
#include <gop/gop.h>
#include <gop/tp.h>
#include <gop/types.h>
#include <lio/lio.h>
#include <regex.h>
#include <stdint.h>
#include <stdio.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <string.h>
#include <sys/sendfile.h>
#include <sys/stat.h>
#include <tbx/append_printf.h>
#include <tbx/apr_wrapper.h>
#include <tbx/assert_result.h>
#include <tbx/atomic_counter.h>
#include <tbx/chksum.h>
#include <tbx/fmttypes.h>
#include <tbx/list.h>
#include <tbx/log.h>
#include <tbx/io.h>
#include <tbx/pigeon_coop.h>
#include <tbx/que.h>
#include <tbx/random.h>
#include <tbx/stack.h>
#include <tbx/string_token.h>
#include <tbx/transfer_buffer.h>
#include <tbx/type_malloc.h>
#include <tbx/varint.h>
#include <unistd.h>

#include "authn.h"
#include "authn/fake.h"
#include "ex3/system.h"
#include "ex3/types.h"
#include "misc_stats.h"
#include "lio.h"
#include "os.h"
#include "os/file.h"
#include "osaz/fake.h"

tbx_notify_t *rlog; //REMOVE ME BEFORE COMMIT!!!!! USED FOR DEBUGGING ONLY

static lio_osfile_priv_t osf_default_options = {
    .section = "os_file",
    .base_path = "/lio/osfile",
    .os_activity = "notify_os_activity",
    .piter_enable = 0,
    .n_piter_threads = 2,
    .n_piter_que_fname = 1024,
    .n_piter_que_attr = 1024,
    .n_piter_fname_size = 1024,
    .n_piter_attr_size = 1*1024*1024,
    .shard_enable = 0,
    .shard_splits = 10000,
    .n_shard_prefix = 0,
    .shard_prefix = NULL,
    .internal_lock_size = 10*1024,
    .max_copy = 10*1024*1024,
    .hardlink_dir_size = 256,
    .authz_section = NULL,
    .relocate_namespace_attr_to_shard = 1,
    .relocate_min_size = 1024*1024,
    .rebalance_notify_section = "rebalance_notify",
    .rebalance_config_fname = "/tmp/rebalance.cfg",
    .rebalance_section = "rebalance",
    .changelog_name = "/tmp/change.log",
    .mergelog_name = "/tmp/merge.log",
    .delta_fraction = 0.05,
    .inode_path = NULL,
    .ilut_section = NULL
};

typedef struct {
    ex_off_t used;
    ex_off_t free;
    ex_off_t total;
    ex_off_t lo_target;
    ex_off_t hi_target;
    double   used_fraction;
    int      converged;
    int      prefix_len;
} shard_stats_t;

typedef struct {
    int all_converged;
    int namespace_to_shard;
    int last_shard;
    shard_stats_t shard[];
} shard_rebalance_t;

typedef struct {
    DIR *d;
    struct dirent *entry;
    int slot;
    int type;
    char *frag;
} osf_dir_t;

typedef struct {
    tbx_stack_t *active_stack;
    tbx_stack_t *pending_stack;
    int read_count;
    int write_count;
    tbx_pch_t pch;
} fobj_lock_t;

#define FOL_OS   0
#define FOL_USER 1

typedef struct {
    char realpath[OS_PATH_MAX];
    lio_object_service_fn_t *os;
    char *object_name;
    char *opath;         //** This is the immutable path that can be safely used outside locks and never gets updated. It's just the original path
    char *attr_dir;
    char *id;
    int ftype;
    int mode;
    tbx_atomic_int_t user_mode;
    fobj_lock_t *fol[2];
    int ilock_rp;     //** Realpath slot
    int ilock_obj;    //** User specified path slot
    uint64_t uuid;
} osfile_fd_t;

typedef struct {
    apr_thread_cond_t *cond;
    osfile_fd_t *fd;
    int rw_mode;
    int abort;
} fobj_lock_task_t;

typedef struct {
    lio_object_service_fn_t *os;
    char *path;
    int mode;
    char *id;
    lio_creds_t *creds;
    osfile_fd_t **fd;
    osfile_fd_t *cfd;
    char *realpath;
    lio_os_authz_local_t  *ug;
    uint64_t uuid;
    int max_wait;
} osfile_open_op_t;

typedef struct {
    lio_object_service_fn_t *os;
    int mode;
    osfile_fd_t *fd;
    int max_wait;
} osfile_lock_user_op_t;

typedef struct {
    lio_object_service_fn_t *os;
    osfile_fd_t *fd;
    lio_creds_t *creds;
    char *path;
    char *realpath;
    lio_os_authz_local_t  *ug;
    char **key;
    void **val;
    char *key_tmp;
    void *val_tmp;
    int *v_size;
    int v_tmp;
    int n;
} osfile_attr_op_t;


typedef struct {
    lio_object_service_fn_t *os;
    osfile_fd_t *fd;
    lio_creds_t *creds;
    char *realpath;
    lio_os_authz_local_t  *ug;
    DIR *d;
    apr_pool_t       *mpool;  //** Needa separate pool for making the va_index. Only way to do this since no apr_hash_iter_destroy fn exists
    apr_hash_index_t *va_index;
    lio_os_regex_table_t *regex;
    char *key;
    void *value;
    int v_max;
} osfile_attr_iter_t;

typedef struct {
    osf_dir_t *d;
    char *entry;
    char path[OS_PATH_MAX];
    char realpath[OS_PATH_MAX];
    regex_t *preg;
    long prev_pos;
    long curr_pos;
    int firstpass;
    char *fragment;
    int fixed_prefix;
} osf_obj_level_t;

typedef struct {
    int prefix_len;
    int ftype;
    char *fname;
    char *realpath;
} piq_fname_t;

typedef struct {
    int len;
    void *value;
} piq_attr_t;


typedef struct {
    apr_pool_t *mpool;
    apr_thread_t **attr_workers;
    apr_thread_t *fname_worker;
    tbx_atomic_int_t n_active;
    tbx_atomic_int_t abort;
    tbx_que_t *que_fname;
    tbx_que_t *que_attr;
    int attr_curr_slot;
    piq_attr_t *attr_curr;
    int optimized_enable;
} piter_t;

typedef struct {
    lio_object_service_fn_t *os;
    lio_os_regex_table_t *table;
    lio_os_regex_table_t *attr;
    lio_os_regex_table_t *object_regex;
    regex_t *object_preg;
    osf_obj_level_t *level_info;
    lio_creds_t *creds;
    lio_os_authz_local_t ug;
    os_attr_iter_t **it_attr;
    piter_t *piter;
    os_fd_t *fd;
    tbx_stack_t *recurse_stack;
    apr_pool_t *mpool;
    apr_hash_t *symlink_loop;
    int (*next_object)(os_object_iter_t *oit, char **fname, int *prefix_len);
    char rp[OS_PATH_MAX];
    char prev_match[OS_PATH_MAX];
    char *realpath;
    char **key;
    void **val;
    int *v_size;
    int *v_size_user;
    int n_list;
    int v_fixed;
    int recurse_depth;
    int max_level;
    int v_max;
    int curr_level;
    int prev_match_prefix;
    int mode;
    int object_types;
    int skip_object_types;
    int finished;
} osf_object_iter_t;

typedef struct {
    lio_object_service_fn_t *os;
    lio_creds_t *creds;
    lio_os_regex_table_t *rpath;
    lio_os_regex_table_t *object_regex;
    tbx_atomic_int_t abort;
    int obj_types;
    int recurse_depth;
} osfile_remove_regex_op_t;

typedef struct {
    lio_object_service_fn_t *os;
    lio_creds_t *creds;
    lio_os_regex_table_t *rpath;
    lio_os_regex_table_t *object_regex;
    int recurse_depth;
    int object_types;
    char **key;
    void **val;
    char *id;
    int *v_size;
    int n_keys;
    tbx_atomic_int_t abort;
} osfile_regex_object_attr_op_t;

typedef struct {
    lio_object_service_fn_t *os;
    lio_creds_t *creds;
    char *src_path;
    char *dest_path;
    char *stash_path;    //** Only used by replace_object
    char *inode;         //** Only used by remove_object_inode
    char **key;
    void **val;
    int *v_size;
    int n_keys;
    char *id;
    int type;
    int no_lock;
} osfile_mk_mv_rm_t;

typedef struct {
    lio_object_service_fn_t *os;
    lio_creds_t *creds;
    osfile_fd_t *fd;
    char **key_old;
    char **key_new;
    char *single_old;
    char *single_new;
    int n;
} osfile_move_attr_t;

typedef struct {
    lio_object_service_fn_t *os;
    lio_creds_t *creds;
    osfile_fd_t *fd_src;
    osfile_fd_t *fd_dest;
    char **key_src;
    char **key_dest;
    char *single_path;
    char *single_src;
    char *single_dest;
    char **src_path;
    int n;
} osfile_copy_attr_t;

typedef struct {
    lio_object_service_fn_t *os;
    lio_creds_t *creds;
    char *path;
    lio_os_regex_table_t *regex;
    DIR *ad;
    char *ad_path;
    os_object_iter_t *it;
    ex_off_t n_objects_processed_dir;
    ex_off_t n_objects_bad_dir;
    ex_off_t n_objects_processed_file;
    ex_off_t n_objects_bad_file;
    int mode;
} osfile_fsck_iter_t;

#define OSF_IS_REAL_DIR(ftype) (((ftype) & OS_OBJECT_DIR_FLAG) && (((ftype) & OS_OBJECT_SYMLINK_FLAG) == 0))
#define osf_obj_lock(lock)  apr_thread_mutex_lock(lock)
#define osf_obj_unlock(lock)  apr_thread_mutex_unlock(lock)
#define REBALANCE_LOCK(os, osf, path, didlock) \
    {  \
        did_lock = 0; \
        if (osf->rebalance_running == 1) { \
            rebalance_update_count(os, path, 1); \
            apr_thread_mutex_lock(osf->rebalance_lock); \
            did_lock = 1; \
        } \
     }
#define REBALANCE_2LOCK(os, osf, path1, path2, didlock) \
    {  \
        did_lock = 0; \
        if (osf->rebalance_running == 1) { \
            apr_thread_mutex_lock(osf->rebalance_lock); \
            rebalance_update_count(os, path1, 0); \
            rebalance_update_count(os, path2, 0); \
            did_lock = 1; \
        } \
     }
#define REBALANCE_4LOCK(os, osf, path1, path2, path3, path4, didlock) \
    {  \
        did_lock = 0; \
        if (osf->rebalance_running == 1) { \
            apr_thread_mutex_lock(osf->rebalance_lock); \
            rebalance_update_count(os, path1, 0); \
            rebalance_update_count(os, path2, 0); \
            rebalance_update_count(os, path3, 0); \
            rebalance_update_count(os, path4, 0); \
            did_lock = 1; \
        } \
     }
#define REBALANCE_UNLOCK(osf, didlock) { if (did_lock) apr_thread_mutex_unlock(osf->rebalance_lock); }


void rebalance_update_count(lio_object_service_fn_t *os, const char *path, int do_lock);
int osf_realpath_lock(osfile_fd_t *fd);
void osf_internal_fd_lock(lio_object_service_fn_t *os, osfile_fd_t *fd);
void osf_internal_fd_unlock(lio_object_service_fn_t *os, osfile_fd_t *fd);
gop_op_status_t osf_get_multiple_attr_fn(void *arg, int id);
char *resolve_hardlink(lio_object_service_fn_t *os, char *src_path, int add_prefix);
apr_thread_mutex_t *osf_retrieve_lock(lio_object_service_fn_t *os, const char *path, int *table_slot);
int osf_set_attr(lio_object_service_fn_t *os, lio_creds_t *creds, osfile_fd_t *ofd, char *attr, void *val, int v_size, int *atype, int append_val);
int osf_get_attr(lio_object_service_fn_t *os, lio_creds_t *creds, osfile_fd_t *ofd, char *attr, void **val, int *v_size, int *atype, lio_os_authz_local_t *ug, const char *realpath, int flag_missing_as_error);
gop_op_generic_t *osfile_set_attr(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *fd, char *key, void *val, int v_size);
os_attr_iter_t *osfile_create_attr_iter(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, lio_os_regex_table_t *attr, int v_max);
void osfile_destroy_attr_iter(os_attr_iter_t *oit);
gop_op_status_t osfile_open_object_fn(void *arg, int id);
gop_op_generic_t *osfile_open_object(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, int mode, char *id, os_fd_t **pfd, int max_wait);
gop_op_status_t osfile_close_object_fn(void *arg, int id);
gop_op_generic_t *osfile_close_object(lio_object_service_fn_t *os, os_fd_t *fd);
os_object_iter_t *osfile_create_object_iter(lio_object_service_fn_t *os, lio_creds_t *creds, lio_os_regex_table_t *path, lio_os_regex_table_t *object_regex, int object_types,
        lio_os_regex_table_t *attr,  int recurse_depth, os_attr_iter_t **it_attr, int v_max);
int osfile_next_object(os_object_iter_t *oit, char **fname, int *prefix_len);
void osfile_destroy_object_iter(os_object_iter_t *it);
gop_op_status_t osf_set_multiple_attr_fn(void *arg, int id);
int lowlevel_set_attr(lio_object_service_fn_t *os, char *attr_dir, char *attr, void *val, int v_size);
char *object_attr_dir(lio_object_service_fn_t *os, const char *prefix, const char *path, int ftype);
int osf_purge_dir(lio_object_service_fn_t *os, const char *path, int depth);
int safe_remove(lio_object_service_fn_t *os, const char *path);
int osf_store_attr(lio_object_service_fn_t *os, const char *fname, const void *val, int v_size, int append);
gop_op_status_t osfile_abort_lock_user_object_fn(void *arg, int id);
int osf_get_inode(lio_object_service_fn_t  *os, lio_creds_t *creds, const char *rpath, int ftype, char *inode, int *inode_len);
//** Who's reading or writing through an attribute link, so osf_resolve_attr_path() can check their access to what it leads to
typedef struct {
    lio_creds_t *creds;
    lio_os_authz_local_t *ug;
    int mode;                    //** OS_MODE_READ_BLOCKING or OS_MODE_WRITE_BLOCKING
    osaz_attr_filter_t filter;   //** The filter for the value, replaced by a link target's if it has one
} osf_attr_access_t;

int osf_resolve_attr_path(lio_object_service_fn_t *os, char *attr_dir, char *real_path, char *path, char *key, int ftype, int *atype, int max_recurse, osf_attr_access_t *acc);

//*************************************************************
// osf_inode_ctx_get - Fetches a record fro mthe inode CTX
//*************************************************************

int osf_inode_ctx_get(lio_object_service_fn_t *os, const char *inode, int inode_len, ex_id_t *parent_inode, int *ftype, int *len, char **dentry)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    ex_id_t ino;

    if (inode_len <= 0) return(1);
    ino = OS_INODE_MISSING;
    if (sscanf(inode, XIDT, &ino) != 1) return(1);

    if (osf->ilut) {
        return(os_inode_get_with_lut(osf->inode_ctx, osf->ilut, ino, parent_inode, ftype, len, dentry));
    } else if (osf->inode_ctx) {
        return(os_inode_get(osf->inode_ctx, ino, parent_inode, ftype, len, dentry));
    }

    return(1);
}

//*************************************************************
// osf_inode_ctx_hardlink_match - Just returns if the path matches what's stored in the DB
//*************************************************************

int osf_inode_ctx_hardlink_match(lio_object_service_fn_t *os, lio_creds_t *creds, const char *path, int ftype, const char *inode, int inode_len)
{
    ex_id_t parent, parent2;
    char inode2[64];
    int inode2_len, match, ftype2, len;
    char *dir, *file, *dentry;

    match = 0;

    //** We need to get the parent inode and the RP's dentry to compare before deleting the entry
    dir = file = NULL;
    lio_os_path_split(path, &dir, &file);
    inode2_len = sizeof(inode2);
    osf_get_inode(os, creds, dir, OS_OBJECT_DIR_FLAG, inode2, &inode2_len);
    if (inode2_len <= 0) {  //** Error getting the parent
        goto failed;
    }

    //** Get the parent inode
    parent = OS_INODE_MISSING;
    if (sscanf(inode2, XIDT, &parent) != 1) { goto failed; }

    //** If we made it here then we have a valid parent so fetch the entry from the Inode CTX
    if (osf_inode_ctx_get(os, inode, inode_len, &parent2, &ftype2, &len, &dentry) != 0) {
        goto failed;
    }

    //** Finally do the dentry and parent inode comparison
    if ((parent == parent2) && (strcmp(file, dentry) == 0)) { //Got a match!
        match = 1;
    }
    if (dentry) tbx_free(dentry);

failed:
    if (dir) tbx_free(dir);
    if (file) tbx_free(file);

    return(match);
}

//*************************************************************
// osf_inode_ctx_remove - Calls the Inode DB remove routines
//   NOTE: This routine is not foolproof and WILL only REMOVE
//         the inode entry stored in the DB. So is the stored path
//         is removed and there are still hardlinks they will be orphaned
//         in the inode DB and must be added back via a changelog/merge
//*************************************************************

void osf_inode_ctx_remove(lio_object_service_fn_t *os, lio_creds_t *creds, const char *path, int ftype, const char *inode, int inode_len)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    ex_id_t ino;

    if (inode_len <= 0) return;
    ino = OS_INODE_MISSING;
    if (sscanf(inode, XIDT, &ino) != 1) return;
    if (ino == OS_INODE_MISSING) return;


    if (ftype & OS_OBJECT_HARDLINK_FLAG) {  //** If a hard link we need to check if this is the one stored in the Inode DB
        if (osf_inode_ctx_hardlink_match(os, creds, path, ftype, inode, inode_len) == 0) return;
    }

    if (osf->ilut) {
        os_inode_del_with_lut(osf->inode_ctx, osf->ilut, ino, ftype);
    } else if (osf->inode_ctx) {
        os_inode_del(osf->inode_ctx, ino, ftype);
    }

    return;
}

//*************************************************************
// osf_inode_ctx_move - Updates the parent and dentry in the Inode CTX.
//    NOTE: This assumes the actual object has been successfully moved.
//          So the inode is fetched from the dpath
//*************************************************************

void osf_inode_ctx_move(lio_object_service_fn_t *os, lio_creds_t *creds, const char *spath, const char *dpath, int ftype)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    ex_id_t parent, inode;
    char pistr[64], istr[64];
    int plen, ilen;
    char *dir, *file;

    //** We need to get the parent inode and dest dentry
    dir = file = NULL;
    lio_os_path_split(dpath, &dir, &file);
    plen = sizeof(pistr);
    osf_get_inode(os, creds, dir, OS_OBJECT_DIR_FLAG, pistr, &plen);
    if (plen <= 0) {  //** Error getting the parent
        goto failed;
    }

    //** Get the parent inode
    parent = OS_INODE_MISSING;
    if (sscanf(pistr, XIDT, &parent) != 1) { goto failed; }

    //** Also get the objects inode
    ilen = sizeof(istr);
    osf_get_inode(os, creds, dpath, ftype, istr, &ilen);
    if (ilen <= 0) {  //** Error getting the object
        goto failed;
    }

    //** Get the object inode
    inode = OS_INODE_MISSING;
    if (sscanf(istr, XIDT, &inode) != 1) { goto failed; }

    //** Now we have all the bits to do the update
    if (osf->ilut) {
        os_inode_put_with_lut(osf->inode_ctx, osf->ilut, inode, parent, ftype, strlen(file), file);
    } else if (osf->inode_ctx) {
        os_inode_put(osf->inode_ctx, inode, parent, ftype, strlen(file), file);
    }

failed:
    if (dir) tbx_free(dir);
    if (file) tbx_free(file);

    return;
}


//***********************************************************************
// va_inode_get_attr - Fetches the inode for the file
//***********************************************************************

int va_inode_get_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *fullkey, void **val, int *v_size, int *atype)
{
    osf_attr_access_t acc;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    FILE *afd;
    char inode[64];
    char fname[OS_PATH_MAX];
    char *iptr = inode;
    int n, ilen;

    //** Store it
    acc.creds = creds; acc.ug = NULL; acc.mode = OS_MODE_READ_BLOCKING; acc.filter = NULL;
    n = osf_resolve_attr_path(os, fd->attr_dir, fname, fd->object_name, "system.inode", fd->ftype, atype, 20, &acc);
    if (n != 0) {
        log_printf(15, "ERROR resolving path: fname=%s object_name=%s attr=%s\n", fname, fd->opath, "system.inode");
        notify_printf(osf->olog, 1, NULL, "ERROR: OSF_SET_ATTR Unable to resolve attr_path fname=%s attr=%s atype=%d\n", fd->opath, "system.inode", *atype);
        return(1);
    }

    *atype |= OS_OBJECT_VIRTUAL_FLAG;
    afd = tbx_io_fopen(fname, "r");
    if (afd == NULL) { log_printf(0, "ERROR opening attr file attr=%s fname=%s\n", "system.inode", fname); };
    if (afd != NULL) {
        ilen = sizeof(inode)-1;
        n = tbx_io_fread(inode, 1, ilen, afd);
        inode[n] = '\0';  //** NULL Terminate it
        tbx_io_fclose(afd);
    } else {
        iptr = OS_INODE_MISSING_TEXT;
        n = OS_INODE_MISSING_TEXT_LEN;
    }

    *atype |= OS_OBJECT_VIRTUAL_FLAG;
    return(osf_store_val(iptr, n, val, v_size));
}

//***********************************************************************
// va_inode_set_attr - Set the inode for the object.  The value is the inode,
//      optionally followed by the parent's inode.  A value that isn't an inode is
//      rejected.  OS_INODE_MISSING isn't one either, it marks an object without
//      a system.inode.  So for it, or an inode another object already has, a new
//      inode nothing else uses is made and stored instead.  This means it WILL
//      CHANGE the value stored if needed!
//***********************************************************************

int va_inode_set_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *fullkey, void *val, int v_size, int *atype)
{
    osf_attr_access_t acc;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    ex_id_t ino, parent, vparent, p2;
    char inode[64], pinode[64];
    int n, ftype, ilen, plen, len, at2, simple_change, got_parent, got_pino, err;
    char *dentry, *dir, *file, *iptr;
    char fname[OS_PATH_MAX];

    simple_change = 0;
    parent = OS_INODE_MISSING;
    if (fd->object_name == NULL) { *atype = OS_OBJECT_VIRTUAL_FLAG; return(1); }
    if (v_size <= 0) return(1);  //** We don't support wiping it
    if (v_size >= (int)sizeof(inode)) {  //** Too long to be an inode and its parent, and it wouldn't fit below
        notify_printf(osf->olog, 1, creds, "ERROR: OSF_SET_ATTR system.inode value too long fname=%s v_size=%d\n", fd->opath, v_size);
        return(1);
    }

    //** Parse the new value 1st so a bad one changes nothing.
    //** The value isn't NULL terminated, and the buffer can have whatever earlier calls left past it.  So terminate it,
    //** or sscanf() keeps going into those digits and stores the entry under the wrong inode or parent
    memcpy(inode, val, v_size);
    inode[v_size] = '\0';
    ino = OS_INODE_MISSING;
    got_parent = sscanf(inode, XIDT " " XIDT, &ino, &vparent);
    if (got_parent < 1) {
        notify_printf(osf->olog, 1, creds, "ERROR: OSF_SET_ATTR system.inode value isn't an inode fname=%s\n", fd->opath);
        return(1);
    }

    //** Fetch the current inode value if available and remove it from the InodeDB and LUT.  An object that doesn't
    //** have one yet gets OS_INODE_MISSING, which is never in the DB.
    at2 = 0;
    dentry = NULL;
    ilen = sizeof(inode);
    iptr = inode;
    if ((osf->inode_va.get(&(osf->inode_va), os, creds, ofd, "system.inode", (void **)&iptr, &ilen, &at2) == 0) && (ilen > 0)) { //** Got something
        //** Fetch the record so we don't have to look up the parent
        if (osf_inode_ctx_get(os, inode, ilen, &parent, &ftype, &len, &dentry) == 0) {
            simple_change = 1;
        }
        osf_inode_ctx_remove(os, creds, fd->object_name, 0, inode, ilen);
        if (dentry) { tbx_free(dentry); dentry = NULL; }
    }
    if (got_parent == 2) parent = vparent;  //** The supplied parent wins

    //** Get the object's name, and its parent if we don't have it yet.  Use the original path which has the ACTUAL
    //** parent dir if we have a symlink.
    dir = file = NULL;
    lio_os_path_split(fd->opath, &dir, &file);
    got_pino = (simple_change || (got_parent == 2)) ? 1 : 0;
    if (got_pino == 0) {
        plen = sizeof(pinode);
        osf_get_inode(os, creds, dir, OS_OBJECT_DIR_FLAG, pinode, &plen);
        if ((plen > 0) && (sscanf(pinode, XIDT, &parent) == 1)) got_pino = 1;
    }

    //** An inode another object already has is replaced, like the marker below.  Our own record was removed above,
    //** so one that's still there is another object's.  Unless it's at our name and parent: then the attribute was
    //** lost and is being put back.  Hardlinks share the inode but the DB has only one record, which was ours.
    if (ino != OS_INODE_MISSING) {
        ilen = snprintf(inode, sizeof(inode), XIDT, ino);
        if (osf_inode_ctx_get(os, inode, ilen, &p2, &ftype, &len, &dentry) == 0) {
            if (!(got_pino && (p2 == parent) && dentry && (strcmp(dentry, file) == 0))) {
                notify_printf(osf->olog, 1, creds, "ERROR: OSF_SET_ATTR system.inode=" XIDT " is already another object's so a new one is made fname=%s\n", ino, fd->opath);
                ino = OS_INODE_MISSING;
            }
        }
        if (dentry) { tbx_free(dentry); dentry = NULL; }
    }

    //** The marker isn't an inode so make one nothing else uses.  The check has its own parent variable so the one above is kept.
    if (ino == OS_INODE_MISSING) {
        do {
            if (dentry) { tbx_free(dentry); dentry = NULL; }
            generate_ex_id(&ino);
            ilen = snprintf(inode, sizeof(inode), XIDT, ino);
        } while ((ino == OS_INODE_MISSING) || (osf_inode_ctx_get(os, inode, ilen, &p2, &ftype, &len, &dentry) == 0));
        if (dentry) { tbx_free(dentry); dentry = NULL; }
    }

    //** Only the inode is stored in the attribute.  The parent just goes in the DB.
    ilen = snprintf(inode, sizeof(inode), XIDT, ino);

    //** Store it
    err = 0;
    acc.creds = creds; acc.ug = NULL; acc.mode = OS_MODE_WRITE_BLOCKING; acc.filter = NULL;
    n = osf_resolve_attr_path(os, fd->attr_dir, fname, fd->object_name, "system.inode", fd->ftype, atype, 20, &acc);
    if (n != 0) {
        log_printf(15, "ERROR resolving path: fname=%s object_name=%s attr=%s\n", fname, fd->opath, "system.inode");
        notify_printf(osf->olog, 1, NULL, "ERROR: OSF_SET_ATTR Unable to resolve attr_path fname=%s attr=%s atype=%d\n", fd->opath, "system.inode", *atype);
        err = 1;
        goto failed;
    }

    *atype |= OS_OBJECT_VIRTUAL_FLAG;
    if (osf_store_attr(os, fname, inode, ilen, 0) != 0) {
        err = -1;
        goto failed;
    }

    //** Now we have all the bits to do the update.  Without the parent the DB is left alone
    if (got_pino) {
        if (osf->ilut) {
            os_inode_put_with_lut(osf->inode_ctx, osf->ilut, ino, parent, fd->ftype, strlen(file), file);
        } else if (osf->inode_ctx) {
            os_inode_put(osf->inode_ctx, ino, parent, fd->ftype, strlen(file), file);
        }
    }

failed:
    if (dir) tbx_free(dir);
    if (file) tbx_free(file);

    return(err);
}

//***********************************************************************
// _inode_lookup_text - Converts the inode lookup information to a human readable string
//    The return value is the number of characters stored
//***********************************************************************

int _inode_lookup_text(char *buf, int bufsize, int n, char **dentry, ex_id_t *inode, int *ftype)
{
    int i, used;

    //** Store the attribute
    used = 0;
    tbx_append_printf(buf, &used, bufsize, "ENTRIES: %d\n", n);

    //** 1st store the path
    tbx_append_printf(buf, &used, bufsize, "PATH: ");
    os_inode_lookup2path(buf + used, n, inode, dentry);
    for (i=n-1; i>=0; i--) {
        if (dentry[i]) tbx_free(dentry[i]);
    }
    used = strlen(buf);
    tbx_append_printf(buf, &used, bufsize, "\n");

    //** Now the inode table
    tbx_append_printf(buf, &used, bufsize, "INODE: ");
    for (i=n-1; i>=0; i--) {
        if (i >= n-1) {
            tbx_append_printf(buf, &used, bufsize, XIDT, inode[i]);
        } else {
            tbx_append_printf(buf, &used, bufsize, "/" XIDT, inode[i]);
        }
    }
    tbx_append_printf(buf, &used, bufsize, "\n");

    //** and the ftypes
    tbx_append_printf(buf, &used, bufsize, "FTYPE(hex): ");
    for (i=n-1; i>=0; i--) {
       if (i >= n-1) {
           tbx_append_printf(buf, &used, bufsize, "%X", ftype[i]);
       } else {
           tbx_append_printf(buf, &used, bufsize, "/%X", ftype[i]);
       }
    }
    tbx_append_printf(buf, &used, bufsize, "\n");

    return(used);
}

//***********************************************************************
// _inode_lookup_binary - Converts the inode lookup information to a portable binary string
//    The return value is the number of characters stored, or -1 if it doesn't fit.
//    The dentries are freed either way.
//***********************************************************************

int _inode_lookup_binary(char *buf, int bufsize, int n, char **dentry, ex_id_t *inode, int *ftype)
{
    int i, used, len;

    //** Store the number of entries
    used = tbx_zigzag_encode(n, (unsigned char *)buf);

    //** Now store each entry in reverse order.  It makes it easier to decode
    for (i=n-1; i>=0; i--) {
        len = (dentry[i]) ? strlen(dentry[i]) + 1 : 1;
        if ((used + 3*10 + len) > bufsize) {  //** The 3 zigzags take at most 10 bytes each.  It doesn't fit so drop it all
            log_printf(0, "ERROR: The lookup is too big for the buffer! n=%d bufsize=%d\n", n, bufsize);
            for (; i>=0; i--) {
                if (dentry[i]) { tbx_free(dentry[i]); dentry[i] = NULL; }
            }
            return(-1);
        }
        used += tbx_zigzag_encode(inode[i], (unsigned char *)buf + used);
        used += tbx_zigzag_encode(ftype[i], (unsigned char *)buf + used);
        if (dentry[i] != NULL) {
            len = strlen(dentry[i]) + 1;   //** We go ahead and copy the NULL for simplicity
            used += tbx_zigzag_encode(len, (unsigned char *)buf + used);
            memcpy(buf + used, dentry[i], len);
            tbx_free(dentry[i]);  //** We are responsible for cleaning up
            dentry[i] = NULL;
        } else {
            len = 1; //** Just store a NULL byte
            used += tbx_zigzag_encode(len, (unsigned char *)buf + used);
            buf[used] = '\0';
        }
        used += len;
    }

    return(used);
}

//***********************************************************************
// va_inode_lookup_get_attr - Fetches the inode or does a lookup
//***********************************************************************

int va_inode_lookup_get_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *fullkey, void **val, int *v_size, int *atype)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    char istr[64];
    char *iptr = istr;
    int n, ilen, at2, used, is_binary, inode_offset;
    char buf[30*OS_PATH_MAX + 10];
    char *dentry[OS_PATH_MAX];
    ex_id_t inode[OS_PATH_MAX];
    int ftype[OS_PATH_MAX];
    ex_id_t ino;

    if (strcmp(fullkey, va->attribute) == 0) { //** Got a simple inode fetch
        return(osf->inode_va.get(&(osf->inode_va), os, creds, ofd, "system.inode", val, v_size, atype));
    }


    //** See if it's a lookup
    ilen = strlen(fullkey);
    if (strncmp(fullkey, "os.inode.lookup", 15) != 0) {  //** Unknown extension so throw an error
        *atype = OS_OBJECT_VIRTUAL_FLAG;
        *v_size = 0;
        return(0);
    }

    //** See if we are doing a binary or text return object
    if (strncmp(fullkey + 15, ".binary", 7) == 0) {  //** Binary encoding
        inode_offset = 15 + 7;
        is_binary = 1;
    } else {
        inode_offset = 15;
        is_binary = 0;
    }

    //** If we made it here then we are either doing a lookup of the object or another inode
    if (ilen == inode_offset) {  //** Lookup up ourself
        ilen = sizeof(istr);
        n = osf->inode_va.get(&(osf->inode_va), os, creds, ofd, "system.inode", (void **)&iptr, &ilen, &at2);
        if (n != 0) {  //** Missing the inode
            *atype = OS_OBJECT_VIRTUAL_FLAG;
            *v_size = 0;
            return(0);
        }
    } else {
        inode[0] = '\0';
        strncpy(istr, fullkey + inode_offset + 1, sizeof(istr)-1);
        istr[sizeof(istr)-1] = '\0';
        ilen = ilen - 15 - 1;
        if (ilen <= 0) {  //** Missing the inode
            *atype = OS_OBJECT_VIRTUAL_FLAG;
            *v_size = 0;
            return(0);
        }
    }

    //** If we made it here then we have an inode string so convert it to an ex_id_t
    ino = OS_INODE_MISSING;
    if (sscanf(istr, XIDT, &ino) != 1) {
        *atype = OS_OBJECT_VIRTUAL_FLAG;
        *v_size = 0;
        return(0);
    }

    //** Now look it up.  n is the number of entries found and is 0 if it isn't there
    n = 0;
    if (osf->ilut) {
        os_inode_lookup_path_with_lut(osf->inode_ctx, osf->ilut, ino, inode, ftype, dentry, &n);
    } else if (osf->inode_ctx) {
        os_inode_lookup_path(osf->inode_ctx, ino, inode, ftype, dentry, &n);
    }

    if (n == 0) {  //** No entry
        *atype |= OS_OBJECT_VIRTUAL_FLAG;
        *v_size = 0;
        return(0);
    }

    //** Store the attribute
    if (is_binary == 1) {
        used = _inode_lookup_binary(buf, sizeof(buf), n, dentry, inode, ftype);
        if (used < 0) {  //** Too big, so treat it like no entry
            *atype |= OS_OBJECT_VIRTUAL_FLAG;
            *v_size = 0;
            return(0);
        }
    } else {
        used = _inode_lookup_text(buf, sizeof(buf), n, dentry, inode, ftype);
    }

    //** And officially store it
    *atype |= OS_OBJECT_VIRTUAL_FLAG;
    return(osf_store_val(buf, used, val, v_size));
}

//*************************************************************
// perform_inode_merge_thread - Performs an inode DB merge using the configured changelog
//*************************************************************

void *perform_inode_merge_thread(apr_thread_t *th, void *data)
{
    lio_object_service_fn_t *os = data;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    FILE *fdin, *fdout;
    char entry[OS_PATH_MAX + 1024], date[128];
    int n, count;
    time_t now;
    struct tm tm_now;

    //** Open the output  merge log
    fdout = fopen(osf->mergelog_name, "w");
    if (fdout == NULL) {
        notify_printf(osf->olog, 1, NULL, "ERROR: Unable to open mergelog output! fname=%s errno=%d\n", osf->mergelog_name, errno);
        goto done;
    }

    //** Open the changelog
    fdin = fopen(osf->changelog_name, "r");
    if (fdin == NULL) {
        fprintf(fdout, "ERROR: Unable to open input changelog! fname=%s errno=%d\n", osf->changelog_name, errno);
        fclose(fdout);
        goto done;
    }

    //** Add starting timestamp
    now = time(NULL);
    localtime_r(&now, &tm_now);
    asctime_r(&tm_now, date);  date[strlen(date)-1] = '\0';
    fprintf(fdout, "[%s] START\n", date);

    //** Loop over the entries
    n = 0;
    count = 0;
    while (fgets(entry, sizeof(entry), fdin)) {
        count++;
        now = time(NULL);
        localtime_r(&now, &tm_now);
        asctime_r(&tm_now, date);  date[strlen(date)-1] = '\0';
        fprintf(fdout, "[%s] CHECKING: %s", date, entry);  //** The entry has a \n already
        os_inode_process_entry(osf->inode_ctx, osf->ilut, entry, fdout);
        if ((n % 100) == 0) { //** Check for an about
            apr_thread_mutex_lock(osf->merge_lock);
            n = osf->running_merge;
            apr_thread_mutex_unlock(osf->merge_lock);
            if (n == -1) {
                now = time(NULL);
                localtime_r(&now, &tm_now);
                asctime_r(&tm_now, date);  date[strlen(date)-1] = '\0';
                fprintf(fdout, "[%s] ABORT requested\n", date);
                break;
            }
            n = 0;
        }
    }

    //** Add ending timestamp
    now = time(NULL);
    localtime_r(&now, &tm_now);
    asctime_r(&tm_now, date);  date[strlen(date)-1] = '\0';
    fprintf(fdout, "[%s] FINISHED. Processed %d records\n", date, count);

    fclose(fdin);
    fclose(fdout);

    //** Flag we are done
done:
    apr_thread_mutex_lock(osf->merge_lock);
    osf->running_merge = -2;
    apr_thread_mutex_unlock(osf->merge_lock);

    return(NULL);
}

//*************************************************************
// osf_inode_merge_stop - Stops any inode merge and waits for it to finish.  No other
//    is started after this.  It's a shutdown hook since the merge uses lio_gc, so it has to
//    stop before lio_shutdown() starts tearing that down.  osfile_destroy() runs it too.
//*************************************************************

void osf_inode_merge_stop(void *arg)
{
    lio_object_service_fn_t *os = arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    apr_status_t value;
    int merge;

    apr_thread_mutex_lock(osf->merge_lock);
    osf->merge_shutdown = 1;  //** The state dump leaves the merge alone from now on
    merge = osf->running_merge;
    if (merge == 1) osf->running_merge = -1;  //** Tell it to abort.  It checks after each entry
    apr_thread_mutex_unlock(osf->merge_lock);

    if (merge != 0) {  //** Running, aborting, or finished but not joined
        apr_thread_join(&value, osf->inode_merge_thread);
        apr_thread_mutex_lock(osf->merge_lock);
        osf->running_merge = 0;
        apr_thread_mutex_unlock(osf->merge_lock);
    }
}

//*************************************************************
// osaz_attr_filter_apply - Applies any OSAZ filter required on the attr
//*************************************************************

void osaz_attr_filter_apply(lio_os_authz_t *osa, char *key, int mode, void **value, int *len, osaz_attr_filter_t filter)
{
    void *v_out;
    int len_out;

    if (filter == NULL) return;

    filter(osa, key, mode, *value, *len, &v_out, &len_out);
    tbx_free(*value);
    *value = v_out;
    *len = len_out;
    return;
}

//*************************************************************
// _copy_file - Copies the file, ie attribute.
//*************************************************************

int count = 0;

int _copy_file(lio_object_service_fn_t *os, const char *spath, const char *dpath)
{
    int infd, outfd, err, n;

    infd = tbx_io_open(spath, O_RDONLY, FILE_PERMS);
    if (infd < 0) {
        err = errno;
        log_printf(0, "ERROR: open spath=%s errno=%d\n", spath, err);
        return(err);
    }

    outfd = tbx_io_open(dpath, O_WRONLY|O_CREAT, FILE_PERMS);
    if (outfd < 0) {
        err = errno;
        log_printf(0, "ERROR: open dpath=%s errno=%d\n", dpath, err);
        close(infd);
        return(err);
    }

    n = 1;
    while (n > 0) {
        n = sendfile(outfd, infd, NULL, 1024*1024);
        if ((n == -1) && (errno == EAGAIN)) n = 1;  //**Got an EAGAIN so retry
    }
    err = errno;

    tbx_io_close(infd);
    tbx_io_close(outfd);
    if (n < 0) {
        log_printf(0, "ERROR: sendfile dpath=%s errno=%d\n", dpath, err);
        return(err);
    }

    return(0);
}

//*************************************************************
// _copy_symlink - Copies the symlink
//*************************************************************

int _copy_symlink(lio_object_service_fn_t *os, const char *spath, const char *dpath)
{
    char slink[OS_PATH_MAX];
    int n, err;

    n = tbx_io_readlink(spath, slink, OS_PATH_MAX-1);
    if (n == -1) {
        err = errno;
        log_printf(0, "ERROR: readlink. src=%s errno=%d\n", spath, errno);
        return(err);
    }
    slink[n] = '\0';

    err = tbx_io_symlink(slink, dpath);
    if (err) {
       err = errno;
       log_printf(0, "ERROR: symlink. slink=%s dpath=%s errno=%d\n", slink, dpath, errno);
       return(err);
    }

    return(0);
}

//*************************************************************
// rename_dir - Rename a directory which crosses file systems
//    NOTE: This routine DOES NOT recurse into subdirectories.
//          It's designed to move a file attr directory between shards.
//          Namespace directory renames never cross shards since
//          only the namespace entry is renamed and the attr shard is not touched.
//*************************************************************

int rename_dir(lio_object_service_fn_t *os, const char *sobj, const char *dobj)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int err, err_cnt;
    DIR *dirfd;
    int ftype;
    char fname[OS_PATH_MAX];
    char dname[OS_PATH_MAX];
    struct dirent *entry;

    //** 1st make the dest directory
    err = tbx_io_mkdir(dobj, DIR_PERMS);
    if (err != 0) {
        err = errno;
        log_printf(0, "ERROR creating rename dest directory! src=%s dest=%s errno=%d\n", sobj, dobj, err);
        notify_printf(osf->olog, 1, NULL, "ERROR: RENAME_DIR(%s, %s) error creating rename dest dir errno=%d\n", sobj, dobj, err);
        return(err);
    }

    //** Now copy all the files
    dirfd = tbx_io_opendir(sobj);
    if (dirfd == NULL) {
        err = errno;
        log_printf(0, "ERROR: Failed opendir on src. src=%s dest=%s errno=%d\n", sobj, dobj, errno);
        notify_printf(osf->olog, 1, NULL, "ERROR: RENAME_DIR(%s, %s) Failed opendir on source errno=%d\n", sobj, dobj, err);
        tbx_io_remove(dobj);
    }

    //** No iterate over all the objects
    errno = 0;  //** Got to clear it for detecting an error
    while ((entry = tbx_io_readdir(dirfd)) != NULL) {
        if ((strcmp(".", entry->d_name) == 0) || (strcmp("..", entry->d_name) == 0)) continue;
        snprintf(fname, OS_PATH_MAX, "%s/%s", sobj, entry->d_name);
        snprintf(dname, OS_PATH_MAX, "%s/%s", dobj, entry->d_name);
        ftype = lio_os_local_filetype(fname);
        if (ftype & OS_OBJECT_SYMLINK_FLAG) {  //** Symlink
            err = _copy_symlink(os, fname, dname);
            if (err) {
                log_printf(0, "ERROR: _copy_symlink. src=%s dest=%s errno=%d\n", fname, dname, err);
                notify_printf(osf->olog, 1, NULL, "ERROR: RENAME_DIR(%s, %s) _copy_symlink errno=%d\n", sobj, dobj, err);
                goto cleanup;
            }
        } else if (ftype & OS_OBJECT_FILE_FLAG) { //** Normal file
            err = _copy_file(os, fname, dname);
            if (err) {
                log_printf(0, "ERROR: _copy_file. src=%s dest=%s errno=%d\n", fname, dname, err);
                notify_printf(osf->olog, 1, NULL, "ERROR: RENAME_DIR(%s, %s) _copy_file errno=%d\n", sobj, dobj, err);
                goto cleanup;
            }
        }
        errno = 0;  //** Got to clear it for detecting an error
    }

    //** See if we got a readdir error to handle
    if (errno != 0) {
        err = errno;
        log_printf(0, "ERROR: readdir src=%s dest=%s errno=%d\n", fname, dname, err);
        notify_printf(osf->olog, 1, NULL, "ERROR: RENAME_DIR(%s, %s) readdir errno=%d\n", sobj, dobj, err);
        goto cleanup;
    }

    //** Everything was good so remove the source
    tbx_io_closedir(dirfd);
    err_cnt = osf_purge_dir(os, sobj, 0);
    err_cnt += safe_remove(os, sobj);
    if (err_cnt) {  //** These are soft errors
        notify_printf(osf->olog, 1, NULL, "ERROR: RENAME_DIR(%s, %s) error removing source.\n", sobj, dobj);
    }
    return(err);

cleanup:    //** This is where we jump to to cleanup a failed rename
    tbx_io_closedir(dirfd);
    err_cnt = osf_purge_dir(os, dobj, 0);
    err_cnt += safe_remove(os, dobj);
    if (err_cnt) {
        notify_printf(osf->olog, 1, NULL, "ERROR: RENAME_DIR(%s, %s) error with cleanup of failed rename op\n", sobj, dobj);
    }
    return(err);
}

//*************************************************************
// rename_object - Renames the object. It will do file copying if needed
//*************************************************************

int rename_object(lio_object_service_fn_t *os, const char *sobj, const char *dobj)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int err, ftype;

    //** See if we get lucky and we're on the same shard
    err = tbx_io_rename(sobj, dobj);
    if (err == 0) return(0);

    //** Ok we got an error now check if we can handle it or we pass it back on
    err = errno;
    if (err != EXDEV) {
        log_printf(0, "ERROR: RENAME_OBJECT(%s, %s) unhandled errno=%d\n", sobj, dobj, err);
        notify_printf(osf->olog, 1, NULL, "ERROR: RENAME_OBJECT(%s, %s) unhandled errno=%d\n", sobj, dobj, err);
        return(err);  //** We can only handle between shard rename errors
    }

    //** We have to manually copy all the objects
    ftype = lio_os_local_filetype(sobj);
    if (ftype & OS_OBJECT_DIR_FLAG) { //** It's a directory
        err = rename_dir(os, sobj, dobj);
        if (err != 0) {
            log_printf(0, "ERROR: RENAME_OBJECT(%s, %s) error removing the source dir for a rename across devices\n", sobj, dobj);
            notify_printf(osf->olog, 1, NULL, "ERROR: RENAME_OBJECT(%s, %s) error removing the source dir for a rename across devices\n", sobj, dobj);
        }
    }

    return(err);
}



//*************************************************************
//  _osf_realpath - Takes the user path and converts it to the
//      "realpath" in LStore
//      include_basename = 1 means to realpath the provided path
//      include_basename = 0 means drop the basename and realpath the parent
//                           and add the basename back.  A basename of . or ..
//                           isn't a name in the parent, so then all of it is
//                           resolved.
//      if NO path can be resolved NULL is returned and rpath is an empty string.
//      The same goes for a path that resolves outside the namespace, like
//      a .. above the root or a symlink that leads out of it.  The root is
//      always "/".
//*************************************************************

char *_osf_realpath(lio_object_service_fn_t *os, const char *path, char *rpath, int include_basename)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    char fname[OS_PATH_MAX], real_path[OS_PATH_MAX];
    char *rp, *dir, *file;
    int n;

retry:
    dir = NULL; file = NULL;

    //** Check the Path ACL
    //** Split out the parent directory
    if (include_basename == 1) {
        dir = (char *)path;
    } else {
        lio_os_path_split(path, &dir, &file);
        if (file && ((strcmp(file, ".") == 0) || (strcmp(file, "..") == 0))) {  //** Not a name, so resolve all of it
            tbx_free(dir);
            tbx_free(file);
            file = NULL;
            if (include_basename == -1) {  //** All of it already failed
                rpath[0] = '\0';
                return(NULL);
            }
            include_basename = 1;
            dir = (char *)path;
        }
    }

    snprintf(fname, OS_PATH_MAX, "%s%s", osf->file_path, dir);
    if (dir != path) tbx_free(dir);
    rp = realpath(fname, real_path);
    if (!rp) {  //** This could be a bad symlink. If so retry but drop the basename
        if (file) tbx_free(file);
        if (include_basename == -1) {
            rpath[0] = '\0';
            return(NULL);
        }
        include_basename = -1;
        goto retry;
    }

    if (file) {
        if (strcmp("/", file) != 0) {  //** Need to now add the file name after resolving the parent
            n = strlen(rp);
            snprintf(rp + n, OS_PATH_MAX-n, "/%s", file);
        }
        tbx_free(file);
    }

    //** It has to be file_path itself or something under it.  Anything else isn't in the namespace, and its name
    //** past file_path_len isn't a path in it.
    if ((strncmp(rp, osf->file_path, osf->file_path_len) != 0) || ((rp[osf->file_path_len] != '/') && (rp[osf->file_path_len] != '\0'))) {
        log_printf(1, "Outside the namespace: path=%s rp=%s\n", path, rp);
        rpath[0] = '\0';
        return(NULL);
    }

    strncpy(rpath, rp+osf->file_path_len, OS_PATH_MAX);
    log_printf(15, "fname=%s  realpath=%s rp=%s strlen(realpath)=" ST "\n", path, rpath, rp, strlen(rpath));

    if (rpath[0] == '\0') {  //** It's file_path itself, the root
        rpath[0] = '/'; rpath[1] = 0;
    }

    return(rpath);
}

//*************************************************************
//  osf_store_val - Stores the return attribute value
//*************************************************************

int osf_store_val(void *src, int src_size, void **dest, int *v_size)
{
    char *buf;

    if (*v_size > 0) {
        if (*v_size < src_size) {
            *v_size = -src_size;
            return(1);
        } else if (*v_size > src_size) {
            buf = *dest;
            if (src_size > 0) {
                buf[src_size] = 0;  //** If have the space NULL terminate
            } else { //** No attr
                buf[0] = 0;
                *v_size = src_size;
                return(0);
            }
        }
    } else if (src_size <= 0) {
        *dest = NULL;
        *v_size = src_size;
        return(0);
    } else {
        tbx_type_malloc(*dest, char, src_size+1);
        buf = *dest;
        buf[src_size] = 0;  //** IF have the space NULL terminate
    }

    *v_size = src_size;
    memcpy(*dest, src, src_size);
    return(0);
}

//*************************************************************
//  osf_make_attr_symlink - Makes an attribute symlink
//*************************************************************

void osf_make_attr_symlink(lio_object_service_fn_t *os, char *link_path, char *dest_path, char *dest_key)
{
    snprintf(link_path, OS_PATH_MAX, "%s/%s", dest_path, dest_key);
}

//*************************************************************
// osf_attr_key_ok - An attribute is a file in the object's attribute
//     directory, so its name can't be empty, . or .., or have a / in it.
//     Returns 1 if it's OK and 0 otherwise.
//*************************************************************

int osf_attr_key_ok(const char *key)
{
    return(((key[0] != '\0') && (strcmp(key, ".") != 0) && (strcmp(key, "..") != 0) && (strchr(key, '/') == NULL)) ? 1 : 0);
}

//*************************************************************
//  osf_resolve_attr_path - Stores the file holding the attribute in
//     real_path, following attribute symlinks.  Returns 0 on success and
//     1 if it can't be resolved.  That includes an attribute name that isn't
//     one (see osf_attr_key_ok) and a link to an object outside the
//     namespace.
//     If acc isn't NULL, each link is only followed if acc->creds has
//     acc->mode access to the attribute it leads to, on the object it's on,
//     and a filter from that check replaces acc->filter.  Path ACLs only
//     have the one filter, for a read-only system.exnode.
//*************************************************************

int osf_resolve_attr_path(lio_object_service_fn_t *os, char *attr_dir, char *real_path, char *path, char *key, int ftype, int *atype, int max_recurse, osf_attr_access_t *acc)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    char *attr, *dkey, *dfile;
    char *pdir, *pfile;
    int n, dtype, err;
    char fullname[OS_PATH_MAX];

    if (!osf_attr_key_ok(key)) {
        log_printf(1, "Bad attribute name: path=%s key=%s\n", path, key);
        *atype = 0;
        real_path[0] = '\0';
        return(1);
    }

    //** Get the key path
    attr = (attr_dir) ? attr_dir : object_attr_dir(os, osf->file_path, path, ftype);
    snprintf(real_path, OS_PATH_MAX, "%s/%s", attr, key);
    *atype = lio_os_local_filetype(real_path);
    log_printf(15, "fullname=%s atype=%d\n", real_path, *atype);
    if ((*atype & OS_OBJECT_SYMLINK_FLAG) == 0) {  //** If a normal file then just return
        if (attr != attr_dir) tbx_free(attr);
        return(0);
    }

    if (attr != attr_dir) tbx_free(attr);   //** Go ahead and free the old attr path if needed since we have to symlink to resolve

    //** It's a symlink so read it first
    n = readlink(real_path, fullname, OS_PATH_MAX-1);
    if (n < 0) {
        log_printf(0, "Bad link:  path=%s key=%s ftype=%d fullname=%s\n", path, key, ftype, fullname);
        return(1);
    }

    fullname[n] = 0;

    log_printf(15, "fullname=%s real_path=%s\n", fullname, real_path);

    //** Now split it out into object and key
    lio_os_path_split(fullname, &dfile, &dkey);

    log_printf(15, "fullname=%s dfile=%s dkey=%s\n", fullname, dfile, dkey);
    if (!osf_attr_key_ok(dkey)) {
        log_printf(1, "Bad attribute name in link: path=%s key=%s link=%s\n", path, key, fullname);
        tbx_free(dfile);
        tbx_free(dkey);
        return(1);
    }

    //** Find out what ftype the target is
    if (dfile[0] == '/') {
        snprintf(fullname, OS_PATH_MAX, "%s%s", osf->file_path, dfile);
    } else {
        if ((ftype & OS_OBJECT_DIR_FLAG) && ((ftype & OS_OBJECT_SYMLINK_FLAG) == 0)) {
            log_printf(15, "Directory so no peeling needed\n");
            snprintf(fullname, OS_PATH_MAX, "%s%s/%s", osf->file_path, path, dfile);
        } else {
            lio_os_path_split(path, &pdir, &pfile);
            snprintf(fullname, OS_PATH_MAX, "%s%s/%s", osf->file_path, pdir, dfile);
            tbx_free(pdir);
            tbx_free(pfile);
        }
    }
    log_printf(15, "fullattrpath=%s ftype=%d\n", fullname, ftype);

    //** The object it's on has to be in the namespace.  A .. or a symlink can lead out of it.  real_path isn't needed
    //** again until it's set below, so it holds the realpath.
    if (_osf_realpath(os, fullname + osf->file_path_len, real_path, 1) == NULL) {
        log_printf(1, "Attribute link outside the namespace: path=%s key=%s object=%s\n", path, key, fullname);
        tbx_free(dfile);
        tbx_free(dkey);
        return(1);
    }

    //** Reading or writing through the link takes the same access to what it leads to as reading or writing that
    //** directly.  real_path is the object's realpath here.
    if (acc && acc->creds) {
        osaz_attr_filter_t tfilter = NULL;
        if (osaz_attr_access(osf->osaz, acc->creds, acc->ug, real_path, dkey, acc->mode, &tfilter) == 0) {
            log_printf(5, "No access through the link: path=%s key=%s object=%s key=%s mode=%d\n", path, key, real_path, dkey, acc->mode);
            tbx_free(dfile);
            tbx_free(dkey);
            return(1);
        }
        if (tfilter) acc->filter = tfilter;
    }

    dtype = lio_os_local_filetype(fullname);
    if (dtype == 0) {
        log_printf(0, "Missing object:  path=%s key=%s ftype=%d fullname=%s\n", path, key, ftype, fullname);
        tbx_free(dfile);
        tbx_free(dkey);
        return(1);
    }

    attr = object_attr_dir(os, "", fullname, dtype);
    snprintf(real_path, OS_PATH_MAX, "%s/%s", attr, dkey);

    log_printf(15, "path=%s key=%s ftype=%d real_path=%s\n", path, key, ftype, real_path);

    err = 0;
    dtype = lio_os_local_filetype(real_path);
    if (dtype & OS_OBJECT_SYMLINK_FLAG) {  //** Need to recurseively resolve the link
        if (max_recurse > 0) {
            err = osf_resolve_attr_path(os, NULL, real_path, &(fullname[osf->file_path_len]), dkey, dtype, &n, max_recurse-1, acc);
        } else {
            log_printf(0, "Oops! Hit max recurse depth! last path=%s\n", real_path);
        }
    }

    tbx_free(attr);   //** This is always locally generated if we made it here
    tbx_free(dfile);
    tbx_free(dkey);

    return(err);
}

//*************************************************************
// fobj_add_active - Adds the object to the active list
//*************************************************************

void fobj_add_active(fobj_lock_t *fol, osfile_fd_t *fd)
{
    tbx_stack_move_to_bottom(fol->active_stack);
    tbx_stack_insert_below(fol->active_stack, fd);
}

//*************************************************************
// fobj_remove_active - Removes the object to the active list
//*************************************************************

int fobj_remove_active(fobj_lock_t *fol, osfile_fd_t *myfd)
{
    osfile_fd_t *fd;
    int err = 1;

    tbx_stack_move_to_top(fol->active_stack);
    while ((fd = (osfile_fd_t *)tbx_stack_get_current_data(fol->active_stack)) != NULL) {
        if (fd == myfd) {  //** Found a match
            tbx_stack_delete_current(fol->active_stack, 0, 0);
            err = 0;
            break;
        }

        tbx_stack_move_down(fol->active_stack);
    }

    return(err);
}

//*************************************************************
// fobj_lock_task_new - Creates a new shelf of for object locking
//*************************************************************

void *fobj_lock_task_new(void *arg, int size)
{
    apr_pool_t *mpool = (apr_pool_t *)arg;
    fobj_lock_task_t *shelf;
    int i;

    tbx_type_malloc_clear(shelf, fobj_lock_task_t, size);
    TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FOBJ_TASK_PC].submitted);

    for (i=0; i<size; i++) {
        apr_thread_cond_create(&(shelf[i].cond), mpool);
    }

    return((void *)shelf);
}

//*************************************************************
// fobj_lock_task_free - Destroys a shelf of object locking variables
//*************************************************************

void fobj_lock_task_free(void *arg, int size, void *data)
{
    fobj_lock_task_t *shelf = (fobj_lock_task_t *)data;
    int i;

    for (i=0; i<size; i++) {
        apr_thread_cond_destroy(shelf[i].cond);
    }

    tbx_free(shelf);
    TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FOBJ_TASK_PC].finished);
    return;
}

//*************************************************************
// fobj_lock_new - Creates a new shelf of for object locking
//*************************************************************

void *fobj_lock_new(void *arg, int size)
{
    fobj_lock_t *shelf;
    int i;

    tbx_type_malloc_clear(shelf, fobj_lock_t, size);
    TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FOBJ_PC].submitted);
    for (i=0; i<size; i++) {
        shelf[i].active_stack = tbx_stack_new();
        shelf[i].pending_stack = tbx_stack_new();
        shelf[i].read_count = 0;
        shelf[i].write_count = 0;
    }

    return((void *)shelf);
}

//*************************************************************
// fobj_lock_free - Destroys a shelf of object locking variables
//*************************************************************

void fobj_lock_free(void *arg, int size, void *data)
{
    fobj_lock_t *shelf = (fobj_lock_t *)data;
    int i;

    for (i=0; i<size; i++) {
        tbx_stack_free(shelf[i].active_stack, 0);
        tbx_stack_free(shelf[i].pending_stack, 0);
    }

    tbx_free(shelf);
    TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FOBJ_PC].finished);
    return;
}

//*************************************************************
// fobj_lock_create - Creates a file object locking structure
//*************************************************************

fobject_lock_t *fobj_lock_create()
{
    fobject_lock_t *fol;

    tbx_type_malloc_clear(fol, fobject_lock_t, 1);
    tbx_apr_pool_create(&(fol->mpool), NULL);
    apr_thread_mutex_create(&(fol->fobj_lock), APR_THREAD_MUTEX_DEFAULT, fol->mpool);
    fol->fobj_table = tbx_list_create(0, &tbx_list_string_compare, tbx_list_string_dup, tbx_list_simple_free, tbx_list_no_data_free);
    fol->fobj_pc = tbx_pc_new("fobj_pc", 50, sizeof(fobj_lock_t), fol->mpool, fobj_lock_new, fobj_lock_free);
    fol->task_pc = tbx_pc_new("fobj_task_pc", 50, sizeof(fobj_lock_task_t), fol->mpool, fobj_lock_task_new, fobj_lock_task_free);

    return(fol);
}

//*************************************************************
// fobj_lock_create - Creates a file object locking structure
//*************************************************************

void fobj_lock_destroy(fobject_lock_t *fol)
{
    apr_thread_mutex_destroy(fol->fobj_lock);
    tbx_list_destroy(fol->fobj_table);
    tbx_pc_destroy(fol->fobj_pc);
    tbx_pc_destroy(fol->task_pc);
    tbx_apr_pool_destroy(fol->mpool);
    tbx_free(fol);
}

//***********************************************************************
// fobj_wake_next - Wakes up the next person in line if the object is available for them
//    NOTE: The fobj_lock should be held
//***********************************************************************

void fobj_wake_next(fobj_lock_t *fol)
{
    fobj_lock_task_t *handle;

    tbx_stack_move_to_top(fol->pending_stack);
    handle = (fobj_lock_task_t *)tbx_stack_get_current_data(fol->pending_stack);
    if (handle == NULL) return;  //** No one's waiting

    if (((handle->rw_mode & OS_MODE_READ_BLOCKING) && (fol->write_count == 0)) ||
            ((handle->rw_mode & OS_MODE_WRITE_BLOCKING) && (fol->write_count == 0) && (fol->read_count == 0))) {
        log_printf(15, "WAKEUP ALARM read_count=%d write_count=%d handle->mode=%d handle->fd->id=%s handle->fd->uuid=" LU "\n", fol->read_count, fol->write_count, handle->rw_mode, handle->fd->id, handle->fd->uuid);
        handle->abort = 0;
        apr_thread_cond_broadcast(handle->cond);   //** They will wake up when fobj_lock is released in the calling routine
    }
}

//***********************************************************************
// fobj_wait - Waits for my turn to access the object
//    NOTE: On entry I should be holding osf->fobj_lock
//          The lock is cycled in the routine
//***********************************************************************

int fobj_wait(fobject_lock_t *flock, fobj_lock_t *fol, osfile_fd_t *fd, int rw_mode, int max_wait)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)fd->os->priv;
    tbx_pch_t task_pch;
    fobj_lock_task_t *handle, *h;
    int aborted, dummy;
    apr_time_t timeout = apr_time_make(max_wait, 0);
    apr_time_t dt, start_time;

    //** Get my slot
    task_pch = tbx_pch_reserve(flock->task_pc);
    handle = (fobj_lock_task_t *)tbx_pch_data(&task_pch);
    handle->fd = fd;
    handle->abort = 1;
    handle->rw_mode = rw_mode;

    log_printf(15, "SLEEPING id=%s fname=%s mymode=%d read_count=%d write_count=%d handle->fd->uuid=" LU " max_wait=%d\n", fd->id, fd->opath, rw_mode, fol->read_count, fol->write_count, handle->fd->uuid, max_wait);

    tbx_stack_move_to_bottom(fol->pending_stack);
    tbx_stack_insert_below(fol->pending_stack, handle);

    //** Sleep until it's my turn.  Remember fobj_lock is already set upon entry
    start_time = apr_time_now();
    apr_thread_cond_timedwait(handle->cond, flock->fobj_lock, timeout);
    aborted = handle->abort;

    dt = apr_time_now() - start_time;

    dummy = apr_time_sec(dt);
    log_printf(15, "CHECKING id=%s fname=%s mymode=%d read_count=%d write_count=%d handle=%p abort=%d uuid=" LU " dt=%d\n", fd->id, fd->opath, rw_mode, fol->read_count, fol->write_count, handle, aborted, fd->uuid, dummy);

    //** Find myself and get out of line.  I'm on top if it's my turn but I could be anywhere if I timed out.
    //** If I'm not there then I was aborted and they've already removed me.
    aborted = 1;
    tbx_stack_move_to_top(fol->pending_stack);
    while ((h = (fobj_lock_task_t *)tbx_stack_get_current_data(fol->pending_stack)) != NULL) {
        if (h == handle) {
            aborted = handle->abort;
            tbx_stack_delete_current(fol->pending_stack, 0, 0);
            if (aborted) fobj_wake_next(fol);  //** I timed out and could have been holding up the person behind me
            break;
        }
        tbx_stack_move_down(fol->pending_stack);
    }

    dummy = apr_time_sec(dt);
    log_printf(15, "AWAKE id=%s fname=%s mymode=%d read_count=%d write_count=%d handle=%p abort=%d uuid=" LU " dt=%d\n", fd->id, fd->opath, rw_mode, fol->read_count, fol->write_count, handle, aborted, fd->uuid, dummy);

    //** I'm off the stack so just free my handle and update the counter
    tbx_pch_release(flock->task_pc, &task_pch);

    if (aborted == 1) { //** Open was aborted. I've already removed myself from the que so just return
        tbx_notify_printf(osf->olog, 1, fd->id, "fobj_wait: ERROR aborted! fname=%s\n", fd->opath);
        return(1);
    }

    //** Check if the next person should be woke up as well
    if (tbx_stack_count(fol->pending_stack) != 0) {
        tbx_stack_move_to_top(fol->pending_stack);
        handle = (fobj_lock_task_t *)tbx_stack_get_current_data(fol->pending_stack);

        if ((rw_mode == OS_MODE_READ_BLOCKING) && (handle->rw_mode == OS_MODE_READ_BLOCKING)) {
            log_printf(15, "WAKEUP ALARM id=%s uuid=" LU "fname=%s mymode=%d read_count=%d write_count=%d handle->fd->uuid=" LU " handle->mode=%d\n", fd->id, fd->uuid, fd->opath, rw_mode, fol->read_count, fol->write_count, handle->fd->uuid, handle->rw_mode);

            handle->abort = 0;
            apr_thread_cond_signal(handle->cond);   //** They will wake up when fobj_lock is released in the calling routine
        }
    }

    return(0);
}

//***********************************************************************
// full_object_lock -  Locks the object across all systems
//***********************************************************************

int full_object_lock(int fol_slot, fobject_lock_t *flock, osfile_fd_t *fd, int rw_lock, int max_wait, int do_lock_rp)
{
    tbx_pch_t obj_pch;
    fobj_lock_t *fol;
    fobj_lock_task_t *handle;
    int err, rw_mode, do_wait, slot;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)fd->os->priv;

    rw_mode = rw_lock; do_wait = 1;
    if (rw_lock & OS_MODE_NONBLOCKING) {
        rw_mode = rw_lock - OS_MODE_NONBLOCKING;
        do_wait = 0;
    }

    if (rw_mode & (OS_MODE_READ_IMMEDIATE|OS_MODE_WRITE_IMMEDIATE)) return(0);

    if (do_lock_rp) { slot = osf_realpath_lock(fd); }  //** If needed lock the RP
    apr_thread_mutex_lock(flock->fobj_lock);

    //** See if we already have a reference stored
    fol = (fd->fol[fol_slot]) ? fd->fol[fol_slot] : tbx_list_search(flock->fobj_table, fd->realpath);

    if (fol == NULL) {  //** No one else is accessing the file
        obj_pch =  tbx_pch_reserve(flock->fobj_pc);
        fol = (fobj_lock_t *)tbx_pch_data(&obj_pch);
        fol->pch = obj_pch;  //** Reverse link my PCH for release later
        tbx_list_insert(flock->fobj_table, fd->realpath, fol);
        log_printf(15, "fname=%s new lock!\n", fd->opath);
    }

    if (do_lock_rp) { apr_thread_mutex_unlock(osf->internal_lock[slot]); }  //** If needed unlock the RP

    if (fd->fol[fol_slot] == NULL) fd->fol[fol_slot] = fol;  //** Go ahead and store if for future reference

    log_printf(15, "START id=%s uuid=" LU " fname=%s mymode=%d do_wait=%d read_count=%d write_count=%d\n", fd->id, fd->uuid, fd->opath, rw_mode, do_wait, fol->read_count, fol->write_count);

    err = 0;
    if (rw_mode & OS_MODE_READ_BLOCKING) { //** I'm reading
        if (fol->write_count == 0) { //** No one currently writing
            //** Check and make sure the person waiting isn't a writer
            if (tbx_stack_count(fol->pending_stack) != 0) {
                tbx_stack_move_to_top(fol->pending_stack);
                handle = (fobj_lock_task_t *)tbx_stack_get_current_data(fol->pending_stack);
                if (handle->rw_mode & OS_MODE_WRITE_BLOCKING) {  //** They want to write so sleep until my turn
                    err = (do_wait) ? fobj_wait(flock, fol, fd, rw_mode, max_wait) : 1;  //** The fobj_lock is released/acquired inside
                }
            }
        } else {
            err = (do_wait) ? fobj_wait(flock, fol, fd, rw_mode, max_wait) : 1;  //** The fobj_lock is released/acquired inside
        }

        if (err == 0) fol->read_count++;
    } else {   //** I'm writing
        if ((fol->write_count != 0) || (fol->read_count != 0) || (tbx_stack_count(fol->pending_stack) != 0)) {  //** Make sure no one else is doing anything
            err = (do_wait) ? fobj_wait(flock, fol, fd, rw_mode, max_wait) : 1;  //** The fobj_lock is released/acquired inside
        }
        if (err == 0) fol->write_count++;
    }

    if (err == 0) {
        fobj_add_active(fol, fd);
    } else {  //** We didn't get it so don't keep the reference.  It's released once the holders are done, and could be reused
        fd->fol[fol_slot] = NULL;
    }

    log_printf(15, "END id=%s uuid=" LU " fname=%s mymode=%d read_count=%d write_count=%d\n", fd->id, fd->uuid, fd->opath, fd->mode, fol->read_count, fol->write_count);

    apr_thread_mutex_unlock(flock->fobj_lock);

    return(err);
}

//***********************************************************************
// full_object_unlock - Unlocks an object
//***********************************************************************

void full_object_unlock(int fol_slot, fobject_lock_t *flock, osfile_fd_t *fd, int rw_mode, int do_lock_rp)
{
    fobj_lock_t *fol;
    int err, slot;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)fd->os->priv;

    fol = fd->fol[fol_slot];
    if (fol == NULL) { return; }  //** Nothing to do. No outstanding lock

    slot = (do_lock_rp) ? osf_realpath_lock(fd) : 0;  //** If needed lock the RP

    apr_thread_mutex_lock(flock->fobj_lock);

    //** We're done with it either way.  The last one out releases it below, and the next lock could be someone else's,
    //** so a relock has to look it up again instead of using this
    fd->fol[fol_slot] = NULL;

    err = fobj_remove_active(fol, fd);

    if (err != 0) {  //**Exit if it wasn't found
        if (do_lock_rp) { apr_thread_mutex_unlock(osf->internal_lock[slot]); }  //** If needed unlock the RP
        apr_thread_mutex_unlock(flock->fobj_lock);
        return;
    }

    //** Update the counts
    if (rw_mode & OS_MODE_READ_BLOCKING) {
        fol->read_count--;
    } else {
        fol->write_count--;
    }

    log_printf(15, "fname=%s mymode=%d read_count=%d write_count=%d fd->id=%s fd->uuid=" LU "\n", fd->opath, fd->mode, fol->read_count, fol->write_count, fd->id, fd->uuid);

    if ((tbx_stack_count(fol->pending_stack) == 0) && (fol->read_count == 0) && (fol->write_count == 0)) {  //** No one else is waiting so remove the entry
        tbx_list_remove(flock->fobj_table, fd->realpath, NULL);
        tbx_pch_release(flock->fobj_pc, &(fol->pch));
    } else {  //** Wake up the next person
        fobj_wake_next(fol);
    }

    if (do_lock_rp) { apr_thread_mutex_unlock(osf->internal_lock[slot]); }  //** If needed unlock the RP

    apr_thread_mutex_unlock(flock->fobj_lock);
}

//***********************************************************************
// full_object_downgrade_lock - Downgrades the lock from a WRITE to READ lock
//***********************************************************************

void full_object_downgrade_lock(int fol_slot, fobject_lock_t *flock, osfile_fd_t *fd)
{
    fobj_lock_t *fol;
    fobj_lock_task_t *handle;

    fol = fd->fol[fol_slot];
    if (fol == NULL) { return; };  //** No lock currently stored so kick out

    apr_thread_mutex_lock(flock->fobj_lock);

    //** Adjust the counts
    fol->write_count--;
    fol->read_count++;

    log_printf(15, "fname=%s mymode=%d read_count=%d write_count=%d\n", fd->opath, fd->mode, fol->read_count, fol->write_count);

    if (tbx_stack_count(fol->pending_stack) > 0) { //** Wake up the next person if also a reader
        tbx_stack_move_to_top(fol->pending_stack);
        handle = (fobj_lock_task_t *)tbx_stack_get_current_data(fol->pending_stack);

        if (handle->rw_mode & OS_MODE_READ_BLOCKING) {
            log_printf(15, "WAKEUP ALARM fname=%s mymode=%d read_count=%d write_count=%d handle->fd->uuid=" LU "\n", fd->opath, fd->mode, fol->read_count, fol->write_count, handle->fd->uuid);
            handle->abort = 0;
            apr_thread_cond_broadcast(handle->cond);   //** They will wake up when fobj_lock is released in the calling routine
        }
    }

    apr_thread_mutex_unlock(flock->fobj_lock);
}

//***********************************************************************
// osf_multi_unlock - Releases a collection of locks
//***********************************************************************

void osf_multi_unlock(apr_thread_mutex_t **lock, int n)
{
    int i;

    for (i=0; i<n; i++) {
        apr_thread_mutex_unlock(lock[i]);
    }

    return;
}

//***********************************************************************

int compare_int(const void *av, const void *bv)
{
    const int a = *(const int *)av;
    const int b = *(const int *)bv;

    if (a>b) {
        return(1);
    } else if (a==b) {
        return(0);
    }

    return(-1);
}

//***********************************************************************
// osf_compact_ilocks - Compact the list of lock indexes down to an irreducible
//     in ascending order.  The ilock table is MODIFIED so the that unique
//     locks are stored at the beginning.
// Return
//     The number of unique locks are returned.
//
//***********************************************************************

int osf_compact_ilocks(int n_locks, int *ilock)
{
    int i, n;

    //** Sort them
    qsort(ilock, n_locks, sizeof(int), compare_int);

    //** Make them unique
    n = 0;
    for (i=1; i<n_locks; i++) {
        if (ilock[n] != ilock[i]) {
            n++;
            ilock[n] = ilock[i];
        }
    }

    n++;
    return(n);
}

//***********************************************************************
// osf_multi_attr_lock - Used to resolve/lock a collection of attrs that are
//     links
//***********************************************************************

void osf_multi_attr_lock(lio_object_service_fn_t *os, lio_creds_t *creds, osfile_fd_t *fd, char **key, int n_keys, int first_link, apr_thread_mutex_t **lock_table, int *n_locks)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int i, j, k, n, atype, small_slot, small_index, max_index, err;
    int slot_rp, slot_obj;
    int lock_slot[n_keys+2];
    char linkname[OS_PATH_MAX];
    char rpath[OS_PATH_MAX];
    char *ptr;

    //** Always get the primary object_name and RP since the calling program expects the RP to be locked as well
try_again:
    osf_internal_fd_lock(os, fd);  //** We have to lock this now since we use the object_name and attr_dir below.

    //** The slots can't change since we have them locked
    n = 0;
    slot_obj = tbx_atomic_get(fd->ilock_obj);
    lock_slot[n] = slot_obj;
    lock_table[n] = osf->internal_lock[slot_obj];
    n++;

    slot_rp = tbx_atomic_get(fd->ilock_rp);
    if (slot_obj != slot_rp) {
        lock_slot[n] = slot_rp;
        lock_table[n] = osf->internal_lock[slot_rp];
        n++;
    }

    log_printf(15, "lock_slot[0]=%d n_keys=%d n=%d fname=%s rp=%s\n", lock_slot[0], n_keys, n, fd->opath, fd->realpath);

    //** Now cycle through the attributes starting with the 1 that triggered the call
    linkname[sizeof(linkname)-1] = 0;
    for (i=first_link; i<n_keys; i++) {
        err = osf_resolve_attr_path(os, fd->attr_dir, linkname, fd->object_name, key[i], fd->ftype, &atype, 20, NULL);  //** Just for the locks.  The reads check access
        log_printf(15, "i=%d n=%d err=%d fname=%s key=%s linkname=%s\n", i, n, err, fd->opath, key[i], linkname);
        j = strlen(linkname)-1;
        if ((atype & OS_OBJECT_SYMLINK_FLAG) && (err == 0) && (j > 0)) {
            //** Peel off the key name.  We only need the parent object path
            while (linkname[j] != '/' && (j>0)) {
                j--;
            }
            linkname[j] = 0;
            //** Make sure we have the appropriate sequence: _^FA^_/_^FA^_ to extract
            ptr = strstr(linkname, "/" FILE_ATTR_PREFIX "/" FILE_ATTR_PREFIX);
            if (ptr == NULL) {
                log_printf(0, "ERROR: Malformed attribute symlink! fname=%s rp=%s key=%s linkname=%s\n", fd->opath, fd->realpath, key[i], linkname);
                notify_printf(osf->olog, 1, NULL, "ERROR: Malformed attribute symlink! fname=%s rp=%s key=%s linkname=%s\n", fd->opath, fd->realpath, key[i], linkname);
                continue;    //** Skip to the next attr
            }

            //** Now shift the object name
            k=2*FILE_ATTR_PREFIX_LEN+1;
            j = 1;  //** Keep the initial '/'
            while (ptr[k+j] != '\0') {
                ptr[j] = ptr[k+j];
                j++;
            }
            ptr[j] = '\0';

            if (_osf_realpath(os, linkname + osf->file_path_len, rpath, 1) == NULL) continue;   //** The target just got moved or removed
            lock_table[n] = osf_retrieve_lock(os, rpath, &lock_slot[n]);
            log_printf(15, "checking n=%d key=%s lname=%s lrp=%s lock_slot=%d j=%d\n", n, key[i], linkname, rpath, lock_slot[n], j);

            //** Make sure I don't already have it in the list
            for (j=0; j<n; j++) {
                if (lock_slot[n] == lock_slot[j]) {
                    n--;
                    break;
                }
            }
            n++;
        }
    }

    log_printf(15, "n_locks=%d\n", n);

    *n_locks = n;  //** Return the lock count

    osf_internal_fd_unlock(os, fd);  //** We need to unlock the FD while we do the sorting/locking

    //** This is done naively cause normally there will be just a few locks
    max_index = osf->internal_lock_size;
    for (i=0; i<n; i++) {
        small_slot = -1;
        small_index = max_index;
        for (j=0; j<n; j++) {
            if (small_index > lock_slot[j]) {
                small_index = lock_slot[j];
                small_slot = j;
            }
        }

        apr_thread_mutex_lock(lock_table[small_slot]);   //** Do the lock before we wipe the index
        lock_slot[small_slot] = max_index;               //** Wipe the index for the next round
    }

    //** Make sure the fd slot didn't change
    if ((tbx_atomic_get(fd->ilock_rp) != slot_rp) || (tbx_atomic_get(fd->ilock_obj) != slot_obj)) { //** If so unlock everything and try again
        osf_multi_unlock(lock_table, n);
        goto try_again;
    }

    return;
}

//***********************************************************************
// osf_internal_2fd_lock - Locking for multiple FDs
//***********************************************************************

void osf_internal_2fd_lock(lio_object_service_fn_t *os, lio_creds_t *creds, osfile_fd_t *fd1, osfile_fd_t *fd2, apr_thread_mutex_t **lock_table, int *n_locks)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int i;
    int lock_slot[4], fd_slot[4];

    //** Always get the primary
try_again:
    fd_slot[0] = tbx_atomic_get(fd1->ilock_obj);
    fd_slot[1] = tbx_atomic_get(fd1->ilock_rp);
    fd_slot[2] = tbx_atomic_get(fd2->ilock_obj);
    fd_slot[3] = tbx_atomic_get(fd2->ilock_rp);

    log_printf(15, "lock_slot[0]=%d fname1=%s\n", fd_slot[0], fd1->opath);

    //** Sort and compact them.  This is done on a copy since it reorders them and we need the originals for the check below
    for (i=0; i<4; i++) lock_slot[i] = fd_slot[i];
    *n_locks = osf_compact_ilocks(4, lock_slot);

    //** Now acquire them in order from smallest->largest
    for (i=0; i<(*n_locks); i++) {
        lock_table[i] = osf->internal_lock[lock_slot[i]];
        apr_thread_mutex_lock(lock_table[i]);
    }

    //** Make sure the fd slot didn't change
    if ((tbx_atomic_get(fd1->ilock_obj) != fd_slot[0]) || (tbx_atomic_get(fd1->ilock_rp) != fd_slot[1]) ||
        (tbx_atomic_get(fd2->ilock_obj) != fd_slot[2]) || (tbx_atomic_get(fd2->ilock_rp) != fd_slot[3])) { //** If so unlock everything and try again
        osf_multi_unlock(lock_table, *n_locks);
        goto try_again;
    }

    return;
}

//***********************************************************************
// mycompare - Compares the prefix and the next file from a sorted list
//     Returns 0 if it matches, 1 if it doesn't but there could be more matches after
//     it, and 2 if there are no more.  For example, "dir-1" comes between "dir" and "dir/file".
//***********************************************************************

int mycompare(int n_prefix, const char *prefix, const char *fname)
{
    if (!fname) return(2);  //** No file
    if (strncmp(prefix, fname, n_prefix) != 0) return(2);

    return(((fname[n_prefix] == 0) || (fname[n_prefix] == '/')) ? 0 : 1);
}

//***********************************************************************
// _get_matching_open_fd_locks - Gets the matching open FD locks to the prefix for open files
//     Returns the number of locks added to the list.
//
// NOTE: The open_fd_lock structure should be locked by the calling program and a if the table is to small
//***********************************************************************

int _get_matching_open_fd_locks(lio_object_service_fn_t *os, const char *prefix, int *lock_index, int max_locks)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int n, n_prefix, cmp;
    osfile_fd_t *fd;
    tbx_list_iter_t it;
    char *fname;

    n_prefix = strlen(prefix);
    n = 0;
    it = tbx_list_iter_search(osf->open_fd_obj, (char *)prefix, 0);
    tbx_list_next(&it, (tbx_list_key_t **)&fname, (tbx_list_data_t **)&fd);
    while ((cmp = mycompare(n_prefix, prefix, fname)) != 2) {
        if (cmp == 0) {
            if (n < max_locks) osf_retrieve_lock(os, fname, &(lock_index[n]));
            n++;
        }
        tbx_list_next(&it, (tbx_list_key_t **)&fname, (tbx_list_data_t **)&fd);
    }

    //** Do the same for the Realpaths
    it = tbx_list_iter_search(osf->open_fd_rp, (char *)prefix, 0);
    tbx_list_next(&it, (tbx_list_key_t **)&fname, (tbx_list_data_t **)&fd);
    while ((cmp = mycompare(n_prefix, prefix, fname)) != 2) {
        if (cmp == 0) {
            if (n < max_locks) osf_retrieve_lock(os, fname, &(lock_index[n]));
            n++;
        }
        tbx_list_next(&it, (tbx_list_key_t **)&fname, (tbx_list_data_t **)&fd);
    }

    return(n);
}

//***********************************************************************
// _get_matching_open_fd_locks_and_alloc - Same as _get_matching_open_fd_locks but iterates allocating space as needed
//***********************************************************************

int _get_matching_open_fd_locks_and_alloc(lio_object_service_fn_t *os, const char *prefix, int n_used, int *max_locks, int **lock_index, int start_max_locks, int do_lock)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int k, nleft, start_locks;
    int *ilock = *lock_index;
    int *oldlock;

    //** Store the initial max locks
    start_locks = *max_locks;

    //** Now add the open FD locks
again:
    nleft = (*max_locks) - n_used;
    if (do_lock) apr_thread_mutex_lock(osf->open_fd_lock);
    k = _get_matching_open_fd_locks(os, prefix, ilock + n_used, nleft);
    if (do_lock) apr_thread_mutex_unlock(osf->open_fd_lock);

    if (nleft < k) {
        *max_locks = 2 * (*max_locks);
        if (k> (*max_locks)) *max_locks = 2*(k + n_used);
        if (start_locks == start_max_locks) {  //** Using the original ilocks which are on the stack so move it to the heap
            start_locks = -1;  //** From now on use the heap.
            oldlock = ilock;
            tbx_type_malloc(ilock, int, *max_locks);   //** Make it on the heap
            memcpy(ilock, oldlock, sizeof(int)*n_used);  //** And copy the old data over
            *lock_index = ilock;
        } else {    //** The old ilock is on the heap already
            tbx_type_realloc(ilock, int, *max_locks);
            *lock_index = ilock;
        }
        goto again;
    }

    //** Update the count
    n_used = n_used + k;

    return(n_used);
}

//***********************************************************************
// osf_match_open_fd_lock_try - Locks all the matching prefix/file objects and and any open objects
//  NOTE: The flock structs are locked when returned
//***********************************************************************

int osf_match_open_fd_lock_try(lio_object_service_fn_t *os, const char *rp_src, const char *rp_dest, const char *obj_src, const char *obj_dest, int *max_locks, int **lock_index, int start_max_locks, int do_lock)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int n, i;
    int *ilock = *lock_index;

    if (*max_locks <= 4) {
        *max_locks = 1024;
        tbx_type_malloc_clear(ilock, int, *max_locks);
        *lock_index = ilock;
    }

    //** Add the src and dest to the locks initially
    osf_retrieve_lock(os, rp_src, &(ilock[0]));
    osf_retrieve_lock(os, rp_dest, &(ilock[1]));
    osf_retrieve_lock(os, obj_src, &(ilock[2]));
    osf_retrieve_lock(os, obj_dest, &(ilock[3]));
    n = 4;

    //** And the open FD locks
    n = _get_matching_open_fd_locks_and_alloc(os, obj_src, n, max_locks, lock_index, start_max_locks, do_lock);
    n = _get_matching_open_fd_locks_and_alloc(os, obj_dest, n, max_locks, lock_index, start_max_locks, do_lock);

    //** The realpaths are different if there's a symlink in the path and those FDs are changed as well
    if (strcmp(rp_src, obj_src) != 0) n = _get_matching_open_fd_locks_and_alloc(os, rp_src, n, max_locks, lock_index, start_max_locks, do_lock);
    if (strcmp(rp_dest, obj_dest) != 0) n = _get_matching_open_fd_locks_and_alloc(os, rp_dest, n, max_locks, lock_index, start_max_locks, do_lock);

    ilock = *lock_index;  //** Need to reget the ptr since it could have changed

    //** Compact them
    n = osf_compact_ilocks(n, ilock);

    if (do_lock == 0) return(n);

    for (i=0; i<n; i++) {
        apr_thread_mutex_lock(osf->internal_lock[ilock[i]]);
    }

    //** And the lock table's
    apr_thread_mutex_lock(osf->os_lock->fobj_lock);
    apr_thread_mutex_lock(osf->os_lock_user->fobj_lock);
    apr_thread_mutex_lock(osf->open_fd_lock);

    return(n);
}


//***********************************************************************
// osf_match_fobj_unlock - Unlocks all the matching prefix/file objects and and any open objects
//  NOTE: The flock structs are unlocked when returned
//***********************************************************************

void osf_match_open_fd_unlock(lio_object_service_fn_t *os, int n_locks, int *lock_index)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int i;

    apr_thread_mutex_unlock(osf->os_lock->fobj_lock);
    apr_thread_mutex_unlock(osf->os_lock_user->fobj_lock);
    apr_thread_mutex_unlock(osf->open_fd_lock);

    for (i=0; i<n_locks; i++) {
        apr_thread_mutex_unlock(osf->internal_lock[lock_index[i]]);
    }
}


//***********************************************************************
// _compare_fobj_locks - Compares 2 lists of objects and makes sure that
//    all indices in lock2 are in lock1.  On success 0 is returned 1 otherwise
//***********************************************************************

int _compare_fobj_locks(int n1, int *ilock1, int n2, int *ilock2)
{
    int i1, i2;

    if (n2>n1) return(1);  //** The 1st is to big

    i1 = 0;
    for (i2=0; i2<n2; i2++) {
        while ((i1<n1) && (ilock2[i2] > ilock1[i1])) {
            i1++;
        }
        if ((i1 >= n1) || (ilock2[i2] != ilock1[i1])) return(1);  //** Got a miss
        i1++;  //** Got a match so skip to the next index for
    }

    return(0);
}

//***********************************************************************
// osf_match_open_fd_lock - Locks all the matching prefix/file open objects
//  NOTE: The flock structs are locked when returned
//***********************************************************************

int osf_match_open_fd_lock(lio_object_service_fn_t *os, const char *rp_src, const char *rp_dest, const char *obj_src, const char *obj_dest, int max_locks, int **lock_index, int do_lock)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int n1, n2, max1, max2, i;
    int *ilock1;
    int *ilock2;

    max1 = max_locks;
    ilock1 = *lock_index;
    max2 = 0;
    ilock2 = NULL;

    n1 = osf_match_open_fd_lock_try(os, rp_src, rp_dest, obj_src, obj_dest, &max1, &ilock1, max_locks, 1);  //** Get the inital set
again:
    //** again but under the locks.  Also start_max_locks=-1 to force creation on the stack
    n2 = osf_match_open_fd_lock_try(os, rp_src, rp_dest, obj_src, obj_dest, &max2, &ilock2, -1, 0);

    //**Compare lock tables to see if we're Ok.
    if (_compare_fobj_locks(n1, ilock1, n2, ilock2) != 0) {  //** They aren't a subset so got to do it again
        osf_match_open_fd_unlock(os, n1, ilock1);  //** Unlock the base set
        if (ilock1 != *lock_index) tbx_free(ilock1);  //** Free the space
        ilock1 = ilock2; ilock2 = NULL;   //** And swap the sets
        n1 = n2; n2 = 0;
        max1 = max2; max2 = 0;

        //** Lock the new set
        for (i=0; i<n1; i++) {
            apr_thread_mutex_lock(osf->internal_lock[ilock1[i]]);
        }
        apr_thread_mutex_lock(osf->os_lock->fobj_lock);
        apr_thread_mutex_lock(osf->os_lock_user->fobj_lock);
        apr_thread_mutex_lock(osf->open_fd_lock);

        goto again;  //** And try again
    } else {
        if (ilock2) tbx_free(ilock2);
    }

    *lock_index = ilock1;
    return(n1);
}

//***********************************************************************
// _osf_update_fobj_path - Updates all the open FD's fnames with the updated prefix from the rename
//   NOTE: The flock and all internal FDs to be modified should be locked!
//***********************************************************************

void _osf_update_fobj_path(lio_object_service_fn_t *os, fobject_lock_t *flock, const char *rp_old, const char *rp_new)
{
    int n_old, cmp;
    fobj_lock_t *fol;
    tbx_list_iter_t it;
    char *fname;
    char fnew[OS_PATH_MAX];

    n_old = strlen(rp_old);
    do {
        //** We always restart the iterator since we change the list
        it = tbx_list_iter_search(flock->fobj_table, (char *)rp_old, 0);
        do {
            tbx_list_next(&it, (tbx_list_key_t **)&fname, (tbx_list_data_t **)&fol);
            cmp = mycompare(n_old, rp_old, fname);
        } while (cmp == 1);

        if (cmp == 0) {  //** Got a match
            snprintf(fnew, OS_PATH_MAX, "%s%s", rp_new, fname + n_old);  //** Make the new path

            //** Remove/add the new entry list entry
            tbx_list_remove(flock->fobj_table, fname, fol);
            tbx_list_insert(flock->fobj_table, fnew, fol);
        }
    } while (cmp == 0);

    return;
}


//***********************************************************************
// _osf_update_open_fd_path_obj - Updates all the open FD's fnames with the updated prefix from the rename
//   NOTE: The open_fd_lock and all internal FDs to be modified should be locked!
//***********************************************************************

void _osf_update_open_fd_path_obj(lio_object_service_fn_t *os, const char *prefix_old, const char *prefix_new)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int n_old, cmp, ilock;
    osfile_fd_t *fd;
    tbx_list_iter_t it;
    char *fname;
    char fnew[OS_PATH_MAX];

    n_old = strlen(prefix_old);
    do {
        //** We always restart the iterator since we change the list
        it = tbx_list_iter_search(osf->open_fd_obj, (char *)prefix_old, 0);
        do {
            tbx_list_next(&it, (tbx_list_key_t **)&fname, (tbx_list_data_t **)&fd);
            cmp = mycompare(n_old, prefix_old, fname);
        } while (cmp == 1);

        if (cmp == 0) {  //** Got a match
            snprintf(fnew, OS_PATH_MAX, "%s%s", prefix_new, fname + n_old);  //** Make the new path

            //** Remove/add the new entry list entry
            tbx_list_remove(osf->open_fd_obj, fname, fd);
            tbx_list_insert(osf->open_fd_obj, fnew, fd);

            if (fd->opath != fd->object_name) tbx_free(fd->object_name);   //** Only free it if it's not the original path that's immutable
            fd->object_name = tbx_stk_strdup(fnew);
            if (fd->attr_dir) tbx_free(fd->attr_dir);
            fd->attr_dir = object_attr_dir(os, osf->file_path, fd->object_name, fd->ftype);

            //** Change the lock slot last. We don't have the new slot locked so others can use the FD as soon as it's changed
            osf_retrieve_lock(fd->os, fd->object_name, &ilock);
            tbx_atomic_set(fd->ilock_obj, ilock);
        }
    } while (cmp == 0);

    return;
}

//***********************************************************************
// _osf_update_open_fd_path_realpath - Updates all the open FD's fnames with the updated prefix from the rename
//   NOTE: The open_fd_lock and all internal FDs to be modified should be locked!
//***********************************************************************

void _osf_update_open_fd_path_rp(lio_object_service_fn_t *os, const char *prefix_old, const char *prefix_new)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int n_old, cmp, ilock;
    osfile_fd_t *fd;
    tbx_list_iter_t it;
    char *fname;

    n_old = strlen(prefix_old);
    do {
        //** We always restart the iterator since we change the list
        it = tbx_list_iter_search(osf->open_fd_rp, (char *)prefix_old, 0);
        do {
            tbx_list_next(&it, (tbx_list_key_t **)&fname, (tbx_list_data_t **)&fd);
            cmp = mycompare(n_old, prefix_old, fname);
        } while (cmp == 1);

        if (cmp == 0) {  //** Got a match
            snprintf(fd->realpath, OS_PATH_MAX, "%s%s", prefix_new, fname + n_old);  //** Make the new path

            //** Remove/add the new entry list entry
            tbx_list_remove(osf->open_fd_rp, fname, fd);
            tbx_list_insert(osf->open_fd_rp, fd->realpath, fd);

            //** Change the lock slot last. We don't have the new slot locked so others can use the FD as soon as it's changed
            osf_retrieve_lock(fd->os, fd->realpath, &ilock);
            tbx_atomic_set(fd->ilock_rp, ilock);
        }
    } while (cmp == 0);

    return;
}

//***********************************************************************
// _osf_update_open_fd_path - Updates all the open FD's fnames with the updated prefix from the rename
//   NOTE: The open_fd_lock and all internal FDs to be modified should be locked!
//***********************************************************************

void _osf_update_open_fd_path(lio_object_service_fn_t *os, const char *prefix_old, const char *prefix_new)
{
    _osf_update_open_fd_path_obj(os, prefix_old, prefix_new);
    _osf_update_open_fd_path_rp(os, prefix_old, prefix_new);
}

//***********************************************************************
// osf_object_name_lock - Helper to lock fd->object_name
//    It returns the slot used for the lock
//***********************************************************************

int osf_object_name_lock(osfile_fd_t *fd)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)fd->os->priv;
    int slot;

again:
    slot = tbx_atomic_get(fd->ilock_obj);
    apr_thread_mutex_lock(osf->internal_lock[slot]);
    if (slot != tbx_atomic_get(fd->ilock_obj)) {
        apr_thread_mutex_unlock(osf->internal_lock[slot]);
        goto again;
    }

    return(slot);
}

//***********************************************************************
// osf_realpath_lock - Helper to lock fd->realpath
//    It returns the slot used for the lock
//***********************************************************************

int osf_realpath_lock(osfile_fd_t *fd)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)fd->os->priv;
    int slot;

again:
    slot = tbx_atomic_get(fd->ilock_rp);
    apr_thread_mutex_lock(osf->internal_lock[slot]);
    if (slot != tbx_atomic_get(fd->ilock_rp)) {
        apr_thread_mutex_unlock(osf->internal_lock[slot]);
        goto again;
    }

    return(slot);
}

//***********************************************************************
// va_create_get_attr - Returns the object creation time in secs since epoch
//   NOTE the internal FD lock should be held before calling
//***********************************************************************

int va_create_get_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *key, void **val, int *v_size, int *atype)
{
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    struct stat s;
    int  bufsize, err;
    uint64_t dt;
    char buffer[32];
    char fullname[OS_PATH_MAX];

    *atype = OS_OBJECT_VIRTUAL_FLAG;

    if (fd->object_name == NULL) { *v_size = -1; return(1); }

    snprintf(fullname, OS_PATH_MAX, "%s%s", osf->file_path, fd->object_name);

    err = stat(fullname, &s);
    if (err != 0) {
        *v_size = -1;
        return(1);
    }

    dt = s.st_ctime;  //** Linux doesn't really have a creation time but we don;t touch the proxy after creation
    snprintf(buffer, sizeof(buffer), LU , dt);
    bufsize = strlen(buffer);

    log_printf(15, "fname=%s sec=%s\n", fd->opath, buffer);

    return(osf_store_val(buffer, bufsize, val, v_size));
}

//***********************************************************************
// va_realpath_attr - Returns the object realpath information
//   NOTE the internal FD lock should be held before calling
//***********************************************************************

int va_realpath_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *key, void **val, int *v_size, int *atype)
{
    osfile_fd_t *fd = (osfile_fd_t *)ofd;

    *atype = OS_OBJECT_VIRTUAL_FLAG;
    return(osf_store_val(fd->realpath, strlen(fd->realpath), val, v_size));
}

//***********************************************************************
// va_link_get_attr - Returns the object link information
//   NOTE the internal FD lock should be held before calling
//***********************************************************************

int va_link_get_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *key, void **val, int *v_size, int *atype)
{
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    struct stat s;
    char buffer[32*1024];
    int err, n, offset;
    char fullname[OS_PATH_MAX];

    *atype = OS_OBJECT_VIRTUAL_FLAG;

    if (fd->object_name == NULL) { osf_store_val(NULL, 0, val, v_size); return(1); }

    snprintf(fullname, OS_PATH_MAX, "%s%s", osf->file_path, fd->object_name);

    err = lstat(fullname, &s);
    if (err == 0) {
        if (S_ISLNK(s.st_mode) == 0) {
            return(osf_store_val(NULL, 0, val, v_size));
        }

        n = readlink(fullname, buffer, sizeof(buffer)-1);
        if (n > 0) {
            buffer[n] = 0;
            log_printf(15, "file_path=%s fullname=%s link=%s\n", osf->file_path, fullname, buffer);

            if (buffer[0] == '/') {
                offset = osf->file_path_len;
                n = n - offset;
                return(osf_store_val(&(buffer[offset]), n, val, v_size));
            } else {
                return(osf_store_val(buffer, n, val, v_size));
            }
        }
    }

    return(osf_store_val(NULL, 0, val, v_size));
}

//***********************************************************************
// va_link_count_get_attr - Returns the object link count information
//   NOTE the internal FD lock should be held before calling
//***********************************************************************

int va_link_count_get_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *key, void **val, int *v_size, int *atype)
{
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    struct stat s;
    char buffer[32];
    int err, n;
    char fullname[OS_PATH_MAX];

    *atype = OS_OBJECT_VIRTUAL_FLAG;

    if (fd->object_name == NULL) { osf_store_val(NULL, 0, val, v_size); return(1); }

    //** Protect the object_name via a lock
    snprintf(fullname, OS_PATH_MAX, "%s%s", osf->file_path, fd->object_name);

    err = lstat(fullname, &s);
    if (err == 0) {
        n = s.st_nlink;
        if (S_ISDIR(s.st_mode)) {
            n = n - 1;  //** IF a dir don't count the attribute dir
        } else if ( n > 1) { //** Normal files should only have 1.  If more then it's a hardlink so tweak it
            n = n - 1;
        }
    } else {
        n = 1;   //** Dangling link probably
    }

    err = snprintf(buffer, 32, "%d", n);
    return(osf_store_val(buffer, err, val, v_size));
}

//***********************************************************************
// va_type_get_attr - Returns the object type information
//   NOTE the internal FD lock should be held before calling
//***********************************************************************

int va_type_get_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *key, void **val, int *v_size, int *atype)
{
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int ftype, bufsize;
    char buffer[32];
    char fullname[OS_PATH_MAX];

    *atype = OS_OBJECT_VIRTUAL_FLAG;

    if (fd->object_name == NULL) { osf_store_val(NULL, 0, val, v_size); return(1); }

    snprintf(fullname, OS_PATH_MAX, "%s%s", osf->file_path, fd->object_name);

    ftype = lio_os_local_filetype(fullname);

    snprintf(buffer, sizeof(buffer), "%d", ftype);
    bufsize = strlen(buffer);

    log_printf(15, "fname=%s type=%s v_size=%d\n", fd->opath, buffer, *v_size);

    return(osf_store_val(buffer, bufsize, val, v_size));
}

//***********************************************************************
// _lock_get_attr - Returns the lock attribute value
//***********************************************************************

void _lock_get_attr(fobj_lock_t *fol, char *buf, int *used, int bufsize, int is_lock_user)
{
    fobj_lock_task_t *handle;
    osfile_fd_t *pfd;
    int mode;

    //** Print the active info
    if (fol->read_count > 0) {
        tbx_append_printf(buf, used, bufsize, "active_mode=READ\n");
        tbx_append_printf(buf, used, bufsize, "active_count=%d\n", fol->read_count);
    } else {
        tbx_append_printf(buf, used, bufsize, "active_mode=WRITE\n");
        tbx_append_printf(buf, used, bufsize, "active_count=%d\n", fol->write_count);
    }

    //** The active stack just has FDs
    tbx_stack_move_to_top(fol->active_stack);
    while ((pfd = (osfile_fd_t *)tbx_stack_get_current_data(fol->active_stack)) != NULL) {
        mode = (is_lock_user) ? tbx_atomic_get(pfd->user_mode) : pfd->mode;
        if (mode & OS_MODE_READ_BLOCKING) {
            tbx_append_printf(buf, used, bufsize, "active_id=%s:" LU ":READ\n", pfd->id, pfd->uuid);
        } else if (mode & OS_MODE_WRITE_BLOCKING) {
            tbx_append_printf(buf, used, bufsize, "active_id=%s:" LU ":WRITE\n", pfd->id, pfd->uuid);
        } else {
            tbx_append_printf(buf, used, bufsize, "active_id=%s:" LU ":UNKNOWN(%d)\n", pfd->id, pfd->uuid, mode);
        }
        tbx_stack_move_down(fol->active_stack);
    }

    //** The pending task has a lock handle
    tbx_append_printf(buf, used, bufsize, "\n");
    tbx_append_printf(buf, used, bufsize, "pending_count=%d\n", tbx_stack_count(fol->pending_stack));
    tbx_stack_move_to_top(fol->pending_stack);
    while ((handle = (fobj_lock_task_t *)tbx_stack_get_current_data(fol->pending_stack)) != NULL) {
        mode = handle->rw_mode;
        pfd = handle->fd;
        if (mode & OS_MODE_READ_BLOCKING) {
            tbx_append_printf(buf, used, bufsize, "pending_id=%s:" LU ":READ\n", pfd->id, pfd->uuid);
        } else if (mode & OS_MODE_WRITE_BLOCKING) {
            tbx_append_printf(buf, used, bufsize, "pending_id=%s:" LU ":WRITE\n", pfd->id, pfd->uuid);
        } else {
            tbx_append_printf(buf, used, bufsize, "pending_id=%s:" LU ":UNKNOWN(%d)\n", pfd->id, pfd->uuid, mode);
        }
        tbx_stack_move_down(fol->pending_stack);
    }

}

//***********************************************************************
// va_lock_get_attr - Returns the file lock information
//   NOTE the internal FD lock should be held before calling
//***********************************************************************

int va_lock_get_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *key, void **val, int *v_size, int *atype)
{
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    fobj_lock_t *fol;
    int used;
    int bufsize = 10*1024;
    char result[bufsize];
    char *buf;

    *atype = OS_OBJECT_VIRTUAL_FLAG;

    log_printf(15, "fname=%s\n", fd->opath);

    apr_thread_mutex_lock(osf->os_lock->fobj_lock);

    fol = (fd->fol[FOL_OS]) ? fd->fol[FOL_OS] : tbx_list_search(osf->os_lock->fobj_table, fd->realpath);
    if (fol == NULL) {
        osf_store_val(NULL, 0, val, v_size);
        apr_thread_mutex_unlock(osf->os_lock->fobj_lock);
        return(0);
    }

    //** Figure out the buffer
    buf = result;
    if (*v_size > 0) {
        buf = (char *)(*val);
        bufsize = *v_size;
    }

    used = 0;
    tbx_append_printf(buf, &used, bufsize, "[os.lock]\n");

    _lock_get_attr(fol, buf, &used, bufsize, 0);

    apr_thread_mutex_unlock(osf->os_lock->fobj_lock);

    if (*v_size < 0) *val = tbx_stk_strdup(buf);
    *v_size = strlen(buf);

    return(0);
}

//***********************************************************************
// va_lock_user_get_attr - Returns the file os.lock.user information
//   NOTE the internal FD lock should be held before calling
//***********************************************************************

int va_lock_user_get_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *key, void **val, int *v_size, int *atype)
{
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    fobj_lock_t *fol;
    int used;
    int bufsize = 10*1024;
    char result[bufsize];
    char *buf;

    *atype = OS_OBJECT_VIRTUAL_FLAG;

    log_printf(15, "fname=%s rp=%s\n", fd->opath, fd->realpath);

    apr_thread_mutex_lock(osf->os_lock_user->fobj_lock);

    fol = (fd->fol[FOL_USER]) ? fd->fol[FOL_USER] : tbx_list_search(osf->os_lock_user->fobj_table, fd->realpath);

    if (fol == NULL) {
        osf_store_val(NULL, 0, val, v_size);
        apr_thread_mutex_unlock(osf->os_lock_user->fobj_lock);
        return(0);
    }

    //** Figure out the buffer
    buf = result;
    if (*v_size > 0) {
        buf = (char *)(*val);
        bufsize = *v_size;
    }

    used = 0;
    tbx_append_printf(buf, &used, bufsize, "[os.lock.user]\n");

    _lock_get_attr(fol, buf, &used, bufsize, 1);

    apr_thread_mutex_unlock(osf->os_lock_user->fobj_lock);

    if (*v_size < 0) *val = tbx_stk_strdup(buf);
    *v_size = strlen(buf);

    return(0);
}

//***********************************************************************
// va_attr_type_get_attr - Returns the attribute type information
//   NOTE the internal FD lock should be held before calling
//***********************************************************************

int va_attr_type_get_attr(lio_os_virtual_attr_t *myva, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *fullkey, void **val, int *v_size, int *atype)
{
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    lio_os_virtual_attr_t *va;
    int ftype, bufsize, n;
    char *key;
    char buffer[32];
    char fullname[OS_PATH_MAX];

    *atype = OS_OBJECT_VIRTUAL_FLAG;

    n = (int)(long)myva->priv;  //** HACKERY ** to get the attribute prefix length
    if (fullkey[n] != '.') { osf_store_val(NULL, 0, val, v_size); return(1); }  //** No attribute after the prefix
    key = &(fullkey[n+1]);

    //** See if we have a VA first
    va = apr_hash_get(osf->vattr_hash, key, APR_HASH_KEY_STRING);
    if (va != NULL) {
        ftype = OS_OBJECT_VIRTUAL_FLAG;
    } else {
        if ((fd->attr_dir == NULL) || (!osf_attr_key_ok(key))) { osf_store_val(NULL, 0, val, v_size); return(1); }
        snprintf(fullname, OS_PATH_MAX, "%s/%s", fd->attr_dir, key);
        ftype = lio_os_local_filetype(fullname);
        if (ftype & OS_OBJECT_BROKEN_LINK_FLAG) ftype = ftype ^ OS_OBJECT_BROKEN_LINK_FLAG;
    }

    snprintf(buffer, sizeof(buffer), "%d", ftype);
    bufsize = strlen(buffer);

    log_printf(15, "fname=%s type=%s\n", fd->opath, buffer);

    return(osf_store_val(buffer, bufsize, val, v_size));
}

//***********************************************************************
// va_attr_link_get_attr - Returns the attribute link information
//   NOTE the internal FD lock should be held before calling
//***********************************************************************

int va_attr_link_get_attr(lio_os_virtual_attr_t *myva, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *fullkey, void **val, int *v_size, int *atype)
{
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    lio_os_virtual_attr_t *va;
    tbx_list_iter_t it;
    struct stat s;
    char buffer[OS_PATH_MAX];
    char *key;
    char *ca;
    int err, n;
    char fullname[OS_PATH_MAX];

    *atype = OS_OBJECT_VIRTUAL_FLAG;

    n = (int)(long)myva->priv;  //** HACKERY ** to get the attribute prefix length
    if (fullkey[n] != '.') { osf_store_val(NULL, 0, val, v_size); return(1); }  //** No attribute after the prefix
    key = &(fullkey[n+1]);

    //** Do a Virtual Attr check
    //** Check the prefix VA's first
    it = tbx_list_iter_search(osf->vattr_prefix, key, -1);
    tbx_list_next(&it, (tbx_list_key_t **)&ca, (tbx_list_data_t **)&va);

    if (va != NULL) {
        n = (int)(long)va->priv;  //*** HACKERY **** to get the attribute length
        log_printf(15, "va=%s attr=%s n=%d\n", va->attribute, key, n);
        int d=strncmp(key, va->attribute, n);
        log_printf(15, "strncmp=%d\n", d);
        if (strncmp(key, va->attribute, n) == 0) {  //** Prefix matches
            return(va->get_link(va, os, creds, ofd, key, val, v_size, atype));
        }
    }

    //** Now check the normal VA's
    va = apr_hash_get(osf->vattr_hash, key, APR_HASH_KEY_STRING);
    if (va != NULL) {
        return(va->get_link(va, os, creds, ofd, key, val, v_size, atype));
    }


    //** Now check the normal attributes
    if ((fd->attr_dir == NULL) || (!osf_attr_key_ok(key))) { osf_store_val(NULL, 0, val, v_size); return(1); }
    snprintf(fullname, OS_PATH_MAX, "%s/%s", fd->attr_dir, key);

    err = lstat(fullname, &s);
    if (err == 0) {
        if (S_ISLNK(s.st_mode) == 0) {
            return(osf_store_val(NULL, 0, val, v_size));
        }

        buffer[0] = 0;
        n = readlink(fullname, buffer, OS_PATH_MAX-1);
        if (n > 0) {
            buffer[n] = 0;
            log_printf(15, "readlink(%s)=%s  n=%d\n", fullname, buffer, n);
            log_printf(15, "munged path=%s\n", buffer);
            return(osf_store_val(buffer, n, val, v_size));
        }
    }

   return(osf_store_val(NULL, 0, val, v_size));
}

//***********************************************************************
// va_timestamp_set_attr - Sets the requested timestamp
//   NOTE the internal FD lock should be held before calling
//***********************************************************************

int va_timestamp_set_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *fullkey, void *val, int v_size, int *atype)
{
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    char buffer[512];
    char *key;
    int64_t curr_time;
    int n;

    if (fd->object_name == NULL) { *atype = OS_OBJECT_VIRTUAL_FLAG;  return(1); }

    n = (int)(long)va->priv;  //** HACKERY ** to get the attribute prefix length

    if ((fullkey[n] != '.') || (fullkey[n+1] == '\0')) {  //** No attribute specified so nothing to do
        *atype = OS_OBJECT_VIRTUAL_FLAG;
        return(1);
    }

    key = &(fullkey[n+1]);
    curr_time = apr_time_sec(apr_time_now());
    if (v_size > 0) {
        n = snprintf(buffer, sizeof(buffer), I64T "|%.*s", curr_time, v_size, (char *)val);
        if (n >= (int)sizeof(buffer)) n = sizeof(buffer) - 1;  //** A long one gets cut short
    } else {
        n = snprintf(buffer, sizeof(buffer), I64T, curr_time);
    }

    n = osf_set_attr(os, creds, fd, key, (void *)buffer, n, atype, 0);
    *atype |= OS_OBJECT_VIRTUAL_FLAG;

    return(n);
}


//***********************************************************************
// va_timestamp_get_attr - Returns the requested timestamp or current time
//    if no timestamp is specified
//   NOTE the internal FD lock should be held before calling
//***********************************************************************

int va_timestamp_get_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *fullkey, void **val, int *v_size, int *atype)
{
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    char buffer[32];
    char *key;
    int64_t curr_time;
    int n;

    n = (int)(long)va->priv;  //** HACKERY ** to get the attribute prefix length

    log_printf(15, "fullkey=%s va=%s\n", fullkey, va->attribute);

    if ((int)strlen(fullkey) > n) {  //** Normal attribute timestamp
        key = &(fullkey[n+1]);
        n = osf_get_attr(os, creds, fd, key, val, v_size, atype, NULL, NULL, 1);
        *atype |= OS_OBJECT_VIRTUAL_FLAG;
    } else {  //** No attribute specified so just return my time
        curr_time = apr_time_sec(apr_time_now());
        n = snprintf(buffer, sizeof(buffer), I64T, curr_time);
        log_printf(15, "now=%s\n", buffer);
        *atype = OS_OBJECT_VIRTUAL_FLAG;
        n = osf_store_val(buffer, n, val, v_size);
    }

    return(n);
}

//***********************************************************************
// va_timestamp_get_link - Returns the requested timestamp's link if available
//   NOTE the internal FD lock should be held before calling
//***********************************************************************

int va_timestamp_get_link_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *fullkey, void **val, int *v_size, int *atype)
{
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    char buffer[OS_PATH_MAX];
    char *key;
    int n;

    n = (int)(long)va->priv;  //** HACKERY ** to get the attribute prefix length
    key = &(fullkey[n+1]);

    if ((int)strlen(fullkey) > n) {  //** Normal attribute timestamp
        n = (long)osf->attr_link_pva.priv;
        tbx_stk_strncpy(buffer, osf->attr_link_pva.attribute, OS_PATH_MAX, OS_PATH_MAX);
        buffer[n] = '.';
        n++;

        tbx_stk_strncpy(&(buffer[n]), key, OS_PATH_MAX-n, OS_PATH_MAX-n);
        n = osf->attr_link_pva.get(&osf->attr_link_pva, os, creds, fd, buffer, val, v_size, atype);
    } else {  //** No attribute specified os return 0
        *atype = OS_OBJECT_VIRTUAL_FLAG;
        *v_size = 0;
        n = 0;
    }

    return(n);
}

//***********************************************************************
// va_append_set_attr - Appends the data to the attribute
//   NOTE the internal FD lock should be held before calling
//***********************************************************************

int va_append_set_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *fullkey, void *val, int v_size, int *atype)
{
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    char *key;
    int n;

    n = (int)(long)va->priv;  //** HACKERY ** to get the attribute prefix length

    if ((fullkey[n] != '.') || (fullkey[n+1] == '\0')) {  //** No attribute specified so nothing to do
        *atype = OS_OBJECT_VIRTUAL_FLAG;
        return(1);
    }

    key = &(fullkey[n+1]);
    n = osf_set_attr(os, creds, fd, key, val, v_size, atype, 1);
    *atype |= OS_OBJECT_VIRTUAL_FLAG;

    return(n);
}

//***********************************************************************
// va_append_get_attr - Just returns the attr after peeling off the PVA
//   NOTE the internal FD lock should be held before calling
//***********************************************************************

int va_append_get_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *fullkey, void **val, int *v_size, int *atype)
{
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    char *key;
    int n;

    n = (int)(long)va->priv;  //** HACKERY ** to get the attribute prefix length

    log_printf(15, "fullkey=%s va=%s\n", fullkey, va->attribute);

    if ((int)strlen(fullkey) > n) {  //** Normal attribute
        key = &(fullkey[n+1]);
        n = osf_get_attr(os, creds, fd, key, val, v_size, atype, NULL, NULL, 1);
        *atype |= OS_OBJECT_VIRTUAL_FLAG;
    } else {  //** No attribute specified so nothing to do
        *atype = OS_OBJECT_VIRTUAL_FLAG;
        osf_store_val(NULL, 0, val, v_size);
        n = 0;
    }

    return(n);
}


//***********************************************************************
// va_null_set_attr - Dummy routine since it can't be set
//***********************************************************************

int va_null_set_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *fd, char *key, void *val, int v_size, int *atype)
{
    *atype = OS_OBJECT_VIRTUAL_FLAG;
    return(-1);
}

//***********************************************************************
// va_null_get_link_attr - Routine for key's without links
//***********************************************************************

int va_null_get_link_attr(lio_os_virtual_attr_t *va, lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *fd, char *key, void **val, int *v_size, int *atype)
{
    *atype = OS_OBJECT_VIRTUAL_FLAG;
    osf_store_val(NULL, 0, val, v_size);
    return(0);
}

//***********************************************************************
//  osf_retrieve_lock - Returns the internal lock for the object
//***********************************************************************

apr_thread_mutex_t *osf_retrieve_lock(lio_object_service_fn_t *os, const char *path, int *table_slot)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    tbx_chksum_t cs;
    char  digest[OSF_LOCK_CHKSUM_SIZE];
    unsigned int *n;
    int nbytes, slot;
    tbx_tbuf_t tbuf;

    nbytes = strlen(path);
    tbx_tbuf_single(&tbuf, nbytes, (char *)path);
    tbx_chksum_set(&cs, OSF_LOCK_CHKSUM);
    tbx_chksum_add(&cs, nbytes, &tbuf, 0);
    tbx_chksum_get(&cs, CHKSUM_DIGEST_BIN, digest);

    n = (unsigned int *)(&digest[OSF_LOCK_CHKSUM_SIZE-sizeof(unsigned int)]);
    slot = (*n) % osf->internal_lock_size;
    log_printf(15, "n=%u internal_lock_size=%d slot=%d path=!%s!\n", *n, osf->internal_lock_size, slot, path);
    tbx_log_flush();
    if (table_slot != NULL) *table_slot = slot;

    return(osf->internal_lock[slot]);
}

//***********************************************************************
// osf_internal_fd_lock - Locks the internal quick lock associated with the FD
//***********************************************************************

void osf_internal_fd_lock(lio_object_service_fn_t *os, osfile_fd_t *fd)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int s1, s2, s3;

    //** Do the initial lock
try_again:
    s1 = tbx_atomic_get(fd->ilock_obj);
    s2 = tbx_atomic_get(fd->ilock_rp);
    if (s1 == s2) {
        apr_thread_mutex_lock(osf->internal_lock[s1]);
    } else if (s1 < s2) {
        apr_thread_mutex_lock(osf->internal_lock[s1]);
        apr_thread_mutex_lock(osf->internal_lock[s2]);
    } else {
        apr_thread_mutex_lock(osf->internal_lock[s2]);
        apr_thread_mutex_lock(osf->internal_lock[s1]);
    }

    //** Verify the slot didn't change
    s3= tbx_atomic_get(fd->ilock_obj);
    if (s1 == s3) {
        s3= tbx_atomic_get(fd->ilock_rp);
        if (s2 == s3) {
            return;    //** No change so kick out
        }
    }

    //** IF we made it here we have to try again
    apr_thread_mutex_unlock(osf->internal_lock[s1]);
    if (s1 != s2) apr_thread_mutex_unlock(osf->internal_lock[s2]);
    goto try_again;

    return;
}

//***********************************************************************
// osf_internal_fd_unlock - Unlocks the internal quick lock associated with the FD
//***********************************************************************

void osf_internal_fd_unlock(lio_object_service_fn_t *os, osfile_fd_t *fd)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int s1, s2;

    s1 = tbx_atomic_get(fd->ilock_obj);
    s2 = tbx_atomic_get(fd->ilock_rp);
    apr_thread_mutex_unlock(osf->internal_lock[s1]);
    if (s1 != s2) apr_thread_mutex_unlock(osf->internal_lock[s2]);
}

//***********************************************************************
// osf_names_lock - Locks the names of a file so none can be added or removed until it's unlocked.  All the names
//     share a local inode, and it's kept when a file is converted to a hard link, so that's what picks the lock.
//     Returns the lock, with the file's local info in s, or NULL if it isn't there.
//     NOTE: Get this before any object locks.
//***********************************************************************

apr_thread_mutex_t *osf_names_lock(lio_object_service_fn_t *os, const char *fname, struct stat *s)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    apr_thread_mutex_t *lock;
    struct stat s2;

    while (lstat(fname, s) == 0) {
        lock = osf->names_lock[s->st_ino % osf->internal_lock_size];
        apr_thread_mutex_lock(lock);
        if ((lstat(fname, &s2) == 0) && (s2.st_ino == s->st_ino) && (s2.st_dev == s->st_dev)) {
            *s = s2;
            return(lock);
        }
        apr_thread_mutex_unlock(lock);  //** It was replaced or removed while we waited
    }

    return(NULL);
}

//***********************************************************************
// osf_store_attr - Stores the value in the attribute's file.  It's written next to the attribute first and then
//     renamed over it, so if it fails, like for a full disk, the attribute still has the value it had.  If append is
//     set the value is added to the end instead.
//     Returns 0 on success and 1 otherwise.
//     NOTE: The caller should hold the locks for the object.
//***********************************************************************

int osf_store_attr(lio_object_service_fn_t *os, const char *fname, const void *val, int v_size, int append)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    static tbx_atomic_int_t count = 0;
    char rpath[OS_PATH_MAX], tname[OS_PATH_MAX];
    const char *dest, *slash;
    struct stat s;
    FILE *fd;
    int err, eno, exists, in_place;

    //** An attribute linked to another one is changed there, so the link has to stay
    dest = fname;
    in_place = append;
    exists = (lstat(fname, &s) == 0);
    if (exists && S_ISLNK(s.st_mode)) {
        if (realpath(fname, rpath) != NULL) {
            dest = rpath;
        } else {
            in_place = 1;  //** The target doesn't exist yet so opening the link makes it
        }
        exists = (stat(fname, &s) == 0);
    }

    //** No object or attribute listing shows names with the prefix, and the prefix twice can't be an object's attributes
    tname[0] = '\0';
    slash = strrchr(dest, '/');
    if ((!in_place) && (slash)) {
        if (snprintf(tname, OS_PATH_MAX, "%.*s/" FILE_ATTR_PREFIX FILE_ATTR_PREFIX "set-" AIT, (int)(slash - dest), dest, tbx_atomic_inc(count)) >= OS_PATH_MAX) tname[0] = '\0';
    }

    err = 0;
    eno = 0;
    fd = tbx_io_fopen((tname[0]) ? tname : dest, (append) ? "a" : "w");
    if (fd == NULL) {
        eno = errno;
        err = 1;
    } else {
        if ((v_size > 0) && (tbx_io_fwrite(val, v_size, 1, fd) != 1)) { eno = errno; err = 1; }
        if (tbx_io_fclose(fd) != 0) { if (!err) eno = errno; err = 1; }

        if (tname[0]) {
            if ((!err) && (tbx_io_rename(tname, dest) != 0)) { eno = errno; err = 1; }
            if (err) remove(tname);
        } else if ((err) && (append)) {  //** Drop the part that was added
            if (exists) {
                if (truncate(dest, s.st_size) != 0) log_printf(0, "ERROR: can't undo a failed append! fname=%s errno=%d\n", dest, errno);
            } else {
                remove(dest);
            }
        }
    }

    if (err) {
        log_printf(0, "ERROR storing attribute! fname=%s v_size=%d append=%d errno=%d\n", fname, v_size, append, eno);
        notify_printf(osf->olog, 1, NULL, "ERROR: OSF_STORE_ATTR failed fname=%s v_size=%d append=%d errno=%d\n", fname, v_size, append, eno);
    }

    return(err);
}

//***********************************************************************
// safe_remove - Does a simple check that the object to be removed
//     is not "/".
//***********************************************************************

int safe_remove(lio_object_service_fn_t *os, const char *path)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int err, eno;

    if (strlen(path) > SAFE_MIN_LEN) {
        err = remove(path);
        if (err == -1) {
            eno = errno;
            if (eno == ENOENT) { return(0); }  //**Object doesn't exist. Probably an attr removal that never existed
            notify_printf(osf->olog, 1, NULL, "ERROR: SAFE_REMOVE(%s) remove() errno=%d\n", path, eno);
            log_printf(0, " ERROR with remove()! path=%s errno=%d \n", path, eno);
            err = 1;
        }
        return(err);
    }

    notify_printf(osf->olog, 1, NULL, "ERROR: SAFE_REMOVE(%s) safe_len=%d\n", path, SAFE_MIN_LEN);
    log_printf(0, " ERROR with remove! path=%s safe_len=%d \n", path, SAFE_MIN_LEN);
    return(1234);
}

//***********************************************************************
// object_attr_dir - Returns the object attribute directory
//***********************************************************************

char *object_attr_dir(lio_object_service_fn_t *os, const char *prefix, const char *path, int ftype)
{
    char fname[OS_PATH_MAX];
    char *dir, *base;
    char *attr_dir = NULL;
    int n;

    if ((ftype & (OS_OBJECT_FILE_FLAG|OS_OBJECT_SYMLINK_FLAG|OS_OBJECT_FIFO_FLAG|OS_OBJECT_SOCKET_FLAG)) != 0) {
        tbx_stk_strncpy(fname, path, OS_PATH_MAX, OS_PATH_MAX);
        lio_os_path_split(fname, &dir, &base);
        n = strlen(dir);
        if (dir[n-1] == '/') dir[n-1] = 0; //** Peel off a trialing /
        snprintf(fname, OS_PATH_MAX, "%s%s/%s/%s%s", prefix, dir, FILE_ATTR_PREFIX, FILE_ATTR_PREFIX, base);
        attr_dir = tbx_stk_strdup(fname);
        tbx_free(dir);
        tbx_free(base);
    } else if (ftype == OS_OBJECT_DIR_FLAG) {
        snprintf(fname, OS_PATH_MAX, "%s%s/%s", prefix, path, FILE_ATTR_PREFIX);
        attr_dir = tbx_stk_strdup(fname);
    }

    return(attr_dir);
}

//***********************************************************************
// osf_is_dir_empty - Returns if the directory is empty
//***********************************************************************

int osf_is_dir_empty(char *path)
{
    DIR *d;
    struct dirent *entry;

    int empty = 1;

    d = tbx_io_opendir(path);
    if (d == NULL) return(1);

    errno = 0;
    while ((empty == 1) && ((entry = tbx_io_readdir(d)) != NULL)) {
        if ( ! ((strcmp(entry->d_name, FILE_ATTR_PREFIX) == 0) ||
            (strcmp(entry->d_name, ".") == 0) || (strcmp(entry->d_name, "..") == 0)) ) {
            empty = 0;
            break;
        }
        errno = 0;
    }

    if (errno != 0) empty = 0;  //** Got a readdir error

    if (empty == 0) { log_printf(15, "path=%s found entry=%s\n", path, entry->d_name); }
    tbx_io_closedir(d);

    return(empty);
}
//***********************************************************************
// osf_is_empty - Returns if the directory is empty
//***********************************************************************

int osf_is_empty(char *path)
{
    int ftype;

    ftype = lio_os_local_filetype(path);
    if (ftype == OS_OBJECT_FILE_FLAG) {  //** Simple file
        return(1);
    } else if (ftype == OS_OBJECT_DIR_FLAG) { //** Directory
        return(osf_is_dir_empty(path));
    }

    return(0);
}

//***********************************************************************

char *my_readdir(osf_dir_t *d)
{
    char *fname;

    if (d->type == 0) {
        if (d->d == NULL) return(NULL);
        d->entry = tbx_io_readdir(d->d);
        if (d->entry == NULL) return(NULL);
        fname = &(d->entry->d_name[0]);
        return(fname);
    }

    if (d->slot < 1) {
        d->slot++;
        return(d->frag);
    }
    return(NULL);
}

//***********************************************************************

osf_dir_t *my_opendir(char *fullname, char *frag)
{
    osf_dir_t *d;

    tbx_type_malloc_clear(d, osf_dir_t, 1);

    if (frag == NULL) {
        d->type = 0;
        d->d = tbx_io_opendir(fullname);
    } else {
        d->type = 1;
        d->frag = frag;
        d->slot = 0;
    }

    return(d);
}

//***********************************************************************

void my_closedir(osf_dir_t *d)
{
    if (d->type == 0) {
        if (d->d) tbx_io_closedir(d->d);
    }

    tbx_free(d);
}

//***********************************************************************

long my_telldir(osf_dir_t *d)
{
    if (d->type == 0) {
        return((d->d) ? tbx_io_telldir(d->d) : 0);
    }

    return(d->slot);
}

//***********************************************************************

void my_seekdir(osf_dir_t *d, long offset)
{
    if (d->type == 0) {
        if (d->d) tbx_io_seekdir(d->d, offset);
    } else {
        d->slot = offset;
    }
}

//***********************************************************************
// osf_next_object - Returns the iterators next object
//***********************************************************************

int osf_next_object(osf_object_iter_t *it, char **myfname, int *prefix_len, int *dir_change)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)it->os->priv;
    int i, rmatch, tweak, do_recurse, can_access;
    struct stat link_stat, object_stat;
    ino_t *ino_sys;
    osf_obj_level_t *itl;
    osf_obj_level_t *it_top = NULL;
    char fname[2*OS_PATH_MAX];
    char fullname[2*OS_PATH_MAX];
    char rp[2*OS_PATH_MAX];
    char *obj_fixed = NULL;

    *dir_change = 0;
    *prefix_len = 0;
    if (it->finished == 1) {
        *myfname = NULL;
        it->realpath = NULL;
        return(0);
    }

    //** Check if we have a fixed object regex.  If so it's handled directly via strcmp()
    if (it->object_regex != NULL) {
        if (it->object_regex->regex_entry->fixed == 1) obj_fixed = it->object_regex->regex_entry->expression;
    }

    //** Check if we have a prefix path of '/'.  If so make a fake itl level
    tweak = 0;
    if (it->table->n == 0) {
        *prefix_len = 1;
        if (tbx_stack_count(it->recurse_stack) == 0) {  //**Make a fake level to get things going
            tbx_type_malloc_clear(itl, osf_obj_level_t, 1);
            strncpy(itl->path, "/", OS_PATH_MAX);
            strncpy(itl->realpath, "/", OS_PATH_MAX);
            itl->d = my_opendir(osf->file_path, NULL);
            itl->curr_pos = my_telldir(itl->d);
            itl->firstpass = 1;
            tbx_stack_push(it->recurse_stack, itl);
        }
    }
    it_top = (it->table->n > 0) ? &(it->level_info[it->table->n-1]) : NULL;
    if ((it->table->n == 1) && (it_top->fragment != NULL)) {
        tweak = it_top->fixed_prefix;
        if (tweak > 0) tweak += 2;
    }

    if (it_top != NULL) {
        log_printf(15, "top_level=%d it_top->fragment=%s it_top->path=%s tweak=%d\n", it->table->n-1, it_top->fragment, it_top->path, tweak);
    }

    do {
        if (it->curr_level >= it->table->n) {
            itl = (osf_obj_level_t *)tbx_stack_pop(it->recurse_stack);
        } else {
            itl = &(it->level_info[it->curr_level]);
        }

        log_printf(15, "curr_level=%d table->n=%d path=%s\n", it->curr_level, it->table->n, itl->path);

        while ((itl->entry = my_readdir(itl->d)) != NULL) {
            itl->prev_pos = itl->curr_pos;
            itl->curr_pos = my_telldir(itl->d);

            i = ((it->curr_level >= it->table->n) || (itl->fragment != NULL)) ? 0 : regexec(itl->preg, itl->entry, 0, NULL, 0);
            if (i == 0) {
                if ((strncmp(itl->entry, FILE_ATTR_PREFIX, FILE_ATTR_PREFIX_LEN) == 0) ||
                        (strcmp(itl->entry, ".") == 0) || (strcmp(itl->entry, "..") == 0)) i = 1;
            }
            if (i == 0) { //** Regex match
                snprintf(fname, sizeof(fname), "%s/%s", itl->path, itl->entry);
                snprintf(fullname, sizeof(fullname), "%s%s", osf->file_path, fname);

                i = os_local_filetype_stat(fullname, &link_stat, &object_stat);
                if ((i & OS_OBJECT_SYMLINK_FLAG) || (strchr(itl->entry, '/'))) {
                     if (_osf_realpath(it->os, fname, rp, 1) == NULL) continue;  //** The directory just got moved or removed
                } else {
                    snprintf(rp, sizeof(rp), "%s/%s", itl->realpath, itl->entry);
                }
                log_printf(15, "POSSIBLE MATCH level=%d table->n=%d fname=%s max_level=%d\n", it->curr_level, it->table->n, fname, it->max_level);

                can_access = osaz_object_access(osf->osaz, it->creds, &(it->ug), rp, OS_MODE_READ_IMMEDIATE);
                if (can_access > 0) { //** See if I can access it
                    if (it->curr_level < it->max_level) {     //** Cap the recurse depth
                        if (it->curr_level < it->table->n-1) { //** Still on the static table
                            if ((i & OS_OBJECT_DIR_FLAG) && (can_access == 2)) {  //*  Skip normal files since we still have static levels left
                                it->curr_level++;  //** Move to the next level
                                itl = &(it->level_info[it->curr_level]);

                                //** Initialize the level for use
                                tbx_stk_strncpy(itl->path, fname, OS_PATH_MAX, OS_PATH_MAX);
                                tbx_stk_strncpy(itl->realpath, rp, OS_PATH_MAX, OS_PATH_MAX);
                                itl->d = my_opendir(fullname, itl->fragment);
                            }
                        } else { //** Off the static table or on the last level.  From here on all hits are matches. Just have to check ftype
                            log_printf(15, " ftype=%d object_types=%d firstpass=%d\n", i, it->object_types, itl->firstpass);
                            do_recurse = 1;
                            if (i & OS_OBJECT_SYMLINK_FLAG) {  //** Check if we follow symlinks
                                if ((it->object_types & OS_OBJECT_FOLLOW_SYMLINK_FLAG) == 0) {
                                    if ((it->table->n-1) <= it->curr_level) do_recurse = 0;  //** Off the static level and hit a symlink so ignore it.
                                } else {  //** Check if we have a symlink loop
                                    if (apr_hash_get(it->symlink_loop, &link_stat.st_ino, sizeof(ino_t)) != NULL) {
                                        log_printf(15, "Already been here via symlink so pruning\n");
                                        if (itl->firstpass == 1) i = 0;   //** Already been here so don't print and prune the branch
                                    } else {  //** First time so add it for tracking
                                        tbx_type_malloc(ino_sys, ino_t, 1);
                                        *ino_sys = link_stat.st_ino;
                                        apr_hash_set(it->symlink_loop, ino_sys, sizeof(ino_t), "dummy");
                                    }
                                }
                            }

                            //** See if we have a match: either it's a file or a symlink to a file or dir we don't recurse into or we explicitly skip it
                            if ((i & it->skip_object_types) && ((it->table->n-1) <= it->curr_level)) {  //* We skip it if off the fixed list
                                ;   //** Nothing to do
                            } else if ((i & (OS_OBJECT_FILE_FLAG|OS_OBJECT_FIFO_FLAG|OS_OBJECT_SOCKET_FLAG)) || ((i & OS_OBJECT_DIR_FLAG) && (do_recurse == 0)) || (can_access == 1)) {
                                if ((i & it->object_types) > 0) {
                                    rmatch = (it->object_regex == NULL) ? 0 : ((obj_fixed != NULL) ? strcmp(itl->entry, obj_fixed) : regexec(it->object_preg, itl->entry, 0, NULL, 0));
                                    if (rmatch == 0) { //** IF a match return
                                        *myfname=tbx_stk_strdup(fname);
                                        tbx_stk_strncpy(it->rp, rp, OS_PATH_MAX, OS_PATH_MAX); it->realpath = it->rp;
                                        if (*prefix_len == 0) {
                                            *prefix_len = (it_top != NULL) ? strlen(it_top->path) : 0;
                                            if (*prefix_len == 0) *prefix_len = tweak;
                                        }
                                        log_printf(15, "MATCH=%s prefix=%d\n", fname, *prefix_len);
                                        if ((strcmp(itl->path, it->prev_match) != 0)) *dir_change = 1;
                                        tbx_stk_strncpy(it->prev_match, itl->path, OS_PATH_MAX, OS_PATH_MAX);
                                        if (it->curr_level >= it->table->n) tbx_stack_push(it->recurse_stack, itl);  //** Off the static table
                                        return(i);
                                    }
                                }
                            } else if ((i & OS_OBJECT_DIR_FLAG) && (do_recurse == 1)) {  //** It's a dir or a symlink that should be checked
                                if (itl->firstpass == 1) { //** 1st pass so store the pos and recurse
                                    itl->firstpass = 0;              //** Flag it as already processed
                                    my_seekdir(itl->d, itl->prev_pos);  //** Move the dirp back one slot

                                    if (it->curr_level >= it->table->n) tbx_stack_push(it->recurse_stack, itl);  //** Off the static table

                                    it->curr_level++;  //** Move to the next level which is *always* off the static table

                                    //** Make a new level and initialize it for use
                                    if (it->curr_level < it->max_level) {
                                        tbx_type_malloc_clear(itl, osf_obj_level_t, 1);
                                        tbx_stk_strncpy(itl->realpath, rp, OS_PATH_MAX, OS_PATH_MAX);
                                        tbx_stk_strncpy(itl->path, fname, OS_PATH_MAX, OS_PATH_MAX);
                                        itl->d = my_opendir(fullname, itl->fragment);
                                        itl->curr_pos = my_telldir(itl->d);
                                        itl->firstpass = 1;
                                    } else {                //** Hit max recursion
                                        it->curr_level--;
                                        if (it->curr_level >= it->table->n) tbx_stack_pop(it->recurse_stack);
                                    }
                                } else {  //** Already been here so just return the name
                                    itl->firstpass = 1;        //** Set up for the next dir
                                    if ((i & it->object_types) > 0) {
                                        rmatch = (it->object_regex == NULL) ? 0 : ((obj_fixed != NULL) ? strcmp(itl->entry, obj_fixed) : regexec(it->object_preg, itl->entry, 0, NULL, 0));
                                        if (rmatch == 0) { //** IF a match return
                                            if (*prefix_len == 0) {
                                                *prefix_len = strlen(it_top->path);
                                                *prefix_len = (it_top != NULL) ? strlen(it_top->path) : 0;
                                                if (*prefix_len == 0) *prefix_len = tweak;
                                            }
                                            *myfname=tbx_stk_strdup(fname);
                                            tbx_stk_strncpy(it->rp, rp, OS_PATH_MAX, OS_PATH_MAX); it->realpath = it->rp;
                                            log_printf(15, "MATCH=%s prefix=%d\n", fname, *prefix_len);
                                            if ((strcmp(itl->path, it->prev_match) != 0)) *dir_change = 1;
                                            tbx_stk_strncpy(it->prev_match, itl->path, OS_PATH_MAX, OS_PATH_MAX);
                                            if (it->curr_level >= it->table->n) tbx_stack_push(it->recurse_stack, itl);  //** Off the static table
                                            return(i);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }  //** end osaz
            }
        }


        log_printf(15, "DROPPING from level=%d table->n=%d fname=%s max_level=%d\n", it->curr_level, it->table->n, itl->path, it->max_level);

        my_closedir(itl->d);
        itl->d = NULL;
        if (it->curr_level >= it->table->n) tbx_free(itl);
        it->curr_level--;
    } while (it->curr_level >= 0);

    it->finished = 1;

    *myfname = NULL;
    it->realpath = NULL;
    return(0);
}

//***********************************************************************
// piter_fname_put - Puts a block of fnames on the que_fname.  If the que
//    refuses it because the iterator is being destroyed the names in it
//    are freed.
//***********************************************************************

static void piter_fname_put(piter_t *pi, piq_fname_t *pf)
{
    int i;

    if (tbx_que_put(pi->que_fname, pf, TBX_QUE_BLOCK) == 0) return;

    for (i=0; pf[i].fname; i++) {
        tbx_free(pf[i].fname);
        tbx_free(pf[i].realpath);
    }
}

//***********************************************************************
// piter_fname_thread - Thread that handles the parallel fname fetching.
//    This thread serially walks the file system just fetching dentries
//    and placing them on the que_fname iterator que. It does this in blocks
//    of n_piter_fname_size
//***********************************************************************

void *piter_fname_thread(apr_thread_t *th, void *arg)
{
    osf_object_iter_t *it = (osf_object_iter_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)it->os->priv;
    piter_t *pi = it->piter;
    piq_fname_t *pf;
    char *fname;
    int slot, ftype, prefix_len, dir_change, n;

    tbx_type_malloc_clear(pf, piq_fname_t, osf->n_piter_fname_size+1);
    n = sizeof(piq_fname_t)*(osf->n_piter_fname_size+1);

    slot = 0;
    while ((ftype = osf_next_object(it, &fname, &prefix_len, &dir_change)) > 0) {
        if (((dir_change) && (slot>0)) || (slot >= osf->n_piter_fname_size)) {
            pf[slot].fname = NULL;
            piter_fname_put(pi, pf);
            slot = 0;
            bzero(pf, n);  //** Make sure and blank the data

            if (tbx_atomic_get(pi->abort) > 0) {  //** See if we got an abort
                tbx_free(fname);  //** Cleanup this since we going to kick out
                goto kickout;
            }
        }

        //** Store the next entry
        pf[slot].ftype = ftype;
        pf[slot].prefix_len = prefix_len;
        pf[slot].fname = fname;
        pf[slot].realpath = tbx_stk_strdup(it->realpath);
        slot++;
    }

kickout:
    if (slot > 0) {  //** Flush the last entry
        pf[slot].fname = NULL;
        piter_fname_put(pi, pf);
    }

    //** Now dump the terminators for each of the worker threads.  If the que refuses them the workers get TBX_QUE_FINISHED instead
    pf[0].fname = NULL;
    for (slot=0; slot < osf->n_piter_threads; slot++) {
        tbx_que_put(pi->que_fname, pf, TBX_QUE_BLOCK);
    }

    //** Now we can clean up and exit
    tbx_free(pf);

    apr_thread_exit(th, 0);
    return(NULL);
}


//***********************************************************************
// attr_list_is_special - Check if any attribute in the list is special
//     and if so return 1 otherwise 0.
//***********************************************************************

int attr_list_is_special(lio_object_service_fn_t *os, char **key, int n_keys)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int i, n;
    tbx_list_iter_t it;
    lio_os_virtual_attr_t *va;
    char *ca;

    for (i=0; i<n_keys; i++) {
        //** Do a Virtual Attr check
        //** Check the prefix VA's first
        va = NULL;
        it = tbx_list_iter_search(osf->vattr_prefix, key[i], -1);
        tbx_list_next(&it, (tbx_list_key_t **)&ca, (tbx_list_data_t **)&va);
        if (va != NULL) {
            n = (int)(long)va->priv;  //*** HACKERY **** to get the attribute length
            if (strncmp(key[i], va->attribute, n) == 0) {  //** Prefix matches
                return(1);
            }
        }

        //** Now check the normal VA's
        va = apr_hash_get(osf->vattr_hash, key[i], APR_HASH_KEY_STRING);
        if (va != NULL)  return(1);
    }

    return(0);
}

//***********************************************************************
// fast_get_attr - Optimized get_attr. It assumes no special files or symlinked objects or attrs
//***********************************************************************

int fast_get_attr(lio_object_service_fn_t *os, osfile_fd_t *ofd, char *attr, void **val, int *v_size)
{
    FILE *fd;
    char *ca;
    char fname[OS_PATH_MAX];
    int n, bsize, err;

    err = 0;

    fd = NULL;
    if (osf_attr_key_ok(attr)) {
        snprintf(fname, OS_PATH_MAX, "%s/%s", ofd->attr_dir, attr);
        fd = tbx_io_fopen(fname, "r");
    }
    if (fd == NULL) {
        if (*v_size < 0) *val = NULL;
        *v_size = -1;
        return(1);
    }

    if (*v_size < 0) { //** Need to determine the size
        tbx_io_fseek(fd, 0L, SEEK_END);
        n = tbx_io_ftell(fd);
        tbx_io_fseek(fd, 0L, SEEK_SET);
        if (n < 1) {    //** Either have an error (-1) or an empty file (0)
           *v_size = 0;
            *val = NULL;
            tbx_io_fclose(fd);
            return((n<0) ? 1 : 0);
        } else {
            *v_size = (n > (-*v_size)) ? -*v_size : n;
            bsize = *v_size + 1;
            log_printf(15, " adjusting v_size=%d n=%d\n", *v_size, n);
            tbx_type_malloc(*val, char, bsize);
         }
    } else {
        bsize = *v_size;
    }

    *v_size = tbx_io_fread(*val, 1, *v_size, fd);
    if (bsize > *v_size) {
        ca = (char *)(*val);    //** Add a NULL terminator in case it may be a string
        ca[*v_size] = 0;
    }

    tbx_io_fclose(fd);

    return(err);
}

//***********************************************************************

gop_op_status_t my_osf_get_multiple_attr_fn(void *arg, int id)
{
    osfile_attr_op_t *op = (osfile_attr_op_t *)arg;
    int err, i;
    gop_op_status_t status;

    status = gop_success_status;

    err = 0;
    for (i=0; i<op->n; i++) {
        err += fast_get_attr(op->os, op->fd, op->key[i], (void **)&(op->val[i]), &(op->v_size[i]));
    }

    if (err) status = gop_failure_status;
    return(status);
}

//***********************************************************************
// pattr_append - Adds an entry to the que_attr
//***********************************************************************

int pattr_append_optimized(osf_object_iter_t *it, piq_attr_t *pa, int *aslot, piq_fname_t *pf)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)it->os->priv;
    int v_size[it->n_list];
    void *value[it->n_list];
    osfile_attr_op_t aop;
    osfile_fd_t fd_manual;
    osfile_fd_t *fd;
    int slot = *aslot;
    int i, nbytes;

    nbytes = 0;
    memset(&fd_manual, 0, sizeof(fd_manual));
    fd_manual.object_name = pf->fname;
    fd_manual.opath = pf->fname;
    fd_manual.ftype = pf->ftype;
    fd_manual.attr_dir = object_attr_dir(it->os, osf->file_path, fd_manual.object_name, fd_manual.ftype);
    fd = &fd_manual;
    aop.os = it->os;
    aop.creds = it->creds;
    aop.fd = fd;
    aop.key = it->key;
    aop.ug = &(it->ug);
    aop.realpath = pf->realpath;

    aop.val = value;
    aop.v_size = v_size;
    memcpy(v_size, it->v_size_user, sizeof(int)*it->n_list);
    aop.n = it->n_list;
    my_osf_get_multiple_attr_fn(&aop, 0);

    //** Dump the info into the slot
    pa[slot].len = pf->ftype; slot++;
    pa[slot].len = pf->prefix_len; pa[slot].value = (void *)pf->fname; slot++;

    for (i=0; i<it->n_list; i++) {
        pa[slot].len = v_size[i];
        pa[slot].value = value[i];
        value[i] = NULL;
        nbytes += v_size[i];
        slot++;
    }

    *aslot = slot;

    if (fd_manual.attr_dir) tbx_free(fd_manual.attr_dir);
    if (pf->realpath) tbx_free(pf->realpath);  //** Cleanup the realpath

    return(nbytes);
}

//***********************************************************************
// pattr_append - Adds an entry to the que_attr
//***********************************************************************

int pattr_append_general(osf_object_iter_t *it, piq_attr_t *pa, int *aslot, piq_fname_t *pf)
{
    int v_size[it->n_list];
    void *value[it->n_list];
    osfile_open_op_t op;
    osfile_attr_op_t aop;
    osfile_fd_t *fd;
    gop_op_status_t status;
    int slot = *aslot;
    int i, nbytes;

    nbytes = 0;

    //** Open the file and make the attr iterator
    op.os = it->os;
    op.creds = it->creds;
    op.path = tbx_stk_strdup(pf->fname);
    op.fd = &fd;
    op.mode = OS_MODE_READ_IMMEDIATE;
    op.id = NULL;
    op.max_wait = 0;
    op.uuid = 0;
    op.ug = &(it->ug);
    op.realpath = pf->realpath;
    tbx_random_get_bytes(&(op.uuid), sizeof(op.uuid));
    status = osfile_open_object_fn(&op, 0);
    if (status.op_status != OP_STATE_SUCCESS) return(0);

    aop.os = it->os;
    aop.creds = it->creds;
    aop.fd = fd;
    aop.key = it->key;
    aop.ug = &(it->ug);
    aop.realpath = pf->realpath;

    aop.val = value;
    aop.v_size = v_size;
    memcpy(v_size, it->v_size_user, sizeof(int)*it->n_list);
    aop.n = it->n_list;
    osf_get_multiple_attr_fn(&aop, 0);

    //** Dump the info into the slot
    pa[slot].len = pf->ftype; slot++;
    pa[slot].len = pf->prefix_len; pa[slot].value = (void *)pf->fname; slot++;

    for (i=0; i<it->n_list; i++) {
        pa[slot].len = v_size[i];
        pa[slot].value = value[i];
        value[i] = NULL;
        nbytes += v_size[i];
        slot++;
    }

    *aslot = slot;

    //**Close the file and iter
    op.os = it->os;
    op.cfd = fd;
    osfile_close_object_fn((void *)&op, 0);

    tbx_free(pf->realpath);  //** Cleanup the realpath

    return(nbytes);
}

//***********************************************************************
// piter_attr_thread - Thread that handles the parallel attribute iterator
//    When parallel iterators are enabled there are n_piter_threads,
//    each running this routine, fetching objects from que_fname and
//    and collecting the attributes for each and placing them on the output
//    que (que_attr) for osfile_next_object_parallel() to return to the application
//
//    The format is a collection of vlen, values with a specific format for each
//    object:
//        0: len=ftype, value=NULL
//        1: len=prefix_len, value=<fname>
//        2: len=<attr 1 len>, value=<attr 1 value>
//        ...
//***********************************************************************

void *piter_attr_thread(apr_thread_t *th, void *arg)
{
    osf_object_iter_t *it = (osf_object_iter_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)it->os->priv;
    piter_t *pi = it->piter;
    piq_fname_t *pf;
    piq_attr_t *pa;
    int n, i, aslot, nbytes, finished, active_count, used;
    int (*pattr_append)(osf_object_iter_t *it, piq_attr_t *pa, int *aslot, piq_fname_t *pf);

    pattr_append = (pi->optimized_enable) ? pattr_append_optimized : pattr_append_general;

    i = 0;
    tbx_type_malloc_clear(pf, piq_fname_t, osf->n_piter_fname_size+1);
    n = (it->n_list+2) * (osf->n_piter_que_attr + 1);
    tbx_type_malloc_clear(pa, piq_attr_t, n);

    aslot = 0; finished = 0; nbytes = 0; used = 0;
    while ((finished == 0) && (tbx_que_get(pi->que_fname, pf, TBX_QUE_BLOCK) == 0)) {  //** Check finished first so an abort doesn't drop a block
        if (pf[0].fname == NULL) break;  //** Got the sentinel

        for (i = 0; pf[i].fname; i++) {
            //** Add the entry
            nbytes += pattr_append(it, pa, &aslot, pf + i);
            used++;
            if ((nbytes > osf->n_piter_attr_size) || (used >= osf->n_piter_que_attr)) {  //** Dump it on the que if full
                pa[aslot].len = 0;
                tbx_que_put(pi->que_attr, pa, TBX_QUE_BLOCK);
                nbytes = 0;
                aslot = 0;
                used = 0;
                bzero(pa, n);
                finished = tbx_atomic_get(pi->abort); //** See if we kick out after processing the block
            }
        }
    }

    //** Dump any remaining objects on the que
    if (aslot > 0) {
        pa[aslot].len = 0;
        tbx_que_put(pi->que_attr, pa, TBX_QUE_BLOCK);
        nbytes = 0;
    }

    if (finished) { //** We got an early abort so go ahead and dump everything on the fname que
        while (tbx_que_get(pi->que_fname, pf, TBX_QUE_BLOCK) == 0) {
            if (pf[0].fname == NULL) break;  //** Got the sentinel

            for (i = 0; pf[i].fname; i++) {
                tbx_free(pf[i].fname);
                tbx_free(pf[i].realpath);
            }
        }
    }

    //** See if we throw the sentinel
    active_count = tbx_atomic_dec(pi->n_active);
    if (active_count == 0) {
        tbx_que_set_finished(pi->que_attr);
    }

    //** Cleanup and exit
    tbx_free(pa);
    tbx_free(pf);

    apr_thread_exit(th, 0);
    return(NULL);
}


//***********************************************************************
// osf_purge_dir - Removes all files from the path and will recursively
//     purge subdirs based o nteh recursion depth
//***********************************************************************

int osf_purge_dir(lio_object_service_fn_t *os, const char *path, int depth)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int ftype, err, err_cnt, eno;
    char fname[OS_PATH_MAX];
    DIR *d;
    struct dirent *entry;

    if (strlen(path) < SAFE_MIN_LEN) {
        notify_printf(osf->olog, 1, NULL, "ERROR: OSF_PURGE_DIR(%s) -- Looks like a bad path!!!!\n", path);
        log_printf(0, "ERROR: OSF_PURGE_DIR(%s) -- Looks like a bad path!!!!!!\n", path);
        return(1);
    }

    err = 0;
    err_cnt = 0;
    d = opendir(path);
    if (d == NULL) {
        eno = errno;
        notify_printf(osf->olog, 1, NULL, "ERROR: OSF_PURGE_DIR(%s) -- depth=%d opendir failed! errno=%d\n", path, depth, eno);
        log_printf(0, "ERROR: OSF_PURGE_DIR(%s) -- depth=%d opendir failed on errno=%d\n", path, depth, eno);
        return(1);
    }

    eno = 0;
    while (1) {
        //** readdir() only sets errno on an error.  The calls below can leave it set by things that are fine,
        //** like the stat() of a symlink that doesn't resolve here, so clear it each time and keep it at the end.
        errno = 0;
        entry = readdir(d);
        if (entry == NULL) {
            eno = errno;
            break;
        }

        if ((strcmp(".", entry->d_name) == 0) || (strcmp("..", entry->d_name) == 0)) continue;
        snprintf(fname, OS_PATH_MAX, "%s/%s", path, entry->d_name);
        ftype = lio_os_local_filetype(fname);
        if (ftype & (OS_OBJECT_FILE_FLAG|OS_OBJECT_SYMLINK_FLAG)) {
            err = safe_remove(os, fname);
            if (err != 0) {
                err_cnt++;
                notify_printf(osf->olog, 1, NULL, "ERROR: OSF_PURGE_DIR(%s) -- depth=%d safe_remove failed on fname=%s ftype=%d\n", path, depth, fname, ftype);
                log_printf(0, "ERROR: OSF_PURGE_DIR(%s) -- depth=%d safe_remove failed on fname=%s ftype=%d\n", path, depth, fname, ftype);
            }
        } else if (ftype & OS_OBJECT_DIR_FLAG) {
            if (depth > 0) {
                err_cnt += osf_purge_dir(os, fname, depth-1);
                err = safe_remove(os, fname);
                if (err != 0) {
                    err_cnt++;
                    notify_printf(osf->olog, 1, NULL, "ERROR: OSF_PURGE_DIR(%s) -- depth=%d safe_remove failed on dir=%s ftype=%d. Should be empty\n", path, depth, fname, ftype);
                    log_printf(0, "ERROR: OSF_PURGE_DIR(%s) -- depth=%d safe_remove failed on dir=%s ftype=%d. Should be empty\n", path, depth, fname, ftype);
                }
            }
        }
    }

    closedir(d);

    if (eno != 0) {
        err_cnt++;
        notify_printf(osf->olog, 1, NULL, "ERROR: OSF_PURGE_DIR(%s) -- depth=%d readdir failed errno=%d\n", path, depth, eno);
        log_printf(0, "ERROR: OSF_PURGE_DIR(%s) -- depth=%d readdir failed errno=%d\n", path, depth, eno);
    }
    return(err_cnt);
}

//***********************************************************************
// osfile_free_mk_mv_rm
//***********************************************************************

void osfile_free_mk_mv_rm(void *arg)
{
    osfile_mk_mv_rm_t *op = (osfile_mk_mv_rm_t *)arg;

    if (op->src_path != NULL) tbx_free(op->src_path);
    if (op->dest_path != NULL) tbx_free(op->dest_path);
    if (op->stash_path != NULL) tbx_free(op->stash_path);
    if (op->inode != NULL) tbx_free(op->inode);
    if (op->id != NULL) tbx_free(op->id);

    tbx_free(op);
}

//***********************************************************************
// osfile_free_realpath
//***********************************************************************

void osfile_free_realpath(void *arg)
{
    osfile_mk_mv_rm_t *op = (osfile_mk_mv_rm_t *)arg;

    if (op->src_path != NULL) tbx_free(op->src_path);
    if (op->id != NULL) tbx_free(op->id);

    tbx_free(op);
}

//***********************************************************************
// osf_object_exec_modify - Sets/clears the exec bit for the file
//***********************************************************************

int osf_object_exec_modify(lio_object_service_fn_t *os, char *path, int mode, int *ftype_new)
{
    int ftype, err;
    struct stat stat_obj, stat_link;

    ftype = os_local_filetype_stat(path, &stat_link, &stat_obj);

    log_printf(15, "ftype=%d path=%s\n", ftype, path);

    if (ftype & OS_OBJECT_DIR_FLAG) { //** It's a directory so nothing to do
        if (ftype_new) *ftype_new = ftype;
        return(0);
    }
    if (ftype == 0) return(1);  //** Doesn't exist

    //** If we made it here it's a normal file or a symlink to a file
    err = 0;
    if (ftype & OS_OBJECT_EXEC_FLAG) {
        if (mode == 0) {
            if (ftype_new) *ftype_new = ftype ^ OS_OBJECT_EXEC_FLAG;
            stat_obj.st_mode ^= S_IXUSR;
            err = chmod(path, stat_obj.st_mode);
        }
    } else if (mode == 1) {
        if (ftype_new) *ftype_new = ftype | OS_OBJECT_EXEC_FLAG;
        stat_obj.st_mode |= S_IXUSR;
        err = chmod(path, stat_obj.st_mode);
    }

    return(err);
}

//***********************************************************************
// osfile_object_exec_modify_fn - Sets/clears the exec bit for the file called via the GOP
//***********************************************************************

gop_op_status_t osfile_object_exec_modify_fn(void *arg, int id)
{
    osfile_mk_mv_rm_t *op = (osfile_mk_mv_rm_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    char fname[OS_PATH_MAX];
    char rp[OS_PATH_MAX];
    gop_op_status_t status;
    apr_thread_mutex_t *lock;
    ex_id_t ino;
    int ftype, ilen;
    char istr[64];

    //** Setting or clearing the exec bit changes the object so it takes write access
    if (osaz_object_access(osf->osaz, op->creds, NULL, _osf_realpath(op->os, op->src_path, rp, 1), OS_MODE_WRITE_IMMEDIATE) < 2)  return(gop_failure_status);
    snprintf(fname, OS_PATH_MAX, "%s%s", osf->file_path, op->src_path);

    lock = osf_retrieve_lock(op->os, rp, NULL);
    osf_obj_lock(lock);

    if (osf_object_exec_modify(op->os, fname, op->type, &ftype) == 0) {
        status = gop_success_status;

        //** Update the bit in the ilut if enabled
        if (osf->inode_ctx) {
            ilen = sizeof(istr);
            istr[0] = '\0';
            osf_get_inode(op->os, op->creds, rp, OS_OBJECT_FILE_FLAG, istr, &ilen);

            if (ilen > 0) {
                ino = OS_INODE_MISSING;
                if (sscanf(istr, XIDT, &ino) == 1) {  //** The read and write are done together so a merge update can't land in between
                    os_inode_set_ftype(osf->inode_ctx, osf->ilut, ino, ftype);
                }
            }
        }
    } else {
        status = gop_failure_status;
    }

    osf_obj_unlock(lock);

    return(status);
}

//***********************************************************************
// osfile_object_exec_modify - Sets/clears the exec bit
//***********************************************************************

gop_op_generic_t *osfile_object_exec_modify(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, int exec_mode)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_mk_mv_rm_t *op;

    tbx_type_malloc_clear(op, osfile_mk_mv_rm_t, 1);

    op->os = os;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(path);
    op->type = exec_mode;

    return(gop_tp_op_new(osf->tpc, NULL, osfile_object_exec_modify_fn, (void *)op, osfile_free_mk_mv_rm, 1));
}

//***********************************************************************
// osf_dir_remove - Removes the directory at the local path, if it's empty, and returns 0 or the errno.  If src isn't
//     NULL it's the local path of a directory that replaces it in one step.  Things can be made in it right up to the
//     rmdir() or rename(), which fails if there are any.  So nothing in it is touched and its attributes are just set
//     aside until it's gone.  If it isn't then they're put back.
//***********************************************************************

static int osf_dir_remove(lio_object_service_fn_t *os, const char *path, const char *src)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    char dpath[OS_PATH_MAX], fattr[OS_PATH_MAX], aside[OS_PATH_MAX], alink[OS_PATH_MAX];
    char *dir, *base;
    ex_id_t id;
    int n, eno, atype;

    //** A trailing slash would put the attributes in the directory itself if they're set aside next to it
    snprintf(dpath, sizeof(dpath), "%s", path);
    n = strlen(dpath);
    while ((n > 1) && (dpath[n-1] == '/')) dpath[--n] = '\0';

    if (n <= SAFE_MIN_LEN) {
        notify_printf(osf->olog, 1, NULL, "ERROR: OSF_DIR_REMOVE(%s) safe_len=%d\n", dpath, SAFE_MIN_LEN);
        return(EINVAL);
    }

    //** Set the attributes aside.  If it's on a shard this is just the symlink to them.
    id = 0;
    tbx_random_get_bytes(&id, sizeof(id));
    snprintf(fattr, sizeof(fattr), "%s/%s", dpath, FILE_ATTR_PREFIX);
    snprintf(aside, sizeof(aside), "%s/" FILE_ATTR_PREFIX "rmdir-" XIDT, osf->hardlink_path, id);
    eno = (rename(fattr, aside) == 0) ? 0 : errno;
    if (eno == EXDEV) {  //** It has to be on the same file system so put it next to the directory.  Listings skip it.
        lio_os_path_split(dpath, &dir, &base);
        snprintf(aside, sizeof(aside), "%s/" FILE_ATTR_PREFIX "rmdir-" XIDT, dir, id);
        tbx_free(dir);
        tbx_free(base);
        eno = (rename(fattr, aside) == 0) ? 0 : errno;
    }
    if (eno == ENOENT) {  //** It doesn't have any
        aside[0] = '\0';
    } else if (eno != 0) {
        notify_printf(osf->olog, 1, NULL, "ERROR: OSF_DIR_REMOVE(%s) -- can't set the attributes aside. errno=%d aside=%s\n", dpath, eno, aside);
        log_printf(0, "ERROR: can't set the attributes aside. path=%s errno=%d aside=%s\n", dpath, eno, aside);
        return(eno);
    }

    if (((src) ? rename(src, dpath) : rmdir(dpath)) != 0) {
        eno = errno;
        if (eno == EEXIST) eno = ENOTEMPTY;  //** Either can be used for a directory with something in it
        if ((aside[0] != '\0') && (rename(aside, fattr) != 0)) {
            notify_printf(osf->olog, 1, NULL, "ERROR: OSF_DIR_REMOVE(%s) -- can't put the attributes back! They're in %s errno=%d\n", dpath, aside, errno);
            log_printf(0, "ERROR: can't put the attributes back! path=%s They're in %s errno=%d\n", dpath, aside, errno);
        }
        notify_printf(osf->olog, 1, NULL, "ERROR: OSF_DIR_REMOVE(%s) -- can't remove it. src=%s errno=%d\n", dpath, (src) ? src : "", eno);
        log_printf(1, "ERROR: can't remove the directory. path=%s src=%s errno=%d\n", dpath, (src) ? src : "", eno);
        return(eno);
    }

    if (aside[0] == '\0') return(0);

    //** It's gone so now the attributes can be removed.  Any errors are logged, but the directory was removed.
    atype = lio_os_local_filetype(aside);
    if (atype & OS_OBJECT_SYMLINK_FLAG) {  //** They're on a shard
        n = readlink(aside, alink, sizeof(alink)-1);
        if (n == -1) {
            notify_printf(osf->olog, 1, NULL, "ERROR: OSF_DIR_REMOVE(%s) -- readlink error=%d aside=%s\n", dpath, errno, aside);
            log_printf(0, "ERROR: failed to remove the shard attr dir. path=%s aside=%s\n", dpath, aside);
        } else {
            alink[n] = '\0';
            osf_purge_dir(os, alink, 1);
            safe_remove(os, alink);
        }
    } else {
        osf_purge_dir(os, aside, 1);
    }
    safe_remove(os, aside);

    return(0);
}

//***********************************************************************
// osf_object_remove - Removes the current dir or object (non-recursive)
//***********************************************************************

int osf_object_remove(lio_object_service_fn_t *os, char *path, int ftype)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int atype, n, err_cnt;
    char *dir, *base, *hard_inode;
    struct stat s;
    char fattr[OS_PATH_MAX];
    char alink[OS_PATH_MAX];

    if (ftype <= 0) ftype = lio_os_local_filetype(path);
    hard_inode = NULL;
    err_cnt = 0;

    log_printf(15, "ftype=%d path=%s\n", ftype, path);

    //** It's a file or the proxy is missing so assume it's a file and remove the FA directoory
    if ((ftype & (OS_OBJECT_FILE_FLAG|OS_OBJECT_SYMLINK_FLAG|OS_OBJECT_HARDLINK_FLAG|OS_OBJECT_FIFO_FLAG|OS_OBJECT_SOCKET_FLAG)) || (ftype == 0)) {
        log_printf(15, "file or link removal\n");
        if (ftype & OS_OBJECT_HARDLINK_FLAG) {  //** If this is the last hardlink we need to remove the hardlink inode as well
            memset(&s, 0, sizeof(s));
            lstat(path, &s);   //** If it's a symlink we want the details on the link and NOT what it points to
            if (s.st_nlink == 2) { //** We remove it
                hard_inode = resolve_hardlink(os, path, 0);
            } else if (s.st_nlink == 1) { //** Remove fattr dir  since it's a symlink to a hardlink
                ftype ^= OS_OBJECT_HARDLINK_FLAG;
            }
        }

        remove(path);  //** Remove the file
        lio_os_path_split(path, &dir, &base);
        snprintf(fattr, OS_PATH_MAX, "%s/%s/%s%s", dir, FILE_ATTR_PREFIX, FILE_ATTR_PREFIX, base);
        if ((ftype & OS_OBJECT_HARDLINK_FLAG) == 0) {
            osf_purge_dir(os, fattr, 0);
        }
        err_cnt += safe_remove(os, fattr);
        tbx_free(dir);
        tbx_free(base);

        if (hard_inode != NULL) {  //** Remove the hard inode as well
            //** See if we have a sharded inode. If so we need to remove the shard hardlink
            lio_os_path_split(hard_inode, &dir, &base);
            snprintf(fattr, OS_PATH_MAX, "%s/%s/%s%s", dir, FILE_ATTR_PREFIX, FILE_ATTR_PREFIX, base);
            atype = lio_os_local_filetype(fattr);
            n = -1;
            if (atype & OS_OBJECT_SYMLINK_FLAG) { //** It's a symlink so get the link for removal
                alink[0] = '\0';
                n = tbx_io_readlink(fattr, alink, OS_PATH_MAX-1);
                if (n > 0) {
                    alink[n] = '\0';
                } else {
                    notify_printf(osf->olog, 1, NULL, "ERROR: OSF_REMOVE_OBJECT error reading hardlink attr dir readlink(%s)=%d ftype=%d path=%s\n", fattr, errno, ftype, path);
                    log_printf(0, "ERROR: hardlink readlink. fname=%s hard=%s errno=%d\n", path, hard_inode, errno);
                }
            }
            tbx_free(dir);
            tbx_free(base);

            err_cnt += osf_object_remove(os, hard_inode, 0);
            tbx_free(hard_inode);

            if (n > 0) { //** Remove the shard hardlink directory
                err_cnt += osf_purge_dir(os, alink, 0);
                err_cnt += safe_remove(os, alink);
            }
            return(err_cnt);
        }
    } else if (ftype & OS_OBJECT_DIR_FLAG) {  //** A directory
        err_cnt = osf_dir_remove(os, path, NULL);
    }

    return(err_cnt);
}

//***********************************************************************
// osf_get_inode - Get's the inode for the file
//   NOTE: No need to do any locking since aren't officially an open FD being tracked
//***********************************************************************

int osf_get_inode(lio_object_service_fn_t  *os, lio_creds_t *creds, const char *rpath, int ftype, char *inode, int *inode_len)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_fd_t fd;
    int n, atype;

    memset(&fd, 0, sizeof(fd));
    tbx_stk_strncpy(fd.realpath, rpath, sizeof(fd.realpath), sizeof(fd.realpath));
    fd.object_name = (char *)rpath;
    osf_retrieve_lock(os, rpath, &(fd.ilock_rp));
    fd.ilock_obj = fd.ilock_rp;
    fd.attr_dir = object_attr_dir(os, osf->file_path, rpath, ftype);
    fd.opath = (char *)rpath;
    fd.ftype = ftype;

    n = osf_get_attr(os, creds, &fd, "system.inode", (void **)&inode, inode_len, &atype, NULL, rpath, 1);
    if (fd.attr_dir) tbx_free(fd.attr_dir);

    return(n);
}

//***********************************************************************
// osfile_remove_object_fn - Removes an object.  On success the error code is how many names the object had, including
//     the one removed, so 1 means it was the last one and nothing else is using the data.  A 0 is from an LServer that
//     doesn't report it.  Removing something that isn't there is a failure.
//     If op->inode is set the object has to have it, since the name can be something else by now.  Otherwise it's ESTALE.
//***********************************************************************

gop_op_status_t osfile_remove_object_fn(void *arg, int id)
{
    osfile_mk_mv_rm_t *op = (osfile_mk_mv_rm_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    int ftype, inode_len, did_lock, names, err;
    char fname[OS_PATH_MAX];
    char rp[OS_PATH_MAX];
    char inode[64];
    gop_op_status_t status;
    apr_thread_mutex_t *lock, *nlock;
    struct stat s, s2;
    ex_id_t want, got;

    if (lio_os_removable_name(op->src_path) == 0) {
        notify_printf(osf->olog, 1, op->creds, "ERROR: REMOVE(%s) -- It isn't a name that can be removed\n", op->src_path);
        _op_set_status(status, OP_STATE_FAILURE, EINVAL);
        return(status);
    }

    snprintf(fname, OS_PATH_MAX, "%s%s", osf->file_path, op->src_path);

try_again:
    ftype = lio_os_local_filetype(fname);
    if (osaz_object_remove(osf->osaz, op->creds, NULL, _osf_realpath(op->os, op->src_path, rp, ((ftype&OS_OBJECT_SYMLINK_FLAG)?0:1) )) == 0) {
        _op_set_status(status, OP_STATE_FAILURE, (rp[0] == '\0') ? ENOENT : EACCES);  //** There's no realpath if the directory's missing
        return(status);
    }

    nlock = ((ftype == 0) || OSF_IS_REAL_DIR(ftype)) ? NULL : osf_names_lock(op->os, fname, &s);
    lock = osf_retrieve_lock(op->os, rp, NULL);
    osf_obj_lock(lock);

    //** It could have been linked, replaced or removed before we got the locks so see what it is now
    ftype = lio_os_local_filetype(fname);
    names = 1;
    if ((ftype != 0) && (!OSF_IS_REAL_DIR(ftype))) {
        if ((nlock == NULL) || (lstat(fname, &s2) != 0) || (s2.st_ino != s.st_ino) || (s2.st_dev != s.st_dev)) {
            osf_obj_unlock(lock);
            if (nlock) apr_thread_mutex_unlock(nlock);
            goto try_again;
        }
        if (s2.st_nlink > 1) names = s2.st_nlink - 1;  //** A hard linked file also has an entry in the hardlink directory
    }

    REBALANCE_LOCK(op->os, osf, rp, did_lock);

    memset(inode, 0, sizeof(inode)); inode[0] = '0'; inode_len = sizeof(inode) - 1;
    if (ftype != 0) osf_get_inode(op->os, op->creds, op->src_path, ftype, inode, &inode_len);

    if ((op->inode) && (ftype != 0)) {  //** See if it's still the same object.  It could even be a directory now
        want = got = 0;
        sscanf(op->inode, XIDT, &want);
        sscanf(inode, XIDT, &got);
        if (want != got) {
            osf_obj_unlock(lock);
            if (nlock) apr_thread_mutex_unlock(nlock);
            REBALANCE_UNLOCK(osf, did_lock);
            log_printf(1, "A different object has the name now fname=%s\n", op->src_path);
            _op_set_status(status, OP_STATE_FAILURE, ESTALE);
            return(status);
        }
    }

    if (ftype & (OS_OBJECT_FILE_FLAG|OS_OBJECT_SYMLINK_FLAG|OS_OBJECT_FIFO_FLAG|OS_OBJECT_SOCKET_FLAG)) {  //** Regular file so rm the attributes dir and the object
        log_printf(15, "Simple file removal: fname=%s\n", op->src_path);
        status = (osf_object_remove(op->os, fname, ftype) == 0) ? gop_success_status : gop_failure_status;
    } else {  //** Directory so make sure it's empty
        if (osf_is_empty(fname) != 1) {
            osf_obj_unlock(lock);
            if (nlock) apr_thread_mutex_unlock(nlock);
            REBALANCE_UNLOCK(osf, did_lock);
            notify_printf(osf->olog, 1, op->creds, "ERROR: REMOVE(%d, %s, UNKNOWN)  Oops! Trying to remove a non-empty dir!\n", ftype, op->src_path);
            _op_set_status(status, OP_STATE_FAILURE, (ftype == 0) ? ENOENT : ENOTEMPTY);
            return(status);
        }

        log_printf(15, "Remove an empty dir: fname=%s\n", op->src_path);

        //** It was empty.  If something's been made in it since then this fails and it's left alone
        err = osf_object_remove(op->os, fname, ftype);
        _op_set_status(status, (err == 0) ? OP_STATE_SUCCESS : OP_STATE_FAILURE, err);
    }

    char *etext = tbx_stk_escape_text(OS_FNAME_ESCAPE, '\\', ((ftype & OS_OBJECT_SYMLINK_FLAG) ? op->src_path : rp));
    if (status.op_status == OP_STATE_SUCCESS) {
        notify_printf(osf->olog, 1, op->creds, "REMOVE(%d, %s, %s)\n", ftype, etext, inode);
        if (osf->inode_ctx) osf_inode_ctx_remove(op->os, op->creds, rp, ftype, inode, inode_len);
    } else {
        notify_printf(osf->olog, 1, op->creds, "ERROR: REMOVE(%d, %s, %s)\n", ftype, etext, inode);
    }
    if (etext) tbx_free(etext);

    osf_obj_unlock(lock);
    if (nlock) apr_thread_mutex_unlock(nlock);
    REBALANCE_UNLOCK(osf, did_lock);

    if (status.op_status == OP_STATE_SUCCESS) status.error_code = names;
    return(status);
}

//***********************************************************************
// osfile_remove_object_inode - Makes a remove object operation where the object is only removed if it has the inode
//***********************************************************************

gop_op_generic_t *osfile_remove_object_inode(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, char *inode)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_mk_mv_rm_t *op;

    tbx_type_malloc_clear(op, osfile_mk_mv_rm_t, 1);

    op->os = os;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(path);
    op->inode = (inode) ? tbx_stk_strdup(inode) : NULL;

    return(gop_tp_op_new(osf->tpc, NULL, osfile_remove_object_fn, (void *)op, osfile_free_mk_mv_rm, 1));
}

//***********************************************************************
// osfile_remove_object - Makes a remove object operation
//***********************************************************************

gop_op_generic_t *osfile_remove_object(lio_object_service_fn_t *os, lio_creds_t *creds, char *path)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_mk_mv_rm_t *op;

    tbx_type_malloc_clear(op, osfile_mk_mv_rm_t, 1);

    op->os = os;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(path);

    return(gop_tp_op_new(osf->tpc, NULL, osfile_remove_object_fn, (void *)op, osfile_free_mk_mv_rm, 1));
}

//***********************************************************************
// osfile_remove_regex_fn - Does the actual bulk object removal
//***********************************************************************

gop_op_status_t osfile_remove_regex_fn(void *arg, int id)
{
    osfile_remove_regex_op_t *op = (osfile_remove_regex_op_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    osfile_mk_mv_rm_t rm_op;
    os_object_iter_t *it;
    int prefix_len, count;
    char *fname;
    char rp[OS_PATH_MAX];
    gop_op_status_t status, op_status;

    memset(&rm_op, 0, sizeof(rm_op));
    rm_op.os = op->os;
    rm_op.creds = op->creds;

    status = gop_success_status;

    it = osfile_create_object_iter(op->os, op->creds, op->rpath, op->object_regex, op->obj_types, NULL, op->recurse_depth, NULL, 0);

    count = 0;
    while (osfile_next_object(it, &fname, &prefix_len) > 0) {
        log_printf(15, "removing fname=%s\n", fname);
        if (osaz_object_remove(osf->osaz, op->creds, NULL, _osf_realpath(op->os, fname, rp, 1)) == 0) {
            status.op_status = OP_STATE_FAILURE;
            status.error_code++;
        } else {
            rm_op.src_path = fname;
            op_status = osfile_remove_object_fn(&rm_op, 0);
            if (op_status.op_status != OP_STATE_SUCCESS) {
                status.op_status = OP_STATE_FAILURE;
                status.error_code++;
            }
        }

        tbx_free(fname);

        count++;  //** Check for an abort
        if (count == 20) {
            count = 0;
            if (tbx_atomic_get(op->abort) != 0) {
                status.op_status = OP_STATE_FAILURE;
                break;
            }
        }
    }

    osfile_destroy_object_iter(it);

    return(status);
}

//***********************************************************************
// osfile_remove_regex_object - Does a bulk regex remove.
//     Each matching object is removed.  If the object is a directory
//     then the system will recursively remove it's contents up to the
//     recursion depth.  Setting recurse_depth=0 will only remove the dir
//     if it is empty.
//***********************************************************************


gop_op_generic_t *osfile_remove_regex_object(lio_object_service_fn_t *os, lio_creds_t *creds, lio_os_regex_table_t *path, lio_os_regex_table_t *object_regex, int obj_types, int recurse_depth)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_remove_regex_op_t *op;

    tbx_type_malloc_clear(op, osfile_remove_regex_op_t, 1);

    op->os = os;
    op->creds = creds;
    op->rpath = path;
    op->object_regex = object_regex;
    op->recurse_depth = recurse_depth;
    op->obj_types = obj_types;
    return(gop_tp_op_new(osf->tpc, NULL, osfile_remove_regex_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// osfile_abort_remove_regex_object_fn - Performs the actual open abort operation
//***********************************************************************

gop_op_status_t osfile_abort_remove_regex_object_fn(void *arg, int id)
{
    osfile_remove_regex_op_t *op = (osfile_remove_regex_op_t *)arg;

    tbx_atomic_set(op->abort, 1);

    return(gop_success_status);
}

//***********************************************************************
//  osfile_abort_remove_regex_object - Aborts an ongoing remove operation
//***********************************************************************

gop_op_generic_t *osfile_abort_remove_regex_object(lio_object_service_fn_t *os, gop_op_generic_t *gop)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    gop_thread_pool_op_t *tpop = gop_get_tp(gop);

    return(gop_tp_op_new(osf->tpc, NULL, osfile_abort_remove_regex_object_fn, tpop->arg, NULL, 1));
}

//***********************************************************************
// osfile_regex_object_set_multiple_attrs - Recursivley sets the fixed attibutes
//***********************************************************************

gop_op_status_t osfile_regex_object_set_multiple_attrs_fn(void *arg, int id)
{
    osfile_regex_object_attr_op_t *op = (osfile_regex_object_attr_op_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    os_object_iter_t *it;
    char *fname;
    char rp[OS_PATH_MAX];
    gop_op_status_t status, op_status;
    osfile_attr_op_t op_attr;
    osfile_fd_t *fd;
    osfile_open_op_t op_open;
    int prefix_len, count;

    memset(&op_attr, 0, sizeof(op_attr));
    op_attr.os = op->os;
    op_attr.creds = op->creds;
    op_attr.fd = NULL; //** filled in for each object
    op_attr.key = op->key;
    op_attr.val = op->val;
    op_attr.v_size = op->v_size;
    op_attr.n = op->n_keys;

    memset(&op_open, 0, sizeof(op_open));
    op_open.os = op->os;
    op_open.creds = op->creds;
    op_open.path = NULL;  //** Filled in for each open
    op_open.id = op->id;
    op_open.fd = &fd;
    op_open.mode = OS_MODE_READ_IMMEDIATE;
    op_open.id = NULL;
    op_open.uuid = 0;
    tbx_random_get_bytes(&(op_open.uuid), sizeof(op_open.uuid));
    op_open.max_wait = 0;

    status = gop_success_status;

    it = osfile_create_object_iter(op->os, op->creds, op->rpath, op->object_regex, op->object_types, NULL, op->recurse_depth, NULL, 0);
    count = 0;
    while (osfile_next_object(it, &fname, &prefix_len) > 0) {
        if (osaz_object_access(osf->osaz, op->creds, NULL, _osf_realpath(op->os, fname, rp, 1), OS_MODE_WRITE_IMMEDIATE) < 2) {
            status.op_status = OP_STATE_FAILURE;
            status.error_code += op->n_keys;
        } else {
            op_open.path = tbx_stk_strdup(fname);
            op_open.realpath = rp;
            op_status = osfile_open_object_fn(&op_open, 0);
            if (op_status.op_status != OP_STATE_SUCCESS) {
                status.op_status = OP_STATE_FAILURE;
                status.error_code += op->n_keys;
            } else {
                op_attr.fd = fd;
                op_status = osf_set_multiple_attr_fn(&op_attr, 0);
                if (op_status.op_status != OP_STATE_SUCCESS) {
                    status.op_status = OP_STATE_FAILURE;
                    status.error_code++;
                }

                op_open.cfd = fd;
                osfile_close_object_fn((void *)&op_open, 0);  //** Got to close it as well
            }
        }

        tbx_free(fname);

        count++;  //** Check for an abort
        if (count == 20) {
            count = 0;
            if (tbx_atomic_get(op->abort) != 0) {
                status.op_status = OP_STATE_FAILURE;
                break;
            }
        }

    }

    osfile_destroy_object_iter(it);

    return(status);
}

//***********************************************************************
// osfile_regex_object_set_multiple_attrs - Does a bulk regex change attr.
//     Each matching object's attr are changed.  If the object is a directory
//     then the system will recursively change it's contents up to the
//     recursion depth.
//***********************************************************************


gop_op_generic_t *osfile_regex_object_set_multiple_attrs(lio_object_service_fn_t *os, lio_creds_t *creds, char *id, lio_os_regex_table_t *path, lio_os_regex_table_t *object_regex, int object_types, int recurse_depth, char **key, void **val, int *v_size, int n_attrs)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_regex_object_attr_op_t *op;

    tbx_type_malloc_clear(op, osfile_regex_object_attr_op_t, 1);

    op->os = os;
    op->creds = creds;
    op->id = id;
    op->rpath = path;
    op->object_regex = object_regex;
    op->recurse_depth = recurse_depth;
    op->key = key;
    op->val = val;
    op->v_size = v_size;
    op->n_keys = n_attrs;
    op->object_types = object_types;
    op->abort = 0;

    return(gop_tp_op_new(osf->tpc, NULL, osfile_regex_object_set_multiple_attrs_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// osfile_abort_regex_object_set_multiple_attrs_fn - Performs the actual open abort operation
//***********************************************************************

gop_op_status_t osfile_abort_regex_object_set_multiple_attrs_fn(void *arg, int id)
{
    osfile_regex_object_attr_op_t *op = (osfile_regex_object_attr_op_t *)arg;

    tbx_atomic_set(op->abort, 1);

    return(gop_success_status);
}

//***********************************************************************
//  osfile_abort_regex_object_set_multiple_attrs - Aborts an ongoing remove operation
//***********************************************************************

gop_op_generic_t *osfile_abort_regex_object_set_multiple_attrs(lio_object_service_fn_t *os, gop_op_generic_t *gop)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    gop_thread_pool_op_t *tpop = gop_get_tp(gop);

    return(gop_tp_op_new(osf->tpc, NULL, osfile_abort_regex_object_set_multiple_attrs_fn, tpop->arg, NULL, 1));
}

//***********************************************************************
// osfile_exists_fn - Check for file type and if it exists
//***********************************************************************

gop_op_status_t osfile_exists_fn(void *arg, int id)
{
    osfile_mk_mv_rm_t *op = (osfile_mk_mv_rm_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    char fname[OS_PATH_MAX];
    char rp[OS_PATH_MAX];
    gop_op_status_t status = gop_success_status;

    if (osaz_object_access(osf->osaz, op->creds, NULL, _osf_realpath(op->os, op->src_path, rp, 1), OS_MODE_READ_IMMEDIATE) == 0)  return(gop_failure_status);

    snprintf(fname, OS_PATH_MAX, "%s%s", osf->file_path, op->src_path);
    status.error_code = lio_os_local_filetype(fname);
    log_printf(15, "fname=%s  ftype=%d\n", fname, status.error_code);
    if (status.error_code == 0) status.op_status = OP_STATE_FAILURE;

    return(status);
}

//***********************************************************************
//  osfile_exists - Returns the object type  and 0 if it doesn't exist
//***********************************************************************

gop_op_generic_t *osfile_exists(lio_object_service_fn_t *os, lio_creds_t *creds, char *path)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_mk_mv_rm_t *op;

    if (path == NULL) return(gop_dummy(gop_failure_status));

    tbx_type_malloc_clear(op, osfile_mk_mv_rm_t, 1);

    op->os = os;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(path);

    return(gop_tp_op_new(osf->tpc, NULL, osfile_exists_fn, (void *)op, osfile_free_mk_mv_rm, 1));
}

//***********************************************************************
// osfile_realpath_fn - Returns the realpath
//***********************************************************************

gop_op_status_t osfile_realpath_fn(void *arg, int id)
{
    osfile_mk_mv_rm_t *op = (osfile_mk_mv_rm_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    char rpath[OS_PATH_MAX];
    char *rp;
    gop_op_status_t status = gop_success_status;

    rp = _osf_realpath(op->os, op->src_path, rpath, 1);
    if (!rp) return(gop_failure_status);

    if (osaz_object_access(osf->osaz, op->creds, NULL, rp, OS_MODE_READ_IMMEDIATE) == 0)  return(gop_failure_status);

    tbx_stk_strncpy(op->dest_path, rp, OS_PATH_MAX, OS_PATH_MAX);   //** We're making an assumption here the dest_path is of size OS_PATH_MAX
    log_printf(15, "fname=%s  realpath=%s\n", op->src_path, op->dest_path);

    return(status);
}

//***********************************************************************
//  osfile_realpath - Returns the realpath
//      NOTE: Assumes realpath is large enough to store the real path.
//***********************************************************************

gop_op_generic_t *osfile_realpath(lio_object_service_fn_t *os, lio_creds_t *creds, const char *path, char *realpath)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_mk_mv_rm_t *op;

    if (path == NULL) return(gop_dummy(gop_failure_status));

    tbx_type_malloc_clear(op, osfile_mk_mv_rm_t, 1);

    op->os = os;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(path);
    op->dest_path = realpath;   //** Assumes realpath is OS_PATH_MAX and can safely store the RP

    return(gop_tp_op_new(osf->tpc, NULL, osfile_realpath_fn, (void *)op, osfile_free_realpath, 1));
}



//***********************************************************************
// osfile_create_object_fn - Does the actual object creation
//***********************************************************************

gop_op_status_t osfile_create_object_fn(void *arg, int id)
{
    osfile_mk_mv_rm_t *op = (osfile_mk_mv_rm_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    int fd;
    ex_id_t xid;
    int err, mod, part, err_cnt, eno;
    int m_key_max = 20;
    dev_t dev = 0;
    char *dir, *base;
    char *etext1, *etext2;
    char fname[OS_PATH_MAX];
    char fattr[2*OS_PATH_MAX];
    char sattr[OS_PATH_MAX];
    char rpath[OS_PATH_MAX];
    char *mkey[m_key_max];
    void *mval[m_key_max];
    int mv_size[m_key_max];
    int did_lock;
    apr_thread_mutex_t *lock = NULL;
    gop_op_status_t status, op_status;
    osfile_attr_op_t op_attr;
    osfile_open_op_t op_open;
    osfile_fd_t *osfd;

    did_lock = 0;
    err_cnt = 0;
    status = gop_failure_status;

    if (osaz_object_create(osf->osaz, op->creds, NULL, _osf_realpath(op->os, op->src_path, rpath, 0)) == 0)  return(gop_failure_status);

    etext1 = tbx_stk_escape_text(OS_FNAME_ESCAPE, '\\', rpath);
    etext2 = tbx_stk_escape_text(OS_FNAME_ESCAPE, '\\', op->src_path);

    snprintf(fname, OS_PATH_MAX, "%s%s", osf->file_path, op->src_path);

    log_printf(15, "base=%s src=%s fname=%s mode=%x\n", osf->file_path, op->src_path, fname, op->type);

    if (op->no_lock == 0) {
        lock = osf_retrieve_lock(op->os, rpath, NULL);
        osf_obj_lock(lock);
        REBALANCE_LOCK(op->os, osf, rpath, did_lock);
    }

    if (op->type & (OS_OBJECT_FILE_FLAG|OS_OBJECT_SOCKET_FLAG|OS_OBJECT_FIFO_FLAG)) {
        if (op->type & (OS_OBJECT_SOCKET_FLAG|OS_OBJECT_FIFO_FLAG)) {
            if (op->type & OS_OBJECT_SOCKET_FLAG) {
                err = tbx_io_mknod(fname, S_IFSOCK|S_IRUSR|S_IWUSR|S_IRGRP|S_IROTH, dev);  //** For sockets we just set the flag that it's a socket. It's up to the higher level routines to make it work
            } else {
                err = tbx_io_mknod(fname, S_IFIFO|S_IRUSR|S_IWUSR|S_IRGRP|S_IROTH, dev);  //** For FIFOs we just set the flag that it's a FIFO. It's up to the higher level routines to make it work
            }
            if (err == -1) {
                if (op->no_lock == 0) { REBALANCE_UNLOCK(osf, did_lock); osf_obj_unlock(lock); }
                notify_printf(osf->olog, 1, op->creds, "ERROR: CREATE(%d, %s, %s) -- mknod failed fname=%s\n", op->type, etext1, etext2, fname);
                goto failure;
            }
        } else {
            fd = tbx_io_open(fname, O_EXCL|O_CREAT|O_WRONLY|O_TRUNC, S_IRUSR|S_IWUSR|S_IRGRP|S_IROTH);
            if (fd == -1) {
                status.error_code = errno;
                if (op->no_lock == 0) { REBALANCE_UNLOCK(osf, did_lock); osf_obj_unlock(lock); }
                notify_printf(osf->olog, 1, op->creds, "ERROR: CREATE(%d, %s, %s) -- open failed. Most likely the file exists fname=%s errno=%d\n", op->type, etext1, etext2, fname, status.error_code);
                goto failure;
            }
            tbx_io_close(fd);
        }

        if (op->type & OS_OBJECT_EXEC_FLAG) { //** See if we need to set the executable bit
            osf_object_exec_modify(op->os, fname, 1, NULL);  //** 1 sets it.  It's not the object type
        }

        //** Also need to make the attributes directory
        lio_os_path_split(fname, &dir, &base);
        snprintf(fattr, OS_PATH_MAX, "%s/%s/%s%s", dir, FILE_ATTR_PREFIX, FILE_ATTR_PREFIX, base);
        err = mkdir(fattr, DIR_PERMS);
        if (err != 0) {
            eno = errno;
            notify_printf(osf->olog, 1, op->creds, "ERROR: CREATE(%d, %s, %s) -- failed making fattr dir fattr=%s errno=%d\n", op->type, etext1, etext2, fattr, eno);
            log_printf(0, "Error creating object attr directory! path=%s full=%s\n", op->src_path, fattr);
            err_cnt += safe_remove(op->os, fname);
            tbx_free(dir);
            tbx_free(base);
            if (op->no_lock == 0) { REBALANCE_UNLOCK(osf, did_lock); osf_obj_unlock(lock); }
            goto failure;
        } else {
            tbx_free(dir);
            tbx_free(base);
        }
    } else {  //** Directory object
        err = mkdir(fname, DIR_PERMS);
        if (err != 0) {
            eno = errno;
            if (op->no_lock == 0) { REBALANCE_UNLOCK(osf, did_lock); osf_obj_unlock(lock); }
            status.error_code = eno;
            notify_printf(osf->olog, 1, op->creds, "ERROR: CREATE(%d, %s, %s) -- failed making dir object fname=%s errno=%d\n", op->type, etext1, etext2, fname, eno);
            goto failure;
        }

        //** Also need to make the attributes directory
        snprintf(fattr, sizeof(fattr), "%s/%s", fname, FILE_ATTR_PREFIX);
        if (osf->shard_enable) {
            //** Make the shard directory using a random number
            tbx_random_get_bytes(&xid, sizeof(xid));
            mod = xid % osf->n_shard_prefix;
            part = xid % osf->shard_splits;
            snprintf(sattr, OS_PATH_MAX, "%s/%d/" XIDT, osf->shard_prefix[mod], part, xid);

            err = mkdir(sattr, DIR_PERMS);
            if (err != 0) {
                eno = errno;
                log_printf(0, "Error creating object shard attr directory! path=%s full=%s errno=%d\n", op->src_path, sattr, eno);
                err_cnt += safe_remove(op->os, fname);
                if (op->no_lock == 0) { REBALANCE_UNLOCK(osf, did_lock); osf_obj_unlock(lock); }
                notify_printf(osf->olog, 1, op->creds, "ERROR: CREATE(%d, %s, %s) -- failed making directory shard fattr dir sattr=%s errno=%d\n", op->type, etext1, etext2, sattr, eno);
                goto failure;
            }

            //** And symlink it in
            err = symlink(sattr, fattr);
            if (err != 0) {
                eno = errno;
                log_printf(0, "Error creating object attr directory! path=%s full=%s errno=%d\n", op->src_path, fattr, eno);
                err_cnt += safe_remove(op->os, fname);
                err_cnt += safe_remove(op->os, sattr);
                if (op->no_lock == 0) { REBALANCE_UNLOCK(osf, did_lock); osf_obj_unlock(lock); }
                notify_printf(osf->olog, 1, op->creds, "ERROR: CREATE(%d, %s, %s) -- failed making directory shard fattr dir symlink sattr=%s fattr=%s errno=%d\n", op->type, etext1, etext2, sattr, fattr, eno);
                goto failure;
            }
        } else {
            err = mkdir(fattr, DIR_PERMS);
            if (err != 0) {
                eno = errno;
                log_printf(0, "Error creating object attr directory! path=%s full=%s errno=%d\n", op->src_path, fattr, eno);
                err_cnt += safe_remove(op->os, fname);
                if (op->no_lock == 0) { REBALANCE_UNLOCK(osf, did_lock); osf_obj_unlock(lock); }
                notify_printf(osf->olog, 1, op->creds, "ERROR: CREATE(%d, %s, %s) -- failed making directory fattr dir fattr=%s errno=%d\n", op->type, etext1, etext2, fattr, eno);
                goto failure;
            }
        }
    }

    if (op->no_lock == 0) { REBALANCE_UNLOCK(osf, did_lock); osf_obj_unlock(lock); }

    if (op->n_keys == 0) goto success;        //** Kick out if no attrs to set.

    status = gop_success_status;

    //** Now set the attrs
    memset(&op_open, 0, sizeof(op_open));
    op_open.os = op->os;
    op_open.creds = op->creds;
    op_open.path = tbx_stk_strdup(op->src_path);
    op_open.realpath = rpath;
    op_open.id = (op->id) ? tbx_stk_strdup(op->id) : NULL;  //** The close will destroy the ID
    op_open.fd = &osfd;
    op_open.mode = OS_MODE_READ_IMMEDIATE;
    op_open.uuid = 0;
    tbx_random_get_bytes(&(op_open.uuid), sizeof(op_open.uuid));
    op_open.max_wait = 0;

    op_status = osfile_open_object_fn(&op_open, 0);
    if (op_status.op_status != OP_STATE_SUCCESS) {
        if (op_open.id) tbx_free(op_open.id);
        status.op_status = OP_STATE_FAILURE;
        status.error_code = op->n_keys;
        notify_printf(osf->olog, 1, op->creds, "ERROR: CREATE(%d, %s, %s) -- open failed\n", op->type, etext1, etext2);
    } else {
        memset(&op_attr, 0, sizeof(op_attr));
        op_attr.os = op->os;
        op_attr.creds = op->creds;
        op_attr.fd = osfd;

        if (op->n_keys < m_key_max) {   //** For help tracking errors we add an attribute with the original fname if we have space
            //** Copy the original arrays
            memcpy(mkey, op->key, sizeof(char *) * op->n_keys);
            memcpy(mval, op->val, sizeof(void *) * op->n_keys);
            memcpy(mv_size, op->v_size, sizeof(int) * op->n_keys);

            //** And add in our additional one
            mkey[op->n_keys] = "system.create_realpath";
            mval[op->n_keys] = (void *)rpath;
            mv_size[op->n_keys] = strlen(rpath);

            //** Lastly set the ptrs
            op_attr.key = mkey;
            op_attr.val = mval;
            op_attr.v_size = mv_size;
            op_attr.n = op->n_keys + 1;
        } else {
            op_attr.key = op->key;
            op_attr.val = op->val;
            op_attr.v_size = op->v_size;
            op_attr.n = op->n_keys;
        }

        op_status = osf_set_multiple_attr_fn(&op_attr, 0);
        if (op_status.op_status != OP_STATE_SUCCESS) {
            status.op_status = OP_STATE_FAILURE;
            status.error_code = op->n_keys;
            notify_printf(osf->olog, 1, op->creds, "ERROR: CREATE(%d, %s, %s) -- setattr failed n_keys=%d\n", op->type, etext1, etext2, op->n_keys);
        }

        op_open.cfd = osfd;
        osfile_close_object_fn((void *)&op_open, 0);  //** Got to close it as well
    }

    if (status.op_status != OP_STATE_SUCCESS) { //** Got an error so clean up
        err = osf_object_remove(op->os, fname, 0);
        goto failure;
    }

success:
    if (op->n_keys > 0) {
        notify_printf(osf->olog, 1, op->creds, "CREATE(%d, %s, %s) with_attrs\n", op->type, etext1, etext2);
    } else {
        notify_printf(osf->olog, 1, op->creds, "CREATE(%d, %s, %s)\n", op->type, etext1, etext2);
    }
    if (etext1) tbx_free(etext1);
    if (etext2) tbx_free(etext2);

    return(gop_success_status);

failure:
    if (etext1) tbx_free(etext1);
    if (etext2) tbx_free(etext2);

    return(status);
}


//***********************************************************************
// osfile_create_object - Creates an object
//***********************************************************************

gop_op_generic_t *osfile_create_object(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, int type, char *id)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_mk_mv_rm_t *op;

    tbx_type_malloc_clear(op, osfile_mk_mv_rm_t, 1);

    op->os = os;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(path);
    op->type = type;
    op->id = (id != NULL) ? tbx_stk_strdup(id) : NULL;

    return(gop_tp_op_new(osf->tpc, NULL, osfile_create_object_fn, (void *)op, osfile_free_mk_mv_rm, 1));
}

//***********************************************************************
// osfile_create_object_with_attrs - Creates an object with default attrs
//***********************************************************************

gop_op_generic_t *osfile_create_object_with_attrs(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, int type, char *id, char **key, void **val, int *v_size, int n)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_mk_mv_rm_t *op;

    tbx_type_malloc_clear(op, osfile_mk_mv_rm_t, 1);

    op->os = os;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(path);
    op->type = type;
    op->id = (id != NULL) ? tbx_stk_strdup(id) : NULL;
    op->key = key;
    op->val = val;
    op->v_size = v_size;
    op->n_keys = n;

    return(gop_tp_op_new(osf->tpc, NULL, osfile_create_object_fn, (void *)op, osfile_free_mk_mv_rm, 1));
}

//***********************************************************************
// osfile_symlink_object_fn - Symlink two objects
//***********************************************************************

gop_op_status_t osfile_symlink_object_fn(void *arg, int id)
{
    osfile_mk_mv_rm_t *op = (osfile_mk_mv_rm_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    osfile_mk_mv_rm_t dop;
    gop_op_status_t status;
    char sfname[OS_PATH_MAX];
    char dfname[OS_PATH_MAX];
    char rpath[OS_PATH_MAX];
    apr_thread_mutex_t *lock;
    int err, eno, did_lock;

    if (osaz_object_create(osf->osaz, op->creds, NULL, _osf_realpath(op->os, op->dest_path, rpath, 0)) == 0) {
        _op_set_status(status, OP_STATE_FAILURE, EACCES);
        return(status);
    }

    char *etext1 = tbx_stk_escape_text(OS_FNAME_ESCAPE, '\\', op->src_path);
    char *etext2 = tbx_stk_escape_text(OS_FNAME_ESCAPE, '\\', op->dest_path);

    //** Create the object like normal
    dop.os = op->os;
    dop.creds = op->creds;
    dop.src_path = op->dest_path;
    dop.type = OS_OBJECT_FILE_FLAG | OS_OBJECT_SYMLINK_FLAG;
    dop.id = op->id;
    dop.n_keys = 0;
    dop.no_lock = 1;

    lock = osf_retrieve_lock(op->os, rpath, NULL);
    osf_obj_lock(lock);
    REBALANCE_LOCK(op->os, osf, rpath, did_lock);

    status = osfile_create_object_fn(&dop, id);
    if (status.op_status != OP_STATE_SUCCESS) {
        osf_obj_unlock(lock);
        REBALANCE_UNLOCK(osf, did_lock);
        log_printf(15, "Failed creating the dest object: %s\n", op->dest_path);
        notify_printf(osf->olog, 1, op->creds, "ERROR: SYMLINK(%s, %s)  osfile_create_object_fn error\n", etext1, etext2);
        if (etext1) tbx_free(etext1);
        if (etext2) tbx_free(etext2);
        return(status);
    }

    //** Now remove the placeholder and replace it with the link
    if (op->src_path[0] == '/') {
        snprintf(sfname, OS_PATH_MAX, "%s%s", osf->file_path, op->src_path);
    } else {
        snprintf(sfname, OS_PATH_MAX, "%s", op->src_path);
    }
    snprintf(dfname, OS_PATH_MAX, "%s%s", osf->file_path, op->dest_path);

    log_printf(15, "sfname=%s dfname=%s\n", sfname, dfname);
    err = safe_remove(op->os, dfname);
    if (err != 0) {
        log_printf(15, "Failed removing dest place holder %s  err=%d\n", dfname, err);
        notify_printf(osf->olog, 1, op->creds, "SYMLINK(%s, %s)\n", etext1, etext2);
    }

    eno = 0;
    err = symlink(sfname, dfname);
    if (err != 0) {
        eno = errno;
        log_printf(15, "Failed making symlink %s -> %s  err=%d\n", sfname, dfname, eno);
        notify_printf(osf->olog, 1, op->creds, "ERROR: SYMLINK(%s, %s) errno=%d\n", etext1, etext2, eno);
        osf_object_remove(op->os, dfname, 0);  //** The placeholder's gone so remove its attribute directory too, or the name can't be used again
    } else {
        notify_printf(osf->olog, 1, op->creds, "SYMLINK(%s, %s)\n", etext1, etext2);
    }
    if (etext1) tbx_free(etext1);
    if (etext2) tbx_free(etext2);

    osf_obj_unlock(lock);
    REBALANCE_UNLOCK(osf, did_lock);

    _op_set_status(status, (err == 0) ? OP_STATE_SUCCESS : OP_STATE_FAILURE, eno);
    return(status);
}


//***********************************************************************
// osfile_symlink_object - Generates a symbolic link object operation
//***********************************************************************

gop_op_generic_t *osfile_symlink_object(lio_object_service_fn_t *os, lio_creds_t *creds, char *src_path, char *dest_path, char *id)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_mk_mv_rm_t *op;

    //** Make sure the files are different
    if (strcmp(src_path, dest_path) == 0) {
        return(gop_dummy(gop_failure_status));
    }

    tbx_type_malloc_clear(op, osfile_mk_mv_rm_t, 1);

    op->os = os;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(src_path);
    op->dest_path = tbx_stk_strdup(dest_path);
    op->id = (id == NULL) ? NULL : tbx_stk_strdup(id);

    return(gop_tp_op_new(osf->tpc, NULL, osfile_symlink_object_fn, (void *)op, osfile_free_mk_mv_rm, 1));
}

//***********************************************************************
// osf_file2hardlink - Converts a normal file to a hardlink version.  The file's name never goes missing, but the
//    attributes do for a moment.
//    NOTE: The caller should hold the lock for the file, which keeps anyone from using the attributes
//***********************************************************************

int osf_file2hardlink(lio_object_service_fn_t *os, char *src_path)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int slot, i, n, err;
    ex_id_t id;
    char *sattr, *hattr;
    char fullname[OS_PATH_MAX], sfname[OS_PATH_MAX], shattr[OS_PATH_MAX];

    err = 0;

    //** Pick a hardlink location
    id = 0;
    tbx_random_get_bytes(&id, sizeof(id));
    slot = id % osf->hardlink_dir_size;
    snprintf(fullname, OS_PATH_MAX, "%s/%d/" XIDT, osf->hardlink_path, slot, id);
    snprintf(sfname, OS_PATH_MAX, "%s%s", osf->file_path, src_path);
    hattr = object_attr_dir(os, "", fullname, OS_OBJECT_FILE_FLAG);
    sattr = object_attr_dir(os, osf->file_path, src_path, OS_OBJECT_FILE_FLAG);


    //** Move the src attr dir to the hardlink location
    if (osf->shard_enable) {  //** If sharding make the attr directory on the shard
        i = id % osf->n_shard_prefix;
        n = id % osf->shard_splits;
        snprintf(shattr, OS_PATH_MAX, "%s/%d/hardlink/" XIDT, osf->shard_prefix[i], n, id);
        err = rename_object(os, sattr, shattr);  //** Move the attr dir to the shard
    } else {
        err = rename_object(os, sattr, hattr);  //** move the attr dir
    }

    if (err != 0) {
        log_printf(0, "rename_object(%s,%s) FAILED err=%d!\n", sattr, hattr, err);
        notify_printf(osf->olog, 1, NULL, "ERROR: OSF_FILE2HARDLINK src_path=%s sattr=%s hattr=%s\n", src_path, sattr, hattr);
        tbx_free(hattr);
        tbx_free(sattr);
        return(err);
    }

    if (osf->shard_enable) {  //** If sharding we need to add the hardlink->shard attr directory
        err = tbx_io_symlink(shattr, hattr);
        if (err != 0) {
            err = errno;
            notify_printf(osf->olog, 1, NULL, "ERROR: OSF_FILE2HARDLINK src_path=%s error making hardlink->shard attr directory symlink shattr=%s hattr=%s\n", src_path, shattr, hattr);
            rename_object(os, shattr, sattr);  //** Move the attr dir back
            log_printf(0, "symlink(%s,%s) FAILED err=%d!\n", shattr, hattr, err);
            tbx_free(hattr);
            tbx_free(sattr);
            return(err);
        }
    }

    //** Link the src attr dir with the hardlink
    err = tbx_io_symlink(hattr, sattr);
    if (err != 0) {
        err = errno;
        log_printf(0, "symlink(%s,%s) FAILED err=%d!\n", hattr, sattr, errno);
        notify_printf(osf->olog, 1, NULL, "ERROR: OSF_FILE2HARDLINK src_path=%s error  making hardlink to attr symlink sattr=%s hattr=%s\n", src_path, sattr, hattr);
        goto failed_1;
    }

    //** Link the hardlink proxy to the source
    if (link(sfname, fullname) != 0) {
        err = errno;
        log_printf(0, "link(%s,%s)=%d FAILED!\n", sfname, fullname, err);
        notify_printf(osf->olog, 1, NULL, "ERROR: OSF_FILE2HARDLINK src_path=%s error with link(%s, %s)=%d\n", src_path, sfname, fullname, err);
        goto failed_2;
    }

    tbx_free(hattr);
    tbx_free(sattr);

    return(0);   //** Success so return

    //** Everything below is to undo a failed hardlink
failed_2:
    safe_remove(os, sattr);

failed_1:
    if (osf->shard_enable) {   //** Move the hard attr directory back to the source
        safe_remove(os, hattr);
        rename_object(os, shattr, sattr);
    } else {
        rename_object(os, hattr, sattr);
    }

    tbx_free(hattr);
    tbx_free(sattr);
    return(err);
}


//***********************************************************************
// resolve_hardlink - Determines which object in the hard link dir the object
//  points to
//***********************************************************************

char *resolve_hardlink(lio_object_service_fn_t *os, char *src_path, int add_prefix)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    char *hpath, *tmp;
    char buffer[OS_PATH_MAX];
    int n, i;

    if (add_prefix == 1) {
        hpath = object_attr_dir(os, osf->file_path, src_path, OS_OBJECT_FILE_FLAG);
    } else {
        hpath = object_attr_dir(os, "", src_path, OS_OBJECT_FILE_FLAG);
    }

    n = readlink(hpath, buffer, OS_PATH_MAX-1);
    if (n <= 0) {
        log_printf(0, "Readlink error!  src_path=%s hpath=%s\n", src_path, hpath);
        if (hpath) tbx_free(hpath);
        return(NULL);
    }
    tbx_free(hpath);

    buffer[n] = 0;
    log_printf(15, "file_path=%s fullname=%s link=%s\n", osf->file_path, src_path, buffer);

    hpath = buffer;
    tmp = strstr(hpath, FILE_ATTR_PREFIX "/" FILE_ATTR_PREFIX);
    if (tmp == NULL) {
        log_printf(0, "ERROR: fullname=%s link=%s  Missing hardlink prefix!!!!\n", src_path, buffer);
        return(NULL);
    }
    n = FILE_ATTR_PREFIX_LEN + 1 + FILE_ATTR_PREFIX_LEN;
    for (i=0; tmp[i+n] != 0; i++) tmp[i] = tmp[i+n];
    tmp[i] = 0;

    log_printf(15, "fullname=%s link=%s\n", src_path, tmp);

    return(tbx_stk_strdup(hpath));
}

//***********************************************************************
// osf_check_new_name - Returns 0 if a new entry can be made at the local path and the errno otherwise
//***********************************************************************

static int osf_check_new_name(const char *fname)
{
    struct stat s;
    char *dir, *base;
    int err;

    if (lstat(fname, &s) == 0) return(EEXIST);
    if (errno != ENOENT) return(errno);

    lio_os_path_split(fname, &dir, &base);
    err = (stat(dir, &s) == 0) ? 0 : errno;
    tbx_free(dir);
    tbx_free(base);
    return(err);
}

//***********************************************************************
// osfile_hardlink_object_fn - hard links two objects.  If it fails the error code is the errno, if there is one.
//***********************************************************************

gop_op_status_t osfile_hardlink_object_fn(void *arg, int id)
{
    osfile_mk_mv_rm_t *op = (osfile_mk_mv_rm_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    gop_op_status_t status;
    apr_thread_mutex_t *hlock, *dlock, *nlock;
    struct stat s;
    int hslot, dslot;
    char sfname[OS_PATH_MAX];
    char dfname[OS_PATH_MAX];
    char rp_src[OS_PATH_MAX];
    char rp_dest[OS_PATH_MAX];
    char *sapath, *dapath, *link_path;
    int err, eno, ftype, did_lock;

    //** The new name can be in a place where the caller can write so it takes write access to the source, like Linux's protected_hardlinks
    if ((osaz_object_access(osf->osaz, op->creds, NULL, _osf_realpath(op->os, op->src_path, rp_src, 1), OS_MODE_WRITE_IMMEDIATE) < 2) ||
            (osaz_object_create(osf->osaz, op->creds, NULL, _osf_realpath(op->os, op->dest_path, rp_dest, 0)) == 0)) {
        _op_set_status(status, OP_STATE_FAILURE, EACCES);
        return(status);
    }

    //** Verify the source exists, and keep its names from changing.  Otherwise a remove could take it as having just the
    //** one name while we add another, and then get rid of the attributes and data they share
    snprintf(sfname, OS_PATH_MAX, "%s%s", osf->file_path, op->src_path);
    nlock = osf_names_lock(op->os, sfname, &s);
    ftype = (nlock) ? lio_os_local_filetype(sfname) : 0;
    if (ftype == 0) {
        if (nlock) apr_thread_mutex_unlock(nlock);
        log_printf(15, "ERROR source file missing sfname=%s dfname=%s\n", op->src_path, op->dest_path);
        notify_printf(osf->olog, 1, op->creds, "ERROR: OSFILE_HARDLINK_OBJECT_FN src_path=%s is missing.\n", op->src_path);
        _op_set_status(status, OP_STATE_FAILURE, ENOENT);
        return(status);
    }

    //** See if it's going to work before changing the source
    snprintf(dfname, OS_PATH_MAX, "%s%s", osf->file_path, op->dest_path);
    eno = (OSF_IS_REAL_DIR(ftype)) ? EPERM : osf_check_new_name(dfname);
    if (eno != 0) {
        apr_thread_mutex_unlock(nlock);
        log_printf(15, "ERROR can't make the link sfname=%s dfname=%s errno=%d\n", op->src_path, op->dest_path, eno);
        notify_printf(osf->olog, 1, op->creds, "ERROR: OSFILE_HARDLINK_OBJECT_FN src=%s dest=%s errno=%d\n", op->src_path, op->dest_path, eno);
        _op_set_status(status, OP_STATE_FAILURE, eno);
        return(status);
    }

    //** Check if the source is already a hardlink
    if ((ftype & OS_OBJECT_HARDLINK_FLAG) == 0) { //** If not convert it to a hard link
        hlock = osf_retrieve_lock(op->os, rp_src, NULL);
        osf_obj_lock(hlock);
        REBALANCE_LOCK(op->os, osf, rp_src, did_lock);
        err = osf_file2hardlink(op->os, op->src_path);
        REBALANCE_UNLOCK(osf, did_lock);
        osf_obj_unlock(hlock);
        if (err != 0) {
            log_printf(15, "ERROR converting source file to a hard link sfname=%s\n", op->src_path);
            notify_printf(osf->olog, 1, op->creds, "ERROR: OSFILE_HARDLINK_OBJECT_FN osf_file2hardlink error src=%s dest=%s\n", op->src_path, op->dest_path);
            apr_thread_mutex_unlock(nlock);
            return(gop_failure_status);
        }

    }


    //** Resolve the hardlink by looking at the src objects attr path
    link_path = resolve_hardlink(op->os, op->src_path, 1);
    if (link_path == NULL) {
        log_printf(15, "ERROR resolving src hard link sfname=%s dfname=%s\n", op->src_path, op->dest_path);
        notify_printf(osf->olog, 1, op->creds, "ERROR: OSFILE_HARDLINK_OBJECT_FN error resolving the hardlink path src=%s dest=%s\n", op->src_path, op->dest_path);
        apr_thread_mutex_unlock(nlock);
        return(gop_failure_status);
    }

    //** Acquire the locks
    hlock = osf_retrieve_lock(op->os, link_path, &hslot);   //FIXME what should this rp be????
    dlock = osf_retrieve_lock(op->os, rp_dest, &dslot);
    if (hslot < dslot) {
        apr_thread_mutex_lock(hlock);
        apr_thread_mutex_lock(dlock);
    } else if (hslot > dslot) {
        apr_thread_mutex_lock(dlock);
        apr_thread_mutex_lock(hlock);
    } else {
        apr_thread_mutex_lock(hlock);
    }
    REBALANCE_2LOCK(op->os, osf, rp_dest, link_path, did_lock);

    //** Hardlink the proxy
    if (link(link_path, dfname) != 0) {
        eno = errno;
        notify_printf(osf->olog, 1, op->creds, "ERROR: OSFILE_HARDLINK_OBJECT_FN error with making hardlink proxy -- link(%s,%s)=%d src=%s dest=%s\n", link_path, dfname, eno, op->src_path, op->dest_path);
        log_printf(15, "ERROR making proxy hardlink link_path=%s sfname=%s dfname=%s\n", link_path, op->src_path, dfname);
        _op_set_status(status, OP_STATE_FAILURE, eno);
        goto finished;
    }

    //** Symlink the attr dirs together
    sapath = object_attr_dir(op->os, "", link_path, OS_OBJECT_FILE_FLAG);
    dapath = object_attr_dir(op->os, osf->file_path, op->dest_path, OS_OBJECT_FILE_FLAG);
    if (symlink(sapath, dapath) != 0) {
        notify_printf(osf->olog, 1, op->creds, "ERROR: OSFILE_HARDLINK_OBJECT_FN error with making attr symlink -- symlink(%s,%s)=%d src=%s dest=%s\n", sapath, dapath, errno, op->src_path, op->dest_path);
        unlink(dfname);
        tbx_free(sapath);
        tbx_free(dapath);
        log_printf(15, "ERROR making proxy hardlink link_path=%s sfname=%s dfname=%s\n", link_path, op->src_path, op->dest_path);
        status = gop_failure_status;
        goto finished;
    }
    tbx_free(sapath);
    tbx_free(dapath);

    status = gop_success_status;

    char *etext1 = tbx_stk_escape_text(OS_FNAME_ESCAPE, '\\', op->src_path);
    char *etext2 = tbx_stk_escape_text(OS_FNAME_ESCAPE, '\\', op->dest_path);
    notify_printf(osf->olog, 1, op->creds, "HARDLINK(%s, %s)\n", etext1, etext2);
    if (etext1) tbx_free(etext1);
    if (etext2) tbx_free(etext2);

finished:
    REBALANCE_UNLOCK(osf, did_lock);
    apr_thread_mutex_unlock(hlock);
    if (hslot != dslot)  apr_thread_mutex_unlock(dlock);
    apr_thread_mutex_unlock(nlock);
    tbx_free(link_path);

    return(status);
}


//***********************************************************************
// osfile_hardlink_object - Generates a hard link object operation
//***********************************************************************

gop_op_generic_t *osfile_hardlink_object(lio_object_service_fn_t *os, lio_creds_t *creds, char *src_path, char *dest_path, char *id)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_mk_mv_rm_t *op;

    tbx_type_malloc_clear(op, osfile_mk_mv_rm_t, 1);

    op->os = os;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(src_path);
    op->dest_path = tbx_stk_strdup(dest_path);
    op->id = (id == NULL) ? NULL : tbx_stk_strdup(id);

    return(gop_tp_op_new(osf->tpc, NULL, osfile_hardlink_object_fn, (void *)op, osfile_free_mk_mv_rm, 1));
}

//***********************************************************************
// osf_attr_fname - Makes the attribute directory name for the file like namespace entry fname
//***********************************************************************

void osf_attr_fname(const char *fname, char *attr_fname)
{
    char *dir, *base;

    lio_os_path_split(fname, &dir, &base);
    snprintf(attr_fname, OS_PATH_MAX, "%s/%s/%s%s", dir, FILE_ATTR_PREFIX, FILE_ATTR_PREFIX, base);
    tbx_free(dir);
    tbx_free(base);
}

#define OSF_ATTR_DIR_TYPES (OS_OBJECT_FILE_FLAG|OS_OBJECT_SYMLINK_FLAG|OS_OBJECT_FIFO_FLAG|OS_OBJECT_SOCKET_FLAG)

//***********************************************************************
// osf_replace_entry - Puts the source namespace entry in place of the dest one and keeps what was at the
//     dest at tfname.  The attribute dirs go along with them.  Neither can be a directory.  The dest name
//     is replaced in one step so anyone looking it up always finds something.
//     Returns 0 on success.  Otherwise everything is put back and the errno is returned.
//     NOTE: The caller should hold the locks for the objects.
//***********************************************************************

int osf_replace_entry(lio_object_service_fn_t *os, lio_creds_t *creds, const char *sfname, const char *dfname, const char *tfname, int ftype, int dtype)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    struct stat ss, ds, ts;
    char sattr[OS_PATH_MAX], dattr[OS_PATH_MAX], tattr[OS_PATH_MAX];
    int err, linked, same, sattr_moved, dattr_moved;

    if (lstat(sfname, &ss) != 0) return(errno);
    if (lstat(dfname, &ds) != 0) return(errno);
    if (lstat(tfname, &ts) == 0) return(EEXIST);  //** Never write over anything at the stash

    //** If they're both names for the same LStore hardlink then they share an inode and rename() does nothing
    same = ((ss.st_dev == ds.st_dev) && (ss.st_ino == ds.st_ino));

    //** Hard link the dest at the stash so the dest name stays until the source replaces it.
    //** If we can't, rename it instead which leaves the dest missing for a moment.
    linked = 0;
    if (tbx_io_link(dfname, tfname) == 0) {
        linked = 1;
    } else {
        err = errno;
        if (err == EEXIST) return(err);
        if (tbx_io_rename(dfname, tfname) != 0) {
            err = errno;
            notify_printf(osf->olog, 1, creds, "ERROR: OSF_REPLACE_ENTRY error stashing the dest dfname=%s tfname=%s errno=%d\n", dfname, tfname, err);
            return(err);
        }
    }

    //** Now swap the attribute directories.  They're only used under the object locks we hold.
    dattr_moved = 0;
    sattr_moved = 0;
    osf_attr_fname(sfname, sattr);
    osf_attr_fname(dfname, dattr);
    osf_attr_fname(tfname, tattr);
    if (dtype & OSF_ATTR_DIR_TYPES) {
        if (tbx_io_rename(dattr, tattr) == 0) {
            dattr_moved = 1;
        } else if (errno != ENOENT) {
            err = errno;
            notify_printf(osf->olog, 1, creds, "ERROR: OSF_REPLACE_ENTRY error stashing the dest attribute dir dattr=%s tattr=%s errno=%d\n", dattr, tattr, err);
            goto undo_main;
        }
    }
    if (ftype & OSF_ATTR_DIR_TYPES) {
        if (tbx_io_rename(sattr, dattr) == 0) {
            sattr_moved = 1;
        } else if (errno != ENOENT) {
            err = errno;
            notify_printf(osf->olog, 1, creds, "ERROR: OSF_REPLACE_ENTRY error moving the source attribute dir sattr=%s dattr=%s errno=%d\n", sattr, dattr, err);
            goto undo_dattr;
        }
    }

    //** And finally the namespace entry itself
    if (same && linked) {  //** The dest already is the source's object so just drop the source name
        err = (tbx_io_unlink(sfname) == 0) ? 0 : errno;
    } else {
        err = (tbx_io_rename(sfname, dfname) == 0) ? 0 : errno;
    }
    if (err == 0) return(0);
    notify_printf(osf->olog, 1, creds, "ERROR: OSF_REPLACE_ENTRY error moving the namespace entry sfname=%s dfname=%s same=%d errno=%d\n", sfname, dfname, same, err);

    //** Got an error so put everything back
    if (sattr_moved) tbx_io_rename(dattr, sattr);
undo_dattr:
    if (dattr_moved) tbx_io_rename(tattr, dattr);
undo_main:
    if (linked) {
        tbx_io_unlink(tfname);
    } else {
        tbx_io_rename(tfname, dfname);
    }

    return(err);
}

//***********************************************************************
// osf_move_object - Actually Moves an object.  If something is already at the dest it's kept at
//     stash_path and *stashed is set to 1.  If stash_path is NULL the move fails with EEXIST instead.
//     Like rename(), a directory can only replace an empty directory, and nothing else can replace a directory.  An
//     empty directory doesn't have anything worth keeping so it's just removed, and *stashed is 0.
//     It's replaced in one step so the dest name never goes missing.
//     If both paths lead to the same object nothing's done and it's a success, like rename().
//***********************************************************************

gop_op_status_t osf_move_object(lio_object_service_fn_t *os, lio_creds_t *creds, char *src_path, char *dest_path, char *stash_path, int *stashed, int id, int dolock)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int ftype, dtype, rename_errno, swapped, dir_replaced, inode_len;
    int n_locks = 0;
    int max_locks = 1024;
    int ilock_table[max_locks];
    int *ilock;
    char sfname[OS_PATH_MAX];
    char dfname[OS_PATH_MAX];
    char tfname[OS_PATH_MAX];
    char srpath[OS_PATH_MAX];
    char drpath[OS_PATH_MAX];
    char trpath[OS_PATH_MAX];
    char inode[64];
    int err, did_lock;
    gop_op_status_t status;

    did_lock = 0;
    rename_errno = 0;
    *stashed = 0;
    swapped = 0;
    dir_replaced = 0;
    inode_len = 0;
    dtype = 0;
    err = 0;

    //** If it's a symlink then we're moving the symlink itself.  If we used what it points to then any
    //** open files there would be changed to use the symlink's new name.
    snprintf(sfname, OS_PATH_MAX, "%s%s", osf->file_path, src_path);
    ftype = lio_os_local_filetype(sfname);
    if ((_osf_realpath(os, src_path, srpath, ((ftype & OS_OBJECT_SYMLINK_FLAG) ? 0 : 1)) == NULL) || (_osf_realpath(os, dest_path, drpath, 0) == NULL)) {
        _op_set_status(status, OP_STATE_FAILURE, ENOENT);
        return(status);
    }

    if ((osaz_object_remove(osf->osaz, creds, NULL, srpath) == 0) || (osaz_object_create(osf->osaz, creds, NULL, drpath) == 0)) {
        status = gop_failure_status;
        status.error_code = EACCES;
        return(status);
    }

    //** Lock the individual objects based on their slot positions to avoid a deadlock
    ilock = NULL;
    if (dolock == 1) {
        ilock = ilock_table;
        n_locks = osf_match_open_fd_lock(os, srpath, drpath, src_path, dest_path, max_locks, &ilock, 1);
        REBALANCE_4LOCK(os, osf, srpath, drpath, src_path, dest_path, did_lock);
    }

    snprintf(dfname, OS_PATH_MAX, "%s%s", osf->file_path, dest_path);

    //** Figure out what we are trying to move now that we have the locks
    ftype = lio_os_local_filetype(sfname);
    if (strcmp(srpath, drpath) == 0) {  //** It's the same object, maybe through a symlinked directory
        if (dolock == 1) {
            osf_match_open_fd_unlock(os, n_locks, ilock);
            if (ilock != ilock_table) tbx_free(ilock);
            REBALANCE_UNLOCK(osf, did_lock);
        }
        if (ftype != 0) return(gop_success_status);
        _op_set_status(status, OP_STATE_FAILURE, ENOENT);
        return(status);
    }

    if (ftype == 0) {  //** Nothing to move so leave the dest alone
        err = 1; rename_errno = ENOENT;
        goto fail;
    }

    // ** check if the dest already exists. If so we keep it at the stash
    dtype = lio_os_local_filetype(dfname);
    if (dtype != 0) {
        if (stash_path == NULL) {
            err = 1; rename_errno = EEXIST;
            goto fail;
        }
        if (_osf_realpath(os, stash_path, trpath, 0) == NULL) {
            err = 1; rename_errno = ENOENT;
            goto fail;
        }
        if ((osaz_object_remove(osf->osaz, creds, NULL, drpath) == 0) || (osaz_object_create(osf->osaz, creds, NULL, trpath) == 0)) {
            err = 1; rename_errno = EACCES;  //** Can't remove what's there
            goto fail;
        }

        if (OSF_IS_REAL_DIR(dtype)) {
            if (!OSF_IS_REAL_DIR(ftype)) {
                err = 1; rename_errno = EISDIR;
            } else if (osf_is_empty(dfname) != 1) {
                err = 1; rename_errno = ENOTEMPTY;
            } else {  //** If something's made in it before it's replaced then this fails and it's left alone
                memset(inode, 0, sizeof(inode)); inode[0] = '0'; inode_len = sizeof(inode) - 1;
                osf_get_inode(os, creds, dest_path, dtype, inode, &inode_len);
                err = osf_dir_remove(os, dfname, sfname);
                rename_errno = err;
                if (err == 0) dir_replaced = 1;
            }
            goto fail;
        } else if (OSF_IS_REAL_DIR(ftype)) {
            err = 1; rename_errno = ENOTDIR;
            goto fail;
        } else {
            snprintf(tfname, OS_PATH_MAX, "%s%s", osf->file_path, stash_path);
            err = osf_replace_entry(os, creds, sfname, dfname, tfname, ftype, dtype);
            if (err) {
                rename_errno = err;
                notify_printf(osf->olog, 1, creds, "ERROR: OSF_MOVE_OBJECT error replacing the dest sfname=%s dfname=%s tfname=%s errno=%d ftype=%d dtype=%d\n", sfname, dfname, tfname, rename_errno, ftype, dtype);
            } else {
                *stashed = 1;
                swapped = 1;
            }
            goto fail;
        }
    }

    //** If we made it here we know the DEST does NOT exist
    //** Attempt to move the main file entry
    err = rename_object(os, sfname, dfname);  //** Move the file/dir
    if (err) {
        rename_errno = errno;
        notify_printf(osf->olog, 1, creds, "ERROR: OSF_MOVE_OBJECT error moving the namespace entry sfname=%s dfname=%s errno=%d ftype=%d src=%s dest=%s\n", sfname, dfname, rename_errno, ftype, src_path, dest_path);
    }

    log_printf(15, "sfname=%s dfname=%s err=%d\n", sfname, dfname, err);

    if ((ftype & OSF_ATTR_DIR_TYPES) && (err==0)) { //** File, symlink, FIFO or socket move
        //** Also need to move the attributes entry
        osf_attr_fname(sfname, sfname);
        osf_attr_fname(dfname, dfname);

        log_printf(15, "ATTR sfname=%s dfname=%s\n", sfname, dfname);
        err = rename_object(os, sfname, dfname);  //** Move the attribute directory
        if (err != 0) { //** Got to undo the main file/dir entry if the attr rename fails
            rename_errno = errno;
            notify_printf(osf->olog, 1, creds, "ERROR: OSF_MOVE_OBJECT error moving the attrtibute dir sfname=%s dfname=%s errno=%d ftype=%d src=%s dest=%s\n", sfname, dfname, rename_errno, ftype, src_path, dest_path);
            snprintf(sfname, OS_PATH_MAX, "%s%s", osf->file_path, src_path);
            snprintf(dfname, OS_PATH_MAX, "%s%s", osf->file_path, dest_path);
            rename_object(os, dfname, sfname);
        }
    }

fail:
    //** Update the inode DB while we still hold the locks.  Otherwise an update on the new path, like an
    //** exec-modify, can read the old record first and then write it back over ours.
    if ((err == 0) && (osf->inode_ctx)) {
        if (swapped) osf_inode_ctx_move(os, creds, drpath, trpath, dtype);
        if (dir_replaced) osf_inode_ctx_remove(os, creds, drpath, dtype, inode, inode_len);
        osf_inode_ctx_move(os, creds, srpath, drpath, ftype);
    }

    if (dolock == 1) {
        if (err == 0) {
            if (*stashed || dir_replaced) {  //** What was in the dest is now at the stash, or gone, so its open FDs and locks go with it
                _osf_update_fobj_path(os, osf->os_lock, drpath, trpath);
                _osf_update_fobj_path(os, osf->os_lock_user, drpath, trpath);
                _osf_update_open_fd_path(os, drpath, trpath);
                _osf_update_open_fd_path(os, dest_path, stash_path);
            }

            //** This just updates the table index which uses the RP
            _osf_update_fobj_path(os, osf->os_lock, srpath, drpath);
            _osf_update_fobj_path(os, osf->os_lock_user, srpath, drpath);

            //** This updates the actual FD's object_name and realpath fields
            _osf_update_open_fd_path(os, srpath, drpath);
            _osf_update_open_fd_path(os, src_path, dest_path);
        }
        osf_match_open_fd_unlock(os, n_locks, ilock);
        if (ilock != ilock_table) tbx_free(ilock);
        REBALANCE_UNLOCK(osf, did_lock);
    }

    if (err == 0) {
        char *etext1, *etext2;
        if (dir_replaced) {
            etext1 = tbx_stk_escape_text(OS_FNAME_ESCAPE, '\\', drpath);
            notify_printf(osf->olog, 1, creds, "REMOVE(%d, %s, %s)\n", dtype, etext1, inode);
            if (etext1) tbx_free(etext1);
        }
        if (swapped) {
            etext1 = tbx_stk_escape_text(OS_FNAME_ESCAPE, '\\', drpath);
            etext2 = tbx_stk_escape_text(OS_FNAME_ESCAPE, '\\', trpath);
            notify_printf(osf->olog, 1, creds, "MOVE(%d, %s, %s)\n", dtype, etext1, etext2);
            if (etext1) tbx_free(etext1);
            if (etext2) tbx_free(etext2);
        }
        etext1 = tbx_stk_escape_text(OS_FNAME_ESCAPE, '\\', srpath);
        etext2 = tbx_stk_escape_text(OS_FNAME_ESCAPE, '\\', drpath);
        notify_printf(osf->olog, 1, creds, "MOVE(%d, %s, %s)\n", ftype, etext1, etext2);
        if (etext1) tbx_free(etext1);
        if (etext2) tbx_free(etext2);
    }

    if (!err) {
        status = gop_success_status;
    } else {
        status = gop_failure_status;
        status.error_code = rename_errno;
    }
    return(status);
}


//***********************************************************************
// osfile_move_object_fn - Actually Moves an object
//***********************************************************************

gop_op_status_t osfile_move_object_fn(void *arg, int id)
{
    osfile_mk_mv_rm_t *op = (osfile_mk_mv_rm_t *)arg;
    osfile_mk_mv_rm_t rm;
    gop_op_status_t status;
    char stash[OS_PATH_MAX];
    unsigned int ui;
    int stashed;

    tbx_random_get_bytes(&ui, sizeof(ui));  //** Make the random name for what's in the dest if needed
    snprintf(stash, OS_PATH_MAX, "%s_mv_%u", op->dest_path, ui);
    status = osf_move_object(op->os, op->creds, op->src_path, op->dest_path, stash, &stashed, id, 1);

    //** Remove what was replaced.  This has to wait until the move has released its locks since the remove takes them too.
    if ((status.op_status == OP_STATE_SUCCESS) && (stashed == 1)) {
        memset(&rm, 0, sizeof(rm));
        rm.os = op->os;
        rm.creds = op->creds;
        rm.src_path = stash;
        osfile_remove_object_fn(&rm, id);
    }

    return(status);
}

//***********************************************************************
// osfile_replace_object_fn - Moves an object over another keeping the original at the stash.  The error code is 1 if
//     there's something at the stash and 0 otherwise.
//***********************************************************************

gop_op_status_t osfile_replace_object_fn(void *arg, int id)
{
    osfile_mk_mv_rm_t *op = (osfile_mk_mv_rm_t *)arg;
    gop_op_status_t status;
    int stashed;

    status = osf_move_object(op->os, op->creds, op->src_path, op->dest_path, op->stash_path, &stashed, id, 1);
    if (status.op_status == OP_STATE_SUCCESS) status.error_code = stashed;

    return(status);
}

//***********************************************************************
// osfile_replace_object - Generates a replace object operation
//***********************************************************************

gop_op_generic_t *osfile_replace_object(lio_object_service_fn_t *os, lio_creds_t *creds, char *src_path, char *dest_path, char *stash_path)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_mk_mv_rm_t *op;

    //** The stash has to be a different name than both
    if ((strcmp(stash_path, dest_path) == 0) || (strcmp(stash_path, src_path) == 0)) {
        return(gop_dummy(gop_failure_status));
    }

    tbx_type_malloc_clear(op, osfile_mk_mv_rm_t, 1);

    op->os = os;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(src_path);
    op->dest_path = tbx_stk_strdup(dest_path);
    op->stash_path = tbx_stk_strdup(stash_path);

    return(gop_tp_op_new(osf->tpc, NULL, osfile_replace_object_fn, (void *)op, osfile_free_mk_mv_rm, 1));
}

//***********************************************************************
// osfile_move_object - Generates a move object operation
//***********************************************************************

gop_op_generic_t *osfile_move_object(lio_object_service_fn_t *os, lio_creds_t *creds, char *src_path, char *dest_path)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_mk_mv_rm_t *op;

    tbx_type_malloc_clear(op, osfile_mk_mv_rm_t, 1);

    op->os = os;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(src_path);
    op->dest_path = tbx_stk_strdup(dest_path);

    return(gop_tp_op_new(osf->tpc, NULL, osfile_move_object_fn, (void *)op, osfile_free_mk_mv_rm, 1));
}


//***********************************************************************
// osfile_copy_multiple_attrs_fn - Actually copies the object attrs
//***********************************************************************

gop_op_status_t osfile_copy_multiple_attrs_fn(void *arg, int id)
{
    osfile_copy_attr_t *op = (osfile_copy_attr_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    gop_op_status_t status;
    lio_os_authz_local_t  ug;
    osaz_attr_filter_t filter;
    apr_thread_mutex_t *locks[4];
    void *val;
    int v_size;
    int n_locks;;
    int i, err, atype;

    //** Lock the individual objects based on their slot positions to avoid a deadlock
    osf_internal_2fd_lock(op->os, op->creds, op->fd_src, op->fd_dest, locks, &n_locks);

    osaz_ug_hint_init(osf->osaz, op->creds, &ug);
    ug.creds = op->creds;
    osaz_ug_hint_set(osf->osaz, op->creds, &ug);

    status = gop_success_status;
    for (i=0; i<op->n; i++) {
        log_printf(15, " fsrc=%s fdest=%s  n=%d i=%d key_src=%s key_dest=%s\n", op->fd_src->opath, op->fd_dest->opath, op->n, i, op->key_src[i], op->key_dest[i]);
        if ((osaz_attr_access(osf->osaz, op->creds, NULL, op->fd_src->realpath, op->key_src[i], OS_MODE_READ_IMMEDIATE, &filter) != 0) &&
                (osaz_attr_create(osf->osaz, op->creds, NULL, op->fd_dest->realpath, op->key_dest[i]) == 1)) {

            v_size = -osf->max_copy;
            val = NULL;
            err = osf_get_attr(op->os, op->creds, op->fd_src, op->key_src[i], &val, &v_size, &atype, &ug, op->fd_src->realpath, 1);
            osaz_attr_filter_apply(osf->osaz, op->key_src[i], OS_MODE_READ_IMMEDIATE, &val, &v_size, filter);
            if (err == 0) {
                err = osf_set_attr(op->os, op->creds, op->fd_dest, op->key_dest[i], val, v_size, &atype, 0);
                tbx_free(val);
                if (err != 0) {
                    status.op_status = OP_STATE_FAILURE;
                    status.error_code++;
                }
            } else {
                status.op_status = OP_STATE_FAILURE;
                status.error_code++;
            }
        } else {
            status.op_status = OP_STATE_FAILURE;
            status.error_code++;
        }
    }

    osf_multi_unlock(locks, n_locks);

    osaz_ug_hint_free(osf->osaz, op->creds, &ug);

    log_printf(15, "fsrc=%s fdest=%s err=%d\n", op->fd_src->opath, op->fd_dest->opath, status.error_code);

    return(status);
}

//***********************************************************************
// osfile_copy_multiple_attrs - Generates a copy object multiple attribute operation
//***********************************************************************

gop_op_generic_t *osfile_copy_multiple_attrs(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *fd_src, char **key_src, os_fd_t *fd_dest, char **key_dest, int n)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_copy_attr_t *op;

    tbx_type_malloc_clear(op, osfile_copy_attr_t, 1);

    op->os = os;
    op->creds = creds;
    op->fd_src = (osfile_fd_t *)fd_src;
    op->fd_dest = (osfile_fd_t *)fd_dest;
    op->key_src = key_src;
    op->key_dest = key_dest;
    op->n = n;

    return(gop_tp_op_new(osf->tpc, NULL, osfile_copy_multiple_attrs_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// osfile_copy_attr - Generates a copy object attribute operation
//***********************************************************************

gop_op_generic_t *osfile_copy_attr(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *fd_src, char *key_src, os_fd_t *fd_dest, char *key_dest)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_copy_attr_t *op;

    tbx_type_malloc_clear(op, osfile_copy_attr_t, 1);

    op->os = os;
    op->creds = creds;
    op->fd_src = (osfile_fd_t *)fd_src;
    op->fd_dest = (osfile_fd_t *)fd_dest;
    op->key_src = &(op->single_src);
    op->single_src = key_src;
    op->key_dest = &(op->single_dest);
    op->single_dest = key_dest;
    op->n = 1;

    return(gop_tp_op_new(osf->tpc, NULL, osfile_copy_multiple_attrs_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// osfile_symlink_multiple_attrs_fn - Actually links the multiple attrs
//***********************************************************************

gop_op_status_t osfile_symlink_multiple_attrs_fn(void *arg, int id)
{
    osfile_copy_attr_t *op = (osfile_copy_attr_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    gop_op_status_t status;
    char sfname[OS_PATH_MAX];
    char dfname[OS_PATH_MAX];
    int i, err;

    //** Lock the source
    osf_internal_fd_lock(op->os, op->fd_dest);

    log_printf(15, " fsrc[0]=%s fdest=%s n=%d key_src[0]=%s key_dest[0]=%s\n", op->src_path[0], op->fd_dest->opath, op->n, op->key_src[0], op->key_dest[0]);

    status = gop_success_status;
    for (i=0; i<op->n; i++) {
        if (osf_attr_key_ok(op->key_dest[i]) && osf_attr_key_ok(op->key_src[i]) &&
                (osaz_attr_create(osf->osaz, op->creds, NULL, op->fd_dest->realpath, op->key_dest[i]) == 1)) {

            osf_make_attr_symlink(op->os, sfname, op->src_path[i], op->key_src[i]);
            snprintf(dfname, OS_PATH_MAX, "%s/%s", op->fd_dest->attr_dir, op->key_dest[i]);

            log_printf(15, "sfname=%s dfname=%s\n", sfname, dfname);

            err = symlink(sfname, dfname);
            if (err != 0) {
                log_printf(15, "Failed making symlink %s -> %s  err=%d\n", sfname, dfname, err);
                status.op_status = OP_STATE_FAILURE;
                status.error_code++;
            }

        } else {
            status.op_status = OP_STATE_FAILURE;
            status.error_code++;
        }
    }

    osf_internal_fd_unlock(op->os, op->fd_dest);

    log_printf(15, "fsrc[0]=%s fdest=%s err=%d\n", op->src_path[0], op->fd_dest->opath, status.error_code);

    return(status);
}

//***********************************************************************
// osfile_symlink_multiple_attrs - Generates a link multiple attribute operation
//***********************************************************************

gop_op_generic_t *osfile_symlink_multiple_attrs(lio_object_service_fn_t *os, lio_creds_t *creds, char **src_path, char **key_src, os_fd_t *fd_dest, char **key_dest, int n)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_copy_attr_t *op;

    tbx_type_malloc_clear(op, osfile_copy_attr_t, 1);

    op->os = os;
    op->creds = creds;
    op->src_path = src_path;
    op->fd_dest = (osfile_fd_t *)fd_dest;
    op->key_src = key_src;
    op->key_dest = key_dest;
    op->n = n;

    return(gop_tp_op_new(osf->tpc, NULL, osfile_symlink_multiple_attrs_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// osfile_symlink_attr - Generates a link attribute operation
//***********************************************************************

gop_op_generic_t *osfile_symlink_attr(lio_object_service_fn_t *os, lio_creds_t *creds, char *src_path, char *key_src, os_fd_t *fd_dest, char *key_dest)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_copy_attr_t *op;

    tbx_type_malloc_clear(op, osfile_copy_attr_t, 1);

    op->os = os;
    op->creds = creds;
    op->src_path = &(op->single_path);
    op->single_path = src_path;
    op->fd_dest = (osfile_fd_t *)fd_dest;
    op->key_src = &(op->single_src);
    op->single_src = key_src;
    op->key_dest = &(op->single_dest);
    op->single_dest = key_dest;
    op->n = 1;

    return(gop_tp_op_new(osf->tpc, NULL, osfile_symlink_multiple_attrs_fn, (void *)op, tbx_free, 1));
}


//***********************************************************************
// osfile_move_multiple_attrs_fn - Actually Moves the object attrs
//***********************************************************************

gop_op_status_t osfile_move_multiple_attrs_fn(void *arg, int id)
{
    osfile_move_attr_t *op = (osfile_move_attr_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    lio_os_virtual_attr_t *va1, *va2;
    gop_op_status_t status;
    int i, err;
    char sfname[OS_PATH_MAX];
    char dfname[OS_PATH_MAX];

    osf_internal_fd_lock(op->os, op->fd);

    status = gop_success_status;
    for (i=0; i<op->n; i++) {
        if ((osaz_attr_create(osf->osaz, op->creds, NULL, op->fd->realpath, op->key_new[i]) == 1) &&
                (osaz_attr_remove(osf->osaz, op->creds, NULL, op->fd->realpath, op->key_old[i]) == 1)) {

            //** Do a Virtual Attr check
            va1 = apr_hash_get(osf->vattr_hash, op->key_old[i], APR_HASH_KEY_STRING);
            va2 = apr_hash_get(osf->vattr_hash, op->key_new[i], APR_HASH_KEY_STRING);
            if ((va1 != NULL) || (va2 != NULL) || (!osf_attr_key_ok(op->key_old[i])) || (!osf_attr_key_ok(op->key_new[i]))) {
                err = 1;
            } else {
                snprintf(sfname, OS_PATH_MAX, "%s/%s", op->fd->attr_dir, op->key_old[i]);
                snprintf(dfname, OS_PATH_MAX, "%s/%s", op->fd->attr_dir, op->key_new[i]);
                err = rename_object(op->os, sfname, dfname);
            }

            if (err != 0) {
                status.op_status = OP_STATE_FAILURE;
                status.error_code++;
            }
        } else {
            status.op_status = OP_STATE_FAILURE;
            status.error_code++;
        }
    }

    osf_internal_fd_unlock(op->os, op->fd);

    return(status);
}

//***********************************************************************
// osfile_move_multiple_attrs - Generates a move object attributes operation
//***********************************************************************

gop_op_generic_t *osfile_move_multiple_attrs(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *fd, char **key_old, char **key_new, int n)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_move_attr_t *op;

    tbx_type_malloc_clear(op, osfile_move_attr_t, 1);

    op->os = os;
    op->creds = creds;
    op->fd = (osfile_fd_t *)fd;
    op->key_old = key_old;
    op->key_new = key_new;
    op->n = n;

    return(gop_tp_op_new(osf->tpc, NULL, osfile_move_multiple_attrs_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// osfile_move_attr - Generates a move object attribute operation
//***********************************************************************

gop_op_generic_t *osfile_move_attr(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *fd, char *key_old, char *key_new)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_move_attr_t *op;

    tbx_type_malloc_clear(op, osfile_move_attr_t, 1);

    op->os = os;
    op->creds = creds;
    op->fd = (osfile_fd_t *)fd;
    op->key_old = &(op->single_old);
    op->single_old = key_old;
    op->key_new = &(op->single_new);
    op->single_new = key_new;
    op->n = 1;

    return(gop_tp_op_new(osf->tpc, NULL, osfile_move_multiple_attrs_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// osf_get_attr - Gets the attribute given the name and base directory
//     NOTE: Assumes that the ofd ilock_obj and ilock_rp are held
//***********************************************************************

int osf_get_attr(lio_object_service_fn_t *os, lio_creds_t *creds, osfile_fd_t *ofd, char *attr, void **val, int *v_size, int *atype, lio_os_authz_local_t *ug, const char *realpath, int flag_missing_as_error)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    lio_os_virtual_attr_t *va;
    osaz_attr_filter_t filter = NULL;  //** Not every attr_access sets it
    osf_attr_access_t acc;
    tbx_list_iter_t it;
    char *ca;
    FILE *fd;
    char fname[OS_PATH_MAX];
    int n, bsize, err;

    if (ofd->object_name == NULL) { *atype = 0; osf_store_val(NULL, 0, val, v_size); return(1); }

    err = 0;
    if (osaz_attr_access(osf->osaz, creds, ug, ofd->realpath, attr, OS_MODE_READ_BLOCKING, &filter) == 0) {
        *atype = 0;
        return(1);
    }

    //** We log exnode or data access
    if ((strcmp(attr, "system.exnode") == 0) || (strcmp(attr, "system.exnode.data") == 0)) {
        notify_printf(osf->olog, 1, creds, "ATTR_READ(%s, %d, %s)\n", attr, ofd->ftype, ofd->realpath);
    }

    //** Do a Virtual Attr check
    //** Check the prefix VA's first
    it = tbx_list_iter_search(osf->vattr_prefix, attr, -1);
    tbx_list_next(&it, (tbx_list_key_t **)&ca, (tbx_list_data_t **)&va);

    if (va != NULL) {
        n = (int)(long)va->priv;  //*** HACKERY **** to get the attribute length
        if (strncmp(attr, va->attribute, n) == 0) {  //** Prefix matches
            err = va->get(va, os, creds, ofd, attr, val, v_size, atype);
            goto done;
        }
    }

    //** Now check the normal VA's
    va = apr_hash_get(osf->vattr_hash, attr, APR_HASH_KEY_STRING);
    if (va != NULL) {
        err = va->get(va, os, creds, ofd, attr, val, v_size, atype);
        goto done;
    }


    //** Lastly look at the actual attributes
    acc.creds = creds; acc.ug = ug; acc.mode = OS_MODE_READ_BLOCKING; acc.filter = filter;
    n = osf_resolve_attr_path(os, ofd->attr_dir, fname, ofd->object_name, attr, ofd->ftype, atype, 20, &acc);
    filter = acc.filter;
    log_printf(15, "fname=%s *v_size=%d resolve=%d\n", fname, *v_size, n);
    if (n != 0) {
        if (*v_size < 0) *val = NULL;
        *v_size = -1;
        err = 1;
        goto done;
    }

    fd = tbx_io_fopen(fname, "r");
    if (fd == NULL) {
        if (*v_size < 0) *val = NULL;
        *v_size = -1;
        err = 1;
        goto done;
    }

    if (*v_size < 0) { //** Need to determine the size
        tbx_io_fseek(fd, 0L, SEEK_END);
        n = tbx_io_ftell(fd);
        tbx_io_fseek(fd, 0L, SEEK_SET);
        if (n < 1) {    //** Either have an error (-1) or an empty file (0)
           *v_size = 0;
            *val = NULL;
            tbx_io_fclose(fd);
            err = (n<0) ? 1 : 0;
            goto done;
        } else {
            *v_size = (n > (-*v_size)) ? -*v_size : n;
            bsize = *v_size + 1;
            log_printf(15, " adjusting v_size=%d n=%d\n", *v_size, n);
            tbx_type_malloc(*val, char, bsize);
         }
    } else {
        bsize = *v_size;
    }

    *v_size = tbx_io_fread(*val, 1, *v_size, fd);
    if (bsize > *v_size) {
        ca = (char *)(*val);    //** Add a NULL terminator in case it may be a string
        ca[*v_size] = 0;
    }

    tbx_io_fclose(fd);

done:
    if ((*v_size) > 0) {
        osaz_attr_filter_apply(osf->osaz, attr, OS_MODE_READ_BLOCKING, val, v_size, filter);
        log_printf(15, "PTR val=%p *val=%s\n", val, (char *)(*val));
    }

    return((flag_missing_as_error == 1) ? err : 0);
}

//***********************************************************************
// osf_get_ma_links - Does the actual attribute retreival when links are
//       encountered
//***********************************************************************

gop_op_status_t osf_get_ma_links(void *arg, int id, int first_link)
{
    osfile_attr_op_t *op = (osfile_attr_op_t *)arg;
    int err, i, atype, n_locks;
    apr_thread_mutex_t *lock_table[op->n+2];
    gop_op_status_t status;

    status = gop_success_status;

    osf_multi_attr_lock(op->os, op->creds, op->fd, op->key, op->n, first_link, lock_table, &n_locks);

    err = 0;
    for (i=0; i<op->n; i++) {
        err += osf_get_attr(op->os, op->creds, op->fd, op->key[i], (void **)&(op->val[i]), &(op->v_size[i]), &atype, NULL, op->fd->realpath, 0);
        if (op->v_size[i] > 0) {
            log_printf(15, "PTR i=%d key=%s val=%s v_size=%d\n", i, op->key[i], (char *)op->val[i], op->v_size[i]);
        } else {
            log_printf(15, "PTR i=%d key=%s val=NULL v_size=%d\n", i, op->key[i], op->v_size[i]);
        }
    }

    osf_multi_unlock(lock_table, n_locks);

    if (err != 0) status = gop_failure_status;

    return(status);
}


//***********************************************************************
// osf_get_multiple_attr_fn - Does the actual attribute retreival
//***********************************************************************

gop_op_status_t osf_get_multiple_attr_fn(void *arg, int id)
{
    osfile_attr_op_t *op = (osfile_attr_op_t *)arg;
    int err, i, j, atype, v_start[op->n], oops;
    gop_op_status_t status;

    status = gop_success_status;

    osf_internal_fd_lock(op->os, op->fd);

    err = 0;
    oops = 0;
    for (i=0; i<op->n; i++) {
        v_start[i] = op->v_size[i];
        atype = 0;
        err += osf_get_attr(op->os, op->creds, op->fd, op->key[i], (void **)&(op->val[i]), &(op->v_size[i]), &atype, op->ug, op->fd->realpath, 0);
        if (op->v_size[i] != 0) {
            log_printf(15, "PTR i=%d key=%s val=%s v_size=%d atype=%d err=%d\n", i, op->key[i], (char *)op->val[i], op->v_size[i], atype, err);
        } else {
            log_printf(15, "PTR i=%d key=%s val=NULL v_size=%d atype=%d err=%d\n", i, op->key[i], op->v_size[i], atype, err);
        }
        if ((atype & OS_OBJECT_SYMLINK_FLAG) > 0) {
            oops=1;
            break;
        }
    }

    osf_internal_fd_unlock(op->os, op->fd);

    if (oops == 1) { //** Multi object locking required
        for (j=0; j<=i; j++) {  //** Clean up any data allocated
            if (v_start[i] < 0) {
                if (op->val[i] != NULL) {
                    tbx_free(op->val[i]);
                    op->val[i] = NULL;
                }
            }
            op->v_size[i] = v_start[i];
        }

        return(osf_get_ma_links(arg, id, i));
    }

    return(status);
}

//***********************************************************************
// osfile_get_attr - Retreives a single object attribute
//   If *v_size < 0 then space is allocated up to a max of abs(v_size)
//   and upon return *v_size contains the bytes loaded
//***********************************************************************

gop_op_generic_t *osfile_get_attr(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *key, void **val, int *v_size)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_attr_op_t *op;

    tbx_type_malloc_clear(op, osfile_attr_op_t, 1);

    op->os = os;
    op->creds = creds;
    op->fd = (osfile_fd_t *)ofd;
    op->key = &(op->key_tmp);
    op->key_tmp = key;
    op->val = val;
    op->v_size = v_size;
    op->n = 1;

    log_printf(15, "PTR val=%p op->val=%p\n", val, op->val);

    return(gop_tp_op_new(osf->tpc, NULL, osf_get_multiple_attr_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// osfile_get_multiple_attrs - Retreives multiple object attribute
//   If *v_size < 0 then space is allocated up to a max of abs(v_size)
//   and upon return *v_size contains the bytes loaded
//***********************************************************************

gop_op_generic_t *osfile_get_multiple_attrs(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char **key, void **val, int *v_size, int n)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_attr_op_t *op;

    tbx_type_malloc_clear(op, osfile_attr_op_t, 1);

    op->os = os;
    op->creds = creds;
    op->fd = (osfile_fd_t *)ofd;
    op->key = key;
    op->val = val;
    op->v_size= v_size;
    op->n = n;

    return(gop_tp_op_new(osf->tpc, NULL, osf_get_multiple_attr_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// osf_get_multiple_attr_immediate_fn - Does the actual attribute retrieval in immediate mode
//***********************************************************************

gop_op_status_t osf_get_multiple_attr_immediate_fn(void *arg, int id)
{
    osfile_attr_op_t *op = (osfile_attr_op_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    int err, i, j, atype, v_start[op->n], oops;
    gop_op_status_t status;
    osfile_open_op_t op_open;
    osfile_fd_t *fd;
    char rpath[OS_PATH_MAX];
    gop_op_status_t op_status;

    status = gop_success_status;

    fd = NULL;

    //** Open the object
    memset(&op_open, 0, sizeof(op_open));
    if (_osf_realpath(op->os, op->path, rpath, 0) == NULL) {
        _op_set_status(status, OP_STATE_FAILURE, ENOENT);
        return(status);
    }
    op_open.os = op->os;
    op_open.creds = op->creds;
    op_open.path = tbx_stk_strdup(op->path);
    op_open.realpath = rpath;
    op_open.id = tbx_stk_strdup(an_cred_get_descriptive_id(op->creds, NULL));
    op_open.fd = &fd;
    op_open.mode = OS_MODE_READ_IMMEDIATE;
    op_open.uuid = 0;
    tbx_random_get_bytes(&(op_open.uuid), sizeof(op_open.uuid));
    op_open.max_wait = 0;

    op_status = osfile_open_object_fn(&op_open, 0);
    if (op_status.op_status != OP_STATE_SUCCESS) {
        if (op_open.id) tbx_free(op_open.id);
        status = op_status;
        notify_printf(osf->olog, 1, op->creds, "ERROR: GETATTR(%s, %s) -- open failed\n", op->path, rpath);
        return(status);
    }

    osf_internal_fd_lock(op->os, fd);

    err = 0;
    oops = 0;
    for (i=0; i<op->n; i++) {
        v_start[i] = op->v_size[i];
        atype = 0;
        err += osf_get_attr(op->os, op->creds, fd, op->key[i], (void **)&(op->val[i]), &(op->v_size[i]), &atype, op->ug, fd->realpath, 0);
        if (op->v_size[i] != 0) {
            log_printf(15, "PTR i=%d key=%s val=%s v_size=%d atype=%d err=%d\n", i, op->key[i], (char *)op->val[i], op->v_size[i], atype, err);
        } else {
            log_printf(15, "PTR i=%d key=%s val=NULL v_size=%d atype=%d err=%d\n", i, op->key[i], op->v_size[i], atype, err);
        }
        if ((atype & OS_OBJECT_SYMLINK_FLAG) > 0) {
            oops=1;
            break;
        }
    }

    osf_internal_fd_unlock(op->os, fd);

    if (oops == 1) { //** Multi object locking required
        for (j=0; j<=i; j++) {  //** Clean up any data allocated
            if (v_start[i] < 0) {
                if (op->val[i] != NULL) {
                    tbx_free(op->val[i]);
                    op->val[i] = NULL;
                }
            }
            op->v_size[i] = v_start[i];
        }

        op->fd = fd;
        status = osf_get_ma_links(arg, id, i);
    }

    //** Close the file
    op_open.cfd = fd;
    osfile_close_object_fn((void *)&op_open, 0);  //** Got to close it as well

    return(status);
}

//***********************************************************************
// osfile_get_multiple_attrs_immediate - Retreives multiple object attribute in immediate mode
//   If *v_size < 0 then space is allocated up to a max of abs(v_size)
//   and upon return *v_size contains the bytes loaded
//***********************************************************************

gop_op_generic_t *osfile_get_multiple_attrs_immediate(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, char **key, void **val, int *v_size, int n)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_attr_op_t *op;

    tbx_type_malloc_clear(op, osfile_attr_op_t, 1);

    op->os = os;
    op->creds = creds;
    op->path = path;
    op->key = key;
    op->val = val;
    op->v_size= v_size;
    op->n = n;

    return(gop_tp_op_new(osf->tpc, NULL, osf_get_multiple_attr_immediate_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// lowlevel_set_attr - Lowlevel routione to set an attribute without cred checks
//     Designed for use with timestamps or other auto touched fields
//***********************************************************************

int lowlevel_set_attr(lio_object_service_fn_t *os, char *attr_dir, char *attr, void *val, int v_size)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    char fname[OS_PATH_MAX];

    snprintf(fname, OS_PATH_MAX, "%s/%s", attr_dir, attr);
    if (v_size < 0) { //** Want to remove the attribute
        if (safe_remove(os, fname) != 0) {
            notify_printf(osf->olog, 1, NULL, "ERROR: LOWLEVEL_SET_ATTR Failed removing attribute attr=%s attr_dir=%s\n", attr, attr_dir);
        }
    } else {
        if (osf_store_attr(os, fname, val, v_size, 0) != 0) return(-1);
    }

    return(0);
}

//***********************************************************************
// osf_set_attr - Sets the attribute given the name and base directory
//     A v_size of -2 removes the attribute from the object itself, even if it's
//     an attribute link.  Any other negative v_size removes it following the links.
//     Virtual attributes get v_size as it is.
//     NOTE: Assumes the ilock_obj and ilock_rp are held!!
//***********************************************************************

int osf_set_attr(lio_object_service_fn_t *os, lio_creds_t *creds, osfile_fd_t *ofd, char *attr, void *val, int v_size, int *atype, int append_val)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    tbx_list_iter_t it;
    lio_os_virtual_attr_t *va;
    osaz_attr_filter_t filter;
    osf_attr_access_t acc;
    int n;
    char *ca;
    char fname[OS_PATH_MAX];

    if (osaz_attr_access(osf->osaz, creds, NULL, ofd->realpath, attr, OS_MODE_WRITE_BLOCKING, &filter) == 0) {
        *atype = 0;
        return(1);
    }

    //** Do a Virtual Attr check
    //** Check the prefix VA's first
    it = tbx_list_iter_search(osf->vattr_prefix, attr, -1);
    tbx_list_next(&it, (tbx_list_key_t **)&ca, (tbx_list_data_t **)&va);
    if (va != NULL) {
        n = (int)(long)va->priv;  //*** HACKERY **** to get the attribute length
        if (strncmp(attr, va->attribute, n) == 0) {  //** Prefix matches
            return(va->set(va, os, creds, ofd, attr, val, v_size, atype));
        }
    }

    //** Now check the normal VA's
    va = apr_hash_get(osf->vattr_hash, attr, APR_HASH_KEY_STRING);
    if (va != NULL) {
        return(va->set(va, os, creds, ofd, attr, val, v_size, atype));
    }

    if (v_size == -2) { //** Want to remove the attribute from the object ignoring if it's a symlink
        if (!osf_attr_key_ok(attr)) return(1);
        if (osaz_attr_remove(osf->osaz, creds, NULL, ofd->realpath, attr) == 0) return(1);
        snprintf(fname, OS_PATH_MAX, "%s/%s", ofd->attr_dir, attr);
        if (safe_remove(os, fname) != 0) {
            notify_printf(osf->olog, 1, NULL, "ERROR: OSF_SET_ATTR v2 Failed removing attribute attr_dir=%s\n", fname);
        }
        return(0);
    }

    acc.creds = creds; acc.ug = NULL; acc.mode = OS_MODE_WRITE_BLOCKING; acc.filter = NULL;
    n = osf_resolve_attr_path(os, ofd->attr_dir, fname, ofd->object_name, attr, ofd->ftype, atype, 20, &acc);
    if (n != 0) {
        log_printf(15, "ERROR resolving path: fname=%s object_name=%s attr=%s\n", fname, ofd->opath, attr);
        notify_printf(osf->olog, 1, NULL, "ERROR: OSF_SET_ATTR Unable to resolve attr_path fname=%s attr=%s atype=%d\n", ofd->opath, attr, *atype);
        return(1);
    }

    if (v_size < 0) {  //** Want to delete the attribute target following the symlinks
        if (osaz_attr_remove(osf->osaz, creds, NULL, ofd->realpath, attr) == 0) return(1);
        if (safe_remove(os, fname) != 0) {
            notify_printf(osf->olog, 1, NULL, "ERROR: OSF_SET_ATTR v1 Failed removing attribute attr_dir=%s\n", fname);
        }
        return(0);
    }

    //** Store the value
    if (lio_os_local_filetype(fname) != OS_OBJECT_FILE_FLAG) {
        if (osaz_attr_create(osf->osaz, creds, NULL, ofd->realpath, attr) == 0) return(1);
    }

    return(osf_store_attr(os, fname, val, v_size, append_val));
}

//***********************************************************************
// osf_set_multiple_attr_fn - Does the actual attribute setting
//***********************************************************************

gop_op_status_t osf_set_multiple_attr_fn(void *arg, int id)
{
    osfile_attr_op_t *op = (osfile_attr_op_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    int err, i, atype, n_locks, did_lock;
    apr_thread_mutex_t *lock_table[op->n+2];  //** Need space for each attr(could be symlinked) and the original path and realpath
    gop_op_status_t status;

    status = gop_success_status;

    osf_multi_attr_lock(op->os, op->creds, op->fd, op->key, op->n, 0, lock_table, &n_locks);
    REBALANCE_2LOCK(op->os, osf, op->fd->object_name, op->fd->realpath, did_lock);

    err = 0;
    for (i=0; i<op->n; i++) {
        if (osf_set_attr(op->os, op->creds, op->fd, op->key[i], op->val[i], op->v_size[i], &atype, 0) != 0) err++;
    }

    os_log_warm_if_needed(osf->olog, op->creds, op->fd->realpath, op->fd->ftype, op->n, op->key, op->v_size);

    osf_multi_unlock(lock_table, n_locks);
    REBALANCE_UNLOCK(osf, did_lock);

    if (err != 0) status = gop_failure_status;

    return(status);
}

//***********************************************************************
// osfile_set_attr - Sets a single object attribute
//   If val == NULL the attribute is deleted
//***********************************************************************

gop_op_generic_t *osfile_set_attr(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char *key, void *val, int v_size)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_attr_op_t *op;

    tbx_type_malloc_clear(op, osfile_attr_op_t, 1);

    op->os = os;
    op->creds = creds;
    op->fd = (osfile_fd_t *)ofd;
    op->key = &(op->key_tmp);
    op->key_tmp = key;
    op->val = &(op->val_tmp);
    op->val_tmp = val;
    op->v_size = &(op->v_tmp);
    op->v_tmp = v_size;
    op->n = 1;

    return(gop_tp_op_new(osf->tpc, NULL, osf_set_multiple_attr_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// osfile_set_multiple_attrs - Sets multiple object attributes
//   If val[i] == NULL for the attribute is deleted
//***********************************************************************

gop_op_generic_t *osfile_set_multiple_attrs(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, char **key, void **val, int *v_size, int n)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_attr_op_t *op;

    tbx_type_malloc_clear(op, osfile_attr_op_t, 1);

    op->os = os;
    op->creds = creds;
    op->fd = (osfile_fd_t *)ofd;
    op->key = key;
    op->val = val;
    op->v_size = v_size;
    op->n = n;

    return(gop_tp_op_new(osf->tpc, NULL, osf_set_multiple_attr_fn, (void *)op, tbx_free, 1));
}


//***********************************************************************
// osf_set_multiple_attr_immediate_fn - Does the actual attribute setting for the quick setattr
//***********************************************************************

gop_op_status_t osf_set_multiple_attr_immediate_fn(void *arg, int id)
{
    osfile_attr_op_t *op = (osfile_attr_op_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    int err, i, atype, n_locks, did_lock;
    apr_thread_mutex_t *lock_table[op->n+2];  //** Need space for potentail symlink attrs and object + realapth
    gop_op_status_t status;
    osfile_fd_t *fd;
    osfile_open_op_t op_open;
    char rpath[OS_PATH_MAX];
    gop_op_status_t op_status;

    status = gop_success_status;

    fd = NULL;

    //** Open the object
    memset(&op_open, 0, sizeof(op_open));
    if (_osf_realpath(op->os, op->path, rpath, 0) == NULL) {
        _op_set_status(status, OP_STATE_FAILURE, ENOENT);
        return(status);
    }
    op_open.os = op->os;
    op_open.creds = op->creds;
    op_open.path = tbx_stk_strdup(op->path);
    op_open.realpath = rpath;
    op_open.id = tbx_stk_strdup(an_cred_get_descriptive_id(op->creds, NULL));
    op_open.fd = &fd;
    op_open.mode = OS_MODE_WRITE_IMMEDIATE;
    op_open.uuid = 0;
    tbx_random_get_bytes(&(op_open.uuid), sizeof(op_open.uuid));
    op_open.max_wait = 0;

    op_status = osfile_open_object_fn(&op_open, 0);
    if (op_status.op_status != OP_STATE_SUCCESS) {
        if (op_open.id) tbx_free(op_open.id);
        status = op_status;
        notify_printf(osf->olog, 1, op->creds, "ERROR: SETATTR(%s, %s) -- open failed\n", op->path, rpath);
        return(status);
    }

    //** Set the attributes
    osf_multi_attr_lock(op->os, op->creds, fd, op->key, op->n, 0, lock_table, &n_locks);
    REBALANCE_2LOCK(op->os, osf, fd->object_name, fd->realpath, did_lock);

    err = 0;
    for (i=0; i<op->n; i++) {
        if (osf_set_attr(op->os, op->creds, fd, op->key[i], op->val[i], op->v_size[i], &atype, 0) != 0) err++;
    }

    os_log_warm_if_needed(osf->olog, op->creds, fd->realpath, fd->ftype, op->n, op->key, op->v_size);

    REBALANCE_UNLOCK(osf, did_lock);
    osf_multi_unlock(lock_table, n_locks);

    //** Close the file
    op_open.cfd = fd;
    osfile_close_object_fn((void *)&op_open, 0);  //** Got to close it as well

    if (err != 0) status = gop_failure_status;

    return(status);
}

//***********************************************************************
// osfile_set_multiple_attrs_immediate - Sets multiple object attributes for a quick setattr
//   If val[i] == NULL for the attribute is deleted
//***********************************************************************

gop_op_generic_t *osfile_set_multiple_attrs_immediate(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, char **key, void **val, int *v_size, int n)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_attr_op_t *op;

    tbx_type_malloc_clear(op, osfile_attr_op_t, 1);

    op->os = os;
    op->creds = creds;
    op->path = path;
    op->key = key;
    op->val = val;
    op->v_size = v_size;
    op->n = n;

    return(gop_tp_op_new(osf->tpc, NULL, osf_set_multiple_attr_immediate_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// osfile_next_attr - Returns the next matching attribute
//***********************************************************************

int osfile_next_attr(os_attr_iter_t *oit, char **key, void **val, int *v_size)
{
    osfile_attr_iter_t *it = (osfile_attr_iter_t *)oit;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)it->os->priv;
    int i, n, atype, slot;
    apr_ssize_t klen;
    lio_os_virtual_attr_t *va;
    struct dirent *entry;
    char rpath[OS_PATH_MAX];
    char *rp;
    lio_os_regex_table_t *rex = it->regex;

    //** Check the VA's 1st
    if (it->realpath) {
        rp = it->realpath;
    } else {  //** We have to protect accessing the FD->realpath
        slot = osf_realpath_lock(it->fd);
        tbx_stk_strncpy(rpath, it->fd->realpath, OS_PATH_MAX, OS_PATH_MAX);
        rp = rpath;
        apr_thread_mutex_unlock(osf->internal_lock[slot]);
    }
    while (it->va_index != NULL) {
        apr_hash_this(it->va_index, (const void **)key, &klen, (void **)&va);
        it->va_index = apr_hash_next(it->va_index);
        for (i=0; i<rex->n; i++) {
            n = (rex->regex_entry[i].fixed == 1) ? strcmp(rex->regex_entry[i].expression, va->attribute) : regexec(&(rex->regex_entry[i].compiled), va->attribute, 0, NULL, 0);
            if (n == 0) { //** got a match
                n = it->v_max;
                osf_internal_fd_lock(it->fd->os, it->fd);
                if (osf_get_attr(it->fd->os, it->creds, it->fd, va->attribute, val, &n, &atype, NULL, rp, 1) == 0) {
                    osf_internal_fd_unlock(it->fd->os, it->fd);
                    *v_size = n;
                    *key = tbx_stk_strdup(va->attribute);
                    return(0);
                }
                osf_internal_fd_unlock(it->fd->os, it->fd);
            }
        }
    }

    if (it->d == NULL) {
        log_printf(0, "ERROR: it->d=NULL\n");
        return(-1);
    }

    while ((entry = readdir(it->d)) != NULL) {
        //** A stored file with a virtual attribute's name, like system.inode, is read through the virtual attribute,
        //** so the loop above already returned it if it matched.  The table doesn't change once the service is up.
        if (apr_hash_get(osf->vattr_hash, entry->d_name, APR_HASH_KEY_STRING) != NULL) continue;

        for (i=0; i<rex->n; i++) {
            n = (rex->regex_entry[i].fixed == 1) ? strcmp(rex->regex_entry[i].expression, entry->d_name) : regexec(&(rex->regex_entry[i].compiled), entry->d_name, 0, NULL, 0);
            log_printf(15, "key=%s match=%d\n", entry->d_name, n);
            if (n == 0) {
                if ((strncmp(entry->d_name, FILE_ATTR_PREFIX, FILE_ATTR_PREFIX_LEN) == 0) ||
                        (strcmp(entry->d_name, ".") == 0) || (strcmp(entry->d_name, "..") == 0)) n = 1;
            }

            if (n == 0) { //** got a match
                n = it->v_max;
                osf_internal_fd_lock(it->fd->os, it->fd);
                if (osf_get_attr(it->fd->os, it->creds, it->fd, entry->d_name, val, &n, &atype, NULL, rp, 1) == 0) {
                    osf_internal_fd_unlock(it->fd->os, it->fd);
                    *v_size = n;
                    *key = tbx_stk_strdup(entry->d_name);
                    log_printf(15, "key=%s val=%s\n", *key, (char *)(*val));
                    return(0);
                }
                osf_internal_fd_unlock(it->fd->os, it->fd);
            }
        }
    }

    return(-1);
}

//***********************************************************************
// osfile_create_attr_iter - Creates an attribute iterator
//   Each entry in the attr table corresponds to a different regex
//   for selecting attributes
//***********************************************************************

os_attr_iter_t *osfile_create_attr_iter(lio_object_service_fn_t *os, lio_creds_t *creds, os_fd_t *ofd, lio_os_regex_table_t *attr, int v_max)
{
    osfile_fd_t *fd = (osfile_fd_t *)ofd;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_attr_iter_t *it;

    tbx_type_malloc_clear(it, osfile_attr_iter_t, 1);

    it->os = os;

    //** This is a real kludge but the only option since APR doesn't support a hash iterator destroy function.  The only way to do it
    //** is create a memory pool just for the hash iterator and destroy it when the attr iter is destroyed.
    //** If this isn't done and you use the osf->mpool you end up with a slow memory accumulator and also need to add locks to protect the
    //** the shared mpoll since they aren't thread safe
    assert_result(tbx_apr_pool_create(&(it->mpool), NULL), APR_SUCCESS);
    it->va_index = apr_hash_first(it->mpool, osf->vattr_hash);

    osf_internal_fd_lock(os, fd);  //** The attr_dir changes if the object is renamed
    it->d = opendir(fd->attr_dir);
    osf_internal_fd_unlock(os, fd);
    it->regex = attr;
    it->fd = fd;
    it->creds = creds;
    it->v_max = v_max;

    return((os_attr_iter_t *)it);
}

//***********************************************************************
// osfile_destroy_attr_iter - Destroys an attribute iterator
//***********************************************************************

void osfile_destroy_attr_iter(os_attr_iter_t *oit)
{
    osfile_attr_iter_t *it = (osfile_attr_iter_t *)oit;
    if (it->d != NULL) closedir(it->d);

    tbx_apr_pool_destroy(it->mpool);
    tbx_free(it);
}

//***********************************************************************
// osfile_next_object_serial - Returns the iterators next matching object
//***********************************************************************

int osfile_next_object_serial(os_object_iter_t *oit, char **fname, int *prefix_len)
{
    osf_object_iter_t *it = (osf_object_iter_t *)oit;
    osfile_attr_iter_t *ait;
    osfile_open_op_t op;
    osfile_attr_op_t aop;
    gop_op_status_t status;
    int ftype, dir_change;

    ftype = osf_next_object(it, fname, prefix_len, &dir_change);

    if (*fname != NULL) {
        if (it->n_list < 0) {  //** Attr regex mode
            if (it->it_attr != NULL) {
                if (*(it->it_attr) != NULL) osfile_destroy_attr_iter(*(it->it_attr));
                if (it->fd != NULL) {
                    op.os = it->os;
                    op.cfd = it->fd;
                    osfile_close_object_fn((void *)&op, 0);
                    it->fd = NULL;
                }

                log_printf(15, "making new iterator\n");
                op.os = it->os;
                op.creds = it->creds;
                op.path = tbx_stk_strdup(*fname);
                op.fd = (osfile_fd_t **)&(it->fd);
                op.mode = OS_MODE_READ_IMMEDIATE;
                op.id = NULL;
                op.max_wait = 0;
                op.uuid = 0;
                op.ug = &(it->ug);
                op.realpath = it->realpath;
                tbx_random_get_bytes(&(op.uuid), sizeof(op.uuid));
                status = osfile_open_object_fn(&op, 0);
                if (status.op_status != OP_STATE_SUCCESS) {
                    tbx_free(*fname); *fname = NULL;
                    return(-1);
                }
                log_printf(15, "after object open it->rp=%s\n", it->realpath);
                ait = osfile_create_attr_iter(it->os, it->creds, it->fd, it->attr, it->v_max);
                *(it->it_attr) = ait;
                ait->ug = &(it->ug);
                ait->realpath = it->realpath;
            }
        } else if (it->n_list > 0) {  //** Fixed list mode
            op.os = it->os;
            op.creds = it->creds;
            op.path = tbx_stk_strdup(*fname);
            op.fd = (osfile_fd_t **)&(it->fd);
            op.mode = OS_MODE_READ_IMMEDIATE;
            op.id = NULL;
            op.max_wait = 0;
            op.uuid = 0;
            op.ug = &(it->ug);
            op.realpath = it->realpath;
            tbx_random_get_bytes(&(op.uuid), sizeof(op.uuid));
            status = osfile_open_object_fn(&op, 0);
            if (status.op_status != OP_STATE_SUCCESS) {
                tbx_free(*fname); *fname = NULL;
                return(-1);
            }

            aop.os = it->os;
            aop.creds = it->creds;
            aop.fd = (os_fd_t *)it->fd;
            aop.key = it->key;
            aop.ug = &(it->ug);
            aop.realpath = it->realpath;

            aop.val = it->val;
            aop.v_size = it->v_size;
            memcpy(it->v_size, it->v_size_user, sizeof(int)*it->n_list);
            aop.n = it->n_list;
            osf_get_multiple_attr_fn(&aop, 0);

            op.os = it->os;
            op.cfd = it->fd;
            osfile_close_object_fn((void *)&op, 0);
            it->fd = NULL;

        }

        return(ftype);
    }

    return(0);
}

//***********************************************************************
// osfile_next_object_parallel - Returns the iterators next matching object
//***********************************************************************

int osfile_next_object_parallel(os_object_iter_t *oit, char **fname, int *prefix_len)
{
    osf_object_iter_t *it = (osf_object_iter_t *)oit;
    piter_t *piter = it->piter;
    int slot = piter->attr_curr_slot;
    piq_attr_t *pa = piter->attr_curr;
    int i, ftype;

    if (slot == -1) return(0);  //** Nothing left to do

    //** See if we load the next one
    if (pa[slot].len == 0) {
        if (tbx_que_get(piter->que_attr, pa, TBX_QUE_BLOCK) != 0) {
            piter->attr_curr_slot = -1;
            return(0);  //** Nothing left so kick out
        }
        slot = 0;
    }

    ftype = pa[slot].len; slot++;  //**Base slot is the ftype
    *prefix_len = pa[slot].len; *fname = (char *)pa[slot].value; slot++;  //** The next is the fname and prefix_len

    //**Now peel off the attrs
    for (i=0; i<it->n_list; i++) {
        it->v_size[i] = pa[slot].len;
        it->val[i] = pa[slot].value;
        slot++;
    }

    piter->attr_curr_slot = slot;  //** Update the slot
    return(ftype);
}

//***********************************************************************
// osfile_next_object - Returns the iterators next matching object
//***********************************************************************

int osfile_next_object(os_object_iter_t *oit, char **fname, int *prefix_len)
{
    osf_object_iter_t *it = (osf_object_iter_t *)oit;

    return(it->next_object(oit, fname, prefix_len));
}

//***********************************************************************
// osfile_create_object_iter - Creates an object iterator to selectively
//  retreive object/attribute combinations
//
//***********************************************************************

os_object_iter_t *osfile_create_object_iter(lio_object_service_fn_t *os, lio_creds_t *creds, lio_os_regex_table_t *path, lio_os_regex_table_t *object_regex, int object_types,
        lio_os_regex_table_t *attr, int recurse_depth, os_attr_iter_t **it_attr, int v_max)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osf_object_iter_t *it;
    osf_obj_level_t *itl;
    char fname[OS_PATH_MAX];
    int i;

    if (path == NULL) return(NULL);

    tbx_type_malloc_clear(it, osf_object_iter_t, 1);

    it->os = os;
    it->table = path;
    it->object_regex = object_regex;
    it->recurse_depth = recurse_depth;
    it->max_level = path->n + recurse_depth;
    it->creds = creds;
    it->prev_match_prefix = -1;
    it->next_object = osfile_next_object_serial;

    osaz_ug_hint_init(osf->osaz, it->creds, &(it->ug));
    it->ug.creds = creds;
    osaz_ug_hint_set(osf->osaz, it->creds, &(it->ug));

    it->v_max = v_max;
    it->attr = attr;
    it->it_attr = it_attr;
    if (it_attr != NULL) *it_attr = NULL;
    it->n_list = (it_attr == NULL) ? 0 : -1;  //**  Using the attr iter if -1
    it->recurse_stack = tbx_stack_new();
    it->object_types = object_types;
    if (object_types & OS_OBJECT_FOLLOW_SYMLINK_FLAG) { //** Following symlinks so setup the hash
        tbx_apr_pool_create(&it->mpool, NULL);
        it->symlink_loop = apr_hash_make(it->mpool);
    }

    //** See if we need to filter out some objects
    if (object_types & OS_OBJECT_NO_SYMLINK_FLAG) it->skip_object_types |= OS_OBJECT_SYMLINK_FLAG;
    if (object_types & OS_OBJECT_NO_BROKEN_LINK_FLAG) it->skip_object_types |= OS_OBJECT_BROKEN_LINK_FLAG;

    tbx_type_malloc_clear(it->level_info, osf_obj_level_t, it->table->n);
    for (i=0; i<it->table->n; i++) {
        itl = &(it->level_info[i]);
        itl->firstpass = 1;
        itl->preg = &(path->regex_entry[i].compiled);
        if (path->regex_entry[i].fixed == 1) {
            itl->fragment = path->regex_entry[i].expression;
            itl->fixed_prefix = path->regex_entry[i].fixed_prefix;
        }
    }

    if (it->table->n == 1) { //** Single level so check if a fixed path and if so tweak things
        if ((itl->fragment != NULL) && (itl->fixed_prefix > 0)) itl->fixed_prefix--;
    }

    if (object_regex != NULL) it->object_preg = &(object_regex->regex_entry[0].compiled);

//log_printf(0, "OBJITER: n=%d\n", it->table->n);
    if (it->table->n > 0) {
        itl = &(it->level_info[0]);
        itl->path[0] = '\0';
//log_printf(0, "OBJITER: fragment=%s\n", itl->fragment);
//log_printf(0, "OBJITER: file_path=%s\n", itl->fragment);
        snprintf(fname, OS_PATH_MAX, "/%s", itl->fragment);
        itl->realpath[0] = '\0';
        itl->d = my_opendir(osf->file_path, itl->fragment);
        itl->curr_pos = my_telldir(itl->d);
        itl->firstpass = 1;
    }

    return((os_object_iter_t *)it);
}

//***********************************************************************
// osfile_create_object_iter_alist - Creates an object iterator to selectively
//     retreive object/attribute from a fixed attr list
//
//     If using a parallel iterator then additional threads are lauched in
//     the background to generate the fnames(piter_fname_thread) which
//     feeds a collection of threads(piter_attr_thread) fetching the attributes.
//     The piter_attr_threads combine the fname and the attributes and place
//     them on an ouput queue which the parallel osfile_next_object_parallel()
//     routine fetches them
//***********************************************************************

os_object_iter_t *osfile_create_object_iter_alist(lio_object_service_fn_t *os, lio_creds_t *creds, lio_os_regex_table_t *path, lio_os_regex_table_t *object_regex, int object_types,
        int recurse_depth, char **key, void **val, int *v_size, int n_keys)
{
    osf_object_iter_t *it;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int i, n;

    //** Use the regex attr version to make the base struct
    it = osfile_create_object_iter(os, creds, path, object_regex, object_types, NULL, recurse_depth, NULL, 0);
    if (it == NULL) return(NULL);

    if (n_keys < 1) return(it);

    //** Tweak things for the fixed key list
    it->n_list = n_keys;
    it->key = key;
    it->val = val;
    it->v_size = v_size;
    tbx_type_malloc_clear(it->v_size_user, int, it->n_list);
    memcpy(it->v_size_user, v_size, sizeof(int)*it->n_list);

    it->v_fixed = 1;
    for (i=0; i < n_keys; i++) {
        if (v_size[i] < 0) {
            it->v_fixed = 0;
            break;
        }
    }

    //** See if we need to setup for a parallel iter
    if (osf->piter_enable) {
        tbx_type_malloc_clear(it->piter, piter_t, 1);
        if ((object_types & OS_OBJECT_SYMLINK_FLAG) == 0) { //** We might be able short circuit some steps
            if (attr_list_is_special(os, key, n_keys) == 0) it->piter->optimized_enable = 1;
        }
        it->piter->que_fname = tbx_que_create(osf->n_piter_que_fname, sizeof(piq_fname_t)*(osf->n_piter_fname_size+1));
        n = (it->n_list+2) * (osf->n_piter_que_attr + 1);  //** The (n_list+2) is for the ftype and fname which are the first 2 and the last +1 is used as an fname terminator
        it->piter->que_attr = tbx_que_create(osf->n_piter_que_attr, sizeof(piq_attr_t) * n);
        tbx_type_malloc_clear(it->piter->attr_curr, piq_attr_t, n);
        assert_result(tbx_apr_pool_create(&(it->piter->mpool), NULL), APR_SUCCESS);
        tbx_type_malloc_clear(it->piter->attr_workers, apr_thread_t *, osf->n_piter_threads);
        tbx_atomic_set(it->piter->n_active, osf->n_piter_threads);
        for (i=0; i<osf->n_piter_threads; i++) {
            tbx_thread_create_assert(&(it->piter->attr_workers[i]), NULL, piter_attr_thread, (void *)it, it->piter->mpool);
        }
        tbx_thread_create_assert(&(it->piter->fname_worker), NULL, piter_fname_thread, (void *)it, it->piter->mpool);
        it->next_object = osfile_next_object_parallel;
    }

    return(it);
}

//***********************************************************************
// osfile_destroy_object_iter - Destroy the object iterator
//***********************************************************************

void osfile_destroy_object_iter(os_object_iter_t *oit)
{
    osf_object_iter_t *it = (osf_object_iter_t *)oit;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)it->os->priv;
    osf_obj_level_t *itl;
    osfile_open_op_t open_op;
    apr_hash_index_t *hi;
    void *key, *val;
    apr_ssize_t klen;
    apr_status_t value;
    char *fname;
    int i, ftype;

    //** Shutdown the piter if enabled
    if (it->piter) {
        //** Flag us as finished
        tbx_atomic_set(it->piter->abort, 1);
        tbx_que_set_finished(it->piter->que_fname);

        //** Wait for the fname thread to complete
        apr_thread_join(&value, it->piter->fname_worker);

        //** Drop everything on the attr que
        while ((ftype = osfile_next_object(oit, &fname, &i)) > 0) {
            for (i=0; i<it->n_list; i++) {
                if (it->v_size[i] > 0) tbx_free(it->val[i]);
            }
            tbx_free(fname);
        }

        //** Wait for the threads to complete
        for (i=0; i<osf->n_piter_threads; i++) {
            apr_thread_join(&value, it->piter->attr_workers[i]);
        }
        tbx_free(it->piter->attr_workers);
        tbx_free(it->piter->attr_curr);

        //** Tear down the piter
        tbx_que_destroy(it->piter->que_fname);
        tbx_que_destroy(it->piter->que_attr);
        tbx_apr_pool_destroy(it->piter->mpool);
        tbx_free(it->piter);
    }

    //** Close any open directories
    for (i=0; i<it->table->n; i++) {
        if (it->level_info[i].d != NULL) my_closedir(it->level_info[i].d);
    }

    while ((itl = (osf_obj_level_t *)tbx_stack_pop(it->recurse_stack)) != NULL) {
        my_closedir(itl->d);
        tbx_free(itl);
    }

    if (it->it_attr != NULL) {
        if (*it->it_attr != NULL) osfile_destroy_attr_iter(*(it->it_attr));
    }

    if (it->fd != NULL) {
        open_op.cfd = it->fd;
        open_op.os = it->os;
        osfile_close_object_fn(&open_op, 0);
    }

    if (it->v_size_user != NULL) tbx_free(it->v_size_user);

    if (it->object_types & OS_OBJECT_FOLLOW_SYMLINK_FLAG) { //** Following symlinks so cleanup
        for (hi = apr_hash_first(NULL, it->symlink_loop); hi != NULL; hi = apr_hash_next(hi)) {
            apr_hash_this(hi, (const void **)&key, &klen, &val);
            tbx_free(key);
        }
        tbx_apr_pool_destroy(it->mpool);  //** This should also destroy the hash
    }

    osaz_ug_hint_free(osf->osaz, it->creds, &(it->ug));

    tbx_stack_free(it->recurse_stack, 1);
    tbx_free(it->level_info);
    tbx_free(it);
}


//***********************************************************************
// osfile_free_open - Frees an open object
//***********************************************************************

void osfile_free_open(void *arg)
{
    osfile_open_op_t *op = (osfile_open_op_t *)arg;

    if (op->path != NULL) tbx_free(op->path);
    if (op->id != NULL) tbx_free(op->id);

    tbx_free(op);
}

//***********************************************************************
// osfile_open_object - Opens an object
//***********************************************************************

gop_op_status_t osfile_open_object_fn(void *arg, int id)
{
    osfile_open_op_t *op = (osfile_open_op_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    osfile_fd_t *fd;
    int ftype, err, can_access;
    char fname[OS_PATH_MAX];
    char rpath[OS_PATH_MAX];
    char *rp;
    gop_op_status_t status;

    log_printf(15, "Attempting to open object=%s\n", op->path);
    *op->fd = NULL;
    snprintf(fname, OS_PATH_MAX, "%s%s", osf->file_path, op->path);
    ftype = lio_os_local_filetype(fname);
    if (ftype <= 0) {
        _op_set_status(status, OP_STATE_FAILURE, ENOENT);
        tbx_free(op->path);
        op->path = NULL;  //** Make sure it's not accidentally freed twice
        return(status);
    }

    rp = (op->realpath) ? op->realpath : _osf_realpath(op->os, op->path, rpath, 1);
    if ((rp != NULL) && (op->realpath) && (ftype & OS_OBJECT_SYMLINK_FLAG)) {
        //** The realpath we were given is the link's own, but the object opened is where it leads, so that has to
        //** be in the namespace too
        if (_osf_realpath(op->os, op->path, rpath, 1) == NULL) rp = NULL;
    }
    if (rp == NULL) {  //** It just got moved or removed, or leads out of the namespace
        _op_set_status(status, OP_STATE_FAILURE, ENOENT);
        tbx_free(op->path);
        op->path = NULL;  //** Make sure it's not accidentally freed twice
        return(status);
    }
    //** 1 means we can only see the name.  That's enough to open it for reading, like for a listing, but the attributes
    //** are each checked when they're read.  Writing it, or locking it for writing, takes full access
    can_access = osaz_object_access(osf->osaz, op->creds, op->ug, rp, op->mode);
    if ((can_access == 0) || ((can_access < 2) && (op->mode & (OS_MODE_WRITE_IMMEDIATE|OS_MODE_WRITE_BLOCKING))))  {
        _op_set_status(status, OP_STATE_FAILURE, EACCES);
        tbx_free(op->path);
        op->path = NULL;  //** Make sure it's not accidentally freed twice
        return(status);
    }

    tbx_type_malloc_clear(fd, osfile_fd_t, 1);

    osf_retrieve_lock(op->os, rp, &(fd->ilock_rp));
    osf_retrieve_lock(op->os, op->path, &(fd->ilock_obj));

    fd->os = op->os;
    fd->ftype = ftype;
    fd->mode = op->mode & OS_MODE_BASE_MODES;  //** We ignore any lock modifier
    fd->object_name = op->path;
    fd->opath = op->path;   //** This is never changed even under a rename and is safe to use everywhere for logging
    fd->id = op->id;
    fd->uuid = op->uuid;
    strncpy(fd->realpath, rp, OS_PATH_MAX-1); fd->realpath[OS_PATH_MAX-1] = '\0';
    fd->attr_dir = object_attr_dir(op->os, osf->file_path, fd->object_name, ftype);

    //** Add us to the open file list. This has to be done before getting the lock so if we have to
    //** wait for it and the object is renamed while we're waiting then our paths are also updated.
    apr_thread_mutex_lock(osf->open_fd_lock);
    tbx_list_insert(osf->open_fd_obj, fd->object_name, fd);
    tbx_list_insert(osf->open_fd_rp, fd->realpath, fd);
    apr_thread_mutex_unlock(osf->open_fd_lock);

    err = 0;
    if (lio_os_local_filetype(fname) <= 0) {  //** It was renamed before we made it on the list
        err = ENOENT;
    } else if (full_object_lock(FOL_OS, osf->os_lock, fd, fd->mode, op->max_wait, 1) != 0) {  //** Do a full lock if needed
        err = ETIMEDOUT;   //** Either a timeout or abort occured
        notify_printf(osf->olog, 1, op->creds, "ERROR: osfile_open_object_fn -- failed getting lock! fname=%s mode=%d max_wait=%d\n", op->path, op->mode, op->max_wait);
    }

    log_printf(15, "err=%d fname=%s uuid=" LU " max_wait=%d fd=%p fd->fol=%p\n", err, fd->opath, fd->uuid, op->max_wait, fd, fd->fol);
    if (err != 0) {
        apr_thread_mutex_lock(osf->open_fd_lock);
        tbx_list_remove(osf->open_fd_obj, fd->object_name, fd);
        tbx_list_remove(osf->open_fd_rp, fd->realpath, fd);
        apr_thread_mutex_unlock(osf->open_fd_lock);

        *(op->fd) = NULL;
        if (fd->object_name != fd->opath) tbx_free(fd->object_name);  //** These are different if it was renamed while waiting
        tbx_free(fd->attr_dir);
        tbx_free(fd);
        tbx_free(op->path);
        op->path = NULL;  //** Make sure it's not accidentally freed twice
        _op_set_status(status, OP_STATE_FAILURE, err);
        return(status);
    } else {
        *(op->fd) = (os_fd_t *)fd;
        op->path = NULL;  //** This is now used by the fd
        op->id = NULL;
        status = gop_success_status;
        if ((fd->mode & (OS_MODE_READ_BLOCKING|OS_MODE_WRITE_BLOCKING)) != 0)  tbx_notify_printf(osf->olog, 1, fd->id, "OBJECT_OPEN: fname=%s mode=%d\n",fd->opath, fd->mode);
    }

    return(status);
}

//***********************************************************************
//  osfile_open_object - Makes the open file op
//***********************************************************************

gop_op_generic_t *osfile_open_object(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, int mode, char *id, os_fd_t **pfd, int max_wait)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_open_op_t *op;

    tbx_type_malloc_clear(op, osfile_open_op_t, 1);

    op->os = os;
    op->creds = creds;
    op->path = tbx_stk_strdup(path);
    op->fd = (osfile_fd_t **)pfd;
    op->max_wait = max_wait;
    op->mode = mode;
    op->id = (id == NULL) ? tbx_stk_strdup(osf->host_id) : tbx_stk_strdup(id);
    op->uuid = 0;
    tbx_random_get_bytes(&(op->uuid), sizeof(op->uuid));

    return(gop_tp_op_new(osf->tpc, NULL, osfile_open_object_fn, (void *)op, osfile_free_open, 1));
}

//***********************************************************************
// osfile_abort_open_object_fn - Performs the actual open abort operation
//***********************************************************************

gop_op_status_t osfile_abort_open_object_fn(void *arg, int id)
{
    osfile_open_op_t *op = (osfile_open_op_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    gop_op_status_t status;
    fobj_lock_t *fol;
    fobj_lock_task_t *handle;
    tbx_list_iter_t it;
    char *key;

    if (op->mode == OS_MODE_READ_IMMEDIATE) return(gop_success_status);

    apr_thread_mutex_lock(osf->os_lock->fobj_lock);

    //** Find the task in a pending list and remove it.  The lock table is keyed by the realpath, which isn't the path
    //** that was opened if it went through a symlink, and can change while the open waits if the object is renamed.  So
    //** look for our open's UUID in all of them.  Only objects with blocking locks are in the table so it's short.
    status = gop_failure_status;
    it = tbx_list_iter_search(osf->os_lock->fobj_table, NULL, 0);
    while ((status.op_status != OP_STATE_SUCCESS) && (tbx_list_next(&it, (tbx_list_key_t **)&key, (tbx_list_data_t **)&fol) == 0)) {
        tbx_stack_move_to_top(fol->pending_stack);
        while ((handle = (fobj_lock_task_t *)tbx_stack_get_current_data(fol->pending_stack)) != NULL) {
            if (handle->fd->uuid == op->uuid) {
                tbx_stack_delete_current(fol->pending_stack, 1, 0);
                status = gop_success_status;
                handle->abort = 1;
                apr_thread_cond_signal(handle->cond);   //** They will wake up when fobj_lock is released
                fobj_wake_next(fol);                    //** And they could have been holding up the person behind them
                break;
            }
            tbx_stack_move_down(fol->pending_stack);
        }
    }

    apr_thread_mutex_unlock(osf->os_lock->fobj_lock);

    return(status);
}


//***********************************************************************
//  osfile_abort_open_object - Aborts an ongoing open file op
//***********************************************************************

gop_op_generic_t *osfile_abort_open_object(lio_object_service_fn_t *os, gop_op_generic_t *gop)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    gop_thread_pool_op_t *tpop = gop_get_tp(gop);

    return(gop_tp_op_new(osf->tpc, NULL, osfile_abort_open_object_fn, tpop->arg, NULL, 1));
}


//***********************************************************************
// osfile_close_object - Closes an object
//***********************************************************************

gop_op_status_t osfile_close_object_fn(void *arg, int id)
{
    osfile_open_op_t *op = (osfile_open_op_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->cfd->os->priv;
    int umode;
    gop_op_status_t lstatus;
    osfile_lock_user_op_t lop;

    if (op->cfd == NULL) return(gop_success_status);

    if ((op->cfd->mode & (OS_MODE_READ_BLOCKING|OS_MODE_WRITE_BLOCKING)) != 0)  tbx_notify_printf(osf->olog, 1, op->cfd->id, "OBJECT_CLOSE: fname=%s mode=%d\n",op->cfd->opath, op->cfd->mode);

    //** Need to protect the realpath in the user unlock operation
    full_object_unlock(FOL_OS, osf->os_lock, op->cfd, op->cfd->mode, 1);
    umode = tbx_atomic_get(op->cfd->user_mode);
    if (umode != 0) {
        if (umode & OS_MODE_PENDING) { //** We have a pending user lock we need to fail and wait for it to complete
            memset(&lop, 0, sizeof(lop));
            lop.fd = op->cfd;
            lop.os = op->cfd->os;
            lstatus = osfile_abort_lock_user_object_fn(&lop, 1234);
            if (lstatus.op_status != OP_STATE_SUCCESS) {
                tbx_notify_printf(osf->olog, 1, op->cfd->id, "OBJECT_CLOSE_FLOCK_PENDING: ERROR aborting lock! fname=%s\n", op->cfd->opath);
            } else {
                tbx_notify_printf(osf->olog, 1, op->cfd->id, "OBJECT_CLOSE_FLOCK_PENDING: fname=%s\n", op->cfd->opath);
            }

            //** Got to wait for it to clear even if the abort failed. The flock could have squeaked in and removed
            //** itself from the abort list but may not have yet updated the mode.
            umode = tbx_atomic_get(op->cfd->user_mode);
            while (umode & OS_MODE_PENDING) {
                usleep(10000);
                umode = tbx_atomic_get(op->cfd->user_mode);
            }

            //** Make sure we don't need to unlock if something squeaked in
            umode = tbx_atomic_get(op->cfd->user_mode);
            if (umode != 0) full_object_unlock(FOL_USER, osf->os_lock_user, op->cfd, umode, 1);
        } else {
            tbx_notify_printf(osf->olog, 1, op->cfd->id, "OBJECT_CLOSE_FLOCK: fname=%s user_mode=%d\n", op->cfd->opath, umode);
            //** Need to protect the realpath in the user unlock operation
            full_object_unlock(FOL_USER, osf->os_lock_user, op->cfd, umode, 1);
        }
    }

    //** No need to lock object_name since if a rename is occurring the open_fd_lock is held
    apr_thread_mutex_lock(osf->open_fd_lock);
    tbx_list_remove(osf->open_fd_obj, op->cfd->object_name, op->cfd);
    tbx_list_remove(osf->open_fd_rp, op->cfd->realpath, op->cfd);
    apr_thread_mutex_unlock(osf->open_fd_lock);

    //** Safe to use the object_name here without the lock since no one knows about the FD anymore
    if (op->cfd->object_name != op->cfd->opath) tbx_free(op->cfd->object_name);  //** these are different if the file was moved while open
    tbx_free(op->cfd->opath);
    tbx_free(op->cfd->attr_dir);
    tbx_free(op->cfd->id);
    tbx_free(op->cfd);

    return(gop_success_status);
}

//***********************************************************************
//  osfile_close_object - Makes the open file op
//***********************************************************************

gop_op_generic_t *osfile_close_object(lio_object_service_fn_t *os, os_fd_t *ofd)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_open_op_t *op;

    tbx_type_malloc_clear(op, osfile_open_op_t, 1);

    op->os = os;
    op->cfd = (osfile_fd_t *)ofd;

    return(gop_tp_op_new(osf->tpc, NULL, osfile_close_object_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// osfile_lock_user_object_fn - Applies a user lock on the object
//***********************************************************************

gop_op_status_t osfile_lock_user_object_fn(void *arg, int id)
{
    osfile_lock_user_op_t *op = (osfile_lock_user_op_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    int err, umode;
    gop_op_status_t status;
    apr_time_t dt;

    umode = tbx_atomic_get(op->fd->user_mode);
    dt = apr_time_now();

    if (umode != 0) { //** Already have a lock so see how we change it
        if (umode & OS_MODE_PENDING) {
            tbx_notify_printf(osf->olog, 1, op->fd->id, "FLOCK: ERROR: Pending mode!! fname=%s umode=%d\n",op->fd->opath, umode);
            err = 1;
            return(gop_failure_status);
        } else if (op->mode & OS_MODE_UNLOCK) { //** Got an unlock operation
            tbx_notify_printf(osf->olog, 1, op->fd->id, "FLOCK: UNLOCK fname=%s user_mode=%d\n",op->fd->opath, umode);
            full_object_unlock(FOL_USER, osf->os_lock_user, op->fd, umode, 1);
            tbx_atomic_set(op->fd->user_mode, op->mode);
            return(gop_success_status);
        } else if (umode & OS_MODE_READ_BLOCKING) {
            if (op->mode & OS_MODE_WRITE_BLOCKING) {
                tbx_notify_printf(osf->olog, 1, op->fd->id, "FLOCK: UPGRADE-START fname=%s curr_user_mode=%d new_user_mode=%d\n",op->fd->opath, umode, op->mode);
                full_object_unlock(FOL_USER, osf->os_lock_user, op->fd, umode, 1);
                tbx_notify_printf(osf->olog, 1, op->fd->id, "FLOCK: UPGRADE-UNLOCK fname=%s curr_user_mode=%d new_user_mode=%d\n",op->fd->opath, umode, op->mode);
                tbx_atomic_set(op->fd->user_mode, OS_MODE_PENDING);
                err = full_object_lock(FOL_USER, osf->os_lock_user, op->fd, op->mode, op->max_wait, 1);
                tbx_notify_printf(osf->olog, 1, op->fd->id, "FLOCK: UPGRADE-RELOCK fname=%s curr_user_mode=%d new_user_mode=%d err=%d\n",op->fd->opath, umode, op->mode, err);
                dt = apr_time_now() - dt;
                if (err == 0) {
                    tbx_notify_printf(osf->olog, 1, op->fd->id, "FLOCK: LOCK fname=%s user_mode=%d dt=" TT "\n", op->fd->opath, op->mode, apr_time_sec(dt));
                    tbx_atomic_set(op->fd->user_mode, op->mode);
                    status = gop_success_status;
                } else {
                    tbx_notify_printf(osf->olog, 1, op->fd->id, "FLOCK: ERROR: LOCK fname=%s new_mode=%d old_mode=%d dt=" TT "\n",op->fd->opath, op->mode, umode, apr_time_sec(dt));
                    tbx_atomic_set(op->fd->user_mode, 0);
                    status = gop_failure_status;
                }
                return(status);
            }
            return(gop_success_status);
        } else if (umode & OS_MODE_WRITE_BLOCKING) {
            if (op->mode & OS_MODE_READ_BLOCKING) {
                full_object_downgrade_lock(FOL_USER, osf->os_lock_user, op->fd);
                tbx_notify_printf(osf->olog, 1, op->fd->id, "FLOCK: DOWNGRADE-LOCK fname=%s user_mode=%d\n",op->fd->opath, op->mode);
                tbx_atomic_set(op->fd->user_mode, op->mode);
            }
            return(gop_success_status);
        }
    } else if (op->mode & OS_MODE_UNLOCK) {  //** No previous lock held so just ignore it
        dt = apr_time_now() - dt;
        tbx_notify_printf(osf->olog, 1, op->fd->id, "FLOCK: NOLOCK fname=%s user_mode=%d dt=" TT "\n", op->fd->opath, op->mode, apr_time_sec(dt));
        return(gop_success_status);
    }

    tbx_atomic_set(op->fd->user_mode, OS_MODE_PENDING);
    err = full_object_lock(FOL_USER, osf->os_lock_user, op->fd, op->mode, op->max_wait, 1);
    dt = apr_time_now() - dt;
    if (err == 0) {
        tbx_notify_printf(osf->olog, 1, op->fd->id, "FLOCK: LOCK fname=%s user_mode=%d dt=" TT "\n", op->fd->opath, op->mode, apr_time_sec(dt));
        tbx_atomic_set(op->fd->user_mode, op->mode);
        status = gop_success_status;
    } else {
        tbx_notify_printf(osf->olog, 1, op->fd->id, "FLOCK: ERROR: LOCK fname=%s new_mode=%d old_mode=%d dt=" TT "\n",op->fd->opath, op->mode, umode, apr_time_sec(dt));
        tbx_atomic_set(op->fd->user_mode, 0);
        status = gop_failure_status;
    }

    return(status);
}

//***********************************************************************
//  osfile_lock_user_object - Makes the user lock op
//***********************************************************************

gop_op_generic_t *osfile_lock_user_object(lio_object_service_fn_t *os, os_fd_t *ofd, int rw_mode, int max_wait)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_lock_user_op_t *op;

    tbx_type_malloc_clear(op, osfile_lock_user_op_t, 1);

    op->os = os;
    op->fd = (osfile_fd_t *)ofd;
    op->max_wait = max_wait;
    op->mode = rw_mode;

    return(gop_tp_op_new(osf->tpc, NULL, osfile_lock_user_object_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// osfile_abort_lock_user_object_fn - Performs the actual user lock abort operation
//   NOTE: We do acquire/release the FD RP lock
//***********************************************************************

gop_op_status_t osfile_abort_lock_user_object_fn(void *arg, int id)
{
    osfile_lock_user_op_t *op = (osfile_lock_user_op_t *)arg;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)op->os->priv;
    gop_op_status_t status;
    fobj_lock_t *fol;
    fobj_lock_task_t *handle;
    int slot, found;

    if (op->mode & OS_MODE_READ_IMMEDIATE) return(gop_success_status);

    slot = osf_realpath_lock(op->fd);
    apr_thread_mutex_lock(osf->os_lock_user->fobj_lock);

    fol = tbx_list_search(osf->os_lock_user->fobj_table, op->fd->realpath);
    apr_thread_mutex_unlock(osf->internal_lock[slot]);
    if (fol == NULL) {
        apr_thread_mutex_unlock(osf->os_lock_user->fobj_lock);
        tbx_notify_printf(osf->olog, 1, op->fd->id, "ERROR: FLOCK: osfile_abort_lock_user_object_fn:  Missing FOL! fname=%s\n", op->fd->realpath);
        return(gop_failure_status);
    }

    //** Find the task in the pending list and remove it
    status = gop_failure_status;
    tbx_stack_move_to_top(fol->pending_stack);
    found = 0;
    while ((handle = (fobj_lock_task_t *)tbx_stack_get_current_data(fol->pending_stack)) != NULL) {
        if (handle->fd->uuid == op->fd->uuid) {
            found = 1;
            tbx_notify_printf(osf->olog, 1, op->fd->id, "FLOCK: osfile_abort_lock_user_object_fn: Found handle fname=%s\n", op->fd->realpath);

            tbx_stack_delete_current(fol->pending_stack, 1, 0);
            status = gop_success_status;
            handle->abort = 1;
            apr_thread_cond_signal(handle->cond);   //** They will wake up when fobj_lock is released
            fobj_wake_next(fol);                    //** And they could have been holding up the person behind them
            break;
        }
        tbx_stack_move_down(fol->pending_stack);
    }

    apr_thread_mutex_unlock(osf->os_lock_user->fobj_lock);

    if (found == 0) tbx_notify_printf(osf->olog, 1, op->fd->id, "ERROR: FLOCK: osfile_abort_lock_user_object_fn: Missing pending task! fname=%s\n", op->fd->realpath);

    return(status);
}


//***********************************************************************
//  osfile_abort_lock_user_object - Aborts an ongoing user lock operation
//***********************************************************************

gop_op_generic_t *osfile_abort_lock_user_object(lio_object_service_fn_t *os, gop_op_generic_t *gop)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    gop_thread_pool_op_t *tpop = gop_get_tp(gop);

    return(gop_tp_op_new(osf->tpc, NULL, osfile_abort_lock_user_object_fn, tpop->arg, NULL, 1));
}

//***********************************************************************
// osf_fsck_check_file - Checks the file integrity
//***********************************************************************

int osf_fsck_check_file(lio_object_service_fn_t *os, lio_creds_t *creds, char *fname, int dofix)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    char fullname[OS_PATH_MAX];
    char rpath[OS_PATH_MAX];
    char *faname;
    int ftype;
    FILE *fd;

    //** Check if we can access it.  If not flag success and return
    if (osaz_object_access(osf->osaz, creds, NULL, _osf_realpath(os, fname, rpath, 1), OS_MODE_READ_IMMEDIATE) != 2) return(OS_FSCK_GOOD);

    //** Make sure the proxy entry exists
    snprintf(fullname, OS_PATH_MAX, "%s%s", osf->file_path, fname);
    ftype = lio_os_local_filetype(fullname);
    if (ftype == 0) {
        if (dofix == OS_FSCK_MANUAL) return(OS_FSCK_MISSING_OBJECT);
        if (dofix == OS_FSCK_REMOVE) {
            //** Remove the FA dir
            osf_object_remove(os, fullname, 0);
            return(OS_FSCK_GOOD);
        }

        log_printf(15, "repair  fullname=%s\n", fullname);
        fd = tbx_io_fopen(fullname, "w");
        if (fd == NULL) return(OS_FSCK_MISSING_OBJECT);
        tbx_io_fclose(fd);

        ftype = OS_OBJECT_FILE_FLAG;
    }

    log_printf(15, "fullname=%s\n", fullname);

    //** Make sure the FA directory exists
    faname = object_attr_dir(os, osf->file_path, fname, ftype);
    ftype = lio_os_local_filetype(faname);
    log_printf(15, "faname=%s ftype=%d\n", faname, ftype);

    if (((ftype & OS_OBJECT_DIR_FLAG) == 0) || ((ftype & OS_OBJECT_BROKEN_LINK_FLAG) > 0)) {
        if (dofix == OS_FSCK_MANUAL) {
            tbx_free(faname);
            return(OS_FSCK_MISSING_ATTR);
        }
        if (dofix == OS_FSCK_REMOVE) {
            //** Remove the FA dir
            osf_object_remove(os, fullname, 0);
            tbx_free(faname);
            return(OS_FSCK_GOOD);
        }

        ftype = mkdir(faname, DIR_PERMS);
        if (ftype != 0) {
            tbx_free(faname);
            return(OS_FSCK_MISSING_ATTR);
        }
    }

    tbx_free(faname);
    return(OS_FSCK_GOOD);
}

//***********************************************************************
// osf_fsck_check_dir - Checks the dir integrity
//***********************************************************************

int osf_fsck_check_dir(lio_object_service_fn_t *os, lio_creds_t *creds, char *fname, int dofix)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    char *faname;
    char rpath[OS_PATH_MAX], fullname[OS_PATH_MAX];
    int ftype, fatype;

    //** Check if we can access it.  If not flag success and return
    if (osaz_object_access(osf->osaz, creds,NULL,  _osf_realpath(os, fname, rpath, 1), OS_MODE_READ_IMMEDIATE) != 2) return(OS_FSCK_GOOD);

    snprintf(fullname, OS_PATH_MAX, "%s%s", osf->file_path, fname);
    ftype = lio_os_local_filetype(fullname);

    //** Make sure the FA directory exists
    faname = object_attr_dir(os, osf->file_path, fname, OS_OBJECT_DIR_FLAG);
    fatype = lio_os_local_filetype(faname);
    log_printf(15, "fname=%s faname=%s ftype=%d fatype=%d\n", fname, faname, ftype, fatype);
    if ((fatype & OS_OBJECT_DIR_FLAG) == 0) {
        if (dofix == OS_FSCK_MANUAL) {
            tbx_free(faname);
            return(OS_FSCK_MISSING_ATTR);
        }
        if (dofix == OS_FSCK_REMOVE) {
            //** Remove the FA dir
            osf_object_remove(os, fullname, ftype);
            tbx_free(faname);
            return(OS_FSCK_GOOD);
        }

        ftype = mkdir(faname, DIR_PERMS);
        if (ftype != 0) {
            tbx_free(faname);
            return(OS_FSCK_MISSING_ATTR);
        }
    }

    tbx_free(faname);
    return(OS_FSCK_GOOD);
}


//***********************************************************************
// osf_next_fsck - Returns the next object to check
//***********************************************************************

int osf_next_fsck(os_fsck_iter_t *oit, char **fname)
{
    osfile_fsck_iter_t *it = (osfile_fsck_iter_t *)oit;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)it->os->priv;
    int prefix_len;
    char fullname[OS_PATH_MAX];
    char *faname;
    struct dirent *entry;

    int atype;

    if (it->ad != NULL) {  //** Checking attribute dir
        while ((entry = readdir(it->ad)) != NULL) {
            if (strncmp(entry->d_name, FILE_ATTR_PREFIX, FILE_ATTR_PREFIX_LEN) == 0) {  //** Got a match
                snprintf(fullname, OS_PATH_MAX, "%s/%s", it->ad_path, &(entry->d_name[FILE_ATTR_PREFIX_LEN]));
                log_printf(15, "ad_path=%s fname=%s d_name=%s\n", it->ad_path, fullname, entry->d_name);
                *fname = tbx_stk_strdup(fullname);
                return(OS_OBJECT_FILE_FLAG);
            }
        }

        log_printf(15, "free(ad_path=%s)\n", it->ad_path);
        tbx_free(it->ad_path);
        it->ad_path = NULL;
        closedir(it->ad);
        it->ad = NULL;
    }

    //** Use the object iterator
    atype = os_next_object(it->os, it->it, fname, &prefix_len);
    if (atype < 0) {  //** The iterator failed.  Don't test the type bits since every bit is set
        log_printf(1, "ERROR iterating objects! atype=%d\n", atype);
        *fname = NULL;
        return(atype);
    }

    if (atype & OS_OBJECT_DIR_FLAG) {  //** Got a directory so prep scanning it for next round
        faname = object_attr_dir(it->os, osf->file_path, *fname, OS_OBJECT_DIR_FLAG);
        it->ad = opendir(faname);
        log_printf(15, "ad_path faname=%s ad=%p\n", faname, it->ad);
        tbx_free(faname);
        if (it->ad != NULL) it->ad_path = tbx_stk_strdup(*fname);
    }

    return(atype);
}

//***********************************************************************
// osfile_fsck_object_check - Resolves the error with the problem object
//***********************************************************************

int osfile_fsck_object_check(lio_object_service_fn_t *os, lio_creds_t *creds, char *fname, int ftype, int resolution)
{
    int err;

    log_printf(15, "mode=%d ftype=%d fname=%s\n", resolution, ftype, fname);
    if (ftype & (OS_OBJECT_ANYFILE_FLAG|OS_OBJECT_SYMLINK_FLAG)) {
        err = osf_fsck_check_file(os, creds, fname, resolution);
    } else {
        err = osf_fsck_check_dir(os, creds, fname, resolution);
    }

    return(err);
}

//***********************************************************************
//  osfile_fsck_object_fn - Does the actual object checking
//***********************************************************************

gop_op_status_t osfile_fsck_object_fn(void *arg, int id)
{
    osfile_open_op_t *op = (osfile_open_op_t *)arg;
    gop_op_status_t status;

    status = gop_success_status;

    status.error_code = osfile_fsck_object_check(op->os, op->creds, op->path, op->uuid, op->mode);

    return(status);
}

//***********************************************************************
//  osfile_fsck_object - Allocates space for the object check
//***********************************************************************

gop_op_generic_t *osfile_fsck_object(lio_object_service_fn_t *os, lio_creds_t *creds, char *fname, int ftype, int resolution)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    osfile_open_op_t *op;

    tbx_type_malloc_clear(op, osfile_open_op_t, 1);

    op->os = os;
    op->creds = creds;
    op->path = fname;
    op->mode = resolution;
    op->uuid = ftype;   //** We store the ftype here

    return(gop_tp_op_new(osf->tpc, NULL, osfile_fsck_object_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// osfile_next_fsck - Returns the next problem object
//***********************************************************************

int osfile_next_fsck(lio_object_service_fn_t *os, os_fsck_iter_t *oit, char **bad_fname, int *bad_atype)
{
    osfile_fsck_iter_t *it = (osfile_fsck_iter_t *)oit;
    char *fname;
    int atype;
    int err;

    while ((atype = osf_next_fsck(oit, &fname)) != 0) {
        if (atype < 0) {  //** The scan failed so we can't say the rest is clean
            *bad_atype = 0;
            *bad_fname = NULL;
            return(OS_FSCK_ERROR);
        }

        if (atype & (OS_OBJECT_ANYFILE_FLAG|OS_OBJECT_SYMLINK_FLAG)) {   //** File, FIFO, socket or symlink object
            err = osf_fsck_check_file(it->os, it->creds, fname, OS_FSCK_MANUAL);
            it->n_objects_processed_file++;
            if (err) it->n_objects_bad_file++;
        } else {   //** Directory object
            err = osf_fsck_check_dir(it->os, it->creds, fname, OS_FSCK_MANUAL);
            it->n_objects_processed_dir++;
            if (err) it->n_objects_bad_dir++;
        }

        if (err != OS_FSCK_GOOD) {
            *bad_atype = atype;
            *bad_fname = fname;
            return(err);
        }

        tbx_free(fname);
    }

    *bad_atype = 0;
    *bad_fname = NULL;
    return(OS_FSCK_FINISHED);
}

//***********************************************************************
// osfile_create_fsck_iter - Creates an fsck iterator
//***********************************************************************

os_fsck_iter_t *osfile_create_fsck_iter(lio_object_service_fn_t *os, lio_creds_t *creds, char *path, int mode)
{
    osfile_fsck_iter_t *it;

    tbx_type_malloc_clear(it, osfile_fsck_iter_t, 1);

    it->os = os;
    it->creds = creds;
    it->path = tbx_stk_strdup(path);
    it->mode = mode;

    it->regex = lio_os_path_glob2regex(it->path);
    it->it = os_create_object_iter(os, creds, it->regex, NULL, OS_OBJECT_ANY_FLAG, NULL, 10000, NULL, 0);
    if (it->it == NULL) {
        log_printf(0, "ERROR: Failed with object_iter creation %s\n", path);
        return(NULL);
    }

    return((os_fsck_iter_t *)it);
}

//***********************************************************************
// osfile_destroy_fsck_iter - Destroys an fsck iterator
//***********************************************************************

void osfile_destroy_fsck_iter(lio_object_service_fn_t *os, os_fsck_iter_t *oit)
{
    osfile_fsck_iter_t *it = (osfile_fsck_iter_t *)oit;

    os_destroy_object_iter(os, it->it);

    //** Go ahead and dump some stats
    info_printf(lio_ifd, 0, "--------------------------------------------------------------------\n");
    info_printf(lio_ifd, 0, "Directories -- Total: " XOT "  Bad: " XOT "\n", it->n_objects_processed_dir, it->n_objects_bad_dir);
    info_printf(lio_ifd, 0, "Files       -- Total: " XOT "  Bad: " XOT "\n", it->n_objects_processed_file, it->n_objects_bad_file);
    info_printf(lio_ifd, 0, "--------------------------------------------------------------------\n");

    if (it->ad != NULL) closedir(it->ad);
    if (it->ad_path != NULL) {
        log_printf(15, "free(ad_path=%s)\n", it->ad_path);
        tbx_free(it->ad_path);
    }

    lio_os_regex_table_destroy(it->regex);
    tbx_free(it->path);
    tbx_free(it);

    return;
}

//***********************************************************************
// get_shard_usage - Gets the shard usage
//***********************************************************************

void get_shard_usage(lio_object_service_fn_t *os, shard_stats_t *shard_info, double *average_usage)
{
    lio_osfile_priv_t *osf = os->priv;
    int i, good;
    double used, total, avg, lo_avg, hi_avg;
    ex_off_t bs;
    struct statfs sbuf;

    used = total = 0;
    good = 0;
    for (i=0; i<osf->n_shard_prefix; i++) {
        if (statfs(osf->shard_prefix[i], &sbuf) == 0) {
            bs = sbuf.f_bsize;
            shard_info[i].total = sbuf.f_blocks * bs;
            shard_info[i].free = sbuf.f_bfree * bs;
            shard_info[i].used = shard_info[i].total - shard_info[i].free;
            total += shard_info[i].total;
            used += shard_info[i].used;
            avg = shard_info[i].total;
            avg  = shard_info[i].used / avg;
            shard_info[i].used_fraction = avg;
            good++;
        } else {
            tbx_notify_printf(osf->rebalance_log, 1,  "", "i=%d SHARD=%s ERROR with statfs=%d\n", i, osf->shard_prefix[i], errno);
        }
    }

    //** Get the NS info
    i = osf->n_shard_prefix;
    if (statfs(osf->base_path, &sbuf) == 0) {
        bs = sbuf.f_bsize;
        shard_info[i].total = sbuf.f_blocks * bs;
        shard_info[i].free = sbuf.f_bfree * bs;
        shard_info[i].used = shard_info[i].total - shard_info[i].free;
        avg = shard_info[i].total;
        avg  = shard_info[i].used / avg;
        shard_info[i].used_fraction = avg;
    } else {
        tbx_notify_printf(osf->rebalance_log, 1,  "", "NAMESPACE=%s ERROR with statfs=%d\n", osf->base_path, errno);
    }

    //** Calculate the average target
    avg = used / total;
    if (average_usage) *average_usage = avg;

    //** And adjust the targets
    lo_avg = avg - osf->delta_fraction;
    if (lo_avg < 0) lo_avg = 0;
    hi_avg = avg + osf->delta_fraction;
    if (hi_avg > 1) hi_avg = 1;

    for (i=0; i<osf->n_shard_prefix; i++) {
        shard_info[i].lo_target = lo_avg * shard_info[i].total;
        shard_info[i].hi_target = hi_avg * shard_info[i].total;
    }
}

//***********************************************************************
// print_shard_usage - Dumps the shard usage to the notify log
//***********************************************************************

void print_shard_usage(lio_object_service_fn_t *os, shard_stats_t *shard_info, double average_usage)
{
    lio_osfile_priv_t *osf = os->priv;
    int i;
    char pp1[256], pp2[256], pp3[256];


    tbx_notify_printf(osf->rebalance_log, 1,  "", "Shard state. n_shards=%d Average usage: %3.2lf%%\n", osf->n_shard_prefix, 100*average_usage);
    for (i=0; i<osf->n_shard_prefix; i++) {
        tbx_notify_printf(osf->rebalance_log, 1,  "", "    %d: SHARD=%s Used: %s  Free: %s  Total: %s  %%Used: %3.2lf Converged: %d\n",
                i, osf->shard_prefix[i], tbx_stk_pretty_print_double_with_scale(1024, shard_info[i].used, pp1),
                tbx_stk_pretty_print_double_with_scale(1024, shard_info[i].free, pp2),
                tbx_stk_pretty_print_double_with_scale(1024, shard_info[i].total, pp3),
                100.0*shard_info[i].used_fraction, shard_info[i].converged);
    }

    //** Print the NS as well
    i = osf->n_shard_prefix;
    tbx_notify_printf(osf->rebalance_log, 1,  "", "   NS: PATH=%s Used: %s  Free: %s  Total: %s  %%Used: %3.2lf\n",
            osf->base_path, tbx_stk_pretty_print_double_with_scale(1024, shard_info[i].used, pp1),
            tbx_stk_pretty_print_double_with_scale(1024, shard_info[i].free, pp2),
            tbx_stk_pretty_print_double_with_scale(1024, shard_info[i].total, pp3),
            100.0*shard_info[i].used_fraction);

}


//***********************************************************************
// rebalance_load - Loads the rebalance options.
//***********************************************************************

void rebalance_load(lio_object_service_fn_t *os, tbx_inip_file_t *fd, const char *section)
{
    lio_osfile_priv_t *osf = os->priv;
    char *str;

    osf->relocate_namespace_attr_to_shard = tbx_inip_get_integer(fd, section, "relocate_namespace_attr_to_shard",osf->relocate_namespace_attr_to_shard);
    osf->relocate_min_size = tbx_inip_get_integer(fd, section, "relocate_min_size",osf->relocate_min_size);
    osf->delta_fraction = tbx_inip_get_double(fd, section, "delta_fraction",osf->delta_fraction);
    str = tbx_inip_get_string(fd, section, "rebalance_notify_section", NULL);
    if (str != NULL) {
        if (osf->rebalance_notify_section) tbx_free(osf->rebalance_notify_section);
        osf->rebalance_notify_section = str;
    }
}

//***********************************************************************
// rebalance_update_count - This updates the modify count if the object
//     touches the current rebalance directory.
//***********************************************************************

void rebalance_update_count(lio_object_service_fn_t *os, const char *path, int do_lock)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    char *ptr;


    if (do_lock) apr_thread_mutex_lock(osf->rebalance_lock);
    if (osf->rebalance_path == NULL) goto finished;
    if (strncmp(path, osf->rebalance_path, osf->rebalance_path_len) != 0) goto finished;

    //** Prefix matches if we made it here
    if (path[osf->rebalance_path_len] == '\0') goto hit;  //** They are touching the directory itself
    if (path[osf->rebalance_path_len] != '/') goto finished; //** False alarm. Just a directory with a similar name

    //** Just need to check if this is the target or are we nesting deeper
    ptr = index(path + osf->rebalance_path_len + 1, '/');   //** Find the next object
    if (ptr != NULL) {    //** We have a '/' so see if it's a dummy
        if (ptr[1] != '\0')  goto finished;  //** We have extra characters after the "/" so the terminal is a deeper dir
    }  //** If ptr == NULL then we have a hit on an object in the directory

hit:
    osf->rebalance_count++;
finished:
    if (do_lock) apr_thread_mutex_unlock(osf->rebalance_lock);
}

//***********************************************************************
// udate_shard_state - Checks to see if the shard is balanced
//***********************************************************************

int update_shard_state(lio_object_service_fn_t *os, shard_stats_t *shard_usage)
{
    shard_usage->converged = ((shard_usage->used >= shard_usage->lo_target) && (shard_usage->used <= shard_usage->hi_target)) ? 1 : 0;
    return(shard_usage->converged);
}

//***********************************************************************
// check_if_balanced - Does a check to see if the shards are balanced
//***********************************************************************

int check_if_balanced(lio_object_service_fn_t *os, shard_stats_t *shard_usage)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int i, is_balanced;

    is_balanced = 0;
    for (i=0; i<osf->n_shard_prefix; i++) {
        is_balanced += update_shard_state(os, shard_usage + i);
    }

    return((is_balanced == osf->n_shard_prefix) ? 1 : 0);
}

//***********************************************************************
//  rebalance_find_destintation - Finds a suitable shard to shuffle the attr directory to
//***********************************************************************

int rebalance_find_destination(lio_object_service_fn_t *os, shard_stats_t *shard_usage, double average_used, int from, ex_off_t nbytes, int *seed)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int i, start, slot;

    //** Get the starting point
    start = ((*seed >= 0) && (*seed < osf->n_shard_prefix)) ? *seed : 0;

    for (i=0; i<osf->n_shard_prefix; i++) {
        slot = (start + i) % osf->n_shard_prefix;
        if ((slot != from) && (shard_usage[slot].converged == 0)) {
            if ((shard_usage[slot].used + nbytes) < shard_usage[slot].hi_target) {
                *seed = (slot + 1) % osf->n_shard_prefix;  //** Update the seed to the next shard
                return(slot);
            }
        }
    }

    //** If we made it here there are no good shards
    return(-1);
}

//***********************************************************************
// du_dir - Caclulates the disk usage in the given directory
//***********************************************************************

ex_off_t du_dir(lio_object_service_fn_t *os, const char *base_path)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    ex_off_t total;
    DIR *dirfd, *dirfd2;
    struct dirent *entry;
    tbx_stack_t *stack;
    char path[OS_PATH_MAX];
    char *dir_prefix;
    struct stat sbuf;
    int err;

    //** Main processing loop
    dir_prefix = NULL;
    total = 0;
    stack = tbx_stack_new();
    if ((dirfd = tbx_io_opendir(base_path)) == NULL) {
        tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: du_dir: Unable to open base path: %s\n", base_path);
        notify_printf(osf->olog, 1, NULL, "ERROR: du_dir: Unable to open base path: %s\n", base_path);
        total = -1;
        goto finished;
    } else {
        tbx_stack_push(stack, tbx_stk_strdup(base_path));
        tbx_stack_push(stack, dirfd);
    }

    while ((dirfd = tbx_stack_pop(stack)) != NULL) {
        dir_prefix = tbx_stack_pop(stack);  //** Also get the prefix
        errno = 0;
        while ((entry = tbx_io_readdir(dirfd)) != NULL) {
            if ((strcmp(".", entry->d_name) == 0) || (strcmp("..", entry->d_name) == 0)) { errno = 0; continue; }
            snprintf(path, sizeof(path)-1, "%s/%s", dir_prefix, entry->d_name); path[sizeof(path)-1] = '\0';
            if (lstat(path, &sbuf) != 0) { //** Got an error so kick out
                tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: du_dir: Unable to stat path: %s\n", path);
                notify_printf(osf->olog, 1, NULL, "ERROR: du_dir: Unable to stat path: %s\n", path);
                total = -1;
                goto finished;
            }

            total += sbuf.st_size;

            if (entry->d_type == DT_DIR) {  //** Got a directory so push it on the stack and recurse
                snprintf(path, sizeof(path)-1, "%s/%s", dir_prefix, entry->d_name);
                if ((dirfd2 = tbx_io_opendir(path)) == NULL) {
                    tbx_notify_printf(osf->rebalance_log, 1,"", "ERROR: Unable to open path: %s\n", path);
                    notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE: Unable to open base path: %s\n", path);
                    total = -1;
                    goto finished;
                } else {
                    //** Push the current directory, ie the parent onto the stack
                    tbx_stack_push(stack, dir_prefix);
                    tbx_stack_push(stack, dirfd);

                    //** And reset things to the child we are recuring into
                    dir_prefix = tbx_stk_strdup(path);
                    dirfd = dirfd2;
                }
            }

            errno = 0;
        }

        err = errno;  //** This is from the readdir
        tbx_io_closedir(dirfd);
        tbx_free(dir_prefix);
        dir_prefix = NULL;

        if (err != 0) {
            tbx_notify_printf(osf->rebalance_log, 1,"", "ERROR: readdir error! base_path=%s errno=%d\n", base_path, err);
            notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE: raddir error! base_path: %s errno=%d\n", base_path, err);
            total = -1;
            goto finished;
        }
    }

    //** Cleanup
finished:
    //** Cleanup the stack
    if (dir_prefix) {
        tbx_io_closedir(dirfd);
        tbx_free(dir_prefix);
    }
    while ((dirfd = tbx_stack_pop(stack)) != NULL) {
        dir_prefix = tbx_stack_pop(stack);  //** Also get the prefix
        tbx_io_closedir(dirfd);
        tbx_free(dir_prefix);
    }
    tbx_stack_free(stack, 0);

    return(total);
}

//***********************************************************************
// copy_dir - Recurseively copies the directory
//***********************************************************************

ex_off_t copy_dir(lio_object_service_fn_t *os, const char *src_path, const char *dest_path)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    ex_off_t total;
    DIR *dirfd, *dirfd2;
    struct dirent *entry;
    tbx_stack_t *stack;
    char spath[OS_PATH_MAX];
    char dpath[OS_PATH_MAX];
    char *dir_prefix, *dest_prefix;
    struct stat sbuf;
    int err, eno;

    memset(&sbuf, 0, sizeof(sbuf));
    dir_prefix = NULL;
    dest_prefix = NULL;

    //** Main processing loop
    stack = tbx_stack_new();
    if ((dirfd = tbx_io_opendir(src_path)) == NULL) {
        tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: copy_dir: Unable to open base path: %s\n", src_path);
        notify_printf(osf->olog, 1, NULL, "ERROR: copy_dir: Unable to open base path: %s\n", src_path);
        total = -1;
        goto finished;
    } else {
        //** Make the dest directory
        err = tbx_io_mkdir(dest_path, DIR_PERMS);
        if (err != 0) {
            err = errno;
            log_printf(0, "ERROR creating rename dest directory! src=%s dest=%s errno=%d\n", src_path, dest_path, err);
            notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE copy_dir error creating rename dest dir src=%s dest=%s errno=%d\n", src_path, dest_path, err);
            tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: copy_dir error creating rename dest dir src=%s dest=%s errno=%d\n", src_path, dest_path, err);
            total = -1;
            tbx_io_closedir(dirfd);
            goto finished;
        }

        tbx_stack_push(stack, tbx_stk_strdup(dest_path));
        tbx_stack_push(stack, tbx_stk_strdup(src_path));
        tbx_stack_push(stack, dirfd);
    }

    total = 0;
    while ((dirfd = tbx_stack_pop(stack)) != NULL) {
        dir_prefix = tbx_stack_pop(stack);  //** Also get the source prefix
        dest_prefix = tbx_stack_pop(stack);  //** and the destination prefix
        errno = 0;
        while ((entry = tbx_io_readdir(dirfd)) != NULL) {
            if ((strcmp(".", entry->d_name) == 0) || (strcmp("..", entry->d_name) == 0)) { errno = 0; continue; }
            snprintf(spath, sizeof(spath)-1, "%s/%s", dir_prefix, entry->d_name); spath[sizeof(spath)-1] = '\0';
            snprintf(dpath, sizeof(dpath)-1, "%s/%s", dest_prefix, entry->d_name); dpath[sizeof(dpath)-1] = '\0';
            if (lstat(spath, &sbuf) != 0) { //** Got an error so kick out
                tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: copy_dir: Unable to stat spath: %s\n", spath);
                notify_printf(osf->olog, 1, NULL, "ERROR: du_dir: Unable to stat spath: %s\n", spath);
                total = -1;
                goto finished;
            }

            total += sbuf.st_size;

            if (entry->d_type == DT_DIR) {  //** Got a directory so push it on the stack and recurse
                err = tbx_io_mkdir(dpath, DIR_PERMS);
                if (err != 0) {
                    err = errno;
                    log_printf(0, "ERROR creating new dest subdirectory! src=%s dest=%s errno=%d\n", spath, dpath, err);
                    notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE copy_dir error creating new dest subdir spath=%s dpath=%s errno=%d\n", spath, dpath, err);
                    tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: copy_dir error creating new dest subdir spath=%s dpath=%s errno=%d\n", spath, dpath, err);
                    total = -1;
                    goto finished;
                }

                if ((dirfd2 = tbx_io_opendir(spath)) == NULL) {
                    tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: Unable to open path: %s\n", spath);
                    notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE: Unable to open base path: %s\n", spath);
                    total = -1;
                    goto finished;
                } else {
                    //** Push the current directory, ie the parent onto the stack
                    tbx_stack_push(stack, dest_prefix);
                    tbx_stack_push(stack, dir_prefix);
                    tbx_stack_push(stack, dirfd);

                    //** And reset things to the child we are recuring into
                    dest_prefix = tbx_stk_strdup(dpath);
                    dir_prefix = tbx_stk_strdup(spath);
                    dirfd = dirfd2;
                }
            } else if (entry->d_type == DT_LNK) { //** Symlink
                err = _copy_symlink(os, spath, dpath);
                if (err) {
                    total = -1;
                    goto finished;
                }
            } else if (entry->d_type == DT_REG) { //** Symlink
                err = _copy_file(os, spath, dpath);
                if (err) {
                    total = -1;
                    goto finished;
                }
            } else {
                notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE: Unknown file type path=%s d_type=%d\n", spath, entry->d_type);
                tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: Unknown file type path=%s d_type=%d\n", spath, entry->d_type);
                total = -1;
                goto finished;
            }

            errno = 0;
        }

        eno = errno;
        tbx_io_closedir(dirfd);
        tbx_free(dir_prefix);
        tbx_free(dest_prefix);
        dir_prefix = NULL;

        if (eno != 0) {
            tbx_notify_printf(osf->rebalance_log, 1,"", "ERROR: readdir error! src_path=%s errno=%d\n", src_path, eno);
            notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE: raddir error! src_path: %s errno=%d\n", src_path, eno);
            total = -1;
            goto finished;
        }

    }

    //** Cleanup
finished:
    //** Cleanup the stack
    if (dir_prefix) {
        tbx_io_closedir(dirfd);
        tbx_free(dest_prefix);
        tbx_free(dir_prefix);
    }
    while ((dirfd = tbx_stack_pop(stack)) != NULL) {
        dir_prefix = tbx_stack_pop(stack);  //** Also get the prefix
        dest_prefix = tbx_stack_pop(stack);  //** Also get the prefix
        tbx_io_closedir(dirfd);
        tbx_free(dir_prefix);
        tbx_free(dest_prefix);
    }
    tbx_stack_free(stack, 0);

    if (total < 0) {
        osf_purge_dir(os, dest_path, 2);
    }

    return(total);
}

//***********************************************************************
// shuffle_between_shards - Shuffles data between shards
//***********************************************************************

int shuffle_between_shards(lio_object_service_fn_t *os, shard_stats_t *shard_usage, double average_used, int from, int to, ex_off_t nbytes, const char *path, const char *slink)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    char dpath[OS_PATH_MAX], lockpath[OS_PATH_MAX];
    ex_id_t xid;
    int part, err;

    //** Make the new shard destination path using a random number
    tbx_random_get_bytes(&xid, sizeof(xid));
    part = xid % osf->shard_splits;
    snprintf(dpath, OS_PATH_MAX, "%s/%d/" XIDT, osf->shard_prefix[to], part, xid);

    //** Do the locking book keeping
    //** Peel off the attr prefix and also the base path
    part = strlen(path + osf->file_path_len);
    snprintf(lockpath, sizeof(lockpath)-1, "%s", path + osf->file_path_len);
    lockpath[part - FILE_ATTR_PREFIX_LEN-1] = '\0';

    //** Do the bookkeeping for other threads to track activity
    apr_thread_mutex_lock(osf->rebalance_lock);
    osf->rebalance_path = lockpath;
    osf->rebalance_path_len = strlen(lockpath);
    osf->rebalance_count = 0;
    apr_thread_mutex_unlock(osf->rebalance_lock);

    //** Do the copy
    err = copy_dir(os, slink, dpath);
    if (err < 0) goto failed;

    //** Copy was fine so see if we can swing the pointer
    apr_thread_mutex_lock(osf->rebalance_lock);
    if (osf->rebalance_count == 0) {  //** No activity so safe to swing the pointer
        //** Remove the old symlink
        err = tbx_io_remove(path);
        if (err) {
           err = errno;
           notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE: FAILED removing old symlink path=%s oldlink=%s newlink=%s errno=%d\n", path, slink, dpath, err);
           tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: FAILED removing old symlink path=%s oldlink=%s newlink=%s errno=%d\n", path, slink, dpath, err);
           err = -1;
           apr_thread_mutex_unlock(osf->rebalance_lock);
           goto failed;
        }

        //** And make the new symlink
        err = tbx_io_symlink(dpath, path);
        if (err) {
           err = errno;
           notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE: FAILED swinging symlink path=%s oldlink=%s newlink=%s errno=%d\n", path, slink, dpath, err);
           tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: FAILED swinging symlink path=%s oldlink=%s newlink=%s errno=%d\n", path, slink, dpath, err);
           err = -1;

           //** We had an error so put back in place the old link
            err = tbx_io_symlink(slink, path);
            if (err) {
               err = errno;
               notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE: FAILED placing the original symlink path=%s oldlink=%s newlink=%s errno=%d\n", path, slink, dpath, err);
               tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: FAILED placing the original symlink path=%s oldlink=%s newlink=%s errno=%d\n", path, slink, dpath, err);
               err = -2;
            }
            apr_thread_mutex_unlock(osf->rebalance_lock);
            goto failed;
        }
    } else {
        tbx_notify_printf(osf->rebalance_log, 1, "", "SHUFFLE_ABORT_DIR: path=%s\n", path);
        err = -1;  //** Abort the copy and clean up
    }

    //** Clear the bookkeeping
    osf->rebalance_path = NULL;
    osf->rebalance_count = 0;
    osf->rebalance_path_len = 0;
    apr_thread_mutex_unlock(osf->rebalance_lock);

    if (err < 0) goto failed;  //** See if we should abort

    //** Remove the source
    osf_purge_dir(os, slink, 2);
    safe_remove(os, slink);

    //** Update the shard usage
    shard_usage[from].used -= nbytes;
    shard_usage[to].used += nbytes;
    update_shard_state(os, &(shard_usage[to]));

    //** Print the log entry
    tbx_notify_printf(osf->rebalance_log, 1, "", "SHUFFLE: from:%d to:%d nbytes:%s attr_ns:%s attr_old:%s attr_new:%s\n",
        from, to, tbx_stk_pretty_print_double_with_scale(1024, nbytes, lockpath), path, slink, dpath);

    return(0);

failed:
    apr_thread_mutex_lock(osf->rebalance_lock);
    osf->rebalance_path = NULL;
    osf->rebalance_count = 0;
    osf->rebalance_path_len = 0;
    apr_thread_mutex_unlock(osf->rebalance_lock);

    osf_purge_dir(os, dpath, 2);
    safe_remove(os, dpath);

    return((err == -2) ? 1 : 0);
}

//***********************************************************************
// shuffle_from_namespace - Shuffle the attr directory off the namespace and to a shard
//***********************************************************************

int shuffle_from_namespace(lio_object_service_fn_t *os, shard_rebalance_t *rinfo, double average_used, char *dir_prefix, struct dirent *entry, int *seed)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    shard_stats_t *shard_usage = rinfo->shard;
    char dpath[OS_PATH_MAX], lockpath[OS_PATH_MAX], spath[OS_PATH_MAX];
    char tpath[OS_PATH_MAX];
    ex_id_t xid;
    ex_off_t nbytes;
    int part, err, to;

    //** Make the source path
    snprintf(spath, OS_PATH_MAX, "%s/%s", dir_prefix, entry->d_name); spath[sizeof(spath)-1] = '\0';

    //** Get the space used
    nbytes = du_dir(os, spath);
    if (nbytes <= 0) return(0);

    //** Find a destination
    if (rinfo->all_converged == 0) { //** Not all converged so find a destination
        to = rebalance_find_destination(os, shard_usage, average_used, -1, nbytes, seed);
        if (to == -1) {    //** Fully converged so just pick one
            rinfo->all_converged = 1;
            rinfo->last_shard = (rinfo->last_shard+1) % osf->n_shard_prefix;
            to = rinfo->last_shard;
        }
    } else {   //** All converged so just round robin between the shards
        rinfo->last_shard = (rinfo->last_shard+1) % osf->n_shard_prefix;
        to = rinfo->last_shard;
    }

    //** Make the new shard destination path using a random number
    tbx_random_get_bytes(&xid, sizeof(xid));
    part = xid % osf->shard_splits;
    snprintf(dpath, OS_PATH_MAX, "%s/%d/" XIDT, osf->shard_prefix[to], part, xid); dpath[sizeof(dpath)-1] = '\0';
    snprintf(tpath, OS_PATH_MAX, "%s/%s-" XIDT, dir_prefix, entry->d_name, xid); spath[sizeof(spath)-1] = '\0';

    //** Do the locking book keeping
    //** Peel off the attr prefix
    part = strlen(spath + osf->file_path_len);
    snprintf(lockpath, sizeof(lockpath)-1, "%s", spath + osf->file_path_len);
    lockpath[part - FILE_ATTR_PREFIX_LEN-1] = '\0';

    //** Do the bookkeeping for other threads to track activity
    apr_thread_mutex_lock(osf->rebalance_lock);
    osf->rebalance_path = lockpath;
    osf->rebalance_path_len = strlen(lockpath);
    osf->rebalance_count = 0;
    apr_thread_mutex_unlock(osf->rebalance_lock);

    //** Do the copy
    err = copy_dir(os, spath, dpath);  //** err == bytes copied or negative on error
    if (err < 0) goto failed;

    //** Copy was fine so see if we can swing the pointer
    apr_thread_mutex_lock(osf->rebalance_lock);
    if (osf->rebalance_count == 0) {  //** No activity so safe to swing the pointer
        //** Rename the original
        err = tbx_io_rename(spath, tpath);
        if (err) {
           err = errno;
           notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE: FAILED creating symlink path=%s tmplink=%s newlink=%s errno=%d\n", spath, tpath, dpath, err);
           tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: FAILED creating symlink path=%s tmplink=%s newlink=%s errno=%d\n", spath, tpath, dpath, err);
           err = 1;
           goto oops;
        }

        //** And add the symlink
        err = tbx_io_symlink(dpath, spath);
        if (err) {
            err = errno;
            notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE: FAILED creating symlink path=%s tmplink=%s newlink=%s errno=%d\n", spath, tpath, dpath, err);
            tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: FAILED creating symlink path=%s tmplink=%s newlink=%s errno=%d\n", spath, tpath, dpath, err);

            err = tbx_io_rename(tpath, spath);
            if (err) {
                err = errno;
                notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE: FAILED UNDOING rename creating symlink path=%s tmplink=%s newlink=%s errno=%d\n", spath, tpath, dpath, err);
                tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: FAILED UNDOING rename symlink path=%s tmplink=%s newlink=%s errno=%d\n", spath, tpath, dpath, err);
                err = 2;
            } else {
                err = 1;  //** Reset the err to force a cleanup
            }
        }
    } else {
        tbx_notify_printf(osf->rebalance_log, 1, "", "SHUFFLE_ABORT_DIR: path=%s\n", spath);
        err = 1;  //** Abort the copy and clean up
    }

oops:
    //** Clear the bookkeeping
    osf->rebalance_path = NULL;
    osf->rebalance_count = 0;
    osf->rebalance_path_len = 0;
    apr_thread_mutex_unlock(osf->rebalance_lock);

    if (err != 0) goto failed;  //** See if we should abort

    //** Remove the source
    osf_purge_dir(os, tpath, 2);
    safe_remove(os, tpath);

    //** Update the shard usage
    shard_usage[to].used += nbytes;
    update_shard_state(os, &(shard_usage[to]));

    //** Print the log entry
    tbx_notify_printf(osf->rebalance_log, 1, "", "SHUFFLE: from:NS to:%d nbytes:%s attr_ns:%s attr_old:%s attr_new:%s\n",
        to, tbx_stk_pretty_print_double_with_scale(1024, nbytes, tpath), spath, spath, dpath);

    return(0);

failed:
    apr_thread_mutex_lock(osf->rebalance_lock);
    osf->rebalance_path = NULL;
    osf->rebalance_count = 0;
    apr_thread_mutex_unlock(osf->rebalance_lock);

    if (err != 0) {
        osf_purge_dir(os, dpath, 2);
        safe_remove(os, dpath);
    }

    return((err == 2) ? 1 : 0);
}

//***********************************************************************
// shuffle_if_needed - Checks to see if we need to shuffle the metadata directory
//      and if needed does the shuffling
//      Returns 1 if finished
//***********************************************************************

int shuffle_if_needed(lio_object_service_fn_t *os, shard_rebalance_t *rinfo, double average_used, char *dir_prefix, struct dirent *entry, int *seed)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int i, from, to, nbytes, retry, done;
    shard_stats_t *shard_usage = rinfo->shard;
    char path[OS_PATH_MAX];
    char slink[OS_PATH_MAX];

    done = 0;

    //** Got an entry on the namespace device and the caller has decided we want to shuffle it
    if (entry->d_type == DT_DIR) {
        if (rinfo->namespace_to_shard > 0) {
            done = shuffle_from_namespace(os, rinfo, average_used, dir_prefix, entry, seed);
        } else {     //** Not sharding NS entries
            done = 0;
        }
        return(done);
    }

    //** If we made it here we have a symlink to a shard
    if (rinfo->namespace_to_shard == 3) {  //** Only shuffling from NS so ignore the already sharded path
        return(0);
    } else if (rinfo->all_converged == 1) {  //** All shards have converged
        if (rinfo->namespace_to_shard < 2) {  //** Doing opportunistic namespace shuffling or no NS suffling
            return(1);     //** Finished
        } else {          //** Want to walk the whole file system shuffling data of the namespace
            return(0);    //** Kick out but keep walking
        }
    }

    //** Not converged so try and shuffle the shard to another one
    //** Get the symlink
    snprintf(path, sizeof(path)-1, "%s/%s", dir_prefix, entry->d_name); path[sizeof(path)-1] = '\0';
    i = readlink(path, slink, sizeof(slink)-1);
    if (i <= 0) {
        tbx_notify_printf(osf->rebalance_log, 1, "", "WARNING: Unable to read shard symlink: namespace:%s\n", path);
        notify_printf(osf->olog, 1, NULL, "WARNING: Unable to read shard symlink: namespace:%s\n", path);
        return(0);
    }
    slink[i] = '\0';  //** We have to NULL terminate it ourselves

    //** Find the shard
    from = -1;
    for (i=0; i<osf->n_shard_prefix; i++) {
        if (strncmp(slink, osf->shard_prefix[i], shard_usage[i].prefix_len) == 0) { //** Got a match
            from = i;
            break;
        }
    }

    if (from == -1) { //** Unknown prefix so log it and kick out
        tbx_notify_printf(osf->rebalance_log, 1, "", "WARNING: Unknown shard prefix: namespace:%s symlink=%s\n", path, slink);
        notify_printf(osf->olog, 1, NULL, "WARNING: Unknown shard prefix: namespace:%s symlink=%s\n", path, slink);
        return(0);
    }

    //** Check if it's converged
    if ((shard_usage[from].used <= shard_usage[from].lo_target) || (shard_usage[from].converged == 1)) return(0);  //** Kick out if underused or converged

    //** Get the space used
    nbytes = du_dir(os, path);
    if (nbytes < osf->relocate_min_size) return(0);  //** To small so skip

    //** Find a target shard
    retry = 1;

again:
    to = rebalance_find_destination(os, shard_usage, average_used, from, nbytes, seed);
    if (to == -1) { //** No suitable target so check if we are finished
        get_shard_usage(os, shard_usage, &average_used);  //** Reload the usage
        i = check_if_balanced(os, shard_usage);  //** And check if done
        if (i == 1) {    //** Everything is balanced so see if we continue just shuffling the NS
            rinfo->all_converged = 1;
            if (rinfo->namespace_to_shard < 2) {  //** Doing opportunistic namespace shuffling or no NS suffling
                return(1);     //** Finished
            }
            return(0);    //** Kick out but keep walking
        }
        if (retry) {   //** Try again since the 1st loop could have been a false converged since it's live
            retry = 0;
            goto again;
        }

        tbx_notify_printf(osf->rebalance_log, 1, "", "WARNING: Can't find a destination! namespace:%s symlink=%s\n", path, slink);
        notify_printf(osf->olog, 1, NULL, "REBALANCE: WARNING: Can't find a destination! namespace:%s symlink=%s\n", path, slink);
        return(0);
    }

    //** Do the move
    done = shuffle_between_shards(os, shard_usage, average_used, from, to, nbytes, path, slink);

    return(done);
}

//***********************************************************************
// rebalance_thread - Does the sharding data rebalancing
//***********************************************************************

void *rebalance_thread(apr_thread_t *th, void *data)
{
    lio_object_service_fn_t *os = data;
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    tbx_inip_file_t *ifd;
    tbx_notify_t *notify;
    shard_rebalance_t *rinfo;
    shard_stats_t *shard_usage;
    double average_used, target_average_used;
    tbx_stack_t *stack;
    char path[OS_PATH_MAX];
    char *dir_prefix;
    DIR *dirfd, *dirfd2;
    int i, finished, seed;
    struct dirent *entry;
    apr_time_t check_interval, next_check;

    //** Make the shard rebalance info
    i = sizeof(shard_rebalance_t) + (osf->n_shard_prefix+1)*sizeof(shard_stats_t);
    tbx_malloc(rinfo, i);
    memset(rinfo, 0, i);
    shard_usage = rinfo->shard;

    //** Load the new params if they exist.  Otherwise we just use what's already configured
    ifd = tbx_inip_file_read(osf->rebalance_config_fname, 0);
    if (ifd) {
        rebalance_load(os, ifd, osf->rebalance_section);
    }
    rinfo->namespace_to_shard = osf->relocate_namespace_attr_to_shard;  //** Copy the NS sharding mode

    //** Make the logging device
    notify = tbx_notify_create(ifd, NULL, osf->rebalance_notify_section);
    tbx_inip_destroy(ifd);  //** Go ahead and close the ifd
    if (notify == NULL) {
        notify_printf(osf->olog, 1, NULL, "WARNING: Missing rebalance_notify_section=%s Falling back to using the OS notify log device!!\n", osf->rebalance_notify_section);
        osf->rebalance_log = osf->olog;
    }
    osf->rebalance_log = notify;

    //** Get the current shard sizes
    for (i=0; i<osf->n_shard_prefix; i++) {   //** Record how long they are for matches
        shard_usage[i].prefix_len = strlen(osf->shard_prefix[i]);
    }
    get_shard_usage(os, shard_usage, &average_used);
    check_if_balanced(os, shard_usage);

    //** Log the initial state
    tbx_notify_printf(osf->rebalance_log, 1, "", "Shard rebalancing options\n");
    tbx_notify_printf(osf->rebalance_log, 1, "", "    relocate_namespace_attr_to_shard = %d # 0=No relocation, 1=Relocate but converge normally, 2=Walk whole FS and relocate, 3=Walk whole FS but ONLY move NS metadata to shards\n", 
            osf->relocate_namespace_attr_to_shard);
     tbx_notify_printf(osf->rebalance_log, 1, "", "    relocate_min_size = %s\n",  tbx_stk_pretty_print_int_with_scale(osf->relocate_min_size, path));
     tbx_notify_printf(osf->rebalance_log, 1, "", "    delta_fraction = %lf\n", osf->delta_fraction);

    tbx_notify_printf(osf->rebalance_log, 1, "", "\n");
    print_shard_usage(os, shard_usage, average_used);
    tbx_notify_printf(osf->rebalance_log, 1, "", "----------------------------------------------------\n");
    tbx_notify_printf(osf->rebalance_log, 1, "", "\n");

    //** Main processing loop
    stack = tbx_stack_new();
    if ((dirfd = tbx_io_opendir(osf->file_path)) == NULL) {
        tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: Unable to open base path: %s\n", osf->file_path);
        notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE: Unable to open base path: %s\n", osf->file_path);
        tbx_stack_free(stack, 0);
    } else {
        tbx_stack_push(stack, tbx_stk_strdup(osf->file_path));
        tbx_stack_push(stack, dirfd);
    }

    seed = 0;  //** Set the initial seed
    target_average_used = average_used + osf->delta_fraction;
    check_interval = apr_time_from_sec(10);
    next_check = check_interval + apr_time_now();
    while ((dirfd = tbx_stack_pop(stack)) != NULL) {
        dir_prefix = tbx_stack_pop(stack);  //** Also get the prefix
        errno = 0;
        while ((entry = tbx_io_readdir(dirfd)) != NULL) {
            if (strcmp(entry->d_name, ".") == 0) {
                errno = 0;
                continue;
            } else if (strcmp(entry->d_name, "..") == 0) {
                errno = 0;
                continue;
            } else if (strcmp(entry->d_name, FILE_ATTR_PREFIX) == 0) {  //** Got a file attr directory
                if (entry->d_type == DT_LNK) { //** Got a symbolic link
                    finished = shuffle_if_needed(os, rinfo, target_average_used, dir_prefix, entry, &seed);
                    if (finished) goto finished;
                } else if ((entry->d_type == DT_DIR) && (osf->relocate_namespace_attr_to_shard > 0)) { //** It's a normal directory
                    finished = shuffle_if_needed(os, rinfo, target_average_used, dir_prefix, entry, &seed);
                    if (finished) goto finished;
                }
            } else if (entry->d_type == DT_DIR) {  //** Got a directory so push it on the stack and recurse
                snprintf(path, sizeof(path)-1, "%s/%s", dir_prefix, entry->d_name);
                if ((dirfd2 = tbx_io_opendir(path)) == NULL) {
                    tbx_notify_printf(osf->rebalance_log, 1, "", "ERROR: Unable to open path: %s\n", path);
                    notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE: Unable to open base path: %s\n", path);
                } else {
                    //** Push the current directory, ie the parent onto the stack
                    tbx_stack_push(stack, dir_prefix);
                    tbx_stack_push(stack, dirfd);

                    //** And reset things to the child we are recuring into
                    dir_prefix = tbx_stk_strdup(path);
                    dirfd = dirfd2;
                }
            }

            errno = 0;
        }

        if (errno != 0) {
            tbx_notify_printf(osf->rebalance_log, 1,"", "ERROR: readdir error! dir_prefix=%s errno=%d\n", dir_prefix, errno);
            notify_printf(osf->olog, 1, NULL, "ERROR: REBALANCE: raddir error! dir_prefix: %s errno=%d\n", dir_prefix, errno);
            goto finished;
        }

        if (apr_time_now() > next_check) { //** Checking if finished
            next_check = apr_time_now() + check_interval;
            get_shard_usage(os, shard_usage, &average_used);
            if (check_if_balanced(os, shard_usage) == 1) {
                goto finished;
            } else {
                //** See if we have a request to kick out
                apr_thread_mutex_lock(osf->rebalance_lock);
                finished = osf->rebalance_running;
                apr_thread_mutex_unlock(osf->rebalance_lock);
                if (finished == -1) {
                    tbx_notify_printf(osf->rebalance_log, 1, "", "FINISHED: Rebalance exited early by user request\n");
                    notify_printf(osf->olog, 1, NULL, "REBALANCE: Rebalance existed early by user request\n");
                    goto finished;
                }
            }
        }

        tbx_io_closedir(dirfd);
        tbx_free(dir_prefix);
        dir_prefix = NULL;
    }

    //** Cleanup
finished:
    tbx_notify_printf(osf->rebalance_log, 1, "", "\n");
    tbx_notify_printf(osf->rebalance_log, 1, "", "----------------------------------------------------\n");
    tbx_notify_printf(osf->rebalance_log, 1, "", "Rebalance finished\n");
    tbx_notify_printf(osf->rebalance_log, 1, "", "\n");
    notify_printf(osf->olog, 1, NULL, "REBALANCE: Rebalance finished\n");
    get_shard_usage(os, shard_usage, &average_used);
    check_if_balanced(os, shard_usage);
    print_shard_usage(os, shard_usage, average_used);

    //** Cleanup the stack
    if (dir_prefix) {
        tbx_io_closedir(dirfd);
        tbx_free(dir_prefix);
    }
    while ((dirfd = tbx_stack_pop(stack)) != NULL) {
        dir_prefix = tbx_stack_pop(stack);  //** Also get the prefix
        tbx_io_closedir(dirfd);
        tbx_free(dir_prefix);
    }
    tbx_stack_free(stack, 0);

    //** And tidy up
    apr_thread_mutex_lock(osf->rebalance_lock);
    osf->rebalance_log = NULL;
    osf->rebalance_running = 0;
    if (notify) tbx_notify_destroy(notify);
    apr_thread_mutex_unlock(osf->rebalance_lock);
    tbx_free(rinfo);

    return(NULL);
}


//***********************************************************************
// osfile_print_open_fd - Prints the open file list
//***********************************************************************

void osfile_print_open_fd(lio_object_service_fn_t *os, FILE *rfd, int print_section_heading)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    char *fname;
    osfile_fd_t *fd;
    tbx_list_iter_t it;

    apr_thread_mutex_lock(osf->open_fd_lock);
    fprintf(rfd, "OSFile Open Files (n=%d) -----------------------------\n", tbx_list_key_count(osf->open_fd_obj));

    it = tbx_list_iter_search(osf->open_fd_obj, NULL, 0);
    tbx_list_next(&it, (tbx_list_key_t *)&fname, (tbx_list_data_t **)&fd);
    while (fname) {
        fprintf(rfd, "   fname=%s ftype=%d mode=%d user_mode=" LU " id=%s\n", fname, fd->ftype, fd->mode, tbx_atomic_get(fd->user_mode), fd->id);
        tbx_list_next(&it, (tbx_list_key_t *)&fname, (tbx_list_data_t **)&fd);
    }
    fprintf(rfd, "\n");
    apr_thread_mutex_unlock(osf->open_fd_lock);
}

//***********************************************************************
// osfile_print_running_config - Prints the running config
//***********************************************************************

void osfile_print_running_config(lio_object_service_fn_t *os, FILE *fd, int print_section_heading)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int i;
    char pp[4096];
    char fname[OS_PATH_MAX];
    apr_status_t value;

    if (osf->ilut) {
        fprintf(fd, "[%s]\n", osf->ilut_section);
        os_inode_lut_print_running_config(osf->ilut, fd);
    }

    if (print_section_heading) fprintf(fd, "[%s]\n", osf->section);
    fprintf(fd, "type = %s\n", OS_TYPE_FILE);
    fprintf(fd, "base_path = %s\n", osf->base_path);
    fprintf(fd, "lock_table_size = %d\n", osf->internal_lock_size);
    fprintf(fd, "max_copy = %d\n", osf->max_copy);
    fprintf(fd, "hardlink_dir_size = %d\n", osf->hardlink_dir_size);
    fprintf(fd, "authz = %s\n", osf->authz_section);
    fprintf(fd, "log_activity = %s  # Use \"global\" to use the default handle\n", osf->os_activity);

    fprintf(fd, "shard_enable = %d\n", osf->shard_enable);
    if (osf->shard_enable) {
        fprintf(fd, "shard_splits = %d\n", osf->shard_splits);
        fprintf(fd, "#n_shard_prefix = %d\n", osf->n_shard_prefix);
        for (i=0; i<osf->n_shard_prefix; i++) {
            fprintf(fd, "shard_prefix = %s\n", osf->shard_prefix[i]);
        }

        fprintf(fd, "relocate_namespace_attr_to_shard = %d # 0=No relocation, 1=Relocate but converge normally, 2=Walk whole FS and relocate, 3=Walk whole FS but ONLY move NS metadata to shards\n", 
            osf->relocate_namespace_attr_to_shard);
        fprintf(fd, "relocate_min_size = %s\n",  tbx_stk_pretty_print_int_with_scale(osf->relocate_min_size, pp));
        fprintf(fd, "delta_fraction = %lf\n", osf->delta_fraction);
        fprintf(fd, "rebalance_notify_section = %s\n", osf->rebalance_notify_section);
        fprintf(fd, "rebalance_config_fname = %s #touch %s-enable to start a rebalance or touch %s-disable to stop rebalancing and then trigger a state dump\n",
             osf->rebalance_config_fname, osf->rebalance_config_fname, osf->rebalance_config_fname);
        fprintf(fd, "rebalance_section = %s\n", osf->rebalance_section);

        //** Check for a trigger
        if (osf->rebalance_running == 0) {
            snprintf(pp, sizeof(pp), "%s-enable", osf->rebalance_config_fname); pp[sizeof(pp)-1] = '\0';
            if (lio_os_local_filetype(pp) != 0) {
                fprintf(fd, "# Starting rebalance\n");

                if (osf->rebalance_thread) {  //** See if we need to clear up an old run
                    apr_thread_join(&value, osf->rebalance_thread);
                    osf->rebalance_thread = NULL;
                }

                remove(pp); //** Remove the trigger file.  If it fails it's Ok

                //** NOTE: osf->mpool should be protected by a lock but it's only used at create/destroy and here which is interrupt driven
                //**       so only a single instance is using the mpool at a time
                apr_thread_mutex_lock(osf->rebalance_lock);   //** We set the running flag here to prevent a race condition doing it in the thread
                osf->rebalance_running = 1;
                apr_thread_mutex_unlock(osf->rebalance_lock);
                tbx_thread_create_assert(&(osf->rebalance_thread), NULL, rebalance_thread, (void *)os, osf->mpool);
            } else {
                fprintf(fd, "# No rebalance running\n");
            }
        } else {
            snprintf(pp, sizeof(pp), "%s-disable", osf->rebalance_config_fname); pp[sizeof(pp)-1] = '\0';
            if (lio_os_local_filetype(pp) != 0) {
                fprintf(fd, "# Stopping rebalance\n");
                apr_thread_mutex_lock(osf->rebalance_lock);
                osf->rebalance_running = -1;   //** This is the trigger to shutdown
                apr_thread_mutex_unlock(osf->rebalance_lock);
                remove(pp); //** Remove the trigger file.  If it fails it's Ok
            } else {
                fprintf(fd, "# Rebalance currently running\n");
            }
        }

    }

    fprintf(fd, "piter_enable = %d\n", osf->piter_enable);
    if (osf->piter_enable) {
        fprintf(fd, "n_piter_threads = %d #** Number of threads for each alist iterator\n", osf->n_piter_threads);
        fprintf(fd, "n_piter_que_fname = %d #** Objects in the fname que\n", osf->n_piter_que_fname);
        fprintf(fd, "n_piter_fname_size = %d #** Max bundle of fnames in a fname que objects\n", osf->n_piter_fname_size);
        fprintf(fd, "n_piter_que_qttr = %d #** Objects in the attr que\n", osf->n_piter_que_attr);
        fprintf(fd, "n_piter_attr_size = %d #** Max size in bytes for each que attr object\n", osf->n_piter_attr_size);
    }

    //** Print the Inode info
    if (osf->inode_ctx) {
        //** Get the current merge state.  The changes are made holding the lock so they don't
        //** cross with osf_inode_merge_stop(), and once that's run the merge is left alone.
        apr_thread_mutex_lock(osf->merge_lock);
        i = osf->running_merge;
        if (osf->merge_shutdown == 0) {
            if (i == -2) { //** Need to join an old thread.  It's done with the lock so it's safe to hold it
                apr_thread_join(&value, osf->inode_merge_thread);
                osf->running_merge = 0;
            }

            //** See if we start/stop a merge
            if (i == 0) {  //** Nothing running so see if we kick one off
                snprintf(fname, sizeof(fname)-1, "%s.enable", osf->mergelog_name);
                if (lio_os_local_filetype(fname) != 0) { //** Got the flag
                    remove(fname);
                    osf->running_merge = 1;
                    tbx_thread_create_assert(&(osf->inode_merge_thread), NULL, perform_inode_merge_thread, (void *)os, osf->mpool);
                }
            } else if (osf->running_merge == 1) {  //** Already running so see if we stop
                snprintf(fname, sizeof(fname)-1, "%s.disable", osf->mergelog_name);
                if (lio_os_local_filetype(fname) != 0) { //** Got the flag
                    remove(fname);
                    osf->running_merge = -1;
                }
            }
        }
        apr_thread_mutex_unlock(osf->merge_lock);

        fprintf(fd, "inode_path = %s\n", osf->inode_path);
        fprintf(fd, "changelog_name = %s  # Changelog to process for merges\n", osf->changelog_name);
        fprintf(fd, "mergelog_name = %s  # Output file for merge.\n", osf->mergelog_name);
        fprintf(fd, "#running_merge = %d   To trigger or stop a merge touch %s.enable or %s.disable and then trigger a state dump. 0=not running, 1=running, -1=aborting\n", i, osf->mergelog_name, osf->mergelog_name);
    } else {
        fprintf(fd, "inode_path = %s  # DISABLED\n", osf->inode_path);
        fprintf(fd, "changelog_name = %s  #C hangelog to process for merges. (DISABLED)\n", osf->changelog_name);
        fprintf(fd, "mergelog_name = %s  # Output file for merge. (DISABLED)\n", osf->mergelog_name);
    }
    if (osf->ilut) {
        fprintf(fd, "ilut_section = %s\n", osf->ilut_section);
    } else {
        fprintf(fd, "ilut_section = %s  # DISABLED\n", osf->ilut_section);
    }

    fprintf(fd, "\n");


    //** Print the notification log section
    if (strcmp(osf->os_activity, "global") != 0) tbx_notify_print_running_config(osf->olog, fd, 1);

    //** Print the AuthZ configuration
    osaz_print_running_config(osf->osaz, fd, 1);

    //** Also print the open files
    osfile_print_open_fd(os, fd, 0);
}

//***********************************************************************
// osfile_destroy
//***********************************************************************

void osfile_destroy(lio_object_service_fn_t *os)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    int i;
    apr_status_t value;

    if (osf->rebalance_thread) {  //** See if we need to clear up an old run
        apr_thread_join(&value, osf->rebalance_thread);
        osf->rebalance_thread = NULL;
    }

    //** Stop any inode merge.  It uses the inode DB and LUT that are torn down below.  On a shutdown the
    //** hook has already stopped it, but we can also be destroyed without one.
    if (osf->merge_lock) {
        lio_shutdown_hook_remove(osf_inode_merge_stop, os);
        osf_inode_merge_stop(os);
    }

    for (i=0; i<osf->internal_lock_size; i++) {
        apr_thread_mutex_destroy(osf->internal_lock[i]);
        apr_thread_mutex_destroy(osf->names_lock[i]);
    }
    tbx_free(osf->internal_lock);
    tbx_free(osf->names_lock);

    if (osf->rebalance_notify_section) tbx_free(osf->rebalance_notify_section);
    if (osf->rebalance_config_fname) tbx_free(osf->rebalance_config_fname);
    if (osf->rebalance_section) tbx_free(osf->rebalance_section);

    fobj_lock_destroy(osf->os_lock);
    fobj_lock_destroy(osf->os_lock_user);
    tbx_list_destroy(osf->vattr_prefix);
    tbx_list_destroy(osf->open_fd_obj);
    tbx_list_destroy(osf->open_fd_rp);

    if (osf->shard_prefix) {
        for (i=0; i<osf->n_shard_prefix; i++) {
            if (osf->shard_prefix[i]) tbx_free(osf->shard_prefix[i]);
        }
        tbx_free(osf->shard_prefix);
    }

    //** Teardown the Inode DB and LUT
    if (osf->ilut) os_inode_lut_destroy(osf->ilut);
    if (osf->inode_ctx) os_inode_close_ctx(osf->inode_ctx);
    if (osf->inode_path) tbx_free(osf->inode_path);
    if (osf->ilut_section) tbx_free(osf->ilut_section);
    if (osf->changelog_name) tbx_free(osf->changelog_name);
    if (osf->mergelog_name) tbx_free(osf->mergelog_name);

    osaz_destroy(osf->osaz);

    tbx_apr_pool_destroy(osf->mpool);

    if (osf->olog == os_notify_handle) os_notify_handle = NULL;  //** Clear the global handle if we own it
    if (osf->olog && (strcmp(osf->os_activity, "global") != 0)) tbx_notify_destroy(osf->olog);
    if (osf->os_activity) tbx_free(osf->os_activity);
    if (osf->authz_section) tbx_free(osf->authz_section);
    if (osf->section) tbx_free(osf->section);
    tbx_free(osf->host_id);
    tbx_free(osf->base_path);
    tbx_free(osf->file_path);
    tbx_free(osf->hardlink_path);
    tbx_free(osf);
    tbx_free(os);
}

//***********************************************************************
// osf_load_shard_prefix - Loads the shard prefixes
//***********************************************************************

void osf_load_shard_prefix(lio_object_service_fn_t *os, tbx_inip_file_t *fd, const char *section)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)os->priv;
    tbx_inip_group_t *g;
    tbx_inip_element_t *ele;
    char *key, *value;
    int n;
    tbx_stack_t *stack;

    g = tbx_inip_group_find(fd, section);
    if (g == NULL) {
        log_printf(0, "WARNING: Can't find OSFile section: %s\n", section);
        return;
    }

    //** Get all the paths
    stack = tbx_stack_new();
    ele = tbx_inip_ele_first(g);
    while (ele != NULL) {
        key = tbx_inip_ele_get_key(ele);
        if (strcmp(key, "shard_prefix") == 0) {
            value = tbx_inip_ele_get_value(ele);
            tbx_stack_move_to_bottom(stack);
            tbx_stack_insert_below(stack, tbx_stk_strdup(value));
        }
        ele = tbx_inip_ele_next(ele);
    }

    n = 0;
    if (tbx_stack_count(stack) > 0) {
        //** Now convert them to a list
        tbx_type_malloc_clear(osf->shard_prefix, char *, tbx_stack_count(stack)+1);  //** The +1 is to make the while loop happy
        while ((osf->shard_prefix[n] = tbx_stack_pop(stack)) != NULL) {
            n++;
        }
    }

    osf->n_shard_prefix = n;
    tbx_stack_free(stack, 0);
}

//***********************************************************************
//  object_service_file_create - Creates a file backed OS
//***********************************************************************

lio_object_service_fn_t *object_service_file_create(lio_service_manager_t *ess, tbx_inip_file_t *fd, char *section)
{
    lio_object_service_fn_t *os;
    lio_osfile_priv_t *osf;
    osaz_create_t *osaz_create;
    char pname[OS_PATH_MAX], pattr[2*OS_PATH_MAX], rpath[OS_PATH_MAX];
    char *atype, *asection, *rp;
    int i, j, err;

    if (section == NULL) section = osf_default_options.section;

    tbx_type_malloc_clear(os, lio_object_service_fn_t, 1);
    tbx_type_malloc_clear(osf, lio_osfile_priv_t, 1);
    os->priv = (void *)osf;
    tbx_apr_pool_create(&osf->mpool, NULL);

    osf->section = tbx_stk_strdup(section);

    osf->tpc = lio_lookup_service(ess, ESS_RUNNING, ESS_TPC_UNLIMITED);
    osf->olog = lio_lookup_service(ess, ESS_RUNNING, ESS_NOTIFY);
    osf->base_path = NULL;
    osf->authn = lio_lookup_service(ess, ESS_RUNNING, ESS_AUTHN);
    if (fd == NULL) {
        osf->base_path = tbx_stk_strdup("./osfile");

        osaz_create = lio_lookup_service(ess, OSAZ_AVAILABLE, OSAZ_TYPE_FAKE);
        osf->osaz = (*osaz_create)(ess, NULL, NULL, os);
        osf->internal_lock_size = 200;
        osf->max_copy = 1024*1024;
        osf->hardlink_dir_size = 256;
        osf->os_activity = tbx_stk_strdup(osf_default_options.os_activity);
    } else {
        osf->base_path = tbx_inip_get_string(fd, section, "base_path", osf_default_options.base_path);
        osf->os_activity = tbx_inip_get_string(fd, section, "log_activity", osf_default_options.os_activity);
        osf->internal_lock_size = tbx_inip_get_integer(fd, section, "lock_table_size", osf_default_options.internal_lock_size);
        osf->max_copy = tbx_inip_get_integer(fd, section, "max_copy", osf_default_options.max_copy);
        osf->hardlink_dir_size = tbx_inip_get_integer(fd, section, "hardlink_dir_size", osf_default_options.hardlink_dir_size);
        asection = tbx_inip_get_string(fd, section, "authz", osf_default_options.authz_section);
        osf->authz_section = asection;
        atype = (asection == NULL) ? tbx_stk_strdup(OSAZ_TYPE_FAKE) : tbx_inip_get_string(fd, asection, "type", OSAZ_TYPE_FAKE);
        osaz_create = lio_lookup_service(ess, OSAZ_AVAILABLE, atype);
        osf->osaz = (*osaz_create)(ess, fd, asection, os);
        tbx_free(atype);
        if (osf->osaz == NULL) {
            tbx_free(osf->base_path);
            tbx_free(osf);
            tbx_free(os);
            return(NULL);
        }

        //** Now get the sharding info
        osf->shard_enable = tbx_inip_get_integer(fd, section, "shard_enable", osf_default_options.shard_enable);
        if (osf->shard_enable) {
            osf->shard_splits = tbx_inip_get_integer(fd, section, "shard_splits", osf_default_options.shard_splits);
            if (osf->shard_splits <= 0) {
                log_printf(0, "WARNING: shard_splits=%d. Disabling sharding\n", osf->shard_splits);
                osf->shard_enable = 0;
                goto next;
            }

            osf_load_shard_prefix(os, fd, section);
            if (osf->n_shard_prefix == 0) {
                log_printf(0, "WARNING: n_shard_prefix=%d. Disabling sharding\n", osf->n_shard_prefix);
                osf->shard_enable = 0;
                goto next;
            }
        }

        //** Load a default set of rebalance options
        osf->relocate_namespace_attr_to_shard = osf_default_options.relocate_namespace_attr_to_shard;
        osf->relocate_min_size = osf_default_options.relocate_min_size;
        osf->delta_fraction = osf_default_options.delta_fraction;
        osf->rebalance_notify_section = tbx_stk_strdup(osf_default_options.rebalance_notify_section);
        osf->rebalance_config_fname = tbx_inip_get_string(fd, section, "rebalance_config_fname", osf_default_options.rebalance_config_fname);
        osf->rebalance_section = tbx_inip_get_string(fd, section, "rebalance_section", osf_default_options.rebalance_section);
        rebalance_load(os, fd, section);

        //** Get all the parallel iter values if enabled
        osf->piter_enable = tbx_inip_get_integer(fd, section, "piter_enable", osf_default_options.piter_enable);  //** Enable parallel iterators
        if (osf->piter_enable) {
            //** Number of piter threads. For max performance this should be a a multiple of the number of shards.
            osf->n_piter_threads = tbx_inip_get_integer(fd, section, "n_piter_threads", osf_default_options.n_piter_threads);

            //** These handle how many fnames can be buffered. que_fname=# of objects in the fname que and fname_size=max # of fname in each object
            //** A new object is always created on a directory change.
            osf->n_piter_que_fname = tbx_inip_get_integer(fd, section, "n_piter_que_fname", osf_default_options.n_piter_que_fname);
            osf->n_piter_fname_size = tbx_inip_get_integer(fd, section, "n_piter_fname_size", osf_default_options.n_piter_fname_size);

            //** These handle how much memory is used to buffer parallel iter responses.  que_attr=# of objects in the attr que and
            //** attr_size=Max size in bytes for each que_attr object.  This allows packing of multiple fname/attr fetches into a single object
            //** Each entry consists of all the requested objects for a single fname. attrs for an fname are not split across objects.
            osf->n_piter_que_attr = tbx_inip_get_integer(fd, section, "n_piter_que_attr", osf_default_options.n_piter_que_attr);
            osf->n_piter_attr_size = tbx_inip_get_integer(fd, section, "n_piter_attr_size", osf_default_options.n_piter_attr_size);
        }

        //** See if we are tracking inodes
        osf->inode_path = tbx_inip_get_string(fd, section, "inode_path", osf_default_options.inode_path);
fprintf(stderr, "INODE_PATH=%s\n", osf->inode_path);
        if (osf->inode_path) {  //** Open the Inode DB
            osf->inode_ctx = os_inode_open_ctx(osf->inode_path, OS_INODE_OPEN_READ_WRITE, -1);
            if (osf->inode_ctx == NULL) {
                log_printf(0, "ERROR: Unable to open DB ctx! prefix=%s mode=%d n_shards=%d\n", osf->inode_path, OS_INODE_OPEN_READ_WRITE, -1);
                if (osf->inode_path) { tbx_free(osf->inode_path); osf->inode_path = NULL; }
            } else {
                os_inode_walk_setup(1);
                osf->ilut_section = tbx_inip_get_string(fd, section, "ilut_section", osf_default_options.ilut_section);
                if (osf->ilut_section) {
                    osf->ilut = os_inode_lut_load(ess, fd, osf->ilut_section);
                    if (osf->ilut == NULL) {
                        log_printf(0, "ERROR: Unable to create Inode LUT ctx! section=%s\n", osf->ilut_section);
                    }
                }
            }

            osf->changelog_name = tbx_inip_get_string(fd, section, "changelog_name", osf_default_options.changelog_name);
            osf->mergelog_name = tbx_inip_get_string(fd, section, "mergelog_name", osf_default_options.mergelog_name);
            apr_thread_mutex_create(&(osf->merge_lock), APR_THREAD_MUTEX_DEFAULT, osf->mpool);
            lio_shutdown_hook_add(osf_inode_merge_stop, os);  //** The merge has to stop before lio_gc is torn down
        }
    }

next:
    //** Get the base path and also make sure it isn't symlinked in.  This is a requirement for all the realpath() calls to work
    snprintf(pname, OS_PATH_MAX, "%s/%s", osf->base_path, "file");
    rpath[0] = '\0';
    rp = realpath(pname, rpath);
    if ((rp == NULL) || (strcmp(pname, rpath) != 0)) {
        log_printf(0, "ERROR: File base path is a symlink which is not allowed!!!!!!!\n");
        log_printf(0, "ERROR: base_path=%s with base path for files=%s\n", osf->base_path, pname);
        log_printf(0, "ERROR: realpath(%s) = %s and they should be the same!\n", pname, rpath);
        log_printf(0, "aborting\n");
        fprintf(stderr, "ERROR: File base path is a symlink which is not allowed!!!!!!!\n");
        fprintf(stderr, "ERROR: base_path=%s with base path for files=%s\n", osf->base_path, pname);
        fprintf(stderr, "ERROR: realpath(%s) = %s and they should be the same!\n", pname, rpath);
        fprintf(stderr, "aborting\n");
        tbx_log_flush();
        fflush(stderr);
        abort();
    }

    osf->file_path = tbx_stk_strdup(pname);
    osf->file_path_len = strlen(osf->file_path);
    snprintf(pname, OS_PATH_MAX, "%s/%s", osf->base_path, "hardlink");
    osf->hardlink_path = tbx_stk_strdup(pname);
    osf->hardlink_path_len = strlen(osf->hardlink_path);

    tbx_type_malloc_clear(osf->internal_lock, apr_thread_mutex_t *, osf->internal_lock_size);
    tbx_type_malloc_clear(osf->names_lock, apr_thread_mutex_t *, osf->internal_lock_size);
    for (i=0; i<osf->internal_lock_size; i++) {
        apr_thread_mutex_create(&(osf->names_lock[i]), APR_THREAD_MUTEX_DEFAULT, osf->mpool);
        apr_thread_mutex_create(&(osf->internal_lock[i]), APR_THREAD_MUTEX_DEFAULT, osf->mpool);
    }
    if (osf->shard_enable) apr_thread_mutex_create(&(osf->rebalance_lock), APR_THREAD_MUTEX_DEFAULT, osf->mpool);

    osf->os_lock = fobj_lock_create();
    osf->os_lock_user = fobj_lock_create();
    osf->open_fd_obj = tbx_list_create(1, &tbx_list_string_compare, tbx_list_string_dup, tbx_list_simple_free, tbx_list_no_data_free);
    osf->open_fd_rp = tbx_list_create(1, &tbx_list_string_compare, tbx_list_string_dup, tbx_list_simple_free, tbx_list_no_data_free);
    apr_thread_mutex_create(&(osf->open_fd_lock), APR_THREAD_MUTEX_DEFAULT, osf->mpool);

    osf->base_path_len = strlen(osf->base_path);

    //** Get the default host ID for opens
    char hostname[1024];
    apr_gethostname(hostname, sizeof(hostname), osf->mpool);
    osf->host_id = tbx_stk_strdup(hostname);

    //** Make and install the virtual attributes
    osf->vattr_hash = apr_hash_make(osf->mpool);
    osf->vattr_prefix = tbx_list_create(0, &tbx_list_string_compare, tbx_list_string_dup, tbx_list_simple_free, tbx_list_no_data_free);

    osf->lock_va.attribute = "os.lock";
    osf->lock_va.priv = os;
    osf->lock_va.get = va_lock_get_attr;
    osf->lock_va.set = va_null_set_attr;
    osf->lock_va.get_link = va_null_get_link_attr;

    osf->lock_user_va.attribute = "os.lock.user";
    osf->lock_user_va.priv = os;
    osf->lock_user_va.get = va_lock_user_get_attr;
    osf->lock_user_va.set = va_null_set_attr;
    osf->lock_user_va.get_link = va_null_get_link_attr;

    osf->realpath_va.attribute = "os.realpath";
    osf->realpath_va.priv = os;
    osf->realpath_va.get = va_realpath_attr;
    osf->realpath_va.set = va_null_set_attr;
    osf->realpath_va.get_link = va_null_get_link_attr;

    osf->link_va.attribute = "os.link";
    osf->link_va.priv = os;
    osf->link_va.get = va_link_get_attr;
    osf->link_va.set = va_null_set_attr;
    osf->link_va.get_link = va_null_get_link_attr;

    osf->link_count_va.attribute = "os.link_count";
    osf->link_count_va.priv = os;
    osf->link_count_va.get = va_link_count_get_attr;
    osf->link_count_va.set = va_null_set_attr;
    osf->link_count_va.get_link = va_null_get_link_attr;

    osf->type_va.attribute = "os.type";
    osf->type_va.priv = os;
    osf->type_va.get = va_type_get_attr;
    osf->type_va.set = va_null_set_attr;
    osf->type_va.get_link = va_null_get_link_attr;

    osf->create_va.attribute = "os.create";
    osf->create_va.priv = os;
    osf->create_va.get = va_create_get_attr;
    osf->create_va.set = va_null_set_attr;
    osf->create_va.get_link = va_null_get_link_attr;

    if (osf->inode_ctx) {
        osf->inode_va.attribute = "system.inode";
        osf->inode_va.priv = os;
        osf->inode_va.get = va_inode_get_attr;
        osf->inode_va.set = va_inode_set_attr;
        osf->inode_va.get_link = va_null_get_link_attr;  //** The timestamp routine just peels off the PVA so can reuse it
        apr_hash_set(osf->vattr_hash, osf->inode_va.attribute, APR_HASH_KEY_STRING, &(osf->inode_va));
    }

    apr_hash_set(osf->vattr_hash, osf->lock_va.attribute, APR_HASH_KEY_STRING, &(osf->lock_va));
    apr_hash_set(osf->vattr_hash, osf->lock_user_va.attribute, APR_HASH_KEY_STRING, &(osf->lock_user_va));
    apr_hash_set(osf->vattr_hash, osf->realpath_va.attribute, APR_HASH_KEY_STRING, &(osf->realpath_va));
    apr_hash_set(osf->vattr_hash, osf->link_va.attribute, APR_HASH_KEY_STRING, &(osf->link_va));
    apr_hash_set(osf->vattr_hash, osf->link_count_va.attribute, APR_HASH_KEY_STRING, &(osf->link_count_va));
    apr_hash_set(osf->vattr_hash, osf->type_va.attribute, APR_HASH_KEY_STRING, &(osf->type_va));
    apr_hash_set(osf->vattr_hash, osf->create_va.attribute, APR_HASH_KEY_STRING, &(osf->create_va));

    osf->attr_link_pva.attribute = "os.attr_link";
    osf->attr_link_pva.priv = (void *)(long)strlen(osf->attr_link_pva.attribute);
    osf->attr_link_pva.get = va_attr_link_get_attr;
    osf->attr_link_pva.set = va_null_set_attr;
    osf->attr_link_pva.get_link = va_attr_link_get_attr;

    osf->attr_type_pva.attribute = "os.attr_type";
    osf->attr_type_pva.priv = (void *)(long)(strlen(osf->attr_type_pva.attribute));
    osf->attr_type_pva.get = va_attr_type_get_attr;
    osf->attr_type_pva.set = va_null_set_attr;
    osf->attr_type_pva.get_link = va_null_get_link_attr;

    osf->timestamp_pva.attribute = "os.timestamp";
    osf->timestamp_pva.priv = (void *)(long)(strlen(osf->timestamp_pva.attribute));
    osf->timestamp_pva.get = va_timestamp_get_attr;
    osf->timestamp_pva.set = va_timestamp_set_attr;
    osf->timestamp_pva.get_link = va_timestamp_get_link_attr;

    osf->append_pva.attribute = "os.append";
    osf->append_pva.priv = (void *)(long)(strlen(osf->append_pva.attribute));
    osf->append_pva.get = va_append_get_attr;
    osf->append_pva.set = va_append_set_attr;
    osf->append_pva.get_link = va_timestamp_get_link_attr;  //** The timestamp routine just peels off the PVA so can reuse it

    if (osf->inode_ctx) {
        osf->inode_lookup_pva.attribute = "os.inode";
        osf->inode_lookup_pva.priv = (void *)(long)(strlen(osf->inode_lookup_pva.attribute));
        osf->inode_lookup_pva.get = va_inode_lookup_get_attr;
        osf->inode_lookup_pva.set = va_null_set_attr;
        osf->inode_lookup_pva.get_link = va_null_get_link_attr;
        tbx_list_insert(osf->vattr_prefix, osf->inode_lookup_pva.attribute, &(osf->inode_lookup_pva));
    }

    tbx_list_insert(osf->vattr_prefix, osf->attr_link_pva.attribute, &(osf->attr_link_pva));
    tbx_list_insert(osf->vattr_prefix, osf->attr_type_pva.attribute, &(osf->attr_type_pva));
    tbx_list_insert(osf->vattr_prefix, osf->timestamp_pva.attribute, &(osf->timestamp_pva));
    tbx_list_insert(osf->vattr_prefix, osf->append_pva.attribute, &(osf->append_pva));

    os->type = OS_TYPE_FILE;

    os->print_running_config = osfile_print_running_config;
    os->destroy_service = osfile_destroy;
    os->exists = osfile_exists;
    os->realpath = osfile_realpath;
    os->exec_modify = osfile_object_exec_modify;
    os->create_object = osfile_create_object;
    os->create_object_with_attrs = osfile_create_object_with_attrs;
    os->remove_object = osfile_remove_object;
    os->remove_object_inode = osfile_remove_object_inode;
    os->remove_regex_object = osfile_remove_regex_object;
    os->abort_remove_regex_object = osfile_abort_remove_regex_object;
    os->move_object = osfile_move_object;
    os->replace_object = osfile_replace_object;
    os->move_object_stash = osfile_replace_object;
    os->symlink_object = osfile_symlink_object;
    os->hardlink_object = osfile_hardlink_object;
    os->create_object_iter = osfile_create_object_iter;
    os->create_object_iter_alist = osfile_create_object_iter_alist;
    os->next_object = osfile_next_object;
    os->destroy_object_iter = osfile_destroy_object_iter;
    os->open_object = osfile_open_object;
    os->close_object = osfile_close_object;
    os->abort_open_object = osfile_abort_open_object;
    os->lock_user_object = osfile_lock_user_object;
    os->abort_lock_user_object = osfile_abort_lock_user_object;
    os->get_attr = osfile_get_attr;
    os->set_attr = osfile_set_attr;
    os->symlink_attr = osfile_symlink_attr;
    os->copy_attr = osfile_copy_attr;
    os->get_multiple_attrs = osfile_get_multiple_attrs;
    os->get_multiple_attrs_immediate = osfile_get_multiple_attrs_immediate;
    os->set_multiple_attrs = osfile_set_multiple_attrs;
    os->set_multiple_attrs_immediate = osfile_set_multiple_attrs_immediate;
    os->copy_multiple_attrs = osfile_copy_multiple_attrs;
    os->symlink_multiple_attrs = osfile_symlink_multiple_attrs;
    os->move_attr = osfile_move_attr;
    os->move_multiple_attrs = osfile_move_multiple_attrs;
    os->regex_object_set_multiple_attrs = osfile_regex_object_set_multiple_attrs;
    os->abort_regex_object_set_multiple_attrs = osfile_abort_regex_object_set_multiple_attrs;
    os->create_attr_iter = osfile_create_attr_iter;
    os->next_attr = osfile_next_attr;
    os->destroy_attr_iter = osfile_destroy_attr_iter;

    os->create_fsck_iter = osfile_create_fsck_iter;
    os->destroy_fsck_iter = osfile_destroy_fsck_iter;
    os->next_fsck = osfile_next_fsck;
    os->fsck_object = osfile_fsck_object;

    //** Check if everything is copacetic with the root dir
    if (lio_os_local_filetype(osf->base_path) <= 0) {
        log_printf(0, "Base Path doesn't exist!  base_path=%s\n", osf->base_path);
        os_destroy(os);
        os = NULL;
        return(NULL);
    }

    if (lio_os_local_filetype(osf->file_path) <= 0) {
        log_printf(0, "File Path doesn't exist!  file_path=%s\n", osf->file_path);
        os_destroy(os);
        os = NULL;
        return(NULL);
    }

    if (lio_os_local_filetype(osf->hardlink_path) <= 0) {
        log_printf(0, "Hard link Path doesn't exist!  hardlink_path=%s\n", osf->hardlink_path);
        os_destroy(os);
        os = NULL;
        return(NULL);
    }

    snprintf(pname, OS_PATH_MAX, "%s/%s", osf->file_path, FILE_ATTR_PREFIX);
    if (lio_os_local_filetype(pname) <= 0) {  //** Missing attr directory for base so create it
        i = mkdir(pname, DIR_PERMS);
        if (i != 0) {
            log_printf(0, "Base path attributes directory cannot be created! base_path_attr=%s\n", pname);
            os_destroy(os);
            os = NULL;
            return(NULL);
        }
    }

    //** Make sure all the hardlink dirs exist
    for (i=0; i<osf->hardlink_dir_size; i++) {
        snprintf(pname, OS_PATH_MAX, "%s/%d", osf->hardlink_path, i);
        if (lio_os_local_filetype(pname) == 0) {
            err = mkdir(pname, DIR_PERMS);
            if (err != 0) {
                log_printf(0, "Error creating hardlink directory! full=%s\n", pname);
                os_destroy(os);
                os = NULL;
                return(NULL);
            }
        }

        //** Check the attribute directory exists
        snprintf(pattr, sizeof(pattr), "%s/%s", pname, FILE_ATTR_PREFIX);
        if (lio_os_local_filetype(pattr) == 0) {
            err = mkdir(pattr, DIR_PERMS);
            if (err != 0) {
                log_printf(0, "Error creating hardlink object attr directory! full=%s\n", pattr);
                os_destroy(os);
                os = NULL;
                return(NULL);
            }
        }

        //** Check that the orphaned hardlinks exist
        snprintf(pattr, sizeof(pattr), "%s/orphaned", pname);
        if (lio_os_local_filetype(pattr) == 0) {
            err = mkdir(pattr, DIR_PERMS);
            if (err != 0) {
                log_printf(0, "Error creating orphaned hardlinks directory! full=%s\n", pattr);
                os_destroy(os);
                os = NULL;
                return(NULL);
            }
        }

        //** Check that the orphaned hardlinks exist
        snprintf(pattr, sizeof(pattr), "%s/broken", pname);
        if (lio_os_local_filetype(pattr) == 0) {
            err = mkdir(pattr, DIR_PERMS);
            if (err != 0) {
                log_printf(0, "Error creating broken hardlinks directory! full=%s\n", pattr);
                os_destroy(os);
                os = NULL;
                return(NULL);
            }
        }
    }

    //** If we have sharding enabled make sure all those directories are there
    if (osf->shard_enable == 1) {
        for (i=0; i<osf->n_shard_prefix; i++) {
            for (j=0; j<osf->shard_splits; j++) {
                snprintf(pname, OS_PATH_MAX, "%s/%d", osf->shard_prefix[i], j);
                if (lio_os_local_filetype(pname) == 0) {
                    err = mkdir(pname, DIR_PERMS);
                    if (err != 0) {
                        log_printf(0, "ERROR creating shard_prefix split directory! full=%s\n", pname);
                        os_destroy(os);
                        os = NULL;
                        return(NULL);
                    }
                }
                snprintf(pname, OS_PATH_MAX, "%s/%d/hardlink", osf->shard_prefix[i], j);
                if (lio_os_local_filetype(pname) == 0) {
                    err = mkdir(pname, DIR_PERMS);
                    if (err != 0) {
                        log_printf(0, "ERROR creating shard_prefix hardlink split directory! full=%s\n", pname);
                        os_destroy(os);
                        os = NULL;
                        return(NULL);
                    }
                }

                //** And also make the "orphaned" directories
                snprintf(pname, OS_PATH_MAX, "%s/%d/orphaned", osf->shard_prefix[i], j);
                if (lio_os_local_filetype(pname) == 0) {
                    err = mkdir(pname, DIR_PERMS);
                    if (err != 0) {
                        log_printf(0, "ERROR creating shard_prefix split orphaned directory! full=%s\n", pname);
                        os_destroy(os);
                        os = NULL;
                        return(NULL);
                    }
                }
                snprintf(pname, OS_PATH_MAX, "%s/%d/hardlink/orphaned", osf->shard_prefix[i], j);
                if (lio_os_local_filetype(pname) == 0) {
                    err = mkdir(pname, DIR_PERMS);
                    if (err != 0) {
                        log_printf(0, "ERROR creating shard_prefix hardlink split orphaned directory! full=%s\n", pname);
                        os_destroy(os);
                        os = NULL;
                        return(NULL);
                    }
                }
            }
        }
    }

    //** Make the activity log
    if (strcmp(osf->os_activity, "global") != 0) {
        osf->olog = tbx_notify_create(fd, NULL, osf->os_activity);
    }

    //** If no one else has installed anything go ahead and install ours
    if (os_notify_handle == NULL) os_notify_handle = osf->olog;

    return(os);
}


//***********************************************************************
//  local_next_object - returns the next local object
//***********************************************************************

int local_next_object(local_object_iter_t *it, char **myfname, int *prefix_len)
{
    int dir_change;

    return(osf_next_object(it->oit, myfname, prefix_len, &dir_change));
}


//***********************************************************************
//  Dummy OSAZ routine for the local iter
//***********************************************************************

int local_osaz_object_access(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug, const char *path, int mode)
{
    return(2);
}

int local_osaz_object_create_remove(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug, const char *path)
{
    return(1);
}

int local_osaz_attr_create_remove(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug, const char *path, const char *key)
{
    return(1);
}

int local_osaz_attr_access(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug, const char *path, const char *key, int mode, osaz_attr_filter_t *filter)
{
    return(2);
}

void local_osaz_ug_hint_init(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug)
{
    return;
}

void local_osaz_ug_hint_free(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug)
{
    return;
}

void local_osaz_ug_hint_set(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug)
{
    return;
}

int local_osaz_ug_hint_get(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug)
{
    return(-1);
}

//***********************************************************************
// create_local_object_iter - Creates a local object iterator
//***********************************************************************

local_object_iter_t *create_local_object_iter(lio_os_regex_table_t *path, lio_os_regex_table_t *object_regex, int object_types, int recurse_depth)
{
    local_object_iter_t *it;
    lio_osfile_priv_t *osf;

    tbx_type_malloc_clear(it, local_object_iter_t, 1);

    //** Make a bare bones os_file object
    tbx_type_malloc_clear(it->os, lio_object_service_fn_t, 1);
    tbx_type_malloc_clear(osf, lio_osfile_priv_t, 1);
    tbx_type_malloc_clear(osf->osaz, lio_os_authz_t, 1);
    it->os->priv = (void *)osf;
    osf->file_path = "";
    osf->osaz->object_create = local_osaz_object_create_remove;
    osf->osaz->object_remove = local_osaz_object_create_remove;
    osf->osaz->object_access = local_osaz_object_access;
    osf->osaz->attr_create = local_osaz_attr_create_remove;
    osf->osaz->attr_remove = local_osaz_attr_create_remove;
    osf->osaz->attr_access = local_osaz_attr_access;
    osf->osaz->ug_hint_set = local_osaz_ug_hint_set;
    osf->osaz->ug_hint_get = local_osaz_ug_hint_get;
    osf->osaz->ug_hint_init = local_osaz_ug_hint_init;
    osf->osaz->ug_hint_free = local_osaz_ug_hint_free;

    it->oit = osfile_create_object_iter(it->os, NULL, path, object_regex, object_types, NULL, recurse_depth, NULL, 0);

    return(it);
}

//***********************************************************************
// destroy_local_object_iter -Destroys the loca file iter
//***********************************************************************

void destroy_local_object_iter(local_object_iter_t *it)
{
    lio_osfile_priv_t *osf = (lio_osfile_priv_t *)it->os->priv;

    osfile_destroy_object_iter(it->oit);

    tbx_free(osf->osaz);
    tbx_free(osf);
    tbx_free(it->os);
    tbx_free(it);
}
