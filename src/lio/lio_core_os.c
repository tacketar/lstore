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

#define _log_module_index 189

#include <errno.h>
#include <gop/gop.h>
#include <gop/mq.h>
#include <gop/opque.h>
#include <gop/tp.h>
#include <gop/types.h>
#include <lio/segment.h>
#include <stdio.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <string.h>
#include <sys/stat.h>
#include <tbx/assert_result.h>
#include <tbx/fmttypes.h>
#include <tbx/log.h>
#include <tbx/normalize_path.h>
#include <tbx/skiplist.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
#include <tbx/random.h>
#include <unistd.h>

#include "authn.h"
#include "blacklist.h"
#include "cache.h"
#include "ex3.h"
#include "ex3/types.h"
#include "lio.h"
#include "os.h"

#define COS_DEBUG_NOTIFY(fmt, ...) if (os_notify_handle) _tbx_notify_printf(os_notify_handle, 1, NULL, __func__, __LINE__, fmt, ## __VA_ARGS__)

//** A name can be 255 characters.  The LServer adds a 6 character prefix for the attributes and a move adds up to 14, ".mv-<uint>"
#define MOVE_STASH_NAME_MAX (255-6-14)

#define FSCK_SIZE_MAX_TRIES 10  //** How many times a size repair is redone because the file keeps changing
#define REMOVE_MAX_TRIES 10  //** How many times a remove starts over because the name became a different file

#define _n_fsck_keys 5
static char *_fsck_keys[] = { "system.owner", "system.inode", "system.exnode", "system.exnode.size", "system.exnode.data" };

#define _n_lio_file_keys 7
#define _n_lio_dir_keys 6
#define _n_lio_create_keys 7

static char *_lio_create_keys[] = { "system.owner", "os.timestamp.system.create", "os.timestamp.system.modify_data",
                                    "os.timestamp.system.modify_attr", "system.inode", "system.exnode", "system.exnode.size"
                                  };

//** NOTE: the _lio_stat_keys it is assumed the system.inode is in the 1st slot. FS uses a superset of these so any changes need to be coordinated
char *_lio_stat_keys[] = { "system.inode", "system.modify_data", "system.modify_attr", "system.exnode.size", "os.type", "os.link_count", "os.link" };

typedef struct {
    lio_config_t *lc;
    lio_creds_t *creds;
    char *src_path;
    char *dest_path;
    char *id;
    char *ex;
    ex_id_t *inode;
    char *rm_inode;         //** Only used for a remove.  It's the inode of the file with the exnode ex
    char *want_inode;       //** Used with only_same.  NULL means the object didn't have an inode
    int only_same;          //** Only remove the object if it has want_inode.  Otherwise it's left alone and the remove fails
    const char **attr_extra;
    const char **val_extra;
    int *v_size_extra;
    int n_extra;
    int type;
} lio_mk_mv_rm_t;

typedef struct {
    lio_config_t *lc;
    lio_creds_t *creds;
    lio_os_regex_table_t *rpath;
    lio_os_regex_table_t *robj;
    int recurse_depth;
    int obj_types;
    int np;
} lio_remove_regex_t;

typedef struct {
    char *fname;
    char *val[_n_fsck_keys];
    int v_size[_n_fsck_keys];
    int ftype;
} lio_fsck_task_t;

struct lio_fsck_iter_t {
    lio_config_t *lc;
    lio_creds_t *creds;
    char *path;
    lio_os_regex_table_t *regex;
    os_object_iter_t *it;
    int owner_mode;
    int exnode_mode;
    char *owner;
    char *val[_n_fsck_keys];
    int v_size[_n_fsck_keys];
    lio_fsck_task_t *task;
    gop_opque_t *q;
    int n;
    int firsttime;
    int iter_failed;  //** The object listing failed so the scan didn't see everything
    ex_off_t visited_count;
};

typedef struct {
    lio_config_t *lc;
    lio_creds_t *creds;
    char *path;
    char **val;
    int *v_size;
    int ftype;
    int full;
    int owner_mode;
    int exnode_mode;
    char *owner;
} lio_fsck_check_t;

lio_file_handle_t *_lio_get_file_handle(lio_config_t *lc, ex_id_t ino);
int ex_id_compare_fn(void *arg, tbx_sl_key_t *a, tbx_sl_key_t *b);
tbx_sl_compare_t ex_id_compare = {.fn=ex_id_compare_fn, .arg=NULL };

//***********************************************************************
// Core LFS functionality
//***********************************************************************

//***********************************************************************
// lio_get_open_file_size - Returns the size of the file if it is currrently open and -1 otherwise
//***********************************************************************

ex_off_t lio_get_open_file_size(lio_config_t *lc, ex_id_t sid_ino, int do_lock)
{
    lio_file_handle_t *fh;
    ex_off_t n = -1;

    //** Get the handle and flag that we need it for a short period
    if (do_lock) { lio_lock(lc); }
    fh = _lio_get_file_handle(lc, sid_ino);
    if (fh == NULL) {   //** Kick out if nothing to do
        if (do_lock) { lio_unlock(lc); }
        return(-1);
    }
    fh->quick_lock++;
    if (do_lock) { lio_unlock(lc); }

    //** Get the size outside the lock
    n = lio_size_fh(fh);

    //** Decr our quick lock
    if (do_lock) { lio_lock(lc); }
    fh->quick_lock--;
    if (do_lock) { lio_unlock(lc); }

    return(n);
}

//***********************************************************************
// lio_store_stat_size - Stores the stat file size info in the struct
//***********************************************************************

void lio_store_stat_size(struct stat *stat, ex_off_t nbytes)
{
    stat->st_size = nbytes;
    stat->st_blocks = nbytes/512;
    if (stat->st_blocks == 0) stat->st_blocks = 1;
}

//***********************************************************************
// lio_update_stat_open_file_size - Updates the stat size fields for open files
//***********************************************************************

void lio_update_stat_open_file_size(lio_config_t *lc, ex_id_t sid_ino, struct stat *stat, int do_lock)
{
    ex_off_t nbytes;

    nbytes = lio_get_open_file_size(lc, sid_ino, do_lock);
    if (nbytes < 0) return;

    lio_store_stat_size(stat, nbytes);
}

//************************************************************************
//  ex_id_compare_fn  - ID comparison function
//************************************************************************

int ex_id_compare_fn(void *arg, tbx_sl_key_t *a, tbx_sl_key_t *b)
{
    ex_id_t *al = (ex_id_t *)a;
    ex_id_t *bl = (ex_id_t *)b;

    if (*al<*bl) {
        return(-1);
    } else if (*al == *bl) {
        return(0);
    }

    return(1);
}

//***********************************************************************
// lio_exists_gop - Returns the filetype of the object or 0 if it
//   doesn't exist
//***********************************************************************

gop_op_generic_t *lio_exists_gop(lio_config_t *lc, lio_creds_t *creds, char *path)
{
    return(os_exists(lc->os, creds, path));
}

//***********************************************************************
// lio_exists - Returns the filetype of the object or 0 if it
//   doesn't exist
//***********************************************************************

int lio_exists(lio_config_t *lc, lio_creds_t *creds, char *path)
{
    gop_op_status_t status;

    status = gop_sync_exec_status(os_exists(lc->os, creds, path));
    return(status.error_code);
}

//***********************************************************************
// lio_realpath_gop - Returns the filetype of the object or 0 if it
//   doesn't exist
//***********************************************************************

gop_op_generic_t *lio_realpath_gop(lio_config_t *lc, lio_creds_t *creds, const char *path, char *realpath)
{
    return(os_realpath(lc->os, creds, path, realpath));
}

//***********************************************************************
// lio_realpath - Returns the filetype of the object or 0 if it
//   doesn't exist
//***********************************************************************

int lio_realpath(lio_config_t *lc, lio_creds_t *creds, const char *path, char *realpath)
{
    gop_op_status_t status;

    status = gop_sync_exec_status(os_realpath(lc->os, creds, path, realpath));
    return((status.op_status == OP_STATE_SUCCESS) ? 0 : -1);
}

//***********************************************************************
// lio_symlink_target - Stores where the symlink points in target, which should be OS_PATH_MAX long.  A relative link
//   is taken from the link's directory.  Nothing else is followed or cleaned up, so it can have . or .. in it.  This is
//   for a broken link, whose realpath is the link itself.  Returns 0 or -1 if it isn't a link or can't be read.
//***********************************************************************

int lio_symlink_target(lio_config_t *lc, lio_creds_t *creds, const char *path, char *target)
{
    char *val, *slash;
    int v_size, err, n;

    val = NULL;
    v_size = -lc->max_attr;
    err = lio_getattr(lc, creds, path, NULL, "os.link", (void **)&val, &v_size);
    if ((err != OP_STATE_SUCCESS) || (val == NULL) || (v_size <= 0)) {
        if (val) tbx_free(val);
        return(-1);
    }

    if (val[0] == '/') {
        snprintf(target, OS_PATH_MAX, "%.*s", v_size, val);
    } else {
        slash = strrchr(path, '/');
        n = (slash) ? (int)(slash - path) : 0;   //** The link's directory without the trailing /
        snprintf(target, OS_PATH_MAX, "%.*s/%.*s", n, path, v_size, val);
    }
    tbx_free(val);
    return(0);
}

//***********************************************************************
// lio_free_mk_mv_rm
//***********************************************************************

void lio_free_mk_mv_rm(void *arg)
{
    lio_mk_mv_rm_t *op = (lio_mk_mv_rm_t *)arg;

    if (op->src_path != NULL) tbx_free(op->src_path);
    if (op->dest_path != NULL) tbx_free(op->dest_path);
    if (op->id != NULL) tbx_free(op->id);
    if (op->ex != NULL) tbx_free(op->ex);
    if (op->rm_inode != NULL) tbx_free(op->rm_inode);
    if (op->want_inode != NULL) tbx_free(op->want_inode);

    tbx_free(op);
}

//***********************************************************************
// lio_update_parent - Updates the parent directories modify timestamp.  If the path goes through a symlink it's the
//   directory that's updated and not the link.
//***********************************************************************

void lio_update_parent(lio_config_t *lc, lio_creds_t *creds, char *id, const char *fname)
{
    char *parent, *file;
    char rpath[OS_PATH_MAX];

    //** Kick out if no fname or we are at the root directory
    if ((fname == NULL) || (fname[0] == '\0') || (fname[1] == '\0')) return;

    //** Get the parent.
    lio_os_path_split(fname, &parent, &file);

    //** Do the update
    if (lio_realpath(lc, creds, parent, rpath) == 0) lio_setattr(lc, creds, rpath, id, "os.timestamp.system.modify_data", NULL, 0);

    if (parent) tbx_free(parent);
    if (file) tbx_free(file);
}

//***********************************************************************
// lio_create_object_fn - Does the actual object creation
//***********************************************************************

gop_op_status_t lio_create_object_fn(void *arg, int id)
{
    lio_mk_mv_rm_t *op = (lio_mk_mv_rm_t *)arg;
    os_fd_t *fd;
    char *dir, *fname;
    lio_exnode_exchange_t *exp;
    lio_exnode_t *ex, *cex;
    ex_id_t ino;
    char inode[64], parent[64];
    char *val[_n_lio_create_keys + op->n_extra];
    char *attrs[_n_lio_create_keys + op->n_extra];
    char **create_keys;
    char *pkeys[] = { "system.exnode", "system.inode", "os.type" };
    char *pval[3];
    gop_op_status_t status, status2;
    int v_size[_n_lio_create_keys + op->n_extra];
    int ll, i, n, ptype;
    int ex_key = 5;

    status = gop_success_status;

    ll = 0;
    val[ex_key] = NULL;
    parent[0] = '\0';  //** Only sent with the inode if it's filled in below.  Otherwise the LServer looks it up

    log_printf(15, "START op->ex=%p !!!!!!!!!\n fname=%s\n",  op->ex, op->src_path);

    //** Sanity check the type is supported
    if (op->type & OS_OBJECT_UNSUPPORTED_FLAG) {
        log_printf(ll, "ERROR: Unsupported object type! ftype=%d fname=%s\n", op->type, op->src_path);
        notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_create_object_fn - Unsupported object type! ftype=%d fname=%s\n", op->type, op->src_path);
        _op_set_status(status, OP_STATE_FAILURE, EPERM);
        goto fail;
    }

    //** And make sure we have a valid type selected
    if ((op->type & (OS_OBJECT_ANYFILE_FLAG|OS_OBJECT_DIR_FLAG)) == 0) {  //** FIFOs and sockets count as files
        log_printf(ll, "ERROR: No object type specified! ftype=%d fname=%s\n", op->type, op->src_path);
        notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_create_object_fn - No object type specified! ftype=%d fname=%s\n", op->type, op->src_path);
        _op_set_status(status, OP_STATE_FAILURE, EPERM);
        goto fail;
    }

    //** Get the parent exnode to dup
    if (op->ex == NULL) {
        lio_os_path_split(op->src_path, &dir, &fname);
        log_printf(15, "dir=%s\n fname=%s\n", dir, fname);
        tbx_free(fname);

        status = gop_sync_exec_status(os_open_object(op->lc->os, op->creds, dir, OS_MODE_READ_IMMEDIATE, op->id, &fd, op->lc->timeout));
        if (status.op_status != OP_STATE_SUCCESS) {
            log_printf(ll, "ERROR: opening parent=%s\n", dir);
            notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_create_object_fn - opening parent=%s error_code=%d\n", dir, status.error_code);
            tbx_free(dir);
            goto fail;
        }

        //** Also get the parent inode so we don't have to fetch it separately for the create
        for (i=0; i<3; i++) {
            pval[i] = NULL;
            v_size[i] = -op->lc->max_attr;
        }
        status = gop_sync_exec_status(os_get_multiple_attrs(op->lc->os, op->creds, fd, pkeys, (void **)pval, v_size, 3));
        if (status.op_status != OP_STATE_SUCCESS) {
            log_printf(ll, "ERROR: getting parent exnode parent=%s\n", dir);
            notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_create_object_fn  - getting parent exnode parent=%s error_code=%d\n", dir, status.error_code);
        }
        val[ex_key] = pval[0];

        //** A symlink to the parent has its own inode, which isn't the parent's, so then the LServer looks it up
        ptype = OS_OBJECT_SYMLINK_FLAG;
        if (pval[2]) sscanf(pval[2], "%d", &ptype);
        if ((pval[1]) && ((ptype & OS_OBJECT_SYMLINK_FLAG) == 0)) snprintf(parent, sizeof(parent), "%s", pval[1]);
        if (pval[1]) tbx_free(pval[1]);
        if (pval[2]) tbx_free(pval[2]);

        //** Close the parent
        status2 = gop_sync_exec_status(os_close_object(op->lc->os, fd));
        if (status2.op_status != OP_STATE_SUCCESS) {
            log_printf(ll, "ERROR: closing parent fname=%s\n", dir);
            notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_create_object_fn - closing parent fname=%s error_code=%d\n", dir, status2.error_code);
        }

        tbx_free(dir);

        //** See if we need to kick out
        if (status.op_status != OP_STATE_SUCCESS) {
            goto fail;
        } else if (status2.op_status != OP_STATE_SUCCESS) {
            status = status2;   //** Return our error code
            goto fail;
        }
    } else {
        val[ex_key] = tbx_stk_strdup(op->ex);  //** A copy since it's freed below, or taken over by the exnode parse.  The op frees op->ex
    }

    if (val[ex_key] == NULL) { //** Oops no valid exnode!
        log_printf(0, "ERROR: No valid exnode could be located.  fname=%s\n", op->src_path);
        notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_create_object_fn - No valid exnode could be located.  fname=%s\n", op->src_path);
        _op_set_status(status, OP_STATE_FAILURE, EBADE);
        goto fail;
    }

    //** For a directory we can just copy the exnode.  For a file we have to
    //** Clone it to get unique IDs
    if ((op->type & OS_OBJECT_DIR_FLAG) == 0) {
        //** If this has a caching segment we need to disable it from being added
        //** to the global cache table cause there could be multiple copies of the
        //** same segment being serialized/deserialized.

        //** Deserialize it
        exp = lio_exnode_exchange_text_parse(val[ex_key]);
        ex = lio_exnode_create();
        if (lio_exnode_deserialize(ex, exp, op->lc->ess_nocache) != 0) {
            log_printf(ll, "ERROR: parsing parent exnode src_path=%s\n", op->src_path);
            notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_create_object_fn - parsing parent exnode src_path=%s\n", op->src_path);
            _op_set_status(status, OP_STATE_FAILURE, EBADE);
            if (exp) val[ex_key] = NULL;  //** It's freed with the exchange.  If it didn't parse we still have it
            lio_exnode_exchange_destroy(exp);
            lio_exnode_destroy(ex);
            goto fail;
        }

        //** Execute the clone operation
        status = gop_sync_exec_status(lio_exnode_clone_gop(op->lc->tpc_unlimited, ex, op->lc->da, &cex, NULL, CLONE_STRUCTURE, op->lc->timeout));
        if (status.op_status != OP_STATE_SUCCESS) {
            log_printf(ll, "ERROR: cloning parent src_path=%s\n", op->src_path);
            notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_create_object_fn - cloning parent src_path=%s\n", op->src_path);
            if (status.error_code == 0) status.error_code = EFAULT;
            val[ex_key] = NULL;
            lio_exnode_exchange_destroy(exp);
            lio_exnode_destroy(ex);
            lio_exnode_destroy(cex);
            goto fail;
        }

        //** Serialize it for storage
        exnode_exchange_free(exp);
        lio_exnode_serialize(cex, exp);
        val[ex_key] = exp->text.text;
        exp->text.text = NULL;
        lio_exnode_exchange_destroy(exp);
        lio_exnode_destroy(ex);
        lio_exnode_destroy(cex);
    }


    //** Now add the required attributes
    val[0] = an_cred_get_id(op->creds, &v_size[0]);
    if (op->id) {
        val[1] = op->id;
        v_size[1] = strlen(op->id);
    } else {
        val[1] = op->lc->host_id;
        v_size[1] = op->lc->host_id_len;
    }
    val[2] = val[1];
    v_size[2] = v_size[1];
    val[3] = val[1];
    v_size[3] = v_size[1];
    ino = 0;
    generate_ex_id(&ino);
    if ((op->lc->tracks_inodes) && (parent[0] != '\0')) {
        snprintf(inode, sizeof(inode), XIDT " %s", ino, parent);
    } else {
        snprintf(inode, sizeof(inode), XIDT, ino);
    }
    if (op->inode) *op->inode = ino;
    val[4] = inode;
    v_size[4] = strlen(inode);
    v_size[ex_key] = strlen(val[ex_key]);
    val[6] = "0";
    v_size[6] = 1;

    log_printf(15, "NEW ino=%s exnode=%s\n", val[4], val[ex_key]);
    tbx_log_flush();

    //** Make the object with attrs
    n = (op->type & OS_OBJECT_DIR_FLAG) ? _n_lio_dir_keys : _n_lio_file_keys;  //** FIFOs and sockets get the file keys, incl system.exnode.size
    create_keys = _lio_create_keys;
    if (op->n_extra) {
        create_keys = attrs;
        for (i=0; i<n; i++) {
            attrs[i] = _lio_create_keys[i];
        }
        for (i=0; i<op->n_extra; i++) {
            attrs[i + n] = (char *)op->attr_extra[i];
            val[i+n] = (char *)op->val_extra[i];
            v_size[i+n] = op->v_size_extra[i];
        }
        n = n + op->n_extra;
    }

    status = gop_sync_exec_status(os_create_object_with_attrs(op->lc->os, op->creds, op->src_path, op->type, op->id, create_keys, (void **)val, v_size, n));
    if (status.op_status != OP_STATE_SUCCESS) {
        log_printf(ll, "ERROR: creating object fname=%s errno=%d\n", op->src_path, status.error_code);
        notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_create_object_fn - creating object fname=%s errno=%d\n", op->src_path, status.error_code);
    } else if (op->lc->update_parent) {
        lio_update_parent(op->lc, op->creds, op->id, op->src_path);
    }

fail:
    notify_printf(op->lc->notify, 1, op->creds, "LIO_CREATE_OBJECT_FN: fname=%s ftype=%d  status=%d error_code=%d\n", op->src_path, op->type, status.op_status, status.error_code);

    if (val[ex_key] != NULL) tbx_free(val[ex_key]);

    return(status);
}

//*************************************************************************
//  lio_create_inode_gop - Generate a create object task and also returns the inode number
//*************************************************************************

gop_op_generic_t *lio_create_inode_gop(lio_config_t *lc, lio_creds_t *creds, char *path, int type, char *ex, char *id, ex_id_t *inode, const char **attr_extra, const char **val_extra, int *v_size_extra, int n_extra)
{
    lio_mk_mv_rm_t *op;

    tbx_type_malloc_clear(op, lio_mk_mv_rm_t, 1);

    op->lc = lc;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(path);
    op->type = type;
    op->inode = inode;
    op->id = (id != NULL) ? tbx_stk_strdup(id) : NULL;
    op->ex = (ex != NULL) ? tbx_stk_strdup(ex) : NULL;
    op->attr_extra = attr_extra;
    op->val_extra = val_extra;
    op->v_size_extra = v_size_extra;
    op->n_extra = n_extra;
    return(gop_tp_op_new(lc->tpc_unlimited, NULL, lio_create_object_fn, (void *)op, lio_free_mk_mv_rm, 1));
}

//*************************************************************************
//  lio_create_gop - Generate a create object task
//*************************************************************************

gop_op_generic_t *lio_create_gop(lio_config_t *lc, lio_creds_t *creds, char *path, int type, char *ex, char *id, const char **attr_extra, const char **val_extra, int *v_size_extra, int n_extra)
{
    lio_mk_mv_rm_t *op;

    tbx_type_malloc_clear(op, lio_mk_mv_rm_t, 1);

    op->lc = lc;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(path);
    op->type = type;
    op->id = (id != NULL) ? tbx_stk_strdup(id) : NULL;
    op->ex = (ex != NULL) ? tbx_stk_strdup(ex) : NULL;
    op->attr_extra = attr_extra;
    op->val_extra = val_extra;
    op->v_size_extra = v_size_extra;
    op->n_extra = n_extra;
    return(gop_tp_op_new(lc->tpc_unlimited, NULL, lio_create_object_fn, (void *)op, lio_free_mk_mv_rm, 1));
}


//***********************************************************************
// lio_mkpath_fn - Does the actual path creation
//***********************************************************************

gop_op_status_t lio_mkpath_fn(void *arg, int id)
{
    lio_mk_mv_rm_t *op = (lio_mk_mv_rm_t *)arg;
    gop_op_status_t status;
    char fullpath[OS_PATH_MAX];
    char *curr, *next;
    int exists, ftype;

    //** See if we get lucky and all the intervening directories already exist
    status = gop_sync_exec_status(lio_create_gop(op->lc, op->creds, op->src_path, op->type, op->ex, op->id, op->attr_extra, op->val_extra, op->v_size_extra, op->n_extra));
    if (status.op_status == OP_STATE_SUCCESS) return(status);  //** Got lucky so kick out

    //** Ok we have to normalize the path and recurse down making the intermediate directories.  This also
    //** drops a trailing '/' so it isn't taken as another level
    if (tbx_normalize_path(op->src_path, fullpath) == NULL) {
        notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_mkpath_fn - tbx_normalize_path error! path=%s\n", op->src_path);
        status = gop_failure_status;
        goto finished;
    }

    //** Cycle through the intermediate directories making the ones that are missing
    curr = fullpath;
    exists = 1;
    while ((next = index(curr + 1, '/')) != NULL) {
        next[0] = '\0';  //** NULL terminate the string
        if (exists) {  //** See if the current part exists.  Once one is missing the ones below it are too
            ftype = lio_exists(op->lc, op->creds, fullpath);
            if (ftype < 0) {
                notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_mkpath_fn - src_path=%s can't tell if partial path=%s exists\n", op->src_path, fullpath);
                status = gop_failure_status;
                goto finished;
            }
            exists = (ftype > 0);
        }

        if (!exists) {
            status = gop_sync_exec_status(lio_create_gop(op->lc, op->creds, fullpath, OS_OBJECT_DIR_FLAG, op->ex, op->id, NULL, NULL, NULL, 0));  //** The extra attributes are for the object
            if ((status.op_status != OP_STATE_SUCCESS) && ((lio_exists(op->lc, op->creds, fullpath) & OS_OBJECT_DIR_FLAG) == 0)) {  //** Someone else may have just made it
                log_printf(1, "ERROR: src_path=%s failed creating partial path=%s\n", op->src_path, fullpath);
                notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_mkpath_fn - src_path=%s failed creating partial path=%s\n", op->src_path, fullpath);
                goto finished;
            }
        }
        next[0] = '/';  //** Put back the '/'
        curr = next;
    }

    //** And finally the object itself, with the type asked for
    status = gop_sync_exec_status(lio_create_gop(op->lc, op->creds, fullpath, op->type, op->ex, op->id, op->attr_extra, op->val_extra, op->v_size_extra, op->n_extra));

finished:
    return(status);
}

//*************************************************************************
//  lio_mkpath_gop - Generate a make path task.
//*************************************************************************

gop_op_generic_t *lio_mkpath_gop(lio_config_t *lc, lio_creds_t *creds, char *path, int type, char *ex, char *id, const char **attr_extra, const char **val_extra, int *v_size_extra, int n_extra)
{
    lio_mk_mv_rm_t *op;

    tbx_type_malloc_clear(op, lio_mk_mv_rm_t, 1);

    op->lc = lc;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(path);
    op->type = type;
    op->id = (id != NULL) ? tbx_stk_strdup(id) : NULL;
    op->ex = (ex != NULL) ? tbx_stk_strdup(ex) : NULL;
    op->attr_extra = attr_extra;
    op->val_extra = val_extra;
    op->v_size_extra = v_size_extra;
    op->n_extra = n_extra;
    return(gop_tp_op_new(lc->tpc_unlimited, NULL, lio_mkpath_fn, (void *)op, lio_free_mk_mv_rm, 1));
}

//***********************************************************************
// _remove_fetch - Gets what's needed to remove an object, all at once so it's for the same object, and stores it
//    in op.  links is how many names it has.  Returns 0 on success.  Otherwise op isn't changed.
//***********************************************************************

static int _remove_fetch(lio_mk_mv_rm_t *op, int *links)
{
    char *keys[] = { "os.link_count", "system.exnode", "system.inode", "os.type" };
    char *val[4];
    int vs[4], i, err, type;

    for (i=0; i<4; i++) {
        val[i] = NULL;
        vs[i] = -op->lc->max_attr;
    }

    err = lio_get_multiple_attrs(op->lc, op->creds, op->src_path, op->id, keys, (void **)val, vs, 4, 1);
    type = op->type;
    if (val[3]) sscanf(val[3], "%d", &type);
    if ((err != OP_STATE_SUCCESS) || ((val[0] == NULL) && (type & OS_OBJECT_HARDLINK_FLAG))) {
        for (i=0; i<4; i++) if (val[i]) tbx_free(val[i]);
        return(1);
    }

    op->type = type;
    *links = 1;
    if (val[0]) sscanf(val[0], "%d", links);

    if (op->ex) tbx_free(op->ex);
    op->ex = val[1];
    if (op->rm_inode) tbx_free(op->rm_inode);
    op->rm_inode = val[2];
    if (val[0]) tbx_free(val[0]);
    if (val[3]) tbx_free(val[3]);

    return(0);
}

//***********************************************************************
// _same_inode - Returns 1 if they're the same inode, or both are missing, and 0 otherwise
//***********************************************************************

static int _same_inode(char *a, char *b)
{
    ex_id_t ia = 0, ib = 0;

    if (a) sscanf(a, XIDT, &ia);
    if (b) sscanf(b, XIDT, &ib);
    return(ia == ib);
}

//***********************************************************************
// _remove_why - Returns the status for a remove that can't get what it needs for the object.  An open says why it fails,
//    like ENOENT if it's missing, which the other calls don't.  If it works, or can't tell, the error code is 0.
//***********************************************************************

static gop_op_status_t _remove_why(lio_mk_mv_rm_t *op)
{
    gop_op_status_t status;
    os_fd_t *fd = NULL;

    status = gop_sync_exec_status(os_open_object(op->lc->os, op->creds, op->src_path, OS_MODE_READ_IMMEDIATE, op->id, &fd, op->lc->timeout));
    if (status.op_status != OP_STATE_SUCCESS) return(status);

    gop_sync_exec(os_close_object(op->lc->os, fd));
    return(gop_failure_status);
}

//***********************************************************************
// _remove_object - Makes a single attempt at removing the object.  See lio_remove_object_fn()
//***********************************************************************

static gop_op_status_t _remove_object(lio_mk_mv_rm_t *op)
{
    char sfname[OS_PATH_MAX];
    lio_exnode_exchange_t *exp;
    lio_exnode_t *ex;
    int err, ex_remove, has_data, counts_names, hardlink, links, hlocked;
    gop_op_status_t status = gop_success_status;
    gop_op_status_t rm_status;

    //** If no object type need to retrieve it.  If we can't then kick out because there's no way to tell if
    //** it's a link and someone else is still using the data.
    if (op->type == 0) {
        status = gop_sync_exec_status(lio_exists_gop(op->lc, op->creds, op->src_path));
        if (status.op_status != OP_STATE_SUCCESS) {
            log_printf(1, "ERROR: Unable to get the object type! fname=%s\n", op->src_path);
            notify_printf(op->lc->notify, 1, op->creds, "ERROR: Unable to get the object type for removal! fname=%s\n", op->src_path);
            return(_remove_why(op));
        }
        op->type = status.error_code;
        status = gop_success_status;
    }

    //** Links and directories don't have any data to remove.  This has to be checked before the hard link because
    //** a symlink to a hard linked file has both flags set, but the exnode is the file's and the link count isn't.
    has_data = ((op->type & (OS_OBJECT_SYMLINK_FLAG|OS_OBJECT_DIR_FLAG)) == 0);
    hardlink = ((has_data) && (op->type & OS_OBJECT_HARDLINK_FLAG));
    counts_names = tbx_atomic_get(op->lc->remove_counts_names);
    links = 1;
    hlocked = 0;

    //** If the LServer doesn't tell us, removing 2 names of the same file at once could have neither see it's the last
    //** one, orphaning the data.  So from getting the link count until the name is gone only one is done at a time
    if ((hardlink) && (!counts_names)) {
        apr_thread_mutex_lock(op->lc->hardlink_remove_lock);
        hlocked = 1;
    }

    //** Get the exnode, and the inode that goes with it, unless we were given both
    if ((op->only_same) || (op->rm_inode == NULL) || (hlocked) || ((has_data) && (op->ex == NULL))) {
        err = _remove_fetch(op, &links);
        if ((err != 0) && ((has_data) || (op->only_same))) {
            //** If we can't tell what data it has then removing the entry would orphan it.  An object without an
            //** exnode isn't an error.
            log_printf(1, "ERROR: Unable to get the exnode! fname=%s\n", op->src_path);
            notify_printf(op->lc->notify, 1, op->creds, "ERROR: Unable to get the exnode so not removing the object! fname=%s\n", op->src_path);
            if (hlocked) apr_thread_mutex_unlock(op->lc->hardlink_remove_lock);
            return(_remove_why(op));
        }
        has_data = ((op->type & (OS_OBJECT_SYMLINK_FLAG|OS_OBJECT_DIR_FLAG)) == 0);  //** A link has its target's exnode

        if ((op->only_same) && (!_same_inode(op->want_inode, op->rm_inode))) {
            log_printf(1, "A different object has the name now so not removing it. fname=%s\n", op->src_path);
            notify_printf(op->lc->notify, 1, op->creds, "ERROR: A different object has the name now so not removing it! fname=%s\n", op->src_path);
            if (hlocked) apr_thread_mutex_unlock(op->lc->hardlink_remove_lock);
            _op_set_status(status, OP_STATE_FAILURE, ESTALE);
            return(status);
        }
    }
    ex_remove = ((has_data) && (links <= 1));

    //** Remove the OS entry first.  This way if it fails we'll just kick out and the data is still good.
    //** With the inode it fails if the name is a different object now, like a file we don't have the exnode for.
    if (op->rm_inode) {
        rm_status = gop_sync_exec_status(os_remove_object_inode(op->lc->os, op->creds, op->src_path, op->rm_inode));
    } else {
        rm_status = gop_sync_exec_status(os_remove_object(op->lc->os, op->creds, op->src_path));
    }
    if (hlocked) apr_thread_mutex_unlock(op->lc->hardlink_remove_lock);
    if (rm_status.op_status != OP_STATE_SUCCESS) {
        log_printf(0, "ERROR: removing file: %s err=%d error_code=%d\n", op->src_path, rm_status.op_status, rm_status.error_code);
        notify_printf(op->lc->notify, 1, op->creds, "ERROR: removing file: %s err=%d error_code=%d\n", op->src_path, rm_status.op_status, rm_status.error_code);
        _op_set_status(status, OP_STATE_FAILURE, rm_status.error_code);
        return(status);
    }

    //** See if that was the last name
    if (rm_status.error_code != 0) {
        if (!counts_names) tbx_atomic_set(op->lc->remove_counts_names, 1);
        ex_remove = ((has_data) && (rm_status.error_code == 1));
    }

    //** Now remove a special file's local entry, if it exists
    if ((ex_remove) && (op->rm_inode) && (op->type & (OS_OBJECT_FIFO_FLAG|OS_OBJECT_SOCKET_FLAG))) {
        snprintf(sfname, OS_PATH_MAX, "%s%s", op->lc->special_file_prefix, op->rm_inode);
        remove(sfname);
    }

    //** Load the exnode and remove it if needed.
    //** Only done for normal files.  No links or dirs
    //** We also ignore any errors since nothing can be done becasue the OS entry is gone.
    if ((ex_remove) && (op->ex != NULL)) {
        //** Deserialize it
        exp = lio_exnode_exchange_text_parse(op->ex);
        ex = lio_exnode_create();
        if (lio_exnode_deserialize(ex, exp, op->lc->ess) != 0) {
            log_printf(15, "ERROR: Failed deserializing the exnode for for removal! object fname=%s\n", op->src_path);
            notify_printf(op->lc->notify, 1, op->creds, "ERROR: Failed deserializing the exnode for for removal! object fname=%s\n", op->src_path);
        } else {  //** Execute the remove operation since we have a good exnode
            err = gop_sync_exec(exnode_remove_gop(op->lc->tpc_unlimited, ex, op->lc->da, op->lc->timeout));
            if (err != OP_STATE_SUCCESS) {
                log_printf(15, "ERROR: removing data for object fname=%s\n", op->src_path);
                notify_printf(op->lc->notify, 1, op->creds, "SOFT_ERROR: removing data for object fname=%s. Probably a down RID/depot\n", op->src_path);
            }
        }

        //** Clean up
        if (exp) exp->text.text = NULL;  //** It's op->ex which is freed with the op
        lio_exnode_exchange_destroy(exp);
        lio_exnode_destroy(ex);
    }

    if (op->lc->update_parent)  lio_update_parent(op->lc, op->creds, op->id, op->src_path);

    notify_printf(op->lc->notify, 1, op->creds, "LIO_REMOVE_OBJECT_FN: fname=%s ftype=%d status=%d error_code=%d\n", op->src_path, op->type, status.op_status, status.error_code);

    return(status);
}

//***********************************************************************
// lio_remove_object_fn - Removes an object.  The data is only removed along with the last name.  The LServer's remove
//    reports how many names there were, since another can be added or removed right up to then.  It also checks that
//    the name is still the file we have the exnode for.  If it isn't we start over with what's there now.
//    An older LServer does neither, so it's decided from what's fetched before the remove.
//    With only_same set a different object is left alone instead and it fails with ESTALE.
//    If it fails the error code is the errno, or 0 if it isn't known.  An older LServer doesn't give one.
//***********************************************************************

gop_op_status_t lio_remove_object_fn(void *arg, int id)
{
    lio_mk_mv_rm_t *op = (lio_mk_mv_rm_t *)arg;
    gop_op_status_t status;
    int i;

    COS_DEBUG_NOTIFY("LIO_REMOVE_OBJECT_FN: fname=%s ftype=%d START\n", op->src_path, op->type);

    if (lio_os_removable_name(op->src_path) == 0) {  //** An older LServer ruins the directory if it's asked to
        notify_printf(op->lc->notify, 1, op->creds, "ERROR: Not a name that can be removed! fname=%s\n", op->src_path);
        _op_set_status(status, OP_STATE_FAILURE, EINVAL);
        return(status);
    }

    for (i=0; i<REMOVE_MAX_TRIES; i++) {
        status = _remove_object(op);
        if ((status.op_status == OP_STATE_SUCCESS) || (status.error_code != ESTALE) || (op->only_same)) break;

        if (op->ex) { tbx_free(op->ex); op->ex = NULL; }
        if (op->rm_inode) { tbx_free(op->rm_inode); op->rm_inode = NULL; }
        op->type = 0;
    }

    return(status);
}

//*************************************************************************
// _remove_gop - Makes a remove operation, which frees ex and inode.  They have to be for the same file
//*************************************************************************

static gop_op_generic_t *_remove_gop(lio_config_t *lc, lio_creds_t *creds, char *path, char *ex, char *inode, int ftype)
{
    lio_mk_mv_rm_t *op;

    tbx_type_malloc_clear(op, lio_mk_mv_rm_t, 1);

    op->lc = lc;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(path);
    op->ex = ex;
    op->rm_inode = inode;
    op->type = ftype;
    return(gop_tp_op_new(lc->tpc_unlimited, NULL, lio_remove_object_fn, (void *)op, lio_free_mk_mv_rm, 1));
}

//*************************************************************************
// lio_remove_gop - Removes an object.  The exnode, if given, is freed.  It isn't used since there's no telling if the
//    name is still the file it's from.
//*************************************************************************

gop_op_generic_t *lio_remove_gop(lio_config_t *lc, lio_creds_t *creds, char *path, char *ex_optional, int ftype_optional)
{
    return(_remove_gop(lc, creds, path, ex_optional, NULL, ftype_optional));
}

//***********************************************************************
// lio_remove_regex_object - Removes objects using regex's
//***********************************************************************

gop_op_status_t lio_remove_regex_object_fn(void *arg, int id)
{
    lio_remove_regex_t *op = (lio_remove_regex_t *)arg;
    os_object_iter_t *it;
    gop_opque_t *q;
    gop_op_generic_t *gop;
    int n, nfailed, atype, prefix_len, i, ftype;
    char *fname;
    char *key[] = { "system.exnode", "system.inode", "os.type" };
    char *val[3];
    int v_size[3];
    gop_op_status_t status2;
    gop_op_status_t status = gop_success_status;

    for (i=0; i<3; i++) {
        val[i] = NULL;
        v_size[i] = -op->lc->max_attr;
    }
    it = os_create_object_iter_alist(op->lc->os, op->creds, op->rpath, op->robj, op->obj_types, op->recurse_depth, key, (void **)val, v_size, 3);
    if (it == NULL) {
        log_printf(0, "ERROR: Failed with object_iter creation\n");
        notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_remove_regex_object_fn - Failed with object_iter creation\n");
        return(gop_failure_status);
    }

    //** Cycle through removing the objects
    q = gop_opque_new();
    n = 0;
    nfailed = 0;
    while ((atype = os_next_object(op->lc->os, it, &fname, &prefix_len)) > 0) {

        //** If it's a directory so we need to flush all existing rm's first
        //** Otherwire the rmdir will see pending files
        if ((atype & OS_OBJECT_DIR_FLAG) > 0) {
            opque_waitall(q);
        }

        //** The type the attributes go with.  It could be a different object than the listing first saw
        ftype = atype;
        if (val[2]) {
            sscanf(val[2], "%d", &ftype);
            tbx_free(val[2]);
        }

        gop = _remove_gop(op->lc, op->creds, fname, val[0], val[1], ftype);
        val[0] = val[1] = val[2] = NULL;  //** The exnode and inode are freed with the op
        tbx_free(fname);
        gop_opque_add(q, gop);

        if (gop_opque_tasks_left(q) > op->np) {
            gop = opque_waitany(q);
            status2 = gop_get_status(gop);
            if (status2.op_status != OP_STATE_SUCCESS) {
                log_printf(1, "ERROR: Failed with gid=%d\n", gop_id(gop));
                notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_remove_regex_fn - Failed with gid=%d\n", gop_id(gop));
            }
            gop_free(gop, OP_DESTROY);
        }

        n++;
    }

    os_destroy_object_iter(op->lc->os, it);

    opque_waitall(q);
    nfailed = gop_opque_tasks_failed(q);  //** Counts every failed remove, including the ones collected above
    gop_opque_free(q, OP_DESTROY);

    if (atype < 0) {  //** The listing failed so we didn't get to everything
        log_printf(0, "ERROR: Failed getting the next object! atype=%d\n", atype);
        notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_remove_regex_object_fn - Failed getting the next object! atype=%d\n", atype);
        nfailed++;
    }

    status.op_status = (nfailed > 0) ? OP_STATE_FAILURE : OP_STATE_SUCCESS;
    status.error_code = n;
    return(status);
}

//*************************************************************************
// lio_remove_regex_gop
//*************************************************************************

gop_op_generic_t *lio_remove_regex_gop(lio_config_t *lc, lio_creds_t *creds, lio_os_regex_table_t *rpath, lio_os_regex_table_t *object_regex, int obj_types, int recurse_depth, int np)
{
    lio_remove_regex_t *op;

    tbx_type_malloc_clear(op, lio_remove_regex_t, 1);

    op->lc = lc;
    op->creds = creds;
    op->rpath = rpath;
    op->robj = object_regex;
    op->obj_types = obj_types;
    op->recurse_depth = recurse_depth;
    op->np = np;

    return(gop_tp_op_new(lc->tpc_unlimited, NULL, lio_remove_regex_object_fn, (void *)op, tbx_free, 1));
}

//*************************************************************************
// lio_regex_object_set_multiple_attrs_gop - Sets multiple object attributes
//*************************************************************************

gop_op_generic_t *lio_regex_object_set_multiple_attrs_gop(lio_config_t *lc, lio_creds_t *creds, char *id, lio_os_regex_table_t *path, lio_os_regex_table_t *object_regex, int object_types, int recurse_depth, char **key, void **val, int *v_size, int n)
{
    return(os_regex_object_set_multiple_attrs(lc->os, creds, id, path, object_regex, object_types, recurse_depth, key, val, v_size, n));
}

//*************************************************************************
//  lio_dir_empty - Returns 0 if the directory is empty and a non-0 otherwise
//*************************************************************************

int lio_dir_empty(lio_config_t *lc, lio_creds_t *creds, char *path)
{
    lio_os_regex_table_t *rp;
    os_object_iter_t *it;
    char *p2, *epath;
    int err, prefix_len, n;
    char *fname;

    //** The path's a name and not a glob so escape it.  Only the wildcard we add is one, no matter what path_is_literal is
    epath = tbx_stk_escape_text("\\[].*?", '\\', path);
    n = strlen(epath);
    tbx_type_malloc(p2, char, n+3);
    snprintf(p2, n+3, "%s/*", epath);
    tbx_free(epath);
    rp = lio_os_path_glob2regex_full(p2, 0);

    it = lio_create_object_iter(lc, creds, rp, NULL, OS_OBJECT_ANY_FLAG, NULL, 0, NULL, 0);
    if (it == NULL) {
        log_printf(0, "ERROR: Failed with object_iter creation\n");
        err = -1;
        goto fail;
    }

    fname = NULL;
    err = lio_next_object(lc, it, &fname, &prefix_len);
    if ((err > 0) && (fname)) tbx_free(fname);  //** Only a found object has a name.  An error may not set it.
    lio_destroy_object_iter(lc, it);

fail:
    lio_os_regex_table_destroy(rp);  //** The iterator doesn't take it
    tbx_free(p2);

    log_printf(5, "err=%d\n", err);
    return(err);
}

//*************************************************************************
// _move_remove_replaced - Removes the object that was at the move's destination, and its data.  It's
//     at stash now.  The rename already worked so a failure is just reported.
//*************************************************************************

static void _move_remove_replaced(lio_mk_mv_rm_t *op, char *stash, int id)
{
    lio_mk_mv_rm_t rm = *op;
    gop_op_status_t status;

    rm.src_path = stash;
    rm.ex = NULL;
    rm.rm_inode = NULL;
    rm.type = 0;
    status = lio_remove_object_fn(&rm, id);
    if (rm.ex != NULL) tbx_free(rm.ex);  //** The remove may have fetched these
    if (rm.rm_inode != NULL) tbx_free(rm.rm_inode);

    if (status.op_status != OP_STATE_SUCCESS) {
        log_printf(0, "ERROR: Failed to remove the replaced object! dtmp=%s dest_path=%s\n", stash, op->dest_path);
        notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_move_object_fn - Failed to remove the replaced object! dtmp=%s dest_path=%s\n", stash, op->dest_path);
    }
}

//*************************************************************************
// _strip_slashes - Removes any trailing slashes, but not the root's.  Returns 1 if there were some.
//*************************************************************************

static int _strip_slashes(char *path)
{
    int n = strlen(path);
    int had = 0;

    while ((n > 1) && (path[n-1] == '/')) {
        n--;
        path[n] = '\0';
        had = 1;
    }

    return(had);
}

//*************************************************************************
// _move_same_name - Returns 1 if both paths are the same name, maybe through a symlinked directory, 0 if not,
//    and -1 if we can't tell
//*************************************************************************

static int _move_same_name(lio_mk_mv_rm_t *op)
{
    char *sdir, *sfile, *ddir, *dfile;
    char srp[OS_PATH_MAX], drp[OS_PATH_MAX];
    int same;

    if (strcmp(op->src_path, op->dest_path) == 0) return(1);

    lio_os_path_split(op->src_path, &sdir, &sfile);
    lio_os_path_split(op->dest_path, &ddir, &dfile);

    same = 0;
    if (strcmp(sfile, dfile) == 0) {
        if (strcmp(sdir, ddir) == 0) {
            same = 1;
        } else if ((lio_realpath(op->lc, op->creds, sdir, srp) != 0) || (lio_realpath(op->lc, op->creds, ddir, drp) != 0)) {
            same = -1;
        } else {
            same = (strcmp(srp, drp) == 0);
        }
    }

    tbx_free(sdir); tbx_free(sfile);
    tbx_free(ddir); tbx_free(dfile);
    return(same);
}

//*************************************************************************
// lio_move_object_fn - Renames an object.  Does the actual move operation.  Like rename(), a name that ends in a slash
//     has to be a directory, and moving something onto itself does nothing.  Something can show up at the destination
//     after we've looked, so the LServer always gets a name to keep it at and tells us if there's anything to remove.
//*************************************************************************

gop_op_status_t lio_move_object_fn(void *arg, int id)
{
    lio_mk_mv_rm_t *op = (lio_mk_mv_rm_t *)arg;
    char *base, *dtmp;
    gop_op_status_t status, s2;
    int stype, dtype, sdir, ddir, sslash, dslash, n, nkeep, stashed;
    unsigned int ui;

    COS_DEBUG_NOTIFY("LIO_MOVE_OBJECT_FN: src=%s dest=%s START\n", op->src_path, op->dest_path);

    sslash = _strip_slashes(op->src_path);
    dslash = _strip_slashes(op->dest_path);

    stype = lio_exists(op->lc, op->creds, op->src_path);

    //** Check if the dest exists. If it does we need to move it out of the
    //** way for inode and data removal later
    dtype = lio_exists(op->lc, op->creds, op->dest_path);

    log_printf(15, "src=%s dest=%s stype=%d dtype=%d\n", op->src_path, op->dest_path, stype, dtype);

    //** A symlink to a directory also has the directory flag set but we're moving the symlink and not the directory
    sdir = ((stype & OS_OBJECT_DIR_FLAG) && ((stype & OS_OBJECT_SYMLINK_FLAG) == 0));
    ddir = ((dtype & OS_OBJECT_DIR_FLAG) && ((dtype & OS_OBJECT_SYMLINK_FLAG) == 0));
    if ((stype != 0) && (((sslash || dslash) && (!sdir)) || (dslash && (dtype != 0) && (!ddir)))) {
        status.op_status = OP_STATE_FAILURE; status.error_code = ENOTDIR;
        return(status);
    }

    //** What's at the destination gets removed so make sure it isn't what we're moving
    if ((stype != 0) && (dtype != 0)) {
        n = _move_same_name(op);
        if (n == 1) return(gop_success_status);
        if (n == -1) {
            log_printf(1, "ERROR: Unable to tell if they're the same object! src=%s dest=%s\n", op->src_path, op->dest_path);
            notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_move_object_fn - Unable to tell if they're the same object! src=%s dest=%s\n", op->src_path, op->dest_path);
            status.op_status = OP_STATE_FAILURE; status.error_code = EIO;
            return(status);
        }
    }

    stashed = 0;
    //** Make the name to keep what's in the dest at until we can remove it's data
    //** It's in the same directory.  A long name is cut short so what we add still fits.
    n = strlen(op->dest_path);
    base = strrchr(op->dest_path, '/');
    base = (base) ? base + 1 : op->dest_path;
    nkeep = strlen(base);
    if (nkeep > MOVE_STASH_NAME_MAX) nkeep = MOVE_STASH_NAME_MAX;
    nkeep += base - op->dest_path;
    tbx_type_malloc(dtmp, char, n + 100);
    tbx_random_get_bytes(&ui, sizeof(ui));  //** Make the random name
    snprintf(dtmp, n+100, "%.*s.mv-%u", nkeep, op->dest_path, ui);

    if (dtype != 0) {  //** The destination exists to lets make sure its compatible with a move
        if (ddir) { //** It's a directory
            if (!sdir) {  //** Source is a file so mv will fail
               status.op_status = OP_STATE_FAILURE; status.error_code = (stype == 0) ? ENOENT : EISDIR;
               tbx_free(dtmp);
               return(status);
            } else { // ** Make sure the dest directory is empty
                if (lio_dir_empty(op->lc, op->creds, op->dest_path) != 0) {
                   status.op_status = OP_STATE_FAILURE; status.error_code = ENOTEMPTY;
                   tbx_free(dtmp);
                   return(status);
                }
            }
        } else if (sdir) {  //** Can't replace a file or symlink with a directory
            status.op_status = OP_STATE_FAILURE; status.error_code = ENOTDIR;
            tbx_free(dtmp);
            return(status);
        }

        //** If the OS can do it then the source replaces the dest in one step so the dest name never goes missing
        if (op->lc->os->replace_object) {
            //** EOPNOTSUPP means nothing was done so we can fall back to moves below.  Any other failure, like a
            //** timeout, might still happen on the server, so moving things around now could undo it halfway.
            status = gop_sync_exec_status(os_replace_object(op->lc->os, op->creds, op->src_path, op->dest_path, dtmp));
            notify_printf(op->lc->notify, 1, op->creds, "LIO_MOVE_OBJECT_FN: replace -- old=%s new=%s stash=%s status=%d error_code=%d\n", op->src_path, op->dest_path, dtmp, status.op_status, status.error_code);
            if ((status.op_status != OP_STATE_FAILURE) || (status.error_code != EOPNOTSUPP)) {
                if (status.op_status == OP_STATE_SUCCESS) {
                    if (op->lc->update_parent) {
                        lio_update_parent(op->lc, op->creds, op->id, op->src_path);
                        lio_update_parent(op->lc, op->creds, op->id, op->dest_path);
                    }
                    if (status.error_code == 1) {  //** Remove what was replaced along with it's data
                        _move_remove_replaced(op, dtmp, id);
                    }
                    status.error_code = 0;
                }
                tbx_free(dtmp);
                return(status);
            }
        }

        //** Otherwise move it out of the way first in case we fail
        status = gop_sync_exec_status(os_move_object(op->lc->os, op->creds, op->dest_path, dtmp));
        notify_printf(op->lc->notify, 1, op->creds, "LIO_MOVE_OBJECT_FN: temp move -- interim=%s interim_new=%s  status=%d error_code=%d\n", op->dest_path, dtmp, status.op_status, status.error_code);

        if (status.op_status != OP_STATE_SUCCESS) {  //** Temp move failed so kick out
            notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_move_object_fn - Esiting object in dest and temp move failed. old=%s temp=%s\n", op->dest_path, dtmp);
            tbx_free(dtmp);
            return(status);
       }
       stashed = 1;
    }

    //** If we made it here the dest file or directory is safely stashed so we can do the rename
    if ((stashed == 0) && (op->lc->os->move_object_stash)) {
        status = gop_sync_exec_status(os_move_object_stash(op->lc->os, op->creds, op->src_path, op->dest_path, dtmp));
        if (status.op_status == OP_STATE_SUCCESS) {
            if (status.error_code == 1) stashed = 1;  //** Something was there after all
            status.error_code = 0;
        }
    } else {
        status = gop_sync_exec_status(os_move_object(op->lc->os, op->creds, op->src_path, op->dest_path));
    }

    notify_printf(op->lc->notify, 1, op->creds, "LIO_MOVE_OBJECT_FN: old=%s new=%s status=%d error_code=%d\n", op->src_path, op->dest_path, status.op_status, status.error_code);

    if ((status.op_status == OP_STATE_SUCCESS) && (op->lc->update_parent)){
         lio_update_parent(op->lc, op->creds, op->id, op->src_path);
         lio_update_parent(op->lc, op->creds, op->id, op->dest_path);
    }

    //** Now clean up
    if (stashed) {  //** An object was moved out of the way
        if (status.op_status == OP_STATE_SUCCESS) {  //** All is good so just remove the original
            _move_remove_replaced(op, dtmp, id);
        } else {  //** A problem occurred so move the object back
            s2 = gop_sync_exec_status(os_move_object(op->lc->os, op->creds, dtmp, op->dest_path));
            if (s2.op_status != OP_STATE_SUCCESS) {  //** Temp move failed so kick out
                log_printf(0, "ERROR: Failed to move file back!!! dtmp=%s dest_path=%s error_code=%d\n", dtmp, op->dest_path, s2.error_code);
                notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_move_object_fn - Failed to move file back!!! dtmp=%s dest_path=%s error_code=%d\n", dtmp, op->dest_path, s2.error_code);
            }
        }
    }

    tbx_free(dtmp);

    return(status);
}


//*************************************************************************
// lio_move_object_gop - Renames an object
//*************************************************************************

gop_op_generic_t *lio_move_object_gop(lio_config_t *lc, lio_creds_t *creds, char *src_path, char *dest_path)
{
    lio_mk_mv_rm_t *op = op;

    tbx_type_malloc_clear(op, lio_mk_mv_rm_t, 1);

    op->lc = lc;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(src_path);
    op->dest_path = tbx_stk_strdup(dest_path);
    return(gop_tp_op_new(lc->tpc_unlimited, NULL, lio_move_object_fn, (void *)op, lio_free_mk_mv_rm, 1));
}


//***********************************************************************
// _link_error - Looks at what's there to see why a link failed.  Returns the errno or 0 if it isn't clear.
//    It's for when the LServer doesn't tell us, or just says we don't have access.
//***********************************************************************

static int _link_error(lio_mk_mv_rm_t *op)
{
    char *dir, *file;
    int ftype;

    if (lio_exists(op->lc, op->creds, op->dest_path) > 0) return(EEXIST);

    if (op->type == 0) {  //** A symlink's target doesn't matter
        ftype = lio_exists(op->lc, op->creds, op->src_path);
        if (ftype == 0) return(ENOENT);
        if ((ftype > 0) && (ftype & OS_OBJECT_DIR_FLAG) && ((ftype & OS_OBJECT_SYMLINK_FLAG) == 0)) return(EPERM);
    }

    lio_os_path_split(op->dest_path, &dir, &file);
    ftype = lio_exists(op->lc, op->creds, dir);
    tbx_free(dir);
    tbx_free(file);
    if (ftype == 0) return(ENOENT);
    return(((ftype > 0) && ((ftype & OS_OBJECT_DIR_FLAG) == 0)) ? ENOTDIR : 0);
}

//***********************************************************************
// lio_link_object_fn - Makes the link.  If it fails the error code is why, if that's known
//***********************************************************************

gop_op_status_t lio_link_object_fn(void *arg, int id)
{
    lio_mk_mv_rm_t *op = (lio_mk_mv_rm_t *)arg;
    os_fd_t *dfd = NULL;
    gop_opque_t *q;
    int err, i;
    ex_id_t ino;
    char inode[32];
    gop_op_status_t status;
    char *lkeys[] = {"system.exnode", "system.exnode.size", "system.exnode.data", "system.write_errors", "system.soft_errors", "system.hard_errors"};
    char *spath[6];
    char *vkeys[] = {"system.owner", "system.inode", "os.timestamp.system.create", "os.timestamp.system.modify_data", "os.timestamp.system.modify_attr"};
    char *val[5];
    int vsize[5];

    //** Link the base object
    if (op->type == 1) { //** Symlink
        status = gop_sync_exec_status(os_symlink_object(op->lc->os, op->creds, op->src_path, op->dest_path, op->id));
    } else {
        status = gop_sync_exec_status(os_hardlink_object(op->lc->os, op->creds, op->src_path, op->dest_path, op->id));
    }
    if (status.op_status != OP_STATE_SUCCESS) {
        log_printf(15, "ERROR: linking base object sfname=%s dfname=%s\n", op->src_path, op->dest_path);
        notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_link_object_fn - linking base object sfname=%s dfname=%s\n", op->src_path, op->dest_path);
        err = status.error_code;
        status = gop_failure_status;
        status.error_code = err;
        if ((err == 0) || (err == EACCES)) {  //** The access check also fails if something's missing
            i = _link_error(op);
            if ((err == 0) || (i == ENOENT) || (i == ENOTDIR)) status.error_code = i;
        }
        goto finished;
    }

    if (op->lc->update_parent)  lio_update_parent(op->lc, op->creds, op->id, op->dest_path);

    if (op->type == 0) {  //** Hard link so exit
        status = gop_success_status;
        goto finished;
    }

    q = gop_opque_new();

    //** Open the Destination object
    gop_opque_add(q, os_open_object(op->lc->os, op->creds, op->dest_path, OS_MODE_READ_IMMEDIATE, op->id, &dfd, op->lc->timeout));
    err = opque_waitall(q);
    if (err != OP_STATE_SUCCESS) {
        log_printf(15, "ERROR: opening src(%s) or dest(%s) file\n", op->src_path, op->dest_path);
        notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_link_object_fn - opening src(%s) or dest(%s) file\n", op->src_path, op->dest_path);
        status = gop_failure_status;
        goto open_fail;
    }

    //** Now link the exnode and size
    for (i=0; i<6; i++) spath[i] = op->src_path;
    gop_opque_add(q, os_symlink_multiple_attrs(op->lc->os, op->creds, spath, lkeys, dfd, lkeys, 6));

    //** Store the owner, inode, and dates
    val[0] = an_cred_get_id(op->creds, &vsize[0]);
    ino = 0;
    generate_ex_id(&ino);
    snprintf(inode, 32, XIDT, ino);
    val[1] = inode;
    vsize[1] = strlen(inode);
    val[2] = op->id;
    vsize[2] = (op->id == NULL) ? 0 : strlen(op->id);
    val[3] = op->id;
    vsize[3] = vsize[2];
    val[4] = op->id;
    vsize[4] = vsize[2];
    gop_opque_add(q, os_set_multiple_attrs(op->lc->os, op->creds, dfd, vkeys, (void **)val, vsize, 5));


    //** Wait for everything to complete
    err = opque_waitall(q);
    if (err != OP_STATE_SUCCESS) {
        log_printf(15, "ERROR: with attr link or owner set src(%s) or dest(%s) file\n", op->src_path, op->dest_path);
        notify_printf(op->lc->notify, 1, op->creds, "ERROR: with attr link or owner set src(%s) or dest(%s) file\n", op->src_path, op->dest_path);
        status = gop_failure_status;
        goto open_fail;
    }

    status = gop_success_status;

open_fail:
    if (dfd != NULL) gop_opque_add(q, os_close_object(op->lc->os, dfd));
    opque_waitall(q);

    gop_opque_free(q, OP_DESTROY);

    if (status.op_status != OP_STATE_SUCCESS) {  //** Don't leave a partial symlink behind
        if (gop_sync_exec(os_remove_object(op->lc->os, op->creds, op->dest_path)) != OP_STATE_SUCCESS) {
            notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_link_object_fn - Failed to remove the partial symlink! dfname=%s\n", op->dest_path);
        }
    }

finished:
    notify_printf(op->lc->notify, 1, op->creds, "LIO_LINK_OBJECT_FN: src=%s dest=%s  symlink=%d  status=%d error_code=%d\n", op->src_path, op->dest_path, op->type, status.op_status, status.error_code);

    return(status);

}

//***********************************************************************
// lio_link_gop - Generates a link object task
//***********************************************************************

gop_op_generic_t *lio_link_gop(lio_config_t *lc, lio_creds_t *creds, int symlink, char *src_path, char *dest_path, char *id)
{
    lio_mk_mv_rm_t *op;

    tbx_type_malloc_clear(op, lio_mk_mv_rm_t, 1);

    op->lc = lc;
    op->creds = creds;
    op->type = symlink;
    op->src_path = tbx_stk_strdup(src_path);
    op->dest_path = tbx_stk_strdup(dest_path);
    op->id = (id != NULL) ? tbx_stk_strdup(id) : NULL;
    return(gop_tp_op_new(lc->tpc_unlimited, NULL, lio_link_object_fn, (void *)op, lio_free_mk_mv_rm, 1));
}


//*************************************************************************
//  lio_symlink_object_gop - Create a symbolic link to another object
//*************************************************************************

gop_op_generic_t *lio_symlink_object_gop(lio_config_t *lc, lio_creds_t *creds, char *src_path, char *dest_path, char *id)
{
    return(lio_link_gop(lc, creds, 1, src_path, dest_path, id));
}


//*************************************************************************
// lio_create_object_iter - Creates an object iterator using a regex for the attribute list
//*************************************************************************

os_object_iter_t *lio_create_object_iter(lio_config_t *lc, lio_creds_t *creds, lio_os_regex_table_t *path, lio_os_regex_table_t *obj_regex, int object_types, lio_os_regex_table_t *attr, int recurse_dpeth, os_attr_iter_t **it, int v_max)
{
    return(os_create_object_iter(lc->os, creds, path, obj_regex, object_types, attr, recurse_dpeth, it, v_max));
}

//*************************************************************************
// lio_create_object_iter_alist - Creates an object iterator using a fixed attribute list
//*************************************************************************

os_object_iter_t *lio_create_object_iter_alist(lio_config_t *lc, lio_creds_t *creds, lio_os_regex_table_t *path, lio_os_regex_table_t *obj_regex, int object_types, int recurse_depth, char **key, void **val, int *v_size, int n_keys)
{
    return(os_create_object_iter_alist(lc->os, creds, path, obj_regex, object_types, recurse_depth, key, val, v_size, n_keys));
}


//*************************************************************************
// lio_next_object - Returns the next iterator object
//*************************************************************************

int lio_next_object(lio_config_t *lc, os_object_iter_t *it, char **fname, int *prefix_len)
{
    return(os_next_object(lc->os, it, fname, prefix_len));
}


//*************************************************************************
// lio_destroy_object_iter - Destroy's an object iterator
//*************************************************************************

void lio_destroy_object_iter(lio_config_t *lc, os_object_iter_t *it)
{
    os_destroy_object_iter(lc->os, it);
}


//***********************************************************************
// lio_*_attrs - Get/Set LIO attribute routines
//***********************************************************************

typedef struct {
    lio_config_t *lc;
    lio_creds_t *creds;
    const char *path;
    char *id;
    char *skey;
    void *sval;
    int *sv_size;
    int n_keys;
} lio_attrs_op_t;

//***********************************************************************
// lio_get_multiple_attrs_fd
//***********************************************************************

int lio_get_multiple_attrs_fd(lio_config_t *lc, lio_creds_t *creds, os_fd_t *fd, char **key, void **val, int *v_size, int n_keys)
{
    int serr;

    //** IF the attribute doesn't exist *val == NULL an *v_size = 0
    serr = gop_sync_exec(os_get_multiple_attrs(lc->os, creds, fd, key, val, v_size, n_keys));

    if (serr != OP_STATE_SUCCESS) {
        log_printf(1, "ERROR getting attributes\n");
        notify_printf(lc->notify, 1, creds, "ERROR: lio_get_multiple_Attrs_fd - getting attributes\n");
    }

    return(serr);
}

//***********************************************************************
// lio_get_multiple_attrs
//***********************************************************************

int lio_get_multiple_attrs(lio_config_t *lc, lio_creds_t *creds, const char *path, char *id, char **key, void **val, int *v_size, int n_keys, int no_cache_attrs_if_file)
{
    int err;

    //** IF the attribute doesn't exist *val == NULL an *v_size = 0
    err = gop_sync_exec(os_get_multiple_attrs_immediate(lc->os, creds, (char *)path, key, val, v_size, n_keys));

    return(err);
}

//***********************************************************************
// lio_get_multiple_attrs_lock
//***********************************************************************

int lio_get_multiple_attrs_lock(lio_config_t *lc, lio_creds_t *creds, const char *path, char *id, char **key, void **val, int *v_size, int n_keys, int lock_flags)
{
    int err, serr;
    os_fd_t *fd;

    err = gop_sync_exec(os_open_object(lc->os, creds, (char *)path, OS_MODE_READ_IMMEDIATE|lock_flags, id, &fd, lc->timeout));
    if (err != OP_STATE_SUCCESS) {
        log_printf(1, "ERROR: opening object=%s\n", path);
        notify_printf(lc->notify, 1, creds, "ERROR: lio_get_multiple_attrs_lock - opening object=%s\n", path);
        return(err);
    }

    //** IF the attribute doesn't exist *val == NULL an *v_size = 0
    serr = gop_sync_exec(os_get_multiple_attrs(lc->os, creds, fd, key, val, v_size, n_keys));

    //** Close the parent
    err = gop_sync_exec(os_close_object(lc->os, fd));
    if (err != OP_STATE_SUCCESS) {
        log_printf(1, "ERROR: closing object=%s\n", path);
        notify_printf(lc->notify, 1, creds, "ERROR: closing object=%s\n", path);
    }

    if (serr != OP_STATE_SUCCESS) {
        log_printf(1, "ERROR: getting attributes object=%s\n", path);
        notify_printf(lc->notify, 1, creds, "ERROR: getting attributes object=%s\n", path);
        err = OP_STATE_FAILURE;
    }

    return(err);
}

//***********************************************************************
// lio_getattr_fd - Returns an attribute from the object FD
//***********************************************************************

int lio_getattr_fd(lio_config_t *lc, lio_creds_t *creds, os_fd_t *fd, char *key, void **val, int *v_size)
{
    int err;

    //** IF the attribute doesn't exist *val == NULL an *v_size = 0
    err = gop_sync_exec(os_get_attr(lc->os, creds, fd, key, val, v_size));

    if (err != OP_STATE_SUCCESS) {
        log_printf(1, "ERROR: getting attribute!\n");
        notify_printf(lc->notify, 1, creds, "ERROR: lio_getattr_fd - getting attribute!\n");
    }

    return(err);
}


//***********************************************************************
// lio_getattr - Returns an attribute
//***********************************************************************

int lio_getattr(lio_config_t *lc, lio_creds_t *creds, const char *path, char *id, char *key, void **val, int *v_size)
{
    int err, serr;
    os_fd_t *fd;

    err = gop_sync_exec(os_open_object(lc->os, creds, (char *)path, OS_MODE_READ_IMMEDIATE, id, &fd, lc->timeout));
    if (err != OP_STATE_SUCCESS) {
        log_printf(1, "ERROR: opening object=%s\n", path);
        notify_printf(lc->notify, 1, creds, "ERROR: opening object=%s\n", path);
        return(err);
    }

    //** IF the attribute doesn't exist *val == NULL an *v_size = 0
    serr = gop_sync_exec(os_get_attr(lc->os, creds, fd, key, val, v_size));

    //** Close the parent
    err = gop_sync_exec(os_close_object(lc->os, fd));
    if (err != OP_STATE_SUCCESS) {
        log_printf(1, "ERROR: closing object=%s\n", path);
        notify_printf(lc->notify, 1, creds, "ERROR: closing object=%s\n", path);
    }

    if (serr != OP_STATE_SUCCESS) {
        log_printf(1, "ERROR: getting attribute object=%s\n", path);
        notify_printf(lc->notify, 1, creds, "ERROR: getting attribute object=%s\n", path);
        err = OP_STATE_FAILURE;
    }

    return(err);
}

//***********************************************************************

gop_op_status_t lio_getattr_fn(void *arg, int id)
{
    lio_attrs_op_t *op = (lio_attrs_op_t *)arg;
    gop_op_status_t status;
    int err;

    err = lio_getattr(op->lc, op->creds, op->path, op->id, op->skey, op->sval, op->sv_size);
    status.error_code = 0;
    status.op_status = err;
    return(status);
}

//***********************************************************************

gop_op_generic_t *lio_getattr_gop(lio_config_t *lc, lio_creds_t *creds, const char *path, char *id, char *key, void **val, int *v_size)
{
    lio_attrs_op_t *op;
    tbx_type_malloc_clear(op, lio_attrs_op_t, 1);

    op->lc = lc;
    op->creds = creds;
    op->path = path;
    op->id = id;
    op->skey = key;
    op->sval = val;
    op->sv_size = v_size;

    return(gop_tp_op_new(lc->tpc_unlimited, NULL, lio_getattr_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// lio_multiple_setattr_op_real - Returns an attribute
//***********************************************************************

int lio_multiple_setattr_op_real(lio_config_t *lc, lio_creds_t *creds, const char *path, char *id, char **key, void **val, int *v_size, int n)
{
    int err;

    err = gop_sync_exec(os_set_multiple_attrs_immediate(lc->os, creds, (char *)path, key, val, v_size, n));
    if (err != OP_STATE_SUCCESS) {
        log_printf(1, "ERROR: setting attributes object=%s\n", path);
        notify_printf(lc->notify, 1, creds, "ERROR: lio_multiple_setattr_op_real - setting attributes object=%s\n", path);
    }

    return(err);
}

//***********************************************************************
// _can_retry - Returns 1 if setting the attributes again is safe.  A failed append could still have been done, like on
//    a timeout, so another try could add it twice.
//***********************************************************************

static int _can_retry(char **key, int n)
{
    int i;

    for (i=0; i<n; i++) {
        if (strncmp(key[i], "os.append.", 10) == 0) return(0);
    }

    return(1);
}

//***********************************************************************
// lio_multiple_setattr_op - Returns an attribute
//***********************************************************************

int lio_multiple_setattr_op(lio_config_t *lc, lio_creds_t *creds, const char *path, char *id, char **key, void **val, int *v_size, int n)
{
    int err;

    err = lio_multiple_setattr_op_real(lc, creds, path, id, key, val, v_size, n);
    if ((err != OP_STATE_SUCCESS) && (_can_retry(key, n))) {  //** Got an error
        sleep(1);  //** Wait a bit before retrying
        err = lio_multiple_setattr_op_real(lc, creds, path, id, key, val, v_size, n);
    }

    return(err);
}

//***********************************************************************
// lio_setattr_real - Sets an attribute
//***********************************************************************

int lio_setattr_real(lio_config_t *lc, lio_creds_t *creds, const char *path, char *id, char *key, void *val, int v_size)
{
    int err, serr;
    os_fd_t *fd;

    err = gop_sync_exec(os_open_object(lc->os, creds, (char *)path, OS_MODE_READ_IMMEDIATE, id, &fd, lc->timeout));
    if (err != OP_STATE_SUCCESS) {
        log_printf(1, "ERROR: opening object=%s\n", path);
        notify_printf(lc->notify, 1, creds, "ERROR: lio_setattr_real - opening object=%s\n", path);
        return(err);
    }

    serr = gop_sync_exec(os_set_attr(lc->os, creds, fd, key, val, v_size));

    //** Close the parent
    err = gop_sync_exec(os_close_object(lc->os, fd));
    if (err != OP_STATE_SUCCESS) {
        log_printf(1, "ERROR: closing object=%s\n", path);
        notify_printf(lc->notify, 1, creds, "ERROR: closing object=%s\n", path);
    }

    if (serr != OP_STATE_SUCCESS) {
        log_printf(1, "ERROR: setting attribute object=%s\n", path);
        notify_printf(lc->notify, 1, creds, "ERROR: setting attribute object=%s\n", path);
        err = OP_STATE_FAILURE;
    }

    return(err);
}

//***********************************************************************
// lio_setattr - Sets a single attribute
//***********************************************************************

int lio_setattr(lio_config_t *lc, lio_creds_t *creds, const char *path, char *id, char *key, void *val, int v_size)
{
    int err;

    err = lio_setattr_real(lc, creds, path, id, key, val, v_size);
    if ((err != OP_STATE_SUCCESS) && (_can_retry(&key, 1))) {  //** Got an error
        sleep(1);  //** Wait a bit before retrying
        err = lio_setattr_real(lc, creds, path, id, key, val, v_size);
    }

    return(err);
}

//***********************************************************************

gop_op_status_t lio_setattr_fn(void *arg, int id)
{
    lio_attrs_op_t *op = (lio_attrs_op_t *)arg;
    gop_op_status_t status;

    status.op_status = lio_setattr(op->lc, op->creds, op->path, op->id, op->skey, op->sval, op->n_keys); //** NOTE: n_keys = v_size
    status.error_code = 0;
    return(status);
}

//***********************************************************************

gop_op_generic_t *lio_setattr_gop(lio_config_t *lc, lio_creds_t *creds, const char *path, char *id, char *key, void *val, int v_size)
{
    lio_attrs_op_t *op;
    tbx_type_malloc_clear(op, lio_attrs_op_t, 1);

    op->lc = lc;
    op->creds = creds;
    op->path = path;
    op->id = id;
    op->skey = key;
    op->sval = val;
    op->n_keys = v_size;  //** Double use for the vaiable

    return(gop_tp_op_new(lc->tpc_unlimited, NULL, lio_setattr_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// lio_multiple_setattr_fd_op - Returns an attribute
//***********************************************************************

int lio_multiple_setattr_fd_op(lio_config_t *lc, lio_creds_t *creds, os_fd_t *fd, char **key, void **val, int *v_size, int n)
{
    int err;

    err = gop_sync_exec(os_set_multiple_attrs(lc->os, creds, fd, key, val, v_size, n));
    if ((err != OP_STATE_SUCCESS) && (_can_retry(key, n))) {  //** Got an error
        sleep(1);  //** Wait a bit before retrying
        err = gop_sync_exec(os_set_multiple_attrs(lc->os, creds, fd, key, val, v_size, n));
    }

    return(err);
}

//***********************************************************************
// lio_setattr_fd - Sets a single attribute for an open file
//***********************************************************************

int lio_setattr_fd(lio_config_t *lc, lio_creds_t *creds, os_fd_t *fd, char *key, void *val, int v_size)
{
    int err;

    err = gop_sync_exec(os_set_attr(lc->os, creds, fd, key, val, v_size));
    if ((err != OP_STATE_SUCCESS) && (_can_retry(&key, 1))) {  //** Got an error
        sleep(1);  //** Wait a bit before retrying
        err = gop_sync_exec(os_set_attr(lc->os, creds, fd, key, val, v_size));
    }

    return(err);
}

//***********************************************************************
// lio_next_attr - Returns the next attribute from the iterator
//***********************************************************************

int lio_next_attr(lio_config_t *lc, os_attr_iter_t *it, char **key, void **val, int *v_size)
{
    return(os_next_attr(lc->os, it, key, val, v_size));
}

//*************************************************************************
// ftype_lio2posix - Converts a LIO filetype to a posix mode
//*************************************************************************

mode_t ftype_lio2posix(int ftype)
{
    mode_t mode;

    mode = lio_os2mode_flags(ftype);

    if (ftype & OS_OBJECT_SYMLINK_FLAG) {
        mode |= 0777;
    } else if (ftype & OS_OBJECT_DIR_FLAG) {
        mode |= 0755;
    } else {
        mode |= 0666;  //** Make it so that everything has RW access. It'll get overwritten by the ACLs if enabled
    }

    return(mode);
}

//*************************************************************************

int lio_get_symlink_inode(lio_config_t *lc, lio_creds_t *creds, const char *fname, char *rpath, int fetch_realpath, ex_id_t *ino)
{
    const char *rp;
    char val[128];
    char *vptr = val;
    int v_size;

    //** Get the realpath
    rp = fname;
    rpath[0] = '\0';
    if (fetch_realpath) {
        if (lio_realpath(lc, creds, fname, rpath) != 0) return(-1);
        rp = rpath;
    }

    //** Now fetch the inode
    v_size = sizeof(val)-1;

    if (lio_getattr(lc, creds, rp, NULL, "system.inode", (void **)&vptr, &v_size) != OP_STATE_SUCCESS) return(-1);

    if (v_size > 0) {
        sscanf(val, XIDT, ino);
    } else {
        return(-1);
    }

    return(0);
}

//*************************************************************************
// lio_parse_stat_vals - Parses the stat values received
//   NOTE: All the val[*] strings are free'ed!
//*************************************************************************

void lio_parse_stat_vals(char *fname, struct stat *stat, char **val, int *v_size, char **flink, int *ftype)
{
    int i, n;
    ex_id_t ino;
    ex_off_t len;
    int ts;

    memset(stat, 0, sizeof(struct stat));

    ino = 0;
    if (val[0] != NULL) {
        sscanf(val[0], XIDT, &ino);
    } else {
        generate_ex_id(&ino);
        log_printf(0, "Missing inode generating a temp fake one! ino=" XIDT "\n", ino);
    }
    stat->st_ino = ino;

    //** Modify TS's
    ts = 0;
    if (val[1] != NULL) lio_get_timestamp(val[1], &ts, NULL);
    stat->st_mtime = ts;
//QWERT FIXME    ts = 0;
//QWERT FIXME    if (val[1] != NULL) lio_get_timestamp(val[2], &ts, NULL);
    stat->st_ctime = ts;
    stat->st_atime = stat->st_ctime;

    //** Get the symlink if it exists and optionally store it
    if (flink) {
        *flink = val[6];
        val[6] = NULL;
    }

    //** File types
    n = 0;
    if (val[4] != NULL) sscanf(val[4], "%d", &n);
    stat->st_mode = ftype_lio2posix(n);
    if (ftype) *ftype = n;

    len = 0;
    if (val[3] != NULL) sscanf(val[3], XOT, &len);

    stat->st_size = S_ISDIR(stat->st_mode) ? 1 : len;
    lio_store_stat_size(stat, stat->st_size);
    stat->st_blksize = 4096;

    //** N-links
    n = 0;
    if (val[5] != NULL) sscanf(val[5], "%d", &n);
    stat->st_nlink = n;

    //** Clean up
    for (i=0; i<_lio_stat_key_size; i++) {
        if (val[i] != NULL) {
            tbx_free(val[i]);
            val[i] = NULL;
        }
    }
}

//***********************************************************************
// lio_stat - Do a simple file stat.  If stat_symlink is 1 a symlink itself is used, like lstat().  Otherwise it's what
//    the link points to, like stat(), and a broken link is -ENOENT.  Either way readlink, if given, gets the link.
//***********************************************************************

int lio_stat(lio_config_t *lc, lio_creds_t *creds, char *fname, struct stat *stat, char **readlink, int stat_symlink, int no_cache_stat_if_file)
{
    char *val[_lio_stat_key_size];
    int v_size[_lio_stat_key_size], i, err;
    char *slink;
    char rpath[OS_PATH_MAX];
    ex_id_t ino = 0;
    int hit, ocl_slot;

    log_printf(1, "fname=%s\n", fname);
    tbx_log_flush();

    //** Get the inode if it exists
    //** Assumes the system.inode is in slot 0 in the _inode_keys
    v_size[0] = -lc->max_attr;
    val[0] = NULL;
    err = lio_get_multiple_attrs(lc, creds, fname, NULL, _lio_stat_keys, (void **)val, v_size, 1, 0);
    hit = 0;
    if (err == OP_STATE_SUCCESS) {
        hit = 1;
        if (val[0] != NULL) {
            sscanf(val[0], XIDT, &ino);
            tbx_free(val[0]);
        }
        ocl_slot = ino % lc->open_close_lock_size;
        apr_thread_mutex_lock(lc->open_close_lock[ocl_slot]);
    }

    for (i=0; i<_lio_stat_key_size; i++) v_size[i] = -lc->max_attr;
    err = lio_get_multiple_attrs(lc, creds, fname, NULL, _lio_stat_keys, (void **)val, v_size, _lio_stat_key_size, no_cache_stat_if_file);

    if (err != OP_STATE_SUCCESS) {
        if (hit == 1) apr_thread_mutex_unlock(lc->open_close_lock[ocl_slot]);  //** Unlock if needed
        return(-ENOENT);
    }
    slink = NULL;
    lio_parse_stat_vals(fname, stat, val, v_size, &slink, NULL);

    if (slink) {
        stat->st_size = strlen(slink);
    } else {
        lio_update_stat_open_file_size(lc, stat->st_ino, stat, 1);
    }

    if (hit == 1) apr_thread_mutex_unlock(lc->open_close_lock[ocl_slot]);  //** Unlock if needed

    //** If they want what the link points to then stat that instead.  A broken link's realpath is still a link
    if ((slink) && (stat_symlink != 1)) {
        err = (lio_realpath(lc, creds, fname, rpath) == 0) ? lio_stat(lc, creds, rpath, stat, NULL, 1, no_cache_stat_if_file) : -ENOENT;
        if ((err == 0) && (S_ISLNK(stat->st_mode))) err = -ENOENT;
        if (err != 0) {
            tbx_free(slink);
            return(err);
        }
    }

    if (readlink) {
        *readlink = slink;
    } else if (slink) {
        tbx_free(slink);
    }

    log_printf(1, "END fname=%s err=%d\n", fname, err);
    tbx_log_flush();

    return(0);
}

//***********************************************************************
//***********************************************************************
//  FSCK related routines
//***********************************************************************
//***********************************************************************

//***********************************************************************
// _fsck_remove - Removes the object if it's still the one that was checked, which had the inode, or NULL if it didn't
//    have one.  Returns 0 or the problem it still has if it isn't removed.
//***********************************************************************

static int _fsck_remove(lio_config_t *lc, lio_creds_t *creds, char *path, char *inode, int ftype, int problem)
{
    lio_mk_mv_rm_t *op;

    tbx_type_malloc_clear(op, lio_mk_mv_rm_t, 1);

    op->lc = lc;
    op->creds = creds;
    op->src_path = tbx_stk_strdup(path);
    op->type = ftype;
    op->only_same = 1;
    op->want_inode = (inode) ? tbx_stk_strdup(inode) : NULL;

    return((gop_sync_exec(gop_tp_op_new(lc->tpc_unlimited, NULL, lio_remove_object_fn, (void *)op, lio_free_mk_mv_rm, 1)) == OP_STATE_SUCCESS) ? 0 : problem);
}

//***********************************************************************
// _fsck_set - Stores a repaired attribute.  Returns 0 or the problem it still has if it can't be stored.
//***********************************************************************

static int _fsck_set(lio_config_t *lc, lio_creds_t *creds, char *path, char *key, char *val, int problem)
{
    return((lio_setattr(lc, creds, path, NULL, key, (void *)val, strlen(val)) == OP_STATE_SUCCESS) ? 0 : problem);
}

//***********************************************************************
// _fsck_same - Returns 1 if it's still the object with the inode, and the attribute is still what was checked.
//    NULL for either is missing.
//***********************************************************************

static int _fsck_same(lio_config_t *lc, lio_creds_t *creds, char *path, char *inode, char *key, char *old)
{
    char *keys[] = { "system.inode", key };
    char *val[2] = { NULL, NULL };
    int v_size[2], same;

    v_size[0] = v_size[1] = -lc->max_attr;
    same = 0;
    if (lio_get_multiple_attrs(lc, creds, path, NULL, keys, (void **)val, v_size, 2, 0) == OP_STATE_SUCCESS) {
        same = _same_inode(inode, val[0]);
        if ((v_size[1] <= 0) || (val[1] == NULL)) {
            if (old != NULL) same = 0;
        } else if ((old == NULL) || (strcmp(old, val[1]) != 0)) {
            same = 0;
        }
    }

    if (val[0]) tbx_free(val[0]);
    if (val[1]) tbx_free(val[1]);
    return(same);
}

//***********************************************************************
// _fsck_set_same - Stores a repaired attribute, but only if it's still the object that was checked and it still has
//    the bad value.  Someone could have replaced or fixed it and then it's left alone.
//    Returns 0 or the problem if it isn't stored.
//***********************************************************************

static int _fsck_set_same(lio_config_t *lc, lio_creds_t *creds, char *path, char *inode, char *key, char *old, char *val, int problem)
{
    int i;

    for (i=0; i<2; i++) {
        if (i > 0) sleep(1);  //** Wait a bit before retrying
        if (!_fsck_same(lc, creds, path, inode, key, old)) {
            log_printf(1, "It changed since it was checked so not repairing it. fname=%s key=%s\n", path, key);
            notify_printf(lc->notify, 1, creds, "ERROR: lio_fsck - It changed since it was checked so not repairing it! fname=%s key=%s\n", path, key);
            return(problem);
        }
        if (lio_setattr_real(lc, creds, path, NULL, key, (void *)val, strlen(val)) == OP_STATE_SUCCESS) return(0);
    }

    return(problem);
}

//***********************************************************************
// _fsck_get_sizes - Gets the size stored for the file, -1 if it's missing or bad, and the size its data has.
//    Returns 0 or the problem if the size can't be determined.
//***********************************************************************

static int _fsck_get_sizes(lio_config_t *lc, lio_creds_t *creds, char *path, ex_off_t *attr_size, ex_off_t *size)
{
    char *keys[] = { "system.exnode", "system.exnode.size", "system.exnode.data" };
    char *val[3];
    int v_size[3], i, problem;
    ex_off_t md_size, seg_size;
    lio_exnode_exchange_t *exp;
    lio_exnode_t *ex;
    lio_segment_t *seg;

    for (i=0; i<3; i++) {
        val[i] = NULL;
        v_size[i] = -lc->max_attr;
    }

    problem = LIO_FSCK_SIZE_MISMATCH;
    if (lio_get_multiple_attrs(lc, creds, path, NULL, keys, (void **)val, v_size, 3, 0) != OP_STATE_SUCCESS) goto finished;

    *attr_size = -1;
    if ((val[1]) && (v_size[1] > 0)) sscanf(val[1], XOT, attr_size);
    md_size = (v_size[2] > 0) ? v_size[2] : 0;

    problem = LIO_FSCK_MISSING_EXNODE;
    exp = lio_exnode_exchange_text_parse(val[0]);
    ex = lio_exnode_create();
    if (lio_exnode_deserialize(ex, exp, lc->ess_nocache) == 0) {
        seg = lio_exnode_default_get(ex);
        if (seg) {
            seg_size = segment_size(seg);
            *size = (seg_size == 0) ? md_size : seg_size;
            problem = ((seg_size > 0) && (md_size > 0)) ? LIO_FSCK_SIZE_MISMATCH : 0;  //** Can't have both kinds of data
        }
    }
    lio_exnode_destroy(ex);
    if (exp) {
        val[0] = NULL;  //** It's freed with the exchange.  If it didn't parse we still have it
        lio_exnode_exchange_destroy(exp);
    }

finished:
    for (i=0; i<3; i++) if (val[i] != NULL) tbx_free(val[i]);
    return(problem);
}

//***********************************************************************
// _fsck_set_size - Stores the repaired size.  The file could have been written or replaced since it was checked, so
//    afterwards see if it's still right and if not redo it.  Returns 0 or the problem it still has.
//***********************************************************************

static int _fsck_set_size(lio_config_t *lc, lio_creds_t *creds, char *path, ex_off_t size, int problem)
{
    char text[128];
    ex_off_t attr_size;
    int i, err;

    for (i=0; i<FSCK_SIZE_MAX_TRIES; i++) {
        snprintf(text, sizeof(text), XOT, size);
        if (_fsck_set(lc, creds, path, "system.exnode.size", text, problem) != 0) return(problem);

        err = _fsck_get_sizes(lc, creds, path, &attr_size, &size);
        if (err != 0) return(err);
        if (attr_size == size) return(0);
    }

    return(LIO_FSCK_SIZE_MISMATCH);
}

//***********************************************************************
// _fsck_relink - A symlink's exnode, size, data and error counts are links to the target's.  This makes any that are
//    missing again, and fetches the exnode, size and data into val and v_size like the scan does.  Returns 0 if the
//    link has an exnode now, and LIO_FSCK_MISSING_EXNODE otherwise.
//***********************************************************************

static int _fsck_relink(lio_config_t *lc, lio_creds_t *creds, char *path, char **val, int *v_size)
{
    char *lkeys[] = {"system.exnode", "system.exnode.size", "system.exnode.data", "system.write_errors", "system.soft_errors", "system.hard_errors"};
    char *spath[6];
    char rpath[OS_PATH_MAX];
    os_fd_t *fd;
    int i;

    //** Where it leads.  The realpath of a broken link is the link itself
    if ((lio_realpath(lc, creds, path, rpath) != 0) || (lio_exists(lc, creds, rpath) & OS_OBJECT_SYMLINK_FLAG)) return(LIO_FSCK_MISSING_EXNODE);

    if (gop_sync_exec(os_open_object(lc->os, creds, path, OS_MODE_READ_IMMEDIATE, NULL, &fd, lc->timeout)) != OP_STATE_SUCCESS) return(LIO_FSCK_MISSING_EXNODE);
    for (i=0; i<6; i++) spath[i] = rpath;
    gop_sync_exec(os_symlink_multiple_attrs(lc->os, creds, spath, lkeys, fd, lkeys, 6));  //** The ones it already has fail and are left alone
    gop_sync_exec(os_close_object(lc->os, fd));

    for (i=2; i<_n_fsck_keys; i++) {
        if (val[i]) { tbx_free(val[i]); val[i] = NULL; }
        v_size[i] = -lc->max_attr;
    }
    if (lio_get_multiple_attrs(lc, creds, path, NULL, _fsck_keys + 2, (void **)(val + 2), v_size + 2, _n_fsck_keys - 2, 0) != OP_STATE_SUCCESS) {
        for (i=2; i<_n_fsck_keys; i++) {
            if (val[i]) { tbx_free(val[i]); val[i] = NULL; }
            v_size[i] = 0;
        }
    }

    return((v_size[2] > 0) ? 0 : LIO_FSCK_MISSING_EXNODE);
}

//***********************************************************************
// lio_fsck_check_file - Checks a file for errors and optionally repairs them
//***********************************************************************

int lio_fsck_check_object(lio_config_t *lc, lio_creds_t *creds, char *path, int ftype, lio_fsck_repair_t owner_mode, char *owner, lio_fsck_repair_t exnode_mode, char **val, int *v_size)
{
    int state, err, srepair, index, vs, ex_index;
    char *dir, *file, *v, *inode, *old_ex;
    char new_inode[64];
    char rpath[OS_PATH_MAX];
    ex_id_t ino;
    ex_off_t attr_size, md_size, seg_size;
    lio_exnode_exchange_t *exp;
    lio_exnode_t *ex, *cex;
    lio_segment_t *seg;
    int do_clone, exnode_retry;
    lio_fsck_repair_t ex_mode;
    ex_index = 2;
    state = 0;
    exnode_retry = 1;
    inode = (v_size[1] > 0) ? val[1] : NULL;
    old_ex = NULL;  //** What a replacement exnode is replacing

    srepair = exnode_mode & LIO_FSCK_SIZE_REPAIR;
    ex_mode = (srepair > 0) ? exnode_mode - LIO_FSCK_SIZE_REPAIR : exnode_mode;

    log_printf(15, "fname=%s vs[0]=%d vs[1]=%d vs[2]=%d\n", path, v_size[0], v_size[1], v_size[2]);

    //** Check the owner
    index = 0;
    vs = v_size[index];
    if (vs <= 0) { //** Missing owner
        switch (owner_mode) {
        case LIO_FSCK_MANUAL:
            state |= LIO_FSCK_MISSING_OWNER;
            log_printf(15, "fname=%s missing owner\n", path);
            break;
        case LIO_FSCK_PARENT:
            lio_os_path_split(path, &dir, &file);
            log_printf(15, "fname=%s parent=%s file=%s\n", path, dir, file);
            tbx_free(file);
            file = NULL;
            vs = -lc->max_attr;
            if (lio_realpath(lc, creds, dir, rpath) == 0) {  //** A symlink to it has its own owner
                lio_getattr(lc, creds, rpath, NULL, "system.owner", (void **)&file, &vs);
            }
            log_printf(15, "fname=%s parent=%s owner=%s\n", path, dir, file);
            if (vs > 0) {
                if (file) {
                    state |= _fsck_set_same(lc, creds, path, inode, "system.owner", NULL, file, LIO_FSCK_MISSING_OWNER);
                    tbx_free(file);
                }
            } else {
                state |= LIO_FSCK_MISSING_OWNER;
            }
            tbx_free(dir);
            break;
        case LIO_FSCK_DELETE:
            return(state | _fsck_remove(lc, creds, path, inode, ftype, LIO_FSCK_MISSING_OWNER));
            break;
        case LIO_FSCK_USER:
            state |= _fsck_set_same(lc, creds, path, inode, "system.owner", NULL, owner, LIO_FSCK_MISSING_OWNER);
            break;
        case LIO_FSCK_SIZE_REPAIR:
            log_printf(0, "ERROR: Got size_repair on the owner repair\n");
            break;
        }
    }

    //** Check the inode
    index = 1;
    vs = v_size[index];
    if (vs <= 0) { //** Missing inode
        switch (owner_mode) {
        case LIO_FSCK_MANUAL:
            state |= LIO_FSCK_MISSING_INODE;
            log_printf(15, "fname=%s missing owner\n", path);
            break;
        case LIO_FSCK_PARENT:
        case LIO_FSCK_USER:
            ino = 0;
            generate_ex_id(&ino);
            snprintf(new_inode, sizeof(new_inode),  XIDT, ino);
            err = _fsck_set_same(lc, creds, path, NULL, "system.inode", NULL, new_inode, LIO_FSCK_MISSING_INODE);
            if (err == 0) inode = new_inode;  //** The checks below need the one it has now
            state |= err;
            break;
        case LIO_FSCK_DELETE:
            return(state | _fsck_remove(lc, creds, path, inode, ftype, LIO_FSCK_MISSING_INODE));
            break;
        case LIO_FSCK_SIZE_REPAIR:
            log_printf(0, "ERROR: Got size_repair on the owner + inode repair\n");
            break;
        }
    }

    //** A symlink's exnode is the target's.  If the link to it is missing it's made again.  The link never gets one of
    //** its own, which would also make a size repair change the target's size through its link.
    if ((ftype & OS_OBJECT_SYMLINK_FLAG) && (v_size[ex_index] <= 0) && (ex_mode != LIO_FSCK_MANUAL) && (ex_mode != LIO_FSCK_DELETE)) {
        err = _fsck_relink(lc, creds, path, val, v_size);
        if (err) return(state | err);
    }

    //** Check if we have an exnode
    if ((ex_mode == LIO_FSCK_PARENT) && (v_size[ex_index] > 0)) old_ex = tbx_stk_strdup(val[ex_index]);  //** A failed parse frees it

exnode_again:
    do_clone = 0;
    index = 2;
    vs = v_size[index];
    if (vs <= 0) {
        switch (ex_mode) {
        case LIO_FSCK_MANUAL:
            state |= LIO_FSCK_MISSING_EXNODE;
            return(state);
            break;
        case LIO_FSCK_PARENT:
            if (ftype & OS_OBJECT_SYMLINK_FLAG) {  //** The target's doesn't parse.  That's for checking the target
                state |= LIO_FSCK_MISSING_EXNODE;
                if (old_ex) tbx_free(old_ex);
                return(state);
            }
            lio_os_path_split(path, &dir, &file);
            tbx_free(file);
            file = NULL;
            vs = -lc->max_attr;
            lio_getattr(lc, creds, dir, NULL, "system.exnode", (void **)&file, &vs);
            if (vs > 0) {
                val[index] = file;
                do_clone = 1;  //** flag we need to clone and store it
            } else {
                state |= LIO_FSCK_MISSING_EXNODE;
                tbx_free(dir);
                if (old_ex) tbx_free(old_ex);
                return(state);
            }
            tbx_free(dir);
            break;
        case LIO_FSCK_DELETE:
            return(state | _fsck_remove(lc, creds, path, inode, ftype, LIO_FSCK_MISSING_EXNODE));
            break;
        case LIO_FSCK_SIZE_REPAIR:
            log_printf(0, "ERROR: Got size_repair on the exnode repair\n");
            break;
        case LIO_FSCK_USER:
            log_printf(0, "ERROR: Got user_repair on the exnode repair\n");
            break;

        }
    }

    //** Make sure it's valid by loading it
    //** If this has a caching segment we need to disable it from being adding
    //** to the global cache table cause there could be multiple copies of the
    //** same segment being serialized/deserialized.
    //** Deserialize it
    exp = lio_exnode_exchange_text_parse(val[ex_index]);
    ex = lio_exnode_create();
    if (lio_exnode_deserialize(ex, exp, lc->ess_nocache) != 0) {
        log_printf(15, "ERROR parsing parent exnode path=%s\n", path);
        lio_exnode_destroy(ex);
        if (exp) {
            lio_exnode_exchange_destroy(exp);
        } else if (val[ex_index]) {  //** It didn't parse so we still have the text
            tbx_free(val[ex_index]);
        }
        val[ex_index] = NULL;

        //** See if we give it another pass, handling it like it's missing
        if (exnode_retry == 1) {
            exnode_retry = 0;
            v_size[ex_index] = 0;
            goto exnode_again;
        }

        state |= LIO_FSCK_MISSING_EXNODE;
        log_printf(15, "fname=%s state=%d\n", path, state);
        if (old_ex) tbx_free(old_ex);
        return(state);
    }
    exp->text.text = NULL;

    //** Execute the clone operation if needed
    if (do_clone == 1) {
        err = gop_sync_exec(lio_exnode_clone_gop(lc->tpc_unlimited, ex, lc->da, &cex, NULL, CLONE_STRUCTURE, lc->timeout));
        if (err != OP_STATE_SUCCESS) {
            log_printf(15, "ERROR cloning parent path=%s\n", path);
            state |= LIO_FSCK_MISSING_EXNODE;
            lio_exnode_destroy(cex);
            goto finished;
        }

        //** Serialize it for storage
        lio_exnode_serialize(cex, exp);
        err = _fsck_set_same(lc, creds, path, inode, "system.exnode", old_ex, exp->text.text, LIO_FSCK_MISSING_EXNODE);
        lio_exnode_destroy(ex);
        ex = cex;   //** WE use the clone for size checking
        if (err != 0) {
            state |= err;
            goto finished;
        }
    }

    if ((ftype & OS_OBJECT_DIR_FLAG) > 0) goto finished;  //** Nothing else to do if a directory

    //** Get the default view to use
    seg = lio_exnode_default_get(ex);
    if (seg == NULL) {
        state |= LIO_FSCK_MISSING_EXNODE;
        goto finished;
    }

    //** Verify the size
    //** Fetch the size stored in system.exnode.size
    index = 3;
    v = val[index];
    vs = v_size[index];
    attr_size = -1;  //** Also used if it isn't a number
    if (vs > 0) sscanf(v, XOT, &attr_size);

    //** Get the size from system.exnode.data
    index = 4;
    md_size = v_size[index];
    if (md_size < 0) md_size = 0;

    //** From the segment itself
    seg_size = segment_size(seg);

    if (srepair != LIO_FSCK_SIZE_REPAIR) {
        if (attr_size < 0) {
            state |= LIO_FSCK_MISSING_EXNODE_SIZE;
        }
        if (seg_size == 0) {  //** Stored as metadata
            if (attr_size != md_size) { //** Mismatch so store it
                state |= LIO_FSCK_SIZE_MISMATCH;
            }
        } else if (md_size == 0) {  //** Stored in the exnode
            if (attr_size != seg_size) { //** Mismatch so store it
                state |= LIO_FSCK_SIZE_MISMATCH;
            }
        } else {  //** Has both kinds of data, which a repair can't fix
            state |= LIO_FSCK_SIZE_MISMATCH;
        }
        goto finished;
    }

    //** If we made it here we're going to try and do a repair
    if (seg_size == 0) {  //** Stored as metadata
        if (attr_size != md_size) { //** Mismatch so store it
            state |= _fsck_set_size(lc, creds, path, md_size, (attr_size < 0) ? LIO_FSCK_MISSING_EXNODE_SIZE : LIO_FSCK_SIZE_MISMATCH);
        }
    } else if (md_size == 0) {  //** Stored in the exnode
        if (attr_size != seg_size) { //** Mismatch so store it
            state |= _fsck_set_size(lc, creds, path, seg_size, (attr_size < 0) ? LIO_FSCK_MISSING_EXNODE_SIZE : LIO_FSCK_SIZE_MISMATCH);
        }
    } else {  //** Got a size mismatvch and we don't handle those
        state |= LIO_FSCK_SIZE_MISMATCH;
    }


    //** Clean up
finished:
    if (old_ex) tbx_free(old_ex);
    lio_exnode_destroy(ex);
    lio_exnode_exchange_destroy(exp);

    log_printf(15, "fname=%s state=%d\n", path, state);

    return(state);
}


//***********************************************************************
// lio_fsck_gop - Inspects and optionally repairs the file
//***********************************************************************

gop_op_status_t lio_fsck_gop_fn(void *arg, int id)
{
    lio_fsck_check_t *op = (lio_fsck_check_t *)arg;
    int err, i;
    gop_op_status_t status;
    char *val[_n_fsck_keys];
    int v_size[_n_fsck_keys];
    log_printf(15, "fname=%s START\n", op->path);
    tbx_log_flush();

    if (op->ftype <= 0) { //** Bad Ftype so see if we can figure it out
        op->ftype = lio_exists(op->lc, op->creds, op->path);
    }

    if (op->ftype == 0) { //** No file
        status = gop_failure_status;
        status.error_code = LIO_FSCK_MISSING_FILE;
        return(status);
    }

    if (op->ftype & OS_OBJECT_BROKEN_LINK_FLAG) {  //** IF we have a broken symlink kick out
        info_printf(lio_ifd, 1, "Skipping broken symlink: %s\n", op->path);
        return(gop_success_status);
    }

    if (op->full == 0) {
        log_printf(15, "fname=%s getting attrs\n", op->path);
        tbx_log_flush();
        for (i=0; i<_n_fsck_keys; i++) {
            val[i] = NULL;
            v_size[i] = -op->lc->max_attr;
        }
        err = lio_get_multiple_attrs(op->lc, op->creds, op->path, NULL, _fsck_keys, (void **)&val, v_size, _n_fsck_keys, 0);
        if (err != OP_STATE_SUCCESS) {  //** A missing attribute isn't a failure, so we can't tell what the object has.  Leave it alone
            log_printf(1, "ERROR: Unable to get the attributes! fname=%s\n", op->path);
            notify_printf(op->lc->notify, 1, op->creds, "ERROR: lio_fsck_gop_fn - Unable to get the attributes so not checking the object! fname=%s\n", op->path);
            for (i=0; i<_n_fsck_keys; i++) if (val[i] != NULL) tbx_free(val[i]);
            status = gop_failure_status;
            status.error_code = LIO_FSCK_ERROR;
            return(status);
        }
        err = lio_fsck_check_object(op->lc, op->creds, op->path, op->ftype, op->owner_mode, op->owner, op->exnode_mode, val, v_size);
        for (i=0; i<_n_fsck_keys; i++) if (val[i] != NULL) tbx_free(val[i]);
    } else {
        err = lio_fsck_check_object(op->lc, op->creds, op->path, op->ftype, op->owner_mode, op->owner, op->exnode_mode, op->val, op->v_size);
    }

    log_printf(15, "fname=%s status=%d\n", op->path, err);
    status = gop_success_status;
    status.error_code = err;
    return(status);
}

//***********************************************************************
// lio_fsck_gop - Inspects and optionally repairs the file
//***********************************************************************

gop_op_generic_t *lio_fsck_gop(lio_config_t *lc, lio_creds_t *creds, char *fname, int ftype, int owner_mode, char *owner, int exnode_mode)
{
    lio_fsck_check_t *op;

    log_printf(15, "fname=%s START\n", fname);
    tbx_log_flush();

    tbx_type_malloc_clear(op, lio_fsck_check_t, 1);

    op->lc = lc;
    op->creds = creds;
    op->ftype = ftype;
    op->path = fname;
    op->owner_mode = owner_mode;
    op->owner = owner;
    op->exnode_mode = exnode_mode;

    return(gop_tp_op_new(lc->tpc_unlimited, NULL, lio_fsck_gop_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// lio_fsck_gop - Inspects and optionally repairs the file
//***********************************************************************

gop_op_generic_t *lio_fsck_gop_full(lio_config_t *lc, lio_creds_t *creds, char *fname, int ftype, int owner_mode, char *owner, int exnode_mode, char **val, int *v_size)
{
    lio_fsck_check_t *op;

    tbx_type_malloc(op, lio_fsck_check_t, 1);

    op->lc = lc;
    op->creds = creds;
    op->ftype = ftype;
    op->path = fname;
    op->owner_mode = owner_mode;
    op->owner = owner;
    op->exnode_mode = exnode_mode;
    op->val = val;
    op->v_size = v_size;
    op->full = 1;

    return(gop_tp_op_new(lc->tpc_unlimited, NULL, lio_fsck_gop_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// lio_next_fsck - Returns the next broken object
//***********************************************************************

int lio_next_fsck(lio_config_t *lc, lio_fsck_iter_t *oit, char **bad_fname, int *bad_atype)
{
    lio_fsck_iter_t *it = (lio_fsck_iter_t *)oit;
    int i, prefix_len, slot;
    lio_fsck_task_t *task;
    gop_op_generic_t *gop;
    gop_op_status_t status;

    if (it->firsttime == 1) {  //** First time through so fill up the tasks
        it->firsttime = 2;
        for (slot=0; slot< it->n; slot++) {
            task = &(it->task[slot]);
            task->ftype = os_next_object(it->lc->os, it->it, &(task->fname), &prefix_len);
            if (task->ftype <= 0) {  //** No more tasks
                if (task->ftype < 0) it->iter_failed = 1;
                it->firsttime = 3;  //** Don't ask the iterator again
                break;
            }
            log_printf(15, "fname=%s slot=%d\n", task->fname, slot);

            memcpy(task->val, it->val, _n_fsck_keys*sizeof(char *));
            memcpy(task->v_size, it->v_size, _n_fsck_keys*sizeof(int));

            gop = lio_fsck_gop_full(it->lc, it->creds, task->fname, task->ftype, it->owner_mode, it->owner, it->exnode_mode, task->val, task->v_size);
            gop_set_myid(gop, slot);
            gop_opque_add(it->q, gop);
        }
    }

    log_printf(15, "main loop start nque=%d\n", gop_opque_tasks_left(it->q));

    //** Start processing the results
    while ((gop = opque_waitany(it->q)) != NULL) {
        it->visited_count++;
        slot = gop_get_myid(gop);
        task = &(it->task[slot]);
        status = gop_get_status(gop);
        gop_free(gop, OP_DESTROY);
        *bad_atype = task->ftype;  //** Preserve the info before launching a new one
        *bad_fname = task->fname;
        log_printf(15, "fname=%s slot=%d state=%d\n", task->fname, slot, status.error_code);
        for (i=0; i<_n_fsck_keys; i++) {
            if (task->val[i] != NULL) tbx_free(task->val[i]);
        };

        if (it->firsttime == 2) {  //** Only go here if we hanve't finished iterating
            task->ftype = os_next_object(it->lc->os, it->it, &(task->fname), &prefix_len);
            if (task->ftype <= 0) {
                if (task->ftype < 0) it->iter_failed = 1;
                it->firsttime = 3;
            } else {
                memcpy(task->val, it->val, _n_fsck_keys*sizeof(char *));
                memcpy(task->v_size, it->v_size, _n_fsck_keys*sizeof(int));

                gop = lio_fsck_gop_full(it->lc, it->creds, task->fname, task->ftype, it->owner_mode, it->owner, it->exnode_mode, task->val, task->v_size);
                gop_set_myid(gop, slot);
                gop_opque_add(it->q, gop);
            }
        }

        log_printf(15, "fname=%s state=%d LIO_FSCK_GOOD=%d\n", *bad_fname, status.error_code, LIO_FSCK_GOOD);
        if (status.error_code != LIO_FSCK_GOOD) { //** Found one
            log_printf(15, "ERROR fname=%s state=%d\n", *bad_fname, status.error_code);
            return(status.error_code);
        }

        tbx_free(*bad_fname);  //** IF we made it here we can throw away the old fname
    }

    log_printf(15, "nothing left\n");
    *bad_atype = 0;
    *bad_fname = NULL;
    if (it->iter_failed) {  //** Report the failed listing once.  After that it's just finished.
        log_printf(1, "ERROR getting the next object so the scan is incomplete\n");
        it->iter_failed = 0;
        return(LIO_FSCK_ERROR);
    }
    return(LIO_FSCK_FINISHED);

}

//***********************************************************************
// lio_create_fsck_iter - Creates an FSCK iterator
//***********************************************************************

lio_fsck_iter_t *lio_create_fsck_iter(lio_config_t *lc, lio_creds_t *creds, char *path, int owner_mode, char *owner, int exnode_mode)
{
    lio_fsck_iter_t *it;
    int i;

    tbx_type_malloc_clear(it, lio_fsck_iter_t, 1);

    it->lc = lc;
    it->creds = creds;
    it->path = tbx_stk_strdup(path);
    it->owner_mode = owner_mode;
    it->owner = owner;
    it->exnode_mode = exnode_mode;

    it->regex = lio_os_path_glob2regex(it->path);

    for (i=0; i<_n_fsck_keys; i++) {
        it->v_size[i] = -lc->max_attr;
        it->val[i] = NULL;
    }

    it->it = os_create_object_iter_alist(it->lc->os, creds, it->regex, NULL, OS_OBJECT_ANY_FLAG, 10000, _fsck_keys, (void **)it->val, it->v_size, _n_fsck_keys);
    if (it->it == NULL) {
        log_printf(0, "ERROR: Failed with object_iter creation %s\n", path);
        lio_os_regex_table_destroy(it->regex);
        tbx_free(it->path);
        tbx_free(it);
        return(NULL);
    }

    it->n = lio_parallel_task_count;
    it->firsttime = 1;
    tbx_type_malloc_clear(it->task, lio_fsck_task_t, it->n);
    it->q = gop_opque_new();
    opque_start_execution(it->q);

    return((lio_fsck_iter_t *)it);
}

//***********************************************************************
// lio_destroy_fsck_iter - Creates an FSCK iterator
//***********************************************************************

void lio_destroy_fsck_iter(lio_config_t *lc, lio_fsck_iter_t *oit)
{
    lio_fsck_iter_t *it = (lio_fsck_iter_t *)oit;
    gop_op_generic_t *gop;
    lio_fsck_task_t *task;
    int i;

    //** The scan can be stopped early so clean up whatever is still being checked
    while ((gop = opque_waitany(it->q)) != NULL) {
        task = &(it->task[gop_get_myid(gop)]);
        gop_free(gop, OP_DESTROY);
        if (task->fname != NULL) tbx_free(task->fname);
        for (i=0; i<_n_fsck_keys; i++) {
            if (task->val[i] != NULL) tbx_free(task->val[i]);
        }
    }
    gop_opque_free(it->q, OP_DESTROY);

    os_destroy_object_iter(it->lc->os, it->it);

    lio_os_regex_table_destroy(it->regex);
    tbx_free(it->path);
    tbx_free(it->task);
    tbx_free(it);

    return;
}

//***********************************************************************
// lio_fsck_visited_count - Returns the number of files checked
//***********************************************************************

ex_off_t lio_fsck_visited_count(lio_config_t *lc, lio_fsck_iter_t *oit)
{
    lio_fsck_iter_t *it = (lio_fsck_iter_t *)oit;

    return(it->visited_count);
}

