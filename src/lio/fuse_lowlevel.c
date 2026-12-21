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

#include <strings.h>
#include <lio/lio.h>
#include <lio/lio_fuse.h>
#include <tbx/append_printf.h>
#include <tbx/type_malloc.h>
#include <tbx/varint.h>

#include "lio_fuse.h"
#include "misc_stats.h"

typedef struct {
    char *dentry;
    struct fuse_entry_param fe;
    int ftype;
} ll_dir_entry_t;

typedef struct {
    lio_fuse_t *lfs;
    lio_fs_dir_iter_t *fsit;
    tbx_stack_t *stack;
    int state;
    ex_id_t parent;
    char dirname[OS_PATH_MAX];
} ll_dir_iter_t;

lio_fuse_t *glfs = NULL;  //** Global LFS handle
#define _get_lfs_context() glfs

//********************************************************
// _ll_get_fuse_ug - Gets the UID/GID info
//********************************************************

lio_os_authz_local_t *_ll_get_fuse_ug(lio_fuse_t *lfs, lio_os_authz_local_t *ug, const struct fuse_ctx *fc)
{
    if (lfs->fs_checks_acls == 0) {
        ug->valid_guids = 0;  //** FIXME
        ug->uid = fc->uid; ug->gid[0] = fc->gid; ug->n_gid = 1;
    } else {
        lio_fs_fill_os_authz_local(lfs->fs, ug, fc->uid, fc->gid);
    }
    return(ug);
}

//********************************************************
//  ll_inode2path_from_os - Converts an inode to a path using the OS
//     The path should be allocated to OS_PATH_MAX
//     On success 0 is returned otherwise 1 if the inode can't be located
//********************************************************

int ll_inode2path_from_os(lio_fuse_t *lfs, ex_id_t inode_target, char *path, int *ftype_target)
{
    int err, v_size, i, len, n, nb, used, ftype, k;
    ex_id_t inode, parent;
    int64_t v;
    char attr[1024];
    char *blob, *de;

    log_printf(2, "START inode=" XIDT "\n", inode_target);

    //** We are going to look it up in binary format
    snprintf(attr, sizeof(attr), "os.inode.lookup.binary." XIDT, inode_target);
    v_size = -lfs->lc->max_attr;
    blob = NULL;
    err = lio_getattr(lfs->lc, lfs->lc->creds, "/", NULL, attr, (void **)&blob, &v_size);

    //** Kick out if nothing
    if (err != OP_STATE_SUCCESS) return(1);
    if (v_size == 0) { //** Nothing returned
        return(1);
    }

    //** We got a valid object so parse and update the iLUT
    used = tbx_zigzag_decode((uint8_t *)blob, v_size, &v); n = v;
    if ((used < 0) || (n < 1)) goto bad;  //** There's always at least the root

    ftype = 0;
    path[0] = '\0';
    k = 0;
    parent = 0;  //** This is the root inode who's parent is always 0
    for (i=0; i<n; i++) {
        inode = OS_INODE_MISSING;
        nb = tbx_zigzag_decode((uint8_t *)blob + used, v_size - used, (int64_t *)&inode);
        if (nb < 0) goto bad;
        used += nb;
        nb = tbx_zigzag_decode((uint8_t *)blob + used, v_size - used, &v); ftype = v;
        if (nb < 0) goto bad;
        used += nb;
        nb = tbx_zigzag_decode((uint8_t *)blob + used, v_size - used, &v); len = v;
        if (nb < 0) goto bad;
        used += nb;
        if ((v < 1) || (v > (v_size - used)) || (blob[used+v-1] != '\0')) goto bad;  //** The name includes the NULL
        de = blob + used;
        used += len;

        if (inode == OS_INODE_MISSING) { //** Uhoh this object is missing an inode so kick out with an error
            log_printf(0, "ERROR: MISSING_INODE! inode=" XIDT " parent=" XIDT " currrent path=%s de=%s\n", inode, parent, path, de);
            notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "ERROR: MISSING_INODE! inode=" XIDT " parent=" XIDT " currrent path=%s de=%s\n", inode, parent, path, de);
            tbx_free(blob);
            return(1);
        }
        os_inode_lut_put(lfs->ilut, 1, inode, parent, ftype, len-1, de);
        parent = inode;
        if (i > 0) tbx_append_printf(path, &k, OS_PATH_MAX, "/%s", de);
    }

    if (n == 1) sprintf(path, "/");

    log_printf(2, "END inode=" XIDT " path=%s\n", inode_target, path);

    if (blob) tbx_free(blob);

    *ftype_target = ftype;
    return(0);

bad:
    log_printf(0, "ERROR: Unable to parse the inode lookup! inode=" XIDT " v_size=%d\n", inode_target, v_size);
    if (blob) tbx_free(blob);
    return(1);
}

//********************************************************
//  ll_inode2path_from_ilut - Converts an inode to a path only used the iLUT
//     The path should be allocated to OS_PATH_MAX
//     On success 0 is returned otherwise 1 if the inode can't be located
//********************************************************

int ll_inode2path_from_ilut(lio_fuse_t *lfs, ex_id_t inode_target, char *path, int *ftype_target)
{
    char *dentry[OS_PATH_MAX];
    ex_id_t inode_curr, parent, prev;
    ex_id_t  inode_table[OS_PATH_MAX];
    int f, len, i, err, n_dirs;
    char *de;

    prev = -1;
    inode_curr = inode_target;
    i = 0;
    *ftype_target = 0;
    while ((err = os_inode_lut_get(lfs->ilut, 1, inode_curr, &parent, &f, &len, &de)) == 0) {
        if (*ftype_target == 0) *ftype_target = f;
        dentry[i] = de;
        inode_table[i] = inode_curr;  //** For help with debugginf
        prev = inode_curr;
        inode_curr = parent;
        i++;

        if (parent == 0) break;  //** We've reached the root directory
        if (i == OS_PATH_MAX-1) {  //** We have a loop so flag it
            fprintf(stderr, "ERROR: Hit recursion max! inode_target=" XIDT " curr_parent=" XIDT " cuff_ftype=%d curr_dentry=%s\n", inode_target, parent, f, de);
            break;
        }
    }

    n_dirs = i;

    if (err == 0) {
        //** We should always be recursing back to the root inode which is 1
        if (prev != 1) {
            log_printf(0, "ERROR: Failed to recurse to root!  inode_target=" XIDT " ndirs=%d\n", inode_target, n_dirs);
            notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "ERROR: ll_inode2path_from_ilut: Failed to recurse to root!  inode_target=" XIDT " ndirs=%d\n", inode_target, n_dirs);
            for (i=0; i<n_dirs; i++) {
                if (i == 16) {  //** A loop has 32k entries and they just repeat, so stop at the start of the chain
                    log_printf(0, "ERROR: ilut and %d more entries\n", n_dirs - i);
                    notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "ERROR: ilut and %d more entries\n", n_dirs - i);
                    break;
                }
                log_printf(0, "ERROR: ilut i=%d inode=" XIDT " de=%s\n", i, inode_table[i], dentry[i]);
                notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "ERROR: ilut i=%d inode=" XIDT " de=%s\n", i, inode_table[i], dentry[i]);
            }

            //** Fallback to getting it from the OS
            path[0] = '\0';
            err = ll_inode2path_from_os(lfs, inode_target, path, ftype_target);
            log_printf(0, "ERROR: fallback from OS: err=%d!  inode_target=" XIDT " path=%s\n", err, inode_target, path);
            notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "ERROR: fallback from OS: err=%d inode_target=" XIDT " path=%s\n", err, inode_target, path);
        } else {
            //** Got a valid set of inodes so convert it to a path
            os_inode_lookup2path(path, n_dirs, NULL, dentry);
        }
    }

    //** Cleanup up the dentry
    for (i=0; i<n_dirs; i++) {
        if (dentry[i]) tbx_free(dentry[i]);
    }

    return(err);
}

//********************************************************
// ll_inode2path - Converts the inode to a path
//    On error -ENOENT is returned otrherwise 0 is returned
//    signifying a match. *foce_os is updated if the match came from cache instead of the OS
//********************************************************

int ll_inode2path(lio_fuse_t *lfs, ex_id_t ino, char *fname, int *ftype, int *force_os)
{
    if (*force_os) {
        if (ll_inode2path_from_os(lfs, ino, fname, ftype) != 0) {
            return(-ENOENT);
        }
    } else if (ll_inode2path_from_ilut(lfs, ino, fname, ftype) != 0) {
        *force_os = 1;
        if (ll_inode2path_from_os(lfs, ino, fname, ftype) != 0) {
            return(-ENOENT);
        }
    }

    return(0);  //** Match from cache
}

//********************************************************
// ll_new_object_prep - Makes the path for the name in the parent directory
//    If verify is set and the parent's path came from the iLUT it's checked with the LServer, since the iLUT
//    still has the old path if another client renamed the directory.  Then *force_os is set since the path
//    can't be stale.  Returns 0 on success and 1 if the parent can't be found.
//********************************************************

int ll_new_object_prep(lio_fuse_t *lfs, fuse_ino_t parent, const char *name, char *path, int *force_os, int verify)
{
    int len, ftype;

    //** See if we have a valid parent.  If it's not in the iLUT ll_inode2path() already tries the LServer
retry:
    if (ll_inode2path(lfs, parent, path, &ftype, force_os) != 0) return(1);
    if ((verify) && (*force_os == 0) && (parent != FUSE_ROOT_ID)) {
        *force_os = 1;
        if (ll_inode2path_from_os(lfs, parent, path, &ftype) != 0) return(1);
    }

    //** We do so now add the dentry
    len = strlen(path);
    if ((len == 1) && (path[0] == '/')) {
        snprintf(path+len, OS_PATH_MAX-len, "%s", name);
        if (parent != 1) {
            log_printf(0, "ERROR: Got a root prefix but parent=" XIDT " is NOT root name=%s force_os=%d\n", parent, name, *force_os);
            notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "ERROR: Got a root prefix but parent=" XIDT " is NOT root name=%s force_os=%d\n", parent, name, *force_os);
            if (*force_os == 0) {
                *force_os = 1;
                goto retry;
            }
        }
    } else {
        snprintf(path+len, OS_PATH_MAX-len, "/%s", name);
    }
    return(0);
}

//********************************************************
// ll_inode2path_dentry - Uses the iLUT dentry table for the lookup
//   and returns the path along with the child inode.  The parent's path is checked with the LServer
//   if it came from the iLUT.
//********************************************************

int ll_inode2path_dentry(lio_fuse_t *lfs, lio_os_authz_local_t *ug, fuse_ino_t parent, const char *name, char *path, ex_id_t *inode, int *ftype, int *force_os)
{
    struct fuse_entry_param fe;
    int err, len;
    ex_id_t pinode;

    //** See if the object already exists
    if (os_inode_lut_dentry_get(lfs->ilut, 1, parent, name, inode, &pinode, ftype, &len, NULL) == 0) {
        return(ll_new_object_prep(lfs, parent, name, path, force_os, 1));  //** It does so make the path using the dentry in case of hardlinks
    }

    //** No internal match so do the fallback
    if (ll_new_object_prep(lfs, parent, name, path, force_os, 1) != 0) return(1);

    //** Do the FS stat call
    err = lio_fs_stat_full(lfs->fs, ug, path, &(fe.attr), ftype, NULL, 1, lfs->no_cache_stat_if_file);
    if (err != 0) return(1);  //** No matching entry

    if (fe.attr.st_ino == OS_INODE_MISSING) { //** Uhoh this object is missing an inode so kick out with an error
        log_printf(0, "ERROR: MISSING_INODE! inode=" XIDT " path=%s\n", fe.attr.st_ino, path);
        notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "ERROR: MISSING_INODE! inode=" XIDT " path=%s\n", fe.attr.st_ino, path);
        return(1);
    }

    //** Add the inode
    os_inode_lut_put(lfs->ilut, 1, fe.attr.st_ino, parent, *ftype, strlen(name), name);  //**FIXME  name could be fifferent for hardlinks

    *inode = fe.attr.st_ino;
    return(0);
}

//********************************************************
// ll_fs_stat - Does a stat for returning to the kernel
//********************************************************

int ll_fs_stat(lio_fuse_t *lfs, lio_os_authz_local_t *ug, const char *path, struct stat *sbuf, int *ftype)
{
    char *flink;
    int err;

    flink = NULL;
    err = lio_fs_stat_full(lfs->fs, ug, path, sbuf, ftype, &flink, 1, lfs->no_cache_stat_if_file);
    if (err == 0) lfs_symlink_size_update(lfs, sbuf, flink);

    return(err);
}

//********************************************************
// ll_inode2path_checked - Same as ll_inode2path() but if the path came from the iLUT the object there has to be
//    the inode.  The iLUT still has the old path if another client renamed a directory above it, and the old
//    path could now be something else.  If it's not the inode the path comes from the LServer.
//********************************************************

int ll_inode2path_checked(lio_fuse_t *lfs, ex_id_t ino, char *fname, int *ftype, int *force_os)
{
    struct stat sbuf;
    int err, ft;

    err = ll_inode2path(lfs, ino, fname, ftype, force_os);
    if ((err != 0) || (*force_os != 0) || (ino == FUSE_ROOT_ID)) return(err);

    if ((ll_fs_stat(lfs, NULL, fname, &sbuf, &ft) == 0) && ((ex_id_t)sbuf.st_ino == ino)) return(0);

    *force_os = 1;
    return((ll_inode2path_from_os(lfs, ino, fname, ftype) == 0) ? 0 : -ENOENT);
}

//********************************************************
// ll_object_reply_entry - Adds the object to inode LUT and does he reply
//    If verify_parent is set and the object's there the parent's path is checked with the LServer, since it came
//    from the iLUT and could be stale.  If it's changed the object is looked up again using the LServer's path.
//********************************************************

void ll_object_reply_entry(lio_fuse_t *lfs, fuse_req_t req, fuse_ino_t parent, const char *name, const char *path, int retry, int verify_parent)
{
    lio_os_authz_local_t ug;
    struct fuse_entry_param fe;
    ex_id_t hparent = 0;
    int err, len, ftype, hftype, hlen, force_os, loop;
    char fname[OS_PATH_MAX];
    char vpath[OS_PATH_MAX];
    char *hde;

    loop = 0;
retry:

    //** Do the FS stat call
    ftype = 0;
    err = ll_fs_stat(lfs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), path, &(fe.attr), &ftype);
    if (err != 0) {  //** We may have a stale entry so try again but go direct to the LServer
        if ((retry == 0) || (ll_inode2path_from_os(lfs, parent, fname, &ftype) != 0)) {
            _lfs_hint_release(lfs, &ug);
            fuse_reply_err(req, -err);
            return;
        }

        //** Add the dentry
        len = strlen(fname);
        snprintf(fname+len, OS_PATH_MAX-len, "/%s", name);
        _lfs_hint_release(lfs, &ug);  //** The stat gets its own
        err = ll_fs_stat(lfs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), fname, &(fe.attr), &ftype);
    }
    _lfs_hint_release(lfs, &ug);
    if (err != 0) {
        fuse_reply_err(req, -err);
        return;
    }

    if ((verify_parent) && (parent != FUSE_ROOT_ID)) {  //** Make sure the parent's path is still the parent's
        verify_parent = 0;
        if (ll_inode2path_from_os(lfs, parent, vpath, &hftype) != 0) {
            fuse_reply_err(req, ENOENT);
            return;
        }
        len = strlen(vpath);
        snprintf(vpath+len, OS_PATH_MAX-len, "/%s", name);
        if (strcmp(vpath, path) != 0) {  //** Another client moved it so look it up again where it is now
            path = vpath;
            goto retry;
        }
    }

    //** If  we have a hardlink sanity check the preferred dentry still exists
    if (ftype & OS_OBJECT_HARDLINK_FLAG) {
        force_os = 0;
        if (ll_inode2path(lfs, fe.attr.st_ino, fname, &hftype, &force_os) == 0) {  //** This generates the primary hardlink path
            if (lio_fs_exists(lfs->fs, fname) != 0) goto hl_exists;
        }

        log_printf(1, "CHECKING primary HARDLINK inode=" XIDT " parent=" XIDT " fname=%s\n", fe.attr.st_ino, hparent,fname);

        //** If we made it here something is not right so remove the dentry
        if (os_inode_lut_get(lfs->ilut, 1, fe.attr.st_ino, &hparent, &hftype, &hlen, &hde) == 0) { //** Get the inode record
            log_printf(1, "REMOVING primary HARDLINK hparent=" XIDT " hde=%s fname=%s\n", hparent, hde, fname);
            os_inode_lut_dentry_del(lfs->ilut, 1, hparent, hde);
            if (hde) tbx_free(hde);
        }
    }

hl_exists:  //** We've done any cleanup needed so continue as normal

    if (fe.attr.st_ino == OS_INODE_MISSING) { //** Uhoh this object is missing an inode so kick out with an error
        log_printf(0, "ERROR:B MISSING_INODE! inode=" XIDT " path=%s loop=%d\n", fe.attr.st_ino, path, loop);
        notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "ERROR:B MISSING_INODE! inode=" XIDT " path=%s retry=%d retry_wait=" TT "us\n", fe.attr.st_ino, path, loop, lfs->ll_stat_retry_wait);
        if (loop == 0) { //** We're going to try 1 more time in hopes the LServer is just busy
            loop++;
            apr_sleep(lfs->ll_stat_retry_wait);
            goto retry;
        }
        fuse_reply_err(req, EREMOTEIO);
        return;
    }

    //** Add the inode
    os_inode_lut_put(lfs->ilut, 1, fe.attr.st_ino, parent, ftype, strlen(name), name);

    //** Form the reply
    fe.ino = fe.attr.st_ino;
    fe.generation = 0;
    fe.attr_timeout = lfs->ll_stat_timeout;
    fe.entry_timeout = lfs->ll_entry_timeout;
    fuse_reply_entry(req, &fe);
}

//********************************************************
// ll_lookup - FUSE lowlevel lookup inode routine
//********************************************************

void ll_lookup(fuse_req_t req, fuse_ino_t parent, const char *name)
{
    lio_fuse_t *lfs = _get_lfs_context();
    char path[OS_PATH_MAX];
    lio_os_authz_local_t ug;
    struct fuse_entry_param fe;
    int err, ftype, force_os;
    char *ptr;

    force_os = 0;

    //** See if we have a valid parent
    if ((strcmp(".", name) == 0) || (strcmp("..", name) == 0)) goto direct_lookup;

    if (ll_new_object_prep(lfs, parent, name, path, &force_os, 0) != 0) {  //** Only a name that's found has its parent checked
        notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "WARN-LOOKUP: failed ll_new_object_prep parent=" XIDT " name=%s err=ENOENT force_os=%d\n", parent, name, force_os);
        fuse_reply_err(req, ENOENT);
        return;
    }

    ll_object_reply_entry(lfs, req, parent, name, path, 0, (force_os == 0) ? 1 : 0);
    return;

    if (parent != FUSE_ROOT_ID) force_os = 1;  //** These are rare so always get the path from the LServer in case the iLUT is stale
direct_lookup:
    //** If we made it here we are doing a direct lookup so we need to get the path and then split it
    err = ll_inode2path(lfs, parent, path, &ftype, &force_os);
    if (err != 0) {
        if (force_os == 0) { force_os = 1; goto direct_lookup; };  //** Retry using the LServer
        notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "WARN-LOOKUP: missing parent=" XIDT " name=%s err=%d\n", parent, name, err);
        fuse_reply_err(req, ENOENT);
        return;
    }

    if (strcmp("..", name) == 0) { //** Looking up the directories parent's so peel off the last entry
        ptr = rindex(path, '/');
        if (!ptr) {  //** If not found throw an error
            notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "WARN-LOOKUP: failed rindex search path=%s parent=" XIDT " name=%s err=ENOENT\n", path, parent, name);
            fuse_reply_err(req, ENOENT);
            return;
        }

        if (ptr == path) ptr++;  //** The parent's the root directory so keep the "/"
        *ptr = '\0';
    }

    //** Do the FS stat call
    err = ll_fs_stat(lfs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), path, &(fe.attr), &ftype);
    _lfs_hint_release(lfs, &ug);
    if (err != 0) {
        if (force_os == 0) { force_os = 1; goto direct_lookup; };
        notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "WARN-LOOKUP: missing parent=" XIDT " name=%s stat_err=%d\n", parent, name, -err);
        fuse_reply_err(req, -err);
        return;
    }

    //** Form the reply
    fe.ino = fe.attr.st_ino;
    fe.generation = 0;
    fe.attr_timeout = lfs->ll_stat_timeout;
    fe.entry_timeout = lfs->ll_entry_timeout;
    fuse_reply_entry(req, &fe);
}

//********************************************************
// ll_forget - Does nothing since the LServer tracks all inodes
//********************************************************

void ll_forget(fuse_req_t req, fuse_ino_t ino, uint64_t nlookup)
{
    fuse_reply_none(req);
}

//********************************************************
// ll_forget - Does nothing since the LServer tracks all inodes
//********************************************************

void ll_forget_multi(fuse_req_t req, size_t count, struct fuse_forget_data *forgets)
{
    fuse_reply_none(req);
}

//********************************************************
// ll_stat - FUSE lowlevel stat inode routine
//********************************************************

void ll_stat(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_fd_t *fd = (fi) ? (lio_fd_t *)fi->fh : NULL;
    int ftype, err;
    struct stat sbuf;
    char path[OS_PATH_MAX];
    lio_os_authz_local_t ug;
    int force_os = 0;

    //** If it's open then use the file's current name
    if (fd) {
        err = lio_fs_fstat(lfs->fs, fd, &sbuf);
        if (err != 0) force_os = 1;   //** Another client could have moved it so get the path from the LServer
    } else {
        err = lio_fs_stat_open_inode(lfs->fs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), ino, &sbuf, lfs->no_cache_stat_if_file);
        _lfs_hint_release(lfs, &ug);
    }

    if (err != 0) { //** Got to do an inode lookup
        //** See if we have a valid inode
retry:
        if ((ll_inode2path(lfs, ino, path, &ftype, &force_os) != 0) && (force_os == 1)) {
            fuse_reply_err(req, ENOENT);
            return;
        }

        //** Do the FS stat call
        err = ll_fs_stat(lfs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), path, &sbuf, &ftype);
        _lfs_hint_release(lfs, &ug);
        if ((err == 0) && (sbuf.st_ino != ino) && (ino != FUSE_ROOT_ID)) err = -ENOENT;  //** The path is being used by something else now
        if (err != 0) {
            if (force_os == 0) { force_os = 1; goto retry; }
            fuse_reply_err(req, -err);
            return;
        }
    }

    fuse_reply_attr(req, &sbuf, lfs->ll_stat_timeout);
}

//*****************************************************************
// ll_setattr Set file attributes
// NOTE: Setting the modify time is only done if ll_enable_set_times is on.  The access time isn't kept.
//*****************************************************************

void ll_setattr(fuse_req_t req, fuse_ino_t ino, struct stat *attr, int to_set, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_fd_t *fd = (fi) ? (lio_fd_t *)fi->fh : NULL;
    char path[OS_PATH_MAX];
    char *fname;
    lio_os_authz_local_t ug;
    uid_t uid;
    gid_t gid;
    struct stat sbuf;
    struct timespec tv[2];
    int err, ftype;
    int force_os = 0;

    if (fd) {
        fname = fd->fh->fname;
        if (to_set & (FUSE_SET_ATTR_MODE | FUSE_SET_ATTR_UID | FUSE_SET_ATTR_GID)) {  //** These go by name so make sure it's still this file
            if ((ll_fs_stat(lfs, NULL, fname, &sbuf, &ftype) != 0) || ((ex_id_t)sbuf.st_ino != fd->fh->ino)) {
                if (ll_inode2path_from_os(lfs, fd->fh->ino, path, &ftype) != 0) {
                    fuse_reply_err(req, ENOENT);
                    return;
                }
                fname = path;
            }
        }
    } else {
        //** See if we have a valid inode
retry:
        if ((ll_inode2path_checked(lfs, ino, path, &ftype, &force_os) != 0) && (force_os == 1)) {
            fuse_reply_err(req, ENOENT);
            return;
        }
        fname = path;
    }

    _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req));

    if (to_set & FUSE_SET_ATTR_MODE) {
        err = lio_fs_chmod(lfs->fs, &ug, fname, attr->st_mode);
        if (err) goto oops;
    }

	if (to_set & (FUSE_SET_ATTR_UID | FUSE_SET_ATTR_GID)) {
        uid = (to_set & FUSE_SET_ATTR_UID) ? attr->st_uid : (uid_t) -1;
        gid = (to_set & FUSE_SET_ATTR_GID) ? attr->st_gid : (gid_t) -1;
        err = lio_fs_chown(lfs->fs, &ug, fname, uid, gid);
        if (err) goto oops;
	}

	if (to_set & FUSE_SET_ATTR_SIZE) {
        err = (fd) ? lio_fs_ftruncate(lfs->fs, fd, attr->st_size) : lio_fs_truncate(lfs->fs, &ug, fname, attr->st_size);
        if (err) goto oops;
	}

    if ((lfs->ll_enable_set_times) && (to_set & (FUSE_SET_ATTR_MTIME|FUSE_SET_ATTR_MTIME_NOW))) {
        tv[0].tv_sec = 0;
        tv[0].tv_nsec = UTIME_OMIT;
        if (to_set & FUSE_SET_ATTR_MTIME_NOW) {
            tv[1].tv_sec = 0;
            tv[1].tv_nsec = UTIME_NOW;
        } else {
            tv[1] = attr->st_mtim;
        }
        err = (fd) ? lio_fs_futimens(lfs->fs, &ug, fd, tv) : lio_fs_utimens(lfs->fs, &ug, fname, tv);
        if (err) goto oops;
    }

    err = (fd) ? lio_fs_fstat(lfs->fs, fd, &sbuf) : ll_fs_stat(lfs, &ug, fname, &sbuf, &ftype);
    if ((err != 0) && (fd)) {  //** Another client could have renamed it so stat where the LServer says it is now, like ll_stat()
        if (ll_inode2path_from_os(lfs, fd->fh->ino, path, &ftype) == 0) err = ll_fs_stat(lfs, &ug, path, &sbuf, &ftype);
    }
    if (err != 0) goto oops;

    _lfs_hint_release(lfs, &ug);
    fuse_reply_attr(req, &sbuf, lfs->ll_stat_timeout);
    return;

oops:
    _lfs_hint_release(lfs, &ug);
    if ((fd == NULL) && (force_os == 0)) { force_os = 1; goto retry; }  //** The path could be stale.  An open file's isn't
    fuse_reply_err(req, -err);
}


//*****************************************************************
// ll_listxattr - Lists the extended attributes
//    These are currently defined as the user.* attributes
//*****************************************************************

void ll_listxattr(fuse_req_t req, fuse_ino_t ino,  size_t size)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_os_authz_local_t ug;
    char fname[OS_PATH_MAX];
    char tmpbuf[32*1024];
    char *buf;
    int err, ftype;
    int force_os = 0;

    //** See if we have a valid inode
retry:
    if ((ll_inode2path_checked(lfs, ino, fname, &ftype, &force_os) != 0) && (force_os == 1)) {
        fuse_reply_err(req, ENOENT);
        return;
    }

    //** Adjust the buffer
    buf = tmpbuf;
    if (size > sizeof(tmpbuf)) {
        tbx_type_malloc(buf, char, size);
        TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FLL_LISTXATTR].submitted);
    }

    err = lio_fs_listxattr(lfs->fs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), fname, buf, size);
    _lfs_hint_release(lfs, &ug);

    if (err < 0) {  //** On error err is negative
        if (buf != tmpbuf) {
            tbx_free(buf);
            TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FLL_LISTXATTR].finished);
        }
        if ((force_os == 0) && (err != -ERANGE)) { force_os = 1; goto retry; }
        fuse_reply_err(req, -err);
        return;
    }

    //** On success err is the number of bytes in the list
    if (size == 0) {
        fuse_reply_xattr(req, err);
    } else if ((int)size >= err) {
        fuse_reply_buf(req, buf, err);
    } else {
        fuse_reply_err(req, ERANGE);
    }

    if (buf != tmpbuf) {
        tbx_free(buf);
        TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FLL_LISTXATTR].finished);
    }
}


//*****************************************************************
// ll_reply_xattr_text - Replies to a getxattr with text that's len bytes, like getxattr() does: the size if size is 0,
//    ERANGE if it doesn't fit, and otherwise the text
//*****************************************************************

static void ll_reply_xattr_text(fuse_req_t req, const char *buf, int len, size_t size)
{
    if (size == 0) {
        fuse_reply_xattr(req, len);
    } else if ((size_t)len > size) {
        fuse_reply_err(req, ERANGE);
    } else {
        fuse_reply_buf(req, buf, len);
    }
}

//*****************************************************************
// _ll_inode_lookup_text - Takes the inode info and forms the return string
//*****************************************************************

int _ll_inode_lookup_text(char *buf, int bufsize, int n, char **dentry, ex_id_t *inode, int *ftype)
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

//*****************************************************************
// ll_inode_lut_get - Does an internal iLUT lookup of the inode
//*****************************************************************

void ll_inode_lut_get(lio_fuse_t *lfs, fuse_req_t req, fuse_ino_t ino, const char *name, size_t size)
{
    char *dentry[OS_PATH_MAX];
    ex_id_t inode_curr, parent, inode_target;
    ex_id_t  inode_table[OS_PATH_MAX];
    int f, len, i, err, n_dirs;
    int ftype[OS_PATH_MAX];
    char *de;
    char buf[64*1024];

    inode_target = 0;
    sscanf(name, XIDT, &inode_target);

    //** Verify we have an ilut
    if (lfs->ilut == NULL) {
        fuse_reply_err(req, ENODATA);
        return;
    }

    inode_curr = inode_target;
    i = 0;
    while ((err = os_inode_lut_get(lfs->ilut, 1, inode_curr, &parent, &f, &len, &de)) == 0) {
        dentry[i] = de;
        inode_table[i] = inode_curr;
        ftype[i] =f;
        inode_curr = parent;
        i++;

        if (parent == 0) break;  //** We've reached the root directory
        if (i == OS_PATH_MAX-1) {  //** We have a loop so flag it
            fprintf(stderr, "ERROR: Hit recursion max! inode_target=" XIDT " curr_parent=" XIDT " cuff_ftype=%d curr_dentry=%s\n", inode_target, parent, f, de);
            break;
        }
    }

    n_dirs = i;

    //** Kick out if not found
    if (err != 0) {
        fuse_reply_err(req, ENODATA);
        for (i=0; i<n_dirs; i++) if (dentry[i]) tbx_free(dentry[i]);
        return;
    }

    //** Now form the return string
    len = _ll_inode_lookup_text(buf, sizeof(buf), n_dirs, dentry, inode_table, ftype);

    ll_reply_xattr_text(req, buf, len, size);
    return;
}

//*****************************************************************
// ll_inode_os_get - Gets the path info from the OS
//*****************************************************************

void ll_inode_os_get(lio_fuse_t *lfs, fuse_req_t req, fuse_ino_t ino, const char *name, size_t size)
{
    ex_id_t inode_target;
    int ftype, force_os, err, len;
    char fname[OS_PATH_MAX];

    inode_target = 0;
    sscanf(name, XIDT, &inode_target);

    force_os = 1;
    fname[0] = 0;
    err = ll_inode2path(lfs, inode_target, fname, &ftype, &force_os);
    if (err) {
        fuse_reply_err(req, ENODATA);
        return;
    }

    len = strlen(fname);
    if (len >= OS_PATH_MAX-1) len = OS_PATH_MAX-2;  //** Room for the newline
    fname[len] = '\n'; fname[len+1]=0;
    ll_reply_xattr_text(req, fname, len+1, size);
    return;
}

//*****************************************************************
// ll_inode_del_get - Deletes the inode from the ILUT
//*****************************************************************

void ll_inode_del_get(lio_fuse_t *lfs, fuse_req_t req, fuse_ino_t ino, const char *name, size_t size)
{
    ex_id_t inode_target;

    inode_target = 0;
    sscanf(name, XIDT, &inode_target);
    os_inode_lut_del(lfs->ilut, 1, inode_target);

    fuse_reply_err(req, ENODATA);
    return;
}

//*****************************************************************
// ll_getxattr - Rerturns an extended attribute
//*****************************************************************

void ll_getxattr(fuse_req_t req, fuse_ino_t ino, const char *name, size_t size)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_os_authz_local_t ug;
    char fname[OS_PATH_MAX];
    char tmpbuf[32*1024];
    char *buf;
    int err, ftype;
    int force_os = 0;

    //** See if we have a special xattr we directly parse.  They give any inode's path, using the mount's own creds,
    //** so only root and the user running the mount can use them
    if (strncmp("lfs.inode.", name, 10) == 0) {
        if ((fuse_req_ctx(req)->uid != 0) && (fuse_req_ctx(req)->uid != getuid())) {
            fuse_reply_err(req, EPERM);
            return;
        }
        if (strncmp("lut.", name + 10, 4) == 0) {
            ll_inode_lut_get(lfs, req, ino, name + 14, size);
            return;
        } else if (strncmp("os.", name + 10, 3) == 0) {
            ll_inode_os_get(lfs, req, ino, name + 13, size);
            return;
        } else if (strncmp("del.", name + 10, 4) == 0) {
            ll_inode_del_get(lfs, req, ino, name + 14, size);
            return;
        }
    }

    //** See if we have a valid inode
retry:
    if ((ll_inode2path_checked(lfs, ino, fname, &ftype, &force_os) != 0) && (force_os == 1)) {
        fuse_reply_err(req, ENOENT);
        return;
    }

    //** Adjust the buffer
    buf = tmpbuf;
    if (size > sizeof(tmpbuf)) {
        tbx_type_malloc(buf, char, size);
    }
    err = lio_fs_getxattr(lfs->fs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), fname, name, buf, size);
    _lfs_hint_release(lfs, &ug);

    if (err < 0) {  //** On error err is negative
        if (buf != tmpbuf) tbx_free(buf);
        if ((err != -ENODATA) && (err != -ERANGE)) {  //** No need to rety if the data is missing or the buffer's too small
            if (force_os == 0) { force_os = 1; goto retry; }
        }
        fuse_reply_err(req, -err);
        return;
    }

    //** On success err is the number of bytes in the list
    if (size == 0) {
        fuse_reply_xattr(req, err);
    } else if ((int)size >= err) {
        fuse_reply_buf(req, buf, err);
    } else {
        fuse_reply_err(req, ERANGE);
    }

    if (buf != tmpbuf) tbx_free(buf);
}

//*****************************************************************
// ll_setxattr - Sets an xattr
//*****************************************************************

void ll_setxattr(fuse_req_t req, fuse_ino_t ino, const char *name, const char *value, size_t size, int flags)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_os_authz_local_t ug;
    char fname[OS_PATH_MAX];
    int err, ftype;
    int force_os = 0;

    //** See if we have a valid inode
retry:
    if ((ll_inode2path_checked(lfs, ino, fname, &ftype, &force_os) != 0) && (force_os == 1)) {
        fuse_reply_err(req, ENOENT);
        return;
    }

    err = lio_fs_setxattr(lfs->fs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), fname, name, value, size, flags);
    _lfs_hint_release(lfs, &ug);

    if ((err != 0) && (force_os == 0)) { force_os = 1; goto retry; }  //** The path could be stale so try the LServer's

    fuse_reply_err(req, -err);
}

//*****************************************************************
// ll_removexattr - Removes the xattr
//*****************************************************************

void ll_removexattr(fuse_req_t req, fuse_ino_t ino, const char *name)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_os_authz_local_t ug;
    char fname[OS_PATH_MAX];
    int err, ftype;
    int force_os = 0;

    //** See if we have a valid inode
retry:
    if ((ll_inode2path_checked(lfs, ino, fname, &ftype, &force_os) != 0) && (force_os == 1)) {
        fuse_reply_err(req, ENOENT);
        return;
    }

    err = lio_fs_removexattr(lfs->fs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), fname, name);
    _lfs_hint_release(lfs, &ug);

    if ((err != 0) && (force_os == 0)) { force_os = 1; goto retry; }  //** The path could be stale so try the LServer's

    fuse_reply_err(req, -err); //** fuse_reply_err expects a positive error
}

//*****************************************************************
// ll_opendir - Opens the directory for reading
//*****************************************************************

void ll_opendir(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_os_authz_local_t ug;
    ll_dir_iter_t *dit;
    char fname[OS_PATH_MAX];
    int ftype;
    int force_os = 0;

    //** See if we have a valid inode
retry:
    if ((ll_inode2path_checked(lfs, ino, fname, &ftype, &force_os) != 0) && (force_os == 1)) {
        fuse_reply_err(req, ENOENT);
        return;
    }

    tbx_type_malloc_clear(dit, ll_dir_iter_t, 1);
    dit->lfs = lfs;
    dit->parent = ino;

    //** Keep our base path in case we have do do a manual stat call due to a missing inode
    strncpy(dit->dirname, fname, OS_PATH_MAX);
    dit->dirname[OS_PATH_MAX-1] = '\0';

    dit->fsit = lio_fs_opendir(lfs->fs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), fname, 1);
    _lfs_hint_release(lfs, &ug);

    if (dit->fsit == NULL) {
        tbx_free(dit);
        if (force_os == 0) { force_os = 1; goto retry; }
        fuse_reply_err(req, (lio_fs_exists(lfs->fs, fname) > 0) ? EACCES : ENOENT);  //** It's there so we can't read it
        return;
    }

    dit->stack = tbx_stack_new();
    dit->state = 0;

    //** Compose our reply
    fi->fh = (uint64_t)dit;
    fuse_reply_open(req, fi);
}

//*****************************************************************
// ll_releasedir - Closes an open directory
//*****************************************************************

void ll_releasedir(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info *fi)
{
    ll_dir_iter_t *dit = (ll_dir_iter_t *)fi->fh;
    ll_dir_entry_t *de;

    if (dit == NULL) {
        fuse_reply_err(req, EBADF);
        return;
    }

    if (dit->stack) {
        //** Cyle through releasing all the entries
        while ((de = (ll_dir_entry_t *)tbx_stack_pop(dit->stack)) != NULL) {
            log_printf(15, "fname=%s\n", de->dentry);
            if (de->dentry) tbx_free(de->dentry);
            tbx_free(de);
        }

        tbx_stack_free(dit->stack, 0);
    }

    if (dit->fsit) lio_fs_closedir(dit->fsit);
    tbx_free(dit);

    fuse_reply_err(req, 0);
}

//*****************************************************************
// ll_readdirplus - Adds dentries to the buffer
//*****************************************************************

void ll_readdirplus(fuse_req_t req, fuse_ino_t ino, size_t size, off_t off, struct fuse_file_info *fi)
{
    ll_dir_iter_t *dit = (ll_dir_iter_t *)fi->fh;
    lio_fuse_t *lfs = _get_lfs_context();
    ll_dir_entry_t *de;
    char *flink;
    int n, i, err, ftype;
    struct stat stbuf;
    int bleft, bused, be, bmax;
    char buf[1024*1024];
    char fname[OS_PATH_MAX];
    lio_os_authz_local_t ug;

    if (dit == NULL) {
        fuse_reply_err(req, EBADF);
        return;
    }

    off++;  //** This is the *next* slot to get where the stack top is off=1
    bmax = (size > sizeof(buf)) ? sizeof(buf) : size;
    bused = 0; bleft = bmax;

    memset(&stbuf, 0, sizeof(stbuf));
    n = tbx_stack_count(dit->stack);
    tbx_stack_move_to_bottom(dit->stack);  //** Go from the bottom up.
    if (n>=off) { //** Rewind
        for (i=n; i>off; i--) tbx_stack_move_up(dit->stack);

        de = tbx_stack_get_current_data(dit->stack);
        while (de != NULL) {
            log_printf(2, "dname=%s off=" XOT "\n", de->dentry, off);
            be = fuse_add_direntry_plus(req, buf + bused, bleft, de->dentry, &(de->fe), off);
            if (be > bleft) {
                fuse_reply_buf(req, buf, bused);
                bused = 0; bleft = bmax; be = 0;
                return;
            }
            bused += be;
            bleft -= be;

            off++;
            tbx_stack_move_down(dit->stack);
            de = tbx_stack_get_current_data(dit->stack);
        }
    }

    for (;;) {
        //** If we made it here then grab the next file and look it up.
        tbx_type_malloc(de, ll_dir_entry_t, 1);
        ftype = 0;
        flink = NULL;
        err = lio_fs_readdir(dit->fsit, &(de->dentry), &(de->fe.attr), &flink, &ftype);
        if (err != 0) {   //** Nothing left to process
            tbx_free(de);
            if (err == 1) {
                fuse_reply_buf(req, buf, bused);  //** Flush the buffer if data
                return;
            } else {
                fuse_reply_err(req, EIO);
                return;
            }
        }
        lfs_symlink_size_update(lfs, &(de->fe.attr), flink);

        //** Uhoh this object is missing an inode so try again in case it was an LServer create/remove op
        if (de->fe.attr.st_ino == OS_INODE_MISSING) {
            log_printf(0, "ERROR:C MISSING_INODE! inode=" XIDT " de=%s dirname=%s\n", de->fe.attr.st_ino, de->dentry, dit->dirname);
            notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "ERROR:C MISSING_INODE! inode=" XIDT " de=%s dirname=%s\n", de->fe.attr.st_ino, de->dentry, dit->dirname);

            //** Wait a bit for things to complete on hte LServer
            apr_sleep(lfs->ll_stat_retry_wait);

            //** Form the full name
            snprintf(fname, sizeof(fname), "%s/%s", dit->dirname, de->dentry);
            fname[sizeof(fname)-1] = '\0';

            //** Do the stat
            err = ll_fs_stat(lfs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), fname, &(de->fe.attr), &ftype);
            _lfs_hint_release(lfs, &ug);
            log_printf(0, "ERROR:C MISSING_INODE! inode=" XIDT " de=%s dirname=%s fs_stat_err=%d\n", de->fe.attr.st_ino, de->dentry, dit->dirname, err);
            notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "ERROR:C MISSING_INODE! inode=" XIDT " de=%s dirname=%s fs_stat_err=%d\n", de->fe.attr.st_ino, de->dentry, dit->dirname, err);

            if (err == (-ENOENT)) { //** It's missing so we were caught i nthe middle of a delete
                if (de->dentry) tbx_free(de->dentry);
                tbx_free(de);
                continue;  //** Skip to the next entry
            } else if (err != 0) {
                fuse_reply_err(req, EIO);
                return;
            } else if (de->fe.attr.st_ino == OS_INODE_MISSING) {
                notify_printf(lfs->lc->notify, 1, lfs->lc->creds, "ERROR:D MISSING_INODE retry still bad! inode=" XIDT " de=%s dirname=%s fs_stat_err=%d\n", de->fe.attr.st_ino, de->dentry, dit->dirname, err);
                log_printf(0, "ERROR:D MISSING_INODE retry still bad! inode=" XIDT " de=%s dirname=%s fs_stat_err=%d\n", de->fe.attr.st_ino, de->dentry, dit->dirname, err);

                if (lfs->ll_drop_mangled_inodes) { //** Most likely it was deleted on another node so we are just dropping it
                    if (de->dentry) tbx_free(de->dentry);
                    tbx_free(de);
                    continue;
                }

                fuse_reply_err(req, EIO);
                return;
            }
        }


        tbx_stack_move_to_bottom(dit->stack);
        tbx_stack_insert_below(dit->stack, de);

        //** Fill in the rest of the structure
        de->ftype = ftype;
        de->fe.ino = de->fe.attr.st_ino;
        de->fe.generation = 0;
        de->fe.attr_timeout = lfs->ll_stat_timeout;
        de->fe.entry_timeout = lfs->ll_entry_timeout;

        //** Add it to the ilut if not a special entry
        if ((strcmp(de->dentry, ".") != 0) && (strcmp(de->dentry, "..") != 0)) {
            os_inode_lut_put(lfs->ilut, 1, de->fe.attr.st_ino, dit->parent, de->ftype, strlen(de->dentry), de->dentry);
        }

        be = fuse_add_direntry_plus(req, buf + bused, bleft, de->dentry, &(de->fe), off);
        if (be > bleft) {
            fuse_reply_buf(req, buf, bused);  //** Buf is full
            bused = 0; bleft = bmax; be = 0;  //** Reset it
            return;
        }
        bused += be;
        bleft -= be;

        off++;
    }

    return;
}

//********************************************************
// ll_mkdir - Makes a directory
//********************************************************


void ll_mkdir(fuse_req_t req, fuse_ino_t parent, const char *name, mode_t mode)
{
    lio_fuse_t *lfs = _get_lfs_context();
    int err;
    char path[OS_PATH_MAX];
    lio_os_authz_local_t ug;
    int force_os = 0;

    //** See if we have a valid parent
retry:
    if ((ll_new_object_prep(lfs, parent, name, path, &force_os, 1) != 0) && (force_os == 1)) {
        fuse_reply_err(req, ENOENT);
        return;
    }

    err = lio_fs_mkdir(lfs->fs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), path, mode);
    _lfs_hint_release(lfs, &ug);

    if (err != 0) {  //** Kick out on error
        if (force_os == 0) { force_os = 1; goto retry; }
        fuse_reply_err(req, -err);
        return;
    }

    ll_object_reply_entry(lfs, req, parent, name, path, 1, 0);
}

//********************************************************
// ll_mknod -Create a regular or special file
//********************************************************

void ll_mknod(fuse_req_t req, fuse_ino_t parent, const char *name, mode_t mode, dev_t rdev)
{
    lio_fuse_t *lfs = _get_lfs_context();
    int err;
    char path[OS_PATH_MAX];
    lio_os_authz_local_t ug;
    int force_os = 0;

    //** See if we have a valid parent
retry:
    if ((ll_new_object_prep(lfs, parent, name, path, &force_os, 1) != 0) && (force_os == 1)) {
        fuse_reply_err(req, ENOENT);
        return;
    }

    err = lio_fs_mknod(lfs->fs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), path, mode, rdev);
    _lfs_hint_release(lfs, &ug);

    if (err != 0) {  //** Kick out on error
        if (force_os == 0) { force_os = 1; goto retry; }
        fuse_reply_err(req, -err);
        return;
    }

    ll_object_reply_entry(lfs, req, parent, name, path, 1, 0);
}

//********************************************************
// ll_symlink - Create a symbolic link
//********************************************************

void ll_symlink(fuse_req_t req, const char *link, fuse_ino_t parent, const char *newname)
{
    lio_fuse_t *lfs = _get_lfs_context();
    int err;
    char path[OS_PATH_MAX];
    char abslink[OS_PATH_MAX];
    const char *link2;
    lio_os_authz_local_t ug;
    int force_os = 0;

    //** See if we have a valid parent
retry:
    if ((ll_new_object_prep(lfs, parent, newname, path, &force_os, 1) != 0) && (force_os == 1)) {
        fuse_reply_err(req, ENOENT);
        return;
    }

    link2 = lfs_symlink_target(lfs, link, abslink, sizeof(abslink));  //** Absolute ones are stored relative to the mount

    err = lio_fs_symlink(lfs->fs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), link2, path);
    _lfs_hint_release(lfs, &ug);

    if (err != 0) {  //** Kick out on error
        if (force_os == 0) { force_os = 1; goto retry; }
        fuse_reply_err(req, -err);
        return;
    }

    ll_object_reply_entry(lfs, req, parent, newname, path, 1, 0);
}

//********************************************************
// ll_hardlink - Creates a hardlink
//********************************************************

void ll_hardlink(fuse_req_t req, fuse_ino_t ino, fuse_ino_t newparent, const char *newname)
{
    lio_fuse_t *lfs = _get_lfs_context();
    int err, ftype;
    char oldpath[OS_PATH_MAX];
    char newpath[OS_PATH_MAX];
    lio_os_authz_local_t ug;
    int force_os = 0;
    int force_old_os = 0;

    //** See if we have a valid inode
retry:
    if ((ll_inode2path_checked(lfs, ino, oldpath, &ftype, &force_old_os) != 0) && (force_old_os == 1)) {
        fuse_reply_err(req, ENOENT);
        return;
    }

    //** See if we have a valid parent
    if ((ll_new_object_prep(lfs, newparent, newname, newpath, &force_os, 1) != 0) && (force_os == 1)) {
        fuse_reply_err(req, ENOENT);
        return;
    }

    err = lio_fs_hardlink(lfs->fs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), oldpath, newpath);
    _lfs_hint_release(lfs, &ug);

    if (err != 0) {  //** Kick out on error
        if ((force_os == 0) || (force_old_os == 0)) { force_old_os = 1; force_os = 1; goto retry; }
        fuse_reply_err(req, -err);
        return;
    }

    //** This is odd that they want a new entry considering the objects are identical. **QWERT Test this**
    ll_object_reply_entry(lfs, req, newparent, newname, newpath, 1, 0);
}

//********************************************************
// ll_unlink - Remove a file
//********************************************************

void ll_unlink(fuse_req_t req, fuse_ino_t parent, const char *name)
{
    lio_fuse_t *lfs = _get_lfs_context();
    int err, ftype;
    char fname[OS_PATH_MAX];
    lio_os_authz_local_t ug;
    ex_id_t inode;
    int force_os = 0;

    //** See if we have a valid object
retry:
    if ((ll_inode2path_dentry(lfs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), parent, name, fname, &inode, &ftype, &force_os) != 0) && (force_os == 1)) {
        _lfs_hint_release(lfs, &ug);
        fuse_reply_err(req, ENOENT);
        return;
    }

    err = lio_fs_object_remove(lfs->fs, &ug, fname, OS_OBJECT_FILE_FLAG);
    if (err == 0) os_inode_lut_dentry_del(lfs->ilut, 1, parent, name);

    _lfs_hint_release(lfs, &ug);

    if (err) {
        if (force_os == 0) { force_os = 1; goto retry; }
    }
    fuse_reply_err(req, -err);
}

//********************************************************
// ll_rmdir - REmove a directory
//********************************************************

void ll_rmdir(fuse_req_t req, fuse_ino_t parent, const char *name)
{
    lio_fuse_t *lfs = _get_lfs_context();
    int err, ftype;
    char fname[OS_PATH_MAX];
    lio_os_authz_local_t ug;
    ex_id_t inode;
    int force_os = 0;

    //** See if we have a valid object
retry:
    if ((ll_inode2path_dentry(lfs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), parent, name, fname, &inode, &ftype, &force_os) != 0) && (force_os == 1)) {
        _lfs_hint_release(lfs, &ug);
        fuse_reply_err(req, ENOENT);
        return;
    }

    err = lio_fs_object_remove(lfs->fs, &ug, fname, OS_OBJECT_DIR_FLAG);
    _lfs_hint_release(lfs, &ug);

    if (err) {
        if (force_os == 0) { force_os = 1; goto retry; }
    }

    //** Remove the entry if it's gone and return
    if (err == 0) os_inode_lut_dentry_del(lfs->ilut, 1, parent, name);
    fuse_reply_err(req, -err);
}

//********************************************************
// ll_rename - Rename an object
//********************************************************

void ll_rename(fuse_req_t req, fuse_ino_t parent, const char *name, fuse_ino_t newparent, const char *newname, unsigned int flags)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_os_authz_local_t ug;
    int err, ftype;
    char oldpath[OS_PATH_MAX];
    char newpath[OS_PATH_MAX];
    ex_id_t inode;
    int force_os = 0;

    if (flags & ~RENAME_NOREPLACE) {  //** See lfs_rename_flags_check()
        fuse_reply_err(req, EINVAL);
        return;
    }

    //** See if we have a valid object
retry:
    if ((ll_inode2path_dentry(lfs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), parent, name, oldpath, &inode, &ftype, &force_os) != 0) && (force_os == 1)) {
        _lfs_hint_release(lfs, &ug);
        fuse_reply_err(req, ENOENT);
        return;
    }
    _lfs_hint_release(lfs, &ug);  //** The rename gets its own

    //** See if we have a valid parent
    if (ll_new_object_prep(lfs, newparent, newname, newpath, &force_os, 1) != 0) {
        fuse_reply_err(req, ENOENT);
        return;
    }

    err = lfs_rename_flags_check(lfs, newpath, flags);
    if (err) {
        fuse_reply_err(req, -err);
        return;
    }

    //** Unlike the high-level library the low-level one doesn't hide removed files that are open, using .fuse_hidden
    //** names, since fs_core handles them.  So those names are renamed like any other
    err = lio_fs_rename(lfs->fs,  _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), oldpath, newpath);
    _lfs_hint_release(lfs, &ug);

    if (err == 0) os_inode_lut_dentry_rename(lfs->ilut, 1, inode, ftype, parent, name, newparent, newname);

    if (err) {
        if (force_os == 0) { force_os = 1; goto retry; }
    }
    fuse_reply_err(req, -err);
}

//********************************************************
// l_readlink - Reads the link associated with the symlink
//********************************************************

void ll_readlink(fuse_req_t req, fuse_ino_t ino)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_os_authz_local_t ug;
    int err, ftype, bsize;
    char buf[OS_PATH_MAX];
    char path[OS_PATH_MAX];
    int force_os = 0;

    //** See if we have a valid inode
retry:
    if ((ll_inode2path_checked(lfs, ino, path, &ftype, &force_os) != 0) && (force_os == 1)) {
        fuse_reply_err(req, ENOENT);
        return;
    }

    bsize = sizeof(buf);
    err = lio_fs_readlink(lfs->fs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), path, buf, bsize);
    _lfs_hint_release(lfs, &ug);

    if (err < 0) {
        if (force_os == 0) { force_os = 1; goto retry; }
        fuse_reply_err(req, -err);
        return;
    }

    lfs_readlink_target(lfs, buf, bsize);

    fuse_reply_readlink(req, buf);
}

//********************************************************
// ll_fsyncdir - Sync directory contents
//********************************************************

void ll_fsyncdir(fuse_req_t req, fuse_ino_t ino, int datasync, struct fuse_file_info *fi)
{
    fuse_reply_err(req, 0);
}

//********************************************************
// ll_create - Create and open a file
//********************************************************

void ll_create(fuse_req_t req, fuse_ino_t parent, const char *name, mode_t mode, struct fuse_file_info *fi)
{
    fuse_reply_err(req, ENOSYS);  //** This tells the kernel to use ll_mknod() and ll_open()
}


//********************************************************
// ll_open - Opne a file
//********************************************************

void ll_open(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_os_authz_local_t ug;
    char path[OS_PATH_MAX];
    int ftype;
    lio_fd_t *fd;
    int force_os = 0;
    int err;

    //** See if we have a valid inode.  A truncate can't be undone so then the path's checked before the open.
    //** Otherwise the open file's inode is checked after it, which costs nothing
retry:
    err = (fi->flags & O_TRUNC) ? ll_inode2path_checked(lfs, ino, path, &ftype, &force_os) : ll_inode2path(lfs, ino, path, &ftype, &force_os);
    if ((err != 0) && (force_os == 1)) {
        fuse_reply_err(req, ENOENT);
        return;
    }

    fd = lio_fs_open(lfs->fs, _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), path, lio_open_flags(fi->flags, 0));
    err = errno;  //** lio_fs_open() sets it on failure
    _lfs_hint_release(lfs, &ug);

    if (fd == NULL) {
        if (force_os == 0) { force_os = 1; goto retry; }
        fuse_reply_err(req, (err > 0) ? err : EREMOTEIO);
        return;
    }

    if ((force_os == 0) && (ino != FUSE_ROOT_ID) && (fd->fh->ino != (ex_id_t)ino)) {  //** The iLUT's path is for something else now
        lio_fs_close(lfs->fs, fd);
        force_os = 1;
        goto retry;
    }
    fi->fh = (uint64_t)fd;

    lfs_open_cache_reads(lfs, fd, fi->flags);
    fuse_reply_open(req, fi);
}

//********************************************************
// ll_release - Close a file
//********************************************************

void ll_release(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_fd_t *fd = (lio_fd_t *)fi->fh;
    int err;

    err = lio_fs_close(lfs->fs, fd);  //** fs_core removes it if it was removed while open

    fuse_reply_err(req, -err);
}


//********************************************************
// ll_flush - Flush data on an open file
//********************************************************

void ll_flush(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_fd_t *fd = (lio_fd_t *)fi->fh;
    int err;

    err = lio_fs_flush(lfs->fs, fd);

    fuse_reply_err(req, -err);
}

//********************************************************
// ll_fsync - Does a metdata and data flush
//   NOTE: We always sync metdata so this is the same as a flush
//********************************************************

void ll_fsync(fuse_req_t req, fuse_ino_t ino, int datasync, struct fuse_file_info *fi)
{
    ll_flush(req, ino, fi);
}

//********************************************************
// ll_read - Read data from an open file
//********************************************************

void ll_read(fuse_req_t req, fuse_ino_t ino, size_t size, off_t off, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_fd_t *fd = (lio_fd_t *)fi->fh;
    int err;
    char tmpbuf[1024*1024];
    char *buf;

    buf = tmpbuf;
    if (size > sizeof(tmpbuf)) {
        tbx_type_malloc(buf, char, size);
        TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FLL_READ].submitted);
    }

    err = lio_fs_pread(lfs->fs, fd, buf, size, off);

    if (err < 0) {
        fuse_reply_err(req, -err);
        if (buf != tmpbuf) {
            tbx_free(buf);
            TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FLL_READ].finished);
        }
        return;
    }

    fuse_reply_buf(req, buf, err);

    if (buf != tmpbuf) {
        tbx_free(buf);
        TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_FLL_READ].finished);
    }
}

//********************************************************
// ll_write -Writes data to a file
//********************************************************

void ll_write(fuse_req_t req, fuse_ino_t ino, const char *buf, size_t size, off_t off, struct fuse_file_info *fi)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_fd_t *fd = (lio_fd_t *)fi->fh;
    int err;

    //** fcntl(F_SETFL) can turn O_APPEND on or off after the open.  FUSE doesn't pass that along but each write() has
    //** the file's current flags.  Writes of cached or mmap'd pages don't, so they leave it alone.
    if ((fi->writepage == 0) && (((fi->flags & O_APPEND) != 0) != ((fd->mode & LIO_APPEND_MODE) != 0))) lio_append_enable(fd, fi->flags & O_APPEND);

    err = lio_fs_pwrite(lfs->fs, fd, buf, size, off);

    if (err < 0) {
        fuse_reply_err(req, -err);
        return;
    }

    fuse_reply_write(req, err);

}

//********************************************************
// ll_statfs - Get FS stats
//********************************************************

void ll_statfs(fuse_req_t req, fuse_ino_t ino)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_os_authz_local_t ug;
    int err;
    struct statvfs sfs;

    err =  lio_fs_statvfs(lfs->fs,  _ll_get_fuse_ug(lfs, &ug, fuse_req_ctx(req)), NULL, &sfs);
    _lfs_hint_release(lfs, &ug);

    if (err < 0) {
        fuse_reply_err(req, -err);
        return;
    }

    fuse_reply_statfs(req, &sfs);
}

//********************************************************
// ll_flock = BSD file locks
//********************************************************

void ll_flock(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info *fi, int op)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_fd_t *fd = (lio_fd_t *)fi->fh;
    int err;

    err = lio_fs_flock(lfs->fs, fd, op);
    fuse_reply_err(req, -err);
}

//********************************************************
// ll_fallocate - Allocate file space.  NOT implemented
//********************************************************

void ll_fallocate(fuse_req_t req, fuse_ino_t ino, int mode, off_t offset, off_t length, struct fuse_file_info *fi)
{
    fuse_reply_err(req, ENOSYS);
}

//********************************************************
// ll_copy_file_range - Copies data between 2 open files
//********************************************************

void ll_copy_file_range(fuse_req_t req, fuse_ino_t ino_in, off_t off_in, struct fuse_file_info *fi_in, fuse_ino_t ino_out, off_t off_out, struct fuse_file_info *fi_out, size_t len, int flags)
{
    lio_fuse_t *lfs = _get_lfs_context();
    lio_fd_t *fd_in = (lio_fd_t *)fi_in->fh;
    lio_fd_t *fd_out = (lio_fd_t *)fi_out->fh;
    ex_off_t err;

    if (fd_in == NULL) {
        log_printf(0, "ERROR: Got a null LFS fd_in handle\n");
        fuse_reply_err(req, EBADF);
        return;
    }

    if (fd_out == NULL) {
        log_printf(0, "ERROR: Got a null LFS fd_out handle\n");
        fuse_reply_err(req, EBADF);
        return;
    }

    if ((lfs->copy_file_range_max > 0) && (len > (size_t)lfs->copy_file_range_max)) len = lfs->copy_file_range_max;  //** The caller loops
    err = lio_fs_copy_file_range(lfs->fs, fd_in, off_in, fd_out, off_out, len);

    if (err < 0) {
        fuse_reply_err(req, -err);
        return;
    }

    fuse_reply_write(req, err);
}

//********************************************************
// ll_lseek - Skips to the next data block. NOT SUPPORTED
//********************************************************

void ll_lseek(fuse_req_t req, fuse_ino_t ino, off_t off, int whence, struct fuse_file_info *fi)
{
    fuse_reply_err(req, ENOSYS);
}


//********************************************************
// lfs_ll_print_fuse_info - Prints the extra bits realated to using the LowLevel API
//********************************************************

void lfs_ll_print_fuse_info(void *arg, FILE *fd)
{
    lio_fuse_t *lfs = arg;
    double d;

    fprintf(fd, "ll_drop_mangled_inodes = %d\n", lfs->ll_drop_mangled_inodes);
    fprintf(fd, "ll_enable_set_times = %d  # Setting a file's modify time is ignored if 0\n", lfs->ll_enable_set_times);
    fprintf(fd, "ll_stat_timeout = %lf\n", lfs->ll_stat_timeout);
    fprintf(fd, "ll_entry_timeout = %lf\n", lfs->ll_entry_timeout);
    d = lfs->ll_stat_retry_wait / (1.0*APR_USEC_PER_SEC);
    fprintf(fd, "ll_stat_retry_wait = %lf\n", d);

    fprintf(fd, "ilut_section = %s\n\n", lfs->ilut_section);

    fprintf(fd, "[%s]\n", lfs->ilut_section);
    os_inode_lut_print_running_config(lfs->ilut, fd);
}

//********************************************************
// lfs_ll_init - Low-level init routines
//********************************************************

void lfs_ll_init(void *userdata, struct fuse_conn_info *conn)
{
    lio_fuse_init_args_t *init_args = (lio_fuse_init_args_t *)userdata;

    //** This does the bulk of the init
    init_args->lfs = lfs_init_real(NULL, conn, init_args);

    glfs = init_args->lfs;

    glfs->use_lowlevel_api = 1;

    //** This is required for Inode LUT
    CAP_SET_WANT(conn, FUSE_CAP_EXPORT_SUPPORT);

    //** Get the stat/attr and entry timeouts
    glfs->ll_stat_timeout = tbx_inip_get_double(glfs->lc->ifd, glfs->lfs_section, "ll_stat_timeout", 5);
    glfs->ll_entry_timeout = tbx_inip_get_double(glfs->lc->ifd, glfs->lfs_section, "ll_entry_timeout", 1000);
    glfs->ll_stat_retry_wait = APR_USEC_PER_SEC * tbx_inip_get_double(glfs->lc->ifd, glfs->lfs_section, "ll_stat_retry_wait", 1);

    //** And what we do with mangled inodes
    glfs->ll_drop_mangled_inodes = tbx_inip_get_integer(glfs->lc->ifd, glfs->lfs_section, "ll_drop_mangled_inodes", 1);

    //** Setting the modify time (touch, cp -p, tar, rsync) is off unless it's asked for
    glfs->ll_enable_set_times = tbx_inip_get_integer(glfs->lc->ifd, glfs->lfs_section, "ll_enable_set_times", 0);

    //** Load the LUT
    glfs->ilut_section = tbx_inip_get_string(glfs->lc->ifd, glfs->lfs_section, "ilut_section", "ilut");
    glfs->ilut = os_inode_lut_load(glfs->lc->ess, glfs->lc->ifd, glfs->ilut_section);
    if (glfs->ilut == NULL) {
        log_printf(0, "ERROR: Unable to create Inode LUT ctx! section=%s\n", glfs->ilut_section);
    }
    return;
}

//********************************************************
// lfs_ll_destroy
//********************************************************

void lfs_ll_destroy(void *private_data)
{
    lio_fuse_t *lfs = _get_lfs_context();

    if (lfs->ilut_section) tbx_free(lfs->ilut_section);
    if (lfs->ilut) os_inode_lut_destroy(lfs->ilut);

    lfs_destroy(lfs);
}


//********************************************************
// Here's the Low-Level FUSE operations structure
//********************************************************

struct fuse_lowlevel_ops lfs_ll_ops = { //All lfs instances should use the same functions so statically initialize
    .init = lfs_ll_init,
    .destroy = lfs_ll_destroy,
    .lookup = ll_lookup,
    .forget = ll_forget,
    .forget_multi = ll_forget_multi,
    .getattr = ll_stat,
	.setattr = ll_setattr,
    .listxattr = ll_listxattr,
	.getxattr = ll_getxattr,
	.setxattr = ll_setxattr,
	.removexattr = ll_removexattr,

	.opendir = ll_opendir,
	.readdir = NULL,   //** Leaving blank since we implemented readdirplus
	.readdirplus = ll_readdirplus,
	.releasedir = ll_releasedir,

    .access = NULL,
    .getlk = NULL,
    .setlk = NULL,
    .bmap = NULL,
    .ioctl = NULL,
    .poll = NULL,
    .retrieve_reply = NULL,
	.mkdir = ll_mkdir,
	.mknod = ll_mknod,
	.symlink = ll_symlink,
	.link = ll_hardlink,
	.unlink = ll_unlink,
	.rmdir = ll_rmdir,
	.rename	= ll_rename,
	.readlink = ll_readlink,
	.fsyncdir = ll_fsyncdir,
	.create = ll_create,
//TONEW	.tmpfile = NULL,
	.open = ll_open,
	.release = ll_release,
	.flush = ll_flush,
	.fsync = ll_fsync,
	.read = ll_read,
	.write = ll_write,
	.write_buf = NULL,
	.statfs = ll_statfs,
	.fallocate = ll_fallocate,
	.flock = ll_flock,
	.copy_file_range = ll_copy_file_range,
	.lseek = ll_lseek,
//TONEW	.statx = NULL
};

