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

#include <fcntl.h>

#include <apr_time.h>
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
#include <sys/stat.h>
#include <sys/statfs.h>
#include <sys/xattr.h>
#include <unistd.h>
#include <tbx/assert_result.h>
#include <tbx/atomic_counter.h>
#include <tbx/direct_io.h>
#include <tbx/lio_monitor.h>
#include <tbx/list.h>
#include <tbx/log.h>
#include <tbx/io.h>
#include <tbx/random.h>
#include <tbx/stack.h>
#include <tbx/string_token.h>
#include <tbx/transfer_buffer.h>
#include <tbx/type_malloc.h>
#include <zlib.h>

#include "authn.h"
#include "blacklist.h"
#include "cache.h"
#include "ex3.h"
#include "ex3/compare.h"
#include "ex3/types.h"
#include "lio.h"
#include "misc_stats.h"
#include "os.h"

#define CIO_DEBUG_NOTIFY(fmt, ...) if (os_notify_handle) _tbx_notify_printf(os_notify_handle, 1, NULL, __func__, __LINE__, fmt, ## __VA_ARGS__)

//***********************************************************************
// Core LIO I/O functionality
//***********************************************************************

#define LFH_KEY_INODE  0
#define LFH_KEY_EXNODE 1
#define LFH_KEY_DATA   2
#define LFH_NKEYS      3

gop_op_status_t lio_read_ex_fn_aio(void *op, int id);
gop_op_status_t lio_write_ex_fn_aio(void *op, int id);
gop_op_generic_t *lio_read_ex_gop_aio(lio_rw_op_t *op);
gop_op_generic_t *lio_write_ex_gop_aio(lio_rw_op_t *op);

gop_op_status_t lio_read_ex_fn_wq(void *op, int id);
gop_op_status_t lio_write_ex_fn_wq(void *op, int id);
gop_op_generic_t *lio_read_ex_gop_wq(lio_rw_op_t *op);
gop_op_generic_t *lio_write_ex_gop_wq(lio_rw_op_t *op);

static char *_lio_fh_keys[] = { "system.inode", "system.exnode", "system.exnode.data" };

typedef struct {
    lio_fd_t *fd;
    ex_id_t sid;
    const char *stype;
    const char *match_section;
    const char *args_section;
    tbx_inip_file_t *afd;
    int dryrun;
    int timeout;
} lio_segtool_t;

gop_op_generic_t *lio_truncate_full_gop(lio_fd_t *fd, ex_off_t newsize, int do_lock);
gop_op_generic_t *lio_flush_full_gop(lio_fd_t *fd, ex_off_t lo, ex_off_t hi, int do_lock);

//***********************************************************************
// Core LIO R/W functionality
//***********************************************************************

//***********************************************************************
// lio_open_files_info_fn - Prints info on open files
//***********************************************************************

void lio_open_files_info_fn(void *arg, FILE *fd)
{
    lio_config_t *lc = (lio_config_t *)arg;
    lio_file_handle_t *fh;
    tbx_list_iter_t it;
    ex_id_t *fid;
    char ppbuf[100];
    lio_file_handle_t **fh_table;
    ex_off_t *size_table;
    int i, n;
    double d;

    lio_lock(lc);

    //** Make the work space
    n = tbx_list_key_count(lc->open_index);
    if (n == 0) {    //** Kick out if nothing to print
        fprintf(fd, "LIO Open File list (0) ----------------------\n");
        lio_unlock(lc);
        return;
    }
    tbx_type_malloc_clear(fh_table, lio_file_handle_t *, n);
    tbx_type_malloc_clear(size_table, ex_off_t, n);

    //** Scan through the list flgging that we are doing a quick check
    it = tbx_list_iter_search(lc->open_index, NULL, 0);
    tbx_list_next(&it, (tbx_list_key_t *)&fid, (tbx_list_data_t **)&fh);
    n = 0;
    while (fh != NULL) {
        if (*fid == fh->ino) {
            fh->quick_lock++;
            fh_table[n] = fh;
            n++;
        }
        tbx_list_next(&it, (tbx_list_key_t *)&fid, (tbx_list_data_t **)&fh);
    }
    lio_unlock(lc);

    //** Get all the sizes without the lock
    for (i=0; i<n; i++) {
        size_table[i] = lio_size_fh(fh_table[i]);
    }

    //** Print it all under the lock and release our quick_lock as we go
    fprintf(fd, "LIO Open File list (%d) ----------------------\n", n);
    lio_lock(lc);
    for (i=0; i<n; i++) {
        fh = fh_table[i];
        d = size_table[i];
        fh->quick_lock--;
        fprintf(fd, " ino=" XIDT " sid=" XIDT " fname=%s  size=%s  cnt=%d r_cnt=%d w_cnt=%d quick_cnt=%d\n", fh->ino, fh->sid, fh->fname, tbx_stk_pretty_print_double_with_scale(1000, d, ppbuf), fh->ref_count, fh->ref_read, fh->ref_write, fh->quick_lock);
    }
    lio_unlock(lc);
    fprintf(fd, "\n");

    //** Clean up;
    tbx_free(fh_table);
    tbx_free(size_table);
}

//***********************************************************************
// lio_mode2os_flags - Converts a POSIX mode to an LStore OS object flags
//***********************************************************************

int lio_mode2os_flags(const mode_t mode)
{
    int flags = 0;

    if (S_ISSOCK(mode)) flags |= OS_OBJECT_SOCKET_FLAG;
    if (S_ISLNK(mode)) flags |= OS_OBJECT_SYMLINK_FLAG;
    if (S_ISREG(mode)) flags |= OS_OBJECT_FILE_FLAG;
    if (S_ISBLK(mode)) flags |= OS_OBJECT_BLOCK_FLAG;
    if (S_ISDIR(mode)) flags |= OS_OBJECT_DIR_FLAG;
    if (S_ISCHR(mode)) flags |= OS_OBJECT_CHAR_FLAG;
    if (S_ISFIFO(mode)) flags |= OS_OBJECT_FIFO_FLAG;

    return(flags);
}

//***********************************************************************
// lio_o2modes_flags - Converts an LStore OS object flag to a POSIX mode
//***********************************************************************

mode_t lio_os2mode_flags(const int osflags)
{
    mode_t mode = 0;

    //** Since LStore types can have multiple values, is SYMLINK and DIR flags
    //** we need to explicitly check for a symlink first when converting to a mode_t
    if (osflags & OS_OBJECT_SYMLINK_FLAG) {
        mode |= S_IFLNK;
    } else if (osflags & OS_OBJECT_FILE_FLAG) {
        mode |= S_IFREG;
    } else if (osflags & OS_OBJECT_DIR_FLAG) {
        mode |= S_IFDIR;
    } else if (osflags & OS_OBJECT_FIFO_FLAG) {
        mode |= S_IFIFO;
    } else if (osflags & OS_OBJECT_SOCKET_FLAG) {
        mode |= S_IFSOCK;
    } else if (osflags & OS_OBJECT_BLOCK_FLAG) {
        mode |= S_IFBLK;
    } else if (osflags & OS_OBJECT_CHAR_FLAG) {
        mode |= S_IFCHR;
    }

    return(mode);
}

//***********************************************************************
// lio_fopen_flags - Handles fopen type string flags and converts them
//   to an integer which can be passed to lio_open calls.  The mode starts with r, w, or a, or W or A to also
//   make the file executable, followed by any of + b t x e c m in any order.  Anything after a ',' is ignored.
//   On error -1 is returned
//***********************************************************************

int lio_fopen_flags(const char *sflags)
{
    int mode, plus, i;

    switch (sflags[0]) {
        case 'r': mode = LIO_READ_MODE; break;
        case 'w': mode = LIO_WRITE_MODE | LIO_TRUNCATE_MODE | LIO_CREATE_MODE; break;
        case 'W': mode = LIO_WRITE_MODE | LIO_TRUNCATE_MODE | LIO_CREATE_MODE | LIO_EXEC_MODE; break;
        case 'a': mode = LIO_WRITE_MODE | LIO_CREATE_MODE | LIO_APPEND_MODE; break;
        case 'A': mode = LIO_WRITE_MODE | LIO_CREATE_MODE | LIO_APPEND_MODE | LIO_EXEC_MODE; break;
        default: return(-1);
    }

    plus = 0;
    for (i=1; (sflags[i] != '\0') && (sflags[i] != ','); i++) {
        if (sflags[i] == '+') {
            plus = 1;
        } else if (sflags[i] == 'x') {
            mode |= LIO_EXCL_MODE;
        }
    }
    if (plus) mode |= LIO_RW_MODE;

    mode |= LIO_FILE_MODE;
    return(mode);
}

//***********************************************************************
// lio_open_flags - Handles open type  flags and converts them
//   to an integer which can be passed to lio_open calls.
//   On error -1 is returned
//***********************************************************************

int lio_open_flags(int flags, mode_t mode)
{
    int lflags;

    lflags = 0;

    if (flags & O_APPEND)  lflags |= LIO_APPEND_MODE;
    if (flags & O_EXCL)    lflags |= LIO_EXCL_MODE;
    if (flags & O_TRUNC)   lflags |= LIO_TRUNCATE_MODE;
    if (flags & O_NONBLOCK) lflags |= LIO_NONBLOCK_MODE;

    //** The R/W flags are a little tricky since they aren't bit fields
    if (flags & O_RDWR) {           //** O_RDWR = 2
        lflags |= LIO_RW_MODE;
    } else if (flags & O_WRONLY) {  //** O_WRONLY = 1
        lflags |= LIO_WRITE_MODE;
    } else {                        //** O_RDONLY = 0.  Keep the flags above.  O_RDONLY|O_CREAT|O_EXCL still has to fail if it exists
        lflags |= LIO_READ_MODE;
    }

    if (flags & O_CREAT) {
        lflags |= LIO_CREATE_MODE;

        if ((S_IXUSR|S_IXGRP|S_IXOTH) & mode) lflags |= LIO_EXEC_MODE;
    }

    if (S_ISSOCK(mode)) {
        lflags |= LIO_SOCKET_MODE;
    } else if (S_ISFIFO(mode)) {
        lflags |= LIO_FIFO_MODE;
    } else {
        lflags |= LIO_FILE_MODE;
    }

    return(lflags);
}

//***********************************************************************
// lio_fd_path - Return the FD's filename
//***********************************************************************

const char *lio_fd_path(lio_fd_t *fd)
{
    return(fd->path);
}

//***********************************************************************
// lio_encode_error_counts - Encodes the error counts for a setattr call
//
//  The keys, val, and v_size arrays should have 3 elements. Buf is used
//  to store the error numbers.  It's assumed to have at least 3*32 bytes.
//  mode is used to determine how to handle 0 error values
//  (-1=remove attr, 0=no update, 1=store 0 value).
//  On return the number of attributes stored is returned.
//***********************************************************************

int lio_encode_error_counts(lio_segment_errors_t *serr, char **key, char **val, char *buf, int *v_size, int mode)
{
    char *ekeys[] = { "system.hard_errors", "system.soft_errors",  "system.write_errors" };
    int err[3];
    int i, n, k;

    k = n = 0;

    //** So I can do this in a loop
    err[0] = serr->hard;
    err[1] = serr->soft;
    err[2] = serr->write;

    for (i=0; i<3; i++) {
        if ((err[i] != 0) || (mode == 1)) {  //** Always store
            val[n] = &(buf[k]);
            k += snprintf(val[n], 32, "%d", err[i]) + 1;
            v_size[n] = strlen(val[n]);
            key[n] = ekeys[i];
            n++;
        } else if (mode == -1) { //** Remove the attribute
            val[n] = NULL;
            v_size[n] = -1;
            key[n] = ekeys[i];
            n++;
        }
    }

    return(n);
}

//***********************************************************************
// lio_get_error_counts - Gets the error counts
//***********************************************************************

void lio_get_error_counts(lio_config_t *lc, lio_segment_t *seg, lio_segment_errors_t *serr)
{
    gop_op_status_t status;

    status = gop_sync_exec_status(segment_inspect(seg, lc->da, lio_ifd, INSPECT_HARD_ERRORS, 0, NULL, 1));
    serr->hard = status.error_code;

    status = gop_sync_exec_status(segment_inspect(seg, lc->da, lio_ifd, INSPECT_SOFT_ERRORS, 0, NULL, 1));
    serr->soft = status.error_code;

    status =gop_sync_exec_status(segment_inspect(seg, lc->da, lio_ifd, INSPECT_WRITE_ERRORS, 0, NULL, 1));
    serr->write = status.error_code;

    return;
}

//***********************************************************************
// lio_update_error_count - Updates the error count attributes if needed
//***********************************************************************

int lio_update_error_counts(lio_config_t *lc, lio_creds_t *creds, char *path, lio_segment_t *seg, int mode)
{
    char *keys[3];
    char *val[3];
    char buf[128];
    int v_size[3];
    int n;
    lio_segment_errors_t serr;

    lio_get_error_counts(lc, seg, &serr);
    n = lio_encode_error_counts(&serr, keys, val, buf, v_size, mode);
    if (n > 0) {
        lio_multiple_setattr_op(lc, creds, path, NULL, keys, (void **)val, v_size, n);
    }

    return(serr.hard);
}

//***********************************************************************
// lio_update_exnode_attrs - Updates the exnode and system.error_* attributes
//
//    The size and data attributes are only stored together, with also_data set.
//    Which tier the file's in comes from the data attribute, so the size has to
//    go with it.  Without also_data both are left as they were.  That's used when
//    the data's just been copied to the segment.  The data attribute still has it
//    so if the file isn't closed the old size and data are still a match.
//***********************************************************************

int lio_update_exnode_attrs_full(lio_fd_t *fd, lio_segment_errors_t *serr, int also_data)
{
    ex_off_t ssize;
    char buffer[32];
    char *key[7] = {"system.exnode", "os.timestamp.system.modify_data", "system.exnode.size", "system.exnode.data", NULL, NULL, NULL };
    char *val[7];
    lio_exnode_exchange_t *exp;
    int n, err, ret, v_size[7];
    int err_index;
    lio_segment_errors_t my_serr;
    char ebuf[128], mbuf[256];

    ret = 0;
    err_index = (also_data) ? 4 : 2;  //** The error counts go after the size and data, or replace them

    //** Get any errors that may have occured if needed
    if (serr == NULL) {
        serr = &my_serr;
        lio_get_error_counts(fd->lc, fd->fh->seg, serr);
    }

    //* Get the size and set the data attribute to match
    if (also_data) {
        if (fd->fh->data_size < 0) {  //** Data stored in segment
            ssize = segment_size(fd->fh->seg);
            val[3] = NULL;   //** Wipe the data attribute
            v_size[3] = -1;
        } else {   //** Data is stored as an attribute
            ssize = fd->fh->data_size;
            val[3] = fd->fh->data;
            v_size[3] = ssize;
        }

        //** Encode the size
        sprintf(buffer, XOT, ssize);
        val[2] = buffer;
        v_size[2] = strlen(val[2]);
    }

    //** And update the modify timestamp.  If one was set since the file was last written that's kept
    if (fd->fh->mtime_is_set) {
        key[1] = "system.modify_data";
        snprintf(mbuf, sizeof(mbuf), XOT "|%s", fd->fh->mtime, fd->fh->lc->host_id);
        val[1] = mbuf;
        v_size[1] = strlen(mbuf);
    } else {
        val[1] = fd->fh->lc->host_id;
        v_size[1] = fd->fh->lc->host_id_len;
    }

    n = err_index;
    n += lio_encode_error_counts(serr, &(key[n]), &(val[n]), ebuf, &(v_size[n]), 0);
    if ((serr->hard>0) || (serr->soft>0) || (serr->write>0)) {
        log_printf(1, "ERROR: fname=%s hard_errors=%d soft_errors=%d write_errors=%d\n", fd->path, serr->hard, serr->soft, serr->write);
        ret += 1;
    }

    //** Serialize the exnode. This is done after the error counts in case the segment does some caching
    exp = lio_exnode_exchange_create(EX_TEXT);
    lio_exnode_serialize(fd->fh->ex, exp);

    //** Update the exnode
    val[0] = exp->text.text;
    v_size[0] = strlen(val[0]);

    if (fd->ofd) {
        err = lio_multiple_setattr_fd_op(fd->lc, fd->creds, fd->ofd, key, (void **)val, v_size, n);
    } else {
        err = lio_multiple_setattr_op(fd->lc, fd->creds, fd->fh->fname, NULL, key, (void **)val, v_size, n);
    }
    if (err != OP_STATE_SUCCESS) {
        log_printf(0, "ERROR updating exnode+attrs! fd->path=%s fh->fname=%s\n", fd->path, fd->fh->fname);
        ret += 2;
    }

    lio_exnode_exchange_destroy(exp);

    return(ret);
}

//***********************************************************************
// lio_update_exnode_attrs - Updates the exnode and system.error_* attributes
//***********************************************************************

int lio_update_exnode_attrs(lio_fd_t *fd, lio_segment_errors_t *serr)
{
    return(lio_update_exnode_attrs_full(fd, serr, 1));
}

//*****************************************************************
// lio_store_and_release_adler32 - Takes all the adler32 structures
//    and coalesces them into a single adler32 and stores it in the
//    user.lfs_adler32 file attribute.
//    It also detroys the write_table
//*****************************************************************

void lio_store_and_release_adler32(lio_config_t *lc, lio_creds_t *creds, tbx_list_t *write_table, os_fd_t *ofd, char *fname)
{
    tbx_list_iter_t it;
    ex_off_t next, missing, overlap, dn, nbytes, pend;
    uLong cksum;
    unsigned int aval;
    lfs_adler32_t *a32;
    tbx_stack_t *stack;
    ex_off_t *aoff;
    char value[256];
    stack = tbx_stack_new();
    it = tbx_list_iter_search(write_table, 0, 0);
    cksum = adler32(0L, Z_NULL, 0);
    missing = next = overlap = nbytes = 0;
    while (tbx_list_next(&it, (tbx_list_key_t **)&aoff, (tbx_list_data_t **)&a32) == 0) {
        aval = a32->adler32;
        pend = a32->offset + a32->len - 1;
        tbx_stack_push(stack, a32);

        if (a32->offset != next) {
            dn = a32->offset - next;
            log_printf(1, "fname=%s a32=%08x off=" XOT " end=" XOT " nbytes=" XOT " OOPS dn=" XOT "\n", fname, aval, a32->offset, pend, a32->len, dn);
            if (dn < 0) {
                overlap -= dn;
            } else {
                missing += dn;
            }
        } else {
            log_printf(1, "fname=%s a32=%08x off=" XOT " end=" XOT " nbytes=" XOT "\n", fname, aval, a32->offset, pend, a32->len);
        }

        nbytes += a32->len;
        cksum = adler32_combine(cksum, a32->adler32, a32->len);

        next = a32->offset + a32->len;
    }

    tbx_list_destroy(write_table);
    tbx_stack_free(stack, 1);

    //** Store the attribute
    aval = cksum;
    dn = snprintf(value, sizeof(value), "%08x:" XOT ":" XOT ":" XOT, aval, missing, overlap, nbytes);
    if (ofd) {
        lio_setattr_fd(lc, creds, ofd, "user.lfs_write", value, dn);
    } else {
        lio_setattr(lc, creds, fname, NULL, "user.lfs_write", value, dn);
    }
}

//***********************************************************************
//  lio_load_file_handle_attrs - Loads the attributes for a file handle
//***********************************************************************

int lio_load_file_handle_attrs(lio_config_t *lc, lio_creds_t *creds, char *fname, char *id, os_fd_t *ofd, ex_id_t *inode, char **exnode, char **data, ex_off_t *data_size)
{
    char *myfname;
    char vino[256];
    int err, v_size[3];
    char *val[3];

    //** Get the attributes.  The inode leaves room for the NUL
    v_size[LFH_KEY_INODE] = sizeof(vino)-1;
    val[LFH_KEY_INODE] = vino;
    v_size[LFH_KEY_EXNODE] = -lc->max_attr;
    val[LFH_KEY_EXNODE] = NULL;
    v_size[LFH_KEY_DATA] = -lc->max_attr;
    val[LFH_KEY_DATA] = NULL;

    myfname = (strcmp(fname, "") == 0) ? "/" : (char *)fname;
    if (ofd) {
        err= lio_get_multiple_attrs_fd(lc, creds, ofd, _lio_fh_keys, (void **)val, v_size, LFH_NKEYS);
    } else {
        err = lio_get_multiple_attrs(lc, creds, myfname, id, _lio_fh_keys, (void **)val, v_size, LFH_NKEYS, 1);
    }
    if (val[LFH_KEY_EXNODE] == NULL) err = OP_STATE_FAILURE;
    if (err != OP_STATE_SUCCESS) {
        log_printf(15, "Failed retrieving inode info!  path=%s\n", fname);
        if (val[LFH_KEY_EXNODE] != NULL) tbx_free(val[LFH_KEY_EXNODE]);
        if (val[LFH_KEY_DATA] != NULL) tbx_free(val[LFH_KEY_DATA]);
        *exnode = *data = NULL;
        *data_size = 0;
        return(-1);
    }

    *exnode = val[LFH_KEY_EXNODE];
    *data = val[LFH_KEY_DATA];
    *data_size = v_size[LFH_KEY_DATA];

    if (v_size[LFH_KEY_INODE] > 0) {
        *inode = 0;
        vino[(v_size[LFH_KEY_INODE] < (int)sizeof(vino)) ? v_size[LFH_KEY_INODE] : (int)sizeof(vino)-1] = '\0';  //** It's not terminated if it filled the buffer
        sscanf(vino, XIDT, inode);
    } else {
        generate_ex_id(inode);
        log_printf(0, "Missing inode generating a temp fake one! ino=" XIDT "\n", *inode);
    }

    return(0);
}


//***********************************************************************
// _lio_file_handle_set_fname - Changes the name used by the file handle.
//    The name is also used without locking so the old one isn't freed until
//    the handle is destroyed.
//
//    NOTE: Both the lio and file handle locks should be held
//***********************************************************************

void _lio_file_handle_set_fname(lio_file_handle_t *fh, const char *fname)
{
    if (fh->old_fnames == NULL) fh->old_fnames = tbx_stack_new();
    tbx_stack_push(fh->old_fnames, fh->fname);
    fh->fname = tbx_stk_strdup(fname);
}

//***********************************************************************
//  _lio_get_file_handle - Returns the file handle associated with the view ID
//     number if the file is already open.  Otherwise NULL is returned
//  ****NOTE: assumes that lio_lock(lfs) has been called ****
//***********************************************************************

lio_file_handle_t *_lio_get_file_handle(lio_config_t *lc, ex_id_t sid_ino)
{
    return(tbx_list_search(lc->open_index, (tbx_list_key_t *)&sid_ino));

}

//***********************************************************************
// lio_fd_mtime_set - Records the modify time that was just set on the open file.  When the
//     file's attributes are updated, at a flush or the close, it's stored instead of the
//     current time unless the file is written to first.
//***********************************************************************

void lio_fd_mtime_set(lio_fd_t *fd, ex_off_t mtime)
{
    apr_thread_mutex_lock(fd->fh->lock);
    fd->fh->mtime = mtime;
    fd->fh->mtime_is_set = 1;
    apr_thread_mutex_unlock(fd->fh->lock);
}

//***********************************************************************
// lio_open_mtime_set - Same as lio_fd_mtime_set() but for the file with the given view ID, if
//     it's open.
//***********************************************************************

void lio_open_mtime_set(lio_config_t *lc, ex_id_t sid, ex_off_t mtime)
{
    lio_file_handle_t *fh;

    lio_lock(lc);  //** The handle can't be removed while we have this
    fh = _lio_get_file_handle(lc, sid);
    if (fh) {
        apr_thread_mutex_lock(fh->lock);
        fh->mtime = mtime;
        fh->mtime_is_set = 1;
        apr_thread_mutex_unlock(fh->lock);
    }
    lio_unlock(lc);
}

//***********************************************************************
// _lio_add_file_handle - Adds the file handle to the table
//  ****NOTE: assumes that lio_lock(lfs) has been called ****
//***********************************************************************

void _lio_add_file_handle(lio_config_t *lc, lio_file_handle_t *fh)
{
    tbx_list_insert(lc->open_index, (tbx_list_key_t *)&(fh->sid), (tbx_list_data_t *)fh);
    tbx_list_insert(lc->open_index, (tbx_list_key_t *)&(fh->ino), (tbx_list_data_t *)fh);
}


//***********************************************************************
// _lio_remove_file_handle - Removes the file handle from the open table
//  ****NOTE: assumes that lio_lock(lfs) has been called ****
//***********************************************************************

void _lio_remove_file_handle(lio_config_t *lc, lio_file_handle_t *fh)
{
    tbx_list_remove(lc->open_index, (tbx_list_key_t *)&(fh->sid), (tbx_list_data_t *)fh);
    tbx_list_remove(lc->open_index, (tbx_list_key_t *)&(fh->ino), (tbx_list_data_t *)fh);
}

//*************************************************************************
// lio_open_file_check - Checks if the file is open and if so returns the reader and writer counts
//  Returns 1 if found and 0 otherwise
//*************************************************************************

int lio_open_file_check(lio_config_t *lc, const char *fname, int *readers, int *writers)
{
    lio_file_handle_t *fh;
    tbx_list_iter_t it;
    ex_id_t *fid;

    lio_lock(lc);
    it = tbx_list_iter_search(lc->open_index, NULL, 0);
    tbx_list_next(&it, (tbx_list_key_t *)&fid, (tbx_list_data_t **)&fh);
    while (fh != NULL) {
        if (strcmp(fh->fname, fname) == 0) {
            *readers = fh->ref_read;
            *writers = fh->ref_write;
            lio_unlock(lc);
            return(1);
        }
        tbx_list_next(&it, (tbx_list_key_t *)&fid, (tbx_list_data_t **)&fh);
    }
    lio_unlock(lc);

    return(0);
}


//*************************************************************************
// LIO user locking routines
//*************************************************************************

typedef struct {
    lio_fd_t *fd;
    int rw_lock;
    int timeout;
    char *id;
    apr_pool_t *mpool;
    apr_thread_mutex_t *lock;    //** Protects the rest.  An abort holds it while it uses lock_gop so it's not freed under it
    gop_op_generic_t *lock_gop;  //** The OS lock while it's running, otherwise NULL
    int aborted;                 //** An abort came in before the OS lock was started
    int finished;                //** The OS lock is done, or wasn't tried, so there's nothing left to abort
} fd_lock_op_t;

//*************************************************************************

static void _flock_op_free(void *arg)
{
    fd_lock_op_t *op = (fd_lock_op_t *)arg;

    apr_thread_mutex_destroy(op->lock);
    tbx_apr_pool_destroy(op->mpool);
    tbx_free(op);
}

//*************************************************************************
// lio_flock_fn - Does the actual locking.
//*************************************************************************

gop_op_status_t lio_flock_fn(void *arg, int id)
{
    fd_lock_op_t *op = (fd_lock_op_t *)arg;
    lio_fd_t *fd = op->fd;
    os_fd_t *ofd;
    gop_op_generic_t *gop;
    gop_op_status_t status;
    int err, close_mine;

    CIO_DEBUG_NOTIFY("FLOCK: fname=%s ofd=%p rw_lock=%d START\n", fd->path, fd->ofd, op->rw_lock);

    if (fd->ofd == NULL) { //** Need to open an OS FD for the lock
        err = gop_sync_exec(os_open_object(fd->lc->os, fd->creds, fd->path, OS_MODE_READ_IMMEDIATE, op->id, &ofd, op->timeout));
        if (err != OP_STATE_SUCCESS) {
            log_printf(15, "ERROR opening os object fname=%s\n", fd->path);
            apr_thread_mutex_lock(op->lock);
            op->finished = 1;
            apr_thread_mutex_unlock(op->lock);
            _op_set_status(status, OP_STATE_FAILURE, -EIO);
            return(status);
        }

        close_mine = 0;
        lio_lock(fd->lc);  //** Do the check again with the lock to protect against race condition
        if (fd->ofd) {
            close_mine = 1;
        } else {
            fd->ofd = ofd;
        }
        lio_unlock(fd->lc);

        //** If needed close the one I just opened. We do this outside the lock t minimize contention
        if (close_mine) gop_sync_exec(os_close_object(fd->lc->os, ofd));
    }

    CIO_DEBUG_NOTIFY("FLOCK: fname=%s BEFORE os_lock_user_object\n", fd->path);

    //** Ok we have a valid OS FD now so try and do the lock, unless it's already been aborted
    apr_thread_mutex_lock(op->lock);
    if (op->aborted) {
        op->finished = 1;
        apr_thread_mutex_unlock(op->lock);
        CIO_DEBUG_NOTIFY("FLOCK: fname=%s ABORTED before the lock was tried\n", fd->path);
        return(gop_failure_status);  //** The same as an OS lock that's aborted
    }
    op->lock_gop = os_lock_user_object(fd->lc->os, fd->ofd, op->rw_lock, op->timeout);
    apr_thread_mutex_unlock(op->lock);

    gop_waitall(op->lock_gop);  //** Only we change lock_gop so it's safe to use without the lock
    status = gop_get_status(op->lock_gop);

    //** An abort could be using it, so wait for that to finish before freeing it.  Once it's cleared no abort will use it.
    apr_thread_mutex_lock(op->lock);
    gop = op->lock_gop;
    op->lock_gop = NULL;
    op->finished = 1;
    apr_thread_mutex_unlock(op->lock);
    gop_free(gop, OP_DESTROY);

    CIO_DEBUG_NOTIFY("FLOCK: fname=%s status=%d error_code=%d END\n", fd->path, status.op_status, status.error_code);

    return(status);
}

//*************************************************************************
// lio_flock_gop - Applies a user R/W lock on an object
//*************************************************************************

gop_op_generic_t *lio_flock_gop(lio_fd_t *fd, int rw_lock, char *id, int timeout)
{
    fd_lock_op_t *op;
    gop_op_generic_t *gop;

    tbx_type_malloc_clear(op, fd_lock_op_t, 1);

    op->fd = fd;
    op->id = id;
    op->rw_lock = rw_lock;
    op->timeout = timeout;
    tbx_apr_pool_create(&(op->mpool), NULL);
    apr_thread_mutex_create(&(op->lock), APR_THREAD_MUTEX_DEFAULT, op->mpool);

    gop = gop_tp_op_new(fd->lc->tpc_unlimited, NULL, lio_flock_fn, (void *)op, _flock_op_free, 1);
    gop_set_private(gop, op);  //** This is used to handle the abort operation

    return(gop);
}

//*************************************************************************
// lio_flock_abort_fn - Aborts the lock if it's running.  If it hasn't started it won't be tried.  If it's done there's
//     nothing to abort so it fails.
//*************************************************************************

static gop_op_status_t lio_flock_abort_fn(void *arg, int id)
{
    fd_lock_op_t *op = (fd_lock_op_t *)arg;
    gop_op_status_t status;

    apr_thread_mutex_lock(op->lock);
    if (op->lock_gop != NULL) {  //** It's running.  It can't be freed while we hold the lock.  The OS abort uses it until it's done
        status = gop_sync_exec_status(os_abort_lock_user_object(op->fd->lc->os, op->lock_gop));
    } else if (op->finished == 0) {  //** It hasn't been tried yet so make sure it isn't
        op->aborted = 1;
        status = gop_success_status;
    } else {
        status = gop_failure_status;
    }
    apr_thread_mutex_unlock(op->lock);

    return(status);
}

//*************************************************************************
// lio_flock_abort_gop - Aborts an ongoing FD lock operation.  The lock's gop can't be freed until this one is done.
//*************************************************************************

gop_op_generic_t *lio_flock_abort_gop(lio_fd_t *fd, gop_op_generic_t *gop)
{
    return(gop_tp_op_new(fd->lc->tpc_unlimited, NULL, lio_flock_abort_fn, gop_get_private(gop), NULL, 1));
}


//*************************************************************************
// lio_open_gop - Attempt to open the object for R/W
//*************************************************************************

typedef struct {
    char *id;
    lio_config_t *lc;
    lio_creds_t *creds;
    char *path;
    lio_fd_t **fd;
    int max_wait;
    int mode;
    const char **attr_extra;  //** Attributes to add if the file's created
    const char **val_extra;
    int *v_size_extra;
    int n_extra;
} lio_fd_op_t;

//*************************************************************************

int lio_wq_enable(lio_fd_t *fd, int max_in_flight)
{
    wq_context_t *ctx;
    int throwaway = 0;

    //** A FIFO or socket has nothing to sort or merge, and each handle has its own local end, so its I/O isn't queued
    if (fd->fh->is_special) return(0);

    //** Make it outside the lock in case we're dumping to not trigger a deadlock
    ctx = wq_context_create(fd, max_in_flight);
    segment_lock(fd->fh->seg);
    if (!fd->fh->wq_ctx) {
        fd->fh->wq_ctx = ctx;
        log_printf(15, "wq_ctx=%p\n", fd->fh->wq_ctx);
    } else {
         throwaway = 1;
    }
    segment_unlock(fd->fh->seg);

    if (throwaway) wq_context_destroy(ctx);

    if (fd->fh->wq_ctx == NULL) return(1);

    fd->read_gop = lio_read_ex_gop_wq;
    fd->write_gop = lio_write_ex_gop_wq;
    log_printf(15, "wq enabeled\n");

    return(0);
}


//*************************************************************************
// lio_append_enable - Turns append mode on or off for an open file.
//    It's the same as opening it with or without the append flag and only
//    affects writes submitted after this.
//*************************************************************************

void lio_append_enable(lio_fd_t *fd, int enable)
{
    segment_lock(fd->fh->seg);
    if (enable) {
        fd->mode |= LIO_APPEND_MODE;
    } else {
        fd->mode &= ~LIO_APPEND_MODE;
    }
    segment_unlock(fd->fh->seg);
}

//*************************************************************************
// lio_nonblock_enable - Turns O_NONBLOCK on or off for an open file, like fcntl(F_SETFL).
//    It only changes anything for a FIFO or socket.  Their reads and writes then
//    fail with EAGAIN instead of waiting.  Returns 0 or -errno.
//*************************************************************************

int lio_nonblock_enable(lio_fd_t *fd, int enable)
{
    int flags, err;

    err = 0;
    segment_lock(fd->fh->seg);
    if (fd->sfd != -1) {
        flags = fcntl(fd->sfd, F_GETFL);
        if ((flags == -1) || (fcntl(fd->sfd, F_SETFL, (enable) ? (flags | O_NONBLOCK) : (flags & ~O_NONBLOCK)) == -1)) err = (errno > 0) ? -errno : -EIO;
    }
    if (err == 0) {
        if (enable) {
            fd->mode |= LIO_NONBLOCK_MODE;
        } else {
            fd->mode &= ~LIO_NONBLOCK_MODE;
        }
    }
    segment_unlock(fd->fh->seg);

    return(err);
}

//*************************************************************************
// _lio_metadata_io_fn - Function that does the actual R/W for data in metadata
//    NOTE: Assumes the file lock is already heldd and that the metadata buffer
//          can handle any write passed in
//*************************************************************************

int _lio_metadata_io_fn(lio_rw_op_t *op, int rw_mode)
{
    int i;
    ex_off_t bpos, n, nblank;
    tbx_tbuf_t tbmd, tbzero;
    lio_file_handle_t *fh = op->fd->fh;
    ex_tbx_iovec_t *iov = op->iov;

    bpos = op->boff;
    tbx_tbuf_single(&tbmd, fh->data_size, fh->data);
    if (rw_mode == 0) { //** Read mode
        for (i=0; i<op->n_iov; i++) {
            n = fh->data_size - iov[i].offset;  //** This is how much we have
            if (n < 0) n = 0;
            if (n > iov[i].len) n = iov[i].len;
            if (n > 0) tbx_tbuf_copy(&tbmd, iov[i].offset, op->buffer, bpos, n, 1);

            //** The file could have been truncated after the size was checked.  If so blank the rest so we don't hand back whatever
            //** happened to be in the buffer.  The buffer can be smaller than the range if there's some readahead.
            nblank = iov[i].len - n;
            if ((bpos + n + nblank) > (ex_off_t)tbx_tbuf_size(op->buffer)) nblank = tbx_tbuf_size(op->buffer) - bpos - n;
            if (nblank > 0) {
                tbx_tbuf_single(&tbzero, nblank, NULL);  //** Copying from a NULL buffer blanks the destination
                tbx_tbuf_copy(&tbzero, 0, op->buffer, bpos + n, nblank, 1);
            }

            bpos += iov[i].len;
        }
    } else { //** Write mode
        for (i=0; i<op->n_iov; i++) {
            tbx_tbuf_copy(op->buffer, bpos, &tbmd, iov[i].offset, iov[i].len, 1);
            bpos += iov[i].len;
        }
    }
    return(0);
}

//***********************************************************************
//  _metadata_free - Releases the data
//***********************************************************************

void _metadata_free(lio_file_handle_t  *fh)
{
    if (fh->data) {
        tbx_free(fh->data);
        fh->data = NULL;
        fh->max_data_allocated = fh->data_size = -1;
    }
}

//***********************************************************************
// _metadata_grow - Grows the space for storing metadata
//***********************************************************************

void _metadata_grow(lio_file_handle_t  *fh, ex_off_t new_size)
{
    if (new_size == 0) {
        if (fh->data) tbx_free(fh->data);
        fh->data = NULL;
        fh->max_data_allocated = fh->data_size = 0;
    } else {
        fh->max_data_allocated = new_size;
        if (fh->data) {
            tbx_type_realloc(fh->data, char, new_size);
        } else {
            tbx_type_malloc(fh->data, char, new_size);
        }

        if (fh->data_size == -1) {
            memset(fh->data, 0, new_size);
        } else {
            memset(fh->data + fh->data_size, 0, new_size - fh->data_size);
        }
    }
}

//*************************************************************************
// _lio_wait_for_tier_change_ok - Flags we want to make a tier change
//      and waits for the Ok
//
//    NOTE: The fh lock is held on entry and it's release/reacquired
//*************************************************************************

int _lio_wait_for_tier_change_ok(lio_file_handle_t *fh)
{
    int skip = 0;

    segment_lock(fh->seg);
    if (fh->adjust_tier_pending > 0) {  //** Someone else is adjusting the tier so wait for them to complete
        do {
            segment_unlock(fh->seg);
            apr_thread_cond_wait(fh->cond, fh->lock);
            segment_lock(fh->seg);
        } while (fh->adjust_tier_pending != 0);
        skip = 1;
    } else {  //** We are going to be doing the adjusting
        fh->adjust_tier_pending++;
        if (fh->in_flight != 0) { //** Got to wait
            do {
                segment_unlock(fh->seg);
                apr_thread_cond_wait(fh->cond, fh->lock);
                segment_lock(fh->seg);
            } while (fh->in_flight != 0);
        }
    }
    segment_unlock(fh->seg);

    return(skip);
}

//*************************************************************************
// _lio_release_tier_change_flag - Release the Tier change flag
//*************************************************************************

void _lio_release_tier_change_flag(lio_file_handle_t *fh)
{
    segment_lock(fh->seg);
    fh->adjust_tier_pending--;
    apr_thread_cond_broadcast(fh->cond);  //** Wake up everybody listening.  They could all be waiting on this and won't get another notice
    segment_unlock(fh->seg);
}

//*************************************************************************
// lio_wait_for_tier_change - Waits for anyone that's changing tiers to finish
//
//    A tier change can't start until there's nothing in flight.  So all new I/O needs to
//    get in line behind it or it might never get a turn.  This has to be done when the op
//    is created, before it uses the file size to check for EOF or find where to append.
//    The tier change is usually part of a truncate, so the size is about to change.
//
//    NOTE: The fh lock can't be held.
//*************************************************************************

void lio_wait_for_tier_change(lio_file_handle_t *fh)
{
    if (fh->adjust_tier_pending == 0) return;  //** If it gets set after this then we were just in line first

    apr_thread_mutex_lock(fh->lock);
    while (fh->adjust_tier_pending > 0) {
        apr_thread_cond_wait(fh->cond, fh->lock);
    }
    apr_thread_mutex_unlock(fh->lock);
}

//*************************************************************************
// _lio_resize_start/_lio_resize_end - Used by appends and truncates to take turns
//
//    An append has to land at the end of the file.  So the size can't change between
//    looking it up and the write finishing, which is done without the fh lock if the data
//    is in the segment.  It's first come first served so no one can get starved.
//
//    NOTE: The fh lock is held on entry and _lio_resize_start can release/reacquire it
//*************************************************************************

void _lio_resize_start(lio_file_handle_t *fh)
{
    unsigned int ticket = fh->resize_ticket++;

    while (fh->resize_serving != ticket) {
        apr_thread_cond_wait(fh->cond, fh->lock);
    }
}

//*************************************************************************

void _lio_resize_end(lio_file_handle_t *fh)
{
    fh->resize_serving++;
    apr_thread_cond_broadcast(fh->cond);
}

//*************************************************************************
// _lio_append_offset - Returns where an append should go
//
//    NOTE: The fh lock is held and it's our turn to resize
//*************************************************************************

ex_off_t _lio_append_offset(lio_file_handle_t *fh)
{
    ex_off_t n;

    if (fh->data_size >= 0) return(fh->data_size);

    n = segment_size(fh->seg);
    if ((fh->stream) && (fh->stream->offset_end >= n)) n = fh->stream->offset_end + 1;
    return(n);
}

//*************************************************************************
//  _lio_adjust_data_snap - Update the (meta)data info when flipping tiers
//*************************************************************************

int _lio_adjust_data_snap(lio_fd_t *fd, ex_off_t new_size, ex_off_t *used)
{
    lio_file_handle_t *fh = fd->fh;
    int err, i;
    tbx_tbuf_t tbuf;
    ex_tbx_iovec_t iov;
    ex_off_t n;
    int n_attrs = 2;
    char *key[2] = { "system.exnode.size", "system.exnode.data" };
    char *val[2];
    int v_size[2];
    char buffer[128];

    //** The stream buffer isn't used for data stored as metadata so flush and empty it.  Otherwise it'd be out of date if we switch back
    if ((fh->stream) && (_stream_drop(fd) != OP_STATE_SUCCESS)) return(OP_STATE_FAILURE);

    //** Get the data from the segment
    n = segment_size(fh->seg);
    iov.len = (n>new_size) ? new_size : n;  iov.offset = 0;
    *used = iov.len;
    _metadata_free(fh);
    if (new_size > 0) {
        _metadata_grow(fh, new_size);
    }
    tbx_tbuf_single(&tbuf, new_size, fh->data);
    //** The segment can be empty, like a big file opened with O_TRUNC.  A 0 byte read is an error so skip it.  The buffer's already zeroed
    err = (iov.len > 0) ? gop_sync_exec(segment_read(fh->seg, fh->lc->da, NULL, 1, &iov, &tbuf, 0, fh->lc->timeout)) : OP_STATE_SUCCESS;
    if (err != OP_STATE_SUCCESS) return(OP_STATE_FAILURE);

    //** Now store the data as metadata
    i = 0;
    sprintf(buffer, XOT, *used);
    val[i] = buffer;
    v_size[i] = strlen(val[i]);

    i = 1;
    val[i] = fh->data;
    v_size[i] = *used;

    //**Uppdate the attrs -- the calling program will clean up the other side if we are successful
    if (fd->ofd) {
        err = lio_multiple_setattr_fd_op(fh->lc, fd->creds, fd->ofd, key, (void **)val, v_size, n_attrs);
    } else {
        err = lio_multiple_setattr_op(fh->lc, fd->creds, fh->fname, NULL, key, (void **)val, v_size, n_attrs);
    }
    if (err != OP_STATE_SUCCESS) {
        log_printf(0, "ERROR updating exnode+attrs! fname=%s\n", fd->path);
    }

    return(err);
}

//*************************************************************************
//  _lio_adjust_segment_snap - Update the segment info when flipping tiers
//*************************************************************************

int _lio_adjust_segment_snap(lio_fd_t *fd)
{
    lio_file_handle_t *fh = fd->fh;
    int err;
    tbx_tbuf_t tbuf;
    ex_tbx_iovec_t iov;

    //** See if we need to flush the stream
    if ((fh->stream) && (_stream_flush(fd) != OP_STATE_SUCCESS)) return(OP_STATE_FAILURE);

    //** copy the data to the segment
    tbx_tbuf_single(&tbuf, fh->data_size, fh->data);
    iov.len = fh->data_size; iov.offset = 0;
    err = gop_sync_exec(segment_write(fh->seg, fh->lc->da, NULL, 1, &iov, &tbuf, 0, fh->lc->timeout));
    if (err != OP_STATE_SUCCESS) return(OP_STATE_FAILURE);

     //** Now store the updated exnode bits
     err = lio_update_exnode_attrs_full(fd, NULL, 0);
     err = (err < 2) ? OP_STATE_SUCCESS : OP_STATE_FAILURE;  //** A 1 is just that there are error counts.  It was still stored.
     return(err);
}

//*************************************************************************
//  _lio_adjust_data_tier - Shuffles the *existing* data to the appropriate
//     Tier based on the new size.  The files size itself is not adjusted.
//     The new_size is justused to determine which tier the data should
//     be located.
//
//     If someone else is already changing tiers it waits for them to finish and
//     leaves the data where they put it, and *skipped is set to 1.  Then the data
//     can be in either tier, since another change could have gotten in before
//     we got the lock back.
//
//  Return - If the data is shuffled it returns 1 otherwise 0 and always
//     sets teh modified flag on the FH.
//
//  NOTE: Assumes the fh lock is held.  It's released while waiting.
//*************************************************************************

static int _lio_adjust_data_tier(lio_fd_t *fd, ex_off_t new_size, int *skipped)
{
    lio_file_handle_t *fh = fd->fh;
    int err, changed;
    ex_off_t used;

    changed = 0;
    *skipped = 0;

    if (new_size > fh->lc->small_files_in_metadata_max_size) {  //** Needs to be in the segment tier
        if (fh->data_size == 0) {  //** Currently empty
            fh->data_size = -1;  //** Flags that the new size is to dump it into the segment
        } else if (fh->data_size > 0) { //** Need to move it to the segment
            if ((*skipped = _lio_wait_for_tier_change_ok(fh)) == 0) {
                //** copy the data to the segment
                err = _lio_adjust_segment_snap(fd);
                if (err == OP_STATE_SUCCESS) {
                    changed = 1;
                    tbx_atomic_set(fh->modified, 1);  //** Flag it as modified
                    _metadata_free(fh);
                } else {  //** The data's staying in the metadata so get rid of anything that made it to the segment
                    gop_sync_exec(lio_segment_truncate(fh->seg, fh->lc->da, 0, fh->lc->timeout));
                    tbx_atomic_set(fh->modified, 1);  //** We could have stored an exnode that uses what we just removed
                }
                _lio_release_tier_change_flag(fh);
            }
        }
    } else { //** Needs to be in the data tier
        if (fh->data_size < 0) {   //** Currently in the segment
            if ((*skipped = _lio_wait_for_tier_change_ok(fh)) == 0) {
                //** Get the data from the segment
                err = _lio_adjust_data_snap(fd, new_size, &used);
                if (err == OP_STATE_SUCCESS) {
                    //** The segment has to be emptied.  Anything left in it comes back when the file grows into the segment
                    //** again, since nothing's copied there when the metadata's empty, and only part of it is when it isn't.
                    //** A depot that can't release its space fails the truncate even though the size changed.  That's fine.
                    if ((gop_sync_exec(lio_segment_truncate(fh->seg, fh->lc->da, 0, fh->lc->timeout)) != OP_STATE_SUCCESS) && (segment_size(fh->seg) != 0)) {
                        //** Keep the data in the segment and put back the attributes the snap changed
                        log_printf(0, "ERROR: Unable to empty the segment so the data stays there! fname=%s size=" XOT "\n", fd->path, segment_size(fh->seg));
                        _metadata_free(fh);
                        fh->max_data_allocated = fh->data_size = -1;
                        if (lio_update_exnode_attrs(fd, NULL) > 1) log_printf(0, "ERROR: Unable to restore the attributes! fname=%s\n", fd->path);
                    } else {
                        changed = 1;
                        tbx_atomic_set(fh->modified, 1);  //** Flag it as modified
                        fh->max_data_allocated = new_size;
                        fh->data_size = used;
                    }
                }
                _lio_release_tier_change_flag(fh);
            }
        } else if (fh->max_data_allocated < new_size) { //** Need to grow it
            _metadata_grow(fh, new_size);
        }
    }

    return(changed);
}

//*************************************************************************
//  lio_adjust_data_tier - Same as above but it can get the lock
//*************************************************************************

int lio_adjust_data_tier(lio_fd_t *fd, ex_off_t new_size, int do_lock)
{
    int changed, skipped;

    if (do_lock) apr_thread_mutex_lock(fd->fh->lock);
    changed = _lio_adjust_data_tier(fd, new_size, &skipped);
    if (do_lock) apr_thread_mutex_unlock(fd->fh->lock);

    return(changed);
}

//*************************************************************************
// _lio_set_data_tier - Same as lio_adjust_data_tier but it fails if the data
//    didn't end up in the tier that goes with the new size.  The data is still
//    good and where it was.  But a caller that's about to put data directly in
//    the new tier can't, since no one will ever look there for it.
//
//    If someone else was changing tiers we wait for them and then look again,
//    since another change can get in before we have the lock back.  Only a move
//    into the metadata can wait.  A move into the segment never does, since
//    nothing's in flight while the data's in the metadata.  Before, a local2lio
//    copy with truncate failed if, while it waited for another move into the
//    metadata, a write moved the data back to the segment, and a truncate left
//    the small file in the segment.
//
//    NOTE: Assumes the fh lock is held.  Use lio_set_data_tier if it isn't.
//*************************************************************************

int _lio_set_data_tier(lio_fd_t *fd, ex_off_t new_size)
{
    int want_segment, skipped;

    want_segment = (new_size > fd->fh->lc->small_files_in_metadata_max_size) ? 1 : 0;
    do {
        _lio_adjust_data_tier(fd, new_size, &skipped);
        if (want_segment == (fd->fh->data_size == -1)) return(OP_STATE_SUCCESS);
    } while (skipped);  //** It was left to someone else so it could be in either tier

    log_printf(0, "ERROR: Unable to move the data to the %s! fname=%s new_size=" XOT "\n", ((want_segment) ? "segment" : "metadata"), fd->path, new_size);
    return(OP_STATE_FAILURE);
}

//*************************************************************************

int lio_set_data_tier(lio_fd_t *fd, ex_off_t new_size)
{
    int err;

    apr_thread_mutex_lock(fd->fh->lock);
    err = _lio_set_data_tier(fd, new_size);
    apr_thread_mutex_unlock(fd->fh->lock);

    return(err);
}

//*************************************************************************
// _lio_dec_in_flight_and_unlock - Dec's the in_flight counter and also
//    releases the segment_lock().  If needed it will reqcuire the locks
//    to notify a pending adjust tier call.
//
//    **NOTE: we have the segment and fd->fh lock on entry! **
//*************************************************************************

void _lio_dec_in_flight_and_unlock(lio_fd_t *fd, int in_flight)
{
    fd->fh->in_flight -= in_flight;
    if ((fd->fh->adjust_tier_pending > 0) && (fd->fh->in_flight == 0)) {
        //** Make sure the condition is still valid
        if ((fd->fh->adjust_tier_pending > 0) && (fd->fh->in_flight == 0)) {
            apr_thread_cond_broadcast(fd->fh->cond);
        }
        segment_unlock(fd->fh->seg);
        apr_thread_mutex_unlock(fd->fh->lock);
    } else {
        segment_unlock(fd->fh->seg);
        apr_thread_mutex_unlock(fd->fh->lock);
    }
}

//*************************************************************************
// _lio_segment_hold - Keeps the data in the segment while it's used without the
//    fh lock.  It's the same in_flight count a read or write uses.  Returns 1 if the
//    data's in the segment and is now held there.  Otherwise it's in the metadata
//    and 0 is returned.  Release a hold with lio_segment_release.
//
//    NOTE: The fh lock is held.  A tier change waits for the holds to go, so don't
//       ask for one on a file you have a hold on.
//*************************************************************************

static int _lio_segment_hold(lio_file_handle_t *fh)
{
    if (fh->data_size != -1) return(0);
    fh->in_flight++;
    return(1);
}

//*************************************************************************
// lio_segment_hold_tier - Moves the data to the segment if needed and holds it there
//*************************************************************************

static int lio_segment_hold_tier(lio_fd_t *fd)
{
    int err;

    apr_thread_mutex_lock(fd->fh->lock);
    err = _lio_set_data_tier(fd, fd->fh->lc->small_files_in_metadata_max_size+1);
    if (err == OP_STATE_SUCCESS) _lio_segment_hold(fd->fh);  //** It's in the segment or we'd have gotten an error
    apr_thread_mutex_unlock(fd->fh->lock);

    return(err);
}

//*************************************************************************
// lio_segment_release - Releases a hold made by _lio_segment_hold
//*************************************************************************

static void lio_segment_release(lio_fd_t *fd)
{
    apr_thread_mutex_lock(fd->fh->lock);
    segment_lock(fd->fh->seg);
    _lio_dec_in_flight_and_unlock(fd, 1);
}

//*************************************************************************
// lio_tier_check_and_handle - checks if the data tier needs to be adjusted
//     If so it will do that and also handle the request if the tier
//     is in the metadata
//
//     If the operation was handled internally then OP_STATE_SUCCESS is returned.
//     OP_STATE_RETRY means the data is in the segment and the caller should handle it
//     and OP_STATE_FAILURE that the tier couldn't be changed so it can't be done.
//     An append that would go past the biggest a file can be, lc->max_file_size, returns
//     -EFBIG.  The other writes are checked when they're made.  An append's offset isn't
//     known until now.  It isn't cut short like write() would since its range is set.
//
//     NOTE: If it's an append the caller needs to call _lio_resize_end when finished
//         no matter what's returned.
//*************************************************************************

int lio_tier_check_and_handle(lio_rw_op_t *op, int rw_mode, int *in_flight)
{
    int i;
    ex_off_t oend, n;
    lio_file_handle_t *fh = op->fd->fh;
    ex_tbx_iovec_t *iov = op->iov;

    *in_flight = 1;

    //** Check and handle reads
    apr_thread_mutex_lock(fh->lock);
    if (rw_mode == 0) {
        if (fh->data_size == -1) { //** Kick out the data is in in the segment
            fh->in_flight += 1;
            apr_thread_mutex_unlock(fh->lock);
            return(OP_STATE_RETRY);   //** Nothing to do so return
        }

        //** If we made it here then it's in the buffer to handle them
        _lio_metadata_io_fn(op, rw_mode);
        apr_thread_mutex_unlock(fh->lock);
        *in_flight = 0;
        return(OP_STATE_SUCCESS);
    }

    //** If it's an append wait for our turn and then we can get the offset
    if (op->append) {
        _lio_resize_start(fh);
        iov[0].offset = _lio_append_offset(fh);
        if (iov[0].len > fh->lc->max_file_size - iov[0].offset) {  //** It would go past the biggest a file can be
            log_printf(1, "ERROR: The append goes past max_file_size! fname=%s offset=" XOT " len=" XOT "\n", op->fd->path, iov[0].offset, iov[0].len);
            apr_thread_mutex_unlock(fh->lock);
            *in_flight = 0;
            return(-EFBIG);
        }
    }

    //** Flag it as modified.  We have to have the lock to do this.  Flushing data stored as metadata clears the flag, so if it was
    //** done before getting the lock a flush that's already running would clear it and then our data would never get stored.
    tbx_atomic_set(fh->modified, 1);
    fh->mtime_is_set = 0;  //** Writing changes the modify time

    //** See which tier the data sits in
    if (fh->data_size == -1) {  //**Stored in the segment
        fh->in_flight += 1;
        apr_thread_mutex_unlock(fh->lock);
        return(OP_STATE_RETRY);   //** Nothing to do so return
    }

    //** IF we made it here then we should be in the metadata buffer

    //** Find the largest size to see if we need to grow it or switch tiers
    oend = iov[0].offset + iov[0].len;
    for (i=1; i<op->n_iov; i++) {
        n = iov[i].offset + iov[i].len;
        if (n > oend) oend = n;
    }

    if (oend > fh->lc->small_files_in_metadata_max_size) { //** Need to flip tiers
        if (_lio_set_data_tier(op->fd, oend) != OP_STATE_SUCCESS) {
            apr_thread_mutex_unlock(fh->lock);
            *in_flight = 0;
            return(OP_STATE_FAILURE);
        }
    } else { //** We handle it in the data tier
        if (oend > fh->max_data_allocated) { //** Need to grow the space
            _metadata_grow(fh, oend);
        }
        if (oend > fh->data_size) fh->data_size = oend;
        _lio_metadata_io_fn(op, rw_mode);
        apr_thread_mutex_unlock(fh->lock);
        *in_flight = 0;
        return(OP_STATE_SUCCESS);
    }

    fh->in_flight += *in_flight;
    apr_thread_mutex_unlock(fh->lock);
    return(OP_STATE_RETRY);
}

//*************************************************************************
//  special_open - Just used for FIFO SOCKET files and only via native or LD_PRELOAD.
//     FUSE directly handles it bypassing the framework
//
//     With LIO_NONBLOCK_MODE it's opened with O_NONBLOCK, like open().  Then a FIFO opened for reading doesn't wait for
//     a writer, and one opened for writing fails with ENXIO if there's no reader.
//
//     Returns 0 or -errno.
//*************************************************************************

int special_open(lio_fd_t *fd, int flags, int is_special, ex_id_t ino)
{
    mode_t mode;
    int myflags;
    char sfname[OS_PATH_MAX];
    dev_t dev = 0;

    snprintf(sfname, OS_PATH_MAX-1, "%s" XIDT, fd->lc->special_file_prefix, ino);
    if ((flags & LIO_RW_MODE) == LIO_RW_MODE) {
        myflags = O_RDWR;
    } else if (flags & LIO_WRITE_MODE) {
        myflags = O_WRONLY;
    } else {
        myflags = O_RDONLY;
    }
    if (flags & LIO_NONBLOCK_MODE) myflags |= O_NONBLOCK;

    fd->sfd = tbx_io_open(sfname, myflags);
    if (fd->sfd != -1) return(0);
    if (errno != ENOENT) return((errno > 0) ? -errno : -EIO);  //** It's there.  Like ENXIO for a writer with no reader

    //** The special file inode doesn't exist so got to make it.  Another open, here or in another process, could have just made it.
    mode = (is_special & OS_OBJECT_FIFO_FLAG) ? S_IFIFO : S_IFSOCK;
    mode |= S_IRUSR|S_IWUSR;
    if ((tbx_io_mknod(sfname, mode, dev) == -1) && (errno != EEXIST)) return((errno > 0) ? -errno : -EIO);

    //** If we made it here then we should have a proper special file
    fd->sfd = tbx_io_open(sfname, myflags);
    if (fd->sfd == -1) return((errno > 0) ? -errno : -EIO);

    return(0);
}

//*************************************************************************
// lio_open_special_end - Opens the local end of a FIFO or socket that was opened with LIO_DEFER_SPECIAL_MODE.  Opening
//    a FIFO waits until its other end is opened, unless it's LIO_NONBLOCK_MODE.  Anything that waits on the open, like
//    lio_fs_open()'s hold on the path, should be done first.  Otherwise it does nothing.
//
//    Returns 0 or -errno.  The file's still open on an error.
//*************************************************************************

int lio_open_special_end(lio_fd_t *fd)
{
    int err;

    if ((fd->fh->is_special == 0) || (fd->sfd != -1)) return(0);

    err = special_open(fd, fd->mode, fd->fh->is_special, fd->fh->ino);
    if (err != 0) log_printf(0, "ERROR: Failed opening the special file! fname=%s is_special=%d errno=%d\n", fd->path, fd->fh->is_special, -err);
    return(err);
}

//*************************************************************************
// _open_special_end - Opens the local end of a FIFO or socket for lio_myopen_fn().  It's done last, once nothing's
//    locked.  Opening a FIFO waits until its other end is opened, and that can be another thread in this process
//    opening the same file, which needs the same locks.  With LIO_DEFER_SPECIAL_MODE the caller does it instead.
//
//    Returns 0, or -errno after closing the file, which also frees its path.
//*************************************************************************

static int _open_special_end(lio_fd_op_t *op, lio_fd_t *fd, int is_special)
{
    int err;

    if (op->mode & LIO_DEFER_SPECIAL_MODE) return(0);
    if ((err = special_open(fd, op->mode, is_special, fd->fh->ino)) == 0) return(0);

    log_printf(0, "ERROR: Failed opening the special file! fname=%s is_special=%d errno=%d\n", fd->path, is_special, -err);
    notify_printf(op->lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d errno=%d\n", fd->path, op->mode, -err);  //** Before the path's freed
    gop_sync_exec(lio_close_gop(fd));
    *op->fd = NULL;
    return(err);
}

//*************************************************************************

void _open_exists_inode(lio_config_t *lc, lio_creds_t *creds, const char *fname, int *ftype, ex_id_t *inode)
{
    char *keys[2] = { "os.type", "system.inode" };
    char *val[2];
    int v_size[2];
    int err;
    v_size[0] = -lc->max_attr; v_size[1] = -lc->max_attr;
    val[0] = NULL; val[1] = NULL;

    *ftype = 0;
    *inode = 0;
    err = lio_get_multiple_attrs(lc, creds, fname, NULL, keys, (void **)val, v_size, 2, 1);
    if (err != OP_STATE_SUCCESS) goto finished;

    if (val[0] != NULL) sscanf(val[0], "%d", ftype);

    if (val[1] != NULL) sscanf(val[1], XIDT, inode);

finished:
    if (val[0] != NULL) tbx_free(val[0]);
    if (val[1] != NULL) tbx_free(val[1]);
    return;
}

//*************************************************************************
// _lio_open_truncate - Truncates the file as part of opening it
//
//    OP_STATE_FAILURE is only returned if the data is still there.  If it just
//    failed on a depot the internal structs are correct and we can keep going.
//
//    NOTE: The fh lock is held on entry and it can be released/reacquired
//*************************************************************************

int _lio_open_truncate(lio_fd_t *fd)
{
    lio_segment_errors_t serr;

    fd->fh->mtime_is_set = 0;  //** Truncating changes the modify time
    if (gop_sync_exec(lio_truncate_full_gop(fd, 0, 0)) != OP_STATE_SUCCESS) {
        log_printf(1, "ERROR with lio_truncate! fname=%s\n", fd->path);
        if (_lio_append_offset(fd->fh) > 0) return(OP_STATE_FAILURE);
    }

    //** We just truncated the file and removed all the allocations so let's update the exnode in the lserver
    memset(&serr, 0, sizeof(serr));  //** There aren't any errors to post
    if (lio_update_exnode_attrs(fd, &serr) > 1) {  //** There was a problem with the update but we won't kick out since we will try again on file close
        log_printf(0, "ERROR updating exnode during open() with truncate flag! fname=%s\n", fd->path);
    }

    return(OP_STATE_SUCCESS);
}

//*************************************************************************

gop_op_status_t lio_myopen_fn(void *arg, int id)
{
    lio_fd_op_t *op = (lio_fd_op_t *)arg;
    lio_config_t *lc = op->lc;
    lio_file_handle_t *fh;
    lio_fd_t *fd;
    char *exnode, *data;
    ex_id_t ino, ino_lookup;
    ex_off_t data_size, fsize, bsize, n;
    lio_exnode_exchange_t *exp;
    gop_op_status_t status;
    char rpath[OS_PATH_MAX], target[OS_PATH_MAX];
    int dtype, err, exec_flag, is_special, rw_mode, do_lock, ilock_mode, tries, links;
    int create_tries = 0;
    int ocl_slot = -1;
    const int max_tries = 10;  //** For when what we're opening keeps getting replaced while we look it up
    const int max_links = 40;  //** Links followed before it's ELOOP, like Linux

    status = gop_success_status;

    CIO_DEBUG_NOTIFY("OPEN: fname=%s START\n", op->path);

look_again:  //** Someone else made it while we were.  See below
    //** Check if it exists
    _open_exists_inode(lc, op->creds, op->path, &dtype, &ino);

    //** If it's a symlink switch to what it points to.  The symlink has its own inode so if we used that we'd end up with
    //** 2 file handles using the same segment if the file is also opened by name.
    //** The realpath follows every link that leads somewhere.  A broken link's realpath is the link itself since there's
    //** nothing to follow, so then we read where it points and go on from there, like open().  What it ends at can be
    //** missing, which O_CREAT makes and is ENOENT otherwise.  It's the same for a link another process is replacing right
    //** now.  If it's missing for a moment the realpath stops at its name, and by the time we look it's the new link,
    //** which we follow.  O_CREAT with O_EXCL fails on any link, like open(), so a link left where a file's being made
    //** can't send it somewhere else.
    if (dtype & OS_OBJECT_SYMLINK_FLAG) {
        if ((op->mode & (LIO_CREATE_MODE|LIO_EXCL_MODE)) == (LIO_CREATE_MODE|LIO_EXCL_MODE)) {
            log_printf(1, "ERROR: It's a symlink and EXCL is set! fname=%s\n", op->path);
            notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d STATUS=EEXIST\n", op->path, op->mode);
            tbx_free(op->path);
            *op->fd = NULL;
            _op_set_status(status, OP_STATE_FAILURE, -EEXIST);
            return(status);
        }

        snprintf(target, sizeof(target), "%s", op->path);
        for (links=0; ; links++) {
            if (lio_realpath(lc, op->creds, target, rpath) != 0) {  //** What it points to is in a directory that's not there
                err = (links == 0) ? EIO : ENOENT;
                goto no_realpath;
            }
            _open_exists_inode(lc, op->creds, rpath, &dtype, &ino);
            if ((dtype & OS_OBJECT_SYMLINK_FLAG) == 0) break;   //** Got to what it points to, or to a missing name
            if (links >= max_links) {
                log_printf(1, "ERROR: Too many links! fname=%s rpath=%s\n", op->path, rpath);
                notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d STATUS=ELOOP\n", op->path, op->mode);
                tbx_free(op->path);
                *op->fd = NULL;
                _op_set_status(status, OP_STATE_FAILURE, -ELOOP);
                return(status);
            }
            if (lio_symlink_target(lc, op->creds, rpath, target) != 0) {  //** It was just removed so look again
                snprintf(target, sizeof(target), "%s", rpath);
            }
        }
        tbx_free(op->path);
        op->path = tbx_stk_strdup(rpath);
    }

    exec_flag = (LIO_EXEC_MODE & op->mode) ? OS_OBJECT_EXEC_FLAG : 0;  //** Peel off the exec flag for use on new files only
    do_lock = (LIO_ILOCK_MODE|LIO_ILOCK_TRACK_MODE) & op->mode;
    rw_mode = LIO_READ_MODE;

    //** It's only created if they asked for that.  Writing to it isn't enough, like open() without O_CREAT
    if ((dtype == 0) && ((op->mode & LIO_CREATE_MODE) == 0)) { //** No file so return an error
        info_printf(lio_ifd, 20, "Destination(%s) doesn't exist!\n", op->path);
        log_printf(1, "ERROR: Destination(%s) doesn't exist!\n", op->path);
        notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d STATUS=ENOENT\n", op->path, op->mode);
        tbx_free(op->path);
        *op->fd = NULL;
        _op_set_status(status, OP_STATE_FAILURE, -ENOENT);
        return(status);
    }

    if ((op->mode & (LIO_WRITE_MODE|LIO_CREATE_MODE)) != 0) {  //** Writing, or they want it created if it doesn't exist
        if (op->mode & LIO_WRITE_MODE) rw_mode = LIO_WRITE_MODE;  //** Making it doesn't make it a writer.  O_RDONLY|O_CREAT is read only, like open()
        if (dtype == 0) { //** Need to create it
            if (op->mode & LIO_FIFO_MODE) {
                dtype = OS_OBJECT_FIFO_FLAG;
                rw_mode = 0;
            } else if (op->mode & LIO_SOCKET_MODE) {
                dtype = OS_OBJECT_SOCKET_FLAG;
                rw_mode = 0;
            } else {
                dtype = OS_OBJECT_FILE_FLAG;
            }
            status = gop_sync_exec_status(lio_create_inode_gop(lc, op->creds, op->path, dtype|exec_flag, NULL, op->id, &ino, op->attr_extra, op->val_extra, op->v_size_extra, op->n_extra));
            if ((status.op_status != OP_STATE_SUCCESS) && (status.error_code == EEXIST) && ((op->mode & LIO_EXCL_MODE) == 0) && (create_tries < max_tries)) {
                //** Someone else made it after we looked.  Without O_EXCL we open theirs, like open().  Only one of us
                //** gets to make it, so otherwise everyone else racing to open it would fail.
                create_tries++;
                status = gop_success_status;
                goto look_again;
            }
            if (status.op_status != OP_STATE_SUCCESS) {
                if (status.error_code) {
                    info_printf(lio_ifd, 1, "ERROR creating file(%s) errno=%d!\n", op->path, status.error_code);
                    log_printf(1, "ERROR creating file(%s)! errno=%d\n", op->path, status.error_code);
                    notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d errno=%d\n", op->path, op->mode, status.error_code);
                    status.error_code = -status.error_code;
                } else {
                    info_printf(lio_ifd, 1, "ERROR creating file(%s)!\n", op->path);
                    log_printf(1, "ERROR creating file(%s)!\n", op->path);
                    notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d STATUS=EIO\n", op->path, op->mode);
                    _op_set_status(status, OP_STATE_FAILURE, -EIO);
                }
                tbx_free(op->path);
                *op->fd = NULL;
                return(status);
            }
        } else if ((dtype & OS_OBJECT_DIR_FLAG) > 0) { //** It's a dir so fail
            info_printf(lio_ifd, 1, "Destination(%s) is a dir!\n", op->path);
            log_printf(1, "ERROR: Destination(%s) is a dir!\n", op->path);
            notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d STATUS=EISDIR\n", op->path, op->mode);
            tbx_free(op->path);
            *op->fd = NULL;
            _op_set_status(status, OP_STATE_FAILURE, -EISDIR);
            return(status);
        } else if (op->mode & LIO_EXCL_MODE) { //** This file shouldn't exist with this flag so kick out
            info_printf(lio_ifd, 1, "ERROR file(%s) already exists and EXCL is set!\n", op->path);
            log_printf(1, "ERROR file(%s) already exists and EXCL is set!\n", op->path);
            notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d STATUS=EEXIST\n", op->path, op->mode);
            tbx_free(op->path);
            *op->fd = NULL;
            _op_set_status(status, OP_STATE_FAILURE, -EEXIST);
            return(status);
        }
    }

    if (dtype & (OS_OBJECT_FIFO_FLAG|OS_OBJECT_SOCKET_FLAG)) {
        rw_mode = 0;
        do_lock = 0;  //** Specifal files we don't lock
    }

    //** Make the space for the FD
    tbx_type_malloc_clear(fd, lio_fd_t, 1);
    tbx_random_get_bytes(&(fd->id), sizeof(fd->id));
    fd->path = op->path;
    fd->mode = op->mode;
    fd->creds = op->creds;
    fd->sfd = -1;
    fd->lc = lc;
    fd->ftype = dtype;
    fd->read_gop = lio_read_ex_gop_aio;
    fd->write_gop = lio_write_ex_gop_aio;

    //** Locking is enabled grab the file lock
    if (do_lock) {
        if (do_lock & LIO_ILOCK_MODE) { //** Normal R/W internal locks
            ilock_mode = (rw_mode == LIO_READ_MODE) ? OS_MODE_READ_BLOCKING : OS_MODE_WRITE_BLOCKING;
        } else {
            ilock_mode = OS_MODE_READ_BLOCKING;  //** Tracking mode just acquires a global read lock
        }
        err = gop_sync_exec(os_open_object(lc->os, fd->creds, fd->path, ilock_mode, op->id, &(fd->ofd), op->max_wait));
        if (err != OP_STATE_SUCCESS) {
            log_printf(15, "ERROR opening os object fname=%s\n", fd->path);
            tbx_free(fd);
            *op->fd = NULL;
            tbx_free(op->path);
            _op_set_status(status, OP_STATE_FAILURE, -EIO);
            return(status);
        }
    }

    //** Lock the Open/Close lock to sync.  The lock comes from the inode but loading the attributes gets the inode again.
    //** If the file was replaced since we looked it up they're different and we have the wrong lock, so switch and reload.
    //** If we didn't get an inode when we looked it up, there's nothing to compare.  A file without one gets a made up
    //** inode each time it's loaded so it would never match.
    exnode = NULL;
    data = NULL;
    for (tries=0; ; tries++) {
        ino_lookup = ino;
        ocl_slot = ino % lc->open_close_lock_size;
        apr_thread_mutex_lock(lc->open_close_lock[ocl_slot]);
        err = lio_load_file_handle_attrs(lc, op->creds, fd->path, op->id, fd->ofd, &ino, &exnode, &data, &data_size);
        if ((err != 0) || (ino_lookup == 0) || ((int)(ino % lc->open_close_lock_size) == ocl_slot)) break;
        apr_thread_mutex_unlock(lc->open_close_lock[ocl_slot]);
        if (data) tbx_free(data);
        if (exnode) tbx_free(exnode);
        exnode = NULL;
        data = NULL;
        if (tries >= max_tries) {
            log_printf(1, "ERROR: The file kept changing! fname=%s\n", op->path);
            err = 1;
            ocl_slot = -1;
            break;
        }
    }
    if (err != 0) {
        if (ocl_slot != -1) apr_thread_mutex_unlock(lc->open_close_lock[ocl_slot]);
        log_printf(1, "ERROR loading attributes! fname=%s\n", op->path);
        notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d STATUS=EIO\n", op->path, op->mode);
        if (fd->ofd) gop_sync_exec(os_close_object(lc->os, fd->ofd));
        tbx_free(fd);
        *op->fd = NULL;
        tbx_free(op->path);
        if (data) tbx_free(data);
        if (exnode) tbx_free(exnode);
        _op_set_status(status, OP_STATE_FAILURE, -EIO);
        return(status);
    }

    //** Handle special files.  Their local end is opened at the end, see _open_special_end()
    if (dtype & (OS_OBJECT_FIFO_FLAG|OS_OBJECT_SOCKET_FLAG)) {
        is_special = (dtype & OS_OBJECT_FIFO_FLAG) ? OS_OBJECT_FIFO_FLAG : OS_OBJECT_SOCKET_FLAG;
    } else {
        is_special = 0;
    }

    fd->rw_mode = rw_mode;  //** Now we know the R/W or special file mode

    //** Load the exnode and get the default view ID
    exp = lio_exnode_exchange_text_parse(exnode);
    if (exnode_exchange_get_default_view_id(exp) == 0) {  //** Make sure the vid is valid.
        apr_thread_mutex_unlock(lc->open_close_lock[ocl_slot]);
        log_printf(1, "ERROR loading exnode! fname=%s\n", op->path);
        fprintf(stderr, "ERROR loading exnode! fname=%s\n", op->path);
        notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d STATUS=EIO\n", op->path, op->mode);
        if (fd->ofd) gop_sync_exec(os_close_object(lc->os, fd->ofd));
        tbx_free(fd);
        *op->fd = NULL;
        tbx_free(op->path);
        if (data) tbx_free(data);
        if (exp) {
            lio_exnode_exchange_destroy(exp);
        } else if (exnode) {  //** It didn't parse so we still have the text
            tbx_free(exnode);
        }
        _op_set_status(status, OP_STATE_FAILURE, -EIO);
        return(status);
    }

    lio_lock(lc);
    fh = _lio_get_file_handle(lc, ino);
    log_printf(2, "fname=%s fh=%p\n", op->path, fh);

    if (fh != NULL) { //** Already open so just increment the ref count and return a new fd
        apr_thread_mutex_unlock(lc->open_close_lock[ocl_slot]);
        fh->ref_count++;
        fd->fh = fh;
        if (rw_mode == LIO_READ_MODE) {
            fh->ref_read++;
        } else if (rw_mode == LIO_WRITE_MODE) {
            fh->ref_write++;
        }
        lio_unlock(lc);
        *op->fd = fd;
        if (data) tbx_free(data);
        lio_exnode_exchange_destroy(exp);

        if ((op->mode & LIO_WRITE_MODE) && (op->mode & LIO_TRUNCATE_MODE)) { //** They want the file truncated also
            apr_thread_mutex_lock(fh->lock);
            err = _lio_open_truncate(fd);
            apr_thread_mutex_unlock(fh->lock);
            if (err != OP_STATE_SUCCESS) {  //** It still has the old data so we can't use it
                notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d STATUS=EIO\n", op->path, op->mode);
                gop_sync_exec(lio_close_gop(fd));  //** This also frees the path
                *op->fd = NULL;
                _op_set_status(status, OP_STATE_FAILURE, -EIO);
                return(status);
            }
        }

        if ((is_special) && ((err = _open_special_end(op, fd, is_special)) != 0)) {  //** Nothing's locked now
            _op_set_status(status, OP_STATE_FAILURE, err);
            return(status);
        }

        notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d STATUS=SUCCESS\n", op->path, op->mode);
        tbx_monitor_obj_message(&(fh->mo), "OPEN: fname=%s mode=%d ref_count=%d\n", op->path, op->mode, fh->ref_count);
        return(gop_success_status);
    }

    //** New file to open
    tbx_type_malloc_clear(fh, lio_file_handle_t, 1);
    fh->ino = ino;
    fh->ref_count++;
    if (rw_mode == LIO_READ_MODE) {
        fh->ref_read++;
    } else if (rw_mode == LIO_WRITE_MODE) {
        fh->ref_write++;
    }
    fh->lc = lc;
    fh->is_special = is_special;
    fh->fname = tbx_stk_strdup(fd->path);  //** This is never a symlink
    fh->data = data;
    fh->data_size = data_size;
    fh->max_data_allocated = data_size;
    fd->fh = fh;
    assert_result(tbx_apr_pool_create(&(fh->mpool), NULL), APR_SUCCESS);   //** These are used for data tiering
    apr_thread_mutex_create(&(fh->lock), APR_THREAD_MUTEX_DEFAULT, fh->mpool);
    apr_thread_cond_create(&(fh->cond), fh->mpool);

    //** Load it
    fh->ex = lio_exnode_create();
    if (lio_exnode_deserialize(fh->ex, exp, lc->ess) != 0) {
        log_printf(0, "ERROR: Bad exnode! fname=%s\n", fd->path);
        fprintf(stderr, "ERROR: Bad exnode! fname=%s\n", fd->path); fflush(stderr);
        _op_set_status(status, OP_STATE_FAILURE, -EIO);
        notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d STATUS=EIO\n", op->path, op->mode);
        goto cleanup;
    }

    //** Get the default view to use
    fh->seg = lio_exnode_default_get(fh->ex);
    if (fh->seg == NULL) {
        log_printf(0, "ERROR: No default segment!  Aborting! fname=%s\n", fd->path);
        fprintf(stderr, "ERROR: No default segment!  Aborting! fname=%s\n", fd->path); fflush(stderr);
        _op_set_status(status, OP_STATE_FAILURE, -EIO);
        notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s fd=" XIDT " mode=%d STATUS=EIO\n", op->path, fd->id, op->mode);
        goto cleanup;
    }

    fh->sid = segment_id(fh->seg);
    tbx_monitor_object_fill(&(fh->mo), MON_INDEX_LIO, fh->sid);
    tbx_monitor_obj_create(&(fh->mo), "OPEN: fname=%s mode=%d", op->path, op->mode);
    tbx_monitor_obj_reference(&(fh->mo), &(fh->seg->header.mo));
    tbx_monitor_obj_reference_chain(&(fh->mo));

    if ((lc->stream_buffer_max_size > 0) && (fh->is_special == 0)) {  //** See if we are enabling a stream buffeer
        //** Determine the buffer size based on the current load.  The total size is not really a cap but a tuning parameter
        n = tbx_list_key_count(lc->open_index);
        bsize = lc->stream_buffer_max_size;
        if ((lc->stream_buffer_total_size > 0) && ((lc->stream_buffer_max_size * n) > lc->stream_buffer_total_size)) {
            bsize = lc->stream_buffer_total_size / n;
            if (bsize < lc->stream_buffer_min_size) bsize = lc->stream_buffer_min_size;
        }
        n = sizeof(stream_buf_t) + bsize;
        tbx_malloc(fh->stream, n);
        memset(fh->stream, 0, n);
        fh->stream->offset = 0;
        fh->stream->offset_end = -1;
        fh->stream->used = 0;
        fh->stream->max_size = bsize;
        tbx_tbuf_single(&(fh->stream->tbuf), fh->stream->max_size, fh->stream->buf);
    }

    if (lc->calc_adler32) fh->write_table = tbx_list_create(0, &skiplist_compare_ex_off, NULL, NULL, NULL);

    //Add it to the file open table
    _lio_add_file_handle(lc, fh);

    fsize = lio_size(fd);  //** Get the size before we get the lock since it also does a lock

    apr_thread_mutex_lock(fh->lock);  //** Lock the fh while we finish up
    apr_thread_mutex_unlock(lc->open_close_lock[ocl_slot]);  //** Unlock the inode
    lio_unlock(lc);  //** Now we can release the lock since we have the fh locked and added to the open files

    *op->fd = fd;

    if ((op->mode & LIO_WRITE_MODE) > 0) {  //** For write mode we check for a few more flags
        if ((op->mode & LIO_TRUNCATE_MODE) > 0) { //** See if they want the file truncated also
            if (_lio_open_truncate(fd) != OP_STATE_SUCCESS) {  //** It still has the old data so we can't use it
                apr_thread_mutex_unlock(fh->lock);
                lio_exnode_exchange_destroy(exp);
                notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d STATUS=EIO\n", op->path, op->mode);
                gop_sync_exec(lio_close_gop(fd));  //** This also frees the path
                *op->fd = NULL;
                _op_set_status(status, OP_STATE_FAILURE, -EIO);
                return(status);
            }
            fsize = _lio_append_offset(fh);  //** The size from before the truncate would move the emptied file back to the segment
        }

        if ((op->mode & LIO_APPEND_MODE) > 0) { //** Append to the end of the file
            segment_lock(fh->seg);
            fd->curr_offset = 0;
            segment_unlock(fh->seg);
        }
    }

    lio_adjust_data_tier(fd, fsize, 0);  //** See if we need to move the data between teirs

    apr_thread_mutex_unlock(fh->lock);  //** Release the lock since we're done.

    lio_exnode_exchange_destroy(exp);  //** Clean up

    if ((is_special) && ((err = _open_special_end(op, fd, is_special)) != 0)) {  //** Nothing's locked now
        _op_set_status(status, OP_STATE_FAILURE, err);
        return(status);
    }

    notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s fd=" XIDT " mode=%d size=" XOT " STATUS=SUCCESS\n", op->path, fd->id, op->mode, fsize);
    return(status);

cleanup:  //** We only make it here on a failure
    log_printf(1, "ERROR in cleanup! fname=%s\n", op->path);

    if (ocl_slot != -1) apr_thread_mutex_unlock(lc->open_close_lock[ocl_slot]);
    lio_unlock(lc);

    notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d STATUS=ERROR\n", op->path, op->mode);

    lio_exnode_destroy(fh->ex);
    lio_exnode_exchange_destroy(exp);
    if (fd->ofd) gop_sync_exec(os_close_object(lc->os, fd->ofd));
    apr_thread_cond_destroy(fh->cond);
    tbx_apr_pool_destroy(fh->mpool);
    tbx_free(fd->path);
    if (fh->data) tbx_free(fh->data);
    if (fh->fname) tbx_free(fh->fname);
    tbx_free(fh);
    tbx_free(fd);
    *op->fd = NULL;

    return(status);

no_realpath:  //** Kick out since we can't map the file.  err has the errno
    log_printf(1, "ERROR: Unable to get the realpath! fname=%s target=%s\n", op->path, target);
    notify_printf(lc->notify, 1, op->creds, "OPEN: fname=%s mode=%d errno=%d\n", op->path, op->mode, err);
    tbx_free(op->path);
    *op->fd = NULL;
    _op_set_status(status, OP_STATE_FAILURE, -err);
    return(status);
}


//*************************************************************************

gop_op_generic_t *lio_open_gop(lio_config_t *lc, lio_creds_t *creds, char *path, int mode, char *id, lio_fd_t **fd, int max_wait)
{
    return(lio_open_attrs_gop(lc, creds, path, mode, id, fd, max_wait, NULL, NULL, NULL, 0));
}

//*************************************************************************
// lio_open_attrs_gop - Same as lio_open_gop() but if the file's created it's made with the extra attributes.
//    They aren't used if it already exists.  The arrays have to be kept until the gop completes.
//*************************************************************************

gop_op_generic_t *lio_open_attrs_gop(lio_config_t *lc, lio_creds_t *creds, char *path, int mode, char *id, lio_fd_t **fd, int max_wait, const char **attr_extra, const char **val_extra, int *v_size_extra, int n_extra)
{
    lio_fd_op_t *op;

    tbx_type_malloc_clear(op, lio_fd_op_t, 1);

    op->lc = lc;
    op->creds = creds;
    op->mode = mode;
    op->id = id;
    op->path = tbx_stk_strdup(path);
    op->fd = fd;
    op->max_wait = max_wait;
    op->attr_extra = attr_extra;
    op->val_extra = val_extra;
    op->v_size_extra = v_size_extra;
    op->n_extra = n_extra;

    return(gop_tp_op_new(lc->tpc_unlimited, NULL, lio_myopen_fn, (void *)op, tbx_free, 1));
}


//*************************************************************************
// lio_close_gop - Rotuines for closing a previously opened file
//*************************************************************************

//*************************************************************************

gop_op_status_t lio_myclose_fn(void *arg, int id)
{
    lio_fd_t *fd = (lio_fd_t *)arg;
    lio_config_t *lc = fd->lc;
    lio_file_handle_t *fh;
    gop_op_status_t status;
    char *key[6] = {"system.exnode", "system.exnode.size", "os.timestamp.system.modify_data", NULL, NULL, NULL };
    char *val[6];
    int err, v_size[6], i;
    char ebuf[128];
    lio_segment_errors_t serr;
    ex_off_t final_size;
    apr_time_t now;
    int n, modified, tier_change, ocl_slot;
    double dt, dsec[3];

    CIO_DEBUG_NOTIFY("CLOSE: fname=%s fname=%s ino=" XIDT " modified=" AIT " count=%d remove_on_close=%d START\n", fd->path, fd->fh->fname, fd->fh->ino, tbx_atomic_get(fd->fh->modified), fd->fh->ref_count, fd->fh->remove_on_close);

    log_printf(1, "path=%s fname=%s ino=" XIDT " modified=" AIT " count=%d remove_on_close=%d\n", fd->path, fd->fh->fname, fd->fh->ino, tbx_atomic_get(fd->fh->modified), fd->fh->ref_count, fd->fh->remove_on_close);
    tbx_log_flush();

    status = gop_success_status;
    ocl_slot = -1;
    final_size = -1;   //** Go ahead and set it to flag it's uninitialized on print.

    //** Get the handles
    fh = fd->fh;

    if (fd->sfd != -1) tbx_io_close(fd->sfd);  //** Go ahead close the special file handle is used

    //** We don't decrement the ref count immediately to avoid another thread from thinking they are the only user
    lio_lock(lc);
    tbx_monitor_obj_message(&(fh->mo), "CLOSE: fname=%s ref_count=%d", fd->path, fh->ref_count);

    if (fd->rw_mode == LIO_READ_MODE) {
        fh->ref_read--;
    } else if (fd->rw_mode == LIO_WRITE_MODE) {
        fh->ref_write--;
    }

    if (fh->ref_count > 1) {  //** Somebody else has it open as well
        fh->ref_count--;  //** Remove ourselves
        lio_unlock(lc);
        goto finished;
    }
    lio_unlock(lc);

    //** Lock the Open/Close lock to sync
    ocl_slot = fh->ino % lc->open_close_lock_size;
    apr_thread_mutex_lock(lc->open_close_lock[ocl_slot]);

    //** Now that no one else can open it check again that we're the only user.  If someone got in before we had the lock they
    //** could already be writing to it and the truncate below would throw that away.
    lio_lock(lc);
    if (fh->ref_count > 1) {
        fh->ref_count--;  //** Remove ourselves
        lio_unlock(lc);
        apr_thread_mutex_unlock(lc->open_close_lock[ocl_slot]);
        goto finished;
    }
    lio_unlock(lc);

    final_size = lio_size_fh(fh);  //** Get this before we engage the lock since it also uses it

    //** Flush and truncate everything which could take some time
    apr_thread_mutex_lock(fh->lock);  //** Lock the fh while we finish up
    modified = (fd->fh->is_special == 0) ? tbx_atomic_get(fh->modified) : 0;
    if (modified != 0) {
        log_printf(1, "FLUSH/TRUNCATE fname=%s final_size=" XOT " modified=%d\n", fd->path, final_size, modified);
        now = apr_time_now();
        gop_sync_exec(lio_truncate_full_gop(fd, final_size, 0));
        dt = apr_time_now() - now;
        dt /= APR_USEC_PER_SEC;
        log_printf(1, "TRUNCATE fname=%s dt=%lf\n", fd->path, dt);
        now = apr_time_now();
        gop_sync_exec(lio_flush_full_gop(fd, 0, -2, 0));  //** The -2 means wait for any pending background flushes to complete
        dt = apr_time_now() - now;
        dt /= APR_USEC_PER_SEC;
        log_printf(1, "FLUSH fname=%s dt=%lf\n", fd->path, dt);
    }

    log_printf(5, "starting update process fname=%s modified=%d\n", fd->path, modified);

    //** See if we need to change tiers
    tier_change = lio_adjust_data_tier(fd, final_size, 0);
    if (tier_change) modified = 1;  //** If so flag things as changed so it gets updated

    //** Anything still dirty is data the flushes above couldn't write.  Throw it away now and count it as hard
    //** errors so the error counts below include it.  Otherwise it sits in the cache until the segment is destroyed
    //** and is dropped there without being reported.  This comes after the tier change since moving a small file
    //** into the metadata reads it through the cache and saves the data.
    if (modified != 0) {
        n = lio_segment_cache_dirty_pages_discard(fh->seg);
        if (n > 0) log_printf(0, "ERROR: fname=%s discarded %d dirty pages that couldn't be written\n", fd->path, n);
    }

    //** Ok no one has the file opened so teardown the segment/exnode
    //** IF not modified just tear down and clean up
    if (modified == 0) {
        //*** See if we need to update the error counts
        lio_get_error_counts(lc, fh->seg, &serr);
        n = lio_encode_error_counts(&serr, key, val, ebuf, v_size, 0);
        if ((serr.hard>0) || (serr.soft>0) || (serr.write>0)) {
            log_printf(1, "ERROR: fname=%s hard_errors=%d soft_errors=%d write_errors=%d\n", fd->path, serr.hard, serr.soft, serr.write);
            if (serr.hard>0) _op_set_status(status, OP_STATE_FAILURE, -EIO);
        }
        if (n > 0) {
            if (fd->ofd) {
                err = lio_multiple_setattr_fd_op(lc, fd->creds, fd->ofd, key, (void **)val, v_size, n);
            } else {
                err = lio_multiple_setattr_op(lc, fd->creds, fd->fh->fname, NULL, key, (void **)val, v_size, n);
            }
            if (err != OP_STATE_SUCCESS) {
                log_printf(0, "ERROR updating exnode! fname=%s\n", fd->path);
            }
        }

        apr_thread_mutex_unlock(fd->fh->lock);  //** Release the fh->lock since are hoping to kick out

        //** Check again that no one else has opened the file
        lio_lock(lc);

        //** See if there is a stat or other call getting the file size and wait if needed
        while (fh->quick_lock > 0) {
            lio_unlock(lc);
            usleep(10000);
            lio_lock(lc);
        }

        fh->ref_count--;  //** Remove ourselves and destroy fh within the lock
        if (fh->ref_count > 0) {  //** Somebody else opened it while we were flushing buffers
            apr_thread_mutex_unlock(lc->open_close_lock[ocl_slot]);
            lio_unlock(lc);
            goto finished;
        }

        //** Tear everything down
        tbx_monitor_obj_ungroup(&(fh->mo), &(fh->seg->header.mo));
        lio_exnode_destroy(fh->ex);
        _lio_remove_file_handle(lc, fh);
        apr_thread_mutex_unlock(lc->open_close_lock[ocl_slot]);
        lio_unlock(lc);

        tbx_monitor_obj_destroy(&(fh->mo));

        //** Shutdown the Work Queue context if needed
        //** This is done outside the lock in case a siginfo is triggered
        if (fh->wq_ctx != NULL) {
            wq_context_destroy(fh->wq_ctx);
            fh->wq_ctx = NULL;
        }

        //** Dump the write table. We're not on the list and no one is referencing us so no need to lock it
        if (fh->write_table != NULL) {
            lio_store_and_release_adler32(lc, fd->creds, fh->write_table, fd->ofd, fd->fh->fname);
        }

        //** We don't use the type from when we opened it since it could have been hard linked since then
        if (fh->remove_on_close == 1) status = gop_sync_exec_status(lio_remove_gop(lc, fd->creds, fd->fh->fname, NULL, 0));
        if (fh->fname) tbx_free(fh->fname);
        if (fh->old_fnames) tbx_stack_free(fh->old_fnames, 1);
        if (fh->data) tbx_free(fh->data);
        if (fh->stream) tbx_free(fh->stream);
        apr_thread_cond_destroy(fh->cond);
        tbx_apr_pool_destroy(fh->mpool);
        tbx_free(fh);
        goto finished;
    }

    //** Get any errors that may have occured
    lio_get_error_counts(lc, fh->seg, &serr);

    //** Same thing if the flush couldn't write what's in the stream buffer
    if ((fh->stream) && (fh->stream->is_dirty)) {
        serr.hard++;
        log_printf(0, "ERROR: fname=%s couldn't write the stream buffer. offset=" XOT " len=" XOT "\n", fd->path, fh->stream->dirty_lo, fh->stream->dirty_hi - fh->stream->dirty_lo + 1);
    }

    now = apr_time_now();

    //** Update the exnode and misc attributes
    err = lio_update_exnode_attrs(fd, &serr);
    if (err > 1) {
        log_printf(0, "ERROR updating exnode! fname=%s\n", fd->path);
        _op_set_status(status, OP_STATE_FAILURE, -EIO);
    }

    if ((serr.hard>0) || (serr.soft>0) || (serr.write>0)) {
        log_printf(1, "ERROR: fname=%s hard_errors=%d soft_errors=%d write_errors=%d\n", fd->path, serr.hard, serr.soft, serr.write);
    }

    dt = apr_time_now() - now;
    dt /= APR_USEC_PER_SEC;
    log_printf(1, "ATTR_UPDATE fname=%s dt=%lf\n", fd->path, dt);

    //** Release the FH lock now since it's not needed. Anyhow these locks should be acquired in the order: lio_lock->fh_lock
    apr_thread_mutex_unlock(fd->fh->lock);

    lio_lock(lc);  //** MAke sure no one else has opened the file while we were trying to close
    log_printf(1, "fname=%s ref_count=%d\n", fd->path, fh->ref_count);

    //** See if there is a stat or other call getting the file size and wait if needed
    while (fh->quick_lock > 0) {
        lio_unlock(lc);
        usleep(10000);
        lio_lock(lc);
     }

    fh->ref_count--;  //** Ready to tear down so go ahead and decrement and destroy the fh inside the lock if Ok
    if (fh->ref_count > 0) {  //** Somebody else opened it while we were flushing buffers
        apr_thread_mutex_unlock(lc->open_close_lock[ocl_slot]);  //** We can release the open/close sync lock now since the exnode attrs are updated
        lio_unlock(lc);
        goto finished;
    }

    //** Clean up
    now = apr_time_now();
    lio_exnode_destroy(fh->ex); //** This is done in the lock to make sure the exnode isn't loaded twice
    _lio_remove_file_handle(lc, fh);

    apr_thread_mutex_unlock(lc->open_close_lock[ocl_slot]);  //** We can release the open/close sync lock now since the exnode attrs are updated

    lio_unlock(lc);

    tbx_monitor_obj_destroy(&(fh->mo));

    //** Shutdown the Work Queue context if needed
    //** This is done outside the lock in case a siginfo is triggered
    if (fh->wq_ctx != NULL) {
        wq_context_destroy(fh->wq_ctx);
        fh->wq_ctx = NULL;
    }

    dt = apr_time_now() - now;
    dt /= APR_USEC_PER_SEC;
    log_printf(1, "lio_exnode_destroy fname=%s dt=%lf\n", fd->path, dt);
    if (fh->write_table != NULL) {
        lio_store_and_release_adler32(lc, fd->creds, fh->write_table, fd->ofd, fd->fh->fname);
    }

    //** We don't use the type from when we opened it since it could have been hard linked since then
    if (fh->remove_on_close) status = gop_sync_exec_status(lio_remove_gop(lc, fd->creds, fd->fh->fname, NULL, 0));
    if (fh->fname) tbx_free(fh->fname);
    if (fh->old_fnames) tbx_stack_free(fh->old_fnames, 1);
    if (fh->data) tbx_free(fh->data);
    if (fh->stream) tbx_free(fh->stream);
    apr_thread_cond_destroy(fh->cond);
    tbx_apr_pool_destroy(fh->mpool);
    tbx_free(fh);

    if (serr.hard != 0) status = gop_failure_status;
    log_printf(1, "hard=%d soft=%d status=%d\n", serr.hard, serr.soft, status.op_status);
    if (serr.hard) notify_printf(lc->notify, 1, fd->creds, "CLOSE_HARD_ERROR: fname=%s fd=" XIDT " hard_error=%d soft_error=%d\n", fd->path, fd->id, serr.hard, serr.soft);

finished:
    for (i=0; i<3; i++) {
        dsec[i] = fd->tally_dt[i];
        dsec[i] /= APR_USEC_PER_SEC;
    }
    notify_printf(lc->notify, 1, fd->creds, "CLOSE: fname=%s fd=" XIDT " size=" XOT " read_ops=" XOT " read_dt=%lf read_bytes=" XOT " read_error_ops=" XOT " read_error_bytes=" XOT
         " write_ops=" XOT " write_dt=%lf write_bytes=" XOT " write_error_ops=" XOT " write_error_bytes=" XOT " flush_ops=" XOT " flush_dt=%lf\n",
         fd->path, fd->id, final_size, fd->tally_ops[0], dsec[0], fd->tally_bytes[0], fd->tally_error_ops[0], fd->tally_error_bytes[0],
         fd->tally_ops[1], dsec[1], fd->tally_bytes[1], fd->tally_error_ops[1], fd->tally_error_bytes[1], fd->tally_ops[2], dsec[2]);

    if (fd->ofd) gop_sync_exec(os_close_object(lc->os, fd->ofd));
    if (fd->path != NULL) tbx_free(fd->path);
    tbx_free(fd);

    return(status);
}

//*************************************************************************

gop_op_generic_t *lio_close_gop(lio_fd_t *fd)
{
    return(gop_tp_op_new(fd->lc->tpc_unlimited, NULL, lio_myclose_fn, (void *)fd, NULL, 1));
}


//*************************************************************************
// lio_read_gop_XXXX - The various read routines
//*************************************************************************

//*************************************************************************

gop_op_generic_t *lio_read_ex_gop_aio(lio_rw_op_t *op)
{
    return(gop_tp_op_new(op->fd->lc->tpc_unlimited, NULL, lio_read_ex_fn_aio, (void *)op, tbx_free, 1));
}

//*************************************************************************

gop_op_generic_t *lio_read_ex_gop_wq(lio_rw_op_t *op)
{
    tbx_tbuf_var_t tv;
    ex_off_t total;

    //** Handle some edge cases using the old method.  That includes a range longer than the buffer, which the queue can't do.
    //** The queue only takes 1 range.  lio_read_ex_gop() handles no ranges, but with 0 it used to read iov[0] anyway.
    if (op->n_iov != 1) return(lio_read_ex_gop_aio(op));

    tbx_tbuf_var_init(&tv);
    total = tbx_tbuf_size(op->buffer);
    if (op->iov[0].len > (total - op->boff)) return(lio_read_ex_gop_aio(op));
    tv.nbytes = total;
    if (tbx_tbuf_next(op->buffer, op->boff, &tv) != TBUFFER_OK) return(lio_read_ex_gop_aio(op));
    if ((ex_off_t)tv.nbytes != (total-op->boff)) return(lio_read_ex_gop_aio(op));
    return(wq_op_new(op->fd->fh->wq_ctx, op, 0));
}

//*************************************************************************
// _lio_rw_too_big - A read or write does at most LIO_RW_MAX bytes since the count goes back in an int.  lio_read() and the
//    others that take a size do that much and return the short count, like Linux.  The *_ex calls take a list of ranges
//    and some callers only check the status, so if they ask for more they fail with EINVAL instead of doing part of it.
//    A negative length fails with EINVAL too, and so does a negative number of ranges, like pwritev() with a negative
//    count.  lio_write_ex() returned 0 for that.  So does a range at a negative offset or one ending past the biggest
//    offset, like preadv() and pwritev().  Its end wrapped and looked like it was before the end of the file.  Data
//    stored as metadata said it was written and wasn't, grew the file with 0's, or said it was read and left the
//    buffer as it was.  Data in the segment would get the bad offset.
//*************************************************************************

static gop_op_generic_t *_lio_rw_too_big(lio_fd_t *fd, int n_iov, ex_tbx_iovec_t *iov)
{
    gop_op_status_t status;
    ex_off_t total;
    int i;

    if (n_iov < 0) {
        log_printf(1, "ERROR: Negative number of ranges in a read or write! fname=%s n_iov=%d\n", fd->path, n_iov);
        _op_set_status(status, OP_STATE_FAILURE, -EINVAL);
        return(gop_dummy(status));
    }

    total = 0;
    for (i=0; i<n_iov; i++) {
        if (iov[i].len < 0) {
            log_printf(1, "ERROR: Negative length in a read or write! fname=%s i=%d len=" XOT "\n", fd->path, i, iov[i].len);
            _op_set_status(status, OP_STATE_FAILURE, -EINVAL);
            return(gop_dummy(status));
        }
        if ((iov[i].offset < 0) || (iov[i].len > EX_OFF_MAX - iov[i].offset)) {
            log_printf(1, "ERROR: Bad offset in a read or write! fname=%s i=%d offset=" XOT " len=" XOT "\n", fd->path, i, iov[i].offset, iov[i].len);
            _op_set_status(status, OP_STATE_FAILURE, -EINVAL);
            return(gop_dummy(status));
        }
        total += iov[i].len;
        if (total > LIO_RW_MAX) {
            log_printf(1, "ERROR: More than " XOT " bytes in one read or write! fname=%s\n", (ex_off_t)LIO_RW_MAX, fd->path);
            _op_set_status(status, OP_STATE_FAILURE, -EINVAL);
            return(gop_dummy(status));
        }
    }

    return(NULL);
}

//*************************************************************************
// _lio_write_nothing - A write of 0 bytes does nothing and returns 0, like write().  Otherwise the segment fails it and data
//    stored as metadata grows to the write's offset.  A handle that can't write still gets its error.
//*************************************************************************

static gop_op_generic_t *_lio_write_nothing(lio_fd_t *fd, ex_off_t size)
{
    if ((size != 0) || ((fd->mode & LIO_WRITE_MODE) == 0)) return(NULL);
    return(gop_dummy(gop_success_status));
}

//*************************************************************************
// _lio_bad_size - A negative size is the caller's mistake, like a size_t count past SSIZE_MAX, so it fails with EINVAL.
//    Otherwise a read would return 0, which looks like the EOF, and a write would get a negative length.
//*************************************************************************

static gop_op_generic_t *_lio_bad_size(lio_fd_t *fd, ex_off_t size)
{
    gop_op_status_t status;

    if (size >= 0) return(NULL);
    log_printf(1, "ERROR: Negative size for a read or write! fname=%s size=" XOT "\n", fd->path, size);
    _op_set_status(status, OP_STATE_FAILURE, -EINVAL);
    return(gop_dummy(status));
}

//*************************************************************************
// _lio_cant_write - A handle that wasn't opened for writing can't write, like write() on an O_RDONLY descriptor.
//    lio_write_ex() and lio_writev() check it first so it's EBADF before a bad range or iovec list is EINVAL, like
//    Linux.  The other writes get it when they run, since one at the file position has to give its range back.
//*************************************************************************

static gop_op_generic_t *_lio_cant_write(lio_fd_t *fd)
{
    gop_op_status_t status;

    if (fd->mode & LIO_WRITE_MODE) return(NULL);
    _op_set_status(status, OP_STATE_FAILURE, -EBADF);
    return(gop_dummy(status));
}

//*************************************************************************
// _lio_buffer_short - lio_write_ex() takes ranges and a buffer with their data.  Ranges longer than what the buffer
//    has past boff are the caller's mistake, like a negative length, so it fails with EINVAL.  Otherwise only what's
//    there was stored, or 0's for the rest with the stream buffer, and it said it wrote it all.
//*************************************************************************

static gop_op_generic_t *_lio_buffer_short(lio_fd_t *fd, ex_off_t total, tbx_tbuf_t *buffer, ex_off_t boff)
{
    gop_op_status_t status;
    ex_off_t have;

    have = tbx_tbuf_size(buffer);
    if ((boff >= 0) && (boff <= have) && (total <= (have - boff))) return(NULL);
    log_printf(1, "ERROR: The ranges are longer than the buffer! fname=%s total=" XOT " buffer=" XOT " boff=" XOT "\n", fd->path, total, have, boff);
    _op_set_status(status, OP_STATE_FAILURE, -EINVAL);
    return(gop_dummy(status));
}

//*************************************************************************
// _lio_iov_bad - lio_readv() and lio_writev() take an iovec list and the size to do.  A negative count fails with
//    EINVAL, like readv().  So does a size bigger than the iovecs hold, like a short buffer for lio_write_ex().  Before,
//    a negative count made the op too small for what was stored in it, and the I/O ran past the iovecs.  A size
//    smaller than the iovecs is fine and just that much is done.  The size has already been checked that it's not negative.
//*************************************************************************

static gop_op_generic_t *_lio_iov_bad(lio_fd_t *fd, tbx_iovec_t *iov, int n_iov, ex_off_t size)
{
    gop_op_status_t status;
    ex_off_t have;
    int i;

    if (n_iov >= 0) {
        have = 0;
        for (i=0; (i<n_iov) && (have < size); i++) {
            if (iov[i].iov_len >= (size_t)(size - have)) {  //** It has the rest.  This way a huge iov_len can't overflow
                have = size;
            } else {
                have += iov[i].iov_len;
            }
        }
        if (have >= size) return(NULL);
    }

    log_printf(1, "ERROR: Bad iovec list! fname=%s n_iov=%d size=" XOT "\n", fd->path, n_iov, size);
    _op_set_status(status, OP_STATE_FAILURE, -EINVAL);
    return(gop_dummy(status));
}

//*************************************************************************
// _lio_cant_read - A handle that wasn't opened for reading can't read, like read() on an O_WRONLY descriptor.
//    It's checked first, even for a read of 0 bytes, like Linux.  A write on a read only handle gets EBADF the same way.
//*************************************************************************

static gop_op_generic_t *_lio_cant_read(lio_fd_t *fd)
{
    gop_op_status_t status;

    if (fd->mode & LIO_READ_MODE) return(NULL);
    _op_set_status(status, OP_STATE_FAILURE, -EBADF);
    return(gop_dummy(status));
}

//*************************************************************************
// _lio_end_bad - Returns 1 if a read or write of size bytes at off, which isn't negative, ends past the biggest offset.
//    Like pread(), pwrite() and the others it fails with EINVAL.  Its end wrapped, so data stored as metadata said it was
//    written and wasn't, the file position went negative, and data in the segment would get the bad offset.
//*************************************************************************

static int _lio_end_bad(ex_off_t off, ex_off_t size)
{
    return((size > EX_OFF_MAX - off) ? 1 : 0);
}

//*************************************************************************
// _lio_write_max - Like write(), a write starting at or past the biggest a file can be, lc->max_file_size, is EFBIG and
//    one crossing it is cut short there.  Returns 0 or -EFBIG, and the size, which can be cut.  It's checked after
//    _lio_end_bad(), since Linux checks for EINVAL first.
//*************************************************************************

static int _lio_write_max(lio_fd_t *fd, ex_off_t off, ex_off_t *size)
{
    ex_off_t max = fd->lc->max_file_size;

    if (off >= max) return(-EFBIG);
    if (*size > max - off) *size = max - off;
    return(0);
}

//*************************************************************************
// _lio_rw_fail_gop - The failure, err, for a read or write with a bad offset.  A write on a handle that can't write
//    gets EBADF first, like Linux.
//*************************************************************************

static gop_op_generic_t *_lio_rw_fail_gop(lio_fd_t *fd, int is_write, int err)
{
    gop_op_status_t status;
    gop_op_generic_t *gop;

    if ((is_write) && ((gop = _lio_cant_write(fd)) != NULL)) return(gop);
    log_printf(1, "ERROR: Bad offset for a read or write! fname=%s errno=%d\n", fd->path, -err);
    _op_set_status(status, OP_STATE_FAILURE, err);
    return(gop_dummy(status));
}

//*************************************************************************
// _lio_pos_claim - A read or write at the file position, like read() and write(), takes its range when it's made and
//    moves the position past it.  So threads sharing a handle each get their own range, one after the other, like Linux
//    does for a shared descriptor, instead of all using the same offset.  A read is clipped to the data, which ends at
//    eof.  A write uses -1 for eof, and is cut short, or fails, at the biggest a file can be.  See _lio_write_max().
//    It returns the offset, and the size if it was clipped.  If the op fails, lio_base_rw.c moves the position back as
//    long as nothing has moved it since.  The caller records the range in the op with _lio_pos_record().  If the range
//    ends past the biggest offset it's -EINVAL, like read() and write(), and the position stays put.  So does a write
//    that's -EFBIG.  See _lio_end_bad().
//*************************************************************************

static ex_off_t _lio_pos_claim(lio_fd_t *fd, ex_off_t *size, ex_off_t eof)
{
    ex_off_t off;
    int err;

    segment_lock(fd->fh->seg);
    off = fd->curr_offset;
    err = (_lio_end_bad(off, *size)) ? -EINVAL : 0;
    if ((err == 0) && (eof < 0)) err = _lio_write_max(fd, off, size);
    if (err != 0) {
        segment_unlock(fd->fh->seg);
        return(err);
    }
    if ((eof >= 0) && (*size > eof - off)) *size = eof - off;
    if (*size < 0) *size = 0;
    fd->curr_offset = off + *size;
    segment_unlock(fd->fh->seg);

    return(off);
}

//*************************************************************************

static void _lio_pos_record(lio_rw_op_t *op, ex_off_t off, ex_off_t size)
{
    op->at_pos = 1;
    op->pos_start = off;
    op->pos_end = off + size;
}

//*************************************************************************
// _lio_write_pos - Returns a write's offset.  One at the file position takes its range now, unless it's an append,
//    which gets its offset when it's written and moves the position then.  A FIFO or socket has no position.
//    Explicit offsets, like pwrite(), leave the position alone.  op->fd and op->append have to be set.  It's -EINVAL
//    if the write ends past the biggest offset, see _lio_end_bad(), and -EFBIG if it starts at or past the biggest a
//    file can be.  One that crosses that is cut short and *size says how much is left.  See _lio_write_max().  An
//    append's checked when it's written.
//*************************************************************************

static ex_off_t _lio_write_pos(lio_rw_op_t *op, ex_off_t *size, off_t off)
{
    lio_fd_t *fd = op->fd;
    int err;

    if (fd->fh->is_special) return((off >= 0) ? off : 0);
    if (off >= 0) {
        if (_lio_end_bad(off, *size)) return(-EINVAL);
        err = _lio_write_max(fd, off, size);
        return((err != 0) ? err : off);
    }
    if (op->append) {  //** The end of the file replaces it when it's written
        op->at_pos = 1;
        return(0);
    }

    off = _lio_pos_claim(fd, size, -1);
    if (off >= 0) _lio_pos_record(op, off, *size);
    return(off);
}

//*************************************************************************
// _lio_write_ex_past_max - lio_write_ex() fails with EFBIG if a range goes past the biggest a file can be.  It takes a
//    list of ranges and some callers only check the status, so it isn't cut short like lio_write().  See
//    _lio_write_max().  The ranges have been checked by _lio_rw_too_big().  A FIFO or socket has no size.
//*************************************************************************

static gop_op_generic_t *_lio_write_ex_past_max(lio_fd_t *fd, int n_iov, ex_tbx_iovec_t *iov)
{
    int i;

    if (fd->fh->is_special) return(NULL);
    for (i=0; i<n_iov; i++) {
        if ((iov[i].len > 0) && (iov[i].offset + iov[i].len > fd->lc->max_file_size)) return(_lio_rw_fail_gop(fd, 1, -EFBIG));
    }

    return(NULL);
}

//*************************************************************************
// _lio_read_ex_bad - lio_read_ex() can't have a negative number of ranges, like preadv() with a negative count, or
//    a boff outside its buffer.  Both fail with EINVAL.  A range longer than what's left of the buffer past boff is
//    allowed.  Only what fits is stored and the count says so.
//*************************************************************************

static gop_op_generic_t *_lio_read_ex_bad(lio_fd_t *fd, int n_iov, tbx_tbuf_t *buffer, ex_off_t boff)
{
    gop_op_status_t status;
    ex_off_t have;

    have = tbx_tbuf_size(buffer);
    if ((n_iov >= 0) && (boff >= 0) && (boff <= have)) return(NULL);
    log_printf(1, "ERROR: Bad read! fname=%s n_iov=%d boff=" XOT " buffer=" XOT "\n", fd->path, n_iov, boff, have);
    _op_set_status(status, OP_STATE_FAILURE, -EINVAL);
    return(gop_dummy(status));
}

//*************************************************************************
// _lio_read_ex_eof - lio_read_ex() stops at the end of the file like pread().  The ranges are read in order until one
//    reaches past the end.  That one is cut off there and the rest aren't read, so the count is how much of the buffer
//    past boff has data, with nothing after it, like pread()'s short count.  A read starting at or past the end returns 0.
//    Before, data stored as metadata read 0's past the end and returned the full count, and data in the segment
//    failed with EIO.  It returns the number of ranges to read and the cut off length of the last one in *last_len, or
//    -1 if none was cut off.  The size is checked when the op is made.  A FIFO or socket has no size so it's left alone.
//*************************************************************************

static int _lio_read_ex_eof(lio_fd_t *fd, int n_iov, ex_tbx_iovec_t *ex_iov, ex_off_t *last_len)
{
    ex_off_t eof;
    int i;

    *last_len = -1;
    if ((fd->fh->is_special) || (n_iov <= 0)) return(n_iov);

    eof = lio_size(fd);
    for (i=0; i<n_iov; i++) {
        if (ex_iov[i].offset + ex_iov[i].len > eof) break;
    }
    if (i == n_iov) return(n_iov);  //** All there
    if (ex_iov[i].offset >= eof) return(i);  //** Starts at or past the end so it and the rest aren't read

    *last_len = eof - ex_iov[i].offset;  //** It crosses the end so it's cut off there
    return(i+1);
}

//*************************************************************************

gop_op_generic_t *lio_read_ex_gop(lio_fd_t *fd, int n_iov, ex_tbx_iovec_t *ex_iov, tbx_tbuf_t *buffer, ex_off_t boff, lio_segment_rw_hints_t *rw_hints)
{
    lio_rw_op_t *op;
    gop_op_generic_t *gop;
    ex_off_t last_len;

    if ((gop = _lio_cant_read(fd)) != NULL) return(gop);
    if ((gop = _lio_read_ex_bad(fd, n_iov, buffer, boff)) != NULL) return(gop);
    if ((gop = _lio_rw_too_big(fd, n_iov, ex_iov)) != NULL) return(gop);

    lio_wait_for_tier_change(fd->fh);

    n_iov = _lio_read_ex_eof(fd, n_iov, ex_iov, &last_len);
    if (n_iov == 0) return(gop_dummy(gop_success_status));  //** Nothing to read.  A count of 0, like pread() at the end

    if (last_len < 0) {
        tbx_type_malloc_clear(op, lio_rw_op_t, 1);
        op->iov = ex_iov;
    } else {  //** The last range is cut off so it needs its own copy.  It's tacked on to the end of the op so it's freed along with it
        tbx_malloc(op, sizeof(lio_rw_op_t) + n_iov*sizeof(ex_tbx_iovec_t));
        memset(op, 0, sizeof(lio_rw_op_t));
        op->iov = (ex_tbx_iovec_t *)(op + 1);
        memcpy(op->iov, ex_iov, n_iov*sizeof(ex_tbx_iovec_t));
        op->iov[n_iov-1].len = last_len;
    }

    op->fd = fd;
    op->n_iov = n_iov;
    op->buffer = buffer;
    op->boff = boff;
    op->rw_hints = rw_hints;

    return(fd->read_gop(op));
}

//*************************************************************************

int lio_read_ex(lio_fd_t *fd, int n_iov, ex_tbx_iovec_t *ex_iov, tbx_tbuf_t *buffer, ex_off_t boff, lio_segment_rw_hints_t *rw_hints)
{
    gop_op_status_t status;

    status = gop_sync_exec_status(lio_read_ex_gop(fd, n_iov, ex_iov, buffer, boff, rw_hints));
    return(status.error_code);
}

//*************************************************************************

gop_op_generic_t *lio_readv_gop(lio_fd_t *fd, tbx_iovec_t *iov, int n_iov, ex_off_t size, ex_off_t off, lio_segment_rw_hints_t *rw_hints)
{
    lio_rw_op_t *op;
    tbx_iovec_t *my_iov;
    ex_off_t offset, n;
    int i, at_pos;
    gop_op_generic_t *gop;

    if ((gop = _lio_cant_read(fd)) != NULL) return(gop);
    if ((gop = _lio_bad_size(fd, size)) != NULL) return(gop);
    if ((gop = _lio_iov_bad(fd, iov, n_iov, size)) != NULL) return(gop);

    lio_wait_for_tier_change(fd->fh);

    //** Tweak the size based on how much data there is.  One at the file position takes its range now
    if (size > LIO_RW_MAX) size = LIO_RW_MAX;  //** Like Linux it does this much and returns the short count
    at_pos = 0;
    if (fd->fh->is_special) {
        offset = (off < 0) ? 0 : off;  //** A FIFO or socket has no position
    } else if (off < 0) {
        offset = _lio_pos_claim(fd, &size, lio_size(fd));
        if (offset < 0) return(_lio_rw_fail_gop(fd, 0, offset));
        at_pos = 1;
    } else {
        if (_lio_end_bad(off, size)) return(_lio_rw_fail_gop(fd, 0, -EINVAL));  //** It returned 0 like it was past the end
        offset = off;
        n = lio_size(fd) - offset;
        if (size > n) size = n;
    }
    if (size <= 0) return(gop_dummy(gop_success_status));  //** Nothing to read so the position didn't move

    //** The iovec has to match the size so make our own copy.  It's tacked on to the end of the op so it's freed along with it
    tbx_malloc(op, sizeof(lio_rw_op_t) + n_iov*sizeof(tbx_iovec_t));
    memset(op, 0, sizeof(lio_rw_op_t));
    my_iov = (tbx_iovec_t *)(op + 1);
    n = size;
    for (i=0; (i<n_iov) && (n>0); i++) {
        my_iov[i] = iov[i];
        if ((ex_off_t)my_iov[i].iov_len > n) my_iov[i].iov_len = n;
        n -= my_iov[i].iov_len;
    }

    op->fd = fd;
    op->n_iov = 1;
    op->iov = &(op->iov_dummy);
    op->buffer = &(op->buffer_dummy);
    op->boff = 0;
    op->rw_hints = rw_hints;
    if (at_pos) _lio_pos_record(op, offset, size);

    tbx_tbuf_vec(&(op->buffer_dummy), size, i, my_iov);
    ex_iovec_single(op->iov, offset, size);
    return(fd->read_gop(op));
}

//*************************************************************************

int lio_readv(lio_fd_t *fd, tbx_iovec_t *iov, int n_iov, ex_off_t size, ex_off_t off, lio_segment_rw_hints_t *rw_hints)
{
    gop_op_status_t status;

    status = gop_sync_exec_status(lio_readv_gop(fd, iov, n_iov, size, off, rw_hints));
    return(status.error_code);
}

//*****************************************************************
// _lio_read_gop - Generates a read op.
//    NOTE: Uses the LIO readahead hints
// Return values 1 = Read beyond EOF so client should return gop_dummy(op_success_Status)
//               0 = Normal status. should call gop_read_ex
//               < 0 Bad command and the value is the error status to return
//*****************************************************************

int _lio_read_gop(lio_rw_op_t *op, lio_fd_t *fd, char *buf, ex_off_t size, off_t user_off, lio_segment_rw_hints_t *rw_hints)
{
    ex_off_t ssize, pend, rsize, rend, dr, off, readahead, n;

    if ((fd->mode & LIO_READ_MODE) == 0) return(-EBADF);  //** Not open for reading, like read().  See _lio_cant_read()
    if (size < 0) return(-EINVAL);  //** A size_t count past SSIZE_MAX.  Otherwise it would return 0, which looks like the EOF
    if (size > LIO_RW_MAX) size = LIO_RW_MAX;  //** Like Linux it does this much and returns the short count

    //** If using WQ routines then disable readahead
    readahead = ((fd->fh->wq_ctx) || (fd->fh->is_special)) ? 0 : fd->fh->lc->readahead;

    //** Determine the offset
    if (fd->fh->is_special) {
        off = 0;
        rsize = size;
        goto finished;  //** No fancy buffering for FIFO or SOCKET objects
    }

    //** Tweak the size based on how much data there is.  One at the file position takes its range now
    ssize = lio_size(fd);
    if (user_off < 0) {
        n = size;
        off = _lio_pos_claim(fd, &n, ssize);
        if (off < 0) return(off);  //** It ends past the biggest offset.  See _lio_end_bad()
        _lio_pos_record(op, off, n);
    } else {
        if (_lio_end_bad(user_off, size)) return(-EINVAL);  //** It returned 0 like it was past the end
        off = user_off;
        n = ssize - off;
        if (n > size) n = size;
    }
    pend = off + size;  //** The readahead goes by what was asked for
    log_printf(10, "ssize=" XOT " off=" XOT " len=" XOT " pend=" XOT " my_readahead=" XOT " readahead=" XOT " trigger=" XOT "\n", ssize, off, size, pend, readahead, fd->fh->lc->readahead, fd->fh->lc->readahead_trigger);
    size = n;
    if (size <= 0) {  //** At or past the end so the position didn't move
        return(1);
    }

    rsize = size;
    if (readahead <= 0) goto finished;

    rend = pend + readahead;  //** Tweak based on readahead

    segment_lock(fd->fh->seg);
    dr = pend - fd->fh->readahead_end;
    log_printf(10, "tweaked start len=" XOT " dr=" XOT " rend=" XOT " readahead_end=" XOT "\n", rsize, dr, rend, fd->fh->readahead_end);

    if ((dr > 0) || ((-dr) < fd->fh->lc->readahead_trigger)) {
        rsize = rend - off;
        if (rend > ssize) {
            if (off <= ssize) {
                rsize = ssize - off;  //** Tweak the size based on how much data there is
            }
        }

        fd->fh->readahead_end = rend;  //** Update the readahead end
        log_printf(10, "tweaked CHANGED len=" XOT " dr=" XOT " rend=" XOT " readahead_end=" XOT "\n", rsize, dr, rend, fd->fh->readahead_end);
    }
    log_printf(10, "tweaked final len=" XOT " dr=" XOT " rend=" XOT " readahead_end=" XOT "\n", rsize, dr, rend, fd->fh->readahead_end);
    segment_unlock(fd->fh->seg);


finished:
    op->fd = fd;
    op->n_iov = 1;
    op->iov = &(op->iov_dummy);
    op->buffer = &(op->buffer_dummy);
    op->boff = 0;
    op->rw_hints = rw_hints;

    tbx_tbuf_single(op->buffer, size, buf);  //** This is the buffer size
    ex_iovec_single(op->iov, off, rsize); //** This is the buffer+readahead.  The extra doesn't get stored in the buffer.  Just in page cache.
    return(0);
}

//*****************************************************************

gop_op_generic_t *lio_read_gop(lio_fd_t *fd, char *buf, ex_off_t size, off_t off, lio_segment_rw_hints_t *rw_hints)
{
    lio_rw_op_t *op;
    gop_op_status_t status;
    int err;

    lio_wait_for_tier_change(fd->fh);

    tbx_type_malloc_clear(op, lio_rw_op_t, 1);

    err = _lio_read_gop(op, fd, buf, size, off, rw_hints);
    if (err == 0) {
        return(fd->read_gop(op));
    } else if (err == 1) {
        tbx_free(op);
        return(gop_dummy(gop_success_status));
    } else {
        tbx_free(op);
        _op_set_status(status, OP_STATE_FAILURE, err);
        return(gop_dummy(status));
    }

    return(NULL);  //** Never make it here
}

//*****************************************************************

int lio_read(lio_fd_t *fd, char *buf, ex_off_t size, off_t off, lio_segment_rw_hints_t *rw_hints)
{
    gop_op_status_t status;

    status = gop_sync_exec_status(lio_read_gop(fd, buf, size, off, rw_hints));
    return(status.error_code);
}


//*****************************************************************
// lio_write_gop_XXXX - The various write routines
//*****************************************************************

//*************************************************************************

gop_op_generic_t *lio_write_ex_gop_aio(lio_rw_op_t *op)
{
    return(gop_tp_op_new(op->fd->lc->tpc_unlimited, NULL, lio_write_ex_fn_aio, (void *)op, tbx_free, 1));
}

//*************************************************************************

gop_op_generic_t *lio_write_ex_gop_wq(lio_rw_op_t *op)
{
    tbx_tbuf_var_t tv;
    ex_off_t total;

    //** Handle some edge cases using the old method.  Appends can't be sorted and merged since they don't have an offset yet.
    //** A handle that can't write also goes the old way so it gets its error.  The queue's own handle can always write.
    //** So does a range longer than the buffer, which the queue can't do.
    if ((op->n_iov > 1) || (op->append) || ((op->fd->mode & LIO_WRITE_MODE) == 0)) return(lio_write_ex_gop_aio(op));

    tbx_tbuf_var_init(&tv);
    total = tbx_tbuf_size(op->buffer);
    if (op->iov[0].len > (total - op->boff)) return(lio_write_ex_gop_aio(op));
    tv.nbytes = total;
    if (tbx_tbuf_next(op->buffer, op->boff, &tv) != TBUFFER_OK) return(lio_write_ex_gop_aio(op));
    if ((ex_off_t)tv.nbytes != (total-op->boff)) return(lio_write_ex_gop_aio(op));

    return(wq_op_new(op->fd->fh->wq_ctx, op, 1));
}

//*************************************************************************

gop_op_generic_t *lio_write_ex_gop(lio_fd_t *fd, int n_iov, ex_tbx_iovec_t *iov, tbx_tbuf_t *buffer, ex_off_t boff, lio_segment_rw_hints_t *rw_hints)
{
    lio_rw_op_t *op;
    gop_op_generic_t *gop;
    ex_off_t total;
    int i;

    if ((gop = _lio_cant_write(fd)) != NULL) return(gop);
    if ((gop = _lio_rw_too_big(fd, n_iov, iov)) != NULL) return(gop);
    if ((gop = _lio_write_ex_past_max(fd, n_iov, iov)) != NULL) return(gop);
    for (total=0, i=0; i<n_iov; i++) total += iov[i].len;
    if ((gop = _lio_buffer_short(fd, total, buffer, boff)) != NULL) return(gop);
    if ((gop = _lio_write_nothing(fd, total)) != NULL) return(gop);

    lio_wait_for_tier_change(fd->fh);

    tbx_type_malloc_clear(op, lio_rw_op_t, 1);

    op->fd = fd;
    op->n_iov = n_iov;
    op->iov = iov;
    op->buffer = buffer;
    op->boff = boff;
    op->rw_hints = rw_hints;

    return(fd->write_gop(op));
}

//*************************************************************************

int lio_write_ex(lio_fd_t *fd, int n_iov, ex_tbx_iovec_t *ex_iov, tbx_tbuf_t *buffer, ex_off_t boff, lio_segment_rw_hints_t *rw_hints)
{
    gop_op_status_t status;

    status = gop_sync_exec_status(lio_write_ex_gop(fd, n_iov, ex_iov, buffer, boff, rw_hints));
    return(status.error_code);
}

//*************************************************************************

gop_op_generic_t *lio_writev_gop(lio_fd_t *fd, tbx_iovec_t *iov, int n_iov, ex_off_t size, ex_off_t off, lio_segment_rw_hints_t *rw_hints)
{
    lio_rw_op_t *op;
    tbx_iovec_t *my_iov;
    ex_off_t offset, n;
    int i;
    gop_op_generic_t *gop;

    if ((gop = _lio_cant_write(fd)) != NULL) return(gop);
    if ((gop = _lio_bad_size(fd, size)) != NULL) return(gop);
    if ((gop = _lio_iov_bad(fd, iov, n_iov, size)) != NULL) return(gop);
    if ((gop = _lio_write_nothing(fd, size)) != NULL) return(gop);

    lio_wait_for_tier_change(fd->fh);

    if (size > LIO_RW_MAX) size = LIO_RW_MAX;  //** Like Linux it does this much and returns the short count

    //** The iovec has to match the size so make our own copy.  It's tacked on to the end of the op so it's freed along with it
    tbx_malloc(op, sizeof(lio_rw_op_t) + n_iov*sizeof(tbx_iovec_t));
    memset(op, 0, sizeof(lio_rw_op_t));
    my_iov = (tbx_iovec_t *)(op + 1);
    n = size;
    for (i=0; (i<n_iov) && (n>0); i++) {
        my_iov[i] = iov[i];
        if ((ex_off_t)my_iov[i].iov_len > n) my_iov[i].iov_len = n;
        n -= my_iov[i].iov_len;
    }

    op->fd = fd;
    op->n_iov = 1;
    op->iov = &(op->iov_dummy);
    op->buffer = &(op->buffer_dummy);
    op->boff = 0;
    op->rw_hints = rw_hints;

    tbx_tbuf_vec(&(op->buffer_dummy), size, i, my_iov);
    op->append = ((fd->mode & LIO_APPEND_MODE) && (fd->fh->is_special == 0)) ? 1 : 0;
    offset = _lio_write_pos(op, &size, off);  //** This can cut the size.  The buffer can be bigger than the write
    if (offset < 0) {  //** A bad offset.  Nothing was claimed so there's nothing to give back
        tbx_free(op);
        return(_lio_rw_fail_gop(fd, 1, offset));
    }
    ex_iovec_single(op->iov, offset, size);
    return(fd->write_gop(op));
}

//*************************************************************************

int lio_writev(lio_fd_t *fd, tbx_iovec_t *iov, int n_iov, ex_off_t size, ex_off_t off, lio_segment_rw_hints_t *rw_hints)
{
    gop_op_status_t status;

    status = gop_sync_exec_status(lio_writev_gop(fd, iov, n_iov, size, off, rw_hints));
    return(status.error_code);
}

//*************************************************************************

gop_op_generic_t *lio_write_gop(lio_fd_t *fd, char *buf, ex_off_t size, off_t off, lio_segment_rw_hints_t *rw_hints)
{
    lio_rw_op_t *op;
    ex_off_t offset;
    gop_op_generic_t *gop;

    if ((gop = _lio_bad_size(fd, size)) != NULL) return(gop);
    if ((gop = _lio_write_nothing(fd, size)) != NULL) return(gop);

    lio_wait_for_tier_change(fd->fh);

    tbx_type_malloc_clear(op, lio_rw_op_t, 1);

    op->fd = fd;
    op->n_iov = 1;
    op->iov = &(op->iov_dummy);
    op->buffer = &(op->buffer_dummy);
    op->boff = 0;
    op->rw_hints = rw_hints;

    if (size > LIO_RW_MAX) size = LIO_RW_MAX;  //** Like Linux it does this much and returns the short count
    tbx_tbuf_single(op->buffer, size, buf);
    op->append = ((fd->mode & LIO_APPEND_MODE) && (fd->fh->is_special == 0)) ? 1 : 0;
    offset = _lio_write_pos(op, &size, off);  //** This can cut the size.  The buffer can be bigger than the write
    if (offset < 0) {  //** A bad offset.  Nothing was claimed so there's nothing to give back
        tbx_free(op);
        return(_lio_rw_fail_gop(fd, 1, offset));
    }
    ex_iovec_single(op->iov, offset, size);
    return(fd->write_gop(op));
}

//*************************************************************************

int lio_write(lio_fd_t *fd, char *buf, ex_off_t size, off_t off, lio_segment_rw_hints_t *rw_hints)
{
    gop_op_status_t status;

    status = gop_sync_exec_status(lio_write_gop(fd, buf, size, off, rw_hints));
    return(status.error_code);
}

//***********************************************************************
//  All the various LIO copy routines and truncate:)
//***********************************************************************

#define LIO_COPY_BUFSIZE (20*1024*1024)
#define LIO_COPY_BUFSIZE_MIN 2  //** local2local splits it in 2 and the others use all but a byte, so less copies nothing

//***********************************************************************
// _lio_cp_bufsize - The copies take an optional buffer and its size.  Without a buffer one's made that size, or
//    LIO_COPY_BUFSIZE if it's 0 or less.  One smaller than LIO_COPY_BUFSIZE_MIN, including a size of 0 or less, can't
//    be used, so one's made with the default size instead.  Before, a buffer with a size of 0 or less was used as if
//    it had the default size, writing past it, and local2local with a size of 1 copied nothing and said it worked.
//    Returns the size to use and sets *mine if the copy has to make the buffer, and free it.
//***********************************************************************

static ex_off_t _lio_cp_bufsize(char *buffer, ex_off_t bufsize, int *mine)
{
    if (bufsize < LIO_COPY_BUFSIZE_MIN) {
        *mine = 1;
        return(LIO_COPY_BUFSIZE);
    }
    *mine = (buffer == NULL) ? 1 : 0;
    return(bufsize);
}

typedef struct {
    FILE *sffd, *dffd;
    lio_fd_t *slfd, *dlfd;
    ex_off_t bufsize;
    ex_off_t offset;
    ex_off_t offset2;
    ex_off_t len;
    char *buffer;
    lio_copy_hint_t cp_hints;
    lio_segment_rw_hints_t *rw_hints;
    int truncate;
    int which_align;    //** Also used as to control locking for lio_flush
} lio_cp_fn_t;

//***********************************************************************
// _lio_cp_range_bad - The copies to or from an LStore file take an offset in it and a length, which is -1 for all of
//    it.  Like pread() and pwrite(), a negative offset is EINVAL.  So is any other negative length, or a range that runs
//    past the biggest offset there is.  Before, a negative offset on a small file stored as metadata copied from or into
//    the memory in front of its data, like lio_get or lio_put with -o, and a negative length tried to allocate a
//    negative size.  lio2lio has 2 offsets.  The others pass 0 for the 2nd.
//
//    Before it, like a read or write, a copy from an LStore handle that wasn't opened for reading, or into one that
//    wasn't opened for writing, is EBADF.  See _lio_cant_read() and _lio_cant_write().  Before, the copies didn't look,
//    so a read only handle could be copied into.  lio_fs_copy_file_range() checks its own, and also turns down a
//    destination opened for appending, like copy_file_range().
//***********************************************************************

static gop_op_generic_t *_lio_cp_range_bad(lio_fd_t *fd, ex_off_t off1, ex_off_t off2, ex_off_t len)
{
    gop_op_status_t status;

    if ((off1 >= 0) && (off2 >= 0) && (len >= -1) && ((len <= 0) || ((len <= EX_OFF_MAX - off1) && (len <= EX_OFF_MAX - off2)))) return(NULL);

    log_printf(1, "ERROR: Bad copy range! fname=%s offset=" XOT " offset2=" XOT " len=" XOT "\n", fd->path, off1, off2, len);
    _op_set_status(status, OP_STATE_FAILURE, -EINVAL);
    return(gop_dummy(status));
}

//***********************************************************************
// _lio_cp_dest_past_max - A copy into an LStore file can't go past the biggest a file can be, lc->max_file_size.  It's
//    EFBIG, like a write.  With a length of -1 the copy's size isn't known yet, so it's only turned down if it starts at
//    or past it.  lio2lio checks again in lio_cp_lio2lio_fn() once it knows the source's size, and local2lio in
//    lio_cp_local2lio_fn() if the source is a normal file.  A pipe's size isn't known.  The range has been checked by
//    _lio_cp_range_bad().
//***********************************************************************

static gop_op_generic_t *_lio_cp_dest_past_max(lio_fd_t *fd, ex_off_t off, ex_off_t len)
{
    gop_op_status_t status;
    ex_off_t max = fd->lc->max_file_size;

    if ((len == 0) || ((len == -1) ? (off < max) : (len <= max - off))) return(NULL);

    log_printf(1, "ERROR: The copy goes past max_file_size! fname=%s offset=" XOT " len=" XOT " max=" XOT "\n", fd->path, off, len, max);
    _op_set_status(status, OP_STATE_FAILURE, -EFBIG);
    return(gop_dummy(status));
}

//***********************************************************************
// local2local_real - Does the actual local2local copy operation
//***********************************************************************

gop_op_status_t local2local_real(lio_cp_fn_t *op, char *buffer, ex_off_t bufsize_in)
{
    char *rb, *wb, *tb;
    ex_off_t bufsize, err, modulo;
    ex_off_t rpos, wpos, rlen, wlen, tlen, nbytes, got, block_size;
    ex_off_t initial_len, base_len, pplen;
    gop_op_status_t status;
    struct stat sbuf;
    apr_time_t loop_start;
    double dt_loop;
    segment_copy_read_fn_t cp_read;
    segment_copy_write_fn_t cp_write;

    cp_read = (op->cp_hints & LIO_COPY_DIRECT_IO_READ) ? tbx_dio_read : tbx_normal_read;
    cp_write = (op->cp_hints & LIO_COPY_DIRECT_IO_WRITE) ? tbx_dio_write : tbx_normal_write;

    //** Set up the buffers
    modulo = (op->which_align == 0) ? op->offset : op->offset2;
    got = (modulo < 0) ? 0 : modulo;  //** Get the starting offset, -1=no seek
    block_size = 4096;
    tlen = (bufsize_in / 2 / block_size) - 1;
    pplen = block_size - (got % block_size);
    if (tlen <= 0) {
        bufsize = bufsize_in / 2;
        initial_len = base_len = bufsize;
    } else {
        base_len = tlen * block_size;
        bufsize = base_len + block_size;
        initial_len = base_len + pplen;
    }

   //** The buffer is split for R/W
    rb = buffer;
    wb = &(buffer[bufsize]);

    nbytes = op->len;
    status = gop_success_status;

    //** Read the initial block
    rpos = op->offset;
    wpos = op->offset2;

    if (rpos != -1) {
        lseek(fileno(op->sffd), rpos, SEEK_SET); //** Move to the start of the read

    } else {
        rpos = 0;
    }
    if (wpos != -1) {
        lseek(fileno(op->dffd), wpos, SEEK_SET); //** Move to the start of the write
    } else {
        wpos = 0;
    }

    if (nbytes < 0) {
        err = posix_fadvise(fileno(op->sffd), rpos, 0, POSIX_FADV_SEQUENTIAL);
        rlen = initial_len;
    } else {
        err = posix_fadvise(fileno(op->sffd), rpos, nbytes, POSIX_FADV_SEQUENTIAL);
        rlen = (nbytes > initial_len) ? initial_len : nbytes;
    }

    wlen = 0;
    rpos += rlen;
    if (nbytes > 0) nbytes -= rlen;

    loop_start = apr_time_now();
    got = cp_read(op->sffd, rb, rlen, -1);
    if (got == -1) {
        log_printf(1, "ERROR from fread=%d  rlen=" XOT " got=" XOT "\n", errno, rlen, got);
        status = gop_failure_status;
        goto finished;
    }
    rlen = got;

    bufsize = base_len;  //** Everything else uses the base_len

    do {
        //** Swap the buffers
        tb = rb;
        rb = wb;
        wb = tb;
        tlen = rlen;
        rlen = wlen;
        wlen = tlen;

        log_printf(1, "wpos=" XOT " rlen=" XOT " wlen=" XOT " nbytes=" XOT "\n", wpos, rlen, wlen, nbytes);
        loop_start = apr_time_now();

        //** Start the write
        err = cp_write(op->dffd, wb, wlen, -1);
    	if (err != wlen) {
            log_printf(1, "ERROR write failed! wpos=" XOT " len=" XOT " err=" XOT " errno=%d ferror=%d\n", wpos, wlen, err, errno, ferror(op->dffd));
            status = gop_failure_status;
            goto finished;
        }
        wpos += wlen;

        //** Read in the next block
        if (nbytes < 0) {
            rlen = bufsize;
        } else {
            rlen = (nbytes > bufsize) ? bufsize : nbytes;
        }
        if (rlen > 0) {
            got = cp_read(op->sffd, rb, rlen, -1);
            if (got == -1) { //** Got an error
                log_printf(1, "ERROR read failed and not EOF! errno=%d\n", errno);
                status = gop_failure_status;
                goto finished;
            }
            rlen = got;
            rpos += rlen;
            if (nbytes > 0) nbytes -= rlen;
        }

        dt_loop = apr_time_now() - loop_start;
        dt_loop /= (double)APR_USEC_PER_SEC;

        log_printf(1, "dt_loop=%lf nleft=" XOT " rlen=" XOT " err=%d\n", dt_loop, nbytes, rlen, errno);
    } while (rlen > 0);

    if (op->truncate == 1) {  //** Truncate if wanted.  The writes go straight to the descriptor so it has the position, not the FILE
        tlen = lseek(fileno(op->dffd), 0, SEEK_CUR);
        if (ftruncate(fileno(op->dffd), tlen) != 0) {
            //** A device like /dev/null can't be truncated, and doesn't need to be
            if ((fstat(fileno(op->dffd), &sbuf) != 0) || S_ISREG(sbuf.st_mode)) {
                log_printf(1, "ERROR with truncate! size=" XOT " errno=%d\n", tlen, errno);
                status = gop_failure_status;
            }
        }
    }

finished:
    return(status);
}


//***********************************************************************
// lio_cp_local2local - Copies a local file to LIO
//***********************************************************************

gop_op_status_t lio_cp_local2local_fn(void *arg, int id)
{
    lio_cp_fn_t *op = (lio_cp_fn_t *)arg;
    gop_op_status_t status;
    char *buffer;
    ex_off_t bufsize;
    int mine;

    buffer = op->buffer;
    bufsize = _lio_cp_bufsize(op->buffer, op->bufsize, &mine);

    if (mine) { //** Need to make it ourself
        tbx_type_malloc(buffer, char, bufsize);
        TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_LIO_LOCAL2LOCAL].submitted);
    }

    status = local2local_real(op, buffer, bufsize);

    //** Clean up
    if (mine) {
        tbx_free(buffer);
        TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_LIO_LOCAL2LOCAL].finished);
    }
    return(status);
}

//***********************************************************************

gop_op_generic_t *lio_cp_local2local_gop(FILE *sfd, FILE *dfd, ex_off_t bufsize, char *buffer, ex_off_t src_offset, ex_off_t dest_offset, ex_off_t len, int truncate, lio_copy_hint_t cp_hints, lio_segment_rw_hints_t *rw_hints, int which_align)
{
    lio_cp_fn_t *op;

    tbx_type_malloc_clear(op, lio_cp_fn_t, 1);

    op->buffer = buffer;
    op->bufsize = bufsize;
    op->offset = src_offset;
    op->offset2 = dest_offset;
    op->len = len;
    op->sffd = sfd;
    op->dffd = dfd;
    op->truncate = truncate;
    op->cp_hints = cp_hints;
    op->rw_hints = rw_hints;
    op->which_align = which_align;

    return(gop_tp_op_new(lio_gc->tpc_unlimited, NULL, lio_cp_local2local_fn, (void *)op, tbx_free, 1));

}

//***********************************************************************
// lio_cp_local2lio - Copies a local file to LIO
//***********************************************************************

gop_op_status_t lio_cp_local2lio_fn(void *arg, int id)
{
    lio_cp_fn_t *op = (lio_cp_fn_t *)arg;
    gop_op_status_t status = gop_success_status;
    char *buffer;
    ex_off_t bufsize, len, got, off;
    lio_file_handle_t *lfh = op->dlfd->fh;
    tbx_tbuf_t tbuf;
    ex_tbx_iovec_t iov;
    int nfd, localbuf, held;
    FILE *ffd = op->sffd;
    segment_copy_read_fn_t cp_read;

    cp_read = (op->cp_hints & LIO_COPY_DIRECT_IO_READ) ? tbx_dio_read : tbx_normal_read;

    //** See if we have a pipe or a normal file.  A normal file's length is from where it's at to its end
    len = 0;
    if (op->len == -1) {
        nfd = fileno(ffd);
        len = lseek(nfd, 0, SEEK_CUR);  //** Get the current position
        if (len != -1) {
            op->len = lseek(nfd, 0, SEEK_END) - len;
            if (op->len < 0) op->len = 0;  //** We're past the end so there's nothing to copy
            lseek(nfd, len, SEEK_SET);
        }
    }

    //** Now that a normal file's length is known it can't go past the biggest a file can be, like lio2lio.  Before, only
    //** where it started was checked when it was -1.  See _lio_cp_dest_past_max().  A pipe's isn't known so it can.
    if ((op->len > 0) && (op->len > lfh->lc->max_file_size - op->offset)) {
        log_printf(1, "ERROR: The copy goes past max_file_size! fname=%s offset=" XOT " len=" XOT " max=" XOT "\n", op->dlfd->path, op->offset, op->len, lfh->lc->max_file_size);
        _op_set_status(status, OP_STATE_FAILURE, -EFBIG);
        return(status);  //** Nothing's been changed so the destination isn't flagged as modified
    }

    if (stream_drop(op->dlfd) != OP_STATE_SUCCESS) return(gop_failure_status);  //** We don't go through the stream buffer

    //** We make our own buffer if we weren't given one or it's too small.  localbuf says we made it so it's freed at the end
    buffer = op->buffer;
    bufsize = _lio_cp_bufsize(op->buffer, op->bufsize, &localbuf) - 1;
    if (bufsize < lfh->lc->small_files_in_metadata_max_size) {
        bufsize = lfh->lc->small_files_in_metadata_max_size;
        localbuf = 1;
    }
    if (localbuf) { //** Need to make it ourself
        tbx_type_malloc(buffer, char, bufsize+1);
        TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_LIO_LOCAL2LIO].submitted);
    }

    tbx_tbuf_single(&tbuf, bufsize, buffer);

    //** Read the initial block to determine where the data goes metadata vs depot.  Whenever the data goes in the segment
    //** it's held there until it's written.  Otherwise a truncate could move what's there to the metadata and empty the
    //** segment while we're writing to it.
    got = (op->len != -1) ? op->len + op->offset : op->offset;
    if (got > lfh->lc->small_files_in_metadata_max_size) {  //** Goes in the segment
        if (lio_segment_hold_tier(op->dlfd) != OP_STATE_SUCCESS) {
            status = gop_failure_status;
            goto cleanup;
        }
        status = gop_sync_exec_status(segment_put_gop(lfh->lc->tpc_unlimited, lfh->lc->da, op->rw_hints, cp_read, ffd, lfh->seg, op->offset, op->len, bufsize, buffer, op->truncate, 3600));
        lio_segment_release(op->dlfd);
        goto cleanup;
    }

    //** Let's read the initial block.  If we know the length we read all of it.  It fits in the buffer since it ends
    //** before the metadata limit, which the buffer's at least as big as.  Otherwise we read what would fill the metadata
    //** to see if it all fits, or the whole buffer if nothing goes in the metadata.
    if (op->len == -1) {
        len = (lfh->lc->small_files_in_metadata_max_size > 0) ? lfh->lc->small_files_in_metadata_max_size-op->offset : bufsize;
    } else {
        len = op->len;
    }

    got = cp_read(ffd, buffer, len, -1);
    if (got < 0) {  //** Read error
        status = gop_failure_status;
        goto cleanup;
    }
    if ((got != len) || (op->len != -1)) { //** We have all the data, either it's all that was asked for or we hit the EOF
        off = got + op->offset;
        held = 0;
        if (off <= lfh->lc->small_files_in_metadata_max_size) { //** Fits in the metadata
            //** The tier is checked and the data stored with the lock held.  Otherwise a write or truncate could move the
            //** data to the segment, freeing the buffer, or resize it while we copy into it.
            apr_thread_mutex_lock(lfh->lock);
            if (lfh->data_size != -1) { //** Already in metadata so just update
                if (off > lfh->max_data_allocated) { //** Need to grow the space
                    _metadata_grow(lfh, off);
                }
                if (got > 0) memcpy(lfh->data + op->offset, buffer, got);
                if (op->truncate || (off > lfh->data_size)) {  //** The copy sets the size if it truncates or grows the file
                    if (lfh->data_size > off) memset(lfh->data + off, 0, lfh->data_size - off);  //** Keep what's past the end zeroed
                    lfh->data_size = off;
                }
            } else if (op->truncate) {  //** Stored in the segment currently.  We can truncate so switch tiers and store the data
                if (_lio_set_data_tier(op->dlfd, off) == OP_STATE_SUCCESS) {  //** This leaves no more than off bytes
                    if (got > 0) memcpy(lfh->data + op->offset, buffer, got);
                    lfh->data_size = off;
                } else {
                    status = gop_failure_status;
                }
            } else { //** Dump it in the segment
                held = _lio_segment_hold(lfh);
            }
            apr_thread_mutex_unlock(lfh->lock);
        } else { //** To big so dump in segment
            if (lio_segment_hold_tier(op->dlfd) == OP_STATE_SUCCESS) {
                held = 1;
            } else {
                status = gop_failure_status;
            }
        }

        if (held) {
            if (got > 0) {
                iov.offset = op->offset; iov.len = got;
                status = gop_sync_exec_status(segment_write(lfh->seg, lfh->lc->da, NULL, 1, &iov, &tbuf, 0, lfh->lc->timeout));
            }
            if ((status.op_status == OP_STATE_SUCCESS) && (op->truncate)) {  //** Drop anything past the end of what we copied
                status = gop_sync_exec_status(lio_segment_truncate(lfh->seg, lfh->lc->da, off, lfh->lc->timeout));
            }
            lio_segment_release(op->dlfd);
        }

        goto cleanup;
    }

    //** Force it to be in the segment
    if (lio_segment_hold_tier(op->dlfd) != OP_STATE_SUCCESS) {
        status = gop_failure_status;
        goto cleanup;
    }
    if (got > 0) {
        iov.offset = op->offset; iov.len = got;
        status = gop_sync_exec_status(segment_write(lfh->seg, lfh->lc->da, NULL, 1, &iov, &tbuf, 0, lfh->lc->timeout));
    }
    if (status.op_status == OP_STATE_SUCCESS) {
        if (op->len != -1) op->len -= got;
        op->offset += got;
        status = gop_sync_exec_status(segment_put_gop(lfh->lc->tpc_unlimited, lfh->lc->da, op->rw_hints, cp_read, ffd, lfh->seg, op->offset, op->len, bufsize, buffer, op->truncate, 3600));
    }
    lio_segment_release(op->dlfd);

cleanup:
    stream_drop(op->dlfd);  //** Someone could have loaded the old data
    apr_thread_mutex_lock(lfh->lock);
    tbx_atomic_set(lfh->modified, 1); //** Flag it as modified so the new exnode gets stored
    lfh->mtime_is_set = 0;  //** Copying into it changes the modify time
    apr_thread_mutex_unlock(lfh->lock);

    //** Clean up
    if (localbuf) {
        tbx_free(buffer);
        TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_LIO_LOCAL2LIO].finished);
    }

    notify_printf(op->dlfd->lc->notify, 1, op->dlfd->creds, "COPY_WRITE: fname=%s fd=" XIDT " STATUS=%s\n", op->dlfd->path, op->dlfd->id, ((status.op_status == OP_STATE_SUCCESS) ? "SUCCESS" : "FAIL"));

    return(status);
}

//***********************************************************************

gop_op_generic_t *lio_cp_local2lio_gop(FILE *sfd, lio_fd_t *dfd, ex_off_t bufsize, char *buffer, ex_off_t offset, ex_off_t len, int truncate, lio_copy_hint_t cp_hints, lio_segment_rw_hints_t *rw_hints)
{
    lio_cp_fn_t *op;
    gop_op_generic_t *gop;

    if ((gop = _lio_cant_write(dfd)) != NULL) return(gop);  //** See _lio_cp_range_bad()
    if ((gop = _lio_cp_range_bad(dfd, offset, 0, len)) != NULL) return(gop);
    if ((gop = _lio_cp_dest_past_max(dfd, offset, len)) != NULL) return(gop);

    tbx_type_malloc_clear(op, lio_cp_fn_t, 1);

    op->buffer = buffer;
    op->bufsize = bufsize;
    op->offset = offset;
    op->len = len;
    op->sffd = sfd;
    op->dlfd = dfd;
    op->truncate = truncate;
    op->cp_hints = cp_hints;
    op->rw_hints = rw_hints;

    return(gop_tp_op_new(dfd->lc->tpc_unlimited, NULL, lio_cp_local2lio_fn, (void *)op, tbx_free, 1));

}

//***********************************************************************
// metadata_lio2local - Copies the data from an LStore file with data stored as
//       metadata to a local file
//***********************************************************************

gop_op_status_t _metadata_lio2local(lio_cp_fn_t *op, segment_copy_write_fn_t cp_write)
{
    gop_op_status_t status = gop_success_status;
    ex_off_t got;
    lio_file_handle_t *lfh = op->slfd->fh;
    FILE *ffd = op->dffd;
    char *buffer;

    //** NOTE: The fh lock is held on entry and released here.  The data's copied first since the lock can't be held while
    //**    writing the local file, and once it's released the buffer can be resized or freed.
    if (op->len == -1) op->len = lfh->data_size - op->offset;
    if ((op->offset > lfh->data_size) || ((op->offset + op->len) > lfh->data_size)) {
        apr_thread_mutex_unlock(lfh->lock);
        return(gop_failure_status);
    }
    tbx_type_malloc(buffer, char, op->len+1);
    if (op->len > 0) memcpy(buffer, lfh->data + op->offset, op->len);
    apr_thread_mutex_unlock(lfh->lock);

    got = cp_write(ffd, buffer, op->len, -1);
    if (got != op->len) status = gop_failure_status;
    tbx_free(buffer);
    return(status);
}

//***********************************************************************
// lio_cp_lio2local - Copies a LIO file to a local file
//***********************************************************************

gop_op_status_t lio_cp_lio2local_fn(void *arg, int id)
{
    lio_cp_fn_t *op = (lio_cp_fn_t *)arg;
    gop_op_status_t status;
    char *buffer;
    ex_off_t bufsize;
    int mine;
    lio_file_handle_t *lfh = op->slfd->fh;
    FILE *ffd = op->dffd;
    segment_copy_write_fn_t cp_write;

    cp_write = (op->cp_hints & LIO_COPY_DIRECT_IO_WRITE) ? tbx_dio_write : tbx_normal_write;

    if (stream_flush(op->slfd) != OP_STATE_SUCCESS) return(gop_failure_status);  //** We don't go through the stream buffer

    apr_thread_mutex_lock(lfh->lock);
    if (_lio_segment_hold(lfh)) {   //** Data stored in the segment.  It's held there until we're done.
        apr_thread_mutex_unlock(lfh->lock);
        buffer = op->buffer;
        bufsize = _lio_cp_bufsize(op->buffer, op->bufsize, &mine) - 1;
        if (mine) { //** Need to make it ourself
            tbx_type_malloc(buffer, char, bufsize+1);
            TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_LIO_LIO2LOCAL].submitted);
        }

        status = gop_sync_exec_status(segment_get_gop(lfh->lc->tpc_unlimited, lfh->lc->da, op->rw_hints, lfh->seg, cp_write, ffd, op->offset, op->len, bufsize, buffer, 3600));
        lio_segment_release(op->slfd);

        //** Clean up
        if (mine) {
            tbx_free(buffer);
            TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_LIO_LIO2LOCAL].finished);
        }
    } else {  //** Stored as metadata
        status = _metadata_lio2local(op, cp_write);  //** This releases the lock
    }


    notify_printf(op->slfd->lc->notify, 1, op->slfd->creds, "COPY_READ: fname=%s fd=" XIDT " STATUS=%s\n", op->slfd->path, op->slfd->id, ((status.op_status == OP_STATE_SUCCESS) ? "SUCCESS" : "FAIL"));

    return(status);
}

//***********************************************************************

gop_op_generic_t *lio_cp_lio2local_gop(lio_fd_t *sfd, FILE *dfd, ex_off_t bufsize, char *buffer, ex_off_t offset, ex_off_t len, lio_copy_hint_t cp_hints, lio_segment_rw_hints_t *rw_hints)
{
    lio_cp_fn_t *op;
    gop_op_generic_t *gop;

    if ((gop = _lio_cant_read(sfd)) != NULL) return(gop);  //** See _lio_cp_range_bad()
    if ((gop = _lio_cp_range_bad(sfd, offset, 0, len)) != NULL) return(gop);

    tbx_type_malloc_clear(op, lio_cp_fn_t, 1);

    op->buffer = buffer;
    op->bufsize = bufsize;
    op->offset = offset;
    op->len = len;
    op->slfd = sfd;
    op->dffd = dfd;
    op->cp_hints = cp_hints;
    op->rw_hints = rw_hints;

    return(gop_tp_op_new(sfd->lc->tpc_unlimited, NULL, lio_cp_lio2local_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// cp_seg2buffer - Reads what's being copied from the source's segment into a buffer.
//     The data's held in the segment on entry and released here, before the destination's touched.
//     They could be the same file, and storing the data can change the destination's tier, which waits for the holds to go.
//***********************************************************************

static gop_op_status_t cp_seg2buffer(lio_cp_fn_t *op, char *buf)
{
    lio_file_handle_t *sfh = op->slfd->fh;
    gop_op_status_t status = gop_success_status;
    tbx_tbuf_t tbuf;
    ex_tbx_iovec_t iov;

    if ((op->offset + op->len) > lio_size(op->slfd)) {  //** Check that the source range is good
        status = gop_failure_status;
    } else if (op->len > 0) {
        tbx_tbuf_single(&tbuf, op->len, buf);
        iov.len = op->len; iov.offset = op->offset;
        status = gop_sync_exec_status(segment_read(sfh->seg, sfh->lc->da, NULL, 1, &iov, &tbuf, 0, sfh->lc->timeout));
    }
    lio_segment_release(op->slfd);

    return(status);
}

//***********************************************************************
// cp_put_buffer - Stores the data for a copy that's in a buffer in the destination.  If the destination's data is in the
//     metadata and it'll still fit, it goes there.  Otherwise it goes in the segment, like a write would.  That's decided
//     with the lock held, since a write or truncate can move the data or resize the buffer at any time.
//***********************************************************************

static gop_op_status_t cp_put_buffer(lio_cp_fn_t *op, char *buf, ex_off_t dend)
{
    lio_file_handle_t *dfh = op->dlfd->fh;
    gop_op_status_t status = gop_success_status;
    tbx_tbuf_t tbuf;
    ex_tbx_iovec_t iov;
    ex_off_t dsize;

    apr_thread_mutex_lock(dfh->lock);
    dsize = ((op->truncate == 1) || (dend > dfh->data_size)) ? dend : dfh->data_size;  //** The size when we're done
    if ((dfh->data_size != -1) && (dsize <= dfh->lc->small_files_in_metadata_max_size)) {  //** It goes in the metadata, which holds up to the limit
        if (dsize > dfh->max_data_allocated) _metadata_grow(dfh, dsize);
        if (op->len > 0) memcpy(dfh->data + op->offset2, buf, op->len);
        if (dfh->data_size > dsize) memset(dfh->data + dsize, 0, dfh->data_size - dsize);  //** Truncated so keep what's past the end zeroed
        dfh->data_size = dsize;
        tbx_atomic_set(dfh->modified, 1);
        dfh->mtime_is_set = 0;  //** Copying into it changes the modify time
        apr_thread_mutex_unlock(dfh->lock);
        return(status);
    }

    //** It goes in the segment
    if (_lio_set_data_tier(op->dlfd, dfh->lc->small_files_in_metadata_max_size+1) != OP_STATE_SUCCESS) {
        apr_thread_mutex_unlock(dfh->lock);
        return(gop_failure_status);
    }
    _lio_segment_hold(dfh);
    apr_thread_mutex_unlock(dfh->lock);

    if (op->len > 0) {
        tbx_tbuf_single(&tbuf, op->len, buf);
        iov.len = op->len; iov.offset = op->offset2;
        status = gop_sync_exec_status(segment_write(dfh->seg, dfh->lc->da, NULL, 1, &iov, &tbuf, 0, dfh->lc->timeout));
    }
    if ((status.op_status == OP_STATE_SUCCESS) && (op->truncate == 1)) {  //** Truncate the segment
        //** A depot that couldn't release its space fails the truncate even though the size changed.  That's fine.
        if ((gop_sync_exec(lio_segment_truncate(dfh->seg, dfh->lc->da, dsize, dfh->lc->timeout)) != OP_STATE_SUCCESS) && (segment_size(dfh->seg) != dsize)) {
            log_printf(0, "ERROR truncating the destination! fname=%s size=" XOT "\n", op->dlfd->path, dsize);
            status = gop_failure_status;
        }
    }
    lio_segment_release(op->dlfd);

    return(status);
}

//***********************************************************************
// lio_cp_lio2lio - Copies a LIO file to another LIO file
//***********************************************************************

gop_op_status_t lio_cp_lio2lio_fn(void *arg, int id)
{
    lio_cp_fn_t *op = (lio_cp_fn_t *)arg;
    gop_op_status_t status;
    lio_file_handle_t *sfh = op->slfd->fh;
    lio_file_handle_t *dfh = op->dlfd->fh;
    char *buffer, *sbuf;
    ex_off_t bufsize;
    ex_off_t dend, dsize, ssize;
    int used, sheld, mine;
    const int sigsize = 10*1024;
    char sig1[sigsize], sig2[sigsize];

    //** We don't go through the stream buffers
    if ((stream_flush(op->slfd) != OP_STATE_SUCCESS) || (stream_drop(op->dlfd) != OP_STATE_SUCCESS)) return(gop_failure_status);

    //** Get the range and the destination's size when we're done.  Only what's in the source can be copied, so a range
    //** running past its end stops there.  The destination keeps anything past the range unless it's truncated.
    ssize = lio_size(op->slfd);
    if ((op->len == -1) || ((op->offset + op->len) > ssize)) {
        op->len = ssize - op->offset;
        if (op->len < 0) op->len = 0;
    }
    if ((op->len == 0) && (op->truncate == 0)) {  //** Nothing to copy so leave the destination alone
        status = gop_success_status;
        goto finished;
    }
    if (op->len > dfh->lc->max_file_size - op->offset2) {  //** Past the biggest a file can be.  A length of -1 wasn't known until now.  See _lio_cp_dest_past_max()
        log_printf(1, "ERROR: The copy goes past max_file_size! fname=%s offset=" XOT " len=" XOT " max=" XOT "\n", op->dlfd->path, op->offset2, op->len, dfh->lc->max_file_size);
        _op_set_status(status, OP_STATE_FAILURE, -EFBIG);
        return(status);  //** Nothing's been changed so the destination isn't flagged as modified
    }
    dend = op->offset2 + op->len;
    dsize = lio_size(op->dlfd);
    if ((op->truncate == 1) || (dend > dsize)) dsize = dend;

    //** See where the source data is.  If it's in the metadata we copy what's needed, since the buffer can be resized
    //** or freed once the lock's released.  Otherwise it's held in the segment until we're done with it.
    sbuf = NULL;
    apr_thread_mutex_lock(sfh->lock);
    sheld = _lio_segment_hold(sfh);
    if ((sheld == 0) && ((op->offset + op->len) <= sfh->data_size)) {
        tbx_type_malloc(sbuf, char, op->len+1);
        if (op->len > 0) memcpy(sbuf, sfh->data + op->offset, op->len);
    }
    apr_thread_mutex_unlock(sfh->lock);
    if ((sheld == 0) && (sbuf == NULL)) {  //** The source range is bad
        status = gop_failure_status;
        goto finished;
    }

    //** The destination's final size tells us where its data should go, so a small range copied into a big file leaves
    //** the file in the segment.  If it's small enough for the metadata the source data is read into a buffer first.  The
    //** size is just a guide since the destination can change.  cp_put_buffer works out where it goes with the lock held.
    if ((sheld == 1) && (dsize <= dfh->lc->small_files_in_metadata_max_size)) {  //** The metadata holds up to the limit, like a write
        tbx_type_malloc(sbuf, char, op->len+1);
        sheld = 0;
        status = cp_seg2buffer(op, sbuf);  //** This releases the source
        if (status.op_status != OP_STATE_SUCCESS) {
            tbx_free(sbuf);
            goto finished;
        }
    }

    if (sbuf) {  //** The data's in a buffer so store it
        status = cp_put_buffer(op, sbuf, dend);
        tbx_free(sbuf);
        goto finished;
    }

    //** If we made it there then both source and dest should be in the segment.  The source is already held there.
    //** Holding the destination can move it to the segment, which doesn't wait for the source's hold.  If they're the
    //** same file the data's already in the segment, so there's nothing to move.
    if (lio_segment_hold_tier(op->dlfd) != OP_STATE_SUCCESS) {  //** Make sure the destintation is in the segment tier
        lio_segment_release(op->slfd);
        status = gop_failure_status;
        goto finished;
    }

    //** Check if we can do a depot->depot direct copy.  The clone makes the destination an exact copy of the whole
    //** source, so it can only stand in for a copy of all of the source to the start of a destination that's no bigger.
    //** For any other range it would put the data in the wrong place, copy more than was asked for, or drop the end
    //** of the destination.
    status = gop_failure_status;
    if ((op->offset == 0) && (op->offset2 == 0) && (op->len >= ssize) && (lio_size(op->dlfd) <= ssize) && ((op->cp_hints & LIO_COPY_INDIRECT) == 0)) {
        used = 0;
        segment_signature(sfh->seg, sig1, &used, sigsize);
        used = 0;
        segment_signature(dfh->seg, sig2, &used, sigsize);

        if (strcmp(sig1, sig2) == 0) {
            status = gop_sync_exec_status(segment_clone(sfh->seg, dfh->lc->da, &(dfh->seg), CLONE_STRUCT_AND_DATA, NULL, dfh->lc->timeout));
        }
    }

    //** If the signatures don't match or the clone failed do a slow indirect copy passing through the client
    if (status.op_status == OP_STATE_FAILURE) {
        buffer = op->buffer;
        bufsize = _lio_cp_bufsize(op->buffer, op->bufsize, &mine) - 1;

        if (mine) { //** Need to make it ourself
            tbx_type_malloc(buffer, char, bufsize+1);
            TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_LIO_LIO2LIO].submitted);
        }
        //** Only truncate if asked.  Otherwise copying a range into the middle of a file would cut off the rest of it.
        status = gop_sync_exec_status(lio_segment_copy_gop(dfh->lc->tpc_unlimited, dfh->lc->da, op->rw_hints, sfh->seg, dfh->seg, op->offset, op->offset2, op->len, bufsize, buffer, op->truncate, dfh->lc->timeout));

        //** Clean up
        if (mine) {
            tbx_free(buffer);
            TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_LIO_LIO2LIO].finished);
        }
    }
    lio_segment_release(op->dlfd);
    lio_segment_release(op->slfd);

finished:
    stream_drop(op->dlfd);  //** Someone could have loaded the old data

    notify_printf(op->slfd->lc->notify, 1, op->slfd->creds, "COPY_READ: fname=%s fd=" XIDT " STATUS=%s\n", op->slfd->path, op->slfd->id, ((status.op_status == OP_STATE_SUCCESS) ? "SUCCESS" : "FAIL"));
    notify_printf(op->dlfd->lc->notify, 1, op->dlfd->creds, "COPY_WRITE: fname=%s fd=" XIDT " STATUS=%s\n", op->dlfd->path, op->dlfd->id, ((status.op_status == OP_STATE_SUCCESS) ? "SUCCESS" : "FAIL"));

    apr_thread_mutex_lock(dfh->lock);
    tbx_atomic_set(dfh->modified, 1); //** Flag it as modified so the new exnode gets stored
    dfh->mtime_is_set = 0;  //** Copying into it changes the modify time
    apr_thread_mutex_unlock(dfh->lock);

    return(status);
}

//***********************************************************************

gop_op_generic_t *lio_cp_lio2lio_gop(lio_fd_t *sfd, lio_fd_t *dfd, ex_off_t bufsize, char *buffer, ex_off_t src_offset, ex_off_t dest_offset, ex_off_t len, lio_copy_hint_t cp_hints, lio_segment_rw_hints_t *rw_hints)
{
    lio_cp_fn_t *op;
    gop_op_generic_t *gop;

    if ((gop = _lio_cant_read(sfd)) != NULL) return(gop);  //** See _lio_cp_range_bad()
    if ((gop = _lio_cant_write(dfd)) != NULL) return(gop);
    if ((gop = _lio_cp_range_bad(dfd, src_offset, dest_offset, len)) != NULL) return(gop);
    if ((gop = _lio_cp_dest_past_max(dfd, dest_offset, len)) != NULL) return(gop);

    tbx_type_malloc_clear(op, lio_cp_fn_t, 1);

    op->buffer = buffer;
    op->bufsize = bufsize;
    op->offset = src_offset;
    op->offset2 = dest_offset;
    op->len = len;
    op->slfd = sfd;
    op->dlfd = dfd;
    op->cp_hints = cp_hints;
    op->rw_hints = rw_hints;

    return(gop_tp_op_new(dfd->lc->tpc_unlimited, NULL, lio_cp_lio2lio_fn, (void *)op, tbx_free, 1));
}

//*************************************************************************
// _cp_same_file - Checks if the LIO source and destination are the same file.
//    This includes symlinks and hard links.
//*************************************************************************

int _cp_same_file(lio_path_tuple_t *src, lio_path_tuple_t *dest)
{
    char rp_src[PATH_MAX], rp_dest[PATH_MAX];
    int ftype;
    ex_id_t src_ino, dest_ino;

    if (lio_realpath(src->lc, src->creds, src->path, rp_src) != 0) return(0);  //** One of them doesn't exist
    if (lio_realpath(dest->lc, dest->creds, dest->path, rp_dest) != 0) return(0);
    if (strcmp(rp_src, rp_dest) == 0) return(1);

    //** Hard links have different names but the same inode
    _open_exists_inode(src->lc, src->creds, rp_src, &ftype, &src_ino);
    _open_exists_inode(dest->lc, dest->creds, rp_dest, &ftype, &dest_ino);
    return((src_ino != 0) && (src_ino == dest_ino));
}

//*************************************************************************
// _cp_local_is_lio - Checks if a local file is the LIO file seen through an LStore FUSE mount.  The mount gives
//    the file's inode as its system.inode attribute.  Copying it to itself would truncate it before it's read.
//    The paths aren't translated when auto_translate is off or the mount isn't in the config.
//*************************************************************************

#ifndef FUSE_SUPER_MAGIC
#define FUSE_SUPER_MAGIC 0x65735546
#endif

static int _cp_local_is_lio(const char *local_path, lio_path_tuple_t *lt)
{
    char rp[PATH_MAX], val[64];
    struct statfs sfs;
    ssize_t n;
    int ftype;
    ex_id_t local_ino, ino;

    if (statfs(local_path, &sfs) != 0) return(0);  //** It's not there
    if (sfs.f_type != FUSE_SUPER_MAGIC) return(0);  //** Can only be one of ours through FUSE
    n = getxattr(local_path, "system.inode", val, sizeof(val)-1);  //** It follows links like lio_realpath() does
    if (n <= 0) return(0);
    val[n] = '\0';
    if (sscanf(val, XIDT, &local_ino) != 1) return(0);

    if (lio_realpath(lt->lc, lt->creds, lt->path, rp) != 0) return(0);
    ino = 0;
    _open_exists_inode(lt->lc, lt->creds, rp, &ftype, &ino);
    return((ino != 0) && (ino == local_ino));
}

//*************************************************************************
// _cp_same_dest - Checks if the copy's destination, which is there, is its source.  Opening it truncates it
//*************************************************************************

static int _cp_same_dest(lio_cp_file_t *cp)
{
    struct stat ss, ds;

    if (cp->dest_tuple.is_lio) {
        return((cp->src_tuple.is_lio) ? _cp_same_file(&(cp->src_tuple), &(cp->dest_tuple)) : _cp_local_is_lio(cp->src_tuple.path, &(cp->dest_tuple)));
    } else if (cp->src_tuple.is_lio) {
        return(_cp_local_is_lio(cp->dest_tuple.path, &(cp->src_tuple)));
    }

    //** Both local.  The same file has the same device and inode, which also catches hard links.  stat() follows symlinks
    if (stat(cp->src_tuple.path, &ss) != 0) return(0);
    if (stat(cp->dest_tuple.path, &ds) != 0) return(0);
    return(((ss.st_dev == ds.st_dev) && (ss.st_ino == ds.st_ino)) ? 1 : 0);
}

//*************************************************************************
// _cp_lio_dest_open and _cp_local_dest_open - Open the copy's destination.  A new one is made with O_EXCL so we know
//    it's ours and can remove it if the copy fails.  If someone else makes it first it's just opened and truncated,
//    like cp does, and left alone on a failure.  *created says which it was.  *already_exists is updated if it
//    shows up.  One that's there is only opened if it isn't the source, and *same says if it was.  That includes one
//    we didn't see at first, like a FUSE mount that had cached that the name wasn't there.
//*************************************************************************

static lio_fd_t *_cp_lio_dest_open(lio_cp_file_t *cp, int *already_exists, int *created, int *same)
{
    lio_path_tuple_t *dest = &(cp->dest_tuple);
    lio_fd_t *fd = NULL;
    const char *val[1] = { cp->create_val };

    *created = 0;
    *same = 0;
    if (*already_exists == 0) {
        gop_sync_exec(lio_open_attrs_gop(dest->lc, dest->creds, dest->path, lio_fopen_flags("wx"), NULL, &fd, 60, &(cp->create_attr), val, &(cp->create_size), cp->n_create));
        if (fd) {
            *created = 1;
            return(fd);
        }
        *already_exists = lio_exists(dest->lc, dest->creds, dest->path);
        if (*already_exists == 0) return(NULL);  //** It failed for some other reason
    }

    *same = _cp_same_dest(cp);
    if (*same) return(NULL);
    gop_sync_exec(lio_open_attrs_gop(dest->lc, dest->creds, dest->path, lio_fopen_flags("w"), NULL, &fd, 60, &(cp->create_attr), val, &(cp->create_size), cp->n_create));
    return(fd);
}

static FILE *_cp_local_dest_open(lio_cp_file_t *cp, int *already_exists, int *created, int *same)
{
    const char *path = cp->dest_tuple.path;
    FILE *fd;

    *created = 0;
    *same = 0;
    if (*already_exists == 0) {
        fd = tbx_io_fopen(path, "wx");
        if (fd) {
            *created = 1;
            return(fd);
        }
        if (errno != EEXIST) return(NULL);  //** It failed for some other reason
        *already_exists = lio_os_local_filetype(path);
    }

    *same = _cp_same_dest(cp);
    if (*same) return(NULL);
    return(tbx_io_fopen(path, "w"));
}

//*************************************************************************
// _cp_local_dest_close_failed - Closing a local destination can fail, and the copy with it.  The data's written
//    straight to the descriptor, so the close is where a write error the file system put off shows up, like on NFS.
//    Before, it was ignored, so the copy said it worked and a destination we made with part of the data was kept.
//    Like cp, it's an error.
//*************************************************************************

static void _cp_local_dest_close_failed(lio_cp_file_t *cp)
{
    info_printf(lio_ifd, 0, "ERROR: Failed closing destination file!  path=%s errno=%d\n", cp->dest_tuple.path, errno);
    log_printf(0, "ERROR: Failed closing destination file!  path=%s errno=%d\n", cp->dest_tuple.path, errno);
}

//*************************************************************************
// lio_file_copy_op - Actual cp function.  Copies a regex to a dest *dir*
//*************************************************************************

gop_op_status_t lio_file_copy_op(void *arg, int id)
{
    lio_cp_file_t *cp = (lio_cp_file_t *)arg;
    gop_op_status_t status, close_status;
    FILE *sffd, *dffd;
    lio_fd_t *slfd, *dlfd;
    int already_exists, created, ftype, flag, same;
    char *buffer;
    struct stat stat_link, stat_object;

    //** The destination's only opened once the source is.  Opening it truncates it, so if the source can't be opened
    //** an existing destination is left alone.
    buffer = NULL;
    created = 0;  //** Only a destination we made is removed if the copy fails
    same = 0;
    sffd = dffd = NULL;
    slfd = dlfd = NULL;

    if (((cp->src_tuple.is_lio == 0) && (cp->dest_tuple.is_lio == 0)) && (cp->enable_local == 0)) {  //** Not allowed to both go to disk
        info_printf(lio_ifd, 0, "Both source(%s) and destination(%s) are local files! enable_local=%d\n", cp->src_tuple.path, cp->dest_tuple.path, cp->enable_local);
        return(gop_failure_status);
    }

    already_exists = 0;  //** The destination's type if it's already there

    if (cp->src_tuple.is_lio == 0) {  //** Source is a local file and dest is lio (or local if enabled)
        ftype = lio_os_local_filetype(cp->src_tuple.path);
        sffd = tbx_io_fopen(cp->src_tuple.path, "r");
        if ((sffd) && (cp->cp_hints & LIO_COPY_DIRECT_IO_READ)) tbx_dio_init(sffd);

        if (cp->dest_tuple.is_lio == 1) {
            info_printf(lio_ifd, 0, "copy %s %s@%s:%s\n", cp->src_tuple.path, an_cred_get_id(cp->dest_tuple.creds, NULL), cp->dest_tuple.lc->obj_name, cp->dest_tuple.path);
            already_exists = lio_exists(cp->dest_tuple.lc, cp->dest_tuple.creds, cp->dest_tuple.path); //** Track if the file was already there for cleanup

            if (sffd) dlfd = _cp_lio_dest_open(cp, &already_exists, &created, &same);  //** This checks it's not the source

            if (same) {  //** Src/dest are the same
                info_printf(lio_ifd, 0, "ERROR: Source and destination are the same! src=%s dest=%s\n", cp->src_tuple.path, cp->dest_tuple.path);
                status = gop_failure_status;
            } else if ((sffd == NULL) || (dlfd == NULL)) { //** Got an error
                if (sffd == NULL) {
                    info_printf(lio_ifd, 0, "ERROR: Failed opening source file!  path=%s\n", cp->src_tuple.path);
                } else {
                    info_printf(lio_ifd, 0, "ERROR: Failed opening destination file!  path=%s\n", cp->dest_tuple.path);
                }
                status = gop_failure_status;
            } else {
                tbx_malloc_align(buffer, getpagesize(), cp->bufsize);
                TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_LIO_FILE_COPY].submitted);
                status = gop_sync_exec_status(lio_cp_local2lio_gop(sffd, dlfd, cp->bufsize, buffer, 0, -1, 1, cp->cp_hints, cp->rw_hints));
            }
            if (dlfd != NULL) {
                close_status = gop_sync_exec_status(lio_close_gop(dlfd));
                if (close_status.op_status != OP_STATE_SUCCESS) status = close_status;
                if (status.op_status == OP_STATE_SUCCESS) {
                    if ((ftype & OS_OBJECT_EXEC_FLAG) != (already_exists & OS_OBJECT_EXEC_FLAG)) { //** Need to either set or unset the exec flag
                        flag = (ftype & OS_OBJECT_EXEC_FLAG) ? 1 : 0;
                        gop_sync_exec(os_object_exec_modify(cp->dest_tuple.lc->os, cp->dest_tuple.creds, cp->dest_tuple.path, flag));
                    }
                }
            }
            if (sffd != NULL) { tbx_io_fclose(sffd); }
        } else if (cp->enable_local == 1) {  //** local2local copy
            info_printf(lio_ifd, 0, "copy %s %s\n", cp->src_tuple.path, cp->dest_tuple.path);
            ftype = os_local_filetype_stat(cp->src_tuple.path, &stat_link, &stat_object);
            already_exists = lio_os_local_filetype(cp->dest_tuple.path); //** Track if the file was already there for cleanup

            dffd = (sffd) ? _cp_local_dest_open(cp, &already_exists, &created, &same) : NULL;  //** This checks it's not the source
            if ((dffd) && (cp->cp_hints & LIO_COPY_DIRECT_IO_WRITE)) tbx_dio_init(dffd);

            if (same) {  //** Src/dest are the same
                info_printf(lio_ifd, 0, "ERROR: Source and destination are the same! src=%s dest=%s\n", cp->src_tuple.path, cp->dest_tuple.path);
                status = gop_failure_status;
            } else if ((sffd == NULL) || (dffd == NULL)) { //** Got an error
                if (sffd == NULL) {
                    info_printf(lio_ifd, 0, "ERROR: Failed opening source file!  path=%s\n", cp->src_tuple.path);
                } else {
                    info_printf(lio_ifd, 0, "ERROR: Failed opening destination file!  path=%s\n", cp->dest_tuple.path);
                }
                status = gop_failure_status;
            } else {
                tbx_malloc_align(buffer, getpagesize(), cp->bufsize);
                TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_LIO_FILE_COPY].submitted);
                status = gop_sync_exec_status(lio_cp_local2local_gop(sffd, dffd, cp->bufsize, buffer, 0, 0, -1, 1, cp->cp_hints, cp->rw_hints, 0));
            }
            if ((dffd != NULL) && (tbx_io_fclose(dffd) != 0)) {  //** See _cp_local_dest_close_failed()
                _cp_local_dest_close_failed(cp);
                status = gop_failure_status;
            }
            if (sffd != NULL) { tbx_io_fclose(sffd); }

            if (status.op_status == OP_STATE_SUCCESS) {
                if ((ftype & OS_OBJECT_EXEC_FLAG) != (already_exists & OS_OBJECT_EXEC_FLAG)) { //** Need to either set or unset the exec flag
                    if (ftype & OS_OBJECT_EXEC_FLAG) {
                        chmod(cp->dest_tuple.path, stat_object.st_mode);
                    } else if (os_local_filetype_stat(cp->dest_tuple.path, &stat_link, &stat_object) != 0) {  //** The source isn't executable so none of the destination's exec bits should be set
                        stat_object.st_mode &= ~(S_IXUSR|S_IXGRP|S_IXOTH);
                        chmod(cp->dest_tuple.path, stat_object.st_mode);
                    }
                }
            }
        }
    } else if (cp->dest_tuple.is_lio == 0) {  //** Source is lio and dest is local
        info_printf(lio_ifd, 0, "copy %s@%s:%s %s\n", an_cred_get_id(cp->src_tuple.creds, NULL), cp->src_tuple.lc->obj_name, cp->src_tuple.path, cp->dest_tuple.path);
        already_exists = lio_os_local_filetype(cp->dest_tuple.path); //** Track if the file was already there for cleanup
        ftype = lio_exists(cp->src_tuple.lc, cp->src_tuple.creds, cp->src_tuple.path); //** Get the source's type

        gop_sync_exec(lio_open_gop(cp->src_tuple.lc, cp->src_tuple.creds, cp->src_tuple.path, lio_fopen_flags("r"), NULL, &slfd, 60));

        dffd = (slfd) ? _cp_local_dest_open(cp, &already_exists, &created, &same) : NULL;  //** This checks it's not the source
        if ((dffd) && (cp->cp_hints & LIO_COPY_DIRECT_IO_WRITE)) tbx_dio_init(dffd);

        if (same) {  //** Src/dest are the same
            info_printf(lio_ifd, 0, "ERROR: Source and destination are the same! src=%s dest=%s\n", cp->src_tuple.path, cp->dest_tuple.path);
            status = gop_failure_status;
        } else if ((dffd == NULL) || (slfd == NULL)) { //** Got an error
            if (slfd == NULL) {
                info_printf(lio_ifd, 0, "ERROR: Failed opening source file!  path=%s\n", cp->src_tuple.path);
            } else {
                info_printf(lio_ifd, 0, "ERROR: Failed opening destination file!  path=%s\n", cp->dest_tuple.path);
            }
            status = gop_failure_status;
        } else {
            tbx_malloc_align(buffer, getpagesize(), cp->bufsize);
            TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_LIO_FILE_COPY].submitted);
            status = gop_sync_exec_status(lio_cp_lio2local_gop(slfd, dffd, cp->bufsize, buffer, 0, -1, cp->cp_hints, cp->rw_hints));
        }
        if (slfd != NULL) gop_sync_exec(lio_close_gop(slfd));
        if ((dffd != NULL) && (tbx_io_fclose(dffd) != 0)) {  //** See _cp_local_dest_close_failed()
            _cp_local_dest_close_failed(cp);
            status = gop_failure_status;
        }
        if (status.op_status == OP_STATE_SUCCESS) {
            if ((ftype & OS_OBJECT_EXEC_FLAG) != (already_exists & OS_OBJECT_EXEC_FLAG)) { //** Need to either set or unset the exec flag
                already_exists = os_local_filetype_stat(cp->dest_tuple.path, &stat_link, &stat_object);
                if (ftype & OS_OBJECT_EXEC_FLAG)  {
                    if (stat_object.st_mode & S_IRUSR) stat_object.st_mode |= S_IXUSR;
                    if (stat_object.st_mode & S_IRGRP) stat_object.st_mode |= S_IXGRP;
                    if (stat_object.st_mode & S_IROTH) stat_object.st_mode |= S_IXOTH;
                    chmod(cp->dest_tuple.path, stat_object.st_mode);
                } else {  //** The source isn't executable so none of the destination's exec bits should be set
                    stat_object.st_mode &= ~(S_IXUSR|S_IXGRP|S_IXOTH);
                    chmod(cp->dest_tuple.path, stat_object.st_mode);
                }
            }
        }
    } else {               //** both source and dest are lio
        info_printf(lio_ifd, 0, "copy %s@%s:%s %s@%s:%s\n", an_cred_get_id(cp->src_tuple.creds, NULL), cp->src_tuple.lc->obj_name, cp->src_tuple.path, an_cred_get_id(cp->dest_tuple.creds, NULL), cp->dest_tuple.lc->obj_name, cp->dest_tuple.path);
        ftype = lio_exists(cp->src_tuple.lc, cp->src_tuple.creds, cp->src_tuple.path); //** Get the source's type
        already_exists = lio_exists(cp->dest_tuple.lc, cp->dest_tuple.creds, cp->dest_tuple.path); //** Track if the file was already there for cleanup
        gop_sync_exec(lio_open_gop(cp->src_tuple.lc, cp->src_tuple.creds, cp->src_tuple.path, LIO_READ_MODE, NULL, &slfd, 60));

        if (slfd) dlfd = _cp_lio_dest_open(cp, &already_exists, &created, &same);  //** This checks it's not the source

        if (same) {  //** Src/dest are the same
            info_printf(lio_ifd, 0, "ERROR: Source and destination are the same! src=%s dest=%s\n", cp->src_tuple.path, cp->dest_tuple.path);
            status = gop_failure_status;
        } else if ((dlfd == NULL) || (slfd == NULL)) { //** Got an error
            if (slfd == NULL) {
                info_printf(lio_ifd, 0, "ERROR: Failed opening source file!  path=%s\n", cp->src_tuple.path);
            } else {
                info_printf(lio_ifd, 0, "ERROR: Failed opening destination file!  path=%s\n", cp->dest_tuple.path);
            }
            status = gop_failure_status;
        } else {
            tbx_malloc_align(buffer, getpagesize(), cp->bufsize);
            TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_LIO_FILE_COPY].submitted);
            status = gop_sync_exec_status(lio_cp_lio2lio_gop(slfd, dlfd, cp->bufsize, buffer, 0, 0, -1, cp->cp_hints, cp->rw_hints));
        }
        if (slfd != NULL) gop_sync_exec(lio_close_gop(slfd));
        if (dlfd != NULL) {
            close_status = gop_sync_exec_status(lio_close_gop(dlfd));
            if (close_status.op_status != OP_STATE_SUCCESS) status = close_status;
            if (status.op_status == OP_STATE_SUCCESS) {
                if ((ftype & OS_OBJECT_EXEC_FLAG) != (already_exists & OS_OBJECT_EXEC_FLAG)) { //** Need to either set or unset the exec flag
                    flag = (ftype & OS_OBJECT_EXEC_FLAG) ? 1 : 0;
                    gop_sync_exec(os_object_exec_modify(cp->dest_tuple.lc->os, cp->dest_tuple.creds, cp->dest_tuple.path, flag));
                }
            }
        }
    }

    if (buffer != NULL) {
        tbx_free(buffer);
        TBX_STATS_INC(_misc_stats[LIO_MISC_STATS_SLOT_LIO_FILE_COPY].finished);
    }

    if ((status.op_status != OP_STATE_SUCCESS) && (created)) { //** Copy failed so remove the destination we made
        log_printf(5, "Failed with copy. Removing destination: %s\n", cp->dest_tuple.path);
        if (cp->dest_tuple.is_lio) {
            gop_sync_exec(lio_remove_gop(cp->dest_tuple.lc, cp->dest_tuple.creds, cp->dest_tuple.path, NULL, 0));
        } else {
            unlink(cp->dest_tuple.path);
        }
    }

    return(status);
}

//*************************************************************************
// lio_cp_create_dir - Ensures the new directory exists and updates the valid
//     dir table
//*************************************************************************

int lio_cp_create_dir(tbx_list_t *table, lio_path_tuple_t tuple)
{
    int i, n, err, error_code, skip_insert;
    struct stat s;
    char *dname = tuple.path;
    char *dstate;

    error_code = 0;
    n = strlen(dname);
    for (i=1; i<n; i++) {
        if ((dname[i] == '/') || (i==n-1)) {
            if (i<n-1) dname[i] = 0;  //** Each parent is looked up and made in turn
            dstate = tbx_list_search(table, dname);
            if (dstate == NULL) {  //** Need to make the dir
                skip_insert = 0;
                if (tuple.is_lio == 0) { //** Local dir
                    err = mkdir(dname, S_IRWXU|S_IRGRP|S_IXGRP|S_IROTH|S_IXOTH);
                    if (err != 0) { //** Check if it was already created by someone else.  A file there isn't a directory
                        err = ((stat(dname, &s) == 0) && (S_ISDIR(s.st_mode))) ? 0 : -1;
                    }
                    err = (err == 0) ? OP_STATE_SUCCESS : OP_STATE_FAILURE;
                    if (err != OP_STATE_SUCCESS) skip_insert = 1;  //** It's not there so don't add it to the list, like below
                } else {
                    err = gop_sync_exec(lio_create_gop(tuple.lc, tuple.creds, dname, OS_OBJECT_DIR_FLAG, NULL, NULL, NULL, NULL, NULL, 0));
                    if (err != OP_STATE_SUCCESS) {  //** See if it was created by someone else
                        err = lio_exists(tuple.lc, tuple.creds, dname);
                        err = ((err & OS_OBJECT_DIR_FLAG) > 0) ? OP_STATE_SUCCESS : OP_STATE_FAILURE;
                        if (err != OP_STATE_SUCCESS) skip_insert = 1;  //** It's not there so don't add it to the list
                    }
                }

                //** Add the path to the table
                if (err != OP_STATE_SUCCESS) error_code = 1;
                if (skip_insert == 0) tbx_list_insert(table, dname, dname);
            }
            if (i<n-1) dname[i] = '/';
        }
    }

    return(error_code);
}

//*************************************************************************
// _cp_dir_made - Returns 1 if the directory lio_cp_create_dir() was asked for is there.  It's in the table if it was
//    made or found.  A path that's just "/" never goes in the table, so then it's looked up.
//*************************************************************************

static int _cp_dir_made(tbx_list_t *table, lio_path_tuple_t *t)
{
    struct stat s;

    if (tbx_list_search(table, t->path) != NULL) return(1);
    if (t->is_lio) return((lio_exists(t->lc, t->creds, t->path) & OS_OBJECT_DIR_FLAG) ? 1 : 0);
    return(((stat(t->path, &s) == 0) && (S_ISDIR(s.st_mode))) ? 1 : 0);
}

//*************************************************************************
// lio_path_copy_op - Copies a regex to a dest *dir*
//*************************************************************************

gop_op_status_t lio_path_copy_op(void *arg, int id)
{
    lio_cp_path_t *cp = (lio_cp_path_t *)arg;
    lio_unified_object_iter_t *it;
    lio_path_tuple_t create_tuple;
    int ftype, prefix_len, slot, count, nerr;
    char *dstate;
    char dname[OS_PATH_MAX];
    char *fname, *dir, *file;
    tbx_list_t *dir_table;
    lio_cp_file_t *cplist, *c;
    gop_op_generic_t *gop;
    gop_opque_t *q;
    gop_op_status_t status;

    log_printf(15, "START src=%s dest=%s max_spawn=%d bufsize=" XOT " enable_local=%d\n", cp->src_tuple.path, cp->dest_tuple.path, cp->max_spawn, cp->bufsize, cp->enable_local);
    tbx_log_flush();

    it = lio_unified_object_iter_create(cp->src_tuple, cp->path_regex, cp->obj_regex, cp->obj_types, cp->recurse_depth);
    if (it == NULL) {
        info_printf(lio_ifd, 0, "ERROR: Failed with object_iter creation src_path=%s\n", cp->src_tuple.path);
        return(gop_failure_status);
    }

    tbx_type_malloc_clear(cplist, lio_cp_file_t, cp->max_spawn);
    dir_table = tbx_list_create(0, &tbx_list_string_compare, tbx_list_string_dup, tbx_list_simple_free, NULL);

    q = gop_opque_new();
    nerr = 0;

    //** A directory that can't be made is an error.  The files in it fail on their own, but an empty one would be skipped
    //** without a word.  It's judged by whether the directory itself is there, not by its parents.
    if (cp->force_dest_create) {
        create_tuple = cp->dest_tuple;
        lio_cp_create_dir(dir_table, create_tuple);
        if (!_cp_dir_made(dir_table, &create_tuple)) {
            info_printf(lio_ifd, 0, "ERROR: Failed creating the directory %s\n", cp->dest_tuple.path);
            nerr++;
        }
    }

    slot = 0;
    count = 0;
    while ((ftype = lio_unified_next_object(it, &fname, &prefix_len)) > 0) {
        snprintf(dname, OS_PATH_MAX, "%s/%s", cp->dest_tuple.path, &(fname[prefix_len+1]));

        if ((ftype & OS_OBJECT_DIR_FLAG) > 0) { //** Got a directory
            dstate = tbx_list_search(dir_table, dname);
            if (dstate == NULL) { //** New dir so have to check and possibly create it
                create_tuple = cp->dest_tuple;
                create_tuple.path = dname;
                lio_cp_create_dir(dir_table, create_tuple);
                if (!_cp_dir_made(dir_table, &create_tuple)) {  //** See above
                    info_printf(lio_ifd, 0, "ERROR: Failed creating the directory %s\n", dname);
                    nerr++;
                }
            }

            tbx_free(fname);  //** Clean up
            continue;  //** Nothing else to do so go to the next file.
        }

        lio_os_path_split(dname, &dir, &file);
        dstate = tbx_list_search(dir_table, dir);
        if (dstate == NULL) { //** New dir so have to check and possibly create it
            create_tuple = cp->dest_tuple;
            create_tuple.path = dir;
            lio_cp_create_dir(dir_table, create_tuple);
        }
        if (dir) {
            tbx_free(dir);
            dir = NULL;
        }
        if (file) {
            tbx_free(file);
            file = NULL;
        }

        c = &(cplist[slot]);
        c->src_tuple = cp->src_tuple;
        c->src_tuple.path = fname;
        c->dest_tuple = cp->dest_tuple;
        c->dest_tuple.path = tbx_stk_strdup(dname);
        c->bufsize = cp->bufsize;
        c->cp_hints = cp->cp_hints;
        c->rw_hints = cp->rw_hints;
        c->enable_local = cp->enable_local;

        gop = gop_tp_op_new(lio_gc->tpc_unlimited, NULL, lio_file_copy_op, (void *)c, NULL, 1);
        gop_set_myid(gop, slot);
        log_printf(1, "gid=%d i=%d sname=%s dname=%s enable_local=%d\n", gop_id(gop), slot, fname, dname, c->enable_local);
        gop_opque_add(q, gop);

        count++;

        if (count >= cp->max_spawn) {
            gop = opque_waitany(q);
            slot = gop_get_myid(gop);
            c = &(cplist[slot]);
            status = gop_get_status(gop);
            if (status.op_status != OP_STATE_SUCCESS) {
                nerr++;
                info_printf(lio_ifd, 0, "Failed with path %s\n", c->src_tuple.path);
            }
            tbx_free(c->src_tuple.path);
            tbx_free(c->dest_tuple.path);
            gop_free(gop, OP_DESTROY);
        } else {
            slot = count;
        }
    }

    lio_unified_object_iter_destroy(it);
    if (ftype < 0) {  //** The listing failed so we didn't copy everything
        info_printf(lio_ifd, 0, "ERROR getting the next object! src_path=%s\n", cp->src_tuple.path);
        nerr++;
    }

    while ((gop = opque_waitany(q)) != NULL) {
        status = gop_get_status(gop);
        slot = gop_get_myid(gop);
        c = &(cplist[slot]);
        log_printf(15, "slot=%d fname=%s\n", slot, c->src_tuple.path);
        if (status.op_status != OP_STATE_SUCCESS) {
            nerr++;
            info_printf(lio_ifd, 0, "Failed with path %s\n", c->src_tuple.path);
        }
        tbx_free(c->src_tuple.path);
        tbx_free(c->dest_tuple.path);
        gop_free(gop, OP_DESTROY);
    }

    gop_opque_free(q, OP_DESTROY);

    tbx_free(cplist);
    tbx_list_destroy(dir_table);

    status = gop_success_status;
    if (nerr > 0) {
        status.op_status = OP_STATE_FAILURE;
        status.error_code = nerr;
    }
    return(status);
}


//***********************************************************************
// The misc I/O routines: lio_seek, lio_tell, lio_size, etc
//***********************************************************************


//***********************************************************************
// lio_seek - Sets the file position
//***********************************************************************

ex_off_t lio_seek(lio_fd_t *fd, ex_off_t offset, int whence)
{
    ex_off_t moveto;

    switch (whence) {
    case (SEEK_SET) :
        moveto = offset;
        break;
    case (SEEK_CUR) :  //** The position is read and moved with the lock held so a move made in between isn't lost
        segment_lock(fd->fh->seg);
        if ((fd->curr_offset > 0) && (offset > EX_OFF_MAX - fd->curr_offset)) {  //** See below
            segment_unlock(fd->fh->seg);
            return(-ERANGE);
        }
        moveto = offset + fd->curr_offset;
        if (moveto >= 0) fd->curr_offset = moveto;
        segment_unlock(fd->fh->seg);
        return((moveto < 0) ? -ERANGE : moveto);
    case (SEEK_END) :  //** Small files are kept in the metadata so the segment can be empty.  lio_size() handles that
        moveto = lio_size(fd);
        //** Past the biggest offset is out of range too.  It's checked before adding since the sum wrapped, which C
        //** doesn't define.  It only came back negative, and out of range, by luck.
        if ((moveto > 0) && (offset > EX_OFF_MAX - moveto)) return(-ERANGE);
        moveto += offset;
        break;
    default :
        return(-EINVAL);
    }

    //** Check if the seek is out of range
    if (moveto < 0) return(-ERANGE);

    segment_lock(fd->fh->seg);
    fd->curr_offset = moveto;
    segment_unlock(fd->fh->seg);

    return(moveto);
}

//***********************************************************************
// lio_tell - Return the current position
//***********************************************************************

ex_off_t lio_tell(lio_fd_t *fd)
{
    ex_off_t offset;

    segment_lock(fd->fh->seg);
    offset = fd->curr_offset;
    segment_unlock(fd->fh->seg);

    return(offset);
}


//***********************************************************************
// lio_size_fh - Return the file size using the file handle
//***********************************************************************

ex_off_t lio_size_fh(lio_file_handle_t *fh)
{
    ex_off_t size = -1;
    ex_off_t n_stream = -1;
    ex_off_t n;

    //** See if we are in the process of flushing a stream if so don't wait to finish just use what it says
    n_stream = tbx_atomic_get(fh->is_stream_flushing_size);
    if (n_stream == 0) {
        apr_thread_mutex_lock(fh->lock);
        if (fh->data_size >= 0) {
            size = fh->data_size;
        } else if ((fh->stream) && (fh->stream->offset_end > -1)) {
            n_stream = fh->stream->offset_end + 1;
        }
        apr_thread_mutex_unlock(fh->lock);
    }

    if (size <= 0) {
        n = segment_size(fh->seg);
        size = (n_stream < n) ? n : n_stream;
    }

    return(size);
}
//***********************************************************************
// lio_size - Return the file size
//***********************************************************************

ex_off_t lio_size(lio_fd_t *fd)
{
    return(lio_size_fh(fd->fh));
}

//***********************************************************************
// lio_block_size - Return the block size for R/W
//***********************************************************************

ex_off_t lio_block_size(lio_fd_t *fd, int block_type)
{
    return(segment_block_size(fd->fh->seg, block_type));
}

//***********************************************************************
// lio_flush_fn - Flush a file to disk
//***********************************************************************

gop_op_status_t lio_flush_fn(void *arg, int id)
{
    lio_cp_fn_t *op = (lio_cp_fn_t *)arg;
    gop_op_status_t status;
    lio_fd_t *fd = op->slfd;
    lio_file_handle_t *fh = fd->fh;
    ex_off_t lo = op->offset;
    ex_off_t hi = op->offset2;
    int err;

    status = gop_success_status;  //** Default status

    //** Special files are handled separately
    if (fd->fh->is_special) { return(status); }

    if (op->which_align) apr_thread_mutex_lock(fh->lock);
    if (fh->data_size > -1) { //** Data is stored as an attribute.
        if (tbx_atomic_get(fh->modified)) { //** Changed so flush it to the LServer
            err = lio_update_exnode_attrs(op->slfd, NULL);
            if (err < 2) tbx_atomic_set(fh->modified, 0);  //** It was stored.  If not leave the flag so it's tried again
            if (err) status = gop_failure_status;
        }
        if (op->which_align) apr_thread_mutex_unlock(fh->lock);
        return(status);
    }

    //** See if we have some small I/O buffering to flush
    err = (fh->stream) ? _stream_flush(fd) : OP_STATE_SUCCESS;

    if (op->which_align) apr_thread_mutex_unlock(fh->lock);

    status = gop_sync_exec_status(segment_flush(fh->seg, fh->lc->da, lo, (hi == -1) ? segment_size(fh->seg)+1 : hi, fh->lc->timeout));
    if (err != OP_STATE_SUCCESS) status = gop_failure_status;
    return(status);
}

//***********************************************************************
// lio_flush_full_gop - Returns a flush GOP operation
//***********************************************************************

gop_op_generic_t *lio_flush_full_gop(lio_fd_t *fd, ex_off_t lo, ex_off_t hi, int do_lock)
{
    lio_cp_fn_t *op;

    tbx_type_malloc_clear(op, lio_cp_fn_t, 1);

    op->offset = lo;
    op->offset2 = hi;
    op->slfd = fd;
    op->which_align = do_lock;

    return(gop_tp_op_new(fd->lc->tpc_unlimited, NULL, lio_flush_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************
// lio_flush_gop - Returns a flush GOP operation
//***********************************************************************

gop_op_generic_t *lio_flush_gop(lio_fd_t *fd, ex_off_t lo, ex_off_t hi)
{
    gop_op_status_t status;

    if (fd->fh->is_special) {  //** A FIFO or socket has nothing to write out.  fsync() fails it with EINVAL.  Closing one uses lio_flush_full_gop() and is fine
        _op_set_status(status, OP_STATE_FAILURE, -EINVAL);
        return(gop_dummy(status));
    }

    return(lio_flush_full_gop(fd, lo, hi, 1));
}

//***********************************************************************
// lio_cache_pages_drop - Drops pages in the given range from the cache
//***********************************************************************

int lio_cache_pages_drop(lio_fd_t *fd, ex_off_t lo, ex_off_t hi)
{
    return(lio_segment_cache_pages_drop(fd->fh->seg, lo, hi));
}

//***********************************************************************
// lio_truncate - Truncates an open LIO file.
//***********************************************************************

gop_op_status_t lio_truncate_fn(void *arg, int id)
{
    lio_cp_fn_t *op = (lio_cp_fn_t *)arg;
    gop_op_status_t status;
    lio_file_handle_t *fh = op->slfd->fh;

    status = gop_success_status;  //** Default status
    if (fh->is_special) return(status);

    //** Wait for our turn so an append can't end up at the old end of the file
    if (op->which_align) {
        apr_thread_mutex_lock(fh->lock);
        fh->mtime_is_set = 0;  //** Truncating changes the modify time.  The ones without the lock come from the open and close
    }
    _lio_resize_start(fh);

    //** Go ahead and adjust the tier based on the new size. Then we'll do the truncate.
    if ((_lio_set_data_tier(op->slfd, op->bufsize) != OP_STATE_SUCCESS) && (fh->data_size > -1)) {  //** Too big for the metadata but we couldn't move it
        _lio_resize_end(fh);
        if (op->which_align) apr_thread_mutex_unlock(fh->lock);
        return(gop_failure_status);
    }

    if (fh->data_size > -1) { //** Data is stored as an attribute.
        if (fh->max_data_allocated < op->bufsize) { //** Growing the file
            _metadata_grow(fh, op->bufsize);
            fh->data_size = op->bufsize;
        } else if (fh->data_size > op->bufsize) {   //** Shrinking
            memset(fh->data + op->bufsize, 0, fh->data_size - op->bufsize);
            fh->data_size = op->bufsize;
        } else {
            fh->data_size = op->bufsize;
        }
        _lio_resize_end(fh);
        if (op->which_align) apr_thread_mutex_unlock(fh->lock);
    } else { //** Data is in the segment
        //** Empty the stream buffer or it could put back data past the new size.  It's done again after the truncate in case a read loaded it.
        if ((fh->stream) && (_stream_drop(op->slfd) != OP_STATE_SUCCESS)) {  //** Can't write it so we can't do the truncate
            _lio_resize_end(fh);
            if (op->which_align) apr_thread_mutex_unlock(fh->lock);
            return(gop_failure_status);
        }
        if (op->which_align) apr_thread_mutex_unlock(fh->lock);
        status = gop_sync_exec_status(lio_segment_truncate(fh->seg, fh->lc->da, op->bufsize, fh->lc->timeout));
        if (op->which_align) {  //** If the caller has the lock then no one could have used the stream
            apr_thread_mutex_lock(fh->lock);
            if (fh->stream) _stream_drop(op->slfd);
        }
        _lio_resize_end(fh);
        if (op->which_align) apr_thread_mutex_unlock(fh->lock);
    }

    //** The file position is left alone, like ftruncate() does
    tbx_atomic_set(fh->modified, 1);

    return(status);
}

//***********************************************************************

gop_op_generic_t *lio_truncate_full_gop(lio_fd_t *fd, ex_off_t newsize, int do_lock)
{
    lio_cp_fn_t *op;
    gop_op_status_t status;

    if (newsize < 0) {  //** Like ftruncate().  Otherwise data stored as metadata is cleared from before its buffer and the file emptied
        log_printf(1, "ERROR: Negative size! fname=%s size=" XOT "\n", fd->path, newsize);
        _op_set_status(status, OP_STATE_FAILURE, -EINVAL);
        return(gop_dummy(status));
    }

    tbx_type_malloc_clear(op, lio_cp_fn_t, 1);

    op->bufsize = newsize;
    op->slfd = fd;
    op->which_align = do_lock;

    return(gop_tp_op_new(fd->lc->tpc_unlimited, NULL, lio_truncate_fn, (void *)op, tbx_free, 1));
}

//***********************************************************************

gop_op_generic_t *lio_truncate_gop(lio_fd_t *fd, ex_off_t newsize)
{
    gop_op_status_t status;

    if (fd->fh->is_special) {  //** A FIFO or socket has no size.  ftruncate() fails it with EINVAL.  Opening one with O_TRUNC uses lio_truncate_full_gop() and is fine
        _op_set_status(status, OP_STATE_FAILURE, -EINVAL);
        return(gop_dummy(status));
    }

    //** Growing a file past the biggest it can be, lc->max_file_size, is EFBIG.  Like ftruncate() only growing is checked,
    //** so a file that's already bigger, from a client with a bigger limit or before it was lowered, can still be cut
    //** down.  It's checked here and not in lio_truncate_full_gop() since close and open with O_TRUNC call that with the
    //** fh lock held, which lio_size() takes, and they never grow the file.  Close truncates to the size the file is.
    if ((newsize > fd->lc->max_file_size) && (newsize > lio_size(fd))) {
        log_printf(1, "ERROR: Past max_file_size! fname=%s size=" XOT " max=" XOT "\n", fd->path, newsize, fd->lc->max_file_size);
        _op_set_status(status, OP_STATE_FAILURE, -EFBIG);
        return(gop_dummy(status));
    }

    return(lio_truncate_full_gop(fd, newsize, 1));
}

//***********************************************************************

gop_op_status_t lio_segment_tool_fn(void *arg, int id)
{
    lio_segtool_t *op = (lio_segtool_t *)arg;
    gop_op_status_t status;

    status = gop_sync_exec_status(segment_tool(op->fd->fh->seg, op->fd->lc->da, op->sid, op->stype, op->match_section, op->args_section, op->afd, op->dryrun, op->timeout));
    if (op->dryrun == 0) {  //** If something was changed flag the file as modified so the new exnode is stored.  A dry run doesn't change anything
        if (status.op_status == OP_STATE_SUCCESS) {
            if (status.error_code > 0) tbx_atomic_set(op->fd->fh->modified, 1);
        }
    }
    return(status);
}

//***********************************************************************
// lio_truncate - Truncates an open LIO file

gop_op_generic_t *lio_segment_tool_gop(lio_fd_t *fd, ex_id_t segment_id, const char *stype, const char *match_section, const char *args_section, tbx_inip_file_t *afd, int dryrun, int timeout)
{
    lio_segtool_t *op;

    tbx_type_malloc_clear(op, lio_segtool_t, 1);

    op->fd = fd;
    op->sid = segment_id;
    op->stype = stype;
    op->match_section = match_section;
    op->args_section = args_section;
    op->afd = afd;
    op->dryrun = dryrun;
    op->timeout = timeout;

    return(gop_tp_op_new(fd->lc->tpc_unlimited, NULL, lio_segment_tool_fn, (void *)op, tbx_free, 1));
}
