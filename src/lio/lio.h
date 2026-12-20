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
// Generic LIO functionality
//***********************************************************************

#ifndef _LIO_ABSTRACT_H_
#define _LIO_ABSTRACT_H_

#include <gop/mq.h>
#include <lio/lio.h>
#include <lio/visibility.h>
#include <sys/stat.h>
#include <tbx/lio_monitor.h>
#include <tbx/log.h>
#include <zlib.h>

#include "blacklist.h"

#ifdef __cplusplus
extern "C" {
#endif

void lio_open_files_info_fn(void *arg, FILE *fd);

extern char *_lio_stat_keys[];
#define  _lio_stat_key_size 7

extern char *_lio_exe_name;  //** Executable name

struct lio_unified_object_iter_t {
    lio_path_tuple_t tuple;
    os_object_iter_t *oit;
    local_object_iter_t *lit;
};

#define LIO_WRITE_MODE     2
#define LIO_TRUNCATE_MODE  4
#define LIO_CREATE_MODE    8
#define LIO_APPEND_MODE   16
#define LIO_EXCL_MODE     32
#define LIO_RW_MODE       (LIO_READ_MODE|LIO_WRITE_MODE)

#define LIO_RW_MAX  0x7ffff000LL  //** Most bytes one read or write does.  The count goes back in an int.  Same as Linux

#define lio_lock(s) apr_thread_mutex_lock((s)->lock)
#define lio_unlock(s) apr_thread_mutex_unlock((s)->lock)

struct wq_context_s;
typedef struct wq_context_s wq_context_t;

typedef struct {  //** This is used for small I/O buffering to minimize having to hit the cache which is designed for multi-megabyte I/O
    tbx_tbuf_t tbuf;
    ex_off_t max_size;
    ex_off_t used;
    ex_off_t offset;
    ex_off_t offset_end;
    ex_off_t dirty_lo;   //** Range that's dirty, inclusive.  Only valid if is_dirty=1
    ex_off_t dirty_hi;
    int is_dirty;
    char buf[];
} stream_buf_t;

struct lio_file_handle_t {  //** Shared file handle
    lio_exnode_t *ex;
    lio_segment_t *seg;
    lio_config_t *lc;
    wq_context_t *wq_ctx;
    apr_thread_mutex_t *lock;
    apr_thread_cond_t *cond;
    apr_pool_t *mpool;
    stream_buf_t *stream;
    tbx_mon_object_t mo;
    char *fname;         //** Name used for updating the metadata.  Use _lio_file_handle_set_fname() to change it
    tbx_stack_t *old_fnames;  //** Previous names. These are kept since the name is also used without locking
    char *data;          //** This holds small file data which gets stored as metadata
    ex_off_t data_size;  //** And if this is the corresponding size in data
    ex_off_t max_data_allocated;  //** This is how much is allocated already
    ex_id_t ino;
    ex_id_t sid;
    int in_flight;
    int adjust_tier_pending;
    unsigned int resize_ticket;   //** Appends and truncates take turns. This is the next ticket to hand out
    unsigned int resize_serving;  //** and this is the one whose turn it is.  Both are protected by the lock
    int ref_count;
    int ref_write;
    int ref_read;
    int remove_on_close;
    int is_special;
    int quick_lock;         //** This is just used to keep the FH from being destroyed while checking. Protected by the lio_lock()
    ex_off_t readahead_end;
    ex_off_t mtime;         //** A modify time that was set while the file was open.  It's stored in place of the current
    int mtime_is_set;       //**   time when the file's attributes are updated.  Writing to the file clears it.  Both use the lock
    tbx_atomic_int_t modified;
    tbx_atomic_int_t is_stream_flushing_size;   //** Has the size based on the stream if it's flushing. 
    tbx_list_t *write_table;
};

typedef struct {
    ex_off_t offset;
    ex_off_t len;
    uLong adler32;
} lfs_adler32_t;

typedef struct {
    lio_fd_t *fd;
    int n_iov;
    int skip_in_flight_update;
    int append;                //** Put it at the end of the file.  The offset isn't known until it's actually written
    int at_pos;                //** It's at the file position, like read() and write().  The rest, like pread() and lio_read_ex(), leave it alone
    ex_off_t pos_start;        //** The range at_pos took when the op was made.  The position was moved to pos_end then
    ex_off_t pos_end;          //**   and a failure moves it back.  An append moves it when it's written instead
    ex_tbx_iovec_t *iov;
    tbx_tbuf_t *buffer;
    lio_segment_rw_hints_t *rw_hints;
    ex_tbx_iovec_t iov_dummy;
    tbx_tbuf_t buffer_dummy;
    ex_off_t boff;
} lio_rw_op_t;

typedef gop_op_generic_t *(lio_rw_ex_gop_t)(lio_rw_op_t *op);

struct lio_fd_t {  //** Individual file descriptor
    lio_config_t *lc;
    lio_file_handle_t *fh;  //** Shared handle
    tbx_stack_t *wq;
    lio_creds_t *creds;
    char *path;
    lio_rw_ex_gop_t *read_gop;
    lio_rw_ex_gop_t *write_gop;
    os_fd_t *ofd;     //** Only used for locking
    void *fs_fop;     //** Only used by the FS layer to track which name was used to open the file
    int mode;         //** Full LIO mode
    int rw_mode;      //** This just let's me know if it's a special file(0) or it's for R/W
    int sfd;          //** Special FD for FIFO or SOCKET objects
    int ftype;        //** File type
    ex_id_t  id;
    ex_off_t curr_offset;
    ex_off_t tally_ops[3];    //** 0=READ, 1=WRITE, 2=FLUSH
    ex_off_t tally_bytes[2];
    ex_off_t tally_error_ops[2];
    ex_off_t tally_error_bytes[2];
    apr_time_t tally_dt[3];
};

wq_context_t *wq_context_create(lio_fd_t *fd, int max_tasks);
void wq_context_destroy(wq_context_t *ctx);
void wq_backend_shutdown(wq_context_t *ctx);
gop_op_generic_t *wq_op_new(wq_context_t *ctx, lio_rw_op_t *rw_op, int rw_mode);

int _stream_flush(lio_fd_t *fd);
int _stream_drop(lio_fd_t *fd);
int stream_flush(lio_fd_t *fd);
int stream_drop(lio_fd_t *fd);

extern tbx_sl_compare_t ex_id_compare;

mode_t ftype_lio2posix(int ftype);
gop_op_generic_t *lio_open_attrs_gop(lio_config_t *lc, lio_creds_t *creds, char *path, int mode, char *id, lio_fd_t **fd, int max_wait, const char **attr_extra, const char **val_extra, int *v_size_extra, int n_extra);
void lio_parse_stat_vals(char *fname, struct stat *stat, char **val, int *v_size, char **flink, int *lio_ftype);
int lio_dir_empty(lio_config_t *lc, lio_creds_t *creds, char *path);
int lio_get_symlink_inode(lio_config_t *lc, lio_creds_t *creds, const char *fname, char *rpath, int fetch_realpath, ex_id_t *ino);

int lio_update_error_counts(lio_config_t *lc, lio_creds_t *creds, char *path, lio_segment_t *seg, int mode);
int lio_update_exnode_attrs(lio_fd_t *fd, lio_segment_errors_t *serr);
void lio_fd_mtime_set(lio_fd_t *fd, ex_off_t mtime);
void lio_open_mtime_set(lio_config_t *lc, ex_id_t sid, ex_off_t mtime);

ex_off_t lio_size_fh(lio_file_handle_t *fh);

void lio_set_timestamp(char *id, char **val, int *v_size);
void lio_get_timestamp(char *val, int *timestamp, char **id);
gop_op_status_t cp_lio2lio(lio_cp_file_t *cp);
gop_op_status_t cp_local2lio(lio_cp_file_t *cp);
gop_op_status_t cp_lio2local(lio_cp_file_t *cp);
int lio_cp_create_dir(tbx_list_t *table, lio_path_tuple_t tuple);

void lc_object_remove_unused(int remove_all_unused);
lio_path_tuple_t lio_path_auto_fuse_convert(lio_path_tuple_t *ltuple);
LIO_API int lio_parse_path_test();
lio_fn_t *lio_core_create();
void lio_core_destroy(lio_config_t *lio);
const char *lio_client_version();
char *lio_get_shortcut_user(char *label);

void lio_wq_shutdown();

//** Hooks run at the start of lio_shutdown(), before anything is torn down.  For stopping background work that uses lio_gc.
//** They're run holding the hook lock so a hook can't add or remove one.
typedef void (*lio_shutdown_hook_fn_t)(void *arg);
void lio_shutdown_hook_add(lio_shutdown_hook_fn_t fn, void *arg);
void lio_shutdown_hook_remove(lio_shutdown_hook_fn_t fn, void *arg);
void lio_wq_startup(int n_parallel);

#ifdef __cplusplus
}
#endif

#endif
