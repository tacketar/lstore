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

#define _log_module_index 193

//#define _GNU_SOURCE  //**Already set
#include <dlfcn.h>
#include <apr.h>
#include <apr_dso.h>
#include <apr_errno.h>
#include <apr_hash.h>
#include <tbx/apr_pool_wrapper.h>
#include <apr_signal.h>
#include <apr_thread_mutex.h>
#include <apr_time.h>
#include <ctype.h>
#include <errno.h>
#include <gop/mq_ongoing.h>
#include <gop/mq_stream.h>
#include <gop/mq.h>
#include <gop/tp.h>
#include <lio/lio.h>
#include <malloc.h>
#include <stdio.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <string.h>
#include <tbx/assert_result.h>
#include <tbx/constructor.h>
#include <tbx/iniparse.h>
#include <tbx/list.h>
#include <tbx/log.h>
#include <tbx/io.h>
#include <tbx/monitor.h>
#include <tbx/skiplist.h>
#include <tbx/siginfo.h>
#include <tbx/stack.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
#include <lio/notify.h>

#include "authn.h"
#include "authn/fake.h"
#include "blacklist.h"
#include "cache.h"
#include "cache/amp.h"
#include "ds.h"
#include "ds/ibp.h"
#include "ex3.h"
#include "ex3/system.h"
#include "lio.h"
#include "remote_config.h"
#include "os.h"
#include "os/file.h"
#include "os/remote.h"
#include "rs.h"
#include "rs/simple.h"
#include "service_manager.h"
#include "segment/lun.h"
#include "misc_stats.h"

typedef struct {
    int count;
    void *object;
    char *key;
} lc_object_container_t;

typedef struct {
    char *prefix;
    int len;
    char *shortcut;
} lfs_mount_t;

int lio_parallel_task_count = 100;

//** The biggest a file can be, the lio section's max_file_size.  Like Linux's limit for a file system, writes that start
//** at or past it, and truncates and copies past it, fail with EFBIG, and a write that crosses it is cut short there.
//** Without one, a write or truncate far past the end grew the segment to it.  A LUN segment isn't sparse so that's
//** a row of depot allocations for every max_row_size up to it, made with the segment locked.  Near EX_OFF_MAX its
//** rounding wrapped and the size went negative.  It takes a scale like the others, so 1Pi is the default.
#define LIO_MAX_FILE_SIZE_DEFAULT ((ex_off_t)1 << 50)   //** 1 PiB
#define LIO_MAX_FILE_SIZE_CAP     (EX_OFF_MAX / 2)      //** Leaves the segments room to round up without wrapping

static ex_off_t _lio_max_file_size(ex_off_t n)
{
    if (n <= 0) {
        log_printf(0, "WARNING: max_file_size=" XOT " isn't positive.  Using the default " XOT "\n", n, LIO_MAX_FILE_SIZE_DEFAULT);
        return(LIO_MAX_FILE_SIZE_DEFAULT);
    }
    if (n > LIO_MAX_FILE_SIZE_CAP) {
        log_printf(0, "WARNING: max_file_size=" XOT " is too big.  Using " XOT "\n", n, LIO_MAX_FILE_SIZE_CAP);
        return(LIO_MAX_FILE_SIZE_CAP);
    }
    return(n);
}

lio_config_t lio_default_options = {
    .timeout = 60,  //********** FIXME should be in APR time! *************
    .max_attr = 10*1024*1024,
    .calc_adler32 = 0,
    .readahead = 0,
    .readahead_trigger = 0,
    .stream_buffer_max_size = 0,
    .stream_buffer_min_size = 0,
    .stream_buffer_total_size = 0,
    .small_files_in_metadata_max_size = 0,
    .max_file_size = LIO_MAX_FILE_SIZE_DEFAULT,
    .path_is_literal = 0,
    .tpc_unlimited_count = 1000,
    .tpc_max_recursion = 10,
    .tpc_cache_count = 100,
    .tpc_ongoing_count = 100,
    .blacklist_section = NULL,
    .monitor_fname = "/tmp/lio.mon",
    .monitor_enable = 0,
    .section_name = "lio",
    .mq_section = "mq_context",
    .ds_section = DS_TYPE_IBP,
    .rs_section = "rs_simple",
    .notify_section = "lio_notify",
    .os_section = "os_remote_client",
    .authn_section = "authn_psk_client",
    .cache_section = "cache_amp",
    .special_file_prefix = "/tmp/lfs_special.",
    .root_prefix = NULL,
    .creds_user = NULL
};

// ** Define the global LIO config
lio_config_t *lio_gc = NULL;
lio_cache_t *_lio_cache = NULL;
tbx_log_fd_t *lio_ifd = NULL;
FILE *_lio_ifd = NULL;
char *_lio_exe_name = NULL;

int _monitoring_state = 0;
char *_monitoring_fname = NULL;

int _lfs_mount_count = -1;
lfs_mount_t *lfs_mount = NULL;

apr_pool_t *_lc_mpool = NULL;
apr_thread_mutex_t *_lc_lock = NULL;

//** Shutdown hooks.  They have their own lock since services add them while _lc_lock is held creating them
typedef struct {
    lio_shutdown_hook_fn_t fn;
    void *arg;
} lio_shutdown_hook_t;
apr_thread_mutex_t *_shutdown_hook_lock = NULL;
tbx_stack_t *_shutdown_hooks = NULL;
tbx_list_t *_lc_object_list = NULL;

lio_config_t *lio_create_nl(tbx_inip_file_t *ifd, char *section, char *user, char *obj_name, char *exe_name, int make_monitor, lio_path_tuple_t **lc_tuple);
void lio_destroy_nl(lio_config_t *lio);

//** These are for releasing memory
typedef void *(tcfree_t)();
tcfree_t *_tcfree = NULL;

char **myargv = NULL;  // ** This is used to hold the new argv we return from lio_init so we can properly clean it up
//** Path of the credential tuples kept in the object table.  They're matched by address so a file name can never be mistaken for one.
static char _anon_tuple_path[] = "ANONYMOUS";

static char **_lio_env_argv = NULL;  //** argv with the options from LIO_OPTIONS* added.  Freed by lio_shutdown()
static char *_lio_env_args = NULL;   //** Those options.  The arguments point into it

tbx_stats_t _misc_stats[LIO_MISC_STATS_SIZE];

static char *_misc_stats_labels[] = {
    "lio_fs_copy_lio2local", "lio_fs_copy_local2lio", "lio_fs_copy_lio2lio",
    "lio_fs_listxattr", "lio_fs_get_tape_attr",
    "fuse_lowlevel_listxattr", "fuse_lowlevel_getxattr", "fuse_lowlevel_read",
    "lio_cp_local2local", "lio_cp_local2lio", "lio_cp_lio2local", "lio_cp_lio2lio", "lio_file_copy",
    "fobj_pc", "fobj_task_pc", "cache_cond_pc", "jerase_read", "jerase_write"
};

//***************************************************************
// init_misc_stats - Initializes the misc stats structure
//***************************************************************

void init_misc_stats()
{
    memset(_misc_stats, 0, sizeof(_misc_stats));
}

//***************************************************************
// print_misc_stats - Prints the miscellaneous stats
//***************************************************************

void print_misc_stats(FILE *fd)
{
    fprintf(fd, "Miscellaneous Stats ------------------------------\n");
    tbx_stats_printf(fd, _misc_stats, _misc_stats_labels, LIO_MISC_STATS_SIZE);
    fprintf(fd, "\n");
}


//***************************************************************
//  memory_usage_dump - Dumps the memory usage to the FD
//***************************************************************

void memory_usage_dump(FILE *fd)
{
    int stderr_old;
    fpos_t fd_pos;

    fprintf(fd, "-----------Memory usage-------------\n");
    fflush(stderr);  fflush(fd);
    stderr_old = dup(fileno(stderr));
    if (stderr_old == -1) {  //** Can't put stderr back afterwards so skip it
        fprintf(fd, "Unable to dup stderr for malloc_stats() errno=%d\n", errno);
        return;
    }

    //** malloc_stats() only writes to stderr so point stderr at fd while it runs
    fgetpos(fd, &fd_pos);
    dup2(fileno(fd), fileno(stderr));
    fsetpos(stderr, &fd_pos);
    malloc_stats();

    //** dup2() puts the original stderr back as it was.  Don't restore its old position.  Anything sharing its
    //** offset, like stdout with 2>&1, has written since then and seeking back would overwrite it.
    dup2(stderr_old, fileno(stderr));
    close(stderr_old);
    fprintf(fd, "\n");
}

//***************************************************************
// memory_release_fn - Releases all the memory bask to the Kernel
//***************************************************************

void memory_release_fn(void *arg, FILE *fd)
{
    fprintf(fd, "---------------------------------- Initial usage --------------------------------------------\n");
    memory_usage_dump(fd);
    if (_tcfree) {
        _tcfree();
    } else {
        malloc_trim(1024*1024);
    }
    fprintf(fd, "---------------------------------- After release --------------------------------------------\n");
    memory_usage_dump(fd);
}

//***************************************************************
// lio_print_running_config - Prints the running config
//***************************************************************

void lio_print_running_config(FILE *fd, lio_config_t *lio)
{
    char text[1024];

    fprintf(fd, "[%s]\n", lio->section_name);
    fprintf(fd, "timeout = %d # seconds FIXME!!! Should be in APR time!\n", lio->timeout);
    fprintf(fd, "max_attr_size = %s\n", tbx_stk_pretty_print_int_with_scale(lio->max_attr, text));
    fprintf(fd, "calc_adler32 = %d\n", lio->calc_adler32);
    fprintf(fd, "readahead = %s\n", tbx_stk_pretty_print_int_with_scale(lio->readahead, text));
    fprintf(fd, "readahead_trigger = %s\n", tbx_stk_pretty_print_int_with_scale(lio->readahead_trigger, text));
    fprintf(fd, "stream_buffer_max_size = %s\n", tbx_stk_pretty_print_int_with_scale(lio->stream_buffer_max_size, text));
    fprintf(fd, "stream_buffer_min_size = %s\n", tbx_stk_pretty_print_int_with_scale(lio->stream_buffer_min_size, text));
    fprintf(fd, "stream_buffer_total_size = %s\n", tbx_stk_pretty_print_int_with_scale(lio->stream_buffer_total_size, text));
    fprintf(fd, "small_files_in_metadata_max_size = %s\n", tbx_stk_pretty_print_int_with_scale(lio->small_files_in_metadata_max_size, text));
    fprintf(fd, "max_file_size = %s\n", tbx_stk_pretty_print_int_with_scale(lio->max_file_size, text));
    fprintf(fd, "update_parent = %d\n", lio->update_parent);
    fprintf(fd, "tpc_unlimited = %d\n", lio->tpc_unlimited_count);
    fprintf(fd, "tpc_ongoing = %d  # Only used for ongoing in SERVER mode\n", lio->tpc_ongoing_count);
    fprintf(fd, "tpc_max_recursion = %d\n", lio->tpc_max_recursion);
    fprintf(fd, "tpc_cache = %d\n", lio->tpc_cache_count);
    fprintf(fd, "blacklist= %s\n", lio->blacklist_section);
    fprintf(fd, "open_close_lock_size = %d\n", lio->open_close_lock_size);
    fprintf(fd, "mq = %s\n", lio->mq_section);
    fprintf(fd, "ds = %s\n", lio->ds_section);
    fprintf(fd, "rs = %s\n", lio->rs_section);
    fprintf(fd, "os = %s\n", lio->os_section);
    fprintf(fd, "authn = %s\n", lio->authn_section);
    fprintf(fd, "server_address = %s\n", (lio->server_address == NULL) ? "<CLIENT-MODE>" : lio->server_address);
    fprintf(fd, "remote_config = %s\n", lio->rc_section);
    fprintf(fd, "cache = %s\n", lio->cache_section);
    fprintf(fd, "user = %s\n", lio->creds_user);
    fprintf(fd, "notify = %s\n", lio->notify_section);
    fprintf(fd, "monitor_fname = %s\n", lio->monitor_fname);
    fprintf(fd, "monitor_enable = %d  #touch %s-enable to start logging or touch %s-disable to stop logging and then trigger a state dump\n", lio->monitor_enable, lio->monitor_fname, lio->monitor_fname);
    fprintf(fd, "#lun_max_retry_size = ....  #See the LUN global retry stats below for the value\n");
    fprintf(fd, "# tracks_inodes = %d # Internal flag reflecting if the LServer supports inode tracking\n", lio->tracks_inodes);

    lio_print_flag_service(lio->ess, ESS_RUNNING, fd);
    fprintf(fd, "\n");

    rc_print_running_config(fd);
    cache_print_running_config(lio->cache, fd, 1);
    gop_print_stats(fd);
    gop_mq_print_running_config(lio->mqc, fd, 1);
    os_print_running_config(lio->os, fd, 1);
    ds_print_running_config(lio->ds, fd, 1);
    rs_print_running_config(lio->rs, fd, 1);
    authn_print_running_config(lio->authn, fd, 1);
    tbx_notify_print_running_config(lio->notify, fd, 1);
    lun_global_print_running_stats(NULL, fd, 1);
    print_misc_stats(fd);
    memory_usage_dump(fd);
    tbx_type_malloc_stats_printf(fd);
}

//***************************************************************
//** lio_dump_running_config_fn - Dumps the config
//***************************************************************

void lio_dump_running_config_fn(void *arg, FILE *fd)
{
    lio_config_t *lc = (lio_config_t *)arg;

    fprintf(fd, "---------------------------------- LIO config start --------------------------------------------\n");
    lio_print_running_config(fd, lc);
    fprintf(fd, "---------------------------------- LIO config end --------------------------------------------\n");
    fprintf(fd, "\n");
}

//***************************************************************
//** lio_monitor_fn - See if we need to adjust the monitoring state
//***************************************************************

void lio_monitor_fn(void *arg, FILE *fd)
{
    lio_config_t *lc = (lio_config_t *)arg;
    char buffer[OS_PATH_MAX];

    if (lc->monitor_fname == NULL) return;  //** This context doesn't run the monitor

    snprintf(buffer, sizeof(buffer), "%s-enable", lc->monitor_fname);
    buffer[OS_PATH_MAX-1] = '\0';
    if (lio_os_local_filetype(buffer)) {
        if (lc->monitor_enable == 0) {
            fprintf(fd, "-------- Enabling monitoring logs fname:%s\n", lc->monitor_fname);
            lc->monitor_enable = 1;
            tbx_monitor_set_state(1);
            return;  //** Kick out
        }
    }

    snprintf(buffer, sizeof(buffer), "%s-disable", lc->monitor_fname);
    buffer[OS_PATH_MAX-1] = '\0';
    if (lio_os_local_filetype(buffer)) {
        if (lc->monitor_enable == 1) {
            fprintf(fd, "-------- Disabling monitoring logs fname:%s\n", lc->monitor_fname);
            lc->monitor_enable = 0;
            tbx_monitor_set_state(0);
            return;  //** Kick out
        }
    }
}


//***************************************************************
// check_for_section - Checks to make sure the section
//    exists in the config file and if it doesn't it complains
//    and exits with EINVAL.  It's called while the context is being made, after
//    lio_init() has started the thread pools, so it uses _exit().  exit() would run
//    apr_terminate(), which hangs destroying the condition variables the idle pool
//    threads are still waiting on.
//***************************************************************

void check_for_section(tbx_inip_file_t *fd, char *section, char *err_string)
{
    if (tbx_inip_group_find(fd, section) == NULL) {
        log_printf(0, "ERROR: Missing section! section=%s\n", section);
        tbx_log_flush();
        fprintf(stderr, "Missing section! section=%s\n", section);
        fprintf(stderr, "%s", err_string);
        fflush(stderr);
        fflush(stdout);
        _exit(EINVAL);
    }
}

//***************************************************************
//  _lc_object_destroy - Decrements the LC object and removes it
//       if no other references exist.  It returns the number of
//       remaining references.  So it can be safely destroyed
//       when 0 is returned.
//***************************************************************

int _lc_object_destroy_ptr(char *key, void **obj)
{
    int count = 0;
    lc_object_container_t *lcc;

    lcc = tbx_list_search(_lc_object_list, key);
    if (lcc != NULL) {
        lcc->count--;
        count = lcc->count;
        log_printf(15, "REMOVE key=%s count=%d lcc=%p\n", key, count, lcc);

        *obj = NULL;
        if (lcc->count <= 0) {
            *obj = lcc->object;
            tbx_list_remove(_lc_object_list, key, lcc);
            tbx_free(lcc->key);
            tbx_free(lcc);
        }
    } else {
        *obj = NULL;
        log_printf(15, "REMOVE-FAIL key=%s\n", key);
    }

    return(count);
}

//***************************************************************
//  _lc_object_destroy - Decrements the LC object and removes it
//       if no other references exist.  It returns the number of
//       remaining references.  So it can be safely destroyed
//       when 0 is returned.
//***************************************************************

int _lc_object_destroy(char *key)
{
    void *obj;

    return(_lc_object_destroy_ptr(key, &obj));
}

//***************************************************************
//  _lc_object_get - Retrieves an LC object
//***************************************************************

void *_lc_object_get(char *key)
{
    void *obj = NULL;
    lc_object_container_t *lcc;

    lcc = tbx_list_search(_lc_object_list, key);
    if (lcc != NULL) {
        lcc->count++;
        obj = lcc->object;
    }

    if (obj != NULL) {
        log_printf(15, "GET key=%s count=%d lcc=%p\n", key, lcc->count, lcc);
    } else {
        log_printf(15, "GET-FAIL key=%s\n", key);
    }
    return(obj);
}

//***************************************************************
//  lc_object_put - Adds an LC object
//***************************************************************

void _lc_object_put(char *key, void *obj)
{
    lc_object_container_t *lcc;

    tbx_type_malloc(lcc, lc_object_container_t, 1);

    log_printf(15, "PUT key=%s count=1 lcc=%p\n", key, lcc);

    lcc->count = 1;
    lcc->object = obj;
    lcc->key = tbx_stk_strdup(key);
    tbx_list_insert(_lc_object_list, lcc->key, lcc);

    return;
}

//***************************************************************
// _lio_load_plugins - Loads the optional plugins
//***************************************************************

void _lio_load_plugins(lio_config_t *lio, tbx_inip_file_t *fd)
{
    tbx_inip_group_t *g;
    tbx_inip_element_t *ele;
    char *key;
    apr_dso_handle_t *handle;
    int error;
    void *sym;
    char *section, *name, *library, *symbol;
    char buffer[1024];

    g = tbx_inip_group_first(fd);
    while (g) {
        if (strcmp(tbx_inip_group_get(g), "plugin") == 0) { //** Got a Plugin section
            //** Parse the plugin section
            ele = tbx_inip_ele_first(g);
            section = name = library = symbol = NULL;
            while (ele != NULL) {
                key = tbx_inip_ele_get_key(ele);
                if (strcmp(key, "section") == 0) {
                    section = tbx_inip_ele_get_value(ele);
                } else if (strcmp(key, "name") == 0) {
                    name = tbx_inip_ele_get_value(ele);
                } else if (strcmp(key, "library") == 0) {
                    library = tbx_inip_ele_get_value(ele);
                } else if (strcmp(key, "symbol") == 0) {
                    symbol = tbx_inip_ele_get_value(ele);
                }

                ele = tbx_inip_ele_next(ele);
            }

            //** Sanity check it
            error = 1;
            if ((section == NULL) || (name == NULL) || (library == NULL) || (symbol == NULL)) goto fail;

            //** Attempt to load it
            snprintf(buffer, sizeof(buffer), "plugin_handle:%s", library);
            handle = _lc_object_get(buffer);
            if (handle == NULL) {
                if (apr_dso_load(&handle, library, _lc_mpool) != APR_SUCCESS) goto fail;
                _lc_object_put(buffer, handle);
            }
            if (apr_dso_sym(&sym, handle, symbol) != APR_SUCCESS) {  //** Drop our reference on the library
                if (_lc_object_destroy(buffer) <= 0) apr_dso_unload(handle);
                goto fail;
            }

            //** Every context using it has it so whichever drops the last reference can unload it
            if (lio_lookup_service(lio->ess, "plugin", buffer) == NULL) add_service(lio->ess, "plugin", buffer, handle);
            if (lio->plugin_stack == NULL) lio->plugin_stack = tbx_stack_new();
            log_printf(5, "library=%s\n", buffer);
            tbx_stack_push(lio->plugin_stack, tbx_stk_strdup(buffer));
            add_service(lio->ess, section, name, sym);

            error = 0;  //** Skip cleanup
fail:
            if (error != 0) {
                log_printf(0, "ERROR loading plugin!  section=%s name=%s library=%s symbol=%s\n", section, name, library, symbol);
            }
        }
        g = tbx_inip_group_next(g);
    }
}

//***************************************************************
// _lio_destroy_plugins - Destroys the optional plugins
//***************************************************************

void _lio_destroy_plugins(lio_config_t *lio)
{
    char *library_key;
    apr_dso_handle_t *handle;
    int count;

    if (lio->plugin_stack == NULL) return;

    while ((library_key = tbx_stack_pop(lio->plugin_stack)) != NULL) {
        log_printf(5, "library_key=%s\n", library_key);
        count = _lc_object_destroy(library_key);
        if (count <= 0) {
            handle = lio_lookup_service(lio->ess, "plugin", library_key);
            if (handle != NULL) apr_dso_unload(handle);
        }
        tbx_free(library_key);
    }

    tbx_stack_free(lio->plugin_stack, 0);
}


//***************************************************************
//  lio_find_lfs_mounts - Finds the LFS mounts and creates the global
//     internal table for use by the path commands
//***************************************************************

//***************************************************************
// _mount_field_unescape - Decodes the octal escapes, like \040 for a space, /proc/mounts uses in its fields.  It's
//     done in place since the result is never longer.
//***************************************************************

static void _mount_field_unescape(char *s)
{
    char *in, *out;

    for (in = out = s; *in; out++) {
        if ((in[0] == '\\') && (in[1] >= '0') && (in[1] <= '3') && (in[2] >= '0') && (in[2] <= '7') && (in[3] >= '0') && (in[3] <= '7')) {
            *out = ((in[1] - '0') << 6) | ((in[2] - '0') << 3) | (in[3] - '0');
            in += 4;
        } else {
            *out = *in++;
        }
    }
    *out = '\0';
}

void lio_find_lfs_mounts()
{
    tbx_stack_t *stack;
    FILE *fd;
    lfs_mount_t *entry;
    char *text, *prefix, *bstate, *shortcut;
    int i, fin;
    size_t ns;

    stack = tbx_stack_new();

    fd = tbx_io_fopen("/proc/mounts", "r");
    if (fd) {
        text = NULL;
        while (getline(&text, &ns, fd) != -1) {
            log_printf(5, "getline=%s", text);
            if (strncasecmp(text, "lfs:", 4) == 0) { //** Found a match
                shortcut = tbx_stk_string_token(text, " ", &bstate, &fin);
                prefix = tbx_stk_string_token(NULL, " ", &bstate, &fin);
                if (prefix != NULL) { //** Add it
                    _mount_field_unescape(prefix);
                    tbx_type_malloc_clear(entry, lfs_mount_t, 1);
                    if (shortcut) {
                        _mount_field_unescape(shortcut);
                        entry->shortcut = tbx_stk_strdup(shortcut + 4);
                    }
                    entry->prefix = tbx_stk_strdup(prefix);
                    entry->len = strlen(entry->prefix);
                    tbx_stack_push(stack, entry);
                    log_printf(5, "mount prefix=%s len=%d shortcut=%s\n", entry->prefix, entry->len, entry->shortcut);
                }
            }

            free(text);  //** We use the builtin free because getline is directly doing the malloc
            text = NULL;
        }
        if (text != NULL)
            free(text);  //** Getline() always returns something... and we always use the builtin free
        tbx_io_fclose(fd);
    }
    //** Convert it to a simple array
    _lfs_mount_count = tbx_stack_count(stack);
    tbx_type_malloc(lfs_mount, lfs_mount_t, _lfs_mount_count);
    for (i=0; i<_lfs_mount_count; i++) {
        entry = tbx_stack_pop(stack);
        lfs_mount[i].shortcut = entry->shortcut;
        lfs_mount[i].prefix = entry->prefix;
        lfs_mount[i].len = entry->len;
        tbx_free(entry);
    }

    tbx_stack_free(stack, 0);
}

//***************************************************************
//  lio_find_lfs_mounts_free - Frees the memory associated with the LFS mounts
//***************************************************************

void lio_find_lfs_mounts_free()
{
    int i;

    for (i=0; i<_lfs_mount_count; i++) {
        if (lfs_mount[i].shortcut) tbx_free(lfs_mount[i].shortcut);
        if (lfs_mount[i].prefix) tbx_free(lfs_mount[i].prefix);
    }
    if (lfs_mount) tbx_free(lfs_mount);
}

//***************************************************************
// _tuple_container_find - Returns the object table entry for the credential tuple with the given context and creds
//     or NULL if there isn't one.  It's matched on the pointers, not the account name, so it's the same entry the
//     tuple was resolved from.  _lc_lock must be held.
//***************************************************************

static lc_object_container_t *_tuple_container_find(lio_config_t *lc, lio_creds_t *creds)
{
    tbx_list_iter_t it;
    lc_object_container_t *lcc;
    lio_path_tuple_t *t;
    char *key;

    it = tbx_list_iter_search(_lc_object_list, "tuple:", 0);
    while ((tbx_list_next(&it, (tbx_list_key_t **)&key, (tbx_list_data_t **)&lcc)) == 0) {
        if (strncmp(lcc->key, "tuple:", 6) != 0) break;  //** No more tuples
        t = lcc->object;
        if ((t->lc == lc) && (t->creds == creds)) return(lcc);
    }

    return(NULL);
}

//***************************************************************
//  lio_path_release - Drops the reference the path tuple holds on its credential tuple.  When that's the last one
//     the credential tuple is removed, along with its creds unless they're the context's own, which go with the
//     context, and its reference on the context.
//***************************************************************

void lio_path_release(lio_path_tuple_t *tuple)
{
    char buffer[1024];
    lio_path_tuple_t *tuple2;
    lio_config_t *lc2 = NULL;
    lc_object_container_t *lcc;
    int anon = 0;

    if (tuple->path != NULL) {
        if (tuple->path == _anon_tuple_path) {
            anon = 1;
        } else {
            tbx_free(tuple->path);
        }
    }
    if (tuple->lc == NULL) return;

    apr_thread_mutex_lock(_lc_lock);
    lcc = _tuple_container_find(tuple->lc, tuple->creds);
    if (lcc == NULL) {  //** Already gone so nothing to drop
        log_printf(0, "ERROR: No credential tuple for lc=%s\n", tuple->lc->obj_name);
        if (anon == 0) tuple->lc = NULL;
        apr_thread_mutex_unlock(_lc_lock);
        return;
    }
    snprintf(buffer, sizeof(buffer), "%s", lcc->key);

    log_printf(15, "START object=%s\n", buffer); tbx_log_flush();
    if (_lc_object_destroy_ptr(buffer, (void **)&tuple2) == 0) {
        if (tuple2) {
            if (tuple2->creds != tuple2->lc->creds) an_cred_destroy(tuple2->creds);  //** The context's own go with it
            if (_lc_object_destroy_ptr(tuple2->lc->obj_name, (void **)&lc2) == 0) {
                lio_destroy_nl(lc2);
            }
            tbx_free(tuple2);
        }
    }

    if (anon == 0) tuple->lc = NULL;  //** Clear the context if not an anonymouns tuple
    log_printf(15, "END object=%s\n", buffer);

    apr_thread_mutex_unlock(_lc_lock);

    return;
}

//***************************************************************
// lio_path_local_make_absolute - Converts the local relative
//     path to an absolute one.
//***************************************************************

void lio_path_local_make_absolute(lio_path_tuple_t *tuple)
{
    char *p, *rp, *pp;
    int i, n, last_slash;
    char path[OS_PATH_MAX];
    char rpath[OS_PATH_MAX];
    char c;

    log_printf(5, "initial path=%s\n", tuple->path);
    if (tuple->path == NULL) return;

    p = tuple->path;
    n = strlen(p);
    last_slash = -1;
    if ((p[0] == '*') || (p[0] == '?') || (p[0] == '[')) goto wildcard;

    for (i=0; i<n; i++) {
        if (p[i] == '/') last_slash = i;
        if ((p[i] == '*') || (p[i] == '?') || (p[i] == '[')) {
            if ((i>0) && (p[i-1] != '\\')) {
                break;
            }
        }
    }

    log_printf(5, "last_slash=%d\n", last_slash);

wildcard:
    if (last_slash == -1) {  //** Just using the CWD as the base for the glob
        if (strcmp(p, ".") == 0) {
            pp = realpath(".", path);
            last_slash = n;
        } else if (strcmp(p, "..") == 0) {
            pp = realpath("..", path);
            last_slash = n;
        } else {
            pp = realpath(".", path);
            last_slash = 0;
        }

        if (pp == NULL) return;  //** Can't get the CWD, e.g. it was removed, so leave the path alone
        if (last_slash != n) {
            i = strlen(path);
            path[i] = '/';  //** Need to add the trailing / to the path
            path[i+1] = 0;
        }
        rp = tbx_stk_strdup(path);
    } else {
        if (last_slash == -1) last_slash = n;
        c = p[last_slash];
        p[last_slash] = 0;
        rp = realpath(p, rpath);
        if (rp) rp = tbx_stk_strdup(rp);
        p[last_slash] = c;
        if ((p[n-1] == '/') && (last_slash == n)) last_slash--;  //** '/' terminator so preserve it
    }

    if (rp != NULL) {
        if (last_slash == n) {
            tuple->path = rp;
        } else {
            snprintf(path, sizeof(path), "%s%s", rp, &(p[last_slash]));
            tuple->path = tbx_stk_strdup(path);
            tbx_free(rp);
        }
        tbx_free(p);
    }
}

//***************************************************************
// lio_path_wildcard_auto_append - Auto appends a "*" if the path
//      ends in "/".
//     Returns 0 if no change and 1 if a wildcard was added.
//***************************************************************

int lio_path_wildcard_auto_append(lio_path_tuple_t *tuple)
{
    int n;

    if ((tuple->path == NULL) || (tuple->lc->path_is_literal)) return(0);

    n = strlen(tuple->path);
    if ((n > 0) && (tuple->path[n-1] == '/')) {
        tbx_type_realloc(tuple->path, char, n+1+1);
        tuple->path[n] = '*';
        tuple->path[n+1] = 0;

        log_printf(5, " tweaked tuple=%s\n", tuple->path);
        return(1);
    }

    return(0);
}

//*************************************************************************
// lio_path_tuple_copy - Returns a new tuple with just the path different
//*************************************************************************

lio_path_tuple_t lio_path_tuple_copy(lio_path_tuple_t *curr, char *fname)
{
    lio_path_tuple_t tuple;
    lc_object_container_t *lcc;

    tuple = *curr;
    tuple.path = fname;    //** We don't use the helper because this routine would be called after the tuple parsing

    //** Take a reference on the same credential tuple lio_path_release() drops
    apr_thread_mutex_lock(_lc_lock);
    lcc = _tuple_container_find(curr->lc, curr->creds);
    if (lcc) lcc->count++;
    apr_thread_mutex_unlock(_lc_lock);

    if (lcc == NULL) {
        log_printf(0, "ERROR: missing tuple! lc=%s account=%s\n", curr->lc->obj_name, an_cred_get_account(curr->creds, NULL));
        fprintf(stderr, "ERROR: missing tuple! lc=%s account=%s\n", curr->lc->obj_name, an_cred_get_account(curr->creds, NULL));
        abort();
    }
    return(tuple);
}

//***************************************************************
// tuple_fname_helper
//***************************************************************

char *tuple_fname_helper(lio_config_t *lc, char *fname)
{
    char buf[OS_PATH_MAX];
    char *new_fname;

    if (lc->root_prefix && fname) {
        snprintf(buf, sizeof(buf), "%s%s", lc->root_prefix, fname);
        new_fname = tbx_stk_strdup(buf);
        tbx_free(fname);
        return(new_fname);
    }

    return(fname);
}

//***************************************************************
//  lio_path_resolve_base - Returns a  path tuple object
//      containing the cred, lc, and path.  If the path can't be parsed,
//      has no file name, or its config can't be loaded, is_lio is -1
//      and lc, creds and path are NULL.
//***************************************************************

lio_path_tuple_t lio_path_resolve_base_full(char *lpath, int path_is_literal)
{
    char *userid, *pp_section, *fname, *pp_mq, *pp_host, *pp_cfg, *config, *obj_name, *hints_string;
    void *cred_args[2];
    lio_path_tuple_t tuple, *tuple2;
    tbx_inip_file_t *ifd;
    char uri[1024];
    char buffer[2048];
    int is_lio, pp_port;
    time_t ts;

    ts = 0;
    userid = NULL;
    pp_mq = NULL;
    pp_host = NULL;
    pp_port = 0;
    pp_cfg = NULL;
    pp_section = NULL;
    hints_string = NULL;
    fname = NULL;
    uri[0] = '\0';
    memset(&tuple, 0, sizeof(tuple));

    is_lio = lio_parse_path(lpath, &userid, &pp_mq, &pp_host, &pp_port, &pp_cfg, &pp_section, NULL, &fname, path_is_literal);
    if (is_lio == -1) { //** Can't parse the path
        goto unlocked;
    }

    if (!fname) {  //** Nothing to resolve, e.g. "@:" or a relative path after it, which is taken as a config name
        fprintf(stderr, "lio_path_resolve_base:  ERROR: fname=NULL lpath=%s\n", lpath);
        goto unlocked;
    }

    if ((lio_gc) && (!pp_mq) && (!pp_host) && (!pp_cfg) && (!pp_section) && (pp_port == 0)) { //** Check if we just have defaults if so use the global context
        strncpy(uri, lio_gc->obj_name, sizeof(uri)-1);
        uri[sizeof(uri)-1] = '\0';
    } else {
        if (!pp_mq) pp_mq = tbx_stk_strdup(LIO_MQ_NAME_DEFAULT);
        if (pp_port == 0) pp_port = 6711;
        if (!pp_section) pp_section = tbx_stk_strdup("lio");

        //** Based on the host we may need to adjust the config file
        if (pp_host) {
            if (!pp_cfg) pp_cfg = tbx_stk_strdup("lio");
        } else if (!pp_cfg) {
            pp_cfg = tbx_stk_strdup("LOCAL");
        }

        snprintf(uri, sizeof(uri), "lstore://%s|%s:%d:%s:%s", pp_mq, (pp_host) ? pp_host : "", pp_port, pp_cfg, pp_section);
    }

    log_printf(15, "START: lpath=%s user=%s uri=%s path=%s\n", lpath, userid, uri, fname);

    apr_thread_mutex_lock(_lc_lock);

    if (userid == NULL) {
        snprintf(buffer, sizeof(buffer), "tuple:%s@%s", an_cred_get_account(lio_gc->creds, NULL), uri);
    } else {
        snprintf(buffer, sizeof(buffer), "tuple:%s@%s", userid, uri);
    }

    tuple2 = _lc_object_get(buffer);
    if (tuple2 != NULL) { //** Already exists!
        tuple = *tuple2;
        tuple.path = tuple_fname_helper(tuple.lc, fname);
        goto finished;
    }

    //** Get the LC
    tuple.lc = _lc_object_get(uri);
    if (tuple.lc == NULL) { //** Doesn't exist so need to load it
        if (pp_host == NULL) {
            //** lio_create_nl() frees the user it's given.  With none given use the global context's account, the one the
            //** tuple was looked up under above, instead of the config's default user.
            tuple.lc = lio_create_nl(lio_gc->ifd, pp_section, tbx_stk_strdup((userid) ? userid : an_cred_get_account(lio_gc->creds, NULL)), uri, _lio_exe_name, 0, &tuple2);  //** Use the non-locking routine
            if (tuple.lc == NULL) {
                memset(&tuple, 0, sizeof(tuple));
                if (fname != NULL) tbx_free(fname);
                goto finished;
            }
            tuple = *tuple2;  //** Copy the one we just created over since it also has the creds
            tuple.lc->ifd = tbx_inip_dup(tuple.lc->ifd);  //** Dup the ifd
            tuple.lc->anonymous_creation = 1;
            tuple.path = tuple_fname_helper(tuple.lc, fname);
            goto finished;
        } else { //** Look up using the remote config query
            config = NULL;
            obj_name = NULL;
            if (rc_client_get_config(NULL, NULL, uri, NULL,  &config, &hints_string, &obj_name, NULL, &ts) != 0) {
                if (obj_name) tbx_free(obj_name);
                if (config) tbx_free(config);
                memset(&tuple, 0, sizeof(tuple));
                if (fname != NULL) tbx_free(fname);
                goto finished;
            }

            tbx_stk_strncpy(uri, obj_name, sizeof(uri), sizeof(uri));
            tbx_free(obj_name);

            //** The server's name for the config can differ from the one we looked up so it may already be loaded under it
            tuple.lc = _lc_object_get(uri);
            if (tuple.lc != NULL) {
                if (config) tbx_free(config);
                if (hints_string) { tbx_free(hints_string); hints_string = NULL; }
            } else {
                ifd = tbx_inip_string_read_with_hints_string(config, hints_string, 1);
                if (config) tbx_free(config);
                if (hints_string) { tbx_free(hints_string); hints_string = NULL; }
                if (ifd == NULL) {
                    memset(&tuple, 0, sizeof(tuple));
                    if (fname) tbx_free(fname);
                    goto finished;
                }

                //** Still no user so see if there is a default user for the shortcut in the accounts file
                if (userid == NULL) { userid = lio_get_shortcut_user("account"); }

                tuple.lc = lio_create_nl(ifd, pp_section, (userid) ? tbx_stk_strdup(userid) : NULL, uri, _lio_exe_name, 0, &tuple2);  //** Use the non-locking routine
                if (tuple.lc == NULL) {
                    memset(&tuple, 0, sizeof(tuple));
                    tbx_inip_destroy(ifd);
                    if (fname != NULL) tbx_free(fname);
                    goto finished;
                }

                tuple = *tuple2;  //** Copy the one we just created over sine it also has the creds
                tuple.lc->anonymous_creation = 1;
                tuple.path = tuple_fname_helper(tuple.lc, fname);
                goto finished;
            }
        }
    }

    //** Now determine the user
    if (userid == NULL) {  //** Not specified so a local config uses the global context's account and a remote one the LC's default
        userid = an_cred_get_account((pp_host) ? tuple.lc->creds : lio_gc->creds, NULL);
        if (userid) userid = tbx_stk_strdup(userid);  //** It's freed below
    }

    snprintf(buffer, sizeof(buffer), "tuple:%s@%s", userid, uri);
    tuple2 = _lc_object_get(buffer);
    if (tuple2 == NULL) { //** Doesn't exist so insert the tuple
        cred_args[0] = userid;
        tuple.creds = authn_cred_init(tuple.lc->authn, AUTHN_INIT_DEFAULT, (void **)cred_args);
        tbx_type_malloc_clear(tuple2, lio_path_tuple_t, 1);
        tuple2->creds = tuple.creds;
        tuple2->lc = tuple.lc;
        tuple2->path = _anon_tuple_path;
        log_printf(15, "adding anon creds tuple=%s ptr=%p\n", buffer, tuple2);
        _lc_object_put(buffer, tuple2);  //** Add it to the table
    } else {  //** The tuple holds its own reference on the context so drop the one we took looking it up
        _lc_object_destroy(tuple.lc->obj_name);
    }

    tuple.creds = tuple2->creds;
    tuple.path = tuple_fname_helper(tuple.lc, fname);

finished:
    apr_thread_mutex_unlock(_lc_lock);

unlocked:  //** The early failures come here since they never took the lock
    if (pp_mq != NULL) tbx_free(pp_mq);
    if (pp_host != NULL) tbx_free(pp_host);
    if (pp_cfg != NULL) tbx_free(pp_cfg);
    if (pp_section != NULL) tbx_free(pp_section);
    if (userid != NULL) tbx_free(userid);
    if (hints_string) tbx_free(hints_string);

    tuple.is_lio = (tuple.lc == NULL) ? -1 : is_lio;  //** Every failure leaves the tuple cleared so flag it as bad
    log_printf(15, "END: uri=%s path=%s is_lio=%d\n", uri, tuple.path, tuple.is_lio);
    return(tuple);
}

lio_path_tuple_t lio_path_resolve_base(char *lpath)
{
    return(lio_path_resolve_base_full(lpath, lio_gc->path_is_literal));  //TWEAK-ME
}

//***************************************************************
// lio_path_auto_fuse_convert - Automatically detects and converts
//    local paths sitting on a LFS mount
//***************************************************************

lio_path_tuple_t lio_path_auto_fuse_convert_full(lio_path_tuple_t *ltuple, int path_is_literal)
{
    char path[OS_PATH_MAX];
    lio_path_tuple_t tuple;
    int do_convert, prefix_len, i;

    if (ltuple->path == NULL) {
        fprintf(stderr, "lio_path_auto_fuse_convert: ERROR: Missing path!\n");
        return(*ltuple);
    }

    //** Convert if to an absolute path
    lio_path_local_make_absolute(ltuple);
    tuple = *ltuple;

    //** Now check if the prefixes match
    for (i=0; i < _lfs_mount_count; i++) {
        if (strncmp(ltuple->path, lfs_mount[i].prefix, lfs_mount[i].len) == 0) {
            do_convert = 0;
            prefix_len = lfs_mount[i].len;
            if ((int)strlen(ltuple->path) > prefix_len) {
                if (ltuple->path[prefix_len] == '/') {
                    do_convert = 1;
                    snprintf(path, sizeof(path), "@@%s:%s", lfs_mount[i].shortcut, &(ltuple->path[prefix_len]));
                }
            } else {
                do_convert = 1;
                snprintf(path, sizeof(path), "@@%s:/", lfs_mount[i].shortcut);
            }

            if (do_convert == 1) {
                log_printf(5, "auto convert\n");
                log_printf(5, "auto convert path=%s\n", path);
                tuple = lio_path_resolve_base_full(path, path_is_literal);
                lio_path_release(ltuple);
                break;  //** Found a match so kick out
            }
        }
    }

    return(tuple);
}

//***************************************************************

lio_path_tuple_t lio_path_auto_fuse_convert(lio_path_tuple_t *ltuple)
{
    return(lio_path_auto_fuse_convert_full(ltuple, lio_gc->path_is_literal)); //**TWEAK-ME
}

//***************************************************************
//  lio_path_resolve - Returns a  path tuple object
//      containing the cred, lc, and path
//***************************************************************

lio_path_tuple_t lio_path_resolve_full(int auto_fuse_convert, char *lpath, int path_is_literal)
{
    lio_path_tuple_t tuple;

    tuple = lio_path_resolve_base_full(lpath, path_is_literal);

    log_printf(5, "auto_fuse_convert=%d\n", auto_fuse_convert);
    if ((tuple.is_lio == 0) && (auto_fuse_convert > 0)) {
        return(lio_path_auto_fuse_convert_full(&tuple, path_is_literal));
    }

    return(tuple);
}

//***************************************************************

lio_path_tuple_t lio_path_resolve(int auto_fuse_convert, char *lpath)
{
    return(lio_path_resolve_full(auto_fuse_convert, lpath, lio_gc->path_is_literal)); //**TWEAK-ME
}

//***************************************************************
// lc_object_remove_unused  - Removes unused LC's from the global
//     table.  The default, remove_all_unsed=0, is to only
//     remove anonymously created LC's.
//***************************************************************

void lc_object_remove_unused(int remove_all_unused)
{
    tbx_list_t *user_lc;
    tbx_list_iter_t it;
    lc_object_container_t *lcc, *lcc2;
    lio_path_tuple_t *tuple;
    lio_config_t *lc;
    char *key;
    tbx_stack_t *stack;

    stack = tbx_stack_new();

    apr_thread_mutex_lock(_lc_lock);

    //** Make a list of all the different LC's in use from the tuples
    //** Keep track of the anon creds for deletion
    user_lc = tbx_list_create(0, &tbx_list_string_compare, NULL, tbx_list_no_key_free, tbx_list_no_data_free);
    it = tbx_list_iter_search(_lc_object_list, "tuple:", 0);
    while ((tbx_list_next(&it, (tbx_list_key_t **)&key, (tbx_list_data_t **)&lcc)) == 0) {
        if (strncmp(lcc->key, "tuple:", 6) != 0) break;  //** No more tuples
        tuple = lcc->object;
        if (tuple->path == NULL) {
            tbx_list_insert(user_lc, tuple->lc->obj_name, tuple->lc);
            log_printf(15, "user_lc adding key=%s lc=%s\n", lcc->key, tuple->lc->obj_name);
        } else {
            log_printf(15, "user_lc marking creds key=%s for removal\n", lcc->key);
            if (tuple->path == _anon_tuple_path) tbx_stack_push(stack, lcc);
        }
    }

    //** Go ahead and delete the anonymously created creds (as long as they aren't the LC default
    while ((lcc = tbx_stack_pop(stack)) != NULL) {
        tuple = lcc->object;
        if (_lc_object_destroy(lcc->key) <= 0) {  //** Only if no path still uses them
            an_cred_destroy(tuple->creds);
            tbx_free(tuple);
        }
    }

    //** Now iterate through all the LC's
    it = tbx_list_iter_search(_lc_object_list, "lstore://", 0);
    while ((tbx_list_next(&it, (tbx_list_key_t **)&key, (tbx_list_data_t **)&lcc)) == 0) {
        if (strncmp(lcc->key, "lstore://", 9) != 0) break;  //** No more LCs
        lc = lcc->object;
        log_printf(15, "checking key=%s lc=%s anon=%d count=%d\n", lcc->key, lc->obj_name, lc->anonymous_creation, lcc->count);
        lcc2 = tbx_list_search(user_lc, lc->obj_name);
        if (lcc2 == NULL) {  //** No user@lc reference so safe to delete from that standpoint
            log_printf(15, "not in user_lc key=%s lc=%s anon=%d count=%d\n", lcc->key, lc->obj_name, lc->anonymous_creation, lcc->count);
            if (((lc->anonymous_creation == 1) && (lcc->count <= 1)) ||
                    ((remove_all_unused == 1) && (lcc->count <= 0))) {
                tbx_stack_push(stack, lcc);
            }
        }
    }

    while ((lcc = tbx_stack_pop(stack)) != NULL) {
        lc = lcc->object;
        _lc_object_destroy(lcc->key);
        lio_destroy_nl(lc);
    }

    apr_thread_mutex_unlock(_lc_lock);

    tbx_stack_free(stack, 0);
    tbx_list_destroy(user_lc);

    return;
}

//***************************************************************
// lio_option_values_check - Makes sure the option at argv[i] has the n values it takes after it.  If it was given
//   last without them there's nothing to use, so say so and quit.  For the command line tools' option parsing.
//   Tools check their options after lio_init() has logged in, so log out first or the server holds the login
//   until our heartbeat times out.
//***************************************************************

void lio_option_values_check(int argc, char **argv, int i, int n)
{
    if ((i + n) < argc) return;

    fprintf(stderr, "Missing %s for option %s!\n", (n == 1) ? "the value" : "values", argv[i]);
    if (lio_gc) lio_shutdown();
    exit(EINVAL);
}

//***************************************************************
// lio_np_value_check - Returns the -np value if it's a whole number from 1 to LIO_NP_MAX.  The tools size their
//   task arrays with it so anything else would overflow them or try a huge allocation.  So like
//   lio_option_values_check() it says so and quits with EINVAL.  It's called while lio_init() parses the options,
//   before there's a lio_gc to log out.
//***************************************************************

#define LIO_NP_MAX 10000

static int lio_np_value_check(const char *value)
{
    char *end;
    long n;

    errno = 0;
    n = strtol(value, &end, 10);
    if ((errno == 0) && (end != value) && (*end == '\0') && (n >= 1) && (n <= LIO_NP_MAX)) return(n);

    fprintf(stderr, "Invalid value for -np: %s  It must be a whole number from 1 to %d\n", value, LIO_NP_MAX);
    exit(EINVAL);
}

//***************************************************************
// lio_print_options - Prints the standard supported lio options
//   Use "LIO_COMMON_OPTIONS" in the arg list
//***************************************************************

void lio_print_options(FILE *fd)
{
    fprintf(fd, "    LIO_COMMON_OPTIONS\n");
    fprintf(fd, "       -d level           - Set the debug level (0-20).  Defaults to 0\n");
    fprintf(fd, "       -log log_out       - Set the log output file.  Defaults to using config setting\n");
    fprintf(fd, "       -no-auto-lfs       - Disable auto-conversion of LFS mount paths to lio\n");
    fprintf(fd, "       -c config_uri      - Config file to use.  Either local or remote\n");
    fprintf(fd, "          [lstore://][user@][MQ_NAME|]HOST:[port:][cfg:][section]\n");
    fprintf(fd, "                            Get the config from a remote LServer\n");
    fprintf(fd, "          [ini://]/path/to/ini_file\n");
    fprintf(fd, "                            Local INI config file\n");
    fprintf(fd, "          file:///path/to/file\n");
    fprintf(fd, "                            File with a single line containing either an lstore or init URI\n");
    fprintf(fd, "       -lc section        - Config section to use for making the default LIO.  Defaults to lio\n");
    fprintf(fd, "       -u userid          - User account to use\n");
    fprintf(fd, "       -np N              - Number of simultaneous operations, 1 to %d. Default is %d.\n", LIO_NP_MAX, lio_parallel_task_count);
    fprintf(fd, "       -i N               - Print information messages of level N or greater. No header is printed\n");
    fprintf(fd, "       -it N              - Print information messages of level N or greater. Thread ID header is used\n");
    fprintf(fd, "       -if N              - Print information messages of level N or greater. Full header is used\n");
    fprintf(fd, "       -ilog info_log_out - Where to send informational log output.\n");
    fprintf(fd, "       --path-literals    - All paths are treated as literal fixed strings\n");
    fprintf(fd, "       --fcreds creds_file      - Specific file for user credentials. Must be accesssible only by the user!\n");
    fprintf(fd, "                                  Can also be set via the environment variable %s\n", LIO_ENV_KEY_FILE);
    fprintf(fd, "       --print-config           - Print the parsed config with hints applied but not substitutions.\n");
    fprintf(fd, "       --print-config-with-subs - Print the parsed config with substitutions applied.\n");
    fprintf(fd, "       --print-running-config   - Print the running config.\n");
    fprintf(fd, "       --monitor_fname fname    - Set the monitoring log file\n");
    fprintf(fd, "       --monitor_state 0|1      - Enable/Disable monitoring\n");
    fprintf(fd, "\n");
    tbx_inip_print_hint_options(fd);
}

//***************************************************************
//  lio_destroy_nl - Destroys a LIO config object - NO locking
//***************************************************************

void lio_destroy_nl(lio_config_t *lio)
{
    lc_object_container_t *lcc;
    lio_path_tuple_t *tuple;
    lio_creds_t *creds;
    lio_segment_t *seg;
    char lc_obj[1024];

    //** Update the lc count for the creds
    log_printf(1, "Destroying LIO context %s\n", lio->obj_name);

    if (_lc_object_destroy(lio->obj_name) > 0) {  //** Still in use so return.
        return;
    }

    //** Remove ourselves from the info handler 1st.  The dumps print the services destroyed below.  The remove waits
    //** for a dump that's running to finish.
    tbx_siginfo_handler_remove(SIGUSR1, lio_open_files_info_fn, lio);
    tbx_siginfo_handler_remove(SIGUSR1, lio_dump_running_config_fn, lio);
    tbx_siginfo_handler_remove(SIGUSR1, lio_monitor_fn, lio);

    //** If we're a server stop taking requests and shut down the ongoing server before any of the services.  Shutting
    //** it down closes whatever the clients still have open, and those closes go to the services (os, authn) that
    //** registered them.  The services that have their own address do the same thing for their own portal.
    gop_mq_portal_t *portal = lio_lookup_service(lio->ess, ESS_RUNNING, ESS_SERVER_PORTAL);
    if (portal) {
        gop_mq_portal_remove(lio->mqc, portal);
        gop_mq_ongoing_t *ons = lio_lookup_service(lio->ess, ESS_RUNNING, ESS_ONGOING_SERVER);
        if (ons) gop_mq_ongoing_destroy(ons);
        gop_mq_portal_destroy(portal);
        remove_service(lio->ess, ESS_RUNNING, ESS_ONGOING_SERVER);
        remove_service(lio->ess, ESS_RUNNING, ESS_SERVER_PORTAL);
    }

    //** Destroy the recovery log if it  exists
    seg = lio_lookup_service(lio->ess, ESS_RUNNING, "recovery_segment");
    remove_service(lio->ess, ESS_RUNNING, "recovery_segment");
    if (seg) {
        tbx_obj_put(&seg->obj);
    }

    //** The creds is a little tricky cause we need to get the tuple first
    lcc = tbx_list_search(_lc_object_list, lio->creds_name);
    tuple = (lcc != NULL) ? lcc->object : NULL;
    if (_lc_object_destroy(lio->creds_name) <= 0) {
        if (lio->creds) {
            creds = lio->creds;
            lio->creds = NULL;
            an_cred_destroy(creds);
        }
        tbx_free(tuple);
    }

    tbx_free(lio->creds_name);

    log_printf(15, "removing lio=%s\n", lio->obj_name);

    snprintf(lc_obj, sizeof(lc_obj), "%s:%s", lio->rs_section, lio->obj_name);
    if (_lc_object_destroy(lc_obj) <= 0) {
        rs_destroy_service(lio->rs);
    }
    tbx_free(lio->rs_section);

    ds_attr_destroy(lio->ds, lio->da);
    if (_lc_object_destroy(lio->ds_section) <= 0) {
        ds_destroy_service(lio->ds);
    }
    tbx_free(lio->ds_section);

    if (_lc_object_destroy(ESS_ONGOING_CLIENT) <= 0) {
        gop_mq_ongoing_t *on = lio_lookup_service(lio->ess, ESS_RUNNING, ESS_ONGOING_CLIENT);
        if (on != NULL) {  //** And also the ongoing client
            gop_mq_ongoing_destroy(on);
        }
    }

    char *host_id = lio_lookup_service(lio->ess, ESS_RUNNING, ESS_ONGOING_HOST_ID);
    if (host_id) tbx_free(host_id);

    //** The OS should be destroyed AFTER the ongoing service since it's used by the onging
    snprintf(lc_obj, sizeof(lc_obj), "%s:%s", lio->os_section, lio->obj_name);
    if (_lc_object_destroy(lc_obj) <= 0) {
        os_destroy_service(lio->os);
    }
    tbx_free(lio->os_section);


    if (_lc_object_destroy(lio->mq_section) <= 0) {  //** Destroy the MQ context.  The server portal and ongoing server are already gone
        gop_mq_destroy_context(lio->mqc);
    }
    tbx_free(lio->mq_section);

    snprintf(lc_obj, sizeof(lc_obj), "%s:%s", lio->authn_section, lio->obj_name);
    if (_lc_object_destroy(lc_obj) <= 0) {  //** Destroy the AuthN
        if (lio->authn) {
            authn_destroy(lio->authn);
        }
    }
    tbx_free(lio->authn_section);

    if (_lc_object_destroy(lio->notify_section) <= 0) {
        tbx_notify_destroy(lio->notify);
    }
    tbx_free(lio->notify_section);

    if (lio->section_name != NULL) tbx_free(lio->section_name);

    void *val = lio_lookup_service(lio->ess, ESS_RUNNING, "jerase_paranoid");
    remove_service(lio->ess, ESS_RUNNING, "jerase_paranoid");
    if (val) tbx_free(val);
    val = lio_lookup_service(lio->ess, ESS_RUNNING, "jerase_max_parity_on_stack");
    remove_service(lio->ess, ESS_RUNNING, "jerase_max_parity_on_stack");
    if (val) tbx_free(val);

    _lio_destroy_plugins(lio);

    lio_exnode_service_set_destroy(lio->ess);
    lio_exnode_service_set_destroy(lio->ess_nocache);

    tbx_inip_destroy(lio->ifd);

    //** Table of open files
    tbx_list_destroy(lio->open_index);

    //** Blacklist if used
    if (lio->blacklist != NULL) {
        blacklist_destroy(lio->blacklist);
    }
    if (lio->blacklist_section) tbx_free(lio->blacklist_section);

    if (lio->cache_section) tbx_free(lio->cache_section);
    if (lio->creds_user) tbx_free(lio->creds_user);

    if (lio->server_address) tbx_free(lio->server_address);

    //** Shutdown the thread pools after everything using it has been stopped
    if (_lc_object_destroy(lio->tpc_unlimited_section) <= 0) {
        gop_tp_context_destroy(lio->tpc_unlimited);
    }
    tbx_free(lio->tpc_unlimited_section);

    if (_lc_object_destroy(lio->tpc_cache_section) <= 0) {
        gop_tp_context_destroy(lio->tpc_cache);
    }
    tbx_free(lio->tpc_cache_section);

    if (_lc_object_destroy(lio->tpc_ongoing_section) <= 0) {
        gop_tp_context_destroy(lio->tpc_ongoing);
    }
    tbx_free(lio->tpc_ongoing_section);

    if (lio->special_file_prefix) tbx_free(lio->special_file_prefix);
    if (lio->monitor_fname) {
        tbx_monitor_destroy();
        tbx_free(lio->monitor_fname);
    }

    if (lio->host_id) tbx_free(lio->host_id);
    if (lio->open_close_lock) tbx_free(lio->open_close_lock);

    apr_thread_mutex_destroy(lio->lock);
    tbx_apr_pool_destroy(lio->mpool);

    if (lio->obj_name) tbx_free(lio->obj_name);
    if (lio->root_prefix) tbx_free(lio->root_prefix);

    if (lio->exe_name != NULL) tbx_free(lio->exe_name);
    tbx_free(lio);

    return;
}

//***************************************************************
//  lio_destroy - Destroys a LIO config object
//***************************************************************

void lio_destroy(lio_config_t *lio)
{
    apr_thread_mutex_lock(_lc_lock);
    lio_destroy_nl(lio);
    apr_thread_mutex_unlock(_lc_lock);
}

//***************************************************************
//  _check_for_inode_tracking - Checks if the LServer supports inode tracking
//     and enbales it if so for the context
//***************************************************************

void _check_for_inode_tracking(lio_config_t *lio)
{
    int v_size;
    char *blob;

    v_size = -lio->max_attr;
    blob = NULL;
    lio_getattr(lio, lio->creds, "/", NULL, "os.inode", (void **)&blob, &v_size);

    if (blob) {
        lio->tracks_inodes = 1;
        tbx_free(blob);
    } else {
        lio->tracks_inodes = 0;
    }
}

//***************************************************************
// lio_create_nl - Creates a lio configuration according to the config file
//   NOTE:  No locking is used
//***************************************************************

lio_config_t *lio_create_nl(tbx_inip_file_t *ifd, char *section, char *user, char *obj_name, char *exe_name, int make_monitor, lio_path_tuple_t **lc_tuple)
{
    lio_config_t *lio;
    int i, n, cores, max_recursion, err;
    char buffer[1024];
    char lc_obj[1024];
    void *cred_args[2];
    char *ctype, *stype;
    authn_create_t *authn_create;
    ds_create_t *ds_create;
    rs_create_t *rs_create;
    os_create_t *os_create;
    cache_load_t *cache_create;
    gop_mq_portal_t *portal;
    lio_path_tuple_t *tuple;
    gop_mq_ongoing_t *on = NULL;
    ex_id_t sid;
    lio_segment_t *seg;

    //** Add the LC first cause it may already exist
    log_printf(1, "START: Creating LIO context %s user=%s\n", obj_name, user);

    if (lc_tuple) *lc_tuple = NULL;

    lio = _lc_object_get(obj_name);
    if (lio != NULL) {  //** Already loaded so can skip this part.  We still own the user.
        if (user) tbx_free(user);
        return(lio);
    }

    tbx_type_malloc_clear(lio, lio_config_t, 1);
    lio->ess = lio_exnode_service_set_create();
    lio->auto_translate = 1;
    if (section) lio->section_name = tbx_stk_strdup(section);
    if (exe_name) lio->exe_name = tbx_stk_strdup(exe_name);

    if (lc_tuple) *lc_tuple = NULL;

    //** Add it to the table for ref counting
    _lc_object_put(obj_name, lio);

    lio->obj_name = tbx_stk_strdup(obj_name);

    lio->ifd = ifd;
    if (lio->ifd == NULL) {
        // TODO: The error handling here needs to be more measured
        log_printf(-1, "ERROR: Failed to parse INI1\n");
        return NULL;
    }

    //** Go ahead and load the service flags
    lio_load_inip_flag_service(lio->ess, ESS_RUNNING, lio->ifd, section);

    _lio_load_plugins(lio, lio->ifd);  //** Load the plugins

    check_for_section(lio->ifd, section, "No primary LIO config section!\n");
    lio->timeout = tbx_inip_get_integer(lio->ifd, section, "timeout", lio_default_options.timeout);
    lio->max_attr = tbx_inip_get_integer(lio->ifd, section, "max_attr_size", lio_default_options.max_attr);
    lio->calc_adler32 = tbx_inip_get_integer(lio->ifd, section, "calc_adler32", lio_default_options.calc_adler32);
    lio->readahead = tbx_inip_get_integer(lio->ifd, section, "readahead", lio_default_options.readahead);
    lio->readahead_trigger = tbx_inip_get_integer(lio->ifd, section, "readahead_trigger", lio_default_options.readahead_trigger);
    lio->stream_buffer_max_size = tbx_inip_get_integer(lio->ifd, section, "stream_buffer_max_size", lio_default_options.stream_buffer_max_size);
    lio->stream_buffer_min_size = tbx_inip_get_integer(lio->ifd, section, "stream_buffer_min_size", lio_default_options.stream_buffer_min_size);
    lio->stream_buffer_total_size = tbx_inip_get_integer(lio->ifd, section, "stream_buffer_total_size", lio_default_options.stream_buffer_total_size);
    lio->update_parent = tbx_inip_get_integer(lio->ifd, section, "update_parent", lio_default_options.update_parent);
    lio->small_files_in_metadata_max_size = tbx_inip_get_integer(lio->ifd, section, "small_files_in_metadata_max_size", lio_default_options.small_files_in_metadata_max_size);
    lio->max_file_size = _lio_max_file_size(tbx_inip_get_integer(lio->ifd, section, "max_file_size", lio_default_options.max_file_size));
    lio->special_file_prefix = tbx_inip_get_string(lio->ifd, section, "special_file_prefix", lio_default_options.special_file_prefix);
    lio->root_prefix = tbx_inip_get_string(lio->ifd, section, "root_prefix", lio_default_options.root_prefix);

    //** Get the mount's UUID. Most of the time this isn't set specifically in the section but instead stored as a parameter
    stype = tbx_inip_get_string_full(lio->ifd, section, "uuid", "${uuid}", &err);
    if (stype[0] == '$') { //** Didn't get  one
        lio->uuid = -1;
    } else {
        lio->uuid = atoll(stype);
        if (lio->uuid == 0) lio->uuid = -1;
    }
    tbx_free(stype);

    //** Set up the monitoring
    if (make_monitor == 1) {
        lio->monitor_fname = (_monitoring_fname) ? tbx_stk_strdup(_monitoring_fname) : tbx_inip_get_string(lio->ifd, section, "monitor_fname", lio_default_options.monitor_fname);
        lio->monitor_enable = (_monitoring_state == 1) ? 1 : tbx_inip_get_integer(lio->ifd, section, "monitor_enable", lio_default_options.monitor_enable);
        tbx_monitor_create(lio->monitor_fname);
        if (lio->monitor_enable) tbx_monitor_set_state(1);
    }

    lio->path_is_literal = tbx_inip_get_integer(lio->ifd, section, "path_is_literal", lio_default_options.path_is_literal);
    cores = tbx_inip_get_integer(lio->ifd, section, "tpc_unlimited", lio_default_options.tpc_unlimited_count);
    lio->tpc_unlimited_count = cores;
    max_recursion = tbx_inip_get_integer(lio->ifd, section, "tpc_max_recursion", lio_default_options.tpc_max_recursion);
    lio->tpc_max_recursion = max_recursion;
    sprintf(buffer, "tpc:%d", cores);
    stype = buffer;
    lio->tpc_unlimited_section = tbx_stk_strdup(stype);
    lio->tpc_unlimited = _lc_object_get(stype);
    if (lio->tpc_unlimited == NULL) {  //** Need to load it
        n = 0.1 * cores;
        if (n > 10) n = 10;
        if (n <= 0) n = 1;
        lio->tpc_unlimited = gop_tp_context_create("UNLIMITED", n, cores, max_recursion);
        if (lio->tpc_unlimited == NULL) {
            log_printf(0, "Error loading tpc_unlimited threadpool!  n=%d\n", cores);
            fprintf(stderr, "ERROR createing tpc_unlimited threadpool! n=%d\n", cores);
            fflush(stderr);
            abort();
        }

        _lc_object_put(stype, lio->tpc_unlimited);  //** Add it to the table
    }
    add_service(lio->ess, ESS_RUNNING, ESS_TPC_UNLIMITED, lio->tpc_unlimited);


    cores = tbx_inip_get_integer(lio->ifd, section, "tpc_cache", lio_default_options.tpc_cache_count);
    lio->tpc_cache_count = cores;
    sprintf(buffer, "tpc-cache:%d", cores);
    stype = buffer;
    lio->tpc_cache_section = tbx_stk_strdup(stype);
    lio->tpc_cache = _lc_object_get(stype);
    if (lio->tpc_cache == NULL) {  //** Need to load it
        n = 0.1 * cores;
        if (n > 10) n = 10;
        if (n <= 0) n = 1;
        lio->tpc_cache = gop_tp_context_create("CACHE", n, cores, max_recursion);
        if (lio->tpc_cache == NULL) {
            log_printf(0, "Error loading tpc_cache threadpool!  n=%d\n", cores);
            fprintf(stderr, "ERROR createing tpc_cache threadpool! n=%d\n", cores);
            fflush(stderr);
            abort();
        }

        _lc_object_put(stype, lio->tpc_cache);  //** Add it to the table
    }
    add_service(lio->ess, ESS_RUNNING, ESS_TPC_CACHE, lio->tpc_cache);

    //** Also need to do the ongoing fail pool for any ONGOING_SERVER objects
    cores = tbx_inip_get_integer(lio->ifd, section, "tpc_ongoing", lio_default_options.tpc_ongoing_count);
    if (cores < 1.1*max_recursion) cores += max_recursion;
    lio->tpc_ongoing_count = cores;
    sprintf(buffer, "tpc-ongoing:%d", cores);
    stype = buffer;
    lio->tpc_ongoing_section = tbx_stk_strdup(stype);
    lio->tpc_ongoing = _lc_object_get(stype);
    if (lio->tpc_ongoing == NULL) {  //** Need to load it
        lio->tpc_ongoing = gop_tp_context_create("ONGOING", 0, cores, max_recursion);  //** No need for any standby threads
        if (lio->tpc_ongoing == NULL) {
            log_printf(0, "Error loading tpc_ongoing threadpool!  n=%d\n", cores);
            fprintf(stderr, "ERROR createing tpc_ongoing threadpool! n=%d\n", cores);
            fflush(stderr);
            abort();
        }

        _lc_object_put(stype, lio->tpc_ongoing);  //** Add it to the table
    }
    add_service(lio->ess, ESS_RUNNING, ESS_TPC_ONGOING, lio->tpc_ongoing);


    stype = tbx_inip_get_string(lio->ifd, section, "mq", lio_default_options.mq_section);
    lio->mq_section = stype;
    lio->mqc = _lc_object_get(stype);
    if (lio->mqc == NULL) {  //** Need to load it
        lio->mqc = gop_mq_create_context(lio->ifd, stype);
        if (lio->mqc == NULL) {
            log_printf(1, "Error loading MQ service! stype=%s\n", stype);
            fprintf(stderr, "ERROR loading MQ service! stype=%s\n", stype);
            fflush(stderr);
            abort();
        } else {
            add_service(lio->ess, ESS_RUNNING, ESS_MQ, lio->mqc);  //** It's used by the block loader
        }

        _lc_object_put(stype, lio->mqc);  //** Add it to the table

        //** Add the shared ongoing object
        on = gop_mq_ongoing_create(lio->mqc, NULL, 5, ONGOING_CLIENT, lio->tpc_ongoing);
        _lc_object_put(ESS_ONGOING_CLIENT, on);  //** Add it to the table
    } else {
        add_service(lio->ess, ESS_RUNNING, ESS_MQ, lio->mqc);  //** It's used by other services
        on = _lc_object_get(ESS_ONGOING_CLIENT);
    }
    add_service(lio->ess, ESS_RUNNING, ESS_ONGOING_CLIENT, on);
    char *host_id = gop_generate_host_id(NULL, NULL, 60, -1);
    add_service(lio->ess, ESS_RUNNING, ESS_ONGOING_HOST_ID, host_id);
    lio->host_id = tbx_stk_strdup(host_id);
    lio->host_id_len = strlen(host_id);

    //** check if we're running as a server
    portal = NULL;
    lio->server_address = tbx_inip_get_string(lio->ifd, section, "server_address", NULL);
    if (lio->server_address) {
        //** Make the Server Portal
        portal = gop_mq_portal_create(lio->mqc, lio->server_address, MQ_CMODE_SERVER);
        add_service(lio->ess, ESS_RUNNING, ESS_SERVER_PORTAL, portal);

        //** And the ongoing stream object
        gop_mq_ongoing_t *ons = gop_mq_ongoing_create(lio->mqc, portal, 30, ONGOING_SERVER, lio->tpc_ongoing);
        add_service(lio->ess, ESS_RUNNING, ESS_ONGOING_SERVER, ons);

        //** This is to handle client stream responses
        gop_mq_command_table_t *ctable = gop_mq_portal_command_table(portal);
        gop_mq_command_set(ctable, MQS_MORE_DATA_KEY, MQS_MORE_DATA_SIZE, ons, gop_mqs_server_more_cb);
    }

    //** Load the notification service
    stype = tbx_inip_get_string(lio->ifd, section, "notify", lio_default_options.notify_section);
    if (strcmp(stype,lio_default_options.notify_section) != 0) check_for_section(lio->ifd, stype, "No Notify Service (notify) found in LIO config!\n");
    lio->notify_section = stype;
    lio->notify = _lc_object_get(stype);
    if (lio->notify == NULL) {  //** Need to load it
        lio->notify = tbx_notify_create(lio->ifd, NULL, lio->notify_section);
        if (lio->notify == NULL) {
            log_printf(1, "Error loading notification service!  section=%s\n", stype);
            fprintf(stderr, "Error loading notification service! section=%s\n", stype);
            fflush(stderr);
            abort();
        }

        _lc_object_put(stype, lio->notify);  //** Add it to the table
    }
    add_service(lio->ess, ESS_RUNNING, ESS_NOTIFY, lio->notify);

    //** Check and see if we need to enable the blacklist
    lio->blacklist_section = tbx_inip_get_string(lio->ifd, section, "blacklist", lio_default_options.blacklist_section);
    if (lio->blacklist_section != NULL) { //** Yup we need to parse and load those params.  They all have defaults so the section's optional
        lio->blacklist = blacklist_load(lio->ifd, lio->blacklist_section, lio->notify);
        add_service(lio->ess, ESS_RUNNING, "blacklist", lio->blacklist);
    }

    //** Load the authentication service
    stype = tbx_inip_get_string(lio->ifd, section, "authn", lio_default_options.authn_section);
    if (strcmp(stype,lio_default_options.authn_section) != 0) check_for_section(lio->ifd, stype, "No AuthN Service (authn) found in LIO config!\n");
    lio->authn_section = stype;
    snprintf(lc_obj, sizeof(lc_obj), "%s:%s", stype, lio->obj_name);
    lio->authn = _lc_object_get(lc_obj);
    if (lio->authn == NULL) {  //** Need to load it
        ctype = tbx_inip_get_string(lio->ifd, stype, "type", AUTHN_TYPE_FAKE);
        authn_create = lio_lookup_service(lio->ess, AUTHN_AVAILABLE, ctype);
        lio->authn = (*authn_create)(lio->ess, lio->ifd, stype);
        if (lio->authn == NULL) {
            log_printf(1, "Error loading Authentication service!  type=%s section=%s\n", ctype, stype);
            fprintf(stderr, "Error loading Authentication service!  type=%s section=%s\n", ctype, stype);
            fflush(stderr);
            abort();
        }
        tbx_free(ctype);

        _lc_object_put(lc_obj, lio->authn);  //** Add it to the table
    }
    add_service(lio->ess, ESS_RUNNING, ESS_AUTHN, lio->authn);

    stype = tbx_inip_get_string(lio->ifd, section, "ds", lio_default_options.ds_section);
    if (strcmp(stype, lio_default_options.ds_section) != 0) check_for_section(lio->ifd, stype, "No primary Data Service (ds) found in LIO config!\n");
    lio->ds_section = stype;
    lio->ds = _lc_object_get(stype);
    if (lio->ds == NULL) {  //** Need to load it
        ctype = tbx_inip_get_string(lio->ifd, stype, "type", DS_TYPE_IBP);
        ds_create = lio_lookup_service(lio->ess, DS_SM_AVAILABLE, ctype);
        lio->ds = (*ds_create)(lio->ess, lio->ifd, stype);
        if (lio->ds == NULL) {
            log_printf(1, "Error loading data service!  type=%s\n", ctype);
            fprintf(stderr, "ERROR loading data service!  type=%s\n", ctype);
            fflush(stderr);
            abort();
        } else {
            add_service(lio->ess, DS_SM_RUNNING, ctype, lio->ds);  //** It's used by the block loader
        }
        tbx_free(ctype);

        _lc_object_put(stype, lio->ds);  //** Add it to the table
    } else {
        add_service(lio->ess, DS_SM_RUNNING, stype, lio->ds);  //** It's used by the block loader
    }
    lio->da = ds_attr_create(lio->ds);

    add_service(lio->ess, ESS_RUNNING, ESS_DS, lio->ds);  //** This is needed by the RS service
    add_service(lio->ess, ESS_RUNNING, ESS_DA, lio->da);  //** This is needed by the RS service

    stype = tbx_inip_get_string(lio->ifd, section, "rs", lio_default_options.rs_section);
    if (strcmp(stype,lio_default_options.rs_section) != 0) check_for_section(lio->ifd, stype, "No Resource Service (rs) found in LIO config!\n");
    lio->rs_section = stype;
    snprintf(lc_obj, sizeof(lc_obj), "%s:%s", stype, lio->obj_name);
    lio->rs = _lc_object_get(lc_obj);
    if (lio->rs == NULL) {  //** Need to load it
        ctype = tbx_inip_get_string(lio->ifd, stype, "type", RS_TYPE_SIMPLE);
        rs_create = lio_lookup_service(lio->ess, RS_SM_AVAILABLE, ctype);
        lio->rs = (*rs_create)(lio->ess, lio->ifd, stype);
        if (lio->rs == NULL) {
            log_printf(1, "Error loading resource service!  type=%s section=%s\n", ctype, stype);
            fprintf(stderr, "Error loading resource service!  type=%s section=%s\n", ctype, stype);
            fflush(stderr);
            abort();
        }
        tbx_free(ctype);

        _lc_object_put(lc_obj, lio->rs);  //** Add it to the table
    }
    add_service(lio->ess, ESS_RUNNING, ESS_RS, lio->rs);

    stype = tbx_inip_get_string(lio->ifd, section, "os", lio_default_options.os_section);
    if (strcmp(stype, lio_default_options.os_section) != 0) check_for_section(lio->ifd, stype, "No Object Service (os) found in LIO config!\n");
    lio->os_section = stype;
    snprintf(lc_obj, sizeof(lc_obj), "%s:%s", stype, lio->obj_name);
    lio->os = _lc_object_get(lc_obj);
    if (lio->os == NULL) {  //** Need to load it
        ctype = tbx_inip_get_string(lio->ifd, stype, "type", OS_TYPE_REMOTE_CLIENT);
        os_create = lio_lookup_service(lio->ess, OS_AVAILABLE, ctype);
        lio->os = (*os_create)(lio->ess, lio->ifd, stype);
        if (lio->os == NULL) {
            log_printf(1, "Error loading object service!  type=%s section=%s\n", ctype, stype);
            fprintf(stderr, "Error loading object service!  type=%s section=%s\n", ctype, stype);
            fflush(stderr);
            abort();
        }
        tbx_free(ctype);

        _lc_object_put(lc_obj, lio->os);  //** Add it to the table
    }
    add_service(lio->ess, ESS_RUNNING, ESS_OS, lio->os);

    //** Launch the server portal if enabled
    if (portal) gop_mq_portal_install(lio->mqc, portal);

    ctype = user;
    if (!user) {
        ctype = tbx_inip_get_string(lio->ifd, section, "user", lio_default_options.creds_user);
    }
    n = (ctype) ? strlen(ctype) : 0;

    cred_args[0] = ctype; cred_args[1] = &n;
    snprintf(buffer, sizeof(buffer), "tuple:%s@%s", (char *)cred_args[0], lio->obj_name);
    tuple = _lc_object_get(buffer);
    if (tuple == NULL) {  //** Need to load it
        lio->creds = authn_cred_init(lio->authn, AUTHN_INIT_DEFAULT, (void **)cred_args);
        if (lio->creds == NULL) {
            log_printf(0, "ERROR: Failed getting creds! creds_user=%s\n", (ctype) ? ctype : "(none)"); tbx_log_flush();
            fprintf(stderr, "ERROR: Failed getting creds! creds_user=%s\n", (ctype) ? ctype : "(none)"); fflush(stderr);
        }
        tbx_type_malloc_clear(tuple, lio_path_tuple_t, 1);
        tuple->creds = lio->creds;
        tuple->lc = lio;
        if (user) {
            snprintf(buffer, sizeof(buffer), "tuple:%s@%s", user, lio->obj_name);
        } else if (tuple->creds) {
            snprintf(buffer, sizeof(buffer), "tuple:%s@%s", an_cred_get_account(tuple->creds, NULL), lio->obj_name);
        }
        lio->creds_name = tbx_stk_strdup(buffer);
        if (lc_tuple) *lc_tuple = tuple;
        _lc_object_put(lio->creds_name, tuple);  //** Add it to the table
    } else {
        lio->creds = tuple->creds;
        lio->creds_name = tbx_stk_strdup(buffer);
    }
    if (cred_args[0] != NULL) tbx_free(cred_args[0]);

    lio->creds_user = (lio->creds) ? tbx_stk_strdup(an_cred_get_account(lio->creds, NULL)) : tbx_stk_strdup("NONE");

    if (_lio_cache == NULL) {
        stype = tbx_inip_get_string(lio->ifd, section, "cache", lio_default_options.cache_section);
        if (strcmp(stype,lio_default_options.cache_section) != 0) check_for_section(lio->ifd, stype, "No Cache section found in LIO config!\n");
        lio->cache_section = tbx_stk_strdup(stype);
        ctype = tbx_inip_get_string(lio->ifd, stype, "type", CACHE_TYPE_AMP);
        cache_create = lio_lookup_service(lio->ess, CACHE_LOAD_AVAILABLE, ctype);
        _lio_cache = (*cache_create)(lio->ess, lio->ifd, stype, lio->da, lio->timeout);
        if (_lio_cache == NULL) {
            log_printf(0, "Error loading cache service!  type=%s\n", ctype);
            fprintf(stderr, "Error loading cache service!  type=%s\n", ctype);
            fflush(stderr);
            abort();
        }
        tbx_free(stype);
        tbx_free(ctype);
    }

    //** This is just used for creating empty exnodes or dup them.
    //** Since it's missing the cache it doesn't get added to the global cache list
    //** and accidentally generate collisions.  Especially useful for mkdir to copy the parent exnode
    lio->ess_nocache = clone_service_manager(lio->ess);

    lio->cache = _lio_cache;
    add_service(lio->ess, ESS_RUNNING, ESS_CACHE, lio->cache);

    //** Table of open files
    lio->open_index = tbx_sl_new_full(10, 0.5, 0, &ex_id_compare, NULL, NULL, NULL);

    assert_result(tbx_apr_pool_create(&(lio->mpool), NULL), APR_SUCCESS);
    apr_thread_mutex_create(&(lio->lock), APR_THREAD_MUTEX_DEFAULT, lio->mpool);
    apr_thread_mutex_create(&(lio->hardlink_remove_lock), APR_THREAD_MUTEX_DEFAULT, lio->mpool);

    //** Make the open/close coordination locks
    lio->open_close_lock_size = tbx_inip_get_integer(lio->ifd, section, "open_close_lock_size", 1000);
    if (lio->open_close_lock_size <= 0) {
        log_printf(0, "ERROR:  Invalid open_close_lock_size! got=%d should be greater than zero!  Adjusting to 1000\n", lio->open_close_lock_size);
        fprintf(stderr, "ERROR:  Invalid open_close_lock_size! got=%d should be greater than zero!  Adjusting to 1000\n", lio->open_close_lock_size);
        lio->open_close_lock_size = 1000;
    }
    tbx_type_malloc_clear(lio->open_close_lock, apr_thread_mutex_t *, lio->open_close_lock_size);
    for (i=0; i<lio->open_close_lock_size; i++) {
        apr_thread_mutex_create(&(lio->open_close_lock[i]), APR_THREAD_MUTEX_DEFAULT, lio->mpool);
    }

    //** Add the recovery log segment if available
    sid = tbx_inip_get_integer(lio->ifd, section, "recovery_segment", -1);
    if (sid > 0) {
        lio_exnode_exchange_t ex;
        ex.type = EX_TEXT;
        ex.text.text = NULL;
        ex.text.fd = lio->ifd;
        seg = load_segment(lio->ess, sid, &ex);
        if (seg) {
            add_service(lio->ess, ESS_RUNNING, "recovery_segment", seg);
        }
    }

    //** Add ourselves to the info handler
    tbx_siginfo_handler_add(SIGUSR1, lio_open_files_info_fn, lio);
    tbx_siginfo_handler_add(SIGUSR1, lio_dump_running_config_fn, lio);
    tbx_siginfo_handler_add(SIGUSR1, lio_monitor_fn, lio);

    //** Last thing is to ceck if the LServer supports tracking inodes
    n = tbx_inip_get_integer(lio->ifd, section, "_check_for_inode_tracking", 1);
    if (n) _check_for_inode_tracking(lio);

    log_printf(1, "END: uri=%s\n", obj_name);

    return(lio);
}


//***************************************************************
// lio_create - Creates a lio configuration according to the config file
//***************************************************************

lio_config_t *lio_create(tbx_inip_file_t *ifd, char *section, char *user, char *obj_name, char *exe_name, int make_monitor)
{
    lio_config_t *lc;

    apr_thread_mutex_lock(_lc_lock);
    lc = lio_create_nl(ifd, section, user, obj_name, exe_name, make_monitor, NULL);
    apr_thread_mutex_unlock(_lc_lock);

    return(lc);
}

//***************************************************************
// lio_print_path_options - Prints the path options to the device
//***************************************************************

void lio_print_path_options(FILE *fd)
{
    fprintf(fd, "    LIO_PATH_OPTIONS: [-rp regex_path | -gp glob_path]  [-ro regex_objext | -go glob_object] [path_1 ... path_N]\n");
    fprintf(fd, "       -rp regex_path  - Regex of path to scan\n");
    fprintf(fd, "       -gp glob_path   - Glob of path to scan\n");
    fprintf(fd, "       -ro regex_obj   - Regex for final object selection.\n");
    fprintf(fd, "       -go glob_obj    - Glob for final object selection.\n");
    fprintf(fd, "       path1 .. pathN  - Glob of paths to target\n");
    fprintf(fd, "\n");
}

//***************************************************************
// lio_print_object_type_options - Prints the object type options to the device
//***************************************************************

void lio_print_object_type_options(FILE *fd, int obj_type_default)
{
    fprintf(fd, "    -t  object_types   - Types of objects to list or traverse. Bitwise OR of:\n");
    fprintf(fd, "                             %d=Files, %d=Directories, %d=symlink, %d=hardlink,\n", OS_OBJECT_FILE_FLAG, OS_OBJECT_DIR_FLAG, OS_OBJECT_SYMLINK_FLAG, OS_OBJECT_HARDLINK_FLAG);
    fprintf(fd, "                             %d=broken link, %d=executable, %d=virtual attribute, %d=Follow symlinks\n", OS_OBJECT_BROKEN_LINK_FLAG, OS_OBJECT_EXEC_FLAG, OS_OBJECT_VIRTUAL_FLAG, OS_OBJECT_FOLLOW_SYMLINK_FLAG);
    fprintf(fd, "                             %d=socket, %d=fifo %d=No broken links %d=No symlinks\n", OS_OBJECT_SOCKET_FLAG, OS_OBJECT_FIFO_FLAG, OS_OBJECT_NO_BROKEN_LINK_FLAG, OS_OBJECT_NO_SYMLINK_FLAG);
    fprintf(fd, "                             Default is %d.\n", obj_type_default);
}

//***************************************************************
// path_options_tuple_check - Quits like lio_option_values_check() if an -rp or -gp path couldn't be resolved
//***************************************************************

static void path_options_tuple_check(lio_path_tuple_t *tuple, const char *path)
{
    if (tuple->is_lio >= 0) return;

    fprintf(stderr, "Unable to parse path: %s\n", path);
    if (lio_gc) lio_shutdown();
    exit(EINVAL);
}

//***************************************************************
// path_options_regex_check - Quits with EINVAL if the option's regex or glob didn't compile.  Going on without it
//    would select everything, like lio_rm removing every object instead of the ones the -ro picks.
//***************************************************************

static void path_options_regex_check(lio_os_regex_table_t *table, const char *option, const char *value)
{
    if (table != NULL) return;

    fprintf(stderr, "Invalid %s %s: %s\n", (option[1] == 'r') ? "regex" : "glob", option, value);
    if (lio_gc) lio_shutdown();
    exit(EINVAL);
}

//***************************************************************
// lio_parse_path_options - Pulls the -rp/-gp path and -ro/-go object regex or glob options out of argv,
//   leaving the other arguments in order.  An -rp or -gp path is resolved into tuple.  Returns 1 if any
//   were found and 0 if not.  Like lio_option_values_check() it's for the command line tools: if an
//   option is missing its value, its path can't be resolved or its regex or glob is invalid, it says so, logs out
//   and quits with EINVAL.
//***************************************************************

int lio_parse_path_options(int *argc, char **argv, int auto_mode, lio_path_tuple_t *tuple, lio_os_regex_table_t **rp, lio_os_regex_table_t **ro)
{
    int nargs, i;

    *rp = NULL;
    *ro = NULL;

    if (*argc == 1) return(0);

    nargs = 1;  //** argv[0] is preserved as the calling name

    i=1;
    do {
        if (strcmp(argv[i], "-rp") == 0) { //** Regex for path
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            *tuple = lio_path_resolve(auto_mode, argv[i]);  //** Pick off the user/host
            path_options_tuple_check(tuple, argv[i]);
            *rp = lio_os_path_regex2table(tuple->path);
            path_options_regex_check(*rp, "-rp", argv[i]);
            i++;
        } else if (strcmp(argv[i], "-ro") == 0) {  //** Regex for object
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            *ro = lio_os_regex2table(argv[i]);
            path_options_regex_check(*ro, "-ro", argv[i]);
            i++;
        } else if (strcmp(argv[i], "-gp") == 0) {  //** Glob for path
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            *tuple = lio_path_resolve(auto_mode, argv[i]);  //** Pick off the user/host
            path_options_tuple_check(tuple, argv[i]);
            *rp = lio_os_path_glob2regex(tuple->path);
            path_options_regex_check(*rp, "-gp", argv[i]);
            i++;
        } else if (strcmp(argv[i], "-go") == 0) {  //** Glob for object
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            *ro = lio_os_path_glob2regex(argv[i]);
            path_options_regex_check(*ro, "-go", argv[i]);
            i++;
        } else {
            if (i!=nargs)argv[nargs] = argv[i];
            nargs++;
            i++;
        }
    } while (i<*argc);

    if (*argc == nargs) return(0);  //** Nothing was processed

    //** Adjust argv to reflect the parsed arguments
    *argc = nargs;

    return(1);
}

//***************************************************************
// lio_init - Initializes LIO for use.  argc and argv are
//    modified by removing LIO common options.
//
//   NOTE: This should be called AFTER any fork() calls because
//         it spawns new threads!
//***************************************************************

//char **t2 = NULL;
int lio_init(int *argc, char ***argvp)
{
    int i, j, k, ll, ll_override, neargs, nargs, auto_mode, ifll, if_mode, print_config, path_is_literal;
    time_t ts;
    FILE *fd;
    tbx_inip_file_t *ifd;
    tbx_stack_t *hints;
    char *name, *info_fname;
    char var[4096];
    char cname[8192];
    char *dummy = NULL;
    char *env;
    char **eargv;
    char **argv;
    char *out_override = NULL;
    char *cfg_name = NULL;
    char *config = NULL;
    char *remote_config = NULL;
    char *section_name = "lio";
    char *userid = NULL;
    char *hints_string = NULL;
    char *home;
    char *obj_name;
    char buffer[4096];
    char text[4096];

    if(NULL != lio_gc && lio_gc->ref_cnt > 0) {
        // lio_gc is a global singleton, if it is already initialized don't initialize again. (Note this implementation is not entirely immune to race conditions)
        lio_gc->ref_cnt++;
        return 0;
    }

    argv = *argvp;

    //** This is a dummy routine to trigger loading the TBX constructor in case we are using a static library
    tbx_construct_fn_static();

    init_misc_stats();  //** Initialize the misc stats structure

    //** Setup the info signal handler.  We'll reset the name after we've got a lio_gc
    tbx_siginfo_install(NULL, SIGUSR1);
    gop_init_opque_system();  //** Initialize GOP.  This needs to be done after any fork() calls
    exnode_system_init();

    tbx_set_log_level(-1);     //** Disables log output
    tbx_log_open("stderr", 0); //** But if it's changed via an opt let's have a place to put the output

    //** Create the lio object container
    tbx_apr_pool_create(&_lc_mpool, NULL);
    apr_thread_mutex_create(&_lc_lock, APR_THREAD_MUTEX_DEFAULT, _lc_mpool);
    _lc_object_list = tbx_list_create(0, &tbx_list_string_compare, NULL, tbx_list_no_key_free, tbx_list_no_data_free);
    apr_thread_mutex_create(&_shutdown_hook_lock, APR_THREAD_MUTEX_DEFAULT, _lc_mpool);
    _shutdown_hooks = tbx_stack_new();

    //** Grab the exe name
    //** Determine the preferred environment variable based on the calling name to use for the args
    lio_os_path_split(argv[0], &dummy, &name);
    _lio_exe_name = name;
    if (dummy != NULL) tbx_free(dummy);
    j = strncmp(name, "lio_", 4) == 0 ? 4 : 0;
    i = 0;
    memcpy(var, "LIO_OPTIONS_", 12);
    k = 12;
    while ((name[j+i] != 0) && (i<3900)) {
        // FIXME: Bad for UTF-8
        var[k+i] = toupper(name[j+i]);
        i++;
    }
    var[k+i] = 0;

    env = getenv(var); //** Get the exe based options if available
    if (env == NULL) env = getenv("LIO_OPTIONS");  //** If not get the global default
    if (env != NULL) {  //** Got args so prepend them to the front of the list
        env = tbx_stk_strdup(env);  //** Don't want to mess up the actual env variable
        eargv = NULL;
        tbx_stk_string2args(env, &neargs, &eargv);

        if (neargs > 0) {
            ll = *argc + neargs;
            tbx_type_malloc_clear(_lio_env_argv, char *, ll);
            _lio_env_argv[0] = argv[0];
            memcpy(&(_lio_env_argv[1]), eargv, sizeof(char *)*neargs);
            if (*argc > 1) memcpy(&(_lio_env_argv[neargs+1]), &(argv[1]), sizeof(char *)*(*argc - 1));
            argv = _lio_env_argv;
            *argvp = _lio_env_argv;
            *argc = ll;
            _lio_env_args = env;  //** The arguments point into it so it's kept until lio_shutdown()
        } else {
            tbx_free(env);
        }
        if (eargv) tbx_free(eargv);
    }

    tbx_type_malloc_clear(myargv, char *, *argc);

    //** Parse any arguments
    nargs = 1;  //** argv[0] is preserved as the calling name
    myargv[0] = argv[0];
    i=1;
    print_config = 0;
    ll_override = -100;
    ifll = 0;
    if_mode = INFO_HEADER_NONE;
    info_fname = NULL;
    auto_mode = -1;
    path_is_literal = 0;

    //** Load the hints if we have any
    hints = tbx_stack_new();
    tbx_inip_hint_options_parse(hints, argv, argc);

    if (*argc < 2) goto no_args;  //** Nothing to parse

    do {
        if (strcmp(argv[i], "-d") == 0) { //** Enable debugging
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            ll_override = atoi(argv[i]);
            tbx_set_log_level(ll_override);
            i++;
        } else if (strcmp(argv[i], "-u") == 0) { //** Default UserID/Account
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            userid = tbx_stk_strdup(argv[i]);
            i++;
        } else if (strcmp(argv[i], "-log") == 0) { //** Override log file output
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            out_override = argv[i];
            i++;
        } else if (strcmp(argv[i], "-no-auto-lfs") == 0) { //** Regex for path
            i++;
            auto_mode = 0;
        } else if (strcmp(argv[i], "-np") == 0) { //** Parallel task count
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            lio_parallel_task_count = lio_np_value_check(argv[i]);
            i++;
        } else if (strcmp(argv[i], "-i") == 0) { //** Info level w/o header
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            ifll = atoi(argv[i]);
            i++;
            if_mode = INFO_HEADER_NONE;
        } else if (strcmp(argv[i], "-it") == 0) { //** Info level w thread header
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            ifll = atoi(argv[i]);
            i++;
            if_mode = INFO_HEADER_THREAD;
        } else if (strcmp(argv[i], "-if") == 0) { //** Info level w full header
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            ifll = atoi(argv[i]);
            i++;
            if_mode = INFO_HEADER_FULL;
        } else if (strcmp(argv[i], "-ilog") == 0) { //** Override Info log file output
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            info_fname = argv[i];
            i++;
        } else if (strcmp(argv[i], "-c") == 0) { //** Load a config file from either a remote or local source
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            cfg_name = argv[i];
            i++;
        } else if (strcmp(argv[i], "-lc") == 0) { //** Default LIO config section
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            section_name = argv[i];
            i++;
        } else if (strcmp(argv[i], "--path-literals") == 0) { //** All paths are assumed to be fixed literal strings
            i++;
            path_is_literal = 1;
        } else if (strcmp(argv[i], "--print-config") == 0) { //** Print the parsed config file
            i++;
            print_config |= 1;
        } else if (strcmp(argv[i], "--print-config-with-subs") == 0) { //** Print the parsed config file
            i++;
            print_config |= 2;
        } else if (strcmp(argv[i], "--print-running-config") == 0) { //** Print the running config
            i++;
            print_config |= 4;
        } else if (strcmp(argv[i], "--monitor_fname") == 0) { //** Override the monitor file name
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            _monitoring_fname = argv[i];
            i++;
        } else if (strcmp(argv[i], "--monitor_state") == 0) { //** Override the monitor state
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            _monitoring_state = atoi(argv[i]);
            i++;
        } else if (strcmp(argv[i], "--fcreds") == 0) { //** File to use for getting creds
            lio_option_values_check(*argc, argv, i, 1);
            i++;
            setenv(LIO_ENV_KEY_FILE, argv[i], 1);
            i++;
        } else {
            myargv[nargs] = argv[i];
            nargs++;
            i++;
        }
    } while (i<*argc);

no_args:

    //** Make the info logging device
    if (info_fname != NULL) { //** User didn't specify anything
        if (strcmp(info_fname, "stdout") == 0) {
            fd = stdout;
        } else if (strcmp(info_fname, "stderr") == 0) {
            fd = stderr;
        } else {
            fd = tbx_io_fopen(info_fname, "w+");
        }
        if (fd != NULL) _lio_ifd = fd;
    }

    if (_lio_ifd == NULL) _lio_ifd = stdout;

    lio_ifd = tbx_info_create(_lio_ifd, if_mode, ifll);

    //** Adjust argv to reflect the parsed arguments
    *argvp = myargv;
    *argc = nargs;

    if (!cfg_name) { //** Nothing explicitly passed in so try and use a default
        if (lio_os_local_filetype("default") & OS_OBJECT_FILE_FLAG) {  //** Local remote config
            cfg_name = "file://default";
        } else if (lio_os_local_filetype("lio.cfg") & OS_OBJECT_FILE_FLAG) {  //** Local INI file
            cfg_name = "ini://lio.cfg";
        } else {
            home = getenv("HOME");
            snprintf(var, sizeof(var), "%s/.lio/default", home);
            snprintf(buffer, sizeof(buffer), "%s/.lio/lio.cfg", home);
            if (lio_os_local_filetype(var) & OS_OBJECT_FILE_FLAG) {  //* $HOME default
                snprintf(cname, sizeof(cname), "file://%s", var);
                cfg_name = cname;
            } else if (lio_os_local_filetype(buffer) & OS_OBJECT_FILE_FLAG) {  //* $HOME INI file
                snprintf(cname, sizeof(cname), "ini://%s", buffer);
                cfg_name = cname;
            } else if (lio_os_local_filetype("/etc/lio/default") & OS_OBJECT_FILE_FLAG) {
                cfg_name = "file:///etc/lio/default";
            } else if (lio_os_local_filetype("/etc/lio/lio.cfg") & OS_OBJECT_FILE_FLAG) {
                cfg_name = "file:///etc/lio/lio.cfg";
            }
        }

        if (!cfg_name) {
            printf("Missing config file!\n");
            exit(1);
        }
    }

    if (strncasecmp(cfg_name, "file://", 7) == 0) { //** Load the default and see what we have
        fd = tbx_io_fopen(cfg_name+7, "r");
        if (!fd) {
            printf("Failed to open config file: %s  errno=%d\n", cfg_name+7, errno);
            exit(1);
        }
        if (!fgets(text, sizeof(text), fd)) {
            printf("No data in config file: %s  errno=%d\n", cfg_name, errno);
            exit(1);
        }
        tbx_io_fclose(fd);

        i = strlen(text);
        if (i == 0) {
            printf("No data in config file: %s\n", cfg_name);
            exit(1);
        }
        if (text[i-1] == '\n') text[i-1] = '\0';
        if (strncasecmp(text, "file://", 7) == 0) { //** Can't recursively load files
            printf("Config file must contain either a ini:// or lstore:// URI!\n");
            printf("Loaded from file %s\n", cfg_name);
            printf("Text: %s\n", text);
            exit(1);
        }
        cfg_name = text;
    }

    //** See what we load for default
    if ((strncasecmp(cfg_name, "ini://", 6) == 0) || (cfg_name[0] == '/')) { //** It's a local file to load
        ifd = (cfg_name[0] == '/') ? tbx_inip_file_read(cfg_name, 0) : tbx_inip_file_read(cfg_name+6, 0);
        i = 9 + strlen(LIO_MQ_NAME_DEFAULT) + 1 + 1 + 6 + 1 + 5 + 1 + strlen(section_name) + 1;
        tbx_type_malloc(obj_name, char, i);
        snprintf(obj_name, i, "lstore://%s|%s:%d:%s:%s", LIO_MQ_NAME_DEFAULT, "", 6711, "LOCAL", section_name);
    } else {            //** Try and load a remote config
        ts = 0;
        if (rc_client_get_config(NULL, NULL, cfg_name, NULL, &config, &hints_string, &obj_name, &userid, &ts) == 0) {
            ifd = tbx_inip_string_read_with_hints_string(config, hints_string, 1);
            tbx_free(config);
            if (hints_string) tbx_free(hints_string);
        } else {
            printf("Failed loading config: %s\n", cfg_name);
            exit(1);
        }
    }

    if (ifd == NULL) {
        printf("Failed to parse INI file! config=%s\n", cfg_name);
        exit(1);
    }

    tbx_inip_hint_list_apply(ifd, hints);  //** Apply the hints
    tbx_inip_hint_list_destroy(hints);     //** and cleanup

    if (print_config & 1) {
        char *cfg_dump = tbx_inip_serialize(ifd);
        fprintf(stdout, "------------------- Dumping input LStore configuration file -------------------\n");
        fprintf(stdout, "Config string: %s   Section: %s\n", cfg_name, section_name);
        fprintf(stdout, "-------------------------------------------------------------------------------\n\n");
        fprintf(stdout, "%s", cfg_dump);
        fprintf(stdout, "-------------------------------------------------------------------------------\n\n");
        if (cfg_dump) tbx_free(cfg_dump);
    }

    tbx_inip_apply_params(ifd);

    if (print_config & 2) {
        char *cfg_dump = tbx_inip_serialize(ifd);
        fprintf(stdout, "------------------- Dumping input LStore configuration file after substitutions -------------------\n");
        fprintf(stdout, "Config string: %s   Section: %s\n", cfg_name, section_name);
        fprintf(stdout, "-------------------------------------------------------------------------------\n\n");
        fprintf(stdout, "%s", cfg_dump);
        fprintf(stdout, "-------------------------------------------------------------------------------\n\n");
        if (cfg_dump) tbx_free(cfg_dump);
    }

    tbx_mlog_load(ifd, out_override, ll_override);
    lio_gc = lio_create(ifd, section_name, userid, obj_name, name, 1);

    if (!lio_gc) {
        log_printf(-1, "Failed to create lio context.\n");
        return 1;
    }

    tbx_notify_handle = lio_gc->notify;   //** Set the global handle for notifications
    if (os_notify_handle == NULL) os_notify_handle = tbx_notify_handle;

    if (path_is_literal) lio_gc->path_is_literal = path_is_literal;  //** See if the user specified literal paths

    if (print_config & 4) {
        fprintf(stdout, "--------------------- Dumping running LStore configuration --------------------\n");
        lio_print_running_config(stdout, lio_gc);
        fprintf(stdout, "-------------------------------------------------------------------------------\n\n");
    }

    lio_gc->ref_cnt = 1;

    if (obj_name) tbx_free(obj_name);

    if (auto_mode != -1) lio_gc->auto_translate = auto_mode;

    lio_find_lfs_mounts();  //** Make the global mount prefix table

    //** Get the Work Que started
    i = tbx_inip_get_integer(lio_gc->ifd, section_name, "wq_n", 5);
    lio_wq_startup(i);

    //** Get the LUN retry size and set it up
    i = tbx_inip_get_integer(lio_gc->ifd, section_name, "lun_retry_max_size", 250);
    lun_global_state_create(i);

    //** See if we run a remote config server
    remote_config = tbx_inip_get_string(lio_gc->ifd, section_name, "remote_config", NULL);
    lio_gc->rc_section = remote_config;
    if (remote_config) {
        if (strcmp(remote_config, "standalone") != 0) {   //** Skip it if running in standalone mode
            rc_server_install(lio_gc, remote_config);
        }
    }

    //** Install the signal handler hook to get info
    dummy = tbx_inip_get_string(lio_gc->ifd, section_name, "info_fname", "/tmp/lio_info.txt");
    tbx_siginfo_install(dummy, SIGUSR1);

    //** Install the handler to release memory
    tbx_siginfo_install(NULL, SIGUSR2);
    tbx_siginfo_handler_add(SIGUSR2, memory_release_fn, NULL);
    _tcfree = (tcfree_t *)dlsym(RTLD_DEFAULT, "MallocExtension_ReleaseFreeMemory");

    log_printf(1, "INIT completed\n");

    //** Let any processes that are waiting for the initial startup to complete know so they can contine
    apr_thread_mutex_lock(lio_gc->lock);
    lio_gc->init_complete = 1;
    apr_thread_mutex_unlock(lio_gc->lock);

    return(0);
}

//***************************************************************
//  lio_shutdown - Shuts down the LIO system
//***************************************************************

//***************************************************************
// lio_shutdown_hook_add - Adds a routine run at the start of lio_shutdown(), before anything
//     is torn down.  It's for stopping background work that uses lio_gc.
//***************************************************************

void lio_shutdown_hook_add(lio_shutdown_hook_fn_t fn, void *arg)
{
    lio_shutdown_hook_t *h;

    if (_shutdown_hook_lock == NULL) return;  //** No lio_init() so no lio_shutdown() to run it
    tbx_type_malloc(h, lio_shutdown_hook_t, 1);
    h->fn = fn;
    h->arg = arg;
    apr_thread_mutex_lock(_shutdown_hook_lock);
    tbx_stack_push(_shutdown_hooks, h);
    apr_thread_mutex_unlock(_shutdown_hook_lock);
}

//***************************************************************
// lio_shutdown_hook_remove - Removes a shutdown hook
//***************************************************************

void lio_shutdown_hook_remove(lio_shutdown_hook_fn_t fn, void *arg)
{
    lio_shutdown_hook_t *h;

    if (_shutdown_hook_lock == NULL) return;
    apr_thread_mutex_lock(_shutdown_hook_lock);
    tbx_stack_move_to_top(_shutdown_hooks);
    while ((h = tbx_stack_get_current_data(_shutdown_hooks)) != NULL) {
        if ((h->fn == fn) && (h->arg == arg)) {
            tbx_stack_delete_current(_shutdown_hooks, 0, 1);
            break;
        }
        tbx_stack_move_down(_shutdown_hooks);
    }
    apr_thread_mutex_unlock(_shutdown_hook_lock);
}

//***************************************************************
// _lio_release_leftovers - Cleans up what the paths that were never released still hold so lio_gc can be destroyed.
//     Their credential tuples for other accounts hold references on their contexts, which keeps lio_destroy() from
//     destroying them, and the contexts made for paths keep running, like the shared ongoing client's heartbeat,
//     after the GOP and cache they use are gone.  So the tuples for other accounts and their creds are destroyed,
//     then the contexts made for paths, and the references left on lio_gc and its tuple are dropped.
//***************************************************************

static void _lio_release_leftovers()
{
    tbx_list_iter_t it;
    lc_object_container_t *lcc;
    lio_path_tuple_t *tuple;
    lio_config_t *lc, *lc2;
    tbx_stack_t *stack;
    char *key;
    void *obj;

    stack = tbx_stack_new();
    apr_thread_mutex_lock(_lc_lock);

    //** The tuples for other accounts.  Each holds a reference on its context
    it = tbx_list_iter_search(_lc_object_list, "tuple:", 0);
    while ((tbx_list_next(&it, (tbx_list_key_t **)&key, (tbx_list_data_t **)&lcc)) == 0) {
        if (strncmp(lcc->key, "tuple:", 6) != 0) break;  //** No more tuples
        tuple = lcc->object;
        if (tuple->path == _anon_tuple_path) tbx_stack_push(stack, lcc);
    }
    while ((lcc = tbx_stack_pop(stack)) != NULL) {
        tuple = lcc->object;
        lc = tuple->lc;
        log_printf(1, "Unreleased path tuple=%s count=%d\n", lcc->key, lcc->count);
        lcc->count = 1;
        _lc_object_destroy_ptr(lcc->key, &obj);
        an_cred_destroy(tuple->creds);
        tbx_free(tuple);
        if (_lc_object_destroy_ptr(lc->obj_name, (void **)&lc2) == 0) {
            if (lc2) lio_destroy_nl(lc2);
        }
    }

    //** Then the contexts made for paths that are still left.  Their own tuples go with them
    it = tbx_list_iter_search(_lc_object_list, "lstore://", 0);
    while ((tbx_list_next(&it, (tbx_list_key_t **)&key, (tbx_list_data_t **)&lcc)) == 0) {
        if (strncmp(lcc->key, "lstore://", 9) != 0) break;  //** No more LCs
        if (lcc->object != lio_gc) tbx_stack_push(stack, lcc);
    }
    while ((lcc = tbx_stack_pop(stack)) != NULL) {
        lc = lcc->object;
        log_printf(1, "Unreleased context=%s count=%d\n", lcc->key, lcc->count);
        lcc->count = 1;
        lcc = tbx_list_search(_lc_object_list, lc->creds_name);
        if (lcc) lcc->count = 1;
        lio_destroy_nl(lc);
    }

    //** And what's left on lio_gc and its own tuple from paths using it
    lcc = tbx_list_search(_lc_object_list, lio_gc->obj_name);
    if (lcc) lcc->count = 1;
    lcc = tbx_list_search(_lc_object_list, lio_gc->creds_name);
    if (lcc) lcc->count = 1;

    apr_thread_mutex_unlock(_lc_lock);
    tbx_stack_free(stack, 0);
}

//***************************************************************

int lio_shutdown()
{
    log_printf(1, "SHUTDOWN started\n");

    if (lio_gc == NULL) return(0);  //** Never initialized or already shut down
    lio_gc->ref_cnt--;
    if (lio_gc->ref_cnt > 0) {
        return 0;
    }

    //** lio_gc's state dump prints the remote config and LUN state destroyed below, before lio_destroy() gets
    //** to removing the handlers, so do it now.  The remove waits for a dump that's running to finish.
    tbx_siginfo_handler_remove(SIGUSR1, lio_open_files_info_fn, lio_gc);
    tbx_siginfo_handler_remove(SIGUSR1, lio_dump_running_config_fn, lio_gc);
    tbx_siginfo_handler_remove(SIGUSR1, lio_monitor_fn, lio_gc);

    //** Stop any background work using lio_gc before we start tearing it down
    lio_shutdown_hook_t *h;
    apr_thread_mutex_lock(_shutdown_hook_lock);
    tbx_stack_move_to_top(_shutdown_hooks);
    while ((h = tbx_stack_get_current_data(_shutdown_hooks)) != NULL) {
        h->fn(h->arg);
        tbx_stack_move_down(_shutdown_hooks);
    }
    apr_thread_mutex_unlock(_shutdown_hook_lock);

    _lio_release_leftovers();  //** So lio_destroy() below can destroy lio_gc

    rc_server_destroy();
    if (lio_gc->rc_section) tbx_free(lio_gc->rc_section);

    lio_wq_shutdown();

    //** The cache's flush thread uses the thread pools and data service lio_destroy() frees, so it's stopped now.  It
    //** flushes what's dirty on its way out, even in files left open, but those are never closed so their exnode and size
    //** aren't updated.  The cache itself goes after since lio_destroy() destroys the recovery segment, whose cache
    //** segments are still attached to it.  That segment's only a template that's cloned for each file so it never has
    //** any data to flush.
    if (_lio_cache) cache_stop(_lio_cache);
    lun_global_state_destroy();

    lio_destroy(lio_gc);
    lio_gc = NULL;  //** Reset the global to NULL so it's not accidentally reused.

    cache_destroy(_lio_cache);
    _lio_cache = NULL;

    exnode_system_destroy();

    gop_shutdown();

    tbx_info_destroy(lio_ifd);
    lio_ifd = NULL;
    if (_lio_exe_name) tbx_free(_lio_exe_name);
    _lio_exe_name = NULL;
    if (myargv != NULL) tbx_free(myargv);
    myargv = NULL;
    if (_lio_env_argv != NULL) tbx_free(_lio_env_argv);
    _lio_env_argv = NULL;
    if (_lio_env_args != NULL) tbx_free(_lio_env_args);
    _lio_env_args = NULL;

    tbx_list_destroy(_lc_object_list);

    apr_thread_mutex_destroy(_lc_lock);
    apr_thread_mutex_destroy(_shutdown_hook_lock);
    tbx_stack_free(_shutdown_hooks, 1);  //** The services remove theirs when destroyed so this should be empty
    tbx_apr_pool_destroy(_lc_mpool);
    _lc_mpool = NULL;
    _lc_lock  = NULL;
    _shutdown_hook_lock = NULL;
    _shutdown_hooks = NULL;

    lio_find_lfs_mounts_free();

    tbx_siginfo_shutdown();

    return(0);
}

