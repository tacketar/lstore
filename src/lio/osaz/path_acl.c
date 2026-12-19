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
// Path ACL AuthN service
//***********************************************************************

#define _log_module_index 186

#include <errno.h>
#include <stdlib.h>
#include <lio/os.h>
#include <tbx/apr_wrapper.h>
#include <tbx/append_printf.h>
#include <tbx/assert_result.h>
#include <tbx/iniparse.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
#include <tbx/varint.h>
#include "authn.h"
#include "lio.h"
#include "ex3/system.h"
#include "service_manager.h"
#include <lio/path_acl.h>  //** This is the generic routines
#include "path_acl.h"  //** This is me


typedef struct {
    int override_mode;
    int n_override;
    int perms_slot;
    int posix_slot;
    int nfs4_slot;
    int n_start;
    char *attrs[3];
} override_t;

typedef struct {
    path_acl_context_t *pa;
    apr_pool_t *mpool;
    apr_thread_mutex_t *lock;
    apr_thread_cond_t *cond;
    apr_thread_t *check_thread;
    gop_mq_context_t *mqc;
    lio_config_t *lc;
    char *pa_file;
    char *lfs_tmp_prefix;
    char *section;
    char *acl_ns;
    override_t override;
    int check_interval;
    int nfs4_enable;
    int shutdown;
    int started;    //** Set once the override settings have been used to pick the attributes
    time_t modify_time;
} osaz_pacl_t;

//*************************************************************************
// os2pacl_mode - Conversts the OS mode to Path ACL versions
//*************************************************************************

int os2pacl_mode(int os_mode)
{
    int pacl_mode;

    pacl_mode = (((OS_MODE_READ_IMMEDIATE|OS_MODE_READ_BLOCKING) & os_mode) > 0) ? PACL_MODE_READ : 0;
    if (((OS_MODE_WRITE_IMMEDIATE|OS_MODE_WRITE_BLOCKING) & os_mode) > 0) pacl_mode |= PACL_MODE_WRITE;

    return(pacl_mode);
}

//*************************************************************************
// _get_perms - Parses the perms attribute.  If there isn't one, or it isn't valid, they come from the PACL.
//    NOTE: Should be protected by the lock
//*************************************************************************

int _get_perms(lio_os_authz_t *osa, const char *fname, int ftype, unsigned char *val, int v_size, uid_t *uid, gid_t *gid, mode_t *mode)
{
    osaz_pacl_t *osaz = osa->priv;
    int n;
    gid_t g;
    uid_t u;
    mode_t m;
    int override_mode;
    void *data;
    char text[64];

    n = 0;
    if (v_size > 0) {  //** Parse the string
        n = (v_size < (int)sizeof(text)) ? v_size : (int)sizeof(text)-1;
        memcpy(text, val, n);
        text[n] = '\0';
        n = sscanf(text, "%u:%u:o%o", &u, &g, &m);
        if (n != 3) log_printf(0, "ERROR: The perms attribute isn't valid so using the path ACL's. fname=%s\n", fname);
    }

    if (n != 3) { //** No attribute so get it from the PACL.  If it doesn't have one what's passed in is left as is
        m = (mode) ? *mode : 0;
        u = (uid) ? *uid : 0;
        g = (gid) ? *gid : 0;
        pacl_lfs_get_acl(osaz->pa, (char *)fname, ftype, &data, &n, &u, &g, &m, 0, &override_mode);
        if (uid) *uid = u;
        if (gid) *gid = g;
        if (mode) *mode = m;
        return(0);
    }

    if (uid) *uid = u;
    if (gid) *gid = g;
    if (mode) *mode = (*mode & S_IFMT) ? ((*mode & S_IFMT) | (m & ~S_IFMT)) : m;  //** What type of object it is doesn't change

    return(0);
}

//*************************************************************************
// _store_perms - Stores the perms attribute in a buffer
//   The buffer should be 64 bytes or more
//*************************************************************************

int _store_perms(lio_os_authz_t *osa, const char *fname, int ftype, unsigned char *val, uid_t uid, gid_t gid, mode_t mode)
{
    int n;

    //** Store it as a string for simplicity
    n = sprintf((char *)val, "%u:%u:o%o", uid, gid, mode);
    return(n+1);
}

//*************************************************************************
// osaz_pacl_exnode_ro_filter - Filters the write and manage caps from
//    an exnode to enforce read only access.  The lines with them are dropped
//*************************************************************************

void osaz_pacl_exnode_ro_filter(lio_os_authz_t *osa, char *key, int mode, void *v_in, int len_in, void **v_out, int *len_out)
{
    int n, k;
    char *ex, *curr, *end, *nl;

    if (len_in <= 0) {
        *len_out = 0;
        *v_out = NULL;
        return;
    }

    tbx_type_malloc(ex, char, len_in+1);

    n = 0;
    curr = v_in;
    end = curr + len_in;
    while (curr < end) {
        nl = memchr(curr, '\n', end - curr);
        k = (nl) ? nl - curr + 1 : end - curr;  //** The last line may not have a newline
        if ((memmem(curr, k, "manage_cap", 10) == NULL) && (memmem(curr, k, "write_cap", 9) == NULL)) {
            memcpy(ex + n, curr, k);
            n += k;
        }
        curr += k;
    }

    ex[n] = '\0';
    *v_out = ex;
    *len_out = n;
}

//*************************************************************************
// osaz_pacl_ug_hint_init - Initializes a hint
//*************************************************************************

void osaz_pacl_ug_hint_init(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug)
{
    osaz_pacl_t *osaz = osa->priv;

    apr_thread_mutex_lock(osaz->lock);
    pacl_ug_hint_init(osaz->pa, ug);
    apr_thread_mutex_unlock(osaz->lock);
}

//*************************************************************************
// osaz_pacl_ug_hint_free - Frees any internal structures from the hint
//*************************************************************************

void osaz_pacl_ug_hint_free(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug)
{
    osaz_pacl_t *osaz = osa->priv;

    apr_thread_mutex_lock(osaz->lock);
    pacl_ug_hint_free(osaz->pa, ug);
    apr_thread_mutex_unlock(osaz->lock);
}

//*************************************************************************
// osaz_pacl_ug_hint_release - Releases the hint
//*************************************************************************

void osaz_pacl_ug_hint_release(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug)
{
    osaz_pacl_t *osaz = osa->priv;

    apr_thread_mutex_lock(osaz->lock);
    pacl_ug_hint_release(osaz->pa, ug);
    apr_thread_mutex_unlock(osaz->lock);
}

//*************************************************************************
// osaz_pacl_ug_hint_set - Sets a hint
//*************************************************************************

void osaz_pacl_ug_hint_set(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug)
{
    osaz_pacl_t *osaz = osa->priv;

    apr_thread_mutex_lock(osaz->lock);
    pacl_ug_hint_set(osaz->pa, ug);
    apr_thread_mutex_unlock(osaz->lock);
}

//*************************************************************************
// osaz_pacl_ug_hint_set - Sets a hint
//*************************************************************************

int osaz_pacl_ug_hint_get(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug)
{
    osaz_pacl_t *osaz = osa->priv;
    int n;

    apr_thread_mutex_lock(osaz->lock);
    n = pacl_ug_hint_get(osaz->pa, ug);
    apr_thread_mutex_unlock(osaz->lock);
    return(n);
}

//*************************************************************************
// osaz_pacl_perms_attr - Returns the perms attr for the fname or NULL if it doesn't use one.  If fname is NULL it's
//     the attribute used by any path that does
//*************************************************************************

char *osaz_pacl_perms_attr(lio_os_authz_t *osa, const char *fname)
{
    osaz_pacl_t *osaz = osa->priv;
    int override_mode;
    mode_t pacl_mode = 0;

    if ((osaz->override.override_mode & PACL_MODE_PERMS) == 0) return(NULL);  //** We may have this option disabled

    if (fname == NULL) return(osaz->override.attrs[osaz->override.perms_slot]);

    //** Fetch the prefix ACL's override_mode. We don't care about anything else
    apr_thread_mutex_lock(osaz->lock);
    pacl_lfs_get_acl(osaz->pa, (char *)fname, OS_OBJECT_FILE_FLAG, NULL, NULL, NULL, NULL, &pacl_mode, 0, &override_mode);
    apr_thread_mutex_unlock(osaz->lock);

    //** See if there is anything to do
    if ((override_mode & PACL_MODE_PERMS) == 0) return(NULL);

    return(osaz->override.attrs[osaz->override.perms_slot]);
}

//*************************************************************************
// osaz_pacl_perms_encode - Encodes the perms into the given buffer
//*************************************************************************

int osaz_pacl_perms_encode(lio_os_authz_t *osa, const char *fname, int ftype, char *val, int v_size, uid_t uid, gid_t gid, mode_t mode)
{
    return(_store_perms(osa, fname, ftype, (unsigned char *)val, uid, gid, mode));
}

//*************************************************************************
// osaz_pacl_perms_dencode - Decodes the perms from the buffer
//*************************************************************************

int osaz_pacl_perms_decode(lio_os_authz_t *osa, const char *fname, int ftype, char *val, int v_size, uid_t *uid, gid_t *gid, mode_t *mode)
{
    osaz_pacl_t *osaz = osa->priv;
    int err;

    apr_thread_mutex_lock(osaz->lock);
    err = _get_perms(osa, fname, ftype, (unsigned char *)val, v_size, uid, gid, mode);
    apr_thread_mutex_unlock(osaz->lock);
    return(err);
}

//*************************************************************************
// osaz_pacl_print_running_config - Dumps the running config
//*************************************************************************

void osaz_pacl_print_running_config(lio_os_authz_t *osa, FILE *fd, int print_section_heading)
{
    osaz_pacl_t *osaz = osa->priv;

    if (print_section_heading) fprintf(fd, "[%s]\n", osaz->section);
    fprintf(fd, "type=%s\n", OSAZ_TYPE_PATH_ACL);
    if (osaz->acl_ns) {
        fprintf(fd, "acl_namespace = %s  # Global override mode: %d from the path_acl settings\n", osaz->acl_ns, osaz->override.override_mode);
    } else {
        fprintf(fd, "# acl_namespace  to override Path ACL settings is disabled\n");
    }
    fprintf(fd, "file=%s\n", osaz->pa_file);
    if (osaz->lfs_tmp_prefix) {
        fprintf(fd, "lfs_temp=%s  # Used when generating LFS POSIX and NFSv4 ACLs\n", osaz->lfs_tmp_prefix);
    } else {
        fprintf(fd, "# lfs_temp=NULL  # LFS POSIX ACL mode is disabled\n");
    }
    fprintf(fd, "enable_nfs4=%d\n", osaz->nfs4_enable);
    fprintf(fd, "check_interval=%d\n", osaz->check_interval);
    fprintf(fd, "\n");

    apr_thread_mutex_lock(osaz->lock);
    pacl_print_running_config(osaz->pa, fd);
    apr_thread_mutex_unlock(osaz->lock);
}

//*************************************************************************
// osaz_pacl_can_access - checks if the ID is allowed to access the file/dir
//*************************************************************************

int osaz_pacl_can_access(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug, const char *path, int mode, int *acl)
{
    osaz_pacl_t *osaz = osa->priv;
    int can_access, pacl_mode;

    if (!path) return(0);

    pacl_mode = os2pacl_mode(mode);

    apr_thread_mutex_lock(osaz->lock);
    if (ug) {
        can_access = pacl_can_access_hint(osaz->pa, (char *)path, pacl_mode, ug, acl);
        log_printf(10, "fname=%s ug->valid_guids=%d n_gid=%d gid[0]=%d uid=%d pacl_mode=%d mode=%d can_access=%d\n", path, ug->valid_guids, ug->n_gid, ug->gid[0], ug->uid, pacl_mode, mode, can_access);
    } else {
        can_access = pacl_can_access_account(osaz->pa, (char *)path, (char *)an_cred_get_id(c, NULL), pacl_mode, acl);
        log_printf(10, "fname=%s pacl_mode=%d mode=%d can_access=%d\n", path, pacl_mode, mode, can_access);
    }
    apr_thread_mutex_unlock(osaz->lock);

    return(can_access);
}

//***********************************************************************

int osaz_pacl_object_create_remove(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug, const char *path)
{
    int acl;

    return((osaz_pacl_can_access(osa, c, ug, path, PACL_MODE_WRITE, &acl) == 2) ? 1 : 0);
}

//***********************************************************************

int osaz_pacl_object_access(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug, const char *path, int mode)
{
    int acl;
    return(osaz_pacl_can_access(osa, c, ug, path, mode, &acl));
}

//***********************************************************************

int osaz_pacl_attr_create_remove(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug, const char *path, const char *key)
{
    int acl;
    return((osaz_pacl_can_access(osa, c, ug, path, PACL_MODE_WRITE, &acl) == 2) ? 1 : 0);
}

//***********************************************************************
// osaz_pacl_get_acl - Returns the requested ACL.  If the path's rule allows it the attributes from
//     osaz_pacl_ns_acl_add(), in val and v_size, are used instead of what's made from the rule.
//     val can be NULL if there aren't any.
//     NOTE:  use_instead for doing redirects is NOT implemeted!!!!!!
//***********************************************************************

int osaz_pacl_get_acl(lio_os_authz_t *osa, lio_creds_t *c, char **val, int *v_size, const char *path, int lio_ftype, char *value, size_t size, uid_t *uid, gid_t *gid, mode_t *mode, int get_nfs4, char **use_instead)
{
    osaz_pacl_t *osaz = osa->priv;
    int n, err, override_mode, slot;
    void *data;

    data = NULL;
    n = 0;

    apr_thread_mutex_lock(osaz->lock);  //** The ACL returned is the PACL's so it's needed until it's copied

    //** If the path doesn't have an ACL these are left as is.  There could still be an attribute to use
    pacl_lfs_get_acl(osaz->pa, (char *)path, lio_ftype, &data, &n, uid, gid, mode, get_nfs4, &override_mode);

    //** See if we are supposed to filter out the constructed xattr
    if (((get_nfs4 == 0) && (override_mode & PACL_MODE_NOPOSIX)) ||
        ((get_nfs4 == 1) && (override_mode & PACL_MODE_NONFS4))) {
        data = NULL;
        n = 0;
    }

    if (osaz->override.override_mode && val) {
        override_mode &= osaz->override.override_mode;  //** The rest don't have a slot.  See _pacl_load()
        if (override_mode & PACL_MODE_PERMS) {
            slot = osaz->override.n_start+osaz->override.perms_slot;
            if (v_size[slot]>0) { //** We have attributes
                _get_perms(osa, path, lio_ftype, (unsigned char *)val[slot], v_size[slot], uid, gid, mode);
            }
        }

        if (get_nfs4 == 0) { //** Want a POSIX ACL
            if (override_mode & PACL_MODE_POSIX) {
                slot = osaz->override.n_start+osaz->override.posix_slot;
                if (v_size[slot] >= 0)  { //** Got a valid attr
                    data = val[slot];
                    n = v_size[slot];
                }
            }
        } else {
            if (override_mode & PACL_MODE_NFS4) {
                slot = osaz->override.n_start+osaz->override.nfs4_slot;
                if (v_size[slot] >= 0)  { //** Got a valid attr
                    data = val[slot];
                    n = v_size[slot];
                }
            }
        }
    }

    if (n == 0) {
        err = -ENODATA;
    } else {
        if (n <= (int)size) memcpy(value, data, n);
        err = n;
    }

    apr_thread_mutex_unlock(osaz->lock);

    return(err);
}

//***********************************************************************

void osaz_pacl_ns_acl_add(lio_os_authz_t *osa, int n_start, int *n_array, char **attr)
{
    osaz_pacl_t *osaz = osa->priv;
    override_t *or = &(osaz->override);
    int i;

    if (or->override_mode == 0) return;  //** Nothing to do
    i = n_start + or->n_override;

    if (i > *n_array) {
        *n_array = i;
        return;
    }

    *n_array = i;
    or->n_start = n_start;
    for (i=0; i<or->n_override; i++) {
        attr[n_start + i] = or->attrs[i];
    }

    return;
}

//***********************************************************************

int osaz_pacl_attr_access(lio_os_authz_t *osa, lio_creds_t *c, lio_os_authz_local_t *ug, const char *path, const char *key, int mode, osaz_attr_filter_t *filter)
{
    int acl, ok, pacl_mode;

    pacl_mode = os2pacl_mode(mode);

    *filter = NULL;
    acl = 0;
    ok = osaz_pacl_can_access(osa, c, ug, path, mode, &acl);
    log_printf(20, "path=%s key=%s can_access=%d mode=%d READ=%d acl=%d pacl_mode=%d\n", path, key, ok, mode, OS_MODE_READ_IMMEDIATE, acl, pacl_mode);

    if (ok == 2) {
        if ((acl & PACL_MODE_WRITE) > 0) return(2);  //** HAve write access so nothing special

        //** If we made it here then the user only has read access so we may need to protect the exnode
        if (strcmp(key, "system.exnode") == 0) *filter = osaz_pacl_exnode_ro_filter;
        return(2);
    } else if (ok == 1) {  //** We can only see the name, like in a listing.  So nothing can be changed and the data's off limits
        if (pacl_mode & PACL_MODE_WRITE) return(0);
        if ((strcmp(key, "system.exnode") == 0) || (strcmp(key, "system.exnode.data") == 0)) return(0);
        return(2);
    }

    return(0);
}

//***********************************************************************
// _pacl_load - Loads the Path ACLs.  The lock isn't held while loading, just to switch to the new ones.
//    The attributes used to override the ACLs are picked at startup, so a
//    reload can turn those overrides off but can't add one.
//***********************************************************************

void _pacl_load(lio_os_authz_t *az)
{
    osaz_pacl_t *osaz = az->priv;
    char *obj_name = NULL;
    tbx_inip_file_t *ifd;
    lio_creds_t *creds;
    path_acl_context_t *pa, *old;
    int n;

    log_printf(20, "Loading config. pa_file=%s lio_gc=%p\n", osaz->pa_file, lio_gc);
    creds = (lio_gc) ? lio_gc->creds : NULL;
    if (creds) {
        log_printf(20, "creds=%s\n", an_cred_get_descriptive_id(creds, &n));
    } else {
        log_printf(20, "creds=NULL\n");
    }
    ifd = lio_fetch_config(osaz->mqc, creds, osaz->pa_file, &obj_name, &(osaz->modify_time));
    log_printf(20, "ifd=%p obj_name=%s\n", ifd, obj_name);
    if (ifd) {
        log_printf(5, "RELOADING data\n");
        tbx_monitor_thread_message(MON_MY_THREAD, "Reloading");
        pa = pacl_create(ifd, osaz->lfs_tmp_prefix, osaz->nfs4_enable);
        if (pa) {
            if ((osaz->started) && (osaz->acl_ns) && ((pacl_override_settings(pa) & ~osaz->override.override_mode) != 0)) {
                log_printf(0, "WARNING: %s turns on an override that wasn't used at startup.  Restart to use it\n", osaz->pa_file); tbx_log_flush();
                fprintf(stderr, "WARNING: %s turns on an override that wasn't used at startup.  Restart to use it\n", osaz->pa_file); fflush(stderr);
            }

            apr_thread_mutex_lock(osaz->lock);
            old = osaz->pa;
            osaz->pa = pa;
            pacl_destroy(old);  //** This is under the lock since it changes the hints in use
            apr_thread_mutex_unlock(osaz->lock);
        } else {
            osaz->modify_time = 0;  //** Try it again on the next check, since it may not be the file that has the problem
            log_printf(5, "ERROR: Failed to reload data: %s\n", osaz->pa_file); tbx_log_flush();
            fprintf(stderr, "ERROR: Failed to reload data: %s\n", osaz->pa_file); fflush(stderr);
            fprintf(stdout, "ERROR: Failed to reload data: %s\n", osaz->pa_file); fflush(stdout);
            tbx_monitor_thread_message(MON_MY_THREAD, "ERROR: Failed to reload PACL data pa_file=%s", osaz->pa_file);
        }
        tbx_inip_destroy(ifd);
    } else {
        tbx_monitor_thread_message(MON_MY_THREAD, "No changes");
    }

    if (obj_name) tbx_free(obj_name);
}

//***********************************************************************
//  pacl_check_thread - checks for changes in the Path ACLs
//***********************************************************************

void *pacl_check_thread(apr_thread_t *th, void *data)
{
    lio_os_authz_t *az = data;
    osaz_pacl_t *osaz = az->priv;
    apr_time_t dt;
    int shutdown;

    tbx_monitor_thread_create(MON_MY_THREAD, "pacl_check_thread: Monitoring file=%s", osaz->pa_file);
    dt = apr_time_from_sec(osaz->check_interval);

    do {
        log_printf(5, "LOOP START check_interval=%d\n", osaz->check_interval);
        _pacl_load(az);  //** Do a quick check and see if the file has changed

        apr_thread_mutex_lock(osaz->lock);
        if (osaz->shutdown == 0) apr_thread_cond_timedwait(osaz->cond, osaz->lock, dt);
        shutdown = osaz->shutdown;
        apr_thread_mutex_unlock(osaz->lock);
    } while (shutdown == 0);

    tbx_monitor_thread_destroy(MON_MY_THREAD);
    return(NULL);
}

//***********************************************************************

void osaz_pacl_destroy(lio_os_authz_t *az)
{
    osaz_pacl_t *osaz = az->priv;
    override_t *or = &(osaz->override);
    int i;
    apr_status_t value;

    log_printf(5, "Shutting down\n");
    apr_thread_mutex_lock(osaz->lock);
    osaz->shutdown = 1;
    apr_thread_cond_broadcast(osaz->cond);
    apr_thread_mutex_unlock(osaz->lock);

    //** Wait for it to shutdown
    apr_thread_join(&value, osaz->check_thread);

    pacl_destroy(osaz->pa);

    if (or->n_override) {
        for (i=0; i<or->n_override; i++) {
            if (or->attrs[i]) tbx_free(or->attrs[i]);
        }
    }
    if (osaz->acl_ns) tbx_free(osaz->acl_ns);
 
    if (osaz->lfs_tmp_prefix) tbx_free(osaz->lfs_tmp_prefix);
    if (osaz->pa_file) tbx_free(osaz->pa_file);
    tbx_free(osaz->section);
    apr_thread_mutex_destroy(osaz->lock);
    apr_thread_cond_destroy(osaz->cond);
    tbx_apr_pool_destroy(osaz->mpool);
    tbx_free(osaz);
    tbx_free(az);
}

//***********************************************************************
// osaz_path_acl_create - Create a PAth ACL based AuthZ service
//***********************************************************************

lio_os_authz_t *osaz_path_acl_create(lio_service_manager_t *ess, tbx_inip_file_t *ifd, char *section, lio_object_service_fn_t *os)
{
    lio_os_authz_t *osaz;
    osaz_pacl_t *opa;
    override_t *or;
    char attr[512];

    log_printf(5, "START: section=%s\n", section);

    tbx_type_malloc(osaz, lio_os_authz_t, 1);
    tbx_type_malloc(opa, osaz_pacl_t, 1);
    osaz->priv = opa;
    opa->section = tbx_stk_strdup(section);
    assert_result(tbx_apr_pool_create(&(opa->mpool), NULL), APR_SUCCESS);
    apr_thread_mutex_create(&(opa->lock), APR_THREAD_MUTEX_DEFAULT, opa->mpool);
    apr_thread_cond_create(&(opa->cond), opa->mpool);

    osaz->object_create = osaz_pacl_object_create_remove;
    osaz->object_remove = osaz_pacl_object_create_remove;
    osaz->object_access = osaz_pacl_object_access;
    osaz->attr_create = osaz_pacl_attr_create_remove;
    osaz->attr_remove = osaz_pacl_attr_create_remove;
    osaz->attr_access = osaz_pacl_attr_access;
    osaz->get_acl = osaz_pacl_get_acl;
    osaz->ns_acl_add = osaz_pacl_ns_acl_add;
    osaz->destroy = osaz_pacl_destroy;
    osaz->print_running_config = osaz_pacl_print_running_config;
    osaz->perms_attr = osaz_pacl_perms_attr;
    osaz->perms_encode = osaz_pacl_perms_encode;
    osaz->perms_decode = osaz_pacl_perms_decode;
    osaz->ug_hint_set = osaz_pacl_ug_hint_set;
    osaz->ug_hint_get = osaz_pacl_ug_hint_get;
    osaz->ug_hint_init = osaz_pacl_ug_hint_init;
    osaz->ug_hint_free = osaz_pacl_ug_hint_free;
    osaz->ug_hint_release = osaz_pacl_ug_hint_release;

    opa->pa_file = tbx_inip_get_string(ifd, section, "file", "path_acl.cfg");
    opa->lfs_tmp_prefix = tbx_inip_get_string(ifd, section, "lfs_temp", NULL);
    opa->acl_ns = tbx_inip_get_string(ifd, section, "acl_namespace", NULL);
    opa->check_interval = tbx_inip_get_integer(ifd, section, "check_interval", 60);
    if (opa->check_interval < 1) {
        log_printf(0, "WARNING: section=%s check_interval=%d is too small.  Using 1 second\n", section, opa->check_interval);
        opa->check_interval = 1;
    }
    opa->nfs4_enable = tbx_inip_get_integer(ifd, section, "enable_nfs4", 0);
    opa->mqc = lio_lookup_service(ess, ESS_RUNNING, ESS_MQ); FATAL_UNLESS(opa->mqc != NULL);

    //** Load the initial config.  If it can't be loaded nothing's allowed until it is.  The check thread loads it once
    //** it's fixed.  A reload that fails keeps the path ACLs it had
    opa->modify_time = 0;
    _pacl_load(osaz);
    if (opa->pa == NULL) {
        log_printf(0, "ERROR: No path ACLs were loaded from %s so all access is denied until they are\n", opa->pa_file); tbx_log_flush();
        fprintf(stderr, "ERROR: No path ACLs were loaded from %s so all access is denied until they are\n", opa->pa_file); fflush(stderr);
    }

    if (opa->acl_ns) { //** We have a NS so let'ssee if any of the prefixes use it
        or = &(opa->override);
        or->override_mode = pacl_override_settings(opa->pa);
        if (or->override_mode) { //** Got something so process the attr list
            if (or->override_mode & PACL_MODE_PERMS) {
                snprintf(attr, sizeof(attr)-1, "%s.perms", opa->acl_ns);
                or->perms_slot = or->n_override;
                or->attrs[or->n_override] = tbx_stk_strdup(attr);
                or->n_override++;
            }
            if (or->override_mode & PACL_MODE_POSIX) {
                snprintf(attr, sizeof(attr)-1, "%s.posix_acl_access", opa->acl_ns);
                or->posix_slot = or->n_override;
                or->attrs[or->n_override] = tbx_stk_strdup(attr);
                or->n_override++;
            }
            if (or->override_mode & PACL_MODE_NFS4) {
                snprintf(attr, sizeof(attr)-1, "%s.nfs4_acl", opa->acl_ns);
                or->nfs4_slot = or->n_override;
                or->attrs[or->n_override] = tbx_stk_strdup(attr);
                or->n_override++;
            }
        }
    }

    opa->started = 1;

    //** Launch the check thread
    tbx_thread_create_assert(&(opa->check_thread), NULL, pacl_check_thread, (void *)osaz, opa->mpool);

    return(osaz);
}
