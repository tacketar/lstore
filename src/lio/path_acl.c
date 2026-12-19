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

//**************************************************************************
// Path ACL checking routines.  This does not do any AuthN. These routines
// should be used by higher level packages providing AuthN/Z.
//**************************************************************************

#include <fcntl.h>

#include <sys/types.h>
#include <grp.h>
#include <pwd.h>
#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>
#include <spawn.h>
#include <stdlib.h>
#include <sys/acl.h>
#include <sys/mount.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/xattr.h>
#include <apr_hash.h>
#include <tbx/apr_pool_wrapper.h>
#include <apr_thread_mutex.h>
#include <tbx/append_printf.h>
#include <tbx/atomic_counter.h>
#include <tbx/fmttypes.h>
#include <tbx/stack.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
#include <lio/os.h>
#include <os.h>

#include <lio/path_acl.h>

//** ACL slots
#define ACL_POSIX_DIR  0
#define ACL_POSIX_FILE 1
#define ACL_POSIX_EXEC 2
#define ACL_NFS4_DIR   3
#define ACL_NFS4_FILE  4
#define ACL_NFS4_EXEC  5
#define ACL_MAX        6
#define ACL_NFS4_START ACL_NFS4_DIR

#define IS_SET(n, flag) (((n & flag) > 0) ? 1 : 0)

char *_acl_name[] = { "# POSIX_DIR_ACL", "# POSIX_FILE_ACL", "# POSIX_EXEC_ACL", "nfs4_dir", "nfs4_file", "nfs4_exec" };

typedef struct {  //** FUSE compliant POSIX and NFS4 ACLs
    gid_t gid_primary;     //** Primary GID to report for LFS
    uid_t uid_primary;     //** Primary UID to report for LFS
    mode_t mode[ACL_MAX];  //** Normal perms User/Group/Other
    void *acl[ACL_MAX];    //** Full fledged system.posix_acl_access (0=DIR, 1=FILE, 2=EXEC-FILE)
    int  size[ACL_MAX];    //** And It's size
} fuse_acl_t;

typedef struct {    //** FS ACL for use by the FS layer and sits on top of the LStore account type ACLs
    union {
        uid_t uid;
        gid_t gid;
     };
    int mode;
    char *name;
} fs_acl_t;

typedef struct {   //** List of FS ACLs
    int n;
    fs_acl_t id[];
} fs_acl_list_t;

typedef struct {  //account->GID mappings
    char *account;
    gid_t lfs_gid;
    int got_lfs_gid;    //** Set if lfs_gid was given.  Otherwise it's the first GID
    int n_gid;
    gid_t *gid;
} account2gid_t;

typedef struct {
    char *account;
    int mode;
} account_acl_t;

typedef struct {    //** Individual path ACL
    char *prefix;           //** Path prefix
    account_acl_t *account; //** Array of account name/mode ACLs
    int n_account;          //** Number of accounts in the list
    int n_prefix;           //** Length of the prefix
    char *lfs_account;      //** Primary account to report for FS/FUSE
    uid_t lfs_uid;          //** Primary user for FUSE
    uid_t lfs_gid;          //** Primary group for FUSE
    fs_acl_list_t *uid_map;
    fs_acl_list_t *gid_map;
    int other_mode;         //** Access for other accounts. Defaults to NONE
    fuse_acl_t *lfs_acl;    //** Composite FUSE ACL
    char *acl_text[ACL_MAX];  //** Text version of the ACLs
    int override_mode;      //** Prefex passthru mode bits
    int nested_end;         //** Tracks nesting of ACL prefixes
    int nested_primary;     //** Initial prefix of nested group
    int nested_parent;      //** PArent of current prefix if nested
    int rlut;               //** Reverse LUT
    int gid_account_start;  //** Index representing the GID was added from the account mappings
} path_acl_t;

struct path_acl_context_s {    //** Context for containing the Path ACL's
    path_acl_t *pacl_default;  //** Default Path ACL
    path_acl_t **path_acl;     //** List of Path ACLs
    int        n_path_acl;     //** Number of entries
    apr_hash_t *gid2acct_hash; //** Mapping from GID->account
    apr_hash_t *a2gid_hash;    //** Mapping from account->GID
    apr_hash_t *hints_hash;    //** Hash for gid->account hints
    apr_pool_t *mpool;
    apr_time_t dt_hint_cache;  //** How long to keep the hint cache before expiring
    int64_t id;                //** Unique to each set of rules.  Used to tell if what a hint remembers is from these
    int n_lut;                 //** Number of unique non-overlapping prefixes
    int *lut;                  //** Lookup table for unique prefixes
    account2gid_t **a2gid;
    int n_a2gid;
    char *fname_acl;           //** Used for making the LFS POSIX ACLs if enabled
    int nfs4_enable;           //** Enable creation of NFS4 ACLs if provided
};

#define PA_MAX_ACCOUNT 100
#define PA_HINT_TIMEOUT apr_time_from_sec(60)

uint64_t _pa_guid_unused = 999999999;   //** This is the value used to signify a uid/gid has not been set.

static int64_t _pacl_last_id = 0;   //** ID of the last set of rules made

typedef struct {
    int search_hint;
    int perms;
    int64_t rules_id;   //** ID of the rules the perms are from or 0 if there aren't any
} pacl_seed_hint_t;

typedef struct {    //** Structure used for hints
    uid_t uid;
    apr_time_t ts;
    int inuse;
    int to_release;
    pacl_seed_hint_t prev_search;
    int last_match_was_uid;
    int n_account;
    int n_gid;
    gid_t gid[PA_MAX_ACCOUNT];
    char *account[PA_MAX_ACCOUNT];
} pa_hint_t;

void facl_destroy(fuse_acl_t *facl);
void prefix_destroy(path_acl_t *acl);
int _group2gid(const char *group, gid_t *gid);
char *pacl_gid2account(path_acl_context_t *pa, gid_t gid);

//**************************************************************************
// These are helper routines to set/get the unused UID/GID value
//**************************************************************************

uint64_t pacl_unused_guid_get() { return(_pa_guid_unused); }
void pacl_unused_guid_set(uint64_t guid) { _pa_guid_unused = guid; }

//**************************************************************************
// _pacl_print_section - Prints a [path_acl_default] or [path_acl] section
//**************************************************************************

static void _pacl_print_section(path_acl_context_t *pa, path_acl_t *acl, int is_default, FILE *fd)
{
    int j;
    char *from_acct;

    if (is_default) {
        fprintf(fd, "[path_acl_default]\n");
    } else {
        fprintf(fd, "[path_acl]\n");
        fprintf(fd, "prefix = %s\n", acl->prefix);
    }
    fprintf(fd, "perms_override = %d\n", IS_SET(acl->override_mode, PACL_MODE_PERMS));
    fprintf(fd, "posix_override = %d\n", IS_SET(acl->override_mode, PACL_MODE_POSIX));
    fprintf(fd, "noposix_override = %d\n", IS_SET(acl->override_mode, PACL_MODE_NOPOSIX));
    fprintf(fd, "nfs4_override = %d\n", IS_SET(acl->override_mode, PACL_MODE_NFS4));
    fprintf(fd, "nonfs4_override = %d\n", IS_SET(acl->override_mode, PACL_MODE_NONFS4));
    if (acl->other_mode > 0) {
        fprintf(fd, "other = %s\n", ((acl->other_mode == PACL_MODE_READ) ? "r" : "rw"));
    } else {
        fprintf(fd, "# other groups have NO access\n");
    }
    if (acl->lfs_account) fprintf(fd, "lfs_account = %s\n", acl->lfs_account);
    for (j=0; j<acl->n_account; j++) {
        fprintf(fd, "account(%s) = %s\n", ((acl->account[j].mode == PACL_MODE_READ) ? "r" : "rw"), acl->account[j].account);
    }
    if (acl->lfs_uid != _pa_guid_unused) fprintf(fd, "lfs_uid = %u\n", acl->lfs_uid);
    if (acl->uid_map) {
        for (j=0; j<acl->uid_map->n; j++) {
            if (acl->uid_map->id[j].name) {
                fprintf(fd, "uid(%s) = %u # %s\n", ((acl->uid_map->id[j].mode == PACL_MODE_READ) ? "r" : "rw"), acl->uid_map->id[j].uid, acl->uid_map->id[j].name);
            } else {
                fprintf(fd, "uid(%s) = %u\n", ((acl->uid_map->id[j].mode == PACL_MODE_READ) ? "r" : "rw"), acl->uid_map->id[j].uid);
            }
        }
    }
    if (acl->lfs_gid != _pa_guid_unused) fprintf(fd, "lfs_gid = %u\n", acl->lfs_gid);
    if (acl->gid_map) {
        for (j=0; j<acl->gid_map->n; j++) {
            from_acct = (j>=acl->gid_account_start) ? "# - from account mapping" : "";
            if (acl->gid_map->id[j].name) {
                fprintf(fd, "gid(%s) = %u # %s %s\n", ((acl->gid_map->id[j].mode == PACL_MODE_READ) ? "r" : "rw"), acl->gid_map->id[j].gid, acl->gid_map->id[j].name, from_acct);
            } else {
                fprintf(fd, "gid(%s) = %u %s\n", ((acl->gid_map->id[j].mode == PACL_MODE_READ) ? "r" : "rw"), acl->gid_map->id[j].gid, from_acct);
            }
        }
    }
    for (j=0; j<((pa->nfs4_enable) ? ACL_MAX : ACL_NFS4_START); j++) {
        if (acl->acl_text[j]) fprintf(fd, "%s = %s\n", _acl_name[j], acl->acl_text[j]);
    }
    fprintf(fd, "\n");
}

//**************************************************************************
// pacl_print_running_config - Dumps the PATh ACL running config
//**************************************************************************

void pacl_print_running_config(path_acl_context_t *pa, FILE *fd)
{
    int i, j;
    account2gid_t *a2g;

    if (pa == NULL) {
        fprintf(fd, "#----------------Path ACL start------------------\n");
        fprintf(fd, "# ERROR pa = NULL!\n");
        fprintf(fd, "#----------------Path ACL end------------------\n\n");
        return;
    }

    fprintf(fd, "#----------------Path ACL start------------------\n");
    fprintf(fd, "# n_path_acl = %d   nfs4_enabled = %d\n", pa->n_path_acl, pa->nfs4_enable);
    fprintf(fd, "# LFS POSIX acl fname template: %s\n", ((pa->fname_acl) ? pa->fname_acl : "NOT_ENABLED"));
    fprintf(fd, "\n");
    if (pa->pacl_default) _pacl_print_section(pa, pa->pacl_default, 1, fd);
    for (i=0; i<pa->n_path_acl; i++) _pacl_print_section(pa, pa->path_acl[i], 0, fd);
    fprintf(fd, "#----------------Path ACL end------------------\n");
    fprintf(fd, "\n");
    fprintf(fd, "#----------------Account to GID mappings start------------------\n");
    fprintf(fd, "# n_account2gid = %d\n", pa->n_a2gid);
    fprintf(fd, "\n");
    for (i=0; i<pa->n_a2gid; i++) {
        a2g = pa->a2gid[i];
        fprintf(fd, "[path_acl_mapping]\n");
        fprintf(fd, "account = %s\n", a2g->account);
        fprintf(fd, "lfs_gid = %u\n", a2g->lfs_gid);
        for (j=0; j<a2g->n_gid; j++) {
            fprintf(fd, "gid = %u\n", a2g->gid[j]);
        }
        fprintf(fd, "\n");
    }
    fprintf(fd, "#----------------Account to GID mappings end------------------\n");
    fprintf(fd, "\n");

}

//**************************************************************************
//  pacl_ug_hint_set - Creates a hints structure and stores it
//  NOTE: Should be protected by a lock
//**************************************************************************

void pacl_ug_hint_set(path_acl_context_t *pa, lio_os_authz_local_t *ug)
{
    pa_hint_t *hint;

    if (ug->uid == _pa_guid_unused) {
        hint = ug->hint;
        if (!hint) return;
        if (ug->creds) {
            hint->account[0] = an_cred_get_id(ug->creds, NULL);
            hint->n_account = 1;
        }
        return;
    } else if (pa == NULL) {  //** No path ACLs are loaded so there's no table to keep it in.  It's freed when it's released
        tbx_type_malloc_clear(hint, pa_hint_t, 1);
        hint->to_release = 1;
    } else {
        hint = apr_hash_get(pa->hints_hash, &(ug->uid), sizeof(gid_t));
        if (hint == NULL) {
            log_printf(10, "HINT_SET: NEW uid=%d\n", ug->uid);
            tbx_type_malloc_clear(hint, pa_hint_t, 1);
        } else {
            if (hint->inuse) {
                log_printf(10, "HINT_SET: INUSE uid=%d\n", ug->uid);
                hint->to_release = 1;
                apr_hash_set(pa->hints_hash, &(hint->uid), sizeof(uid_t), NULL); //** Clear it from the hash. The current holder will free it on release
                tbx_type_malloc_clear(hint, pa_hint_t, 1);  //** Now make a new hint to use
            } else {
                log_printf(10, "HINT_SET: REUSE uid=%d\n", ug->uid);
                memset(hint, 0, sizeof(pa_hint_t));
            }
        }
    }

    ug->hint = hint;
    hint->ts = apr_time_now();
    hint->inuse = 1;
    hint->uid = ug->uid;
    hint->prev_search.search_hint = -2;

    if (ug->n_gid >= PA_MAX_ACCOUNT) ug->n_gid = PA_MAX_ACCOUNT;  //** We cap the comparisions to keep from having to malloc an array

    hint->n_gid = ug->n_gid;
    memcpy(hint->gid, ug->gid, sizeof(gid_t)*ug->n_gid);

    if ((pa) && (hint->uid != _pa_guid_unused)) apr_hash_set(pa->hints_hash, &(hint->uid), sizeof(uid_t), hint);
}

//**************************************************************************
//  _pacl_hint_gids_differ - Returns 1 if the hint was made for other GIDs than the caller has.  Hints are kept by UID
//    but the checks use the hint's GIDs, so a process with another GID, like one run with sg or a setgid program,
//    can't use one made for the UID's other processes.  A caller with n_gid=0 uses the hint's GIDs.  That's for when
//    they're the same for any caller with the UID, like all the groups the user's in.
//**************************************************************************

static int _pacl_hint_gids_differ(pa_hint_t *hint, lio_os_authz_local_t *ug)
{
    int n;

    if (ug->n_gid <= 0) return(0);

    n = (ug->n_gid >= PA_MAX_ACCOUNT) ? PA_MAX_ACCOUNT : ug->n_gid;  //** pacl_ug_hint_set() caps it the same way
    if (n != hint->n_gid) return(1);
    return((memcmp(hint->gid, ug->gid, sizeof(gid_t)*n) == 0) ? 0 : 1);
}

//**************************************************************************
//  pacl_ug_hint_get - Gets a hints structure and stores it in ther ug
//    If no hint avail then 1 is returned otherwize 0 is returned on success
//  NOTE: Should be protected by a lock
//**************************************************************************

int pacl_ug_hint_get(path_acl_context_t *pa, lio_os_authz_local_t *ug)
{
    pa_hint_t *hint;
    apr_time_t dt;

    if (pa == NULL) {  //** No path ACLs are loaded so there aren't any hints
        return(1);
    }

    hint = (ug->uid != _pa_guid_unused) ? apr_hash_get(pa->hints_hash, &(ug->uid), sizeof(gid_t)) : NULL;
    if (hint) {
        dt = apr_time_now() - hint->ts;
        if (_pacl_hint_gids_differ(hint, ug)) {  //** It's for other GIDs so it can't be used.  pacl_ug_hint_set() replaces it
            log_printf(10, "HINT GIDS DIFFER uid=%d\n", ug->uid);
        } else if ((dt >= 0) && (dt < pa->dt_hint_cache)) {  //** It's negative if the clock was moved back.  Then we can't tell how old it is
                    ug->hint = hint;
            hint->inuse++;
            log_printf(10, "HINT HIT! uid=%d\n", ug->uid);
            return(0);
        } else { //** Expired so destroy the hint and let the caller know
            log_printf(10, "HINT EXPIRED! uid=%d\n", ug->uid);
            apr_hash_set(pa->hints_hash, &(ug->uid), sizeof(uid_t), NULL);
            if (hint->inuse) {
                hint->to_release = 1;
            } else {
                tbx_free(hint);
            }
        }
    }

    log_printf(10, "HINT MISS! uid=%d\n", ug->uid);
    return(1);
}

//**************************************************************************
//  pacl_ug_hint_init - Initializes a hints structure for use
//**************************************************************************

void pacl_ug_hint_init(path_acl_context_t *pa, lio_os_authz_local_t *ug)
{
    pa_hint_t *hint;

    log_printf(10, "HINT_INIT ug=%p\n", ug);

    memset(ug, 0, sizeof(lio_os_authz_local_t));

    ug->uid = _pa_guid_unused;
    ug->gid[0] = _pa_guid_unused;

    tbx_type_malloc_clear(hint, pa_hint_t, 1);
    ug->hint = hint;
    hint->ts = apr_time_now();
    hint->uid = ug->uid;
    hint->prev_search.search_hint = -2;
}

//**************************************************************************
//  pacl_ug_hint_free - Frees the internal hints structure
//  NOTE: Should be protected by a lock
//**************************************************************************

void pacl_ug_hint_free(path_acl_context_t *pa, lio_os_authz_local_t *ug)
{
    log_printf(10, "HINT_FREE ug=%p\n", ug);

    if (ug->hint) {
        if (ug->uid == _pa_guid_unused) tbx_free(ug->hint);
    }
    ug->hint = NULL;
}

//**************************************************************************
//  pacl_ug_hint_release - Releases the internal hints structure
//  NOTE: Should be protected by a lock
//**************************************************************************

void pacl_ug_hint_release(path_acl_context_t *pa, lio_os_authz_local_t *ug)
{
    pa_hint_t *hint;
    log_printf(10, "HINT_RELEASE ug=%p\n", ug);

    if (ug->hint) {
        hint = ug->hint;
        hint->inuse--;
        if ((hint->to_release) && (hint->inuse == 0)) tbx_free(hint);
    }
    ug->hint = NULL;
}

//**************************************************************************
// _pacl_path_cmp - Compares up to n characters of 2 paths, like strncmp(), except a '/' sorts before every other
//    character.  That way everything under a prefix comes right after it.  Otherwise a similar name, like "/a-b",
//    would come between "/a" and "/a/c".
//**************************************************************************

static int _pacl_path_cmp(const char *a, const char *b, int n)
{
    int i, ca, cb;

    for (i=0; i<n; i++) {
        if (a[i] != b[i]) {
            ca = (a[i] == '/') ? 1 : ((a[i] == '\0') ? 0 : (unsigned char)a[i] + 1);
            cb = (b[i] == '/') ? 1 : ((b[i] == '\0') ? 0 : (unsigned char)b[i] + 1);
            return(ca - cb);
        }
        if (a[i] == '\0') break;
    }

    return(0);
}

//**************************************************************************
// pacl_search_base - Does a binary search of the ACL prefixes and returns
//    the ACL or the default ACL if no match.
//
//    NOTE: This routine will return a partial match so further checks may be required.
//          The prefixes are sorted in ascending order using the full prefixes
//          but here we only compare the prefix's n_prefix characters and not the
//          full path provided.  It has to be the same order pacl_sort_fn() uses.
//**************************************************************************

path_acl_t *pacl_search_base(path_acl_context_t *pa, const char *path, int *exact, int *got_default, int *seed_hint, int n)
{
    int low, mid, high, cmp, mlut;
    path_acl_t **acl = pa->path_acl;

    // n = strlen(path); <-- passed in

    *got_default = 0;
    *exact = 0;
    if (pa->n_lut == 0) goto use_default;  //** There's just the default

    low = 0; high = pa->n_lut-1;
    if (seed_hint) { //** Got a hint so give it a shot
        mid = (*seed_hint>=0) ? acl[*seed_hint]->nested_primary : high/2;
        mid = acl[mid]->rlut;
        goto fingers_crossed;
    }
    while (low <= high) {
        mid = (high+low)/2;
fingers_crossed:
        mlut = pa->lut[mid];
        cmp = _pacl_path_cmp(acl[mlut]->prefix, path, acl[mlut]->n_prefix);

        //** We have a match but we need to make sure it's a full
        //** match based on a directory boundary
        if (cmp == 0) {
            if (n == acl[mlut]->n_prefix) {  //** prefix and path are the same length so it's a real match
                *exact = 1;
                if (seed_hint) *seed_hint = mlut;
                return(acl[mlut]);
            } else {  //** path is longer than the prefix
                if (path[acl[mlut]->n_prefix] == '/') {  //** The next charatcher in the path ia a '/' so a match
                    if (seed_hint) *seed_hint = mlut;
                    return(acl[mlut]);
                } else {    //**No match. Just a partial dir match, ie dirs with similar names
                    cmp = -1;
                }
            }
        }

        if (cmp < 0) {  //** Check if we drop the lower half
            low = mid + 1;
        } else {               //** Otherwise we drop the high side
            high = mid - 1;
        }

    }

use_default:
    if (strcmp(path, "/") == 0) *exact = 1;
    *got_default = 1;
    if (seed_hint) *seed_hint = -1;
    return(pa->pacl_default);
}

//**************************************************************************
// pacl_search - Does a binary search of the ACL prefixes and returns
//    the ACL or the default ACL if no match.
//
//**************************************************************************

path_acl_t *pacl_search(path_acl_context_t *pa, const char *path, int *exact, int *got_default, int *seed_hint)
{
    int index, i, cmp, n;
    path_acl_t *myacl, **acl;

    n = strlen(path);
    index = (seed_hint) ? ((*seed_hint >= pa->n_path_acl) ? -1 : *seed_hint) : -1;
    myacl = pacl_search_base(pa, path, exact, got_default, &index, n);

    //** Kick out if an exact match or got the default
    if (*got_default == 1) {
        if (seed_hint) *seed_hint = -1;
        return(myacl);
    } else if (*exact == 1) {
        if (seed_hint) *seed_hint = index;
        return(myacl);
    }

    acl = pa->path_acl;

    //** If the original hint maps to the same primary lets check it directly
    if ((seed_hint) && (*seed_hint >= 0) && (*seed_hint < pa->n_path_acl)) {
        if (acl[*seed_hint]->nested_primary == myacl->nested_primary) { //** See if the seed maps to the same acl returned from the base
            cmp = _pacl_path_cmp(acl[*seed_hint]->prefix, path, acl[*seed_hint]->n_prefix);
            if (cmp == 0) {   //** Got a potential match
                if (n == acl[*seed_hint]->n_prefix) {  //** prefix and path are the same length so it's a real match
                    *exact = 1;
                    return(acl[*seed_hint]);
                } else if (path[acl[*seed_hint]->n_prefix] == '/') {  //** The next charatcher in the path ia a '/' so a match and the path is longer than the prefix
                    index = *seed_hint;
                }
            }
        }
    }


    //** Got a partial match so scan for nested matches
    for (i=index+1; i<=acl[index]->nested_end; i++) {
        cmp = _pacl_path_cmp(acl[i]->prefix, path, acl[i]->n_prefix);
        if (cmp == 0) {   //** Got a potential match
            if (n == acl[i]->n_prefix) {  //** prefix and path are the same length so it's a real match
                *exact = 1;
                index = i;
                break;
            } else if (path[acl[i]->n_prefix] == '/') {  //** The next charatcher in the path ia a '/' so a match and the path is longer than the prefix
                index = i;
            }
        } else if (cmp>0) { //** Moved past it so kick out
            break;
        }
    }

    if (seed_hint) *seed_hint = index;
    return(acl[index]);
}

//**************************************************************************
//  _pacl_can_access_account_list - Verifies an account in the list can access the object
//      Returns 2 for Full access
//      Returns 1 for visible name only. Can't do anything else other than see the object
//      and 0 no access allowed
//**************************************************************************

int _pacl_can_access_account_list(path_acl_context_t *pa, char *path, int n_account, char **account_list, int mode, int *perms, path_acl_t **acl_mapped, pacl_seed_hint_t *ps)
{
    int i, j, check, exact, got_default, old_seed;
    path_acl_t *acl;
    char *account;

    if (pa == NULL) {  //** No path ACLs are loaded so nothing's allowed
        if (perms) *perms = 0;
        if (acl_mapped) *acl_mapped = NULL;
        return(0);
    }

    //** Look for the prefix
    if (ps) {
        old_seed = ps->search_hint;
        acl = pacl_search(pa, path, &exact, &got_default, &(ps->search_hint));
        log_printf(10, "HINT exact=%d seed -- start=%d end=%d mode=%d perms=%d\n", exact, old_seed, ps->search_hint, mode, ps->perms);
        if (old_seed == ps->search_hint) { //** Same path ACL and accounts so use the prev hint perms
            check = mode & ps->perms;
            *perms = ps->perms;
            return((check == mode) ? 2 : exact);
        }
        log_printf(10, "HINT miss so doing full check\n");
    } else {
        log_printf(10, "HINT ps=NULL\n");
        acl = pacl_search(pa, path, &exact, &got_default, NULL);
    }

    if (acl_mapped) *acl_mapped = acl;
    log_printf(10, "path=%s acl=%p exact=%d\n", path, acl, exact);
    if (!acl) {  //** Not mapped to any prefix and no default
        *perms = 0;
        log_printf(10, "path=%s acl=%p exact=%d DEFAULT perm=%d = mode=%d\n", path, acl, exact, *perms, mode);
        return(0);
    }


    log_printf(10, "path=%s prefix=%s acl->n_account=%d n_account=%d\n", path, acl->prefix, acl->n_account, n_account);
    //** If we made it here there's an overlapping prefix.  The accounts can do what any of their entries allow along with
    //** what everyone else can do.  All of it's returned, not just what was asked for, since the caller uses it to see
    //** if they can write when it's just a read being checked.
    *perms = acl->other_mode;
    for (j=0; j<n_account; j++) {
        account = account_list[j];
        if (account) { //** We have a valid account to check against
            for (i=0; i<acl->n_account; i++) {
                if (strcmp(acl->account[i].account, account) == 0) *perms |= acl->account[i].mode;
            }
        }
    }

    if (ps) ps->perms = *perms;
    check = mode & *perms;
    log_printf(10, "path=%s acl=%p exact=%d perms=%d mode=%d check=%d\n", path, acl, exact, *perms, mode, check);
    return((check == mode) ? 2 : exact);
}

//**************************************************************************
//  pacl_can_access_account - Verifies the account can access the object
//      Returns 2 for Full access
//      Returns 1 for visible name only. Can't do anything else other than see the object
//      and 0 no access allowed
//**************************************************************************

int pacl_can_access_account(path_acl_context_t *pa, char *path, char *account, int mode, int *perms)
{
    char *account_list[1];

    account_list[0] = account;
    return(_pacl_can_access_account_list(pa, path, 1, account_list, mode, perms, NULL, NULL));
}

//**************************************************************************
//  _pacl_uid_gid_perms - Returns everything the UID and GIDs can do with the path ACL.  That's what its entries for
//      the UID and each GID allow along with what everyone else can do.  The entries are r or rw, so a mode's
//      allowed by one of them if it's all in what's returned.
//**************************************************************************

static int _pacl_uid_gid_perms(path_acl_t *pa, uid_t uid, int n_gid, gid_t *gid_list)
{
    int perms, i, j;
    fs_acl_t *id;

    if (!pa) return(0);

    perms = pa->other_mode;

    if (pa->uid_map) {
        id = pa->uid_map->id;
        for (j=0; j<pa->uid_map->n; j++) {
            if (id[j].uid == uid) perms |= id[j].mode;
        }
    }

    if (pa->gid_map) {
        if (n_gid >= PA_MAX_ACCOUNT) n_gid = PA_MAX_ACCOUNT;  //** We cap the comparisions to keep from having to malloc an array
        id = pa->gid_map->id;
        for (i=0; i<n_gid; i++) {
            for (j=0; j<pa->gid_map->n; j++) {
                if (id[j].gid == gid_list[i]) perms |= id[j].mode;
            }
        }
    }

    return(perms);
}

//**************************************************************************
//  pacl_can_access_hint -Checks if the accounts in the hints provided can access the object
//      Returns 2,1 for success and 0 otherwise
//**************************************************************************

int pacl_can_access_hint(path_acl_context_t *ctx, char *path, int mode, lio_os_authz_local_t *ug, int *acl)
{
    path_acl_t *pa;
    pa_hint_t *hint;
    int exact, got_default, old_seed;
    int check;

    if (ctx == NULL) {  //** No path ACLs are loaded, like when the file had an error, so nothing's allowed
        if (acl) *acl = 0;
        return(0);
    }

    hint = ug->hint;
    if (ug->valid_guids == 0) {
        hint->prev_search.search_hint = -2;
        hint->prev_search.rules_id = 0;
        return(_pacl_can_access_account_list(ctx, path, hint->n_account, hint->account, mode, acl, NULL, &(hint->prev_search)));
    }

    //** The hint keeps the path ACL the last check used and everything we can do with it.  If this one uses the same
    //** path ACL that's used.  It has to be everything, not just what allowed the last check or what everyone else
    //** can do if it was denied.  Then the next check, with another mode, would get the wrong answer.  And a mode
    //** that isn't allowed is 0, like it is without the hint.
    if (hint->prev_search.rules_id == ctx->id) {   //** It's from these rules so check if we can use it
        old_seed = hint->prev_search.search_hint;
        pa = pacl_search(ctx, path, &exact, &got_default, &(hint->prev_search.search_hint));
        if (old_seed == hint->prev_search.search_hint) { //** Same Path acl as before
            check = mode & hint->prev_search.perms;
            *acl = hint->prev_search.perms;
            return((check == mode) ? 2 : 0);
        }
    } else { //** New hint or it's from other rules so reset the seed
        hint->prev_search.search_hint = -2;
        pa = pacl_search(ctx, path, &exact, &got_default, &(hint->prev_search.search_hint));
    }

    hint->prev_search.perms = _pacl_uid_gid_perms(pa, ug->uid, hint->n_gid, hint->gid);
    hint->prev_search.rules_id = ctx->id;
    *acl = hint->prev_search.perms;
    check = mode & *acl;
    return((check == mode) ? 2 : 0);
}

//**************************************************************************
// pacl_lfs_get_acl - Returns the LFS ACL
//**************************************************************************

int pacl_lfs_get_acl(path_acl_context_t *pa, char *path, int lio_ftype, void **lfs_acl, int *acl_size, uid_t *uid, gid_t *gid, mode_t *mode, int get_nfs4, int *override_mode)
{
    path_acl_t *acl;
    int exact, slot, got_default;
    mode_t filebits;

    filebits = (mode) ? *mode & S_IFMT : 0;

    if (pa == NULL) {  //** No path ACLs are loaded so there's no ACL.  What's passed in is left as is
        if (override_mode) *override_mode = 0;
        return(1);
    }

    acl = pacl_search(pa, path, &exact, &got_default, NULL);
    if (override_mode) *override_mode = (acl) ? acl->override_mode : 0;
    log_printf(10, "path=%s exact=%d acl=%p\n", path, exact, acl);
    if (acl) {
        log_printf(10, "path=%s exact=%d lfs_acl=%p\n", path, exact, acl->lfs_acl);
        if (acl->lfs_acl) {
            if (lio_ftype & OS_OBJECT_DIR_FLAG) {
                slot = ACL_POSIX_DIR;
            } else if ((exact) && ((lio_ftype & OS_OBJECT_FILE_FLAG) == 0)) {  //** Not told what it is and prefixes are normally directories
                slot = ACL_POSIX_DIR;
            } else {
                slot = (lio_ftype & OS_OBJECT_EXEC_FLAG) ? ACL_POSIX_EXEC : ACL_POSIX_FILE;
            }

            //** These always come from the POSIX
            if (mode) *mode = acl->lfs_acl->mode[slot];
            if (gid) *gid = acl->lfs_acl->gid_primary;
            if (acl->lfs_acl->uid_primary != _pa_guid_unused) {
                if (uid) *uid = acl->lfs_acl->uid_primary;
            }

            //** Tweak things for NFS4
            if (get_nfs4) slot = slot + ACL_NFS4_START;
            if (lfs_acl) *lfs_acl = acl->lfs_acl->acl[slot];
            if (acl_size) *acl_size = acl->lfs_acl->size[slot];

            //** Still need to map the file type over
            if (mode) {
                *mode |= filebits;
                if ((lio_ftype & OS_OBJECT_FILE_FLAG) && (lio_ftype & OS_OBJECT_EXEC_FLAG)) { //** Executable
                    if (*mode & S_IRUSR) *mode |= S_IXUSR;
                    if (*mode & S_IRGRP) *mode |= S_IXGRP;
                    if (*mode & S_IROTH) *mode |= S_IXOTH;
                }
            }
            return(0);
        }

    }

    return(1);

}

//**************************************************************************
// pacl_sort_fn - Compare function for qsort.  See _pacl_path_cmp() for the order
//**************************************************************************

int pacl_sort_fn(const void *a1, const void *a2, void *arg)
{
    const path_acl_t *acl1 = *(const path_acl_t **)a1;
    const path_acl_t *acl2 = *(const path_acl_t **)a2;

    return(_pacl_path_cmp(acl1->prefix, acl2->prefix, acl1->n_prefix+1));
}

//**************************************************************************
// pacl2lfs_gid_primary - Get the primary GID to use for the account
//**************************************************************************

gid_t pacl2lfs_gid_primary(path_acl_context_t *pa, char *account)
{
    account2gid_t *a2g;

    a2g = apr_hash_get(pa->a2gid_hash, account, APR_HASH_KEY_STRING);
    if (a2g) {
        return(a2g->lfs_gid);
    }

    return(0);
}


//**************************************************************************
//  _find_binary - Finds the given binary
//**************************************************************************

char *_find_binary(char *exec, int force_root_uid)
{
    int n_paths = 5;
    char *search_path[] = { NULL, "/bin", "/sbin", "/usr/bin", "/usr/sbin" };
    char *prefix;
    char fname[OS_PATH_MAX], rpath[PATH_MAX];
    struct stat sbuf;
    int i;

    //** 1st check for LIO_NFS4_PATH setting
    search_path[0] = getenv("LIO_NFS4_PATH");

    for (i=0; i<n_paths; i++) {
        prefix = search_path[i];
        if (prefix) {
            snprintf(fname, sizeof(fname)-1, "%s/%s", prefix, exec);
            fname[OS_PATH_MAX-1] = '\0';
            rpath[0] = '\0';
            if (stat(fname, &sbuf) == 0) {
                if (force_root_uid) {
                    if (sbuf.st_uid == 0) {   //** Make sure it's owned by root
                        if (realpath(fname, rpath) != NULL) {  //** Get the realpath to avoid cmd injection later on
                            rpath[PATH_MAX-1] = '\0';
                            return(tbx_stk_strdup(rpath));
                        }
                    } else {
                        log_printf(0, "ERROR: %s should be owned by root! Ignoring...\n", fname);
                        fprintf(stderr, "ERROR: %s should be owned by root! Ignoring...\n", fname);
                    }
                } else if (realpath(fname, rpath) != NULL) {  //** Get the realpath to avoid cmd injection later on
                    rpath[PATH_MAX-1] = '\0';
                    return(tbx_stk_strdup(rpath));
                }

            }
        }
    }

    return(NULL);
}

//** These are set on he initial call and assumed static for the dureation of the program
char *_nfs4_setfacl = NULL;
char *_nfs4_getfacl = NULL;

//**************************************************************************
// _find_nfs4_binaries - Finds the NFS4 nfs4_setfacl and nfs4_getfacl binaries
//**************************************************************************

int _find_nfs4_binaries()
{
    if (_nfs4_setfacl == NULL) _nfs4_setfacl = _find_binary("nfs4_setfacl", 1);
    if (_nfs4_getfacl == NULL) _nfs4_getfacl = _find_binary("nfs4_getfacl", 1);

    if ((_nfs4_setfacl == NULL) || (_nfs4_getfacl == NULL)) {
        log_printf(0, "ERROR: _nfs4_setfacl=%s _nfs4_getfacl=%s\n", _nfs4_setfacl, _nfs4_getfacl);
        log_printf(0, "ERROR: Try setting the LIO_NFS4_PATH envirnment variable to locate the executabales!\n");
        fprintf(stderr, "ERROR: _nfs4_setfacl=%s _nfs4_getfacl=%s\n", _nfs4_setfacl, _nfs4_getfacl);
        fprintf(stderr, "ERROR: Try setting the LIO_NFS4_PATH envirnment variable to locate the executabales!\n");

        return(1);
    }

    return(0);
}

//**************************************************************************
// _run_cmd - Runs the program with the arguments and waits for it.  It's run directly, without a shell, so nothing in the
//    arguments is special.  argv[0] is its full path and env is a NULL terminated list of NAME=value to add to its
//    environment or NULL.
//    Returns 0 if it worked, errno if it couldn't be run, and EIO if it ran and failed.  It's ECHILD if it ran but there's
//    no way to tell if it worked, since the program we're in ignores SIGCHLD
//**************************************************************************

static int _run_cmd(const char *caller, char *const argv[], char *const env[])
{
    char **envp;
    pid_t pid, done;
    int i, n, n_env, err, status;

    for (n=0; environ[n] != NULL; n++);
    for (n_env=0; (env) && (env[n_env] != NULL); n_env++);
    tbx_type_malloc_clear(envp, char *, n_env+n+1);
    for (i=0; i<n_env; i++) envp[i] = env[i];  //** The first one's used if it's already there
    memcpy(envp + n_env, environ, sizeof(char *)*n);

    status = 0;
    err = posix_spawn(&pid, argv[0], NULL, NULL, argv, envp);
    tbx_free(envp);
    if (err == 0) {
        do {
            done = waitpid(pid, &status, 0);
        } while ((done == -1) && (errno == EINTR));
        if (done == -1) {
            err = errno;
        } else if (status != 0) {
            err = EIO;
        }
    }

    if (err != 0) {
        fprintf(stderr, "ERROR: %s status=%d errno=%d -- CMD=", caller, status, err);
        for (i=0; argv[i] != NULL; i++) fprintf(stderr, "%s ", argv[i]);
        fprintf(stderr, "\n");
        log_printf(-1, "ERROR: %s status=%d errno=%d -- CMD=%s\n", caller, status, err, argv[0]);
        if (err == ECHILD) {
            fprintf(stderr, "ERROR: %s can't tell if the command worked because this program ignores SIGCHLD\n", caller);
            log_printf(-1, "ERROR: %s can't tell if the command worked because this program ignores SIGCHLD\n", caller);
        }
    }
    return(err);
}

//**************************************************************************
// _set_nfs4_acl - Sets the NFS4 ACL on the object using nfs4_setfacl
//**************************************************************************

int _set_nfs4_acl(const char *dfname, char *acl_text)
{
    char *argv[] = { _nfs4_setfacl, "-s", acl_text, (char *)dfname, NULL };

    return(_run_cmd("_set_nfs4_acl", argv, NULL));
}

//**************************************************************************
// _get_nfs4_acl - Gets the NFS4 ACL on the object
//**************************************************************************

int _get_nfs4_acl(const char *dfname, void **kacl, int *kacl_size)
{
    size_t nbytes;
    char *buf = NULL;

    //** Get the size
    nbytes = 0;
    *kacl_size = getxattr(dfname, "system.nfs4_acl", buf, nbytes);
    if (*kacl_size < 0) {
        *kacl_size = 0;
        *kacl = NULL;
        return(1);
    } else if (*kacl_size == 0) {
        *kacl = NULL;
        return(0);
    }

    //** Now store it
    tbx_type_malloc_clear(*kacl, void, *kacl_size);
    nbytes = *kacl_size;
    getxattr(dfname, "system.nfs4_acl", *kacl, nbytes);

    return(0);
}

//**************************************************************************
// _make_nfs4_acl - Makes an LFS compatible NFSv4 ACL
//**************************************************************************

int _make_nfs4_acl(const char *dfname, char *acl_text, void **kacl, int *kacl_size, char *prefix, char *atype)
{

    log_printf(10, "acl_text=%s\n", acl_text);

    //** Kick out if no suitable binaries
    if (_find_nfs4_binaries() != 0) return(1);

    //** Set the ACL
    if (_set_nfs4_acl(dfname, acl_text) != 0) return(2);

    //** Read it back
    if (_get_nfs4_acl(dfname, kacl, kacl_size) != 0) return(3);

    return(0);
}

//**************************************************************************
// _make_posix_acl - Makes an LFS compatible POSIX ACL
//**************************************************************************

int _make_posix_acl(int fd, char *acl_text, void **kacl, int *kacl_size, char *prefix, char *atype)
{
    acl_t acl;
    char acl_buf[10*1024];

    log_printf(10, "acl_text=%s\n", acl_text);

    //** Convert from a string to an ACL
    acl = acl_from_text(acl_text);
    if (acl == (acl_t)NULL) {
        log_printf(0, "acl_from_text ERROR: prefix=%s type=%s acl_text=%s errno=%d\n", prefix, atype, acl_text, errno);
        return(1);
    }

    //** Apply it to the file
    if (acl_set_fd(fd, acl) != 0) {
        log_printf(0, "acl_set_file ERROR: prefix=%s type=%s acl_text=%s acl_set_fd=%d\n", prefix, atype, acl_text, errno);
        acl_free(acl);
        return(2);
    }

    acl_free(acl);  //** Destroy the ACL

    //** Now read back the raw attribute
    *kacl_size = fgetxattr(fd, "system.posix_acl_access", acl_buf, sizeof(acl_buf));
    if (*kacl_size <= 0) {
        log_printf(0, "acl_getxattr ERROR: prefix=%s type=%s acl_text=%s getxattr=%d\n", prefix, atype, acl_text, errno);
        return(3);
    }

    if (acl == (acl_t)NULL) {
        log_printf(0, "ERROR: acl_copy_int prefix=%s type=%s acl_text=%s\n", prefix, atype, acl_text);
        return(1);
    }

    tbx_type_malloc_clear(*kacl, char, *kacl_size+1);
    memcpy(*kacl, acl_buf, *kacl_size);

    return(0);
}

//**************************************************************************
// _mount_nfs4 - Mounts min_fuse at the provided path to set/get the NFS4 ACLs.  It can't run without its log and the
//    default one is shared by every user, so there isn't one unless MIN_LOG is set.
//**************************************************************************

int _mount_nfs4(const char *prefix)
{
    char *min_fuse;
    int err;

    min_fuse = _find_binary("min_fuse", 0);
    if (min_fuse == NULL) {
        log_printf(-1, "ERROR: Unable to find min_fuse binary!\n");
        fprintf(stderr, "ERROR: Unable to find min_fuse binary!\n");
        return(1);
    }

    char *argv[] = { min_fuse, "-o", "fsname=min", (char *)prefix, NULL };
    char *env[] = { "MIN_IGNORE_XATTR_REPLACE=1", (getenv("MIN_LOG") == NULL) ? "MIN_LOG=/dev/null" : NULL, NULL };
    err = _run_cmd("_mount_nfs4", argv, env);
    tbx_free(min_fuse);

    return(err);
}


//**************************************************************************
// _nfs4_is_mounted - Returns 1 if there's something mounted on the directory
//**************************************************************************

static int _nfs4_is_mounted(const char *prefix)
{
    char parent[OS_PATH_MAX+4];
    struct stat sbuf, sparent;

    snprintf(parent, sizeof(parent), "%s/..", prefix);
    if ((stat(prefix, &sbuf) != 0) || (stat(parent, &sparent) != 0)) return(0);
    return((sbuf.st_dev != sparent.st_dev) ? 1 : 0);
}

//**************************************************************************
// _umount_nfs4 - Unmounts the min_fuse.  Only root can use umount().  Everyone else needs fusermount, which is setuid root
//**************************************************************************

void _umount_nfs4(const char *prefix)
{
    char *fusermount;
    int err;

    err = (umount(prefix) == 0) ? 0 : errno;
    if (err == EPERM) {
        fusermount = _find_binary("fusermount3", 1);
        if (fusermount == NULL) fusermount = _find_binary("fusermount", 1);
        if (fusermount) {
            char *argv[] = { fusermount, "-u", (char *)prefix, NULL };
            err = _run_cmd("_umount_nfs4", argv, NULL);
            if ((err == ECHILD) && (_nfs4_is_mounted(prefix) == 0)) err = 0;
            tbx_free(fusermount);
        }
    }

    if (err != 0) {
        log_printf(-1, "ERROR: Unable to unmount min_fuse from %s errno=%d!\n", prefix, err);
        fprintf(stderr, "ERROR: Unable to unmount min_fuse from %s errno=%d!\n", prefix, err);
    }

    return;
}

//**************************************************************************
// _facl_add - Adds a user or group entry, type is u or g, to the ACL text for directories, files, and executables.
//    The primary one is the owner or group reported for the object.  It doesn't use the ID and also sets the mode.
//**************************************************************************

static void _facl_add(fuse_acl_t *facl, char type, int is_primary, uint32_t id, int mode, char *dir, int *dir_pos, char *file, int *file_pos, char *exec, int *exec_pos, int nbytes)
{
    char *d, *f;
    char who[32];
    int dbits, fbits, shift;

    if (mode & PACL_MODE_WRITE) {   //** If you have write you also have read
        d = "rwx"; f = "rw-"; dbits = 07; fbits = 06;
    } else if (mode & PACL_MODE_READ) {
        d = "r-x"; f = "r--"; dbits = 05; fbits = 04;
    } else {
        d = "---"; f = "---"; dbits = 0; fbits = 0;
    }

    if (is_primary) {
        shift = (type == 'u') ? 6 : 3;
        facl->mode[ACL_POSIX_DIR] |= dbits << shift;
        facl->mode[ACL_POSIX_FILE] |= fbits << shift;
        facl->mode[ACL_POSIX_EXEC] |= dbits << shift;
        snprintf(who, sizeof(who), "%c:", type);
    } else {
        snprintf(who, sizeof(who), "%c:%u", type, id);
    }

    tbx_append_printf(dir, dir_pos, nbytes, ",%s:%s", who, d);
    tbx_append_printf(file, file_pos, nbytes, ",%s:%s", who, f);
    tbx_append_printf(exec, exec_pos, nbytes, ",%s:%s", who, d);
}

//**************************************************************************
// pacl2lfs_acl - Converts the given path acl to a usable extended ACL for
//   use with FUSE.  The returned object can be returned as system.posic_acl_access
//   The ACL text has UIDs and GIDs since libacl's name lookups aren't thread safe.
//   The kernel just uses the most specific entry but our checks add what everyone else can do, so that's added to each
//   entry.  An owner or group without an entry gets just that.  Our checks also add the user's and groups' entries
//   together, which an ACL can't do, so a user's own entry can give less here.
//**************************************************************************

fuse_acl_t *pacl2lfs_acl(path_acl_context_t *pa, path_acl_t *acl, int fdf, int fdd, const char *fdf_name, const char *fdd_name, char *nfs4_fname)
{
    fuse_acl_t *facl;
    int nbytes = 1024*1024;
    char *dir_acl_text, *file_acl_text, *exec_acl_text;  //** These are to big for a thread's stack
    char fname[OS_PATH_MAX];
    int dir_pos, file_pos, exec_pos, i, primary_added;
    gid_t gid;
    uid_t uid;
    int mode, err;

    //** Prep things
    dir_pos = file_pos = exec_pos = 0;
    nbytes--;;
    tbx_type_malloc_clear(dir_acl_text, char, nbytes+1);
    tbx_type_malloc_clear(file_acl_text, char, nbytes+1);
    tbx_type_malloc_clear(exec_acl_text, char, nbytes+1);
    tbx_type_malloc_clear(facl, fuse_acl_t, 1);

    //** First get the LFS primary group
    facl->gid_primary = acl->lfs_gid;
    facl->uid_primary = acl->lfs_uid;

    if (acl->other_mode == 0) {
        facl->mode[ACL_POSIX_DIR] = 0;
        facl->mode[ACL_POSIX_FILE] = 0;
        facl->mode[ACL_POSIX_EXEC] = 0;
        tbx_append_printf(dir_acl_text, &dir_pos, nbytes, "o::---,m::rwx");
        tbx_append_printf(file_acl_text, &file_pos, nbytes, "o::---,m::rw-");
        tbx_append_printf(exec_acl_text, &exec_pos, nbytes, "o::---,m::rwx");
    } else if (acl->other_mode & PACL_MODE_WRITE) {   //** If you have write you also have read
        facl->mode[ACL_POSIX_DIR] = S_IRWXO;
        facl->mode[ACL_POSIX_FILE] = S_IROTH | S_IWOTH;
        facl->mode[ACL_POSIX_EXEC] = S_IRWXO;
        tbx_append_printf(dir_acl_text, &dir_pos, nbytes, "o::rwx,m::rwx");
        tbx_append_printf(file_acl_text, &file_pos, nbytes, "o::rw-,m::rw-");
        tbx_append_printf(exec_acl_text, &exec_pos, nbytes, "o::rwx,m::rwx");
    } else {  //** Read only access
        facl->mode[ACL_POSIX_DIR] = S_IROTH | S_IXOTH;
        facl->mode[ACL_POSIX_DIR] = S_IROTH | S_IXOTH;
        facl->mode[ACL_POSIX_FILE] = S_IROTH;
        facl->mode[ACL_POSIX_EXEC] = S_IROTH | S_IXOTH;
        tbx_append_printf(dir_acl_text, &dir_pos, nbytes, "o::r-x,m::rwx");
        tbx_append_printf(file_acl_text, &file_pos, nbytes, "o::r--,m::rw-");
        tbx_append_printf(exec_acl_text, &exec_pos, nbytes, "o::r-x,m::rwx");
    }

    primary_added = 0;
    if (acl->gid_map) {
        for (i=0; i<acl->gid_map->n; i++) {
            gid = acl->gid_map->id[i].gid;
            mode = acl->gid_map->id[i].mode | acl->other_mode;
            if (gid == facl->gid_primary) primary_added = 1;
            _facl_add(facl, 'g', (gid == facl->gid_primary), gid, mode, dir_acl_text, &dir_pos, file_acl_text, &file_pos, exec_acl_text, &exec_pos, nbytes);
        }
    }
    if (primary_added == 0) {  //** The ACL has to have one
        _facl_add(facl, 'g', 1, 0, acl->other_mode, dir_acl_text, &dir_pos, file_acl_text, &file_pos, exec_acl_text, &exec_pos, nbytes);
    }

    primary_added = 0;
    if (acl->uid_map) {
        for (i=0; i<acl->uid_map->n; i++) {
            uid = acl->uid_map->id[i].uid;
            mode = acl->uid_map->id[i].mode | acl->other_mode;
            if (uid == facl->uid_primary) primary_added = 1;
            _facl_add(facl, 'u', (uid == facl->uid_primary), uid, mode, dir_acl_text, &dir_pos, file_acl_text, &file_pos, exec_acl_text, &exec_pos, nbytes);
        }
    }
    if (primary_added == 0) {  //** The ACL has to have one
        _facl_add(facl, 'u', 1, 0, acl->other_mode, dir_acl_text, &dir_pos, file_acl_text, &file_pos, exec_acl_text, &exec_pos, nbytes);
    }

    if (dir_pos == 0) { //** No default found so assume the worst and just give read access
        tbx_append_printf(dir_acl_text, &dir_pos, nbytes, "u::r-x,g::r-x,o::---,m::r-x");
        tbx_append_printf(file_acl_text, &file_pos, nbytes, "u::r--,g::r--,o::---,m::r--");
        tbx_append_printf(exec_acl_text, &exec_pos, nbytes, "u::r-x,g::r-x,o::---,m::r-x");
    }

    log_printf(10, "DIRACL=%s\n", dir_acl_text);
    log_printf(10, "DIRMODE=%o\n", facl->mode[ACL_POSIX_DIR]);

    log_printf(1, "Prefix: %s uid=%u gid=%u\n", acl->prefix, facl->uid_primary, facl->gid_primary);

    //** Convert it to an ACL
    log_printf(1, "    posix_dir_acl=%s mode=%o\n", dir_acl_text, facl->mode[ACL_POSIX_DIR]);
    err = 0;
    err += _make_posix_acl(fdd, dir_acl_text, &(facl->acl[ACL_POSIX_DIR]), &(facl->size[ACL_POSIX_DIR]), acl->prefix, "posix_dir_acl");
    log_printf(1, "    posix_file_acl=%s mode=%o\n", file_acl_text, facl->mode[ACL_POSIX_FILE]);
    err += _make_posix_acl(fdf, file_acl_text, &(facl->acl[ACL_POSIX_FILE]), &(facl->size[ACL_POSIX_FILE]), acl->prefix, "posix_file_acl");
    log_printf(1, "    posix_exec_acl=%s mode=%o\n", exec_acl_text, facl->mode[ACL_POSIX_EXEC]);
    err += _make_posix_acl(fdf, exec_acl_text, &(facl->acl[ACL_POSIX_EXEC]), &(facl->size[ACL_POSIX_EXEC]), acl->prefix, "posix_exec_acl");

    acl->acl_text[ACL_POSIX_DIR] = tbx_stk_strdup(dir_acl_text);
    acl->acl_text[ACL_POSIX_FILE] = tbx_stk_strdup(file_acl_text);
    acl->acl_text[ACL_POSIX_EXEC] = tbx_stk_strdup(exec_acl_text);
    tbx_free(dir_acl_text);
    tbx_free(file_acl_text);
    tbx_free(exec_acl_text);

    if (pa->nfs4_enable) {
        snprintf(fname, sizeof(fname), "%s/dir", nfs4_fname);
        fname[sizeof(fname)-1] = '\0';
        log_printf(1, "    nfs4_dir_acl=%s\n", acl->acl_text[ACL_NFS4_DIR]);
        err += _make_nfs4_acl(fname, acl->acl_text[ACL_NFS4_DIR], &(facl->acl[ACL_NFS4_DIR]), &(facl->size[ACL_NFS4_DIR]), acl->prefix, "nfs4_dir_acl");

        snprintf(fname, sizeof(fname), "%s/file", nfs4_fname);
        fname[sizeof(fname)-1] = '\0';
        log_printf(1, "    nfs4_file_acl=%s\n", acl->acl_text[ACL_NFS4_FILE]);
        err += _make_nfs4_acl(fname, acl->acl_text[ACL_NFS4_FILE], &(facl->acl[ACL_NFS4_FILE]), &(facl->size[ACL_NFS4_FILE]), acl->prefix, "nfs4_file_acl");
        log_printf(1, "    nfs4_exec_acl=%s\n", acl->acl_text[ACL_NFS4_EXEC]);
        err += _make_nfs4_acl(fname, acl->acl_text[ACL_NFS4_EXEC], &(facl->acl[ACL_NFS4_EXEC]), &(facl->size[ACL_NFS4_EXEC]), acl->prefix, "nfs4_exec_acl");
    }

    if (err) {
        facl_destroy(facl);
        facl = NULL;
    }

    return(facl);
}

//**************************************************************************
// _nfs4_acls_missing - Reports any NFSv4 ACLs that aren't set and returns how many there are
//**************************************************************************

static int _nfs4_acls_missing(path_acl_context_t *pa)
{
    path_acl_t *acl;
    int i, j, n;

    n = 0;
    for (i=-1; i<pa->n_path_acl; i++) {
        acl = (i == -1) ? pa->pacl_default : pa->path_acl[i];
        for (j=ACL_NFS4_START; j<ACL_MAX; j++) {
            if (acl->acl_text[j]) continue;
            fprintf(stderr, "ERROR: NFSv4 ACLs are enabled but %s isn't set for prefix=%s or in [path_acl_default]\n", _acl_name[j], acl->prefix);
            log_printf(-1, "ERROR: NFSv4 ACLs are enabled but %s isn't set for prefix=%s or in [path_acl_default]\n", _acl_name[j], acl->prefix);
            n++;
        }
    }

    return(n);
}

//**************************************************************************
// pacl_lfs_acls_generate - Generates the LFS ACLS for use with FUSE
//**************************************************************************

int pacl_lfs_acls_generate(path_acl_context_t *pa)
{
    int i, fdf, fdd;
    DIR *dir;
    char *fname, *dname, *nfs4_dname;
    int err, mount_err;

    if ((pa->nfs4_enable) && (_nfs4_acls_missing(pa) > 0)) return(1);

    err = 0;
    fname = dname = nfs4_dname = NULL;
    fdf = fdd = mount_err = -1;
    dir = NULL;

    //** Make the temp file for generating the ACLs on
    fname = tbx_stk_strdup(pa->fname_acl);
    fdf = mkstemp(fname);
    dname = tbx_stk_strdup(pa->fname_acl);
    if (mkdtemp(dname) == NULL) {
        err = errno;
        log_printf(-1, "ERROR: failed maxing temp ACL directory: %s errno=%d\n", dname, err);
        fprintf(stderr, "ERROR: pacl_lfs_acls_generate() failed maxing temp ACL directory: %s errno=%d\n", dname, err);
        err = 1;
        goto oops;
    }
    dir = opendir(dname);
    if ((dir == NULL) || (fdf == -1)) {
        log_printf(-1, "ERROR: pacl_lfs_acls_generate() failed opening the temp ACL file or directory: %s %s\n", fname, dname);
        fprintf(stderr, "ERROR: pacl_lfs_acls_generate() failed opening the temp ACL file or directory: %s %s\n", fname, dname);
        err = 1;
        goto oops;
    }
    fdd = dirfd(dir);

    nfs4_dname = NULL;
    if (pa->nfs4_enable) {
        nfs4_dname = tbx_stk_strdup(pa->fname_acl);
        if (mkdtemp(nfs4_dname) == NULL) {
            err = errno;
            log_printf(0, "ERROR: pacl_lfs_acls_generate -- failed making NFS4 ACL directory: %s errno=%d\n", dname, err);
            fprintf(stderr, "ERROR: acl_lfs_acls_generate -- failed making NFS4 ACL directory: %s errno=%d\n", dname, err);
            err = 2;
            goto oops;
        }
        if ((mount_err = _mount_nfs4(nfs4_dname)) != 0) {
            err = mount_err;
            log_printf(0, "ERROR: acl_lfs_acls_generate -- failed mounting min_fuse NFS4 ACL directory: %s errno=%d\n", nfs4_dname, err);
            fprintf(stderr, "ERROR: acl_lfs_acls_generate -- failed mounting min_fuse NFS4 ACL directory: %s errno=%d\n", nfs4_dname, err);
            err = 3;
            goto oops;
        }
    }

    log_printf(10, "Generating default ACL\n"); tbx_log_flush();
    //** 1st set the default FUSE ACL
    pa->pacl_default->lfs_acl = pacl2lfs_acl(pa, pa->pacl_default, fdf, fdd, fname, dname, nfs4_dname);
    if (!pa->pacl_default->lfs_acl) err++;

    //** And now all the Path's
    for (i=0; i<pa->n_path_acl; i++) {
        log_printf(10, "Generating acl for prefix[%d]=%s\n", i, pa->path_acl[i]->prefix);
        pa->path_acl[i]->lfs_acl = pacl2lfs_acl(pa, pa->path_acl[i], fdf, fdd, fname, dname, nfs4_dname);
        if (!pa->path_acl[i]->lfs_acl) {
            fprintf(stderr, "ERROR: pacl_lfs_acls_generate() failed generating acl for prefix[%d]:%s\n", i, pa->path_acl[i]->prefix);
            log_printf(-1, "ERROR: pacl_lfs_acls_generate() failed generating acl for prefix[%d]:%s\n", i, pa->path_acl[i]->prefix);
            err++;
        }
    }

    //** Cleanup
oops:
    if (fdf != -1) close(fdf);
    if (dir != NULL) closedir(dir);
    if (fname) remove(fname);
    if (dname) rmdir(dname);
    if (fname) tbx_free(fname);
    if (dname) tbx_free(dname);
    if (nfs4_dname) {
        if ((mount_err == 0) || ((mount_err == ECHILD) && (_nfs4_is_mounted(nfs4_dname)))) _umount_nfs4(nfs4_dname);
        rmdir(nfs4_dname);
        tbx_free(nfs4_dname);
    }
    return(err);
}

//**************************************************************************
// pacl_compare_nested_acls - Compares the 2 acls making sure the 2ndary is
//    a subset of the primary
//**************************************************************************

int pacl_compare_nested_acls(path_acl_t *a, path_acl_t *b)
{
    int i, j, checked;

    //** Check the "other_mode"
    if (a->other_mode < b->other_mode) {
        log_printf(-1, "ERROR: OTHER mismatch! parent->prefix=%s parent->other_mode=%d child->prefix=%s child->other=%d\n",
            a->prefix, a->other_mode, b->prefix, b->other_mode);
        return(1);
    }

    //** Check the accounts. All the "b" accounts should exist in "a"
    for (i=0; i<b->n_account; i++) {
        checked = 0;
        for (j=0; j<a->n_account; j++) {
            if (strcmp(b->account[i].account, a->account[j].account) == 0) {
                if (a->account[j].mode < b->account[i].mode) {
                    log_printf(-1, "ERROR: ACCOUNT mismatch! account=%s parent->prefix=%s parent->account_mode=%d child->prefix=%s child->account_mode=%d\n",
                        a->account[j].account, a->prefix, a->account[j].mode, b->prefix, b->account[i].mode);
                    return(2);
                }

                checked = 1;
                break;  //** Got a match so continue to the next one
            }
        }
        if (checked == 0) {
            log_printf(0, "ERROR: ACCOUNT missing in parent! account=%s parent->prefix=%s child->prefix=%s\n",
               b->account[i].account, a->prefix, b->prefix);
            return(3);  //** The account is missing in the parent
        }
    }

    return(0);
}

//**************************************************************************
// _uid_found - Scans the UID list to see if it already exists and if so returns 1 otherwise 0
//**************************************************************************

int _uid_found(int n, fs_acl_t *uid_list, uid_t uid)
{
    int i;

    for (i=0; i<n; i++) {
        if (uid == uid_list[i].uid) return(i);
    }

    return(-1);
}

//**************************************************************************
// PACL_WARN - Reports a problem with the file to both stderr and the log
//**************************************************************************

#define PACL_WARN(...) \
    do { \
        fprintf(stderr, __VA_ARGS__); \
        log_printf(-1, __VA_ARGS__); \
    } while (0)

//**************************************************************************
// LOOKUP_R - Does the getpwnam_r() style lookup, growing the buffer until it fits.  These are used since the other
//    versions return a buffer shared by every thread.  The caller frees buf, and pw is NULL if it wasn't found
//**************************************************************************

#define LOOKUP_R(call) \
    for (n = 4096; ; n *= 4) { \
        tbx_type_malloc(buf, char, n); \
        pw = NULL; \
        err = call; \
        if ((err != ERANGE) || (n > 16*1024*1024)) break; \
        tbx_free(buf); \
    } \
    if (err != 0) pw = NULL

//**************************************************************************
// _lookup_status - Handles the result of looking up a user or group option's name.  Returns 0 if it was found, -1 if
//    there isn't one, and 1 if the lookup itself failed so it's not known if there is
//**************************************************************************

static int _lookup_status(const char *type, const char *name, int found, int err)
{
    if (found) return(0);

    if ((err == 0) || (err == ENOENT) || (err == ESRCH) || (err == EBADF) || (err == EPERM)) {  //** See the getpwnam_r() man page
        PACL_WARN("WARNING: Ignoring a %s that doesn't exist: %s\n", type, name);
        return(-1);
    }

    PACL_WARN("ERROR: Failed looking up %s: %s errno=%d\n", type, name, err);
    return(1);
}

//**************************************************************************
// _user2uid - converts the user name to a UID.  See _lookup_status() for what's returned
//**************************************************************************

int _user2uid(const char *user, uid_t *uid)
{
    struct passwd pwd, *pw;
    char *buf;
    size_t n;
    int err;

    if (user == NULL) return(-1);
    LOOKUP_R(getpwnam_r(user, &pwd, buf, n, &pw));
    if (pw) *uid = pw->pw_uid;
    tbx_free(buf);
    return(_lookup_status("user", user, (pw != NULL), err));
}

//**************************************************************************
// _uid2name - Returns the UID's user name or NULL if it doesn't have one.  The caller frees it
//**************************************************************************

static char *_uid2name(uid_t uid)
{
    struct passwd pwd, *pw;
    char *buf, *name;
    size_t n;
    int err;

    LOOKUP_R(getpwuid_r(uid, &pwd, buf, n, &pw));
    name = (pw) ? tbx_stk_strdup(pw->pw_name) : NULL;
    tbx_free(buf);
    return(name);
}

//**************************************************************************
// _gid2name - Returns the GID's group name or NULL if it doesn't have one.  The caller frees it
//**************************************************************************

static char *_gid2name(gid_t gid)
{
    struct group grp, *pw;
    char *buf, *name;
    size_t n;
    int err;

    LOOKUP_R(getgrgid_r(gid, &grp, buf, n, &pw));
    name = (pw) ? tbx_stk_strdup(pw->gr_name) : NULL;
    tbx_free(buf);
    return(name);
}

//**************************************************************************
// _id_parse - Converts the option's value to a UID or GID.  Returns 0 on success and 1 if it isn't a valid number
//**************************************************************************

static int _id_parse(const char *key, const char *value, uint32_t *id)
{
    const char *c;
    uint64_t n;

    n = 0;
    c = value;
    if (c) {
        while ((*c == ' ') || (*c == '\t')) c++;
        if ((*c < '0') || (*c > '9')) c = NULL;
    }
    if (c) {
        for (; (*c >= '0') && (*c <= '9') && (n < UINT32_MAX); c++) n = 10*n + (*c - '0');
        while ((*c == ' ') || (*c == '\t')) c++;
        if ((*c == '\0') && (n < UINT32_MAX)) {  //** The largest one means no ID to the kernel
            *id = n;
            return(0);
        }
    }

    fprintf(stderr, "ERROR: %s has to be a number.  Got: %s\n", key, value);
    log_printf(-1, "ERROR: %s has to be a number.  Got: %s\n", key, value);
    return(1);
}


//**************************************************************************
// uid_list_add - Adds a UID to the list if it doesn't already exist
//**************************************************************************

int uid_list_add(uid_t uid, int mode, char *user, fs_acl_t *uid_list, int *n)
{
//    if (_uid_found(*n, uid_list, uid) != -1) return(-1);  //** Already exists so kick out

    uid_list[*n].uid = uid;
    uid_list[*n].mode = mode;
    uid_list[*n].name = user;
    (*n)++;
    return(*n-1);
}

//**************************************************************************
// uid_parse - Adds the UID to the list.  If it's there already it gets the access of both.  Returns 0 on success and 1 if it isn't valid
//**************************************************************************

int uid_parse(const char *key, char *uid_str, int mode, fs_acl_t *uid_list, int *n)
{
    uint32_t uid;
    int i;

    if (_id_parse(key, uid_str, &uid) != 0) return(1);
    i = _uid_found(*n, uid_list, uid);
    if (i == -1) {
        uid_list_add(uid, mode, _uid2name(uid), uid_list, n);
    } else {
        uid_list[i].mode |= mode;
    }
    return(0);
}

//**************************************************************************
// user_parse - Adds the user to the list.  If it's there already it gets the access of both.  Returns 0 on success, also if there's no such user,
//    and 1 if it couldn't be looked up
//**************************************************************************

int user_parse(char *user, int mode, fs_acl_t *uid_list, int *n)
{
    uid_t uid;
    int i, err;

    err = _user2uid(user, &uid);
    if (err != 0) return((err == 1) ? 1 : 0);

    i = _uid_found(*n, uid_list, uid);
    if (i == -1) {
        uid_list_add(uid, mode, tbx_stk_strdup(user), uid_list, n);
    } else {
        uid_list[i].mode |= mode;
    }
    return(0);
}

//**************************************************************************
// _fsgid_found - Scans the GID list to see if it already exists and if so returns 1 otherwise 0
//**************************************************************************

int _fsgid_found(int n, fs_acl_t *gid_list, gid_t gid)
{
    int i;

    for (i=0; i<n; i++) {
        if (gid == gid_list[i].gid) return(i);
    }

    return(-1);
}

//**************************************************************************
// gid_list_add - Adds a GID to the list if it doesn't already exist
//**************************************************************************

int gid_list_add(gid_t gid, int mode, char *group, fs_acl_t *gid_list, int *n)
{
//    if (_fsgid_found(*n, gid_list, gid) != -1) return(-1);  //** Already exists so kick out

    gid_list[*n].gid = gid;
    gid_list[*n].mode = mode;
    gid_list[*n].name = group;

    (*n)++;
    return(*n-1);
}

//**************************************************************************
// gid_parse - Adds the GID to the list.  If it's there already it gets the access of both.  Returns 0 on success and 1 if it isn't valid
//**************************************************************************

int gid_parse(const char *key, char *gid_str, int mode, fs_acl_t *gid_list, int *n)
{
    uint32_t gid;
    int i;

    if (_id_parse(key, gid_str, &gid) != 0) return(1);
    i = _fsgid_found(*n, gid_list, gid);
    if (i == -1) {
        gid_list_add(gid, mode, _gid2name(gid), gid_list, n);
    } else {
        gid_list[i].mode |= mode;
    }
    return(0);
}

//**************************************************************************
// group_parse - Adds the group to the list.  If it's there already it gets the access of both.  Returns 0 on success, also if there's no such group,
//    and 1 if it couldn't be looked up
//**************************************************************************

int group_parse(char *group, int mode, fs_acl_t *gid_list, int *n)
{
    gid_t gid;
    int i, err;

    err = _group2gid(group, &gid);
    if (err != 0) return((err == 1) ? 1 : 0);

    i = _fsgid_found(*n, gid_list, gid);
    if (i == -1) {
        gid_list_add(gid, mode, tbx_stk_strdup(group), gid_list, n);
    } else {
        gid_list[i].mode |= mode;
    }
    return(0);
}

//**************************************************************************
// _flag_parse - Sets the bit if the override option is turned on.  It can be a number, with anything above 0 being on,
//    or yes/no, true/false, and on/off
//**************************************************************************

static void _flag_parse(const char *key, const char *value, int bit, int *flags)
{
    char *end;
    long n;

    end = NULL;
    n = (value) ? strtol(value, &end, 10) : 0;
    if ((end) && (end != value)) {
        while ((*end == ' ') || (*end == '\t')) end++;
        if (*end == '\0') {
            if (n > 0) *flags |= bit;
            return;
        }
    }

    if (value) {
        if ((strcasecmp(value, "yes") == 0) || (strcasecmp(value, "true") == 0) || (strcasecmp(value, "on") == 0)) {
            *flags |= bit;
            return;
        } else if ((strcasecmp(value, "no") == 0) || (strcasecmp(value, "false") == 0) || (strcasecmp(value, "off") == 0)) {
            return;
        }
    }

    PACL_WARN("WARNING: %s should be 0 or 1.  Leaving it off.  Got: %s\n", key, value);
}

//**************************************************************************
// _prefix_ok - Returns 1 if the prefix can match a path.  They're compared to full paths that don't have any empty,
//    "." or ".." components
//**************************************************************************

static int _prefix_ok(const char *prefix)
{
    const char *c, *end;
    int n;

    if (prefix[0] != '/') return(0);
    if (prefix[1] == '\0') return(1);  //** Just the root directory

    for (c = prefix; *c != '\0'; c = end) {
        c++;  //** Skip the '/'
        end = strchrnul(c, '/');
        n = end - c;
        if ((n == 0) || ((n == 1) && (c[0] == '.')) || ((n == 2) && (c[0] == '.') && (c[1] == '.'))) return(0);
    }

    return(1);
}

//**************************************************************************
// guid_set_primary - Sets the primary UIG/GID for the prefix
//**************************************************************************

void guid_set_primary(path_acl_context_t *ctx, path_acl_t *acl)
{
    account2gid_t *a2g;

    if (acl->lfs_gid != _pa_guid_unused) goto set_uid;

    //** Check if there is a default from the account->GID mappings
    if (acl->lfs_account) {
        a2g = apr_hash_get(ctx->a2gid_hash, acl->lfs_account, APR_HASH_KEY_STRING);
        if (a2g) {
            if (a2g->lfs_gid != _pa_guid_unused) {
                acl->lfs_gid = a2g->lfs_gid;
                goto set_uid;
            }
        }
    }

    //** So just use the process GID
    acl->lfs_gid = getgid();

set_uid:
    if (acl->lfs_uid == _pa_guid_unused) {
        acl->lfs_uid = getuid();
    }
}

//**************************************************************************
// lfs_add_account_mappings - Adds the account mappings to the GID list's for use by LFS and the FS
//**************************************************************************

void lfs_add_account_mappings(path_acl_context_t *ctx, path_acl_t *acl)
{
    int i, j, k, n_gid;
    account2gid_t *a2g;
    fs_acl_t *gid_list;

    //** Make a list big enough for what we have and everything the accounts could add
    n_gid = (acl->gid_map) ? acl->gid_map->n : 0;
    for (j=0; j<acl->n_account; j++) {
        a2g = apr_hash_get(ctx->a2gid_hash, acl->account[j].account, APR_HASH_KEY_STRING);
        if (a2g) n_gid += a2g->n_gid;
    }
    tbx_type_malloc_clear(gid_list, fs_acl_t, n_gid+1);

    //** Copy the existing list
    n_gid = 0;
    acl->gid_account_start = 0;
    if (acl->gid_map) {
        n_gid = acl->gid_map->n;
        acl->gid_account_start = n_gid;
        if (n_gid > 0) memcpy(gid_list, acl->gid_map->id, sizeof(fs_acl_t)*n_gid);
    }
    for (j=0; j<acl->n_account; j++) {
        a2g = apr_hash_get(ctx->a2gid_hash, acl->account[j].account, APR_HASH_KEY_STRING);
        if (!a2g) continue;  //** Skip if no entry
        for (k=0; k<a2g->n_gid; k++) {
            i = _fsgid_found(n_gid, gid_list, a2g->gid[k]);
            if (i == -1) {
                gid_list_add(a2g->gid[k], acl->account[j].mode, _gid2name(a2g->gid[k]), gid_list, &n_gid);
            } else {
                gid_list[i].mode |= acl->account[j].mode;
            }
        }
    }

    if (n_gid > 0) { //** Store the new list
        if (acl->gid_map) tbx_free(acl->gid_map);
        tbx_malloc(acl->gid_map, sizeof(fs_acl_list_t) + n_gid*sizeof(fs_acl_t));
        memcpy(acl->gid_map->id, gid_list, sizeof(fs_acl_t)*n_gid);
        acl->gid_map->n = n_gid;
    }
    tbx_free(gid_list);
}

//**************************************************************************
// _group_n_ele - Returns the number of elements in the INI group
//**************************************************************************

static int _group_n_ele(tbx_inip_group_t *ig)
{
    tbx_inip_element_t *ele;
    int n;

    n = 0;
    for (ele = tbx_inip_ele_first(ig); ele != NULL; ele = tbx_inip_ele_next(ele)) n++;
    return(n);
}

//**************************************************************************
// _id_list_destroy - Frees a UID/GID list and the names in it
//**************************************************************************

static void _id_list_destroy(fs_acl_t *list, int n)
{
    int i;

    for (i=0; i<n; i++) {
        if (list[i].name) tbx_free(list[i].name);
    }
    tbx_free(list);
}

//**************************************************************************
// prefix_account_parse - Parse the INI file and populates the
//     prefix/account associations.  Returns 0 on success.  A file without
//     a [path_acl_default] or with a value that isn't valid is an error.
//     NOTE: The INI file if from the LIO context and persists for
//           duration of the program so no need to dup strings
//**************************************************************************

int prefix_account_parse(path_acl_context_t *pa, tbx_inip_file_t *fd)
{
    path_acl_t *acl;
    tbx_inip_group_t *ig;
    tbx_inip_element_t *ele;
    char *key, *value, *prefix, *other_mode, *lfs;
    tbx_stack_t *stack, *acl_stack;
    int i, j, k, n, def, match, n_uid, n_gid, err, override_mode;
    uid_t lfs_uid, uid;
    gid_t lfs_gid, gid;
    fs_acl_t *uid_list, *gid_list;
    char *nfs4_dir, *nfs4_file, *nfs4_exec;

    err = 0;

    stack = tbx_stack_new();
    acl_stack = tbx_stack_new();

    ig = tbx_inip_group_first(fd);
    while (ig != NULL) {
        if ((strcmp("path_acl", tbx_inip_group_get(ig)) == 0) ||
            (strcmp("path_acl_default", tbx_inip_group_get(ig)) == 0)) { //** Got a prefix
            ele = tbx_inip_ele_first(ig);
            other_mode = NULL;
            prefix = NULL;
            def = 0;
            if (strcmp("path_acl_default", tbx_inip_group_get(ig)) == 0) {
                prefix = "DEFAULT";
                def = 1;
            }
            lfs = NULL;
            lfs_uid = _pa_guid_unused; n_uid = 0;
            lfs_gid = _pa_guid_unused; n_gid = 0;
            nfs4_dir = nfs4_file = nfs4_exec = NULL;
            override_mode = 0;
            n = _group_n_ele(ig);  //** Each element adds at most 1 ID
            tbx_type_malloc_clear(uid_list, fs_acl_t, n+1);
            tbx_type_malloc_clear(gid_list, fs_acl_t, n+1);
            while (ele != NULL) {
                key = tbx_inip_ele_get_key(ele);
                value = tbx_inip_ele_get_value(ele);
                if (strcmp(key, "prefix") == 0) {  //** Got the path prefix
                    prefix = value;
                } else if (strncmp(key, "account", 7) == 0) { //** Got an account
                    if ((strcmp(key, "account") == 0) || (strcmp(key, "account(rw)") == 0) || (strcmp(key, "account(r)") == 0)) {
                        tbx_stack_push(stack, key);
                        tbx_stack_push(stack, value);
                    } else {
                        PACL_WARN("WARNING: Ignoring an unknown account option: %s = %s\n", key, value);
                    }
                } else if (strcmp(key, "other") == 0) {  //** Only used for defaults
                    other_mode = value;
                    if ((value == NULL) || ((strcmp(value, "r") != 0) && (strcmp(value, "rw") != 0))) {
                        fprintf(stderr, "ERROR: other has to be r or rw.  Leave it out for no access.  prefix=%s other=%s\n", prefix, value);
                        log_printf(-1, "ERROR: other has to be r or rw.  Leave it out for no access.  prefix=%s other=%s\n", prefix, value);
                        err = 1;
                    }
                } else if (strcmp(key, "lfs_account") == 0) {  //** Only used with LFS
                    lfs = value;
                } else if (strcmp(key, "lfs_uid") == 0) { //** Got the default UID for LFS
                    err |= _id_parse(key, value, &lfs_uid);
                } else if (strcmp(key, "lfs_user") == 0) { //** Got the default User for LFS
                    k = _user2uid(value, &uid);
                    if (k == 0) lfs_uid = uid;
                    if (k == 1) err = 1;
                } else if (strcmp(key, "lfs_gid") == 0) { //** Got the default GID for LFS
                    err |= _id_parse(key, value, &lfs_gid);
                } else if (strcmp(key, "lfs_group") == 0) { //** Got the default Group for LFS
                    k = _group2gid(value, &gid);
                    if (k == 0) lfs_gid = gid;
                    if (k == 1) err = 1;
                } else if ((strcmp(key, "user") == 0) || (strcmp(key, "user(rw)") == 0)) {
                    err |= user_parse(value, PACL_MODE_RW, uid_list, &n_uid);
                } else if (strcmp(key, "user(r)") == 0) {
                    err |= user_parse(value, PACL_MODE_READ, uid_list, &n_uid);
                } else if ((strcmp(key, "uid") == 0) || (strcmp(key, "uid(rw)") == 0)) {
                    err |= uid_parse(key, value, PACL_MODE_RW, uid_list, &n_uid);
                } else if (strcmp(key, "uid(r)") == 0) {
                    err |= uid_parse(key, value, PACL_MODE_READ, uid_list, &n_uid);
                } else if ((strcmp(key, "group") == 0) || (strcmp(key, "group(rw)") == 0)) {
                    err |= group_parse(value, PACL_MODE_RW, gid_list, &n_gid);
                } else if (strcmp(key, "group(r)") == 0) {
                    err |= group_parse(value, PACL_MODE_READ, gid_list, &n_gid);
                } else if ((strcmp(key, "gid") == 0) || (strcmp(key, "gid(rw)") == 0)) {
                    err |= gid_parse(key, value, PACL_MODE_RW, gid_list, &n_gid);
                } else if (strcmp(key, "gid(r)") == 0) {
                    err |= gid_parse(key, value, PACL_MODE_READ, gid_list, &n_gid);
                } else if (strcmp(key, "nfs4_dir") == 0) {
                    if (pa->nfs4_enable) {
                        if (nfs4_dir) tbx_free(nfs4_dir);
                        nfs4_dir = tbx_stk_strdup(value);
                        tbx_stk_string_remove_space(nfs4_dir);
                    }
                } else if (strcmp(key, "nfs4_file") == 0) {
                    if (pa->nfs4_enable) {
                        if (nfs4_file) tbx_free(nfs4_file);
                        nfs4_file = tbx_stk_strdup(value);
                        tbx_stk_string_remove_space(nfs4_file);
                    }
                } else if (strcmp(key, "nfs4_exec") == 0) {
                    if (pa->nfs4_enable) {
                        if (nfs4_exec) tbx_free(nfs4_exec);
                        nfs4_exec = tbx_stk_strdup(value);
                        tbx_stk_string_remove_space(nfs4_exec);
                    }
                } else if (strcmp(key, "perms_override") == 0) {
                    _flag_parse(key, value, PACL_MODE_PERMS, &override_mode);
                } else if (strcmp(key, "posix_override") == 0) {
                    _flag_parse(key, value, PACL_MODE_POSIX, &override_mode);
                } else if (strcmp(key, "noposix_override") == 0) {
                    _flag_parse(key, value, PACL_MODE_NOPOSIX, &override_mode);
                } else if (strcmp(key, "nfs4_override") == 0) {
                    _flag_parse(key, value, PACL_MODE_NFS4, &override_mode);
                } else if (strcmp(key, "nonfs4_override") == 0) {
                    _flag_parse(key, value, PACL_MODE_NONFS4, &override_mode);
                } else {  //** Unknown option so just report it
                    PACL_WARN("WARNING: Ignoring an unknown option: %s = %s\n", key, value);
                }

                ele = tbx_inip_ele_next(ele);
            }

            //** Make sure we have a default mapping if needed
            if ((prefix) && (tbx_stack_count(stack)>0)) { //** Got a valid entry
                tbx_type_malloc_clear(acl, path_acl_t, 1);
                n = tbx_stack_count(stack)/2;
                tbx_type_malloc_clear(acl->account, account_acl_t, n);
                acl->override_mode = override_mode;
                acl->acl_text[ACL_NFS4_DIR] = nfs4_dir;
                acl->acl_text[ACL_NFS4_FILE] = nfs4_file;
                acl->acl_text[ACL_NFS4_EXEC] = nfs4_exec;
                acl->prefix = tbx_stk_strdup(prefix);
                acl->n_prefix = strlen(prefix);
                while ((acl->n_prefix > 1) && (acl->prefix[acl->n_prefix-1] == '/')) {  //** Paths don't end with a '/'
                    acl->n_prefix--;
                    acl->prefix[acl->n_prefix] = '\0';
                }
                if ((def == 0) && (_prefix_ok(acl->prefix) == 0)) {
                    PACL_WARN("ERROR: The prefix has to be a full path without any //, . or .. in it: %s\n", prefix);
                    err = 1;
                }
                for (i=0; i<n; i++) {  //** One listed more than once gets the access of all its entries
                    value = tbx_stack_pop(stack);
                    k = (strcmp(tbx_stack_pop(stack), "account(r)") == 0) ? PACL_MODE_READ : PACL_MODE_RW;
                    for (j=0; j<acl->n_account; j++) {
                        if (strcmp(acl->account[j].account, value) == 0) break;
                    }
                    if (j == acl->n_account) {
                        acl->account[j].account = tbx_stk_strdup(value);
                        acl->n_account++;
                    }
                    acl->account[j].mode |= k;
                }
                if (other_mode) acl->other_mode = (strcmp(other_mode, "rw") == 0) ? PACL_MODE_RW : PACL_MODE_READ;
                if (def == 1) {
                    if (pa->pacl_default) {
                        log_printf(-1, "ERROR: More than 1 [path_acl_default].  Using the last one\n");
                        prefix_destroy(pa->pacl_default);
                    }
                    pa->pacl_default = acl;
                } else {
                    tbx_stack_push(acl_stack, acl);
                }
                if (lfs) {
                    acl->lfs_account = tbx_stk_strdup(lfs);
                }

                acl->lfs_uid = lfs_uid;
                if (n_uid > 0) {
                    tbx_malloc(acl->uid_map, sizeof(fs_acl_list_t) + n_uid * sizeof(fs_acl_t));
                    acl->uid_map->n = n_uid;
                    memcpy(acl->uid_map->id, uid_list, sizeof(fs_acl_t)*n_uid);
                    n_uid = 0;  //** It has the names now
                }
                acl->lfs_gid = lfs_gid;
                if (n_gid > 0) {
                    tbx_malloc(acl->gid_map, sizeof(fs_acl_list_t) + n_gid * sizeof(fs_acl_t));
                    acl->gid_map->n = n_gid;
                    memcpy(acl->gid_map->id, gid_list, sizeof(fs_acl_t)*n_gid);
                    n_gid = 0;  //** It has the names now
                }
            } else {
                log_printf(-1, "ERROR: Missing fields! prefix=%s stack_count(accounts)=%d\n", prefix, tbx_stack_count(stack));
                err = 1;
                tbx_stack_empty(stack, 0);
                if (nfs4_dir) tbx_free(nfs4_dir);
                if (nfs4_file) tbx_free(nfs4_file);
                if (nfs4_exec) tbx_free(nfs4_exec);
            }
            _id_list_destroy(uid_list, n_uid);
            _id_list_destroy(gid_list, n_gid);
        }

        ig = tbx_inip_group_next(ig);
    }

    if (pa->pacl_default == NULL) {
        fprintf(stderr, "ERROR: There's no [path_acl_default] section!\n");
        log_printf(-1, "ERROR: There's no [path_acl_default] section!\n");
        err = 1;
    }

    //** Convert the ACL stack to an array and sort it.
    pa->n_path_acl = tbx_stack_count(acl_stack);
    tbx_type_malloc_clear(pa->path_acl, path_acl_t *, pa->n_path_acl);
    for (i=0; i<pa->n_path_acl; i++) {
        pa->path_acl[i] = tbx_stack_pop(acl_stack);
        pa->path_acl[i]->nested_primary = -1;
        pa->path_acl[i]->nested_parent = -1;

        if ((pa->nfs4_enable) && (pa->pacl_default)) {
            for (j=ACL_NFS4_START; j<ACL_MAX; j++) {  //** Use the default's for the ones it doesn't have
                if ((pa->path_acl[i]->acl_text[j] == NULL) && (pa->pacl_default->acl_text[j])) {
                    pa->path_acl[i]->acl_text[j] = tbx_stk_strdup(pa->pacl_default->acl_text[j]);
                }
            }
        }
    }
    qsort_r(pa->path_acl, pa->n_path_acl, sizeof(path_acl_t *), pacl_sort_fn, NULL);

    //** Each prefix can only have 1 section.  They're sorted so any others are next to it
    for (i=1; i<pa->n_path_acl; i++) {
        if (strcmp(pa->path_acl[i-1]->prefix, pa->path_acl[i]->prefix) == 0) {
            fprintf(stderr, "ERROR: More than 1 [path_acl] section for prefix=%s\n", pa->path_acl[i]->prefix);
            log_printf(-1, "ERROR: More than 1 [path_acl] section for prefix=%s\n", pa->path_acl[i]->prefix);
            err = 1;
        }
    }

    //** check for nested ACLs and annotate as needed
    pa->n_lut = 0;
    tbx_type_malloc_clear(pa->lut, int, pa->n_path_acl);
    for (i=0; i<pa->n_path_acl; i++) {
        match = -1;
        if (pa->path_acl[i]->nested_primary == -1) pa->path_acl[i]->nested_primary = i;
        pa->path_acl[i]->rlut = pa->n_lut;
        for (j=i+1; j<pa->n_path_acl; j++) {
            //** check if the base prefixes match based on parent string
            if (_pacl_path_cmp(pa->path_acl[i]->prefix, pa->path_acl[j]->prefix, pa->path_acl[i]->n_prefix) != 0) break;

            //** Ok they match so it could be a similar prefix
            //** Check to make sure the next char is a '/' otherwise it's a similar name
            k = pa->path_acl[i]->n_prefix;
            if ((pa->path_acl[j]->n_prefix > k) && (pa->path_acl[j]->prefix[k] != '/')) {
                break;
            }

            if (pa->path_acl[j]->nested_primary == -1) pa->path_acl[j]->nested_primary = i;
            pa->path_acl[j]->nested_parent = i;
            if (pacl_compare_nested_acls(pa->path_acl[i], pa->path_acl[j]) != 0) {
                log_printf(-1, "ERROR: bad nested ACLs! prefix=%s prefix_nested=%s\n", pa->path_acl[i]->prefix, pa->path_acl[j]->prefix);
                tbx_log_flush();
                err = 1;
                goto finished;
            }
            match = j;
        }

        pa->path_acl[i]->nested_end = match;
        if (match == -1) {
            pa->lut[pa->n_lut] = pa->path_acl[i]->nested_primary;
            pa->n_lut++;
        }
    }

finished:
    //** Clean up
    tbx_stack_free(stack, 0);
    tbx_stack_free(acl_stack, 0);

    return(err);
}

//**************************************************************************
// _gid_found - Scans the GID list to see if it already exists and if so returns 1 otherwise 0
//**************************************************************************

int _gid_found(int n, gid_t *gid_list, gid_t gid)
{
    int i;

    for (i=0; i<n; i++) {
        if (gid == gid_list[i]) return(1);
    }

    return(0);
}

//**************************************************************************
// _group2gid - converts the group name to a GID.  See _lookup_status() for what's returned
//**************************************************************************

int _group2gid(const char *group, gid_t *gid)
{
    struct group grp, *pw;
    char *buf;
    size_t n;
    int err;

    if (group == NULL) return(-1);
    LOOKUP_R(getgrnam_r(group, &grp, buf, n, &pw));
    if (pw) *gid = pw->gr_gid;
    tbx_free(buf);
    return(_lookup_status("group", group, (pw != NULL), err));
}

//**************************************************************************
// gid2account_parse - Make the GID -> account mappings.  Returns 0 on success and 1 if a GID isn't valid or a group
//     couldn't be looked up.  An account's sections are combined and the first lfs_gid is used.
//     NOTE: The INI file if from the LIO context and persists for
//           duration of the program so no need to dup strings
//**************************************************************************

int gid2account_parse(path_acl_context_t *pa, tbx_inip_file_t *fd)
{
    tbx_inip_group_t *ig;
    tbx_inip_element_t *ele;
    char *key, *value, *account;
    tbx_stack_t *a2g_stack;
    gid_t *gid_list, lfs_gid, g;
    int n, err, got_lfs_gid;
    account2gid_t *a2g;
    int i, k;

    err = 0;
    a2g_stack = tbx_stack_new();

    ig = tbx_inip_group_first(fd);
    while (ig != NULL) {
        if (strcmp("path_acl_mapping", tbx_inip_group_get(ig)) == 0) { //** Got a prefix
            ele = tbx_inip_ele_first(ig);
            account = NULL;
            got_lfs_gid = 0;
            lfs_gid = 0;
            n = 0;
            tbx_type_malloc_clear(gid_list, gid_t, _group_n_ele(ig)+1);  //** Each element adds at most 1 GID
            while (ele != NULL) {
                key = tbx_inip_ele_get_key(ele);
                value = tbx_inip_ele_get_value(ele);
                if (strcmp(key, "account") == 0) {  //** Got the account
                    account = value;
                } else if (strcmp(key, "gid") == 0) { //** Got a GID
                    if (_id_parse(key, value, &g) != 0) {
                        err = 1;
                    } else if (_gid_found(n, gid_list, g) == 0) {
                        gid_list[n] = g;
                        n++;
                    }
                } else if (strcmp(key, "lfs_gid") == 0) { //** Got the default GID for LFS
                    if (_id_parse(key, value, &g) != 0) {
                        err = 1;
                    } else {
                        if (_gid_found(n, gid_list, g) == 0) {
                            gid_list[n] = g;
                            n++;
                        }
                        lfs_gid = g;
                        got_lfs_gid = 1;
                    }
                } else if (strcmp(key, "group") == 0) { //** Got a group name
                    k = _group2gid(value, &g);
                    if (k == 1) err = 1;
                    if (k == 0) {
                        if (_gid_found(n, gid_list, g) == 0) {
                            gid_list[n] = g;
                            n++;
                        }
                    }
                } else if (strcmp(key, "lfs_group") == 0) { //** Got an LFS group name
                    k = _group2gid(value, &g);
                    if (k == 1) err = 1;
                    if (k == 0) {
                        if (_gid_found(n, gid_list, g) == 0) {
                            gid_list[n] = g;
                            n++;
                        }
                        lfs_gid = g;
                        got_lfs_gid = 1;
                    }
                } else {
                    PACL_WARN("WARNING: Ignoring an unknown [path_acl_mapping] option: %s = %s\n", key, value);
                }

                ele = tbx_inip_ele_next(ele);
            }

            if ((account) && (n>0)) {
                a2g = apr_hash_get(pa->a2gid_hash, account, APR_HASH_KEY_STRING);
                if (a2g == NULL) {
                    tbx_type_malloc_clear(a2g, account2gid_t, 1);
                    a2g->account = tbx_stk_strdup(account);
                    a2g->lfs_gid = gid_list[0];
                    apr_hash_set(pa->a2gid_hash, a2g->account, APR_HASH_KEY_STRING, a2g);
                    tbx_stack_push(a2g_stack, a2g);
                }
                if ((got_lfs_gid) && (a2g->got_lfs_gid == 0)) {
                    a2g->lfs_gid = lfs_gid;
                    a2g->got_lfs_gid = 1;
                }

                //** Add the ones it doesn't have
                tbx_type_realloc(a2g->gid, gid_t, a2g->n_gid + n);
                for (i=0; i<n; i++) {
                    if (_gid_found(a2g->n_gid, a2g->gid, gid_list[i]) == 0) {
                        a2g->gid[a2g->n_gid] = gid_list[i];
                        a2g->n_gid++;
                    }
                }
            } else {
                PACL_WARN("WARNING: Ignoring a [path_acl_mapping] that needs an account and at least 1 GID.  account=%s n_gid=%d\n", ((account) ? account : "none"), n);
            }
            tbx_free(gid_list);
        }

        ig = tbx_inip_group_next(ig);
    }

    pa->n_a2gid = tbx_stack_count(a2g_stack);
    tbx_type_malloc_clear(pa->a2gid, account2gid_t *, pa->n_a2gid);
    for (i=0; i<pa->n_a2gid; i++) {
        pa->a2gid[i] = tbx_stack_pop(a2g_stack);
    }
    for (i=pa->n_a2gid-1; i>=0; i--) {  //** The keys are in the GID lists so they can't change after this.  It's in the file's order
        a2g = pa->a2gid[i];
        for (k=0; k<a2g->n_gid; k++) apr_hash_set(pa->gid2acct_hash, a2g->gid + k, sizeof(gid_t), a2g);
    }
    tbx_stack_free(a2g_stack, 0);

    return(err);
}

//**************************************************************************
// pacl_override_settings - Returns the ACL override settings over the default and all the prefixes
//**************************************************************************

int pacl_override_settings(path_acl_context_t *pa)
{
    int i, override;
    path_acl_t *acl;

    override = 0;
    if (pa == NULL) return(0);  //** No path ACLs are loaded
    for (i=-1; i<pa->n_path_acl; i++) {
        acl = (i == -1) ? pa->pacl_default : pa->path_acl[i];
        if (acl->override_mode & PACL_MODE_PERMS) override |= PACL_MODE_PERMS;
        if (acl->override_mode & PACL_MODE_POSIX) override |= PACL_MODE_POSIX;
        if (acl->override_mode & PACL_MODE_NFS4) override |= PACL_MODE_NFS4;
    }

    return(override);
}

//**************************************************************************
// pacl_create - Creates a Path ACL structure
//    This parse all [path_acl] and [path_acl_mapping] sections in the INI file
//    to create the structure.  The format for each section type are defined below.
//    Multiple account, user, group, uid, and gid entries are allowed in [path_acl] sections.
//    If no default user or group is specified then the calling process user/group is used.
//
//    NOTE: The prefixes can be nested as long as the resulting ACLs are restrictive
//          The GID->account mapping must be unique!
//          There must be a [path_acl_default] section, and only 1 [path_acl] section for each prefix.
//          The uid and gid options have to be numbers.  An account, user or group listed more than once gets the access of all its entries,
//          including any from the account mappings.
//          Users, groups and options that don't exist are ignored with a warning.  If a name can't be looked up, like
//          when the name service is down, it's an error.
//
//    [path_acl_default]
//    other=r|rw            #Access for everyone else.  Leave it out for none.  Also valid in [path_acl]
//    account=<account>     #At least 1 is needed.  The other [path_acl] options except prefix are also valid
//
//    [path_acl]
//    prefix=<prefix>       #Full path without any //, . or .. in it.  Applies to it and everything under it.  "/" is just the root directory itself
//    perms_override = 1 #Optional flag to tell the calling program overriding UID/GID/PERMS is wanted
//    posix_override = 1 #Optional flag to tell the calling program overriding POSIX ACLs is wanted
//    noposix_override = 1 #Optional flag to tell the calling program to NOT return the constructed POSIXACLs
//    nfs4_override = 1  #Optional flag to tell the calling program overriding NFSv4 ACLs is wanted
//    nonfs4_override = 1  #Optional flag to tell the calling program to NOT return the constructed NFSv4 ACLs
//    lfs_account=<account> #Optional default account reported by FUSE. Must still have an "account" entry
//    account =<account_1>   # Same as "(rw)"
//    account(r)=<account_2>
//    ...
//    account(rw)=<account_N>
//    lfs_user = <user>   #Optionial default owner reported by FUSE.  Must still have a user/uid entry
//    lfs_uid = <uid>     #Optionial default owner UID reported by FUSE.  Must still have a user/uid entry.  Without one the owner has the same access as other.
//    lfs_group = <group> #Optionial default group owner reported by FUSE.  Must still have a group/gid entry. Overrides lfs_account.
//    lfs_gid = <gid>     #Optionial default group owner GID reported by FUSE.  Must still have a group/gid entry. Overrides lfs_account.  Without one the group has the same access as other.
//    user = <user>       #Local user access.  No modifier means full R/W access. Valid modifiers user(r), user(rw).
//    uid = <uid>         #Local user UID access.  No modifier means full R/W access. Valid modifiers uid(r), uid(rw).
//    group = <group>     #Local group access.  No modifier means full R/W access. Valid modifiers group(r), group(rw).
//    gid = <gid>         #Local group UID access.  No modifier means full R/W access. Valid modifiers gid(r), gid(rw).
//    nfs4_dir = <NFSv4 ACE>  #NFSv4 ACL for directories.  If they're enabled all 3 are needed, here or in [path_acl_default]
//    nfs4_file = <NFSv4 ACE>  #NFSv4 ACL for files
//    nfs4_exec = <NFSv4 ACE>  #NFSv4 ACL for executable files
//
//    [path_acl_mapping]     #An account can have more than 1 of these.  They're combined and the first lfs_gid is used
//    account=<account>
//    lfs_gid=<gid_1>  #This is used for the FUSE group ownership
//    ...
//    gid=<gid_N>
//
//**************************************************************************

path_acl_context_t *pacl_create(tbx_inip_file_t *fd, char *fname_lfs_acls, int nfs4_enable)
{
    path_acl_context_t *pa;
    char fname[4096];
    int i;

    log_printf(10, "Loading PACL's\n");

    //** Create the structure
    tbx_type_malloc_clear(pa, path_acl_context_t, 1);
    assert_result(tbx_apr_pool_create(&(pa->mpool), NULL), APR_SUCCESS);
    pa->gid2acct_hash = apr_hash_make(pa->mpool);
    pa->a2gid_hash = apr_hash_make(pa->mpool);
    pa->hints_hash = apr_hash_make(pa->mpool);
    pa->dt_hint_cache = PA_HINT_TIMEOUT;
    pa->id = tbx_atomic_inc(_pacl_last_id) + 1;  //** It returns the old value and 0 means no rules
    pa->nfs4_enable = nfs4_enable;    //** If this is set then we add NFS4 ACLs and also throw errors if hit

    //**Now populate it
    if (prefix_account_parse(pa, fd) != 0) { //** Add the prefix/account associations
        fprintf(stderr, "ERROR: prefix_account_parse() failed!\n"); fflush(stderr);
        log_printf(0, "ERROR: prefix_account_parse() failed!\n"); tbx_log_flush();
        pacl_destroy(pa);  //** Got an error so cleanup and kick out
        return(NULL);
    }
    if (gid2account_parse(pa, fd) != 0) {  //** And the GID->Account mappings, if any exist
        fprintf(stderr, "ERROR: gid2account_parse() failed!\n"); fflush(stderr);
        log_printf(0, "ERROR: gid2account_parse() failed!\n"); tbx_log_flush();
        pacl_destroy(pa);
        return(NULL);
    }

    for (i=0; i<pa->n_path_acl; i++) {
        lfs_add_account_mappings(pa, pa->path_acl[i]);  //** Add the account's GIDs to the GID lists for use by LFS and the FS layer
        guid_set_primary(pa, pa->path_acl[i]);         //** Set the default UID/GID if not specified
    }
    lfs_add_account_mappings(pa, pa->pacl_default);
    guid_set_primary(pa, pa->pacl_default);

    fname[sizeof(fname)-1] = 0;
    if (fname_lfs_acls) {
        snprintf(fname, sizeof(fname)-1, "%s.XXXXXX", fname_lfs_acls);
        pa->fname_acl = tbx_stk_strdup(fname);
        if (pacl_lfs_acls_generate(pa) != 0) {
            fprintf(stderr, "ERROR: pacl_lfs_acls_genereate() failed! fname=%s\n", fname);  fflush(stderr);
            log_printf(0, "ERROR: pacl_lfs_acls_genereate() failed! fname=%s\n", fname);  tbx_log_flush();
            pacl_destroy(pa);
            return(NULL);
        }
    }


    return(pa);
}

//**************************************************************************
// facl_destroy - Frees the mem associated with the FUSE ACL
//**************************************************************************

void facl_destroy(fuse_acl_t *facl)
{
    int i;

    if (!facl) return;

    for (i=0; i<ACL_MAX; i++) {
        if (facl->acl[i]) tbx_free(facl->acl[i]);
     }
     tbx_free(facl);
}

//**************************************************************************
// prefix_destroy
//**************************************************************************

void prefix_destroy(path_acl_t *acl)
{
    int i;

    log_printf(10, "prefix=%s lfs_acl=%p\n", acl->prefix, acl->lfs_acl);
    facl_destroy(acl->lfs_acl);
    for (i=0; i<ACL_MAX; i++) {
        if (acl->acl_text[i]) tbx_free(acl->acl_text[i]);
    }
    if (acl->uid_map) {
        for (i=0; i<acl->uid_map->n; i++) {
            if (acl->uid_map->id[i].name) tbx_free(acl->uid_map->id[i].name);
        }
        tbx_free(acl->uid_map);
    }

    if (acl->gid_map) {
        for (i=0; i<acl->gid_map->n; i++) {
            if (acl->gid_map->id[i].name) tbx_free(acl->gid_map->id[i].name);
        }
        tbx_free(acl->gid_map);
    }

    if (acl->prefix) tbx_free(acl->prefix);
    for (i=0; i<acl->n_account; i++) {
        tbx_free(acl->account[i].account);
    }
    if (acl->lfs_account) tbx_free(acl->lfs_account);
    tbx_free(acl->account);
    tbx_free(acl);
}

//**************************************************************************
// pacl_destroy - Destroy the Path ACL structure
//**************************************************************************

void pacl_destroy(path_acl_context_t *pa)
{
    account2gid_t *a2g;
    int i;
    apr_ssize_t hlen;
    apr_hash_index_t *hi;
    pa_hint_t *hint;

    if (pa == NULL) return;  //** None were loaded

    //** Free the hints.  One that's in use is freed when it's released.  Hints don't point to anything in the PA
    for (hi=apr_hash_first(NULL, pa->hints_hash); hi != NULL; hi = apr_hash_next(hi)) {
        apr_hash_this(hi, NULL, &hlen, (void **)&hint);
        if (hint->inuse == 0) {
            tbx_free(hint);
        } else {
            hint->to_release = 1;
        }
    }

    log_printf(10, "n_path_acl=%d\n", pa->n_path_acl);
    if (pa->pacl_default) prefix_destroy(pa->pacl_default);
    if (pa->lut) tbx_free(pa->lut);

    //** Tear down the Path ACL list strcture
    for (i=0; i<pa->n_path_acl; i++) {
        prefix_destroy(pa->path_acl[i]);
    }
    tbx_free(pa->path_acl);

    //** And the LFS account2gid mappings
    if (pa->fname_acl) tbx_free(pa->fname_acl);
    for (i=0; i<pa->n_a2gid; i++) {
        a2g = pa->a2gid[i];
        tbx_free(a2g->account);
        tbx_free(a2g->gid);
        tbx_free(a2g);
    }
    tbx_free(pa->a2gid);

    //** This also destroys the hash
    tbx_apr_pool_destroy(pa->mpool);

    //** and container
    tbx_free(pa);
}

//**************************************************************************
// pacl_facl_print - Prints the FUSE ACL to the FD
//**************************************************************************

void pacl_acl_print(path_acl_t *acl, fuse_acl_t *facl, const char *text_prefix, FILE *fd)
{
    char *user, *group;
    int i;

    //** Print the LStore ACL info
    for (i=0; i<acl->n_account; i++) {
        fprintf(fd, "%saccount(%s) = %s\n", text_prefix, ((acl->account[i].mode == PACL_MODE_READ) ? "r" : "rw"), acl->account[i].account);
    }

    //** Now the FUSE ACL's
    group = _gid2name(facl->gid_primary);
    user = _uid2name(facl->uid_primary);
    fprintf(fd, "%sperms_override=%d posix_override=%d nfs4_override=%d\n", text_prefix, IS_SET(acl->override_mode, PACL_MODE_PERMS),
        IS_SET(acl->override_mode, PACL_MODE_POSIX), IS_SET(acl->override_mode, PACL_MODE_NFS4));
    if (user) {
        fprintf(fd, "%suser=%s ", text_prefix, user);
        tbx_free(user);
    } else {
        fprintf(fd, "%suser=%u ", text_prefix, facl->uid_primary);
    }
    if (group) {
        fprintf(fd, "group=%s\n", group);
        tbx_free(group);
    } else {
        fprintf(fd, "group=%u\n", facl->gid_primary);
    }
    fprintf(fd, "%sPOSIX_DIR:  %s\n", text_prefix, acl->acl_text[ACL_POSIX_DIR]);
    fprintf(fd, "%sPOSIX_FILE:  %s\n", text_prefix, acl->acl_text[ACL_POSIX_FILE]);
    fprintf(fd, "%sPOSIX_EXEC:  %s\n", text_prefix, acl->acl_text[ACL_POSIX_EXEC]);

    if (acl->acl_text[ACL_NFS4_DIR]) {
        fprintf(fd, "%sNFS4_DIR:  %s\n", text_prefix, acl->acl_text[ACL_NFS4_DIR]);
        fprintf(fd, "%sNFS4_FILE:  %s\n", text_prefix, acl->acl_text[ACL_NFS4_FILE]);
        fprintf(fd, "%sNFS4_EXEC:  %s\n", text_prefix, acl->acl_text[ACL_NFS4_EXEC]);
    }
    fprintf(fd, "\n");
}

//**************************************************************************
// pacl_path_probe_recurse - Recurses print the PACL tree
//**************************************************************************

void pacl_path_probe_recurse(path_acl_context_t *pa, path_acl_t *acl, int index, FILE *fd)
{
    if (acl->nested_parent != -1 ) {
        pacl_path_probe_recurse(pa, pa->path_acl[acl->nested_parent], acl->nested_parent, fd);
    }

    fprintf(fd, "%4d: %s  nested_parent=%d nested_end=%d\n", index, acl->prefix, acl->nested_parent, acl->nested_end);
}


//**************************************************************************
// pacl_path_probe - Dumps information about the prefix the path maps to
//   Prints details to the given fd if provided and returns an index representing
//   which internal prefix it maps to or -1 if the default is hit
//**************************************************************************

int pacl_path_probe(path_acl_context_t *pa, const char *prefix, int do_acl_tree, FILE *fd, int seed)
{
    int exact, got_default, index;
    path_acl_t *acl;

    index = seed;
    acl = pacl_search(pa, prefix, &exact, &got_default, &index);

    if (do_acl_tree == 0) {
        fprintf(fd, "  Prefix: %s\n", acl->prefix);
        fprintf(fd, "  exact=%d got_default=%d index=%d\n", exact, got_default, index);
        return(index);
    }

    //** If we made it here they want the annotated tree
    if (got_default == 0) {
        pacl_path_probe_recurse(pa, acl, index, fd);
    } else {
        fprintf(fd, "DEFAULT\n");
    }
    fprintf(fd, "USER: %s\n", prefix);

    return(index);
}

//**************************************************************************
// pacl_print_tree - Prints the ACL tree.  The POSIX ACLs have to have been made when it was loaded.
//**************************************************************************

int pacl_print_tree(path_acl_context_t *pa, const char *prefix, FILE *fd)
{
    path_acl_t *acl;
    int i;

    fprintf(fd, "n_path_acl=%d\n", pa->n_path_acl);
    fprintf(fd, "\n");
    fprintf(fd, "Default ACL\n");
    pacl_acl_print(pa->pacl_default, pa->pacl_default->lfs_acl, "      ", fd);

    for (i=0; i<pa->n_path_acl; i++) {
        acl = pa->path_acl[i];
        fprintf(fd, "\n");
        fprintf(fd, "%4d: %s  nested_primary=%d nested_end=%d nested_parent=%d rlut=%d\n", i, acl->prefix,
            acl->nested_primary, acl->nested_end, acl->nested_parent, acl->rlut);
        pacl_acl_print(acl, acl->lfs_acl, "      ", fd);
    }

    return(0);
}
