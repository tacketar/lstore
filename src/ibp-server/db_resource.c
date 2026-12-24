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

//***************************************************************************
//***************************************************************************

#include "db_resource.h"
#include "allocation.h"
#include <tbx/random.h>
#include <tbx/fmttypes.h>
#include <tbx/log.h>
#include "debug.h"
#include <tbx/apr_pool_wrapper.h>
#include <tbx/append_printf.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
#include "ibp_time.h"
#include <apr_time.h>
#include <apr_base64.h>
#include <apr_lib.h>
#include <string.h>
#include <stdlib.h>
#include <assert.h>
#include <stdio.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <dirent.h>
#include <ftw.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>

//**Hack until packaged version of RocksDB catches up with git
#ifdef _ROCKSDB_CANCEL_MISSING
void rocksdb_cancel_all_background_work(rocksdb_t* db, unsigned char wait);
#endif

#define DB_INDEX_ID     0
#define DB_INDEX_EXPIRE 1
#define DB_INDEX_SOFT   2

#define DB_KEEP_LOG_FILES 10   //** RocksDB info logs (LOG.old.*) kept per DB

apr_thread_mutex_t *dbr_mutex = NULL;   //** Only used if testing a common lock

//***************************************************************************
//  dbr_lock - Locks the DB
//***************************************************************************

void dbr_lock(DB_resource_t *dbr)
{
    apr_thread_mutex_lock(dbr->mutex);
}

//***************************************************************************
//  dbr_unlock - Locks the DB
//***************************************************************************

void dbr_unlock(DB_resource_t *dbr)
{
    apr_thread_mutex_unlock(dbr->mutex);
}

//***************************************************************************
// fill_timekey - Fills a DB_timekey_t strcuture
//***************************************************************************

const char *fill_timekey(DB_timekey_t *tk, ibp_time_t t, osd_id_t id)
{
    memset(tk, 0, sizeof(DB_timekey_t));

    tk->time = t;
    tk->id = id;

    return ((const char *)tk);
}

//****************************************************************************
// db_expire_comparator - these are the comparator routines
//****************************************************************************

int db_expire_compare_op(void *arg, const char *a, size_t alen, const char *b, size_t blen)
{
    DB_timekey_t *akey = (DB_timekey_t *)a;
    DB_timekey_t *bkey = (DB_timekey_t *)b;


    //** Types are the same so compare based on the time
    if (akey->time > bkey->time) {
        return(1);
    } else if (akey->time < bkey->time) {
        return(-1);
    }

    //** If made it here then the times are the same so sort by the ID
    if (akey->id > bkey->id) {
        return(1);
    } else if (akey->id < bkey->id) {
        return(-1);
    }

    //** If made it here then the keys are identical
    return(0);
}

//****************************************************************************

void db_expire_compare_destroy(void *arg) { return; }
const char *db_expire_compare_name(void *arg) { return("expire"); }


//*************************************************************************
// update_expiresoft_db - Updates the expiration entry for the DB
//*************************************************************************

char *update_expiresoft_db(rocksdb_t *db, rocksdb_writeoptions_t *opts, osd_id_t id, uint32_t new_time, uint32_t old_time)
{
    DB_timekey_t key;
    char *errstr = NULL;

    //** Delete the old key if needed
    if ((old_time > 0) && (old_time != new_time)) {
        rocksdb_delete(db, opts, fill_timekey(&key, old_time, id), sizeof(key), &errstr);
        if (errstr != NULL) { free(errstr); errstr = NULL; }
    }

    //** Add the entry
    rocksdb_put(db, opts, fill_timekey(&key, new_time, id), sizeof(key), (const char *)NULL, 0, &errstr);

    return(errstr);
}

//*************************************************************************
// _open_db - Opens the RocksDB database using the given path.  On an error
//    it exits if fatal is set, otherwise it returns NULL.
//*************************************************************************

rocksdb_t *_open_db(char *db_path, rocksdb_comparator_t *cmp, int wipe_clean, int fatal)
{
    rocksdb_t *db;
    rocksdb_options_t *opts, *opts2;
    char *errstr = NULL;

    if (wipe_clean != 0) { //** Wipe the DB if requested
        opts2 = rocksdb_options_create();
        rocksdb_options_set_error_if_exists(opts2, 1);

        db = rocksdb_open(opts2, db_path, &errstr);
        if (errstr != NULL) {  //** It already exists so need to remove it first
            free(errstr);
            errstr = NULL;

            //** Remove it
            rocksdb_destroy_db(opts2, db_path, &errstr);
            if (errstr != NULL) {  //** Got an error so just kick out
                fprintf(stderr, "ERROR: Failed removing %s for fresh DB. DB error:%s\n", db_path, errstr);
                if (fatal) exit(1);
                free(errstr);
                rocksdb_options_destroy(opts2);
                return(NULL);
            }
        }
        rocksdb_options_destroy(opts2);
    }

    //** Try opening it for real
    opts = rocksdb_options_create();
    rocksdb_options_set_comparator(opts, cmp);
    rocksdb_options_set_create_if_missing(opts, 1);
    rocksdb_options_set_keep_log_file_num(opts, DB_KEEP_LOG_FILES);

    db = rocksdb_open(opts, db_path, &errstr);
    if (errstr != NULL) {  //** An Error occured
        fprintf(stderr, "ERROR: Failed Opening/Creating %s. DB error:%s\n", db_path, errstr);
        if (fatal) exit(1);
        free(errstr);
        rocksdb_options_destroy(opts);
        return(NULL);
    }

    rocksdb_options_destroy(opts);

    return(db);
}

//*************************************************************************
// _open_db_read_only - Opens an existing RocksDB database read-only.  The
//    info log goes to /dev/null so nothing is written in the DB's directory.
//    Returns NULL on an error.
//*************************************************************************

rocksdb_t *_open_db_read_only(char *db_path, rocksdb_comparator_t *cmp)
{
    rocksdb_t *db;
    rocksdb_options_t *opts;
    char *errstr = NULL;

    opts = rocksdb_options_create();
    rocksdb_options_set_comparator(opts, cmp);
    rocksdb_options_set_db_log_dir(opts, "/dev/null");
    db = rocksdb_open_for_read_only(opts, db_path, 0, &errstr);
    rocksdb_options_destroy(opts);
    if (errstr != NULL) {
        fprintf(stderr, "ERROR: Failed opening %s read-only. DB error:%s\n", db_path, errstr);
        log_printf(0, "ERROR: Failed opening %s read-only. DB error:%s\n", db_path, errstr);
        free(errstr);
        return(NULL);
    }

    return(db);
}

//*************************************************************************
// open_db - Opens the RocksDB database using the given path.  Exits on an error.
//*************************************************************************

rocksdb_t *open_db(char *db_path, rocksdb_comparator_t *cmp, int wipe_clean)
{
    return(_open_db(db_path, cmp, wipe_clean, 1));
}

//****************************************************************************
// db_id_compare_op - Comparator routine for the ID DB
//****************************************************************************

int db_id_compare_op(void *arg, const char *a, size_t alen, const char *b, size_t blen)
{
    DB_resource_t *dbres = (DB_resource_t *)arg;
    osd_id_t aid = *(osd_id_t *)a;
    osd_id_t bid = *(osd_id_t *)b;

    int a_part, b_part;

    //** check based on the ID partition
    a_part = aid % dbres->n_partitions;
    b_part = bid % dbres->n_partitions;
    if (a_part > b_part) {
        return(1);
    } else if (a_part < b_part) {
        return(-1);
    }

    //** If made it here then the ID partitions are the same so check using the ID
    if (aid > bid) {
        return(1);
    } else if (aid < bid) {
        return(-1);
    }

    //** If made it here then the keys are identical
    return(0);
}

//****************************************************************************

void db_id_compare_destroy(void *arg) { return; }
const char *db_id_compare_name(void *arg) { return("ID"); }


//***************************************************************************
// print_db_resource - Prints the DB resource
//***************************************************************************

int print_db_resource(char *buffer, int *used, int nbytes, DB_resource_t *dbr)
{
    int i;
    tbx_append_printf(buffer, used, nbytes, "[%s]\n", dbr->kgroup);
    tbx_append_printf(buffer, used, nbytes, "loc = %s\n", dbr->loc);
    i = tbx_append_printf(buffer, used, nbytes, "n_partitions = %d\n", dbr->n_partitions);

    return (i);
}


//***************************************************************************
// snap_filter - Makes sure the direntry is a snap made by snap_db with a
//    timestamp: snap-YYYY-MM-DD_HH:MM:SS
//***************************************************************************

int snap_filter(const struct dirent *dentry)
{
    const char *tmpl = "snap-DDDD-DD-DD_DD:DD:DD";   //** D is a digit, everything else must match exactly
    const char *name = dentry->d_name;
    int i;

    //** check the file type.  Some filesystems don't report it so the callers check those with _snap_is_dir()
    if ((dentry->d_type != DT_DIR) && (dentry->d_type != DT_UNKNOWN)) return(0);

    //** Now check the format: snap-YYYY-MM-DD_HH:MM:SS
    for (i=0; tmpl[i] != '\0'; i++) {
        if (tmpl[i] == 'D') {
            if ((name[i] < '0') || (name[i] > '9')) return(0);
        } else if (name[i] != tmpl[i]) {
            return(0);
        }
    }
    if (name[i] != '\0') return(0);   //** Nothing after it

    return(1);
}

//***************************************************************************
// _snap_is_dir - Returns 1 if the snap name in the DB location is a real
//    directory, not a file or a link
//***************************************************************************

static int _snap_is_dir(DB_resource_t *dbr, const char *name)
{
    char path[4096];
    struct stat sbuf;

    snprintf(path, sizeof(path), "%s/%s", dbr->loc, name);
    if (lstat(path, &sbuf) != 0) return(0);
    return((S_ISDIR(sbuf.st_mode)) ? 1 : 0);
}

//***************************************************************************
// snap_valid - Returns 1 if the named snap in the DB location is a directory
//    holding the ID and history DBs the merge reads.  The name can be anything
//    so this also checks snaps given on the command line.
//***************************************************************************

int snap_valid(DB_resource_t *dbr, const char *name)
{
    char path[4096];
    struct stat sbuf;
    const char *dbs[2] = { "id", "history" };
    int i;

    if ((name == NULL) || (name[0] == '\0')) return(0);

    snprintf(path, sizeof(path), "%s/%s", dbr->loc, name);
    if ((stat(path, &sbuf) != 0) || (!S_ISDIR(sbuf.st_mode))) return(0);

    for (i=0; i<2; i++) {   //** RocksDB's CURRENT file names the DB's manifest so an empty or missing one isn't a DB
        snprintf(path, sizeof(path), "%s/%s/%s/CURRENT", dbr->loc, name, dbs[i]);
        if ((stat(path, &sbuf) != 0) || (!S_ISREG(sbuf.st_mode)) || (sbuf.st_size == 0)) return(0);
    }

    return(1);
}

//***************************************************************************
// snap_merge_pick - Picks the snap to use for the merge: the newest valid
//    one other than startup_snap, the snap just made at startup.  Without
//    startup_snap it's the 2nd newest.
//***************************************************************************

char *snap_merge_pick(DB_resource_t *dbr, const char *startup_snap)
{
    struct dirent **list;
    int n, i, nfound;
    char *merge_prefix = NULL;

    //** Generate the list
    n = scandir(dbr->loc, &list, snap_filter, alphasort);
    if (n < 0) {
        log_printf(0, "snap_merge_pick: Can't scan %s for snapshots\n", dbr->loc);
        return(NULL);
    }

    //** Make the selection.  The startup snap matches the current DB so we
    //** need the one before it, skipping it by name since it may have failed
    nfound = 0;
    for (i=n-1; i>=0; i--) {
        if (_snap_is_dir(dbr, list[i]->d_name) == 0) continue;
        if ((startup_snap) && (strcmp(list[i]->d_name, startup_snap) == 0)) continue;
        if (snap_valid(dbr, list[i]->d_name) == 0) {
            log_printf(0, "snap_merge_pick: Skipping %s/%s.  It isn't a valid snap\n", dbr->loc, list[i]->d_name);
            continue;
        }
        nfound++;
        if (nfound == ((startup_snap) ? 1 : 2)) {
            merge_prefix = tbx_stk_strdup(list[i]->d_name);
            break;
        }
    }

    //** Clean up
    for (i=0; i<n; i++) {
        free(list[i]);
    }
    free(list);

    return(merge_prefix);
}

//***************************************************************************
// _snap_rm_entry - nftw callback that removes a snap's entries
//***************************************************************************

static int _snap_rm_entry(const char *path, const struct stat *sb, int type, struct FTW *ftwbuf)
{
    return(remove(path));
}

//***************************************************************************
// snap_prune - Removes the oldest snaps, those named snap-YYYY-MM-DD_HH:MM:SS,
//    leaving the newest keep.  Returns the number removed.
//***************************************************************************

int snap_prune(DB_resource_t *dbr, int keep)
{
    struct dirent **list;
    char path[4096];
    int n, i, nremoved, ndirs, nold;

    n = scandir(dbr->loc, &list, snap_filter, alphasort);   //** The names sort oldest first
    if (n < 0) {
        log_printf(0, "snap_prune: Can't scan %s for snapshots\n", dbr->loc);
        return(0);
    }

    ndirs = 0;   //** Only real directories count
    for (i=0; i<n; i++) {
        if (_snap_is_dir(dbr, list[i]->d_name)) {
            ndirs++;
        } else {
            list[i]->d_name[0] = '\0';
        }
    }

    nremoved = 0;
    nold = 0;
    for (i=0; i<n; i++) {
        if ((list[i]->d_name[0] != '\0') && (nold++ < ndirs - keep)) {   //** Only the oldest ones even if a removal fails
            snprintf(path, sizeof(path), "%s/%s", dbr->loc, list[i]->d_name);
            if (nftw(path, _snap_rm_entry, 16, FTW_DEPTH|FTW_PHYS) == 0) {
                nremoved++;
                log_printf(1, "snap_prune: Removed %s\n", path);
            } else {
                log_printf(0, "snap_prune: Failed removing %s\n", path);
            }
        }
        free(list[i]);
    }
    free(list);

    log_printf(1, "snap_prune: loc=%s found=%d keep=%d removed=%d\n", dbr->loc, ndirs, keep, nremoved);
    return(nremoved);
}

//***************************************************************************
// _snap_copy_identity - Copies the DB's IDENTITY file into its checkpoint if
//    the checkpoint doesn't have one.  A failed copy is logged and removed.
//***************************************************************************

static void _snap_copy_identity(char *src_dir, char *db_name, char *db_dir)
{
    char src[4096], dst[4096], buf[1024];
    int fin, fout;
    ssize_t n;

    snprintf(src, sizeof(src), "%s/%s/IDENTITY", src_dir, db_name);
    snprintf(dst, sizeof(dst), "%s/IDENTITY", db_dir);

    fin = open(src, O_RDONLY|O_CLOEXEC);
    if (fin == -1) return;   //** The DB doesn't have one either
    fout = open(dst, O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC, S_IRUSR|S_IWUSR|S_IRGRP|S_IROTH);
    if (fout == -1) {   //** Already there or can't be made
        close(fin);
        return;
    }

    while ((n = read(fin, buf, sizeof(buf))) > 0) {
        if (write(fout, buf, n) != n) {
            n = -1;
            break;
        }
    }
    if (close(fout) != 0) n = -1;
    close(fin);

    if (n != 0) {   //** Don't leave a partial one.  RocksDB makes a new one if the snap is opened
        log_printf(0, "_snap_copy_identity: Failed copying %s to %s errno=%d\n", src, dst, errno);
        unlink(dst);
    }
}

//***************************************************************************
// snap_a_db - Snaps the given DB
//***************************************************************************

int snap_a_db(rocksdb_t *db, char *db_name, char *src_dir, char *cp_dir, FILE *fd)
{
    rocksdb_checkpoint_t *cp;
    char db_dir[4096];
    char *errstr = NULL;

    snprintf(db_dir, sizeof(db_dir), "%s/%s", cp_dir, db_name); db_dir[sizeof(db_dir)-1] = '\0';
    cp = rocksdb_checkpoint_object_create(db, &errstr);
    if (errstr != NULL) {
        fprintf(fd, "   ERROR(db:%s): Failed creating checkpoint object. Error:\"%s\"\n", db_name, errstr);
        free(errstr);
        errstr = NULL;
        return(1);
    }

    rocksdb_checkpoint_create(cp, db_dir, 0, &errstr);
    rocksdb_checkpoint_object_destroy(cp);
    if (errstr != NULL) {
        fprintf(fd, "   ERROR(db:%s): Failed creating checkpoint. Checkpoint loc:\"%s\" error:\"%s\"\n", db_name, cp_dir, errstr);
        free(errstr);
        errstr = NULL;
        return(2);
    }

    //** The checkpoint leaves out the IDENTITY file and opening a DB without one, even read-only, writes one
    _snap_copy_identity(src_dir, db_name, db_dir);

    return(0);
}

//***************************************************************************
// snap_db - Snaps all the DBs for the RID.  A snap that fails part way is
//    removed if this call made its directory.
//***************************************************************************

int snap_db(DB_resource_t *dbr, char *prefix, FILE *fd)
{
    char cp_dir[4096];
    int err, created;

    DIR *dir = NULL;

    dbr_lock(dbr);

    //** Make the snap directory
    if (prefix) {
        snprintf(cp_dir, sizeof(cp_dir), "%s/%s", dbr->loc, prefix);
    } else {
        snprintf(cp_dir, sizeof(cp_dir), "%s/snap", dbr->loc);
    }
    cp_dir[sizeof(cp_dir)-1] = '\0';

    created = (mkdir(cp_dir, S_IRWXU) == 0) ? 1 : 0;
    dir = opendir(cp_dir);       //Make sure I can open it
    if (!dir) {
        fprintf(fd, "   ERROR(snap): Failed creating checkpoint directory. Checkpoint loc: %s\n", cp_dir);
        dbr_unlock(dbr);
        return(1);
    }
    closedir(dir);

    //** Do the snaps
    err = snap_a_db(dbr->pdb, "id", dbr->loc, cp_dir, fd);
    err += snap_a_db(dbr->expire, "expire", dbr->loc, cp_dir, fd);
    err += snap_a_db(dbr->soft, "soft", dbr->loc, cp_dir, fd);
    err += snap_a_db(dbr->history, "history", dbr->loc, cp_dir, fd);

    if ((err != 0) && (created == 1)) {   //** Don't leave a partial snap that a later merge could pick
        if (nftw(cp_dir, _snap_rm_entry, 16, FTW_DEPTH|FTW_PHYS) == 0) {
            fprintf(fd, "   Removed the partial snap %s\n", cp_dir);
        } else {
            fprintf(fd, "   ERROR(snap): Failed removing the partial snap %s\n", cp_dir);
        }
    }

    dbr_unlock(dbr);

    return(err);
}

//***************************************************************************
// mkfs_db - Creates a new DB resource
//      loc  - Directory to store the DB files
//      type - Right now this is ignored and dhould be "db"
//      fd   - Key file to store any DB related keys in.
//***************************************************************************

int mkfs_db(DB_resource_t *dbres, char *loc, const char *kgroup, FILE *fd, int n_partitions)
{
    char fname[2048];
    char buffer[10 * 1024];
    int used;

    if (strlen(loc) > 2000) {
        printf("mkfs_db:  Need to increase fname size.  strlen(loc)=" ST "\n", strlen(loc));
        abort();
    }

    dbres->n_partitions = n_partitions;

    //*** Create/Open the primary DB containing the ID's ***
    dbres->id_compare = rocksdb_comparator_create(dbres, db_id_compare_destroy,
        db_id_compare_op, db_id_compare_name);
    snprintf(fname, sizeof(fname), "%s/id", loc);
    dbres->pdb = open_db(fname, dbres->id_compare, 1);
    if (dbres->pdb == NULL) {
        printf("mkfs_db: Error creating ID DB: %s\n", fname);
        abort();
    }

    //*** Make the expire and soft DBs.  These are always a full wipe
    dbres->expire_compare = rocksdb_comparator_create(NULL, db_expire_compare_destroy,
        db_expire_compare_op, db_expire_compare_name);
    snprintf(fname, sizeof(fname), "%s/expire", loc);
    dbres->expire = open_db(fname, dbres->expire_compare, 1);
    if (dbres->expire == NULL) {
        printf("mkfs_db: Error creating expire DB: %s\n", fname);
        abort();
    }

    dbres->soft_compare = rocksdb_comparator_create(NULL, db_expire_compare_destroy,
        db_expire_compare_op, db_expire_compare_name);
    snprintf(fname, sizeof(fname), "%s/soft", loc);
    dbres->soft = open_db(fname, dbres->soft_compare, 1);
    if (dbres->soft == NULL) {
        printf("mkfs_db: Error creating soft DB: %s\n", fname);
        abort();
    }

    //** And the history DB
    dbres->history_compare = rocksdb_comparator_create(dbres, db_history_compare_destroy,
        db_history_compare_op, db_history_compare_name);
    snprintf(fname, sizeof(fname), "%s/history", loc);
    dbres->history= open_db(fname, dbres->history_compare, 0);
    if (dbres->history == NULL) {
        printf("mkfs_db: Error creating history DB: %s\n", fname);
        abort();
    }

    //** And the generic RW opt
    dbres->wopts = rocksdb_writeoptions_create();
    dbres->ropts = rocksdb_readoptions_create();

    //*** Lastly add the group to the Key file ***
    dbres->loc = tbx_stk_strdup(loc);
    dbres->kgroup = tbx_stk_strdup(kgroup);

    //** and make the mutex
    tbx_apr_pool_create(&(dbres->pool), NULL);
    apr_thread_mutex_create(&(dbres->mutex), APR_THREAD_MUTEX_DEFAULT, dbres->pool);

    used = 0;
    print_db_resource(buffer, &used, sizeof(buffer), dbres);
    if (fd != NULL)
        fprintf(fd, "%s", buffer);

    return (0);
}

//***************************************************************************
// mount_db_generic - Mounts a DB for use using the keyfile for the location
//    and optionally wipes the data files.  With loc_override (a merge
//    snapshot) only the ID and history DBs are opened, read-only.  A DB
//    that can't be opened returns an error.
//***************************************************************************

int mount_db_generic(tbx_inip_file_t *kf, const char *kgroup,
                     DB_resource_t *dbres, int wipe_clean, int n_partitions, char *loc_override)
{
    char fname[2048];
    char *str;
    int n, fatal;

    //** Get the directory containing everything **
    dbres->kgroup = tbx_stk_strdup(kgroup);
    log_printf(10, "mount_db_generic: kgroup=%s\n", kgroup);
    tbx_log_flush();
    assert_result_not_null(str = tbx_inip_get_string(kf, kgroup, "loc", NULL));
    if (loc_override) {
        n = strlen(loc_override) + strlen(str) + 2;
        tbx_type_malloc(dbres->loc, char, n);
        snprintf(dbres->loc, n, "%s/%s", str, loc_override);
        tbx_free(str);
    } else {
        dbres->loc = str;
    }

    //** The DB's key order depends on the partition count so it has to match the resource's
    n = tbx_inip_get_integer(kf, kgroup, "n_partitions", 256);
    if (n < 1) {
        log_printf(0, "mount_db_generic: [%s] n_partitions=%d must be at least 1\n", kgroup, n);
        fprintf(stderr, "mount_db_generic: [%s] n_partitions=%d must be at least 1\n", kgroup, n);
        tbx_free(dbres->loc); dbres->loc = NULL;
        tbx_free(dbres->kgroup); dbres->kgroup = NULL;
        return (1);
    }
    if ((n_partitions > 0) && (n != n_partitions)) {
        log_printf(0, "mount_db_generic: [%s] n_partitions=%d doesn't match the resource's n_partitions=%d\n", kgroup, n, n_partitions);
        fprintf(stderr, "mount_db_generic: [%s] n_partitions=%d doesn't match the resource's n_partitions=%d\n", kgroup, n, n_partitions);
        fprintf(stderr, "mount_db_generic: The [%s] value (256 if missing) is the DB's key order.  Set both to it, or rebuild the DB with the resource's value.\n", kgroup);
        tbx_free(dbres->loc); dbres->loc = NULL;
        tbx_free(dbres->kgroup); dbres->kgroup = NULL;
        return (1);
    }
    dbres->n_partitions = (n_partitions > 0) ? n_partitions : n;

    log_printf(15, "mound_db_generic: wipe_clean=%d\n", wipe_clean);

    //** Now open everything up and associate it **
    if (strlen(dbres->loc) > 2000) {
        printf("mount_db:  Need to increase fname size.  strlen(loc)=" ST "\n", strlen(dbres->loc));
        abort();
    }

    //** A DB that can't be opened is an error for the caller to handle.  At startup the depot exits
    //** but a failed attach only fails that RID
    fatal = 0;
    dbres->pdb = dbres->expire = dbres->soft = dbres->history = NULL;
    dbres->id_compare = rocksdb_comparator_create(dbres, db_id_compare_destroy,
        db_id_compare_op, db_id_compare_name);
    dbres->expire_compare = rocksdb_comparator_create(NULL, db_expire_compare_destroy,
        db_expire_compare_op, db_expire_compare_name);
    dbres->soft_compare = rocksdb_comparator_create(NULL, db_expire_compare_destroy,
        db_expire_compare_op, db_expire_compare_name);
    dbres->history_compare = rocksdb_comparator_create(dbres, db_history_compare_destroy,
        db_history_compare_op, db_history_compare_name);

    if (loc_override) {   //** A merge snap is only read so open the ID and history DBs read-only and leave the snap as it is
        snprintf(fname, sizeof(fname), "%s/id", dbres->loc);
        if ((dbres->pdb = _open_db_read_only(fname, dbres->id_compare)) == NULL) goto failed;
        snprintf(fname, sizeof(fname), "%s/history", dbres->loc);
        if ((dbres->history = _open_db_read_only(fname, dbres->history_compare)) == NULL) goto failed;
    } else {
        //*** Create/Open the primary DB containing the ID's ***
        snprintf(fname, sizeof(fname), "%s/id", dbres->loc);
        if ((dbres->pdb = _open_db(fname, dbres->id_compare, wipe_clean, fatal)) == NULL) goto failed;

        //*** Make the expire and soft DBs.  These are always a full wipe
        snprintf(fname, sizeof(fname), "%s/expire", dbres->loc);
        if ((dbres->expire = _open_db(fname, dbres->expire_compare, 1, fatal)) == NULL) goto failed;
        snprintf(fname, sizeof(fname), "%s/soft", dbres->loc);
        if ((dbres->soft = _open_db(fname, dbres->soft_compare, 1, fatal)) == NULL) goto failed;

        //** And the history DB
        snprintf(fname, sizeof(fname), "%s/history", dbres->loc);
        if ((dbres->history = _open_db(fname, dbres->history_compare, 0, fatal)) == NULL) goto failed;
    }

    //** And the generic RW opt
    dbres->wopts = rocksdb_writeoptions_create();
    dbres->ropts = rocksdb_readoptions_create();

    //** and make the mutex
    tbx_apr_pool_create(&(dbres->pool), NULL);
    apr_thread_mutex_create(&(dbres->mutex), APR_THREAD_MUTEX_DEFAULT, dbres->pool);

    return (0);

failed:
    log_printf(0, "mount_db_generic: [%s] Can't open %s.  Skipping it.\n", kgroup, fname);
    fprintf(stderr, "mount_db_generic: [%s] Can't open %s.  Skipping it.\n", kgroup, fname);
    if (dbres->pdb) rocksdb_close(dbres->pdb);
    if (dbres->expire) rocksdb_close(dbres->expire);
    if (dbres->soft) rocksdb_close(dbres->soft);
    rocksdb_comparator_destroy(dbres->id_compare);
    rocksdb_comparator_destroy(dbres->expire_compare);
    rocksdb_comparator_destroy(dbres->soft_compare);
    rocksdb_comparator_destroy(dbres->history_compare);
    tbx_free(dbres->loc); dbres->loc = NULL;
    tbx_free(dbres->kgroup); dbres->kgroup = NULL;
    return (2);
}

//***************************************************************************
// umount_db - Unmounts the given DB
//***************************************************************************

int umount_db(DB_resource_t *dbres)
{
    //** A merge snap mount only has the ID and history DBs
    if (dbres->pdb) { rocksdb_cancel_all_background_work(dbres->pdb, 1);         rocksdb_close(dbres->pdb); }
    if (dbres->expire) { rocksdb_cancel_all_background_work(dbres->expire, 1);   rocksdb_close(dbres->expire); }
    if (dbres->soft) { rocksdb_cancel_all_background_work(dbres->soft, 1);       rocksdb_close(dbres->soft); }
    if (dbres->history) { rocksdb_cancel_all_background_work(dbres->history, 1); rocksdb_close(dbres->history); }

    rocksdb_comparator_destroy(dbres->id_compare);
    rocksdb_comparator_destroy(dbres->expire_compare);
    rocksdb_comparator_destroy(dbres->soft_compare);
    rocksdb_comparator_destroy(dbres->history_compare);
    rocksdb_writeoptions_destroy(dbres->wopts);
    rocksdb_readoptions_destroy(dbres->ropts);

    apr_thread_mutex_destroy(dbres->mutex);
    tbx_apr_pool_destroy(dbres->pool);

    tbx_free(dbres->loc);
    tbx_free(dbres->kgroup);

    return (0);
}

//---------------------------------------------------------------------------

//***************************************************************************
// _get_alloc_with_id_db - Returns the alloc with the given ID from the DB
//      internal version that does no locking
//***************************************************************************

int _get_alloc_with_id_db(DB_resource_t *dbr, osd_id_t id, Allocation_t *alloc)
{
    void *ptr;
    size_t nbytes;
    char *errstr;

    nbytes = 0;
    ptr = NULL;
    errstr = NULL;
    ptr = rocksdb_get(dbr->pdb, dbr->ropts, (void *)&id, sizeof(id), &nbytes, &errstr);
    if (errstr) {
        log_printf(10, "Unknown ID: " LU " errstr=%s\n", id, errstr);
        if (ptr) free(ptr);
        free(errstr);
        return(1);
    }

    if (ptr == NULL) {  //** No record
        log_printf(10, "No record for id=" LU "\n", id);
        return(2);
    }

    //** Make sure the record is the right size
    if (nbytes != sizeof(Allocation_t)) {
        log_printf(0, "ERROR: id=" LU " Record size incorrect size! got=" ST " should be " ST "\n", id, nbytes, sizeof(Allocation_t));
        if (ptr) free(ptr);
        return(2);
    }

    //** If we made it here all is good so just copy the data over.
    memcpy(alloc, ptr, sizeof(Allocation_t));
    free(ptr);

    return (0);
}

//***************************************************************************
// get_alloc_with_id_db - Returns the alloc with the given ID from the DB
//***************************************************************************

int get_alloc_with_id_db(DB_resource_t *dbr, osd_id_t id, Allocation_t *alloc)
{
    dbr_lock(dbr);
    int err = _get_alloc_with_id_db(dbr, id, alloc);
    dbr_unlock(dbr);
    return (err);
}

//***************************************************************************
// rebuild_add_expiration_db - Adds the expiration index
//***************************************************************************

int rebuild_add_expiration_db(DB_resource_t *dbr, Allocation_t *a)
{
    char *errstr;

    errstr = update_expiresoft_db(dbr->expire, dbr->wopts, a->id, a->expiration, 0);
    if (errstr) {
        log_printf(1, "ERROR: Failed updating expiration: id=" LU " error: %s\n", a->id, errstr);
        free(errstr);
    }

    if (a->reliability == ALLOC_SOFT) {
        errstr = update_expiresoft_db(dbr->soft, dbr->wopts, a->id, a->expiration, 0);
        if (errstr) {
            log_printf(1, "ERROR: Failed updating soft expiration: id=" LU " error: %s\n", a->id, errstr);
            free(errstr);
        }
    }

    return(0);
}

//***************************************************************************
// _put_alloc_db - Stores the allocation in the DB and updates the expire and
//    soft indexes to match it, using the stored record (and old_expiration
//    if given) to find the keys that no longer apply.
//    Internal routine that performs no locking
//***************************************************************************

int _put_alloc_db(DB_resource_t *dbr, Allocation_t *a, uint32_t old_expiration)
{
    char *errstr;
    Allocation_t old;
    DB_timekey_t key;
    int have_old;

    //** The stored record says which index keys exist now
    have_old = (_get_alloc_with_id_db(dbr, a->id, &old) == 0) ? 1 : 0;

    fill_timekey(&(a->expirekey), a->expiration, a->id);
    if (a->reliability == ALLOC_SOFT)
        fill_timekey(&(a->softkey), a->expiration, a->id);

    errstr = NULL;

    //** Update the DB
    rocksdb_put(dbr->pdb, dbr->wopts, (void *)&(a->id), sizeof(osd_id_t), (const char *)a, sizeof(Allocation_t), &errstr);
    if (errstr) {
        log_printf(10, "ERROR: Failed storing primary key: id=" LU " error=%s\n", a->id, errstr);
        free(errstr);
        return(1);
    }

    //** Drop the index keys that no longer apply
    if (have_old) {
        if (old.expiration != a->expiration) {
            rocksdb_delete(dbr->expire, dbr->wopts, fill_timekey(&key, old.expiration, a->id), sizeof(key), &errstr);
            if (errstr != NULL) { free(errstr); errstr = NULL; }
        }
        if ((old.reliability == ALLOC_SOFT) && ((a->reliability != ALLOC_SOFT) || (old.expiration != a->expiration))) {
            rocksdb_delete(dbr->soft, dbr->wopts, fill_timekey(&key, old.expiration, a->id), sizeof(key), &errstr);
            if (errstr != NULL) { free(errstr); errstr = NULL; }
        }
    }
    if ((old_expiration > 0) && (old_expiration != a->expiration) && ((have_old == 0) || (old_expiration != old.expiration))) {
        rocksdb_delete(dbr->expire, dbr->wopts, fill_timekey(&key, old_expiration, a->id), sizeof(key), &errstr);
        if (errstr != NULL) { free(errstr); errstr = NULL; }
        rocksdb_delete(dbr->soft, dbr->wopts, (const char *)&key, sizeof(key), &errstr);
        if (errstr != NULL) { free(errstr); errstr = NULL; }
    }

    //** And add the current ones.  Every allocation is in the expire index and only soft ones are in the soft index.
    errstr = update_expiresoft_db(dbr->expire, dbr->wopts, a->id, a->expiration, 0);
    if (errstr) {
        log_printf(1, "ERROR: Failed updating expiration: id=" LU " error: %s\n", a->id, errstr);
        free(errstr);
        errstr = NULL;
    }

    if (a->reliability == ALLOC_SOFT) {
        errstr = update_expiresoft_db(dbr->soft, dbr->wopts, a->id, a->expiration, 0);
        if (errstr) {
            log_printf(1, "ERROR: Failed updating soft expiration: id=" LU " error: %s\n", a->id, errstr);
            free(errstr);
        }
    }

    apr_time_t t = ibp2apr_time(a->expiration);
    log_printf(10, "id=" LU " a.size=" LU " a.max_size=" LU " expire=" TT "\n", a->id, a->size, a->max_size, t);

    return (0);
}

//***************************************************************************
// put_alloc_db - Stores the allocation in the DB
//***************************************************************************

int put_alloc_db(DB_resource_t *dbr, Allocation_t *a, uint32_t old_expiration)
{
    int err;

    dbr_lock(dbr);
    err = _put_alloc_db(dbr, a, old_expiration);
    dbr_unlock(dbr);

    return (err);
}

//***************************************************************************
// _remove_alloc_db - Removes the given key from the DB along with its expire
//    and soft index keys for both its expiration and the stored one.
//***************************************************************************

int _remove_alloc_db(DB_resource_t *dbr, Allocation_t *alloc)
{
    int err;
    char *errstr;
    DB_timekey_t tkey;
    Allocation_t old;

    //** The stored record's expiration says which index keys exist if it differs from the caller's copy
    if ((_get_alloc_with_id_db(dbr, alloc->id, &old) == 0) && (old.expiration != alloc->expiration)) {
        errstr = NULL;
        rocksdb_delete(dbr->expire, dbr->wopts, fill_timekey(&tkey, old.expiration, alloc->id), sizeof(tkey), &errstr);
        if (errstr != NULL) { free(errstr); errstr = NULL; }
        rocksdb_delete(dbr->soft, dbr->wopts, (const char *)&tkey, sizeof(tkey), &errstr);
        if (errstr != NULL) { free(errstr); errstr = NULL; }
    }

    err = 0;
    errstr = NULL;
    rocksdb_delete(dbr->pdb, dbr->wopts, (void *)&(alloc->id), sizeof(osd_id_t), &errstr);
    if (errstr) {
        log_printf(0, "ERROR removing key! id=" LU " error=%s\n", alloc->id, errstr);
        free(errstr);
        err = 1;
    }

    errstr = NULL;
    rocksdb_delete(dbr->expire, dbr->wopts, fill_timekey(&tkey, alloc->expiration, alloc->id), sizeof(tkey), &errstr);
    if (errstr != NULL) { free(errstr); errstr = NULL; }
    rocksdb_delete(dbr->soft, dbr->wopts, (const char *)&tkey, sizeof(tkey), &errstr);  //** The reliability may have changed so always remove it
    if (errstr != NULL) { free(errstr); errstr = NULL; }
    return (err);
}

//***************************************************************************
// remove_alloc_db - Removes the given key from the DB
//***************************************************************************

int remove_alloc_db(DB_resource_t *dbr, Allocation_t *a)
{
    int err;

    dbr_lock(dbr);
    err = _remove_alloc_db(dbr, a);
    dbr_unlock(dbr);

    return (err);
}

//***************************************************************************
// remove_alloc_iter_db - Removes the given key from the DB with an iter
//***************************************************************************

int remove_alloc_iter_db(DB_iterator_t *it, Allocation_t *a)
{
    return(_remove_alloc_db(it->dbr, a));
}


//***************************************************************************
// modify_alloc_record_db - Stores the modified allocation in the DB
//***************************************************************************

int modify_alloc_db(DB_resource_t *dbr, Allocation_t *a, uint32_t old_expiration)
{
    return (put_alloc_db(dbr, a, old_expiration));
}

//***************************************************************************
// create_alloc_db - Creates the different unique caps and uses the existing
//      info already stored in the prefilled allocation to add an entry into
//      the DB for the resource
//***************************************************************************

int create_alloc_db(DB_resource_t *dbr, Allocation_t *a)
{
    int i, j, err;
    char key[CAP_SIZE], b64[CAP_SIZE + 1];

    dbr_lock(dbr);

    for (i = 0; i < 3; i++) {   //** Get the differnt caps
        tbx_random_get_bytes((void *) key, CAP_BITS / 8);
        err = apr_base64_encode(b64, key, CAP_BITS / 8);
        for (j = 0; j < CAP_SIZE; j++) {
            if (b64[j] == '/') {
                a->caps[i].v[j] = '-';  //**IBP splits using a "/" so need to change it
            } else {
                a->caps[i].v[j] = b64[j];
            }
        }
        a->caps[i].v[CAP_SIZE] = '\0';
    }

    if ((err = _put_alloc_db(dbr, a, 0)) != 0) {   //** Now store it in the DB
        log_printf(0, "create_alloc_db:  Error in DB: %d\n", err);
    }

    dbr_unlock(dbr);

    return (err);
}

//***************************************************************************
// db_iterator_end - Closes an iterator
//***************************************************************************

int db_iterator_end(DB_iterator_t *it)
{
    if (it->it) rocksdb_iter_destroy(it->it);
    tbx_free(it);

    return (0);
}

//***************************************************************************
// _iter_end - Returns 1 if the iterator simply ran out, or -1 if RocksDB
//    stopped it with an error.
//***************************************************************************

static int _iter_end(DB_iterator_t *it)
{
    char *errstr = NULL;

    rocksdb_iter_get_error(it->it, &errstr);
    if (errstr != NULL) {
        log_printf(0, "db_iterator_next: Iterator error! index=%d error=%s\n", it->db_index, errstr);
        free(errstr);
        return(-1);
    }
    return(1);
}

//***************************************************************************
// db_iterator_next - Returns the next record from the DB in the given direction
//
//  NOTE: This actually buffers a response to get around a deadlock with the
//        c_* commands and the normal commands which occurs if the cursor
//        is on the same record as another command is.
//
//  **** If the direction changes in mid-stride this command will not work***
//
//  For the expire and soft indexes a key whose allocation record is missing is
//  skipped, and for the ID index a record of the wrong size is skipped.
//  Returns 0 with a record, 1 at the end, or -1 if RocksDB reported an error.
//***************************************************************************

int db_iterator_next(DB_iterator_t *it, int direction, Allocation_t *a)
{
    osd_id_t id;
    DB_timekey_t *tkey;
    osd_id_t *tkey_id;
    size_t nbytes, klen;
    Allocation_t *aptr;

    //** Kick out  if reached the end
    if (rocksdb_iter_valid(it->it) == 0) return(_iter_end(it));

    nbytes = 0;

    switch (it->db_index) {
    case (DB_INDEX_ID):
        do {   //** Skip any record of the wrong size so it can't end the walk early
            aptr = (Allocation_t *)rocksdb_iter_value(it->it, &nbytes);
            if (nbytes == sizeof(Allocation_t)) {
                memcpy(a, aptr, sizeof(Allocation_t));
                rocksdb_iter_next(it->it);
                return (0);
            }
            tkey_id = (osd_id_t *)rocksdb_iter_key(it->it, &klen);
            log_printf(0, "db_iterator_next: Skipping a record of the wrong size. id=" LU " got=" ST " should be " ST "\n",
                       (klen == sizeof(osd_id_t)) ? *tkey_id : 0, nbytes, sizeof(Allocation_t));
            rocksdb_iter_next(it->it);
        } while (rocksdb_iter_valid(it->it) != 0);
        return(_iter_end(it));
        break;
    case DB_INDEX_EXPIRE:
    case DB_INDEX_SOFT:
        do {   //** Skip any index key without a record so it can't end the walk early
            tkey = (DB_timekey_t *)rocksdb_iter_key(it->it, &nbytes);
            if (nbytes == 0) return(1);

            id = tkey->id;  //** Preserve the ID because the next call changes the contents
            rocksdb_iter_next(it->it);
            if (_get_alloc_with_id_db(it->dbr, id, a) == 0) return(0);  //** The iterator already holds the lock.
            log_printf(1, "db_iterator_next: Index entry without an allocation record.  Skipping it. index=%d id=" LU "\n", it->db_index, id);
        } while (rocksdb_iter_valid(it->it) != 0);
        return(_iter_end(it));
        break;
    default:
        log_printf(0, "Invalid key_index!  key_index=%d\n", it->db_index);
        return (-1);
    }

    return (0);
}


//***************************************************************************
// expire_iterator - Returns a handle to iterate through the expire DB from
//     oldest to newest times
//***************************************************************************

DB_iterator_t *expire_iterator(DB_resource_t *dbr)
{
    DB_iterator_t *it;
    DB_timekey_t key;

    tbx_type_malloc_clear(it, DB_iterator_t, 1);
    it->id = rand();
    it->db_index = DB_INDEX_EXPIRE;
    it->dbr = dbr;
    it->it = rocksdb_create_iterator(dbr->expire, dbr->ropts);
    rocksdb_iter_seek(it->it, fill_timekey(&key, 0, 0), sizeof(key));

    return(it);
}

//***************************************************************************
// soft_iterator - Returns a handle to iterate through the soft DB from
//     oldest to newest times
//***************************************************************************

DB_iterator_t *soft_iterator(DB_resource_t *dbr)
{
    DB_iterator_t *it;
    DB_timekey_t key;

    tbx_type_malloc_clear(it, DB_iterator_t, 1);
    it->id = rand();
    it->db_index = DB_INDEX_SOFT;
    it->dbr = dbr;
    it->it = rocksdb_create_iterator(dbr->soft, dbr->ropts);
    rocksdb_iter_seek(it->it, fill_timekey(&key, 0, 0), sizeof(key));

    return(it);
}

//***************************************************************************
// id_iterator - Returns a handle to iterate through all the id's
//***************************************************************************

DB_iterator_t *id_iterator(DB_resource_t *dbr)
{
    DB_iterator_t *it;
    osd_id_t id = 0;

    tbx_type_malloc_clear(it, DB_iterator_t, 1);
    it->id = rand();
    it->db_index = DB_INDEX_ID;
    it->dbr = dbr;
    it->it = rocksdb_create_iterator(dbr->pdb, dbr->ropts);
    rocksdb_iter_seek(it->it, (void *)&id, sizeof(id));

    return(it);
}

//***************************************************************************
// set_id_iterator - Sets the position for the ID iterator
//***************************************************************************

int set_id_iterator(DB_iterator_t *dbi, osd_id_t id)
{

    rocksdb_iter_seek(dbi->it, (void *)&id, sizeof(osd_id_t));

    log_printf(15, "id=" LU "\n", id);

    return (0);
}

//***************************************************************************
// set_expire_iterator - Sets the position for the hard iterator
//***************************************************************************

int set_expire_iterator(DB_iterator_t *dbi, ibp_time_t t, Allocation_t *a)
{
    DB_timekey_t key;

    rocksdb_iter_seek(dbi->it, fill_timekey(&key, t, a->id), sizeof(key));

    log_printf(15, "set_expire_iterator: t=" TT " id=" LU "\n", ibp2apr_time(t), a->id);

    return (0);
}
