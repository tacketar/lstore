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
// These rotuines are designed to be used as a LD_PRELOAD to allow
// existing applications to natively use LIO files
//
//  In order to meet the POXIS assumptions about lowest fd numbers
//  we create a dummy fd and then dup it to (n_fd_max-1) and keep that as
//  a placeholder for LIO files.  Anytime a LIO file is created we then
//  use the FD returned from dup(n_fd_max-1) as the slot
//***********************************************************************

#define _log_module_index 185

#include <lio/lio.h>
#include <tbx/normalize_path.h>
#include <tbx/io.h>
#include <lio/fs.h>
#include <lio/lio.h>
#include <tbx/assert_result.h>
#include <tbx/constructor_wrapper.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
#include <apr_thread_mutex.h>
#include <apr_pools.h>
#include <apr_hash.h>
#include <dlfcn.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <stdio.h>
#include <stdarg.h>
#include <unistd.h>
#include <fcntl.h>
#include <linux/limits.h>
#include <sys/time.h>
#include <sys/resource.h>
#include <utime.h>
#include <stdio_ext.h>
#include <lio_stdio_wrapper/lio_stdio_wrapper.h>

#ifndef WRAPPER_PREFIX
#define WRAPPER_PREFIX(a) a
#endif

//#define FPRINTF(...) fprintf(stderr, "WRAP: " __VA_ARGS__); fflush(stderr)
#define FPRINTF(...)

//***********************************************************************
// Define the internal data types
//***********************************************************************

#define FD_MODE_NONE   0
#define FD_MODE_FILENO 1
#define FD_MODE_STD    2
#define FD_MODE_LIO    3

#define FDMAX_HARD_LIMIT (100*1024)       //** MAx number of open files allowed

#define _STDIO_PROTO(fn, ret, ...) ret fn (__VA_ARGS__)
#define _STDIO_VAR_DECLARE(fn, ret, ...) ret (*fn ## _stdio)(__VA_ARGS__)
#define STDIO_VAR_DLSYM(fn)  assert_result_not_null(fn ## _stdio = dlsym(RTLD_NEXT, #fn))
#define STDIO_VAR_DECLARE(...) _STDIO_VAR_DECLARE(__VA_ARGS__)

#define SANITY_CHECK_FD(fd, ret_val) EARLY_INIT(); if (((fd)<0) || ((fd)>=n_fd_max2)) { errno = EBADF; return(ret_val); }

//** Other libraries' constructors can call us before ours has run.  Everything is passed on to libc until it has.
#define EARLY_INIT() if (fd_table == NULL) early_init()
static void early_init();
int fdmax_suggested(struct rlimit64 *rl);
#define CFD_IS_STD(fd, cfd) ((fd<n_fd_max) && (((cfd) == NULL) || ((cfd)->mode == FD_MODE_STD)))

//** For changing the FD table where it can happen while the wrapper is starting, before there's a lock, or after
//** it's shut down.  Other libraries open and close files then.
#define TABLE_LOCK()   if (lock) apr_thread_mutex_lock(lock)
#define TABLE_UNLOCK() if (lock) apr_thread_mutex_unlock(lock)

typedef struct {  //** Base FD
    lio_fs_t *fs;
    lio_fd_t *lfd;
    FILE *sfd;
    DIR *sdir;
    lio_fs_dir_iter_t *ldir;
    char *lname_dir;  //** LStore directory name
    char *sname_dir;  //** STDIO path
    struct dirent ldentry;
    struct dirent64 ldentry64;
    long dir_pos;     //** Entries read from an LStore directory, for telldir()
    int fileno;
    int mode;
    int flags;
    int dup_count;
    int prefix_index;
} fd_core_t;

typedef struct {  //** FD used for the stdio routines
    fd_core_t *cfd;
    FILE dfd;          //** Only _fileno is used.  It's the slot's number, and the DIR handed out for directories
    int fd_flags;      //** FD_CLOEXEC.  It belongs to the descriptor, not the open file, so dups don't share it
} fd_stdio_t;

typedef struct {  //** An LStore stream.  It's a real stdio stream from fopencookie() so all the stdio calls work
    int fd;            //** The descriptor it does its I/O through.  It's also the stream's fileno()
    int kernel;        //** The descriptor is a kernel one.  freopen() can move an LStore stream to a local file
    FILE *fp;
    char *buf;         //** The stream's buffer
} lio_stream_t;

typedef struct {
    lio_fs_t *fs;
    char *prefix;
    char *link;
    int len;
    int link_len;
} prefix_t;

regex_t *np_regex = NULL;
int next_slot = 0;
int fd_dummy = -1;
int n_fd_max = 0;
int n_fd_max2 = -1;
fd_stdio_t *fd_table = NULL;
int n_prefix = 0;
prefix_t *prefix_table = NULL;
apr_thread_mutex_t *lock = NULL;
apr_pool_t *mpool = NULL;
apr_hash_t *stream_table = NULL;  //** The LStore streams, by FILE.  Protected by lock
lio_fs_t **fs_table = NULL;
int n_fs = 0;
lio_config_t **lc_table = NULL;
int n_lc = 0;
char cwd[PATH_MAX-1];
int cwd_len = -1;
int no_cache_stat_if_file = 1;   //** this is the only flag we get directly from the config

char *ROOT_PATH = "/";    //** This is returned when hitting the LStore root path

//** This is my name mangler
#define STDIO_WRAP_NAME(a) a ## _stdio

//** This is the template for all the fd based passthrough routines
#define FD_TEMPLATE(name, result, proto, stdio, lio) \
result WRAPPER_PREFIX(name)proto \
{ \
    fd_core_t *cfd; \
\
    FPRINTF(#name ": start fd=%d\n", fd); \
    SANITY_CHECK_FD(fd, -1); \
\
    cfd = fd_table[fd].cfd; \
    if (CFD_IS_STD(fd, cfd)) { \
        if (STDIO_WRAP_NAME(name) == NULL) {  STDIO_VAR_DLSYM(name); } \
        return(stdio); \
    } \
    if (cfd == NULL) { errno = EBADF; return(-1); }  /** An LStore number that isn't open */ \
\
    return(lio); \
}

//** Same as FD_TEMPLATE but for the calls LStore does by name.  lio uses path, the file's current name, and
//** returns 0 or -errno.
#define FD_PATH_TEMPLATE(name, result, proto, stdio, lio) \
result WRAPPER_PREFIX(name)proto \
{ \
    fd_core_t *cfd; \
    const char *path; \
    result ret; \
\
    FPRINTF(#name ": start fd=%d\n", fd); \
    SANITY_CHECK_FD(fd, -1); \
\
    cfd = fd_table[fd].cfd; \
    if (CFD_IS_STD(fd, cfd)) { \
        if (STDIO_WRAP_NAME(name) == NULL) {  STDIO_VAR_DLSYM(name); } \
        return(stdio); \
    } \
    if (cfd == NULL) { errno = EBADF; return(-1); }  /** An LStore number that isn't open */ \
\
    path = fd_lio_path_hold(cfd); \
    if (path == NULL) return(-1); \
    ret = lio_io_status(lio); \
    fd_lio_path_release(cfd, path); \
    return(ret); \
}
//------------------------------------------------


//** Pull in all the fn symbols and declare my version of them
#pragma push_macro("TBX_IO_DECLARE_BEGIN")
#pragma push_macro("TBX_IO_DECLARE_END")
#pragma push_macro("TBX_IO_WRAP_NAME")
#define TBX_IO_DECLARE_BEGIN
#define TBX_IO_DECLARE_END = NULL;
#ifdef TBX_IO_WRAP_NAME
#undef TBX_IO_WRAP_NAME
#endif
#define TBX_IO_WRAP_NAME(a) STDIO_WRAP_NAME(a)
#include <tbx/io_declare.h>
#pragma pop_macro("TBX_IO_WRAP_NAME")
#pragma pop_macro("TBX_IO_DECLARE_END")
#pragma pop_macro("TBX_IO_DECLARE_BEGIN")

//** These aren't in the toolbox's list.  They're looked up the first time they're used.  The stat calls were only
//** added to glibc in 2.33.  Before that programs called the __xstat versions, so these are never used there.
STDIO_VAR_DECLARE(stat, int, const char *pathname, struct stat *statbuf);
STDIO_VAR_DECLARE(stat64, int, const char *pathname, struct stat64 *statbuf);
STDIO_VAR_DECLARE(lstat, int, const char *pathname, struct stat *statbuf);
STDIO_VAR_DECLARE(lstat64, int, const char *pathname, struct stat64 *statbuf);
STDIO_VAR_DECLARE(fstat, int, int fd, struct stat *statbuf);
STDIO_VAR_DECLARE(fstat64, int, int fd, struct stat64 *statbuf);
STDIO_VAR_DECLARE(fstatat, int, int dirfd, const char *pathname, struct stat *statbuf, int flags);
STDIO_VAR_DECLARE(fstatat64, int, int dirfd, const char *pathname, struct stat64 *statbuf, int flags);
STDIO_VAR_DECLARE(lseek64, off64_t, int fd, off64_t offset, int whence);
STDIO_VAR_DECLARE(preadv64, ssize_t, int fd, const struct iovec *iov, int iovcnt, off64_t offset);
STDIO_VAR_DECLARE(pwritev64, ssize_t, int fd, const struct iovec *iov, int iovcnt, off64_t offset);
STDIO_VAR_DECLARE(preadv64v2, ssize_t, int fd, const struct iovec *iov, int iovcnt, off64_t offset, int flags);
STDIO_VAR_DECLARE(pwritev64v2, ssize_t, int fd, const struct iovec *iov, int iovcnt, off64_t offset, int flags);
STDIO_VAR_DECLARE(posix_fadvise64, int, int fd, off64_t offset, off64_t len, int advice);
STDIO_VAR_DECLARE(readdir64_r, int, DIR *dirp, struct dirent64 *dentry, struct dirent64 **result);
STDIO_VAR_DECLARE(fdopen, FILE *, int fd, const char *mode);
STDIO_VAR_DECLARE(freopen, FILE *, const char *pathname, const char *mode, FILE *stream);
STDIO_VAR_DECLARE(freopen64, FILE *, const char *pathname, const char *mode, FILE *stream);
STDIO_VAR_DECLARE(dup3, int, int oldfd, int newfd, int flags);
STDIO_VAR_DECLARE(utimensat, int, int dirfd, const char *pathname, const struct timespec times[2], int flags);
STDIO_VAR_DECLARE(fsync, int, int fd);
STDIO_VAR_DECLARE(fdatasync, int, int fd);
STDIO_VAR_DECLARE(syncfs, int, int fd);

//** Looks up a pass through routine if needed.  On a missing one it returns -1 with ENOSYS
#define STDIO_VAR_GET(fn) if (fn ## _stdio == NULL) fn ## _stdio = dlsym(RTLD_NEXT, #fn); \
    if (fn ## _stdio == NULL) { errno = ENOSYS; return(-1); }

//***********************************************************************
// Helper functions
//***********************************************************************

//***********************************************************************
// lio_io_status - Converts a LIO return value to the POSIX version.
//    On an error LIO returns -errno but POSIX returns -1 and sets errno.
//    Anything else is returned as is.
//***********************************************************************

static ssize_t lio_io_status(ssize_t n)
{
    if (n >= 0) return(n);

    errno = -n;
    return(-1);
}

//***********************************************************************
// lio_rw_ok - Checks a read or write before it's done.  Returns 1 if it's OK, otherwise 0 with errno set.
//
//    pread(), pwrite() and the others with an offset fail with EINVAL if it's negative.  LStore takes any
//    negative offset to mean the current position, which only preadv2() and pwritev2() do, and only for -1.
//    allow_cur says the call is one of those or doesn't take an offset.
//
//    Reading from a descriptor that wasn't opened for reading, or writing to one that wasn't opened for
//    writing, fails with EBADF.  LStore can't check reads itself since FUSE's writeback cache reads through
//    files that are only open for writing.
//***********************************************************************

static int lio_rw_ok(fd_core_t *cfd, int is_write, off64_t offset, int allow_cur)
{
    int acc = cfd->flags & O_ACCMODE;

    if ((offset < 0) && ((allow_cur == 0) || (offset != -1))) {
        errno = EINVAL;
        return(0);
    }

    if ((cfd->flags & O_PATH) || ((is_write) ? (acc == O_RDONLY) : (acc == O_WRONLY))) {
        errno = EBADF;
        return(0);
    }

    return(1);
}

//***********************************************************************
// lio_seek_status - Same as lio_io_status but for seeks.  LIO uses ERANGE for an offset
//    before the start of the file but POSIX uses EINVAL.
//***********************************************************************

static off_t lio_seek_status(off_t n)
{
    if (n >= 0) return(n);

    errno = (n == -ERANGE) ? EINVAL : -n;
    return(-1);
}

//***********************************************************************

void get_stdio_fn()
{
#define ASSERT_EXISTS(name) assert_result_not_null(STDIO_WRAP_NAME(name) = dlsym(RTLD_NEXT, #name)); TBX_IO_WRAP_NAME(name) = STDIO_WRAP_NAME(name);
#define OK_IF_MISSING(name) STDIO_WRAP_NAME(name) = dlsym(RTLD_NEXT, #name); TBX_IO_WRAP_NAME(name) = STDIO_WRAP_NAME(name);
#include <tbx/io_assign.h>
#undef OK_IF_MISSING
#undef ASSERT_EXISTS

}

//***********************************************************************
// early_init - Sets up the descriptor table and the libc routines.  The constructor calls it, or the first call
//    that needs them if another library's constructor gets here first.  Until the constructor has finished
//    nothing is an LStore file so everything goes to libc.
//***********************************************************************

static void early_init()
{
    int i;
    fd_stdio_t *table;

    if (fd_table) return;

    //** Get the max number of open files
    n_fd_max = fdmax_suggested(NULL);

    tbx_type_malloc_clear(table, fd_stdio_t, 2*n_fd_max);
    for (i=0; i<2*n_fd_max; i++) {
        table[i].dfd._fileno = i;
    }

    //** Fill all the stdio symbols for passthru
    get_stdio_fn();

    n_fd_max2 = 2*n_fd_max;
    fd_table = table;
}

//***********************************************************************
// prefix_find - Returns the prefix an absolute, normalized local path is under or -1 if it's not an LStore path.
//    It has to match whole names: /lio/lfs isn't /lio/lfs2.
//***********************************************************************

static int prefix_find(const char *mypath)
{
    int i, n;

    for (i=0; i<n_prefix; i++) {
        n = prefix_table[i].len;
        if ((strncmp(prefix_table[i].prefix, mypath, n) == 0) &&
            ((mypath[n] == '/') || (mypath[n] == '\0') || (prefix_table[i].prefix[n-1] == '/'))) return(i);
    }

    return(-1);
}

//***********************************************************************
// prefix_lpath - The LStore path for a local path under prefix i.  It's the same one path_map() gives.
//***********************************************************************

static void prefix_lpath(int i, const char *mypath, char *lpath, int size)
{
    const char *rest = mypath + prefix_table[i].len;

    if (prefix_table[i].link) {
        snprintf(lpath, size, "%s%s", prefix_table[i].link, rest);
    } else {
        snprintf(lpath, size, "%s", (rest[0] == '\0') ? ROOT_PATH : rest);
    }
}

static int path_unmap(lio_fs_t *fs, int index, const char *lpath, char *local, int size);

//***********************************************************************
// path_dir_follow - Used for a ".." in a path.  What comes before it, path, has to be a directory.  If it's a
//    symlink to one, path is replaced with where it points so the ".." goes to that's parent like it does for
//    the kernel.  A link in LStore that points outside every prefix is left alone.  Returns 0 or -1 with errno set.
//***********************************************************************

static int path_dir_follow(char *path, int *plen)
{
    char lpath[PATH_MAX], rpath[OS_PATH_MAX], local[PATH_MAX];
    struct stat64 sb;
    lio_fs_t *fs;
    int i, ftype, n;
    char *r;

    i = prefix_find(path);
    if (i >= 0) {  //** It's in LStore
        fs = prefix_table[i].fs;
        prefix_lpath(i, path, lpath, sizeof(lpath));
        ftype = lio_fs_exists(fs, lpath);
        if (ftype <= 0) {
            errno = ENOENT;
            return(-1);
        }
        if ((ftype & OS_OBJECT_SYMLINK_FLAG) == 0) {
            if ((ftype & OS_OBJECT_DIR_FLAG) == 0) {
                errno = ENOTDIR;
                return(-1);
            }
            return(0);
        }

        //** A symlink.  Find where it goes
        if (lio_fs_realpath(fs, lpath, rpath) != 0) {
            errno = ENOENT;
            return(-1);
        }
        if ((ftype & OS_OBJECT_DIR_FLAG) == 0) {  //** A link to a file, or to nothing
            errno = (lio_fs_exists(fs, rpath) > 0) ? ENOTDIR : ENOENT;
            return(-1);
        }
        if (path_unmap(fs, i, rpath, local, sizeof(local)) != 0) return(0);  //** Can't show it so go by name
    } else {  //** A local path
        STDIO_VAR_GET(lstat64);
        if (lstat64_stdio(path, &sb) != 0) return(-1);
        if (!S_ISLNK(sb.st_mode)) {
            if (!S_ISDIR(sb.st_mode)) {
                errno = ENOTDIR;
                return(-1);
            }
            return(0);
        }

        STDIO_VAR_GET(stat64);
        if (stat64_stdio(path, &sb) != 0) return(-1);
        if (!S_ISDIR(sb.st_mode)) {
            errno = ENOTDIR;
            return(-1);
        }
        r = realpath(path, local);  //** libc's.  We don't wrap it
        if (r == NULL) return(-1);
    }

    n = strlen(local);
    if (n >= PATH_MAX) {
        errno = ENAMETOOLONG;
        return(-1);
    }
    memcpy(path, local, n+1);
    *plen = n;
    return(0);
}

//***********************************************************************
// path_dotdot - Normalizes an absolute path the way the kernel would see it.  "//", "." and trailing "/"s are
//    dropped.  For a "..", what comes before it has to be a directory, and if it's a symlink the ".." goes to
//    the parent of what it points to.  The result goes in out.  Returns 0 or -1 with errno set.
//***********************************************************************

static int path_dotdot(const char *path, char *out)
{
    const char *p, *e;
    int n, olen;

    olen = 0;
    out[0] = '\0';
    for (p = path; *p != '\0'; p = e) {
        while (*p == '/') p++;
        if (*p == '\0') break;
        for (e = p; (*e != '\0') && (*e != '/'); e++) {}
        n = e - p;

        if ((n == 1) && (p[0] == '.')) continue;
        if ((n == 2) && (p[0] == '.') && (p[1] == '.')) {
            if (olen == 0) continue;   //** The root is its own parent
            if (path_dir_follow(out, &olen) != 0) return(-1);
            while ((olen > 0) && (out[olen-1] != '/')) olen--;  //** Drop the last name
            if (olen > 0) olen--;    //** and the '/' before it
            out[olen] = '\0';
            continue;
        }

        if ((olen + 1 + n) >= PATH_MAX) {
            errno = ENAMETOOLONG;
            return(-1);
        }
        out[olen++] = '/';
        memcpy(out + olen, p, n);
        olen += n;
        out[olen] = '\0';
    }

    if (olen == 0) {
        out[0] = '/';
        out[1] = '\0';
    }
    return(0);
}

//***********************************************************************
// path_map - Works out if the path is in LStore.  If not NULL is returned and fullpath has the path to give
//    libc.  If it is, the LStore path is returned + len.  If the path can't be resolved, for example a ".."
//    after something that's missing or isn't a directory, or it's PATH_MAX or longer (ENAMETOOLONG, like the
//    kernel), PATH_MAP_ERR is returned with errno set.
//    path_map_full() with resolve=0 handles ".." by name instead, which is what a symlink's target needs.
//***********************************************************************

static const char path_map_err_mark = '\0';
#define PATH_MAP_ERR (&path_map_err_mark)

static const char *path_map_full(int dirfd, const char *path, int *index, int *len, char *buffer, char *fbuffer, char **fullpath, lio_fs_t **fs, int resolve);

const char *path_map(int dirfd, const char *path, int *index, int *len, char *buffer, char *fbuffer, char **fullpath, lio_fs_t **fs)
{
    return(path_map_full(dirfd, path, index, len, buffer, fbuffer, fullpath, fs, 1));
}

static const char *path_map_full(int dirfd, const char *path, int *index, int *len, char *buffer, char *fbuffer, char **fullpath, lio_fs_t **fs, int resolve)
{
    fd_core_t *cfd;
    int i, n;
    char buf2[PATH_MAX];
    const char *mypath = path;
    char *npath = NULL;

    FPRINTF("path_map: dirfd=%d cwd=%s path=%s\n", dirfd, cwd, path);

    EARLY_INIT();
    *fs = NULL;
    buffer[0] = '\0';
    if (fullpath != NULL) *fullpath = (char *)path;  //** What's passed on if it's not an LStore path
    if (path[0] != '/') { //**Relative path so convert it
        if (lock == NULL) return(NULL);  //** Still in startup mode
        if ((dirfd != AT_FDCWD) && ((dirfd < 0) || (dirfd >= n_fd_max2))) return(NULL);  //** Let libc report the bad descriptor
        apr_thread_mutex_lock(lock);
        if (dirfd != AT_FDCWD) { //** Got a directory prefix so use it
            cfd = fd_table[dirfd].cfd;
            if ((cfd) && (cfd->sname_dir)) {
                snprintf(buffer, PATH_MAX, "%s/%s", cfd->sname_dir, path);
                FPRINTF("path_map: dirfd=%d path=%s dir_path=%s fullpath=%s\n", dirfd, path, cfd->sname_dir, buffer);
            } else {
                FPRINTF("path_map: dirfd=%d path=%s MISSING directory!\n", dirfd, path);
                apr_thread_mutex_unlock(lock);
                return(NULL);  //** Don't have a dir fd so this is actually an error
            }
        } else {
            snprintf(buffer, PATH_MAX, "%s/%s", cwd, path);
            FPRINTF("path_map: dirfd=%d CWD adjustment cwd=%s path=%s\n", dirfd, cwd, buffer);
        }
        apr_thread_mutex_unlock(lock);
        mypath = buffer;
        FPRINTF("path_map: dirfd=%d pretest path=%s\n", dirfd, mypath);
        if (fullpath != NULL) {
            *fullpath = fbuffer;
            strncpy(fbuffer, mypath, PATH_MAX);
        }
    }

    //** See if we need to normalize the path
    if ((np_regex) && (tbx_path_is_normalized(np_regex, mypath) == 0)) {
        if (resolve) {
            if (path_dotdot(mypath, fbuffer) != 0) return(PATH_MAP_ERR);
        } else {
            if (strlen(mypath) >= PATH_MAX) {  //** Too long for fbuffer, and the kernel would refuse it too
                errno = ENAMETOOLONG;
                return(PATH_MAP_ERR);
            }
            npath = tbx_normalize_path(mypath, fbuffer);
            if (npath == NULL) return(NULL);
        }
        strncpy(buffer, fbuffer, PATH_MAX);
        mypath = buffer;
        if (fullpath) *fullpath = fbuffer;
    }


    FPRINTF("path_map: path=%s n_prefix=%d\n", mypath, n_prefix);
    for (i=0; i<n_prefix; i++) {
        FPRINTF("path_map: path=%s prefix=%s i=%d\n", mypath, prefix_table[i].prefix, i);
        n = prefix_table[i].len;
        if ((strncmp(prefix_table[i].prefix, mypath, n) == 0) &&   //** It has to match whole names: /lio/lfs isn't /lio/lfs2
            ((mypath[n] == '/') || (mypath[n] == '\0') || (prefix_table[i].prefix[n-1] == '/'))) {
            *index = i;
            *fs = prefix_table[i].fs;
            if (prefix_table[i].link) { //** Got a link
                *len = 0;
                if (buffer == mypath) {
                    n = snprintf(buf2, PATH_MAX, "%s%s", prefix_table[i].link, mypath + prefix_table[i].len);
                    memcpy(buffer, buf2, n+1);
                } else {
                    snprintf(buffer, PATH_MAX, "%s%s", prefix_table[i].link, mypath + prefix_table[i].len);
                    mypath = buffer;
                }
                FPRINTF("path_map: MATCH-LINK path=%s prefix=%s i=%d\n", mypath, prefix_table[i].prefix, i);
            } else {
                *len = prefix_table[i].len;
                if (mypath[*len] == '\0') {  //** Just accessing the LStore ROOT
                    *len = 0;
                    mypath = ROOT_PATH;
                    FPRINTF("path_map: MATCH-ROOT path=%s prefix=%s i=%d\n", mypath, prefix_table[i].prefix, i);
                }
                FPRINTF("path_map: MATCH path=%s prefix=%s i=%d\n", mypath, prefix_table[i].prefix, i);
            }
            return(mypath);
        }
    }

    return(NULL);
}

//***********************************************************************
// path_unmap - The reverse of path_map.  Turns an absolute LStore path into the local path that shows it.  The
//    prefix the object was found under is tried first.  Returns 0 on success and -1 if no prefix shows it.
//***********************************************************************

static int path_unmap(lio_fs_t *fs, int index, const char *lpath, char *local, int size)
{
    int i, j, n;
    prefix_t *p;

    for (j=-1; j<n_prefix; j++) {
        i = (j == -1) ? index : j;
        if ((i < 0) || (i >= n_prefix)) continue;
        p = &(prefix_table[i]);
        if ((p->fs != fs) && (lio_fs_same_namespace(p->fs, fs) != 1)) continue;

        if ((p->link == NULL) || (strcmp(p->link, "/") == 0)) {  //** The whole namespace is under the prefix
            n = snprintf(local, size, "%s%s", p->prefix, lpath);
        } else if ((strncmp(lpath, p->link, p->link_len) == 0) && ((lpath[p->link_len] == '/') || (lpath[p->link_len] == '\0'))) {
            n = snprintf(local, size, "%s%s", p->prefix, lpath + p->link_len);
        } else {
            continue;
        }
        if (n < size) return(0);
    }

    return(-1);
}

//***********************************************************************
// fstat_lio - Does a stat on an LStore file descriptor.  Open files use the handle so it still works after
//    the file is renamed or removed.  Returns 0 or -1 with errno set.
//***********************************************************************

static int fstat_lio(fd_core_t *cfd, struct stat *statbuf)
{
    int err;

    if (cfd->lfd) {
        err = lio_fs_fstat(cfd->fs, cfd->lfd, statbuf);
    } else if (cfd->lname_dir) {  //** A directory opened with open()
        err = lio_fs_stat(cfd->fs, NULL, cfd->lname_dir, statbuf, NULL, 0, no_cache_stat_if_file);
    } else {
        err = -EBADF;
    }

    return(lio_io_status(err));
}

//***********************************************************************
// fd_is_lio - Returns the core FD if fd is an LStore one or NULL otherwise.  Before the wrapper is set up
//    nothing is an LStore one.
//***********************************************************************

static fd_core_t *fd_is_lio(int fd)
{
    fd_core_t *cfd;

    EARLY_INIT();
    if ((fd < 0) || (fd >= n_fd_max2)) return(NULL);
    cfd = fd_table[fd].cfd;
    return((CFD_IS_STD(fd, cfd)) ? NULL : cfd);
}

//***********************************************************************
// fd_lio_path_hold - Returns the LStore path for an LStore FD.  For an open file it's the file's current name, not
//    the one it was opened with, and it stays put until fd_lio_path_release() is called.  If there isn't one
//    NULL is returned with errno set.
//***********************************************************************

static const char *fd_lio_path_hold(fd_core_t *cfd)
{
    if (cfd->lfd) return(lio_fs_fd_path_hold(cfd->fs, cfd->lfd));
    if (cfd->lname_dir) return(cfd->lname_dir);  //** A directory

    errno = EBADF;
    return(NULL);
}

//***********************************************************************
// fd_lio_path_release - Releases the path from fd_lio_path_hold().  errno is kept.
//***********************************************************************

static void fd_lio_path_release(fd_core_t *cfd, const char *path)
{
    int err = errno;

    if (cfd->lfd) lio_fs_fd_path_release(cfd->fs, cfd->lfd, path);
    errno = err;
}

//***********************************************************************
// stat_lio - Does the LStore side of the stat calls.  dirfd and flags are the same as for fstatat(), including
//    AT_EMPTY_PATH.  If it's not an LStore object 1 is returned and fullpath has the path to pass on.
//    Otherwise it returns 0 or -1 with errno set.
//***********************************************************************

static int stat_lio(int dirfd, const char *pathname, struct stat *statbuf, int flags, char *buffer, char *fbuffer, char **fullpath)
{
    const char *fname;
    int index, len, err;
    lio_fs_t *fs;
    fd_core_t *cfd;

    *fullpath = (char *)pathname;

    if ((flags & AT_EMPTY_PATH) && (pathname[0] == '\0')) {  //** It's the descriptor itself
        cfd = fd_is_lio(dirfd);
        return((cfd) ? fstat_lio(cfd, statbuf) : 1);
    }

    fname = path_map(dirfd, pathname, &index, &len, buffer, fbuffer, fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) return(1);

    err = lio_fs_stat(fs, NULL, fname + len, statbuf, NULL, ((flags & AT_SYMLINK_NOFOLLOW) ? 1 : 0), no_cache_stat_if_file);
    FPRINTF("stat_lio: fname=%s flags=%d err=%d\n", fname + len, flags, err);
    return(lio_io_status(err));
}

//***********************************************************************

fd_core_t *corefd_new(int mode, int flags, int fileno, FILE *sfd, lio_fd_t *lfd, DIR *sdir, lio_fs_dir_iter_t *ldir, lio_fs_t *fs)
{
    fd_core_t *cfd;

    tbx_type_malloc_clear(cfd, fd_core_t, 1);
    cfd->mode = mode;
    cfd->flags = flags;
    cfd->fileno = fileno;
    cfd->sfd = sfd;
    cfd->lfd = lfd;
    cfd->sdir = sdir;
    cfd->ldir = ldir;
    cfd->dup_count = 1;
    cfd->fs = fs;

    return(cfd);
}

//***********************************************************************
// cfd_free - Releases a core FD.  Anything it has open has to be closed already.
//***********************************************************************

static void cfd_free(fd_core_t *cfd)
{
    if (cfd->lname_dir) tbx_free(cfd->lname_dir);
    if (cfd->sname_dir) tbx_free(cfd->sname_dir);
    tbx_free(cfd);
}

//***********************************************************************
// cfd_set_dir_names - Stores a directory's LStore and local names so it can be used with fstat(), fchdir(),
//    the *at() calls, and reopened by rewinddir().  lname is NULL for a local directory.
//***********************************************************************

static void cfd_set_dir_names(fd_core_t *cfd, const char *lname, const char *sname)
{
    int n;

    if (lname) cfd->lname_dir = tbx_stk_strdup(lname);
    cfd->sname_dir = tbx_stk_strdup(sname);
    n = strlen(cfd->sname_dir);
    if ((n > 1) && (cfd->sname_dir[n-1] == '/')) cfd->sname_dir[n-1] = '\0';
}

//***********************************************************************

int get_free_slot(int dup_fd, fd_core_t *cfd, int get_lowest)
{
    int i, slot, start;

    apr_thread_mutex_lock(lock);
    start = (get_lowest) ? 0 : next_slot;
    for (i=0; i<n_fd_max; i++) {
        slot = ((i+start) % n_fd_max) + n_fd_max;
        FPRINTF("GET_FREE_SLOT: returning %d\n", slot);
        if (fd_table[slot].cfd == NULL) {
            if (get_lowest == 0) next_slot = slot + 1;
            fd_table[slot].fd_flags = 0;
            if (dup_fd >= 0) {
                fd_table[dup_fd].cfd->dup_count++;
                fd_table[slot].cfd = fd_table[dup_fd].cfd;
            } else {
                fd_table[slot].cfd = cfd;
            }
            apr_thread_mutex_unlock(lock);
            return(slot);
        }
    }
    apr_thread_mutex_unlock(lock);

    //** We should never make it here
    return(-1);
}

//***********************************************************************
// cfd_close - Closes what an LStore core FD has open and releases it.  Returns 0 or -1 with errno set.
//***********************************************************************

static int cfd_close(fd_core_t *cfd)
{
    int ret = 0;

    if (cfd->ldir) lio_fs_closedir(cfd->ldir);  //** It's a directory from fdopendir() closed without closedir()
    if (cfd->lfd) ret = lio_io_status(lio_fs_close(cfd->fs, cfd->lfd));
    cfd_free(cfd);
    return(ret);
}

//***********************************************************************
// slot_set - Puts cfd_new, which can be NULL, in the slot for fd and drops what was there.  If that was the last
//    descriptor for an LStore file the file is closed.  The kernel's descriptor isn't touched.  Returns 0 or
//    -1 with errno set if closing the LStore file failed.
//***********************************************************************

static int slot_set(int fd, fd_core_t *cfd_new)
{
    fd_core_t *cfd;
    int last;

    TABLE_LOCK();
    cfd = fd_table[fd].cfd;
    fd_table[fd].cfd = cfd_new;
    fd_table[fd].fd_flags = 0;
    if (cfd_new) cfd_new->dup_count++;
    last = 0;
    if (cfd) {
        cfd->dup_count--;
        if (cfd->dup_count <= 0) last = 1;
    }
    TABLE_UNLOCK();

    return((last) ? cfd_close(cfd) : 0);
}

//***********************************************************************
// reserve_fd - Holds a number below n_fd_max with the kernel so open() and the like can't hand it out while an
//    LStore file is using it.  Whatever the kernel had there is closed, like dup2() does.  The placeholder can't be
//    read or written so anything going around the wrapper gets EBADF.  Returns 0 or -1 with errno set.
//***********************************************************************

static int reserve_fd(int fd)
{
    int tmp, err;

    if (openat64_stdio == NULL) { assert_result_not_null(openat64_stdio = dlsym(RTLD_NEXT, "openat64")); }
    tmp = openat64_stdio(AT_FDCWD, "/dev/null", O_PATH);
    if (tmp == -1) return(-1);
    if (tmp == fd) return(0);  //** It was the lowest free one

    err = dup2_stdio(tmp, fd);
    close_stdio(tmp);
    return((err == -1) ? -1 : 0);
}

//***********************************************************************
// close_and_reserve - Closes a descriptor and its stream, if there is one.  stream is a normal stdio stream, not an
//    LStore one.  Returns 0 or -1 with errno set.
//***********************************************************************

int close_and_reserve(int fd, FILE *stream)
{
    fd_core_t *cfd;
    int ret;

    FPRINTF("CAR: n_fd_max=%d fd=%d stream=%p\n", n_fd_max, fd, stream);

    EARLY_INIT();
    if ((fd<0) || (fd>=n_fd_max2)) {
        if (stream) return(fclose_stdio(stream));  //** A stream without a descriptor, like from fmemopen()
        errno = EBADF;
        return(-1);
    }

    cfd = fd_table[fd].cfd;
    if (CFD_IS_STD(fd, cfd)) {  //** Normal file.  Drop its core FD, a directory's, first since the number can be reused once it's closed
        if (cfd) slot_set(fd, NULL);
        return((stream) ? fclose_stdio(stream) : close_stdio(fd));
    }

    if (cfd == NULL) {  //** Nothing open there
        if (stream) return(fclose_stdio(stream));
        errno = EBADF;
        return(-1);
    }

    //** It's an LStore file
    ret = slot_set(fd, NULL);
    if (fd < n_fd_max) {  //** Let go of the number we were holding with the kernel
        if (stream) {
            fclose_stdio(stream);
        } else {
            close_stdio(fd);
        }
    }

    return(ret);
}

//***********************************************************************

int local_dir_is_empty(const char *path)
{
    DIR *dir;
    struct dirent *dentry;

    dir = opendir_stdio(path);
    if (!dir) return(-1);
    dentry = readdir_stdio(dir);  //** This should be "."
    if (dentry == NULL) { closedir_stdio(dir); return(1); }
    dentry = readdir_stdio(dir);  //** This should be ".."
    if (dentry == NULL) { closedir_stdio(dir); return(1); }

    dentry = readdir_stdio(dir);  //** This should be the 1st actual object
    if (dentry == NULL) { closedir_stdio(dir); return(1); }

    closedir_stdio(dir);
    return(0);
}


//***********************************************************************

int lio_dir_is_empty(lio_fs_t *fs, const char *path)
{
    lio_fs_dir_iter_t *dir;
    char *dname;
    struct stat stat;
    int err;

    //** Make sure the directory exists and we can open it
    dir = lio_fs_opendir(fs, NULL, path, 1);
    if (!dir) return(-1);

    //** This should be the 1st entry of "."
    if (lio_fs_readdir(dir, &dname, &stat, NULL, NULL) != 0) { lio_fs_closedir(dir); return(1); }
    if (dname) tbx_free(dname);

    //** This is ".."
    if (lio_fs_readdir(dir, &dname, &stat, NULL, NULL) != 0) { lio_fs_closedir(dir); return(1); }
    if (dname) tbx_free(dname);

    //** This should be the 1st real entry.  Only the end of the listing means it's empty, not a failed listing.
    err = lio_fs_readdir(dir, &dname, &stat, NULL, NULL);
    if (err != 0) { lio_fs_closedir(dir); return((err == 1) ? 1 : -1); }
    if (dname) tbx_free(dname);

    lio_fs_closedir(dir);
    return(0);
}

//***********************************************************************
// STDIO wrapper functions follow
//***********************************************************************

int chdir_lio(const char *path)
{
    char buffer[PATH_MAX];
    const char *mycwd;

    mycwd = path;
    apr_thread_mutex_lock(lock);
    FPRINTF("chdir_lio: START cwd=%s path=%s\n", cwd, path);
    if (path[0] != '/') { //**Relative path so convert it
        snprintf(buffer, PATH_MAX, "%s/%s", cwd, path);
        mycwd = buffer;
    }

    cwd_len = strlen(mycwd) + 1;
    memcpy(cwd, mycwd, cwd_len); //** Get the NULL terminator
    if (cwd[cwd_len-2] == '/') {
        cwd[cwd_len-2] = '\0';
        cwd_len--;
    }

    FPRINTF("chdir_lio: END cwd=%s\n", cwd);

    apr_thread_mutex_unlock(lock);

    return(0);
}

//***********************************************************************

int WRAPPER_PREFIX(chdir)(const char *path)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    char *fullpath;
    const char *fname;
    int index, len, err, ftype;
    lio_fs_t *fs;

    FPRINTF("chdir. path=%s\n", path);

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, path, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        FPRINTF("chdir. normal path=%s\n", fullpath);
        TABLE_LOCK();
        err = chdir_stdio(fullpath);
        if (err == 0) {
            getcwd_stdio(cwd, sizeof(cwd));
            cwd_len = strlen(cwd) + 1;
        }
        TABLE_UNLOCK();
        return(err);
    }

    //** We're changing to an LStore path
    //** Make sure it exists first and is a directory
    ftype = lio_fs_exists(fs, fname + len);
    if (ftype <= 0) {
        errno = ENOENT;
        return(-1);
    } else if ((ftype & OS_OBJECT_DIR_FLAG) == 0) {
        errno = ENOTDIR;
        return(-1);
    }

    err = chdir_lio(fullpath);  //** The full path has any . and .. taken out
    FPRINTF("chdir. lio newcwd=%s\n", cwd);

    return(err);
}

//***********************************************************************

int WRAPPER_PREFIX(fchdir)(int fd)
{
    fd_core_t *cfd;
    int err;

    FPRINTF("fchdir=%d\n", fd);
    SANITY_CHECK_FD(fd, -1);

    cfd = fd_table[fd].cfd;
    if (CFD_IS_STD(fd, cfd)) {
        TABLE_LOCK();
        err = fchdir_stdio(fd);
        if (err == 0) {
            getcwd_stdio(cwd, sizeof(cwd));
            cwd_len = strlen(cwd) + 1;
        }
        TABLE_UNLOCK();
        return(err);
    }

    if (cfd == NULL) {  //** An LStore number that isn't open
        errno = EBADF;
        return(-1);
    }
    if (cfd->sname_dir) {
        return(chdir_lio(cfd->sname_dir));
    }

    errno = ENOTDIR;
    return(-1);
}

//***********************************************************************

char *WRAPPER_PREFIX(getcwd)(char *buf, size_t size)
{
    char *ptr;
    int n = size;

    if (cwd_len < 0) {  //** Called before our constructor has worked out the cwd
        EARLY_INIT();
        return(getcwd_stdio(buf, size));
    }

    ptr = NULL;
    TABLE_LOCK();
    FPRINTF("getcwd: cwd=%s buf=%p size=%d\n", cwd, buf, n);
    if (buf) {
        if (n < cwd_len) {
            errno = ERANGE;
        } else {
            memcpy(buf, cwd, cwd_len);
            ptr = buf;
       }
    } else {  //** The caller releases this with free() so it can't come from tbx_malloc
        if (n == 0) {
            ptr = malloc(cwd_len);
            if (ptr) memcpy(ptr, cwd, cwd_len);
        } else if (n >= cwd_len) {
            ptr = malloc(n);
            if (ptr) memcpy(ptr, cwd, cwd_len);
        } else {
            errno = ERANGE;
        }
    }
    TABLE_UNLOCK();

    FPRINTF("getcwd: cwd=%s ptr=%s errno=%d\n", cwd, ptr, errno);

    return(ptr);
}

//***********************************************************************

char *WRAPPER_PREFIX(get_current_dir_name)(void)
{
    char *ptr;

    if (cwd_len < 0) {  //** Called before our constructor has worked out the cwd
        EARLY_INIT();
        return(getcwd_stdio(NULL, 0));
    }

    TABLE_LOCK();
    ptr = malloc(cwd_len);  //** The caller releases this with free()
    if (ptr) memcpy(ptr, cwd, cwd_len);
    TABLE_UNLOCK();

    return(ptr);
}

//***********************************************************************

int WRAPPER_PREFIX(fchmodat)(int dirfd, const char *pathname, mode_t mode, int flags)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len, err;
    lio_fs_t *fs;

    FPRINTF("fchmodat: dirfd=%d pathname=%s\n", dirfd, pathname);

    //** See if we handle it or pass it thru
    fname = path_map(dirfd, pathname, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(fchmodat_stdio(dirfd, fullpath, mode, flags));
    }

    //** It's a LIO file
    err = lio_fs_chmod(fs, NULL, fname + len, mode);
    if (err != 0) {
        errno = -err;
        err = -1;
    }

    return(err);
}

//***********************************************************************

FD_PATH_TEMPLATE(fchmod, int, (int fd, mode_t mode), fchmod_stdio(fd, mode), lio_fs_chmod(cfd->fs, NULL, path, mode))

//***********************************************************************

int WRAPPER_PREFIX(chmod)(const char *pathname, mode_t mode)
{
    return(WRAPPER_PREFIX(fchmodat)(AT_FDCWD, pathname, mode, 0));
}


//***********************************************************************
// renameat2 - NOTE: we don't support a non-0 flags option! for LIO file combos
//***********************************************************************

int WRAPPER_PREFIX(renameat2)(int olddirfd, const char *oldpath, int newdirfd, const char *newpath, unsigned int flags)
{
    char newbuf[PATH_MAX];
    char oldbuf[PATH_MAX];
    char fnewbuf[PATH_MAX];
    char foldbuf[PATH_MAX];
    const char *fnew, *fold;
    char *newfull, *oldfull;
    int index_old, index_new, len_old, len_new, err, ftype, is_dir, ftype_old;
    struct stat sbuf;
    lio_fs_t *fs_old;
    lio_fs_t *fs_new;

    FPRINTF("renameat2: old=%s new=%s\n", oldpath, newpath);

    //** See if we handle it or pass it thru
    fold = path_map(olddirfd, oldpath, &index_old, &len_old, oldbuf, foldbuf, &oldfull, &fs_old);
    fnew = path_map(newdirfd, newpath, &index_new, &len_new, newbuf, fnewbuf, &newfull, &fs_new);
    if ((fold == PATH_MAP_ERR) || (fnew == PATH_MAP_ERR)) return(-1);
    if (fold) fold += len_old;  //** Strip the local prefix to get the LStore path
    if (fnew) fnew += len_new;

    err = 0;
    if (fold && fnew) { //** Both are LIO paths
        if (flags) {errno = EINVAL; return(-1); }
        if (lio_fs_same_namespace(fs_old, fs_new) != 1) { errno = EXDEV; return(-1); }  //** Make sure they are using the same LStore namespace
        err = lio_fs_rename(fs_old, NULL, fold, fnew);
        if (err != 0) {  //** It returns the -errno
            errno = -err;
            err = -1;
        }
        return(err);
    } else if (fold) { //** Source is LIO and dest is local
        if (flags) {errno = EINVAL; return(-1); }
        ftype_old = lio_fs_exists(fs_old, fold);
        is_dir = ftype_old & OS_OBJECT_DIR_FLAG;
        FPRINTF("renameat2: lio2local: ftype_old=%d is_dir=%d\n", ftype_old, is_dir);
        if (is_dir) { //** It's a directory rename on different mounts.. So only works with empty dirs
            //** MAke sure the source is empty
            if (lio_dir_is_empty(fs_old, fold) == 1) {
                ftype = lio_os_local_filetype(newfull);
                FPRINTF("renameat2: lio2local: ftype_new=%d lio_dir_is_empty=1\n", ftype);
                if (ftype == 0) { //** Dest doesn't exist so create it
                    lio_fs_stat(fs_old, NULL, fold, &sbuf, NULL, 1, no_cache_stat_if_file);
                    err = mkdirat_stdio(newdirfd, newpath, sbuf.st_mode);
                } else {  //** Destination already exists
                    if ((ftype & OS_OBJECT_DIR_FLAG) == 0) {
                        errno = ENOTDIR;
                        err = -1;
                    }
                }
            } else { //** It's not empty so no simple rename
                FPRINTF("renameat2: lio2local: lio_dir_is_empty=0\n");
                errno = EXDEV;
                err = -1;
            }
        } else { //** It's a normal file
            FPRINTF("renameat2: lio2local: %s -> %s\n", fold, newfull);
            ftype = lio_os_local_filetype(newfull);
            if (ftype & OS_OBJECT_DIR_FLAG) { //** It's a directory so kick out
                errno = EXDEV;
                err = -1;
            } else {
                err = lio_fs_copy(fs_old, NULL, 1, fold, 0, newfull, -1, 0, 0, NULL);
                if (err != 0) {  //** It doesn't say why
                    errno = EIO;
                    err = -1;
                }
            }
            FPRINTF("renameat2: lio2local: %s -> %s  err=%d\n", fold, newfull, err);
        }

        FPRINTF("renameat2: lio2local: err=%d errno=%d\n", err, errno);
        if (err == 0) lio_fs_object_remove(fs_old, NULL, fold, ftype_old);
        return(err);
    } if (fnew) { //** Source is local and dest is LIO
        if (flags) {errno = EINVAL; return(-1); }
        ftype_old = lio_os_local_filetype(oldfull);
        is_dir = ftype_old & OS_OBJECT_DIR_FLAG;
        if (is_dir) { //** It's a directory rename which only works with empty dirs across mounts
            //** Make sure the source is empty
            if (local_dir_is_empty(oldfull) == 1) {
                ftype = lio_fs_exists(fs_new, fnew);
                if (ftype == 0) { //** Dest doesn't exist so create it
                    sbuf.st_mode = 0;
#ifdef _STAT_VER
                    __xstat_stdio(_STAT_VER, oldfull, &sbuf);
#else
                    __xstat_stdio(0, oldfull, &sbuf);
#endif
                    err = lio_fs_object_create(fs_new, NULL, fnew, sbuf.st_mode, 0);
                    if (err != 0) {  //** It returns the -errno
                        errno = -err;
                        err = -1;
                    }
                } else {  //** Destination already exists
                    if ((ftype & OS_OBJECT_DIR_FLAG) == 0) {
                        errno = ENOTDIR;
                        err = -1;
                    }
                }
            } else { //** It's not empty so no simple rename
                errno = EXDEV;
                err = -1;
            }
        } else { //** It's a normal file
            FPRINTF("renameat2: local2lio: %s -> %s\n", oldfull, fnew);
            ftype = lio_fs_exists(fs_new, fnew);
            if (ftype & OS_OBJECT_DIR_FLAG) { //** It's a directory so kick out
                errno = EXDEV;
                err = -1;
            } else {
                err = lio_fs_copy(fs_new, NULL, 0, oldfull, 1, fnew, -1, 0, 0, NULL);
                if (err != 0) {  //** It doesn't say why
                    errno = EIO;
                    err = -1;
                }
            }
            FPRINTF("renameat2: local2lio: %s -> %s err=%d\n", oldfull, fnew, err);
        }

        FPRINTF("renameat2: local2lio: err=%d errno=%d\n", err, errno);
        if (err == 0) remove_stdio(oldfull);
        return(err);
    }

    //** Both the source and dest are local
    err = renameat2_stdio(olddirfd, oldpath, newdirfd, newpath, flags);
    return(err);
}

//***********************************************************************

int WRAPPER_PREFIX(renameat)(int olddirfd, const char *oldpath, int newdirfd, const char *newpath)
{
    return(WRAPPER_PREFIX(renameat2)(olddirfd, oldpath, newdirfd, newpath, 0));
}

//***********************************************************************

int WRAPPER_PREFIX(rename)(const char *oldpath, const char *newpath)
{
    return(WRAPPER_PREFIX(renameat2)(AT_FDCWD, oldpath, AT_FDCWD, newpath, 0));
}

//***********************************************************************

int WRAPPER_PREFIX(symlinkat)(const char *target, int newdirfd, const char *linkpath)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    char tbuffer[PATH_MAX];
    char tfbuffer[PATH_MAX];
    char oob[PATH_MAX];
    const char *fname, *tname;
    char *fullpath, *tfullpath;
    int index, len, tindex, tlen, err;
    lio_fs_t *fs, *tfs;

    FPRINTF("symlinkat: dirfd=%d target=%s linkpath=%s\n", newdirfd, target, linkpath);

    //** See if we handle it or pass it thru
    fname = path_map(newdirfd, linkpath, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(symlinkat_stdio(target, newdirfd, linkpath));
    }

    //** An absolute target is stored the way lio_fuse does it so LStore can follow it.  One that's in this
    //** LStore namespace is stored as its LStore path, and anything else gets the out of bounds prefix.
    if (target[0] == '/') {
        tname = path_map_full(AT_FDCWD, target, &tindex, &tlen, tbuffer, tfbuffer, &tfullpath, &tfs, 0);  //** Not resolved.  It doesn't have to exist
        if (tname == PATH_MAP_ERR) return(-1);  //** errno is set
        if ((tname) && ((tfs == fs) || (lio_fs_same_namespace(fs, tfs) == 1))) {
            target = tname + tlen;
        } else {
            if (snprintf(oob, sizeof(oob), "%s%s", OS_SL_OOB_MAGIC, target) >= (int)sizeof(oob)) {
                errno = ENAMETOOLONG;
                return(-1);
            }
            target = oob;
        }
    }

    //** It's a LIO file
    err = lio_fs_symlink(fs, NULL, target, fname + len);
    if (err != 0) {
        errno = -err;
        err = -1;
    }

    return(err);
}

//***********************************************************************

int WRAPPER_PREFIX(symlink)(const char *target, const char *linkpath)
{
    return(symlinkat(target, AT_FDCWD, linkpath));
}

//***********************************************************************

int WRAPPER_PREFIX(linkat)(int olddirfd, const char *oldpath, int newdirfd, const char *newpath, int flags)
{
    char obuf[PATH_MAX], nbuf[PATH_MAX];
    char fobuf[PATH_MAX], fnbuf[PATH_MAX];
    const char *ofname, *nfname;
    char *ofull, *nfull;
    int oindex, olen, nindex, nlen, err;
    lio_fs_t *fs_old;
    lio_fs_t *fs_new;

    FPRINTF("linkat: olddirfd=%d oldpath=%s newdirfd=%d newpath=%s flags=%d\n", olddirfd, oldpath, newdirfd, newpath, flags);

    //** See if we handle it or pass it thru. You can only hardlink within LStore or external. No mixing
    //** So we have to check both the source and destination paths
    ofname = path_map(olddirfd, oldpath, &oindex, &olen, obuf, fobuf, &ofull, &fs_old);
    nfname = path_map(newdirfd, newpath, &nindex, &nlen, nbuf, fnbuf, &nfull, &fs_new);
    if ((ofname == PATH_MAP_ERR) || (nfname == PATH_MAP_ERR)) return(-1);

    if ((ofname == NULL) && (nfname == NULL)) {
        FPRINTF("linkat: normal olddirfd=%d oldpath=%s newdirfd=%d newpath=%s flags=%d\n", olddirfd, oldpath, newdirfd, newpath, flags);
        return(linkat_stdio(olddirfd, oldpath, newdirfd, newpath, flags));
    } else if ((ofname == NULL) || (nfname == NULL)) { //** Mix case so throw an error
        FPRINTF("linkat: ERROR mixed olddirfd=%d oldpath=%s newdirfd=%d newpath=%s flags=%d\n", olddirfd, oldpath, newdirfd, newpath, flags);
        errno = EXDEV;
        return(-1);
    }

    FPRINTF("linkat: lio ofname=%s nfname=%s\n", ofname, nfname);

    //** If we make it here then both paths are on LStore
    if (lio_fs_same_namespace(fs_old, fs_new) != 1) { errno = EXDEV; return(-1); }  //** Make sure they are using the same LStore namespace
    ofname += olen;  //** Strip the local prefixes to get the LStore paths
    nfname += nlen;
    err = lio_fs_hardlink(fs_old, NULL, ofname, nfname);
    FPRINTF("linkat: lio ofname=%s nfname=%s err=%d\n", ofname, nfname, err);
    if (err != 0) {
        errno = -err;
        err = -1;
    }

    return(err);
}

//***********************************************************************

int WRAPPER_PREFIX(link)(const char *oldpath, const char *newpath)
{
    return(linkat(AT_FDCWD, oldpath, AT_FDCWD, newpath, 0));
}

//***********************************************************************
// fopen2open_flags - Converts an fopen() mode to open() flags.  The mode starts with r, w, or a and can be followed
//    by any of + b t x e c m in any order.  Anything after a ',' (",ccs=") is ignored.  Returns -1 for a bad mode.
//***********************************************************************

int fopen2open_flags(const char *sflags)
{
    int mode, plus, i;

    switch (sflags[0]) {
        case 'r': mode = 0; break;
        case 'w': mode = O_TRUNC | O_CREAT; break;
        case 'a': mode = O_CREAT | O_APPEND; break;
        default: return(-1);
    }

    plus = 0;
    for (i=1; (sflags[i] != '\0') && (sflags[i] != ','); i++) {
        switch (sflags[i]) {
            case '+': plus = 1; break;
            case 'x': mode |= O_EXCL; break;
            case 'e': mode |= O_CLOEXEC; break;
        }
    }

    if (plus) {
        mode |= O_RDWR;
    } else if (sflags[0] != 'r') {
        mode |= O_WRONLY;
    }

    mode |= O_LARGEFILE;  //** We always support this

    return(mode);
}

//***********************************************************************
// The I/O routines for LStore streams.  They go through the stream's descriptor so its position is the stream's.
// The descriptor is closed at exit, before libc flushes its streams, so they have to cope with it being gone.
//***********************************************************************

static fd_core_t *stream_cfd(lio_stream_t *ls)
{
    fd_core_t *cfd = fd_is_lio(ls->fd);

    if (cfd == NULL) {
        errno = EBADF;
    } else if (cfd->lfd == NULL) {  //** A directory
        errno = EISDIR;
        cfd = NULL;
    }
    return(cfd);
}

static ssize_t stream_read(void *cookie, char *buf, size_t size)
{
    lio_stream_t *ls = (lio_stream_t *)cookie;
    fd_core_t *cfd;

    if (ls->kernel) return(read_stdio(ls->fd, buf, size));
    cfd = stream_cfd(ls);
    if (cfd == NULL) return(-1);
    return(lio_io_status(lio_fs_read(cfd->fs, cfd->lfd, buf, size)));
}

static ssize_t stream_write(void *cookie, const char *buf, size_t size)
{
    lio_stream_t *ls = (lio_stream_t *)cookie;
    fd_core_t *cfd;
    ssize_t n;

    if (ls->kernel) {
        n = write_stdio(ls->fd, buf, size);
    } else {
        cfd = stream_cfd(ls);
        if (cfd == NULL) return(0);  //** stdio wants 0 and errno for an error
        n = lio_io_status(lio_fs_write(cfd->fs, cfd->lfd, buf, size));
    }
    return((n < 0) ? 0 : n);
}

static int stream_seek(void *cookie, off64_t *offset, int whence)
{
    lio_stream_t *ls = (lio_stream_t *)cookie;
    fd_core_t *cfd;
    off64_t n;

    if (ls->kernel) {
        STDIO_VAR_GET(lseek64);
        n = lseek64_stdio(ls->fd, *offset, whence);
    } else {
        cfd = stream_cfd(ls);
        if (cfd == NULL) return(-1);
        n = lio_seek_status(lio_fs_seek(cfd->fs, cfd->lfd, *offset, whence));
    }
    if (n == -1) return(-1);
    *offset = n;
    return(0);
}

static int stream_close(void *cookie)
{
    lio_stream_t *ls = (lio_stream_t *)cookie;
    int fd = ls->fd;

    TABLE_LOCK();
    if (stream_table) apr_hash_set(stream_table, &(ls->fp), sizeof(FILE *), NULL);
    TABLE_UNLOCK();
    tbx_free(ls->buf);  //** stdio doesn't touch it after this
    tbx_free(ls);

    return(close_and_reserve(fd, NULL));
}

//***********************************************************************
// stream_is_lio - Returns 1 if the stream is an LStore one and 0 otherwise
//***********************************************************************

static lio_stream_t *stream_lookup(FILE *stream)
{
    lio_stream_t *ls;

    TABLE_LOCK();
    ls = (stream_table) ? apr_hash_get(stream_table, &stream, sizeof(FILE *)) : NULL;
    TABLE_UNLOCK();
    return(ls);
}

static int stream_is_lio(FILE *stream)
{
    return((stream_lookup(stream)) ? 1 : 0);
}

//***********************************************************************
// stream_new - Makes an LStore stream for the descriptor.  The mode is the fopen() one and has been checked.
//    The stream's fileno() is the descriptor.  On failure NULL is returned with errno set and the descriptor is
//    left alone.
//***********************************************************************

#define LIO_STREAM_BUFSIZE (1024*1024)  //** Each LStore read or write is a lot more work than a kernel one

static FILE *stream_new(int fd, const char *mode)
{
    cookie_io_functions_t io = { stream_read, stream_write, stream_seek, stream_close };
    lio_stream_t *ls;
    char smode[3];
    FILE *fp;

    //** fopencookie() only wants to know if it's for reading, writing, or both
    smode[0] = mode[0];
    smode[1] = (strchr(mode, '+')) ? '+' : '\0';
    smode[2] = '\0';

    tbx_type_malloc_clear(ls, lio_stream_t, 1);
    ls->fd = fd;
    fp = fopencookie(ls, smode, io);
    if (fp == NULL) {
        tbx_free(ls);
        return(NULL);
    }
    tbx_type_malloc(ls->buf, char, LIO_STREAM_BUFSIZE);
    setvbuf(fp, ls->buf, _IOFBF, LIO_STREAM_BUFSIZE);
    fp->_fileno = fd;  //** So fileno() works.  Nothing else in stdio uses it for these streams
    ls->fp = fp;

    TABLE_LOCK();
    apr_hash_set(stream_table, &(ls->fp), sizeof(FILE *), ls);
    TABLE_UNLOCK();

    return(fp);
}

//***********************************************************************
// apply_umask - Returns the mode with the process's umask applied.  umask() can only get it by changing it, which other
//    threads making files would see, so it's read from /proc.  The raw system calls keep it out of the wrapper
//***********************************************************************

static mode_t apply_umask(mode_t mode)
{
    char buf[512], *s;
    unsigned int mask;
    int fd, n, err;

    err = errno;
    n = 0;
    fd = syscall(SYS_openat, AT_FDCWD, "/proc/self/status", O_RDONLY|O_CLOEXEC, 0);
    if (fd >= 0) {
        n = syscall(SYS_read, fd, buf, sizeof(buf)-1);  //** It's the 2nd line
        syscall(SYS_close, fd);
    }
    errno = err;
    buf[(n > 0) ? n : 0] = '\0';

    s = strstr(buf, "\nUmask:");
    if ((s == NULL) || (sscanf(s+7, "%o", &mask) != 1)) mask = 022;  //** Not available so use the normal one
    return(mode & ~mask);
}

//***********************************************************************
// fopen_lio_fd - Opens an LStore file with an fopen() mode and returns its descriptor, or -1 with errno set
//***********************************************************************

static int fopen_lio_fd(lio_fs_t *fs, const char *fname, int index, const char *mode)
{
    lio_fd_t *lfd;
    int oflags, lflags, slot;

    oflags = fopen2open_flags(mode);
    lflags = lio_fopen_flags(mode);
    if ((oflags == -1) || (lflags == -1)) {
        errno = EINVAL;
        return(-1);
    }

    lfd = lio_fs_open_mode(fs, NULL, fname, lflags, ((lflags & LIO_CREATE_MODE) ? apply_umask(0666) : 0));
    if (lfd == NULL) return(-1);

    slot = get_free_slot(-1, corefd_new(FD_MODE_LIO, oflags & ~O_CLOEXEC, -1, NULL, lfd, NULL, NULL, fs), 0);
    fd_table[slot].cfd->prefix_index = index;
    if (oflags & O_CLOEXEC) fd_table[slot].fd_flags = FD_CLOEXEC;
    return(slot);
}

//***********************************************************************
// fopen_lio - fopen() for an LStore file
//***********************************************************************

static FILE *fopen_lio(lio_fs_t *fs, const char *fname, int index, const char *mode)
{
    int slot, err;
    FILE *fp;

    slot = fopen_lio_fd(fs, fname, index, mode);
    if (slot == -1) return(NULL);
    fp = stream_new(slot, mode);
    if (fp == NULL) {
        err = errno;
        close_and_reserve(slot, NULL);
        errno = err;
    }

    return(fp);
}

//***********************************************************************

FILE *WRAPPER_PREFIX(fopen64)(const char *pathname, const char *mode)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("fopen64. pathname=%s, mode=%s\n", pathname, mode);

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, pathname, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(NULL);
    if (fname == NULL) {
        FPRINTF("fopen64. normal file fname=%s\n", pathname);
        if (!fopen64_stdio) {   //** This can occur during startup when loading other libraries
            assert_result_not_null(fopen64_stdio = dlsym(RTLD_NEXT, "fopen64"));
        }
        return(fopen64_stdio(fullpath, mode));
    }

    FPRINTF("fopen64. lio file fname=%s index=%d len=%d\n", fname, index, len);
    return(fopen_lio(fs, fname + len, index, mode));
}

//***********************************************************************

FILE *WRAPPER_PREFIX(fopen)(const char *pathname, const char *mode)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    char *fullpath;
    const char *fname;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("fopen. pathname=%s mode=%s\n", pathname, mode);

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, pathname, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(NULL);
    if (fname == NULL) {
        FPRINTF("fopen. normal file fname=%s fopen_stdio=%p\n", pathname, fopen_stdio);
        if (!fopen_stdio) {   //** This can occur during startup when loading other libraries
            assert_result_not_null(fopen_stdio = dlsym(RTLD_NEXT, "fopen"));
        }
        return(fopen_stdio(fullpath, mode));
    }

    FPRINTF("fopen. lio file fname=%s index=%d len=%d\n", fname, index, len);
    return(fopen_lio(fs, fname + len, index, mode));
}

//***********************************************************************
// fdopen - An LStore descriptor gets an LStore stream.  Like libc, "w" doesn't truncate and "a" turns on O_APPEND.
//***********************************************************************

FILE *WRAPPER_PREFIX(fdopen)(int fd, const char *mode)
{
    fd_core_t *cfd;
    int oflags, acc;

    FPRINTF("fdopen fd=%d mode=%s\n", fd, mode);

    cfd = fd_is_lio(fd);
    if (cfd == NULL) {
        if (fdopen_stdio == NULL) fdopen_stdio = dlsym(RTLD_NEXT, "fdopen");
        if (fdopen_stdio == NULL) { errno = ENOSYS; return(NULL); }
        return(fdopen_stdio(fd, mode));
    }

    oflags = fopen2open_flags(mode);
    if (oflags == -1) {
        errno = EINVAL;
        return(NULL);
    }

    //** The descriptor has to allow what the stream does
    acc = cfd->flags & O_ACCMODE;
    if (((acc == O_RDONLY) && ((oflags & O_ACCMODE) != O_RDONLY)) || ((acc == O_WRONLY) && ((oflags & O_ACCMODE) != O_WRONLY))) {
        errno = EINVAL;
        return(NULL);
    }

    if ((oflags & O_APPEND) && ((cfd->flags & O_APPEND) == 0)) {
        cfd->flags |= O_APPEND;
        if (cfd->lfd) lio_append_enable(cfd->lfd, 1);
    }

    return(stream_new(fd, mode));
}

//***********************************************************************
// The stream flags glibc keeps for what a stream can do.  fopencookie() sets them from its mode and freopen()
// has to change them.  They're part of glibc's ABI so they don't change.
//***********************************************************************

#define GLIBC_IO_NO_READS     0x0004
#define GLIBC_IO_NO_WRITES    0x0008
#define GLIBC_IO_IS_APPENDING 0x1000

static void stream_set_mode(FILE *fp, int oflags)
{
    int flags = 0;

    if ((oflags & O_ACCMODE) == O_RDONLY) flags |= GLIBC_IO_NO_WRITES;
    if ((oflags & O_ACCMODE) == O_WRONLY) flags |= GLIBC_IO_NO_READS;
    if (oflags & O_APPEND) flags |= GLIBC_IO_IS_APPENDING;
    fp->_flags = (fp->_flags & ~(GLIBC_IO_NO_READS|GLIBC_IO_NO_WRITES|GLIBC_IO_IS_APPENDING)) | flags;
}

//***********************************************************************
// freopen_lio_stream - freopen() for an LStore stream.  It keeps its FILE and gets a new descriptor underneath,
//    LStore or local.  A descriptor below n_fd_max, like 1 for stdout, keeps its number.  Like libc, if the new
//    file can't be opened the stream is closed.
//***********************************************************************

static FILE *freopen_lio_stream(lio_stream_t *ls, const char *path, const char *mode, const char *fname, lio_fs_t *fs, int index, const char *fullpath)
{
    FILE *stream = ls->fp;
    fd_core_t *cfd;
    const char *lpath;
    char proc[64], pbuf[OS_PATH_MAX];
    int oflags, fd, old, kernel, err;

    oflags = fopen2open_flags(mode);
    if ((oflags == -1) || (lio_fopen_flags(mode) == -1)) {
        errno = EINVAL;
        return(NULL);
    }

    fflush(stream);  //** Errors are ignored like libc does

    //** Open the new one
    kernel = 0;
    if (path == NULL) {  //** Same file with a new mode
        if (ls->kernel) {
            snprintf(proc, sizeof(proc), "/proc/self/fd/%d", ls->fd);
            fd = openat64_stdio(AT_FDCWD, proc, oflags, 0666);
            kernel = 1;
        } else if ((cfd = stream_cfd(ls)) == NULL) {
            fd = -1;
        } else {  //** The name's copied and released first.  Opening waits for renames, which wait for the hold
            fd = -1;
            lpath = fd_lio_path_hold(cfd);
            if (lpath) {
                snprintf(pbuf, sizeof(pbuf), "%s", lpath);
                fd_lio_path_release(cfd, lpath);
                fd = fopen_lio_fd(cfd->fs, pbuf, cfd->prefix_index, mode);
            }
        }
    } else if (fname) {  //** An LStore file
        fd = fopen_lio_fd(fs, fname, index, mode);
    } else {   //** A local one
        if (!openat64_stdio) { assert_result_not_null(openat64_stdio = dlsym(RTLD_NEXT, "openat64")); }
        fd = openat64_stdio(AT_FDCWD, fullpath, oflags, 0666);
        kernel = 1;
    }
    if (fd == -1) {
        err = errno;
        fclose_stdio(stream);
        errno = err;
        return(NULL);
    }

    //** Swap it in.  A low number is kept since that's what the program expects for stdout and the like.
    //** The stream's locked like libc does so another thread can't use it partway through.
    flockfile(stream);
    old = ls->fd;
    if (old < n_fd_max) {
        if (WRAPPER_PREFIX(dup2)(fd, old) == -1) {
            err = errno;
            close_and_reserve(fd, NULL);
            funlockfile(stream);
            fclose_stdio(stream);
            errno = err;
            return(NULL);
        }
        close_and_reserve(fd, NULL);
        fd = old;
        kernel = (fd_is_lio(fd)) ? 0 : 1;
        if (oflags & O_CLOEXEC) WRAPPER_PREFIX(fcntl)(fd, F_SETFD, FD_CLOEXEC);  //** dup2() clears it
    } else {
        close_and_reserve(old, NULL);
    }

    ls->fd = fd;
    ls->kernel = kernel;
    stream->_fileno = fd;
    __fpurge(stream);       //** Anything read from the old file is dropped
    stream->_offset = -1;   //** and the position has to come from the new one
    clearerr_unlocked(stream);
    stream_set_mode(stream, oflags);
    funlockfile(stream);

    return(stream);
}

//***********************************************************************
// freopen - LStore streams are reopened above.  stdin, stdout and stderr can go to LStore too, glibc lets them be
//    assigned, so they're replaced with an LStore stream on the same descriptor.  Any other libc stream does its
//    I/O inside libc so it can't, and gets EOPNOTSUPP with the stream left open.  Everything else is libc's.
//***********************************************************************

static FILE *freopen_common(const char *pathname, const char *mode, FILE *stream, int is64)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    char *fullpath = NULL;
    const char *fname = NULL;
    lio_stream_t *ls;
    lio_fs_t *fs = NULL;
    int index = -1, len = 0, fd, old, oflags, err;
    FILE *fp, **std;

    FPRINTF("freopen. pathname=%s mode=%s stream=%p\n", pathname, mode, stream);

    EARLY_INIT();
    if (pathname) {
        fname = path_map(AT_FDCWD, pathname, &index, &len, buffer, fbuffer, &fullpath, &fs);
        if (fname == PATH_MAP_ERR) {  //** Like libc the stream's closed when the open fails
            err = errno;
            WRAPPER_PREFIX(fclose)(stream);
            errno = err;
            return(NULL);
        }
    }

    ls = (stream) ? stream_lookup(stream) : NULL;
    if (ls) return(freopen_lio_stream(ls, pathname, mode, (fname) ? fname + len : NULL, fs, index, fullpath));

    if (fname == NULL) {  //** A libc stream and a local file or just a new mode
        if (is64) {
            if (!freopen64_stdio) { assert_result_not_null(freopen64_stdio = dlsym(RTLD_NEXT, "freopen64")); }
            return(freopen64_stdio((pathname) ? fullpath : NULL, mode, stream));
        }
        if (!freopen_stdio) { assert_result_not_null(freopen_stdio = dlsym(RTLD_NEXT, "freopen")); }
        return(freopen_stdio((pathname) ? fullpath : NULL, mode, stream));
    }

    //** A libc stream going to LStore
    std = (stream == stdin) ? &stdin : (stream == stdout) ? &stdout : (stream == stderr) ? &stderr : NULL;
    if (std == NULL) {
        errno = EOPNOTSUPP;
        return(NULL);
    }
    oflags = fopen2open_flags(mode);
    if (oflags == -1) {
        errno = EINVAL;
        return(NULL);
    }

    fd = fopen_lio_fd(fs, fname + len, index, mode);
    err = errno;
    old = fileno(stream);
    fflush(stream);
    fclose_stdio(stream);  //** libc closes the kernel descriptor.  Like libc it's closed even if the open failed
    if (fd == -1) {
        errno = err;
        return(NULL);
    }

    if ((old >= 0) && (old < n_fd_max)) {  //** Keep its number
        if (WRAPPER_PREFIX(dup2)(fd, old) == -1) {
            err = errno;
            close_and_reserve(fd, NULL);
            errno = err;
            return(NULL);
        }
        close_and_reserve(fd, NULL);
        fd = old;
        if (oflags & O_CLOEXEC) fd_table[fd].fd_flags = FD_CLOEXEC;
    }

    fp = stream_new(fd, mode);
    if (fp == NULL) {
        err = errno;
        close_and_reserve(fd, NULL);
        errno = err;
        return(NULL);
    }
    *std = fp;
    return(fp);
}

FILE *WRAPPER_PREFIX(freopen)(const char *pathname, const char *mode, FILE *stream)
{
    return(freopen_common(pathname, mode, stream, 0));
}

FILE *WRAPPER_PREFIX(freopen64)(const char *pathname, const char *mode, FILE *stream)
{
    return(freopen_common(pathname, mode, stream, 1));
}

//***********************************************************************

int vopenat64(int dirfd, const char *pathname, int flags, va_list ap)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len, slot, fd, ftype;
    lio_fd_t *lfd;
    mode_t mode;
    lio_fs_t *fs;
    fd_core_t *cfd, *cfd_old;

    //** The mode is only there with O_CREAT or O_TMPFILE.  O_TMPFILE includes O_DIRECTORY so check for all of it
    mode = ((flags & O_CREAT) || ((flags & O_TMPFILE) == O_TMPFILE)) ? va_arg(ap, int) : 0;
    slot = mode;
    FPRINTF("vopenat64=%s flags=%d mode=%o O_DIRECTORY=%d O_PATH=%d flags&O_DIR=%d\n", pathname, flags, slot, O_DIRECTORY, O_PATH, (flags&O_DIRECTORY));

    //** See if we handle it or pass it thru
    fname = path_map(dirfd, pathname, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        FPRINTF("vopenat64=%s normal\n", pathname);
        if (openat64_stdio == NULL) { assert_result_not_null(openat64_stdio = dlsym(RTLD_NEXT, "openat64")); }
        fd = openat64_stdio(dirfd, fullpath, flags, mode);  //** The mode is ignored if it's not needed.  fullpath has the wrapper's cwd

        if (fd == -1) return(fd);

        ftype = lio_os_local_filetype(fullpath);
        if ((ftype & OS_OBJECT_DIR_FLAG) && (fd < n_fd_max)) { //** It's a directory so cache the path
            cfd = corefd_new(FD_MODE_STD, flags, -1, NULL, NULL, NULL, NULL, fs);
            cfd_set_dir_names(cfd, NULL, fullpath);
            cfd->prefix_index = index;
            TABLE_LOCK();
            cfd_old = fd_table[fd].cfd;  //** There shouldn't be one but just in case
            fd_table[fd].cfd = cfd;
            TABLE_UNLOCK();
            if (cfd_old) cfd_free(cfd_old);
            FPRINTF("vopenat64 normal O_DIR slot=%d _fileno=%d\n", fd, fd_table[fd].dfd._fileno);
            return(fd);
        }

        return(fd);
    }

    ftype = lio_fs_exists(fs, fname + len);
    if ((ftype & OS_OBJECT_DIR_FLAG) && ((flags & (O_WRONLY|O_RDWR|O_CREAT)) != 0) && ((flags & O_PATH) == 0)) {
        errno = EISDIR;  //** Directories can't be opened for writing.  Linux refuses O_CREAT on one too
        return(-1);
    } else if (ftype & OS_OBJECT_DIR_FLAG) { //** This is directory and not a file so fake an FD for a subsequent fdopendir
        cfd = corefd_new(FD_MODE_LIO, flags & ~O_CLOEXEC, -1, NULL, NULL, NULL, NULL, fs);
        cfd_set_dir_names(cfd, fname + len, fullpath);
        cfd->prefix_index = index;
        slot = get_free_slot(-1, cfd, 0);
        FPRINTF("vopenat64 lio O_DIR slot=%d _fileno=%d\n", slot, fd_table[slot].dfd._fileno);
        if (flags & O_CLOEXEC) fd_table[slot].fd_flags = FD_CLOEXEC;
        return(fd_table[slot].dfd._fileno);
    } else if (flags & O_DIRECTORY) {
        FPRINTF("vopenat64 lio O_DIR set and it's not a directory fname=%s\n", fname + len);
        errno = ENOTDIR;
        return(-1);
    }


    //** It's a LIO file
    if (flags & O_CREAT) mode = apply_umask(mode);  //** This keeps the type since it can be used to make a FIFO or socket
    lfd = lio_fs_open_mode(fs, NULL, fname + len, lio_open_flags(flags, mode), mode);
    FPRINTF("vopenat64. lio fname=%s lfd=%p\n", fname + len, lfd);
    if (lfd) {
        cfd = corefd_new(FD_MODE_LIO, flags & ~O_CLOEXEC, -1, NULL, lfd, NULL, NULL, fs);
        cfd->prefix_index = index;
        slot = get_free_slot(-1, cfd, 0);
        FPRINTF("vopenat64. lio slot=%d _fileno=%d\n", slot, fd_table[slot].dfd._fileno);
        if (flags & O_CLOEXEC) fd_table[slot].fd_flags = FD_CLOEXEC;
        return(fd_table[slot].dfd._fileno);
    }

    return(-1);
}

//***********************************************************************

int vcreat(const char *pathname, ...)
{
    va_list ap;
    int n;

    FPRINTF("vcreat=%s CALLING vopen64\n", pathname);

    va_start(ap, pathname);
    n = vopenat64(AT_FDCWD, pathname, O_CREAT|O_WRONLY|O_TRUNC, ap);  //** That's what creat() is
    va_end(ap);

    return(n);
}

//***********************************************************************

int WRAPPER_PREFIX(creat)(const char *pathname, mode_t mode)
{
    FPRINTF("creat=%s CALLING vcreat\n", pathname);
    return(vcreat(pathname, mode));
}

//***********************************************************************

int WRAPPER_PREFIX(creat64)(const char *pathname, mode_t mode)
{
    FPRINTF("creat64=%s CALLING vcreat\n", pathname);
    return(vcreat(pathname, mode));
}

//***********************************************************************

int WRAPPER_PREFIX(open64)(const char *pathname, int flags, ...)
{
    va_list ap;
    int n;

    FPRINTF("open64=%s flags=%d CALLING vopen64\n", pathname, flags);

    va_start(ap, flags);
    n = vopenat64(AT_FDCWD, pathname, flags, ap);
    va_end(ap);

    return(n);
}

//***********************************************************************

int WRAPPER_PREFIX(open)(const char *pathname, int flags, ...)
{
    va_list ap;
    int n;

    FPRINTF("open=%s flags=%d CALLING vopen64\n", pathname, flags);

    va_start(ap, flags);
    n = vopenat64(AT_FDCWD, pathname, flags, ap);
    va_end(ap);

    return(n);
}

//***********************************************************************

int WRAPPER_PREFIX(openat64)(int dirfd, const char *pathname, int flags, ...)
{
    va_list ap;
    int n;

    FPRINTF("openat64=%s dirfd=%d flags=%d CALLING vopen64\n", pathname, dirfd, flags);

    va_start(ap, flags);
    n = WRAPPER_PREFIX(vopenat64)(dirfd, pathname, flags, ap);
    va_end(ap);

    return(n);
}

//***********************************************************************

int WRAPPER_PREFIX(openat)(int dirfd, const char *pathname, int flags, ...)
{
    va_list ap;
    int n;

    FPRINTF("openat=%s dirfd=%d flags=%d CALLING vopen64\n", pathname, dirfd, flags);

    va_start(ap, flags);
    n = WRAPPER_PREFIX(vopenat64)(dirfd, pathname, flags, ap);
    va_end(ap);

    return(n);
}


//***********************************************************************

int WRAPPER_PREFIX(fclose)(FILE *fd)
{
    if (!fd) { errno = EINVAL; return(EOF); }
    FPRINTF("fclose=%d\n", fd->_fileno);

    if (stream_is_lio(fd)) return(fclose_stdio(fd));  //** stdio flushes it and then closes the descriptor
    return(close_and_reserve(fd->_fileno, fd));
}

//***********************************************************************

int WRAPPER_PREFIX(close)(int fd)
{
    FPRINTF("close=%d\n", fd);
    return(close_and_reserve(fd, NULL));
}

//***********************************************************************

int WRAPPER_PREFIX(unlink)(const char *pathname)
{
    FPRINTF("unlink: fname=%s\n", pathname);
    return(WRAPPER_PREFIX(unlinkat)(AT_FDCWD, pathname, 0));
}

//***********************************************************************

int WRAPPER_PREFIX(remove)(const char *pathname)
{
    FPRINTF("remove: fname=%s\n", pathname);
    return(WRAPPER_PREFIX(unlink)(pathname));
}

//***********************************************************************

int WRAPPER_PREFIX(unlinkat)(int dirfd, const char *pathname, int flags)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len, ftype, is_dir;
    lio_fs_t *fs;

    FPRINTF("unlinkat: fname=%s dirfd=%d AT_FDCWD=%d\n", pathname, dirfd, AT_FDCWD);

    //** See if we handle it or pass it thru
    fname = path_map(dirfd, pathname, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        FPRINTF("unlinkat. normal file fname=%s\n", pathname);
        return(unlinkat_stdio(dirfd, fullpath, flags));
    }

    //** LStore removes whatever is there, so check the type first like the kernel does.  A symlink is
    //** never a directory here.
    ftype = lio_fs_exists(fs, fname + len);
    if (ftype <= 0) {
        errno = ENOENT;
        return(-1);
    }
    is_dir = ((ftype & OS_OBJECT_DIR_FLAG) && ((ftype & OS_OBJECT_SYMLINK_FLAG) == 0)) ? 1 : 0;
    if (flags & AT_REMOVEDIR) {
        if (is_dir == 0) {
            errno = ENOTDIR;
            return(-1);
        }
        ftype = OS_OBJECT_DIR_FLAG;
    } else {
        if (is_dir) {
            errno = EISDIR;
            return(-1);
        }
        ftype = OS_OBJECT_FILE_FLAG;
    }

    return(lio_io_status(lio_fs_object_remove(fs, NULL, fname + len, ftype)));
}

//***********************************************************************

int WRAPPER_PREFIX(rmdir)(const char *pathname)
{
    FPRINTF("rmdir: fname=%s\n", pathname);
    return(WRAPPER_PREFIX(unlinkat)(AT_FDCWD, pathname, AT_REMOVEDIR));
}

//***********************************************************************

int WRAPPER_PREFIX(mkdirat)(int dirfd, const char *pathname, mode_t mode)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("mkdirat: fname=%s dirfd=%d AT_FDCWD=%d\n", pathname, dirfd, AT_FDCWD);

    //** See if we handle it or pass it thru
    fname = path_map(dirfd, pathname, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        FPRINTF("mkdirat. normal file fname=%s\n", pathname);
        return(mkdirat_stdio(dirfd, fullpath, mode));
    }

    return(lio_io_status(lio_fs_mkdir(fs, NULL, fname + len, apply_umask(mode))));
}

//***********************************************************************

int WRAPPER_PREFIX(mkdir)(const char *pathname, mode_t mode)
{
    FPRINTF("mkdir: fname=%s. calling mkdirat\n", pathname);
    return(WRAPPER_PREFIX(mkdirat)(AT_FDCWD, pathname,mode));
}

//***********************************************************************

//***********************************************************************
// futimens - An open file goes through its descriptor so the time is kept when it's closed.  That holds
//    the file's name itself so it's not done here.  A directory goes by name.
//***********************************************************************

int WRAPPER_PREFIX(futimens)(int fd, const struct timespec times[2])
{
    fd_core_t *cfd;
    const char *path;
    int ret;

    FPRINTF("futimens: start fd=%d\n", fd);
    SANITY_CHECK_FD(fd, -1);

    cfd = fd_table[fd].cfd;
    if (CFD_IS_STD(fd, cfd)) {
        if (STDIO_WRAP_NAME(futimens) == NULL) { STDIO_VAR_DLSYM(futimens); }
        return(futimens_stdio(fd, times));
    }
    if (cfd == NULL) { errno = EBADF; return(-1); }  //** An LStore number that isn't open

    if (cfd->lfd) return(lio_io_status(lio_fs_futimens(cfd->fs, NULL, cfd->lfd, times)));

    path = fd_lio_path_hold(cfd);
    if (path == NULL) return(-1);
    ret = lio_io_status(lio_fs_utimens(cfd->fs, NULL, path, times));
    fd_lio_path_release(cfd, path);
    return(ret);
}

//***********************************************************************
// utimensat and the older calls.  They all end up here.
//***********************************************************************

int WRAPPER_PREFIX(utimensat)(int dirfd, const char *pathname, const struct timespec times[2], int flags)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;
    const char *volatile check = pathname;  //** libc says it can't be NULL so the compiler would drop a plain check

    FPRINTF("utimensat: dirfd=%d pathname=%s\n", dirfd, pathname);

    if (check == NULL) {  //** libc doesn't allow it even though the kernel does
        errno = EINVAL;
        return(-1);
    }
    if ((pathname[0] == '\0') && (flags & AT_EMPTY_PATH)) return(WRAPPER_PREFIX(futimens)(dirfd, times));  //** The descriptor itself

    fname = path_map(dirfd, pathname, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        STDIO_VAR_GET(utimensat);
        return(utimensat_stdio(dirfd, fullpath, times, flags));
    }

    return(lio_io_status(lio_fs_utimens(fs, NULL, fname + len, times)));
}

//** Converts timevals to timespecs.  NULL means now.
static const struct timespec *timeval2timespec(const struct timeval *tv, struct timespec *ts)
{
    int i;

    if (tv == NULL) return(NULL);
    for (i=0; i<2; i++) {
        if ((tv[i].tv_usec < 0) || (tv[i].tv_usec >= 1000000)) { errno = EINVAL; return(ts + 2); }  //** Flag for a bad one
        ts[i].tv_sec = tv[i].tv_sec;
        ts[i].tv_nsec = tv[i].tv_usec * 1000;
    }
    return(ts);
}

int WRAPPER_PREFIX(utimes)(const char *filename, const struct timeval times[2])
{
    struct timespec ts[3];
    const struct timespec *t = timeval2timespec(times, ts);

    if (t == ts + 2) return(-1);
    return(WRAPPER_PREFIX(utimensat)(AT_FDCWD, filename, t, 0));
}

int WRAPPER_PREFIX(lutimes)(const char *filename, const struct timeval times[2])
{
    struct timespec ts[3];
    const struct timespec *t = timeval2timespec(times, ts);

    if (t == ts + 2) return(-1);
    return(WRAPPER_PREFIX(utimensat)(AT_FDCWD, filename, t, AT_SYMLINK_NOFOLLOW));
}

int WRAPPER_PREFIX(futimes)(int fd, const struct timeval times[2])
{
    struct timespec ts[3];
    const struct timespec *t = timeval2timespec(times, ts);

    if (t == ts + 2) return(-1);
    return(WRAPPER_PREFIX(futimens)(fd, t));
}

int WRAPPER_PREFIX(utime)(const char *filename, const struct utimbuf *times)
{
    struct timespec ts[2];

    if (times == NULL) return(WRAPPER_PREFIX(utimensat)(AT_FDCWD, filename, NULL, 0));
    ts[0].tv_sec = times->actime;
    ts[0].tv_nsec = 0;
    ts[1].tv_sec = times->modtime;
    ts[1].tv_nsec = 0;
    return(WRAPPER_PREFIX(utimensat)(AT_FDCWD, filename, ts, 0));
}
FD_TEMPLATE(lseek, off_t, (int fd, off_t offset, int whence), lseek_stdio(fd, offset, whence), lio_seek_status(lio_fs_seek(cfd->fs, cfd->lfd, offset, whence)))
FD_TEMPLATE(lseek64, off64_t, (int fd, off64_t offset, int whence), lseek64_stdio(fd, offset, whence), lio_seek_status(lio_fs_seek(cfd->fs, cfd->lfd, offset, whence)))
FD_TEMPLATE(ftruncate, int, (int fd, off_t length), ftruncate_stdio(fd, length), lio_io_status(lio_fs_ftruncate(cfd->fs, cfd->lfd, length)))
FD_TEMPLATE(ftruncate64, int, (int fd, off_t length), ftruncate64_stdio(fd, length), lio_io_status(lio_fs_ftruncate(cfd->fs, cfd->lfd, length)))

//***********************************************************************
// lio_sync_status - fsync(), fdatasync() and syncfs() on an LStore number.  They used to go to the real call with the
//    number, which isn't open there, so they failed with EBADF.  LStore always writes out the metadata so fsync() and
//    fdatasync() are the same.  A directory has nothing to write.  A FIFO or socket fails with EINVAL, like Linux,
//    except for syncfs(), which only asks for its file system to be written.  There's no list of the other open
//    files, so syncfs() only writes out this one.
//***********************************************************************

static int lio_sync_status(fd_core_t *cfd, int is_syncfs)
{
    int err;

    if (cfd->lfd == NULL) return(0);  //** A directory

    err = lio_fs_flush(cfd->fs, cfd->lfd);
    if ((is_syncfs) && (err == -EINVAL)) err = 0;
    return(lio_io_status(err));
}

FD_TEMPLATE(fsync, int, (int fd), fsync_stdio(fd), lio_sync_status(cfd, 0))
FD_TEMPLATE(fdatasync, int, (int fd), fdatasync_stdio(fd), lio_sync_status(cfd, 0))
FD_TEMPLATE(syncfs, int, (int fd), syncfs_stdio(fd), lio_sync_status(cfd, 1))

//***********************************************************************

int WRAPPER_PREFIX(truncate)(const char *path, off_t length)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("truncate: fname=%s\n", path);

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, path, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(truncate_stdio(fullpath, length));
    }

    return(lio_io_status(lio_fs_truncate(fs, NULL, fname + len, length)));
}

//***********************************************************************

int WRAPPER_PREFIX(truncate64)(const char *path, off_t length)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("truncate64: fname=%s\n", path);

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, path, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(truncate64_stdio(fullpath, length));
    }

    return(lio_io_status(lio_fs_truncate(fs, NULL, fname + len, length)));
}

//***********************************************************************

FD_TEMPLATE(read, ssize_t, (int fd, void *ptr, size_t count), read_stdio(fd, ptr, count), (lio_rw_ok(cfd, 0, -1, 1) ? lio_io_status(lio_fs_read(cfd->fs, cfd->lfd, ptr, count)) : -1))
FD_TEMPLATE(readv, ssize_t, (int fd, const struct iovec *iov, int iovcnt), readv_stdio(fd, iov, iovcnt), (lio_rw_ok(cfd, 0, -1, 1) ? lio_io_status(lio_fs_readv(cfd->fs, cfd->lfd, iov, iovcnt, -1)) : -1))
FD_TEMPLATE(pread64, ssize_t, (int fd, void *ptr, size_t count, off_t offset), pread64_stdio(fd, ptr, count, offset), (lio_rw_ok(cfd, 0, offset, 0) ? lio_io_status(lio_fs_pread(cfd->fs, cfd->lfd, ptr, count, offset)) : -1))
FD_TEMPLATE(preadv, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off_t offset), preadv_stdio(fd, iov, iovcnt, offset), (lio_rw_ok(cfd, 0, offset, 0) ? lio_io_status(lio_fs_readv(cfd->fs, cfd->lfd, iov, iovcnt, offset)) : -1))
FD_TEMPLATE(preadv2, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off_t offset, int flags), preadv2_stdio(fd, iov, iovcnt, offset, flags), (lio_rw_ok(cfd, 0, offset, 1) ? lio_io_status(lio_fs_readv(cfd->fs, cfd->lfd, iov, iovcnt, offset)) : -1))
FD_TEMPLATE(pread, ssize_t, (int fd, void *ptr, size_t count, off_t offset), pread_stdio(fd, ptr, count, offset), (lio_rw_ok(cfd, 0, offset, 0) ? lio_io_status(lio_fs_pread(cfd->fs, cfd->lfd, ptr, count, offset)) : -1))
FD_TEMPLATE(preadv64, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off64_t offset), preadv64_stdio(fd, iov, iovcnt, offset), (lio_rw_ok(cfd, 0, offset, 0) ? lio_io_status(lio_fs_readv(cfd->fs, cfd->lfd, iov, iovcnt, offset)) : -1))
FD_TEMPLATE(preadv64v2, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off64_t offset, int flags), preadv64v2_stdio(fd, iov, iovcnt, offset, flags), (lio_rw_ok(cfd, 0, offset, 1) ? lio_io_status(lio_fs_readv(cfd->fs, cfd->lfd, iov, iovcnt, offset)) : -1))

//***********************************************************************

FD_TEMPLATE(write, ssize_t, (int fd, const void *ptr, size_t count), write_stdio(fd, ptr, count), (lio_rw_ok(cfd, 1, -1, 1) ? lio_io_status(lio_fs_write(cfd->fs, cfd->lfd, ptr, count)) : -1))
FD_TEMPLATE(writev, ssize_t, (int fd, const struct iovec *iov, int iovcnt), writev_stdio(fd, iov, iovcnt), (lio_rw_ok(cfd, 1, -1, 1) ? lio_io_status(lio_fs_writev(cfd->fs, cfd->lfd, iov, iovcnt, -1)) : -1))
FD_TEMPLATE(pwrite64, ssize_t, (int fd, const void *ptr, size_t count, off_t offset), pwrite64_stdio(fd, ptr, count, offset), (lio_rw_ok(cfd, 1, offset, 0) ? lio_io_status(lio_fs_pwrite(cfd->fs, cfd->lfd, ptr, count, offset)) : -1))
FD_TEMPLATE(pwritev, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off_t offset), pwritev_stdio(fd, iov, iovcnt, offset), (lio_rw_ok(cfd, 1, offset, 0) ? lio_io_status(lio_fs_writev(cfd->fs, cfd->lfd, iov, iovcnt, offset)) : -1))
FD_TEMPLATE(pwritev2, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off_t offset, int flags), pwritev2_stdio(fd, iov, iovcnt, offset, flags), (lio_rw_ok(cfd, 1, offset, 1) ? lio_io_status(lio_fs_writev(cfd->fs, cfd->lfd, iov, iovcnt, offset)) : -1))
FD_TEMPLATE(pwrite, ssize_t, (int fd, const void *ptr, size_t count, off_t offset), pwrite_stdio(fd, ptr, count, offset), (lio_rw_ok(cfd, 1, offset, 0) ? lio_io_status(lio_fs_pwrite(cfd->fs, cfd->lfd, ptr, count, offset)) : -1))
FD_TEMPLATE(pwritev64, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off64_t offset), pwritev64_stdio(fd, iov, iovcnt, offset), (lio_rw_ok(cfd, 1, offset, 0) ? lio_io_status(lio_fs_writev(cfd->fs, cfd->lfd, iov, iovcnt, offset)) : -1))
FD_TEMPLATE(pwritev64v2, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off64_t offset, int flags), pwritev64v2_stdio(fd, iov, iovcnt, offset, flags), (lio_rw_ok(cfd, 1, offset, 1) ? lio_io_status(lio_fs_writev(cfd->fs, cfd->lfd, iov, iovcnt, offset)) : -1))

//***********************************************************************
// posix_fadvise
//***********************************************************************
//** These return the error number instead of setting errno
//***********************************************************************

static int fadvise_lio(int fd, off_t offset, off_t len, int advice, fd_core_t **cfd)
{
    int err;

    if ((fd<0) || (fd>=n_fd_max2)) return(EBADF);
    *cfd = fd_table[fd].cfd;
    if (CFD_IS_STD(fd, *cfd)) return(-1);  //** Pass it on
    if (*cfd == NULL) return(EBADF);  //** An LStore number that isn't open

    if ((*cfd)->lfd == NULL) return(0);  //** A directory
    err = lio_fs_fadvise((*cfd)->fs, (*cfd)->lfd, offset, len, advice);
    return((err < 0) ? -err : err);
}

int WRAPPER_PREFIX(posix_fadvise)(int fd, off_t offset, off_t len, int advice)
{
    fd_core_t *cfd;
    int err;

    err = fadvise_lio(fd, offset, len, advice, &cfd);
    if (err != -1) return(err);

    if (posix_fadvise_stdio == NULL) posix_fadvise_stdio = dlsym(RTLD_NEXT, "posix_fadvise");
    if (posix_fadvise_stdio == NULL) return(ENOSYS);
    return(posix_fadvise_stdio(fd, offset, len, advice));
}

int WRAPPER_PREFIX(posix_fadvise64)(int fd, off64_t offset, off64_t len, int advice)
{
    fd_core_t *cfd;
    int err;

    err = fadvise_lio(fd, offset, len, advice, &cfd);
    if (err != -1) return(err);

    if (posix_fadvise64_stdio == NULL) posix_fadvise64_stdio = dlsym(RTLD_NEXT, "posix_fadvise64");
    if (posix_fadvise64_stdio == NULL) return(ENOSYS);
    return(posix_fadvise64_stdio(fd, offset, len, advice));
}

//**** Dup and dup2 commands.  We currently don't honor the "lowest fd" request in dup

FD_TEMPLATE(dup, int, (int fd), dup_stdio(fd), get_free_slot(fd, NULL, 1))

//***********************************************************************

int WRAPPER_PREFIX(dup2)(int oldfd, int newfd)
{
    fd_core_t *cfd_old;
    int err;

    FPRINTF("dup2 old=%d new=%d\n", oldfd, newfd);

    SANITY_CHECK_FD(oldfd, -1);
    SANITY_CHECK_FD(newfd, -1);

    cfd_old = fd_table[oldfd].cfd;
    if (CFD_IS_STD(oldfd, cfd_old)) {  //** Not an LStore file for the source
        if (newfd >= n_fd_max) {  //** The kernel's can't go in the LStore part of the table
            errno = EBADF;
            return(-1);
        }
        err = dup2_stdio(oldfd, newfd);  //** This closes whatever the kernel had there, including our placeholder
        if ((err != -1) && (oldfd != newfd) && (fd_table[newfd].cfd)) slot_set(newfd, NULL);  //** Drop what we had there
        return(err);
    }

    //** Got an LStore file for the source
    if (cfd_old == NULL) {  //** Nothing open there
        errno = EBADF;
        return(-1);
    }
    if (oldfd == newfd) return(newfd);
    if ((newfd < n_fd_max) && (reserve_fd(newfd) == -1)) return(-1);
    slot_set(newfd, cfd_old);

    return(newfd);
}

//***********************************************************************
// dup3 - dup2() with O_CLOEXEC, which is the only flag
//***********************************************************************

int WRAPPER_PREFIX(dup3)(int oldfd, int newfd, int flags)
{
    fd_core_t *cfd_old;
    int err;

    FPRINTF("dup3 old=%d new=%d flags=%d\n", oldfd, newfd, flags);

    if ((oldfd == newfd) || (flags & ~O_CLOEXEC)) {  //** The kernel checks these first
        errno = EINVAL;
        return(-1);
    }
    SANITY_CHECK_FD(oldfd, -1);
    SANITY_CHECK_FD(newfd, -1);

    cfd_old = fd_table[oldfd].cfd;
    if (CFD_IS_STD(oldfd, cfd_old)) {  //** Not an LStore file for the source
        if (newfd >= n_fd_max) {  //** The kernel's can't go in the LStore part of the table
            errno = EBADF;
            return(-1);
        }
        STDIO_VAR_GET(dup3);
        err = dup3_stdio(oldfd, newfd, flags);  //** This closes whatever the kernel had there, including our placeholder
        if ((err != -1) && (fd_table[newfd].cfd)) slot_set(newfd, NULL);  //** Drop what we had there
        return(err);
    }

    err = WRAPPER_PREFIX(dup2)(oldfd, newfd);
    if ((err != -1) && (flags & O_CLOEXEC)) fd_table[newfd].fd_flags = FD_CLOEXEC;
    return(err);
}

//***********************************************************************
// select and poll routines.  LStore files are always ready for reading and writing and never have
// exceptions.  The normal descriptors are checked without waiting if any LStore one is ready.
// Otherwise they're checked with the caller's timeout.
//***********************************************************************

//** The fd_set bits by hand.  LStore descriptors are usually past FD_SETSIZE, which FD_ISSET() can check for.
#define FDB_WORD(fd, s) (((unsigned long *)(s))[(fd) / (8*sizeof(unsigned long))])
#define FDB_BIT(fd) (1UL << ((fd) % (8*sizeof(unsigned long))))
#define FDB_ISSET(fd, s) ((FDB_WORD(fd, s) & FDB_BIT(fd)) != 0)
#define FDB_SET(fd, s) (FDB_WORD(fd, s) |= FDB_BIT(fd))
#define FDB_CLR(fd, s) (FDB_WORD(fd, s) &= ~FDB_BIT(fd))

typedef struct {
    int nfds;            //** What the caller passed
    int scan;            //** How far we look for LStore descriptors
    int top;             //** One past the highest normal descriptor
    int nlio_rw;         //** LStore descriptors asked about for reading or writing
    unsigned long *orig; //** The caller's read and write sets, so the LStore ones can be put back
} select_lio_t;

//***********************************************************************
// select_lio_prep - Takes the LStore descriptors out of the sets.  Returns 0 if there weren't any,
//    1 if there were, and -1 with errno set on an error.
//***********************************************************************

static int select_lio_prep(int nfds, fd_set **sets, select_lio_t *sl)
{
    int i, k, nwords, found;

    sl->nfds = nfds;
    sl->top = 0;
    sl->nlio_rw = 0;
    sl->orig = NULL;
    if ((fd_table == NULL) || (nfds <= 0)) return(0);
    sl->scan = (nfds < n_fd_max2) ? nfds : n_fd_max2;

    found = 0;
    for (i=0; (i<sl->scan) && (found == 0); i++) {
        if (fd_is_lio(i) == NULL) continue;
        for (k=0; k<3; k++) {
            if ((sets[k]) && (FDB_ISSET(i, sets[k]))) found = 1;
        }
    }
    if (found == 0) return(0);

    nwords = (nfds + 8*sizeof(unsigned long) - 1) / (8*sizeof(unsigned long));
    sl->orig = calloc(2*nwords, sizeof(unsigned long));
    if (sl->orig == NULL) { errno = ENOMEM; return(-1); }
    for (k=0; k<2; k++) {
        if (sets[k]) memcpy(sl->orig + k*nwords, sets[k], nwords*sizeof(unsigned long));
    }

    for (i=0; i<nfds; i++) {
        for (k=0; k<3; k++) {
            if ((sets[k] == NULL) || (FDB_ISSET(i, sets[k]) == 0)) continue;
            if ((i < sl->scan) && (fd_is_lio(i))) {
                FDB_CLR(i, sets[k]);
                if (k < 2) sl->nlio_rw++;
            } else {
                sl->top = i + 1;
            }
        }
    }

    return(1);
}

//***********************************************************************
// select_lio_finish - Puts the LStore descriptors back as ready.  n is what select() returned.
//***********************************************************************

static int select_lio_finish(fd_set **sets, select_lio_t *sl, int n)
{
    int i, k, nwords;

    if (n >= 0) {
        nwords = (sl->nfds + 8*sizeof(unsigned long) - 1) / (8*sizeof(unsigned long));
        for (i=0; i<sl->scan; i++) {
            for (k=0; k<2; k++) {
                if ((sets[k]) && (FDB_ISSET(i, sl->orig + k*nwords)) && (fd_is_lio(i))) {
                    FDB_SET(i, sets[k]);
                    n++;
                }
            }
        }
    }

    free(sl->orig);
    return(n);
}

//***********************************************************************

int WRAPPER_PREFIX(select)(int nfds, fd_set *readfds, fd_set *writefds, fd_set *exceptfds, struct timeval *timeout)
{
    fd_set *sets[3] = { readfds, writefds, exceptfds };
    select_lio_t sl;
    struct timeval to_zero;
    int n;

    FPRINTF("select: nfds=%d r=%p w=%p e=%p\n", nfds, readfds, writefds, exceptfds);

    n = select_lio_prep(nfds, sets, &sl);
    if (n == 0) return(select_stdio(nfds, readfds, writefds, exceptfds, timeout));  //** No LStore FDs
    if (n < 0) return(-1);

    to_zero.tv_sec = 0; to_zero.tv_usec = 0;
    n = select_stdio(sl.top, readfds, writefds, exceptfds, ((sl.nlio_rw > 0) ? &to_zero : timeout));
    return(select_lio_finish(sets, &sl, n));
}

//***********************************************************************

int WRAPPER_PREFIX(pselect)(int nfds, fd_set *readfds, fd_set *writefds, fd_set *exceptfds, const struct timespec *timeout, const sigset_t *sigmask)
{
    fd_set *sets[3] = { readfds, writefds, exceptfds };
    select_lio_t sl;
    struct timespec to_zero;
    int n;

    FPRINTF("pselect: nfds=%d r=%p w=%p e=%p\n", nfds, readfds, writefds, exceptfds);

    n = select_lio_prep(nfds, sets, &sl);
    if (n == 0) return(pselect_stdio(nfds, readfds, writefds, exceptfds, timeout, sigmask));  //** No LStore FDs
    if (n < 0) return(-1);

    to_zero.tv_sec = 0; to_zero.tv_nsec = 0;
    n = pselect_stdio(sl.top, readfds, writefds, exceptfds, ((sl.nlio_rw > 0) ? &to_zero : timeout), sigmask);
    return(select_lio_finish(sets, &sl, n));
}

//***********************************************************************
// poll_lio_prep - Fills in the results for the LStore entries.  If there are any *pfd is a copy of fds with
//    them turned off to pass on and *nready is how many are ready.  Returns 0 if there weren't any LStore
//    entries, 1 if there were, and -1 with errno set on an error.
//***********************************************************************

static int poll_lio_prep(struct pollfd *fds, nfds_t nfds, struct pollfd **pfd, int *nready)
{
    nfds_t i;

    *pfd = NULL;
    *nready = 0;
    for (i=0; i<nfds; i++) {
        if (fd_is_lio(fds[i].fd) == NULL) continue;
        if (*pfd == NULL) {
            *pfd = malloc(nfds * sizeof(struct pollfd));
            if (*pfd == NULL) { errno = ENOMEM; return(-1); }
            memcpy(*pfd, fds, nfds * sizeof(struct pollfd));
        }
        (*pfd)[i].fd = -1;  //** poll() skips negative descriptors
        fds[i].revents = fds[i].events & (POLLIN|POLLOUT|POLLRDNORM|POLLWRNORM);
        if (fds[i].revents) (*nready)++;
    }

    return((*pfd) ? 1 : 0);
}

//***********************************************************************
// poll_lio_finish - Copies the normal entries' results back.  n is what poll() returned.
//***********************************************************************

static int poll_lio_finish(struct pollfd *fds, nfds_t nfds, struct pollfd *pfd, int nready, int n)
{
    nfds_t i;

    if (n >= 0) {
        for (i=0; i<nfds; i++) {
            if (fd_is_lio(fds[i].fd) == NULL) fds[i].revents = pfd[i].revents;
        }
        n += nready;
    }

    free(pfd);
    return(n);
}

//***********************************************************************

int WRAPPER_PREFIX(poll)(struct pollfd *fds, nfds_t nfds, int timeout)
{
    struct pollfd *pfd;
    int n, nready;

    FPRINTF("poll: nfds=%lu\n", nfds);

    n = poll_lio_prep(fds, nfds, &pfd, &nready);
    if (n == 0) return(poll_stdio(fds, nfds, timeout));  //** No LStore FDs
    if (n < 0) return(-1);

    n = poll_stdio(pfd, nfds, ((nready > 0) ? 0 : timeout));
    return(poll_lio_finish(fds, nfds, pfd, nready, n));
}

//***********************************************************************

int WRAPPER_PREFIX(ppoll)(struct pollfd *fds, nfds_t nfds, const struct timespec *tmo_p, const sigset_t *sigmask)
{
    struct pollfd *pfd;
    struct timespec to_zero;
    int n, nready;

    FPRINTF("ppoll: nfds=%lu\n", nfds);

    n = poll_lio_prep(fds, nfds, &pfd, &nready);
    if (n == 0) return(ppoll_stdio(fds, nfds, tmo_p, sigmask));  //** No LStore FDs
    if (n < 0) return(-1);

    to_zero.tv_sec = 0; to_zero.tv_nsec = 0;
    n = ppoll_stdio(pfd, nfds, ((nready > 0) ? &to_zero : tmo_p), sigmask);
    return(poll_lio_finish(fds, nfds, pfd, nready, n));
}


//***********************************************************************

ssize_t WRAPPER_PREFIX(readlinkat)(int dirfd, const char *pathname, char *buf, size_t bufsiz)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    char flink[PATH_MAX];
    char mlink[PATH_MAX];
    const char *fname, *link;
    char *fullpath;
    int index, len, err;
    size_t n;
    lio_fs_t *fs;

    FPRINTF("readlinkat:  pathname=%s\n", pathname);

    //** See if we handle it or pass it thru
    fname = path_map(dirfd, pathname, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(readlinkat_stdio(dirfd, fullpath, buf, bufsiz));
    }

    FPRINTF("readlinkat: before pathname=%s fname=%s len=%d\n", pathname, fname, len);
    err = lio_fs_readlink(fs, NULL, fname + len, flink, sizeof(flink));
    if (err) {
        errno = -err;
        return(-1);
    }

    //** Undo what symlinkat does.  An absolute target is an LStore path so it's shown under the local prefix,
    //** and an out of bounds one has the marker removed.
    link = flink;
    if (flink[0] == '/') {
        if (path_unmap(fs, index, flink, mlink, sizeof(mlink)) == 0) link = mlink;
    } else if (strncmp(flink, OS_SL_OOB_MAGIC, OS_SL_OOB_MAGIC_LEN) == 0) {
        link = flink + OS_SL_OOB_MAGIC_LEN;
    }

    //** Like readlink() it's truncated to fit and there's no NULL terminator
    n = strlen(link);
    if (n > bufsiz) n = bufsiz;
    memcpy(buf, link, n);

    FPRINTF("readlinkat: after pathname=%s readlink=%s n=%d\n", pathname, link, (int)n);
    return(n);
}

//***********************************************************************

ssize_t WRAPPER_PREFIX(readlink)(const char *pathname, char *buf, size_t bufsiz)
{
    return(WRAPPER_PREFIX(readlinkat(AT_FDCWD, pathname, buf, bufsiz)));
}

//***********************************************************************

//** The stat routines.  Before glibc 2.33 programs call the __xstat versions.  2.33 and later call
//** stat(), lstat(), fstat() and fstatat() directly, so both sets are handled.  stat_lio() returns 1 when
//** it's not an LStore object.

#define STAT_PATH_TEMPLATE(name, proto, dirfd, path, flags, stdio_get, stdio) \
int WRAPPER_PREFIX(name)proto \
{ \
    char buffer[PATH_MAX]; \
    char fbuffer[PATH_MAX]; \
    char *fullpath; \
    int err; \
\
    FPRINTF(#name ": fname=%s\n", path); \
    err = stat_lio(dirfd, path, (struct stat *)statbuf, flags, buffer, fbuffer, &fullpath); \
    if (err != 1) return(err); \
    stdio_get; \
    return(stdio); \
}

#define STAT_FD_TEMPLATE(name, proto, stdio_get, stdio) \
int WRAPPER_PREFIX(name)proto \
{ \
    fd_core_t *cfd; \
\
    FPRINTF(#name ": slot=%d\n", fd); \
    cfd = fd_is_lio(fd); \
    if (cfd == NULL) { \
        stdio_get; \
        return(stdio); \
    } \
    return(fstat_lio(cfd, (struct stat *)statbuf)); \
}

STAT_PATH_TEMPLATE(__xstat, (int __ver, const char *pathname, struct stat *statbuf), AT_FDCWD, pathname, 0,
    if (__xstat_stdio == NULL) { STDIO_VAR_DLSYM(__xstat); }, __xstat_stdio(__ver, fullpath, statbuf))
STAT_PATH_TEMPLATE(__xstat64, (int __ver, const char *pathname, struct stat64 *statbuf), AT_FDCWD, pathname, 0,
    if (__xstat64_stdio == NULL) { STDIO_VAR_DLSYM(__xstat64); }, __xstat64_stdio(__ver, fullpath, statbuf))
STAT_PATH_TEMPLATE(__lxstat, (int __ver, const char *pathname, struct stat *statbuf), AT_FDCWD, pathname, AT_SYMLINK_NOFOLLOW,
    if (__lxstat_stdio == NULL) { STDIO_VAR_DLSYM(__lxstat); }, __lxstat_stdio(__ver, fullpath, statbuf))
STAT_PATH_TEMPLATE(__lxstat64, (int __ver, const char *pathname, struct stat64 *statbuf), AT_FDCWD, pathname, AT_SYMLINK_NOFOLLOW,
    if (__lxstat64_stdio == NULL) { STDIO_VAR_DLSYM(__lxstat64); }, __lxstat64_stdio(__ver, fullpath, statbuf))
STAT_PATH_TEMPLATE(__fxstatat, (int __ver, int dirfd, const char *pathname, struct stat *statbuf, int flags), dirfd, pathname, flags,
    if (__fxstatat_stdio == NULL) { STDIO_VAR_DLSYM(__fxstatat); }, __fxstatat_stdio(__ver, dirfd, fullpath, statbuf, flags))
STAT_PATH_TEMPLATE(__fxstatat64, (int __ver, int dirfd, const char *pathname, struct stat64 *statbuf, int flags), dirfd, pathname, flags,
    if (__fxstatat64_stdio == NULL) { STDIO_VAR_DLSYM(__fxstatat64); }, __fxstatat64_stdio(__ver, dirfd, fullpath, statbuf, flags))

STAT_PATH_TEMPLATE(stat, (const char *pathname, struct stat *statbuf), AT_FDCWD, pathname, 0,
    STDIO_VAR_GET(stat), stat_stdio(fullpath, statbuf))
STAT_PATH_TEMPLATE(stat64, (const char *pathname, struct stat64 *statbuf), AT_FDCWD, pathname, 0,
    STDIO_VAR_GET(stat64), stat64_stdio(fullpath, statbuf))
STAT_PATH_TEMPLATE(lstat, (const char *pathname, struct stat *statbuf), AT_FDCWD, pathname, AT_SYMLINK_NOFOLLOW,
    STDIO_VAR_GET(lstat), lstat_stdio(fullpath, statbuf))
STAT_PATH_TEMPLATE(lstat64, (const char *pathname, struct stat64 *statbuf), AT_FDCWD, pathname, AT_SYMLINK_NOFOLLOW,
    STDIO_VAR_GET(lstat64), lstat64_stdio(fullpath, statbuf))
STAT_PATH_TEMPLATE(fstatat, (int dirfd, const char *pathname, struct stat *statbuf, int flags), dirfd, pathname, flags,
    STDIO_VAR_GET(fstatat), fstatat_stdio(dirfd, fullpath, statbuf, flags))
STAT_PATH_TEMPLATE(fstatat64, (int dirfd, const char *pathname, struct stat64 *statbuf, int flags), dirfd, pathname, flags,
    STDIO_VAR_GET(fstatat64), fstatat64_stdio(dirfd, fullpath, statbuf, flags))

STAT_FD_TEMPLATE(__fxstat, (int __ver, int fd, struct stat *statbuf),
    if (__fxstat_stdio == NULL) { STDIO_VAR_DLSYM(__fxstat); }, __fxstat_stdio(__ver, fd, statbuf))
STAT_FD_TEMPLATE(__fxstat64, (int __ver, int fd, struct stat64 *statbuf),
    if (__fxstat64_stdio == NULL) { STDIO_VAR_DLSYM(__fxstat64); }, __fxstat64_stdio(__ver, fd, statbuf))
STAT_FD_TEMPLATE(fstat, (int fd, struct stat *statbuf), STDIO_VAR_GET(fstat), fstat_stdio(fd, statbuf))
STAT_FD_TEMPLATE(fstat64, (int fd, struct stat64 *statbuf), STDIO_VAR_GET(fstat64), fstat64_stdio(fd, statbuf))

//***********************************************************************

#ifdef HAS_STATX
int WRAPPER_PREFIX(statx)(int dirfd, const char *pathname, int flags, unsigned int mask, struct statx *statxbuf)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    char *fullpath;
    struct stat statbuf;
    int err;

    FPRINTF("statx: fname=%s dirfd=%d flags=%d AT_EMPTY_PATH=%d AT_SYMLINK_NOFOLLOW=%d\n", pathname, dirfd, flags, AT_EMPTY_PATH, AT_SYMLINK_NOFOLLOW);

    //** See if we handle it or pass it thru
    err = stat_lio(dirfd, pathname, &statbuf, flags, buffer, fbuffer, &fullpath);
    if (err == 1) {
        if (statx_stdio == NULL) { STDIO_VAR_DLSYM(statx); }
        return(statx_stdio(dirfd, fullpath, flags, mask, statxbuf));
    }

    if (err == 0) {  //** Convert it to a statx struct
        memset(statxbuf, 0, sizeof(struct statx));
        statxbuf->stx_mask = STATX_BASIC_STATS;
        statxbuf->stx_ino = statbuf.st_ino;
        statxbuf->stx_mode = statbuf.st_mode;
        statxbuf->stx_nlink = statbuf.st_nlink;
        statxbuf->stx_uid = statbuf.st_uid;
        statxbuf->stx_gid = statbuf.st_gid;
        statxbuf->stx_size = statbuf.st_size;
        statxbuf->stx_blksize = statbuf.st_blksize;
        statxbuf->stx_blocks = statbuf.st_blocks;
        statxbuf->stx_atime.tv_sec = statbuf.st_atim.tv_sec; statxbuf->stx_atime.tv_nsec = statbuf.st_atim.tv_nsec;
        statxbuf->stx_mtime.tv_sec = statbuf.st_mtim.tv_sec; statxbuf->stx_mtime.tv_nsec = statbuf.st_mtim.tv_nsec;
        statxbuf->stx_ctime.tv_sec = statbuf.st_ctim.tv_sec; statxbuf->stx_ctime.tv_nsec = statbuf.st_ctim.tv_nsec;
    }

    FPRINTF("statx: fname=%s err=%d errno=%d\n", pathname, err, errno);
    return(err);
}
#endif

//***********************************************************************

FD_PATH_TEMPLATE(fstatvfs, int, (int fd, struct statvfs *buf), fstatvfs_stdio(fd, buf), lio_fs_statvfs(cfd->fs, NULL, path, buf))
FD_PATH_TEMPLATE(fstatvfs64, int, (int fd, struct statvfs64 *buf), fstatvfs64_stdio(fd, buf), lio_fs_statvfs(cfd->fs, NULL, path, (struct statvfs *)buf))

//***********************************************************************

int WRAPPER_PREFIX(statvfs)(const char *pathname, struct statvfs *buf)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("statvfs: fname=%s\n", pathname);

    if (statvfs_stdio == NULL) {
        assert_result_not_null(statvfs_stdio = dlsym(RTLD_NEXT, "statvfs"));
    }

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, pathname, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(statvfs_stdio(fullpath, buf));
    }

    return(lio_io_status(lio_fs_statvfs(fs, NULL, fname + len, buf)));
}

//***********************************************************************

int WRAPPER_PREFIX(statvfs64)(const char *pathname, struct statvfs64 *buf)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("statvfs64: fname=%s\n", pathname);

    if (statvfs64_stdio == NULL) {
        assert_result_not_null(statvfs64_stdio = dlsym(RTLD_NEXT, "statvfs64"));
    }

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, pathname, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(statvfs64_stdio(fullpath, buf));
    }

    return(lio_io_status(lio_fs_statvfs(fs, NULL, fname + len, (struct statvfs *)buf)));
}

//***********************************************************************

FD_PATH_TEMPLATE(fstatfs, int, (int fd, struct statfs *buf), fstatfs_stdio(fd, buf), lio_fs_statfs(cfd->fs, NULL, path, buf))
FD_PATH_TEMPLATE(fstatfs64, int, (int fd, struct statfs64 *buf), fstatfs64_stdio(fd, buf), lio_fs_statfs(cfd->fs, NULL, path, (struct statfs *)buf))

//***********************************************************************

int WRAPPER_PREFIX(statfs)(const char *pathname, struct statfs *buf)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("statfs: fname=%s\n", pathname);

    if (statfs_stdio == NULL) {
        assert_result_not_null(statfs_stdio = dlsym(RTLD_NEXT, "statfs"));
    }

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, pathname, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(statfs_stdio(fullpath, buf));
    }

    return(lio_io_status(lio_fs_statfs(fs, NULL, fname + len, buf)));
}

//***********************************************************************

int WRAPPER_PREFIX(statfs64)(const char *pathname, struct statfs64 *buf)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("statfs64: fname=%s\n", pathname);

    if (statfs64_stdio == NULL) {
        assert_result_not_null(statfs64_stdio = dlsym(RTLD_NEXT, "statfs64"));
    }

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, pathname, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(statfs64_stdio(fullpath, buf));
    }

    return(lio_io_status(lio_fs_statfs(fs, NULL, fname + len, (struct statfs *)buf)));
}

//***********************************************************************

//***********************************************************************
// access_lio - Does the LStore access check.  LIO only says it failed, so the error is ENOENT if the
//    object isn't there and EACCES otherwise.
//***********************************************************************

static int access_lio(lio_fs_t *fs, const char *fname, int mode)
{
    if (lio_fs_access(fs, NULL, fname, mode) == 0) return(0);

    errno = (lio_fs_exists(fs, fname) > 0) ? EACCES : ENOENT;
    return(-1);
}

//***********************************************************************

int WRAPPER_PREFIX(access)(const char *pathname, int mode)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("access: fname=%s\n", pathname);

    if (access_stdio == NULL) {
        assert_result_not_null(access_stdio = dlsym(RTLD_NEXT, "access"));
    }

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, pathname, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(access_stdio(fullpath, mode));
    }

    return(access_lio(fs, fname + len, mode));
}

//***********************************************************************

int WRAPPER_PREFIX(faccessat)(int dirfd, const char *pathname, int mode, int flags)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("faccessat: fname=%s mode=%d flags=%d F_OK=%d R_OK=%d W_OK=%d X_OK=%d\n", pathname, mode, flags, F_OK, R_OK, W_OK, X_OK);

    //** See if we handle it or pass it thru
    fname = path_map(dirfd, pathname, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(faccessat_stdio(dirfd, fullpath, mode, flags));
    }

    return(access_lio(fs, fname + len, mode));
}

//***********************************************************************
// These are the opendir/readdir/closedir wrappers
//***********************************************************************

//***********************************************************************

//***********************************************************************
// dir_get - Returns the core FD for a DIR from opendir() or fdopendir(), or NULL with errno set
//***********************************************************************

static fd_core_t *dir_get(DIR *dirp, int *fd)
{
    fd_core_t *cfd;

    EARLY_INIT();
    if (dirp == NULL) { errno = EBADF; return(NULL); }
    *fd = *(int *)dirp;
    if ((*fd < 0) || (*fd >= n_fd_max2)) { errno = EBADF; return(NULL); }
    cfd = fd_table[*fd].cfd;
    if ((cfd == NULL) || ((cfd->sdir == NULL) && (cfd->ldir == NULL))) { errno = EBADF; return(NULL); }

    return(cfd);
}

//***********************************************************************
// lio_opendir_errno - Works out why an LStore directory couldn't be opened since lio_fs_opendir() doesn't say
//***********************************************************************

static int lio_opendir_errno(lio_fs_t *fs, const char *path)
{
    int ftype = lio_fs_exists(fs, path);

    if (ftype <= 0) return(ENOENT);
    if ((ftype & OS_OBJECT_DIR_FLAG) == 0) return(ENOTDIR);
    return(EACCES);
}

//***********************************************************************
// lio_dir_reopen - Starts reading an LStore directory from the beginning.  It's opened again by name so
//    this fails if it was renamed after it was opened.  Returns 0 or -errno.
//***********************************************************************

static int lio_dir_reopen(fd_core_t *cfd)
{
    lio_fs_dir_iter_t *ldir;

    if (cfd->lname_dir == NULL) return(-ENOTDIR);
    ldir = lio_fs_opendir(cfd->fs, NULL, cfd->lname_dir, 1);
    if (ldir == NULL) return(-lio_opendir_errno(cfd->fs, cfd->lname_dir));

    if (cfd->ldir) lio_fs_closedir(cfd->ldir);
    cfd->ldir = ldir;
    cfd->dir_pos = 0;
    return(0);
}

//***********************************************************************

DIR *WRAPPER_PREFIX(fdopendir)(int fd)
{
    fd_core_t *cfd;
    DIR *sdir;
    int err;

    FPRINTF("fdopendir fd=%d\n", fd);
    SANITY_CHECK_FD(fd, NULL);

    cfd = fd_table[fd].cfd;
    if (CFD_IS_STD(fd, cfd)) {
        sdir = fdopendir_stdio(fd);
        if (sdir == NULL) return(NULL);
        if (cfd) {  //** Opened with open() so we already have one with the path
            cfd->sdir = sdir;
        } else {
            cfd = corefd_new(FD_MODE_STD, 0, fd, NULL, NULL, sdir, NULL, NULL);
            TABLE_LOCK();
            fd_table[fd].cfd = cfd;
            TABLE_UNLOCK();
        }
        return((DIR *)&(fd_table[fd].dfd._fileno));
    }

    //** If we are here then it's an LStore file
    if (cfd == NULL) {  //** A normal descriptor past the part of the table for them
        errno = EBADF;
        return(NULL);
    }
    err = lio_dir_reopen(cfd);
    FPRINTF("fdopendir  pathname=%s ldir=%p\n", cfd->lname_dir, cfd->ldir);
    if (err != 0) {
        errno = -err;
        return(NULL);
    }

    FPRINTF("fdopendir fd=%d is_lio\n", fd);
    return((DIR *)&(fd_table[fd].dfd._fileno));
}

//***********************************************************************

DIR *WRAPPER_PREFIX(opendir)(const char *name)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len, slot;
    DIR *sdir;
    lio_fs_dir_iter_t *ldir;
    lio_fs_t *fs;
    fd_core_t *cfd, *cfd_old;

    FPRINTF("opendir  pathname=%s\n", name);

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, name, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(NULL);
    if (fname == NULL) {
        sdir = opendir_stdio(fullpath);
        if (sdir == NULL) return(NULL);
        index = dirfd_stdio(sdir);
        FPRINTF("opendir pathname=%s slot=%d STD\n", name, index);
        if (index >= n_fd_max) {  //** Past the part of the table for normal files
            closedir_stdio(sdir);
            errno = EMFILE;
            return(NULL);
        }
        cfd = corefd_new(FD_MODE_STD, 0, index, NULL, NULL, sdir, NULL, NULL);
        TABLE_LOCK();
        cfd_old = fd_table[index].cfd;  //** There shouldn't be one but just in case
        fd_table[index].cfd = cfd;
        TABLE_UNLOCK();
        if (cfd_old) cfd_free(cfd_old);
        return((DIR *)&(fd_table[index].dfd._fileno));
    }

    //** If we are here then it's an LStore file
    ldir = lio_fs_opendir(fs, NULL, fname + len, 1);
    FPRINTF("opendir  pathname=%s ldir=%p\n", fname, ldir);
    if (ldir == NULL) {
        errno = lio_opendir_errno(fs, fname + len);
        return(NULL);
    }

    cfd = corefd_new(FD_MODE_LIO, 0, -1, NULL, NULL, NULL, ldir, fs);
    cfd_set_dir_names(cfd, fname + len, fullpath);  //** For dirfd(), rewinddir(), and the like
    cfd->prefix_index = index;
    slot = get_free_slot(-1, cfd, 0);
    FPRINTF("opendir lio slot=%d _fileno=%d\n", slot, fd_table[slot].dfd._fileno);
    return((DIR *)&(fd_table[slot].dfd._fileno));
}

//***********************************************************************

int WRAPPER_PREFIX(closedir)(DIR *dirp)
{
    int fd, err;
    fd_core_t *cfd;

    cfd = dir_get(dirp, &fd);
    FPRINTF("closedir: slot=%d\n", fd);
    if (cfd == NULL) return(-1);

    if (CFD_IS_STD(fd, cfd)) {  //** Drop the core FD first since the number can be reused once it's closed
        TABLE_LOCK();
        fd_table[fd].cfd = NULL;
        TABLE_UNLOCK();
        err = closedir_stdio(cfd->sdir);
        cfd_free(cfd);
        return(err);
    }

    FPRINTF("closedir: slot=%d is_lio\n", fd);
    err = lio_fs_closedir(cfd->ldir);
    cfd->ldir = NULL;
    close_and_reserve(fd, NULL);  //** This releases the slot like close() does
    return(lio_io_status(err));
}

//***********************************************************************
// dentry_type - Returns the dirent type of the object
//***********************************************************************

static unsigned char dentry_type(const char *dname, mode_t mode)
{
    //** These are always directories. If the directory was opened using a symlink we'd have the symlink's mode instead
    if ((strcmp(dname, ".") == 0) || (strcmp(dname, "..") == 0)) return(DT_DIR);

    return(IFTODT(mode));
}

//***********************************************************************

struct dirent64 *WRAPPER_PREFIX(readdir64)(DIR *dirp)
{
    int fd;
    fd_core_t *cfd;
    struct dirent64 *dentry;
    char *dname;
    struct stat stat;
    int err;

    cfd = dir_get(dirp, &fd);
    FPRINTF("readdir64: slot=%d START\n", fd);
    if (cfd == NULL) return(NULL);
    if (CFD_IS_STD(fd, cfd)) return(readdir64_stdio(cfd->sdir));

    dentry = &(cfd->ldentry64);
    err = lio_fs_readdir(cfd->ldir, &dname, &stat, NULL, NULL);
    FPRINTF("readdir64: slot=%d err=%d\n", fd, err); fflush(stderr);
    if (err != 0) {  //** 1 is the end of the directory, which isn't an error
        if (err < 0) errno = -err;
        return(NULL);
    }

    FPRINTF("readdir64: dname=%s ino=%lu\n", dname, stat.st_ino); fflush(stderr);

    //** Form the dentry
    memset(dentry, 0, sizeof(struct dirent64));
    strncpy(dentry->d_name, dname, sizeof(dentry->d_name)-1);
    dentry->d_ino = stat.st_ino;
    cfd->dir_pos++;
    dentry->d_off = cfd->dir_pos;
    dentry->d_reclen = sizeof(*dentry);
    dentry->d_type = dentry_type(dname, stat.st_mode);
    tbx_free(dname);

    return(dentry);
}

//***********************************************************************

struct dirent *WRAPPER_PREFIX(readdir)(DIR *dirp)
{
    int fd;
    fd_core_t *cfd;
    struct dirent *dentry;
    char *dname;
    struct stat stat;
    int err;

    cfd = dir_get(dirp, &fd);
    FPRINTF("readdir: slot=%d START\n", fd);
    if (cfd == NULL) return(NULL);
    if (CFD_IS_STD(fd, cfd)) return(readdir_stdio(cfd->sdir));

    dentry = &(cfd->ldentry);
    err = lio_fs_readdir(cfd->ldir, &dname, &stat, NULL, NULL);
    FPRINTF("readdir: slot=%d err=%d\n", fd, err); fflush(stderr);
    if (err != 0) {  //** 1 is the end of the directory, which isn't an error
        if (err < 0) errno = -err;
        return(NULL);
    }

    FPRINTF("readdir: dname=%s ino=%lu\n", dname, stat.st_ino); fflush(stderr);

    //** Form the dentry
    memset(dentry, 0, sizeof(struct dirent));
    strncpy(dentry->d_name, dname, sizeof(dentry->d_name)-1);
    dentry->d_ino = stat.st_ino;
    cfd->dir_pos++;
    dentry->d_off = cfd->dir_pos;
    dentry->d_reclen = sizeof(*dentry);
    dentry->d_type = dentry_type(dname, stat.st_mode);
    tbx_free(dname);

    return(dentry);
}

//***********************************************************************

int WRAPPER_PREFIX(readdir_r)(DIR *dirp, struct dirent *dentry, struct dirent **result)
{
    int fd;
    fd_core_t *cfd;
    char *dname;
    struct stat stat;
    int err;

    cfd = dir_get(dirp, &fd);
    FPRINTF("readdir_r: slot=%d START\n", fd);
    if (cfd == NULL) return(EBADF);
    if (CFD_IS_STD(fd, cfd)) return(readdir_r_stdio(cfd->sdir, dentry, result));

    err = lio_fs_readdir(cfd->ldir, &dname, &stat, NULL, NULL);
    FPRINTF("readdir_r: slot=%d err=%d\n", fd, err); fflush(stderr);
    if (err != 0) {  //** It returns the error instead of setting errno.  1 is the end of the directory
        *result = NULL;
        return((err < 0) ? -err : 0);
    }

    FPRINTF("readdir_r: dname=%s ino=%lu\n", dname, stat.st_ino); fflush(stderr);

    //** Form the dentry
    memset(dentry, 0, sizeof(struct dirent));
    strncpy(dentry->d_name, dname, sizeof(dentry->d_name)-1);
    dentry->d_ino = stat.st_ino;
    cfd->dir_pos++;
    dentry->d_off = cfd->dir_pos;
    dentry->d_reclen = sizeof(*dentry);
    dentry->d_type = dentry_type(dname, stat.st_mode);
    tbx_free(dname);

    *result = dentry;
    return(0);

}

//***********************************************************************

int WRAPPER_PREFIX(readdir64_r)(DIR *dirp, struct dirent64 *dentry, struct dirent64 **result)
{
    int fd;
    fd_core_t *cfd;
    char *dname;
    struct stat stat;
    int err;

    cfd = dir_get(dirp, &fd);
    FPRINTF("readdir64_r: slot=%d START\n", fd);
    if (cfd == NULL) return(EBADF);
    if (CFD_IS_STD(fd, cfd)) {
        if (readdir64_r_stdio == NULL) readdir64_r_stdio = dlsym(RTLD_NEXT, "readdir64_r");
        if (readdir64_r_stdio == NULL) return(ENOSYS);
        return(readdir64_r_stdio(cfd->sdir, dentry, result));
    }

    err = lio_fs_readdir(cfd->ldir, &dname, &stat, NULL, NULL);
    FPRINTF("readdir64_r: slot=%d err=%d\n", fd, err);
    if (err != 0) {  //** It returns the error instead of setting errno.  1 is the end of the directory
        *result = NULL;
        return((err < 0) ? -err : 0);
    }

    //** Form the dentry
    memset(dentry, 0, sizeof(struct dirent64));
    strncpy(dentry->d_name, dname, sizeof(dentry->d_name)-1);
    dentry->d_ino = stat.st_ino;
    cfd->dir_pos++;
    dentry->d_off = cfd->dir_pos;
    dentry->d_reclen = sizeof(*dentry);
    dentry->d_type = dentry_type(dname, stat.st_mode);
    tbx_free(dname);

    *result = dentry;
    return(0);
}


//***********************************************************************

int WRAPPER_PREFIX(dirfd)(DIR *dirp)
{
    int fd = *(int *)dirp;

    FPRINTF("dirfd slot=%d\nm", fd);
    return(fd);
}

//***********************************************************************

void WRAPPER_PREFIX(rewinddir)(DIR *dirp)
{
    int fd;
    fd_core_t *cfd;

    cfd = dir_get(dirp, &fd);
    FPRINTF("rewinddir: slot=%d\n", fd);
    if (cfd == NULL) return;

    if (CFD_IS_STD(fd, cfd)) {
        rewinddir_stdio(cfd->sdir);
        return;
    }

    lio_dir_reopen(cfd);  //** There's no way to say it failed
}

//***********************************************************************
// seekdir - For an LStore directory the location is the number of entries read, which is what telldir() returns
//***********************************************************************

void WRAPPER_PREFIX(seekdir)(DIR *dirp, long loc)
{
    int fd;
    fd_core_t *cfd;
    char *dname;
    struct stat sbuf;

    cfd = dir_get(dirp, &fd);
    FPRINTF("seekdir: slot=%d off=%ld\n", fd, loc);
    if (cfd == NULL) return;

    if (CFD_IS_STD(fd, cfd)) {
        seekdir_stdio(cfd->sdir, loc);
        return;
    }

    //** Going backwards means starting over
    if ((loc < cfd->dir_pos) && (lio_dir_reopen(cfd) != 0)) return;

    while (cfd->dir_pos < loc) {
        if (lio_fs_readdir(cfd->ldir, &dname, &sbuf, NULL, NULL) != 0) break;
        if (dname) tbx_free(dname);
        cfd->dir_pos++;
    }
}

//***********************************************************************

long WRAPPER_PREFIX(telldir)(DIR *dirp)
{
    int fd;
    fd_core_t *cfd;

    cfd = dir_get(dirp, &fd);
    FPRINTF("telldir: slot=%d\n", fd);
    if (cfd == NULL) return(-1);

    if (CFD_IS_STD(fd, cfd)) return(telldir_stdio(cfd->sdir));

    return(cfd->dir_pos);
}

//***********************************************************************
// getxattr/setxattr/listxattr routines
//***********************************************************************

ssize_t WRAPPER_PREFIX(getxattr)(const char *path, const char *name, void *value, size_t size)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("getxattr:  pathname=%s\n", path); fflush(stderr);

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, path, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(getxattr_stdio(fullpath, name, value, size));
    }

    return(lio_io_status(lio_fs_getxattr(fs, NULL, fname + len, name, value, size)));
}

//***********************************************************************

ssize_t WRAPPER_PREFIX(lgetxattr)(const char *path, const char *name, void *value, size_t size)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("lgetxattr:  pathname=%s\n", path); fflush(stderr);

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, path, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(lgetxattr_stdio(fullpath, name, value, size));
    }

    return(lio_io_status(lio_fs_getxattr(fs, NULL, fname + len, name, value, size)));
}

//***********************************************************************

FD_PATH_TEMPLATE(fgetxattr, ssize_t, (int fd, const char *name, void *value, size_t size), fgetxattr_stdio(fd, name, value, size), lio_fs_getxattr(cfd->fs, NULL, path, name, value, size))

//***********************************************************************

int WRAPPER_PREFIX(setxattr)(const char *path, const char *name, const void *value, size_t size, int flags)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("setxattr:  pathname=%s\n", path); fflush(stderr);

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, path, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(setxattr_stdio(fullpath, name, value, size, flags));
    }

    return(lio_io_status(lio_fs_setxattr(fs, NULL, fname + len, name, value, size, flags)));
}

//***********************************************************************

int WRAPPER_PREFIX(lsetxattr)(const char *path, const char *name, const void *value, size_t size, int flags)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("lsetxattr:  pathname=%s\n", path); fflush(stderr);

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, path, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(lsetxattr_stdio(fullpath, name, value, size, flags));
    }

    return(lio_io_status(lio_fs_setxattr(fs, NULL, fname + len, name, value, size, flags)));
}


//***********************************************************************

FD_PATH_TEMPLATE(fsetxattr, int, (int fd, const char *name, const void *value, size_t size, int flags), fsetxattr_stdio(fd, name, value, size, flags), lio_fs_setxattr(cfd->fs, NULL, path, name, value, size, flags))

//***********************************************************************

int WRAPPER_PREFIX(removexattr)(const char *path, const char *name)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("removexattr:  pathname=%s\n", path); fflush(stderr);

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, path, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(removexattr_stdio(fullpath, name));
    }

    return(lio_io_status(lio_fs_removexattr(fs, NULL, fname + len, name)));
}

//***********************************************************************

int WRAPPER_PREFIX(lremovexattr)(const char *path, const char *name)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("removexattr:  pathname=%s\n", path); fflush(stderr);

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, path, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(lremovexattr_stdio(fullpath, name));
    }

    return(lio_io_status(lio_fs_removexattr(fs, NULL, fname + len, name)));
}

//***********************************************************************

FD_PATH_TEMPLATE(fremovexattr, int, (int fd, const char *name), fremovexattr_stdio(fd, name), lio_fs_removexattr(cfd->fs, NULL, path, name))

//***********************************************************************

ssize_t WRAPPER_PREFIX(listxattr)(const char *path, char *list, size_t size)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("listxattr:  pathname=%s\n", path); fflush(stderr);

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, path, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(listxattr_stdio(fullpath, list, size));
    }

    return(lio_io_status(lio_fs_listxattr(fs, NULL, fname + len, list, size)));
}

//***********************************************************************

ssize_t WRAPPER_PREFIX(llistxattr)(const char *path, char *list, size_t size)
{
    char buffer[PATH_MAX];
    char fbuffer[PATH_MAX];
    const char *fname;
    char *fullpath;
    int index, len;
    lio_fs_t *fs;

    FPRINTF("listxattr:  pathname=%s\n", path); fflush(stderr);

    //** See if we handle it or pass it thru
    fname = path_map(AT_FDCWD, path, &index, &len, buffer, fbuffer, &fullpath, &fs);
    if (fname == PATH_MAP_ERR) return(-1);
    if (fname == NULL) {
        return(llistxattr_stdio(fullpath, list, size));
    }

    return(lio_io_status(lio_fs_listxattr(fs, NULL, fname + len, list, size)));
}

//***********************************************************************

FD_PATH_TEMPLATE(flistxattr, ssize_t, (int fd, char *list, size_t size), flistxattr_stdio(fd, list, size), lio_fs_listxattr(cfd->fs, NULL, path, list, size))

//***********************************************************************
// flock wrapper
//***********************************************************************

//** lio_fs_flock() returns -1 with errno set for a bad lock type and -errno for everything else
static int flock_status(int err)
{
    return((err == -1) ? -1 : (int)lio_io_status(err));
}

FD_TEMPLATE(flock, int, (int fd, int operation), flock_stdio(fd, operation), flock_status(lio_fs_flock(cfd->fs, cfd->lfd, operation)))

//***********************************************************************
// fcntl wrappers
//***********************************************************************

int my_vfcntl64_stdio(int fd, int cmd, va_list ap)
{
    if (!fcntl64_stdio) fcntl64_stdio = fcntl_stdio;

    switch(cmd) {
        case F_DUPFD:  goto int_arg;
        case F_DUPFD_CLOEXEC:  goto int_arg;
        case F_GETFD:  goto void_arg;
        case F_SETFD:  goto int_arg;
        case F_GETFL:  goto void_arg;
        case F_SETFL:  goto int_arg;
        case F_SETLK:  goto flock_arg;
        case F_SETLKW: goto flock_arg;
        case F_GETLK:  goto flock_arg;
#ifdef F_OFD_SETLK
        case F_OFD_SETLK:  goto flock_arg;
        case F_OFD_SETLKW: goto flock_arg;
        case F_OFD_GETLK:  goto flock_arg;
#endif
        case F_GETOWN: goto void_arg;
        case F_SETOWN: goto int_arg;
        case F_GETOWN_EX: goto f_owner_ex_arg;
        case F_SETOWN_EX: goto f_owner_ex_arg;
        case F_GETSIG: goto void_arg;
        case F_SETSIG: goto int_arg;
        case F_SETLEASE: goto int_arg;
        case F_GETLEASE: goto void_arg;
        case F_NOTIFY: goto int_arg;
        case F_SETPIPE_SZ: goto int_arg;
        case F_GETPIPE_SZ: goto void_arg;
#ifdef F_ADD_SEALS
        case F_ADD_SEALS: goto int_arg;
        case F_GET_SEALS: goto void_arg;
#endif
#ifdef F_GET_RW_HINT
        case F_GET_RW_HINT: goto uint64_ptr_arg;
        case F_SET_RW_HINT: goto uint64_ptr_arg;
        case F_GET_FILE_RW_HINT: goto uint64_ptr_arg;
        case F_SET_FILE_RW_HINT: goto uint64_ptr_arg;
#endif
    }

    return(-1);  //** We should never get here

void_arg:
    return(fcntl64_stdio(fd, cmd));

int_arg:
    return(fcntl64_stdio(fd, cmd, va_arg(ap, int)));

flock_arg:
    return(fcntl64_stdio(fd, cmd, va_arg(ap, struct flock *)));

f_owner_ex_arg:
    return(fcntl64_stdio(fd, cmd, va_arg(ap, struct f_owner_ex *)));

#ifdef F_GET_RW_HINT
uint64_ptr_arg:
    return(fcntl64_stdio(fd, cmd, va_arg(ap, uint64_t *)));
#endif
}

//***********************************************************************

int my_vfcntl64_lio(int fd, int cmd, va_list ap)
{
    fd_core_t *cfd;
    int n, err;

    FPRINTF("my_vfcntl64_lio: fd=%d cmd=%d F_DUPFD=%d F_DUPFD_CLOEXEC=%d F_GETFD=%d F_SETFD=%d F_GETFL=%d F_SETFL=%d\n", fd, cmd, F_DUPFD, F_DUPFD_CLOEXEC, F_GETFD, F_SETFD, F_GETFL, F_SETFL);
    switch(cmd) {
        case F_DUPFD:  return(dup(fd));
        case F_DUPFD_CLOEXEC:
            n = dup(fd);
            FPRINTF("my_vfcntl64_lio: fd=%d dup=%d\n", fd, n);
            if (n >= 0) fd_table[n].fd_flags = FD_CLOEXEC;
            return(n);
        case F_GETFD:  return(fd_table[fd].fd_flags);
        case F_SETFD:
            fd_table[fd].fd_flags = va_arg(ap, int) & FD_CLOEXEC;
            return(0);
        case F_GETFL:  return(fd_table[fd].cfd->flags);
        case F_SETFL:
            cfd = fd_table[fd].cfd;
            n = va_arg(ap, int);
            if (cfd->lfd) {  //** These are the flags that change how we do I/O.  O_NONBLOCK only does for a FIFO or socket
                err = lio_nonblock_enable(cfd->lfd, n & O_NONBLOCK);
                if (err != 0) {
                    errno = -err;
                    return(-1);
                }
                lio_append_enable(cfd->lfd, n & O_APPEND);
            }
            cfd->flags &= ~(O_APPEND | O_ASYNC | O_DIRECT | O_NOATIME | O_NONBLOCK);
            cfd->flags |= (n & (O_APPEND | O_ASYNC | O_DIRECT | O_NOATIME | O_NONBLOCK));
            return(0);
        default:
            FPRINTF("my_vfcntl64_lio: fd=%d ERROR unsupported command. cmd=%d\n", fd, cmd);
            errno = EINVAL;
            return(-1);
    }

    return(-1);  //** We should never get here
}

//***********************************************************************

int WRAPPER_PREFIX(fcntl64)(int fd, int cmd, ...)
{
    int n;
    fd_core_t *cfd;
    va_list ap;

    FPRINTF("fcntl64: slot=%d cmd=%d\n", fd, cmd);

    SANITY_CHECK_FD(fd, -1);
    cfd = fd_table[fd].cfd;
    if (CFD_IS_STD(fd, cfd)) {
        va_start(ap, cmd);
        n = my_vfcntl64_stdio(fd, cmd, ap);
        va_end(ap);
        return(n);

    }

    //** This is an LStore file and we only handle a small subset of functionality
    if (cfd == NULL) {  //** An LStore number that isn't open
        errno = EBADF;
        return(-1);
    }
    va_start(ap, cmd);
    n = my_vfcntl64_lio(fd, cmd, ap);
    va_end(ap);
    return(n);
}

//***********************************************************************

int WRAPPER_PREFIX(fcntl)(int fd, int cmd, ...)
{
    int n;
    fd_core_t *cfd;
    va_list ap;

    FPRINTF("fcntl: CALLING fcntl64 handlers! slot=%d cmd=%d\n", fd, cmd);

    SANITY_CHECK_FD(fd, -1);
    cfd = fd_table[fd].cfd;
    if (CFD_IS_STD(fd, cfd)) {
        va_start(ap, cmd);
        n = my_vfcntl64_stdio(fd, cmd, ap);
        va_end(ap);
        return(n);

    }

    //** This is an LStore file and we only handle a small subset of functionality
    if (cfd == NULL) {  //** An LStore number that isn't open
        errno = EBADF;
        return(-1);
    }
    va_start(ap, cmd);
    n = my_vfcntl64_lio(fd, cmd, ap);
    va_end(ap);
    return(n);
}

//***********************************************************************
//  fdmax_suggested - Suggested n_fdmax* values
//***********************************************************************

int fdmax_suggested(struct rlimit64 *rl)
{
    struct rlimit64 rlim;
    struct rlimit64 *myrl;
    int n;

    myrl = (rl) ? rl : &rlim;

    if (getrlimit64_stdio == NULL) { assert_result_not_null(getrlimit64_stdio = dlsym(RTLD_NEXT, "getrlimit64")); }

    getrlimit64_stdio(RLIMIT_NOFILE, myrl);

    n = myrl->rlim_max/2;
    if (n > FDMAX_HARD_LIMIT) n = FDMAX_HARD_LIMIT;
    return(n);
}

//***********************************************************************

int WRAPPER_PREFIX(getrlimit64)(__rlimit_resource_t resource, struct rlimit64 *rlim)
{
    int err, n;
    struct rlimit64 rl;

    if (getrlimit64_stdio == NULL) { assert_result_not_null(getrlimit64_stdio = dlsym(RTLD_NEXT, "getrlimit64")); }

    if (resource == RLIMIT_NOFILE) {
        n = fdmax_suggested(&rl);
        FPRINTF("getrlimit: override resource=%d curr=%lu max=%lu returning=%d\n", resource, rlim->rlim_cur, rlim->rlim_max, n);
        rl.rlim_max = n;
        *rlim = rl;
        return(0);
    }

    err = getrlimit64_stdio(resource, rlim);
    FPRINTF("getrlimit: err=%d resource=%d curr=%lu max=%lu\n", err, resource, rlim->rlim_cur, rlim->rlim_max);
    return(err);
}

//***********************************************************************

int WRAPPER_PREFIX(setrlimit64)(__rlimit_resource_t  resource, const struct rlimit64 *rlim)
{
    int err;

    if (setrlimit64_stdio == NULL) { assert_result_not_null(setrlimit64_stdio = dlsym(RTLD_NEXT, "setrlimit64")); }

    err = setrlimit64_stdio(resource, rlim);
    FPRINTF("setrlimit: err=%d resource=%d curr=%lu max=%lu\n", err, resource, rlim->rlim_cur, rlim->rlim_max);
    return(err);
}

//***********************************************************************
// sanitize_path - Sanitizes the path
//    On error NULL is returned
//***********************************************************************

char *sanitize_path(const char *path)
{
    char buf[OS_PATH_MAX];
    int i;

    if (strlen(path) >= OS_PATH_MAX) return(NULL);
    if (tbx_normalize_path(path, buf) == NULL) return(NULL);

    for (i=0; buf[i] != '\0'; i++) {
        if ((buf[i] == '%') || (buf[i] == '\\')) return(NULL);
    }

    return(strdup(buf));
}

//***********************************************************************
// load_prefix_table - Loads the prefix table and creates the fs and lc's as needed
//      The system parses options of the form:
//          --fs [config] mount_0 [mount_N]
//          config - Normal LStore config specification. If no config specificed then the default is used
//          mount  - local_prefix[:config_prefix]
//
//      Multiple --fs options can be specified as needed
//***********************************************************************

void load_prefix_table(int argc, char **argv, lio_fs_t *fs_default)
{
    int i;
    tbx_inip_file_t *ifd;
    lio_config_t *lc;
    lio_fs_t *fs;
    char *user, *section, *obj_name, *link;;
    time_t dt;

    //** Allocate the space for the worst case
    tbx_type_malloc_clear(prefix_table, prefix_t, argc);
    tbx_type_malloc_clear(fs_table, lio_fs_t *, argc);
    tbx_type_malloc_clear(lc_table, lio_config_t *, argc);

    //** Store the default;
    fs_table[n_fs] = fs_default;
    n_fs++;

    //** Now cycle through looking for FS options
    i = 1;
    while (i<argc) {
        if (strcmp(argv[i], "--fs") == 0) { //** Got a match
            i++;
            if (argv[i][0] == '/') { //** Missing the config so use the global
                lc = lio_gc;
                fs = fs_default;
                FPRINTF("load_prefix_table: fs=DEFAULT n_fs=%d\n", n_fs);
            } else {
                FPRINTF("load_prefix_table: fs=%s n_fs=%d\n", argv[i], n_fs);
                ifd = lio_fetch_config(lio_gc->mqc, lio_gc->creds, argv[i], &obj_name, &dt);
                FPRINTF("load_prefix_table: obj_name=%s ifd=%p\n", obj_name, ifd);
                if (!ifd) {
                    fprintf(stderr, "ERROR: Unable to load config: %s\n", argv[i]);
                    exit(-1);
                }

                //** We need to parse it for the user and section to use
                user = section = NULL;
                if (lio_parse_path(argv[i], &user, NULL, NULL, NULL, NULL, &section, NULL, NULL, 1) == -1) {
                    fprintf(stderr, "ERROR: lio_parse_path error! arg=%s\n", argv[i]);
                    exit(-1);
                }
                if (!section) section = tbx_stk_strdup("lio");
                lc = lio_create(ifd, section, user, obj_name, argv[0], 0);

                tbx_free(section);
                if (user) tbx_free(user);
                lc_table[n_lc] = lc;
                n_lc++;

                fs = lio_fs_create(ifd, "lfs", lc, getuid(), getgid());
                fs_table[n_fs] = fs;
                n_fs++;
                tbx_inip_destroy(ifd);
                i++;  //** Increment the arg position to the prefix
            }

            //** Now handle the prefixes
            while ((i<argc) && (argv[i][0] == '/')) {
                link = strchr(argv[i], ':');
                if (link) {
                    link[0] = '\0';
                    prefix_table[n_prefix].link = sanitize_path(link + 1);
                    if (prefix_table[n_prefix].link == NULL) {
                        fprintf(stderr, "ERROR: sanitize_path error for link=%s\n", link + 1);
                        exit(-1);
                    }
                    prefix_table[n_prefix].link_len = strlen(prefix_table[n_prefix].link);
                }
                prefix_table[n_prefix].prefix = sanitize_path(argv[i]);
                if (prefix_table[n_prefix].prefix == NULL) {
                    fprintf(stderr, "ERROR: sanitize_path error for path=%s\n", argv[i]);
                    exit(-1);
                }
                prefix_table[n_prefix].len = strlen(prefix_table[n_prefix].prefix);
                prefix_table[n_prefix].fs = fs;
                FPRINTF("load_prefix_table: n_prefix=%d prefix=%s link=%s\n", n_prefix, prefix_table[n_prefix].prefix, prefix_table[n_prefix].link);

                n_prefix++;
                i++;
            }
        } else {  //** If no match skip to the next arg
            i++;
        }
    }

    FPRINTF("load_prefix_table: n_prefix=%d n_fs=%d n_lc=%d\n", n_prefix, n_fs, n_lc);

}

//***********************************************************************
//  These are the .SO constructur/destructor functions
//***********************************************************************

#ifdef ACCRE_CONSTRUCTOR_PREPRAGMA_ARGS
#pragma ACCRE_CONSTRUCTOR_PREPRAGMA_ARGS(lio_stdio_wrapper_construct_fn)
#endif
ACCRE_DEFINE_CONSTRUCTOR(lio_stdio_wrapper_construct_fn)
#ifdef ACCRE_CONSTRUCTOR_POSTPRAGMA_ARGS
#pragma ACCRE_CONSTRUCTOR_POSTPRAGMA_ARGS(lio_stdio_wrapper_construct_fn)
#endif

#ifdef ACCRE_DESTRUCTOR_PREPRAGMA_ARGS
#pragma ACCRE_DESTRUCTOR_PREPRAGMA_ARGS(lio_stdio_wrapper_destruct_fn)
#endif
ACCRE_DEFINE_DESTRUCTOR(lio_stdio_wrapper_destruct_fn)
#ifdef ACCRE_DESTRUCTOR_POSTPRAGMA_ARGS
#pragma ACCRE_DESTRUCTOR_POSTPRAGMA_ARGS(lio_std_wrapper_destruct_fn)
#endif

static char *wrapper_argv[] = { "lio_stdio_wrapper", NULL };  //** lio_init() replaces it if there are options

static void lio_stdio_wrapper_construct_fn()
{
    int argc;
    char **argv;
    char *pwd;
    lio_fs_t *fs_default;

    FPRINTF("STARTING\n");

    early_init();  //** The descriptor table and the libc routines

    //** Get the arguments from the environment either LIO_OPTIONS_STDIO_WRAPPER or LIO_OPTIONS
    argc = 1;
    argv = wrapper_argv;
    lio_init(&argc, &argv);

    //** See if we allow cache hits on stat calls if a file.
    no_cache_stat_if_file = tbx_inip_get_integer(lio_gc->ifd, "lfs", "no_cache_stat_if_file", 1);

    //** Create the default file system handler
    fs_default = lio_fs_create(lio_gc->ifd, "lfs", lio_gc, getuid(), getgid());
    if (!fs_default) {
        fprintf(stderr, "ERROR: Unable to create the default fs!\n");
        exit(-1);
    }

    //**Make the lock
    assert_result(apr_pool_create(&mpool, NULL), APR_SUCCESS);
    stream_table = apr_hash_make(mpool);
    apr_thread_mutex_create(&lock, APR_THREAD_MUTEX_DEFAULT, mpool);

    //**  The remaining args should be the prefixes we are mapping
    if (argc <= 1) { //** No explicit prefix supplied so use the default of /lio/lfs
        n_prefix = 1;
        tbx_type_malloc(prefix_table, prefix_t, 1);
        prefix_table[0].prefix = strdup("/lio/lfs");
        prefix_table[0].len = strlen(prefix_table[0].prefix);
        prefix_table[0].fs = fs_default;
        tbx_type_malloc_clear(fs_table, lio_fs_t *, 1);
        fs_table[0] = fs_default;
        n_fs = 1;
    } else {
        load_prefix_table(argc, argv, fs_default);
    }

    np_regex = tbx_normalize_check_make();  //** Make the regex for seeing if we need to simplify the path

    //** Now see what our current directory is
    //** We prefer to get it from the environment for working with scripts
    pwd = getenv("PWD");
    if (pwd) {
        cwd_len = strlen(pwd) + 1;
        memcpy(cwd, pwd, cwd_len);
    } else {
        getcwd_stdio(cwd, sizeof(cwd));
        cwd_len = strlen(cwd) + 1;
    }
    FPRINTF("INIT: starting cwd=%s PWD=%s\n", cwd, getenv("PWD"));
}

//***********************************************************************

static void lio_stdio_wrapper_destruct_fn() {
    apr_hash_index_t *hi;
    lio_stream_t *ls;
    int i, last;
    fd_core_t *cfd;

    FPRINTF("lio_stdio_wrapper_destruct_fn: STARTING\n");

    //** libc flushes its streams after this has run, when LStore is gone, so flush the LStore ones now.  The streams
    //** stay so anything still using them gets an error instead of a crash.
    TABLE_LOCK();
    for (hi = (stream_table) ? apr_hash_first(NULL, stream_table) : NULL; hi != NULL; hi = apr_hash_next(hi)) {
        apr_hash_this(hi, NULL, NULL, (void **)&ls);
        fflush(ls->fp);
    }
    TABLE_UNLOCK();

    //** Close any LStore files that are still open, including ones with more than one descriptor
    for (i=0; i<n_fd_max2; i++) {
        cfd = fd_table[i].cfd;
        if ((cfd == NULL) || (CFD_IS_STD(i, cfd))) continue;
        fd_table[i].cfd = NULL;
        cfd->dup_count--;
        last = (cfd->dup_count <= 0) ? 1 : 0;
        if (last) cfd_close(cfd);
    }

    FPRINTF("lio_stdio_wrapper_destruct_fn: AFTER close loop\n");

    //** Clean up the prefix table.  Other libraries' destructors and atexit() handlers can still use paths after
    //** this, so with no prefixes left everything goes straight to libc.
    if (prefix_table) {
        for (i=0; i<n_prefix; i++) {
            if (prefix_table[i].link) free(prefix_table[i].link);
            if (prefix_table[i].prefix) free(prefix_table[i].prefix);
        }
        n_prefix = 0;
        tbx_free(prefix_table);
        prefix_table = NULL;
    }

    //** And the FS instances
    for (i=0; i<n_fs; i++) {
        lio_fs_destroy(fs_table[i]);
    }
    n_fs = 0;
    if (fs_table) tbx_free(fs_table);
    fs_table = NULL;

    //** and latly the lio_configs
    for (i=0; i<n_lc; i++) {
        lio_destroy(lc_table[i]);
    }
    n_lc = 0;
    if (lc_table) tbx_free(lc_table);
    lc_table = NULL;

    apr_thread_mutex_destroy(lock);
    lock = NULL;  //** Other libraries can still close files after this
    stream_table = NULL;  //** It's in the pool
    apr_pool_destroy(mpool);

    tbx_normalize_check_destroy(np_regex);
    np_regex = NULL;

    //** And terminate
    lio_shutdown();

    FPRINTF("lio_stdio_wrapper_destruct_fn: END\n");
}


