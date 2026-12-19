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

#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <apr_general.h>
#include <tbx/direct_io.h>
#include <tbx/io.h>

//** Checks the direct I/O routines in src/toolbox/direct_io.c, which lio_cp, lio_get, lio_put and lio_rw_test use for
//** local files.  Turning direct I/O on and off has to leave the other flags alone.  Reads and writes that aren't
//** aligned have to move the right data and leave direct I/O on.  Only a misaligned request is retried without direct
//** I/O, which is checked by failing the I/O here and counting the flag changes.  Data written to a pipe has to get to
//** a reader that reads a little at a time, and errors have to come back with the right errno.
//** The file's made in the 1st of the directories given, $TMPDIR, /tmp, /var/tmp, $HT_WORK and the current one that has
//** direct I/O and fails misaligned requests.  If none do, like ZFS, those checks are skipped.  The file's removed once
//** it's open.  Prints "  WRONG  ..." for each failed check, then RESULT: PASS|FAIL (n wrong of N).

#define FSIZE (256*1024)

static int n_checks = 0;
static int n_wrong = 0;

static char *ref;       //** What's in the file
static char *buf;       //** Page aligned

static int n_setfl = 0;     //** Number of flag changes
static int io_errno = 0;    //** Fail the next reads and writes with this
static int (*real_fcntl)(int fd, int cmd, ...);
static ssize_t (*real_pread)(int fd, void *b, size_t n, off_t off);
static ssize_t (*real_pwrite)(int fd, const void *b, size_t n, off_t off);

//*******************************************************************************
// check - Counts the check and prints it if it failed
//*******************************************************************************

static void check(int ok, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static void check(int ok, const char *fmt, ...)
{
    va_list args;

    n_checks++;
    if (ok) return;
    n_wrong++;
    printf("  WRONG  ");
    va_start(args, fmt);
    vprintf(fmt, args);
    va_end(args);
    printf("\n");
}

//*******************************************************************************
//  Replacements for the I/O calls the toolbox makes
//*******************************************************************************

static int my_fcntl(int fd, int cmd, ...)
{
    va_list args;
    int flags;

    va_start(args, cmd);
    flags = (cmd == F_SETFL) ? va_arg(args, int) : 0;
    va_end(args);
    if (cmd != F_SETFL) return(real_fcntl(fd, cmd));

    n_setfl++;
    return(real_fcntl(fd, cmd, flags));
}

static ssize_t my_pread(int fd, void *b, size_t n, off_t off)
{
    if (io_errno != 0) { errno = io_errno; return(-1); }
    return(real_pread(fd, b, n, off));
}

static ssize_t my_pwrite(int fd, const void *b, size_t n, off_t off)
{
    if (io_errno != 0) { errno = io_errno; return(-1); }
    return(real_pwrite(fd, b, n, off));
}

//*******************************************************************************
//  Helpers
//*******************************************************************************

static int get_flags(FILE *fd) { return(fcntl(fileno(fd), F_GETFL)); }
static int is_direct(FILE *fd) { return((get_flags(fd) & O_DIRECT) ? 1 : 0); }

//*******************************************************************************
// open_file - Makes the test file in a directory.  aligned is set if direct I/O
//    works there and fails misaligned requests
//*******************************************************************************

static FILE *open_file(const char *dir, int *aligned)
{
    char path[4096];
    FILE *fd;
    int i, flags;

    *aligned = 0;
    if (dir == NULL) return(NULL);
    snprintf(path, sizeof(path), "%s/direct_io_test.XXXXXX", dir);
    i = mkstemp(path);
    if (i == -1) return(NULL);
    unlink(path);
    fd = fdopen(i, "r+");
    if (fd == NULL) { close(i); return(NULL); }
    if ((pwrite(i, ref, FSIZE, 0) != FSIZE) || (fsync(i) != 0)) { fclose(fd); return(NULL); }

    flags = fcntl(i, F_GETFL);
    if (fcntl(i, F_SETFL, flags | O_DIRECT) == 0) {
        *aligned = ((pread(i, buf, 4096, 0) == 4096) && (pread(i, buf, 100, 5) == -1) && (errno == EINVAL)) ? 1 : 0;
        fcntl(i, F_SETFL, flags);
    }
    return(fd);
}

//*******************************************************************************
// test_flags - Turning direct I/O on and off
//*******************************************************************************

static void test_flags(FILE *fd)
{
    int orig, flags;

    fcntl(fileno(fd), F_SETFL, get_flags(fd) | O_APPEND);   //** One to keep
    orig = get_flags(fd);

    flags = tbx_dio_init(fd);
    check(flags == orig, "init returned flags=%x, not %x", flags, orig);
    check(get_flags(fd) == (orig | O_DIRECT), "flags=%x after init, not %x", get_flags(fd), orig | O_DIRECT);
    tbx_dio_finish(fd, flags);
    check(get_flags(fd) == orig, "flags=%x after finish(flags), not %x", get_flags(fd), orig);

    tbx_dio_init(fd);
    tbx_dio_finish(fd, 0);
    check(get_flags(fd) == orig, "flags=%x after finish(0), not %x", get_flags(fd), orig);

    fcntl(fileno(fd), F_SETFL, orig & ~O_APPEND);
}

//*******************************************************************************
// test_data - Reads and writes at all sorts of alignments, at an offset and from
//     the position
//*******************************************************************************

static void test_data(FILE *fd)
{
    struct { ssize_t off, len; } r[] = { {0, 4096}, {0, 65536}, {5, 100}, {4096, 100}, {1, 4096}, {4095, 8194}, {FSIZE-100, 100} };
    int i;
    ssize_t n;

    tbx_dio_init(fd);
    for (i=0; i<(int)(sizeof(r)/sizeof(r[0])); i++) {
        memset(buf, 0, r[i].len);
        n = tbx_dio_read(fd, buf, r[i].len, r[i].off);
        check((n == r[i].len) && (memcmp(buf, ref + r[i].off, n) == 0), "read off=%zd len=%zd n=%zd", r[i].off, r[i].len, n);
        check(is_direct(fd), "O_DIRECT is off after the read off=%zd len=%zd", r[i].off, r[i].len);

        memset(ref + r[i].off, 'a' + i, r[i].len);
        memcpy(buf, ref + r[i].off, r[i].len);
        n = tbx_dio_write(fd, buf, r[i].len, r[i].off);
        check(n == r[i].len, "write off=%zd len=%zd n=%zd errno=%d", r[i].off, r[i].len, n, errno);
        check(is_direct(fd), "O_DIRECT is off after the write off=%zd len=%zd", r[i].off, r[i].len);
    }

    n = tbx_dio_read(fd, buf, 8192, FSIZE-100);
    check((n == 100) && (memcmp(buf, ref + FSIZE-100, 100) == 0), "read past the end n=%zd, not 100", n);
    n = tbx_dio_read(fd, buf, 4096, FSIZE);
    check(n == 0, "read at the end n=%zd, not 0", n);

    lseek(fileno(fd), 4096, SEEK_SET);
    n = tbx_dio_read(fd, buf, 5000, -1);
    check((n == 5000) && (memcmp(buf, ref + 4096, 5000) == 0), "read from the position n=%zd", n);
    check(lseek(fileno(fd), 0, SEEK_CUR) == 9096, "position is %ld after the read, not 9096", (long)lseek(fileno(fd), 0, SEEK_CUR));
    tbx_dio_finish(fd, 0);

    n = tbx_normal_read(fd, buf, FSIZE, 0);
    check((n == FSIZE) && (memcmp(buf, ref, FSIZE) == 0), "the file doesn't have what was written n=%zd", n);
}

//*******************************************************************************
// test_retry - Only misaligned direct I/O is retried without it
//*******************************************************************************

static void test_retry(FILE *fd)
{
    int err[] = { ENOSPC, EIO, EBADF, EINTR, EINVAL };
    int i, want;
    ssize_t n;

    tbx_dio_init(fd);
    for (i=0; i<(int)(sizeof(err)/sizeof(err[0])); i++) {
        want = (err[i] == EINVAL) ? 2 : 0;  //** Turned off and back on
        io_errno = err[i];

        n_setfl = 0; errno = 0;
        n = tbx_dio_write(fd, buf, 4096, 0);
        check((n == -1) && (errno == err[i]), "failed write n=%zd errno=%d, not %d", n, errno, err[i]);
        check(n_setfl == want, "failed write errno=%d changed the flags %d times, not %d", err[i], n_setfl, want);

        n_setfl = 0; errno = 0;
        n = tbx_dio_read(fd, buf, 4096, 0);
        check((n == -1) && (errno == err[i]), "failed read n=%zd errno=%d, not %d", n, errno, err[i]);
        check(n_setfl == want, "failed read errno=%d changed the flags %d times, not %d", err[i], n_setfl, want);
        check(is_direct(fd), "O_DIRECT is off after errno=%d", err[i]);
        io_errno = 0;
    }
    tbx_dio_finish(fd, 0);

    //** Direct I/O isn't on so there's nothing to turn off
    io_errno = EINVAL; n_setfl = 0;
    n = tbx_dio_write(fd, buf, 4096, 0);
    io_errno = 0;
    check((n == -1) && (n_setfl == 0) && (!is_direct(fd)), "failed write without O_DIRECT n=%zd flag changes=%d O_DIRECT=%d", n, n_setfl, is_direct(fd));
}

//*******************************************************************************
// test_pipe - Data sent through a pipe, and errors on one
//*******************************************************************************

static void test_pipe(void)
{
    const int len = 10000;   //** Fits in the pipe
    FILE *rfd, *wfd;
    int p[2], got;
    ssize_t n;

    if (pipe(p) != 0) { check(0, "pipe() failed errno=%d", errno); return; }
    rfd = fdopen(p[0], "r"); wfd = fdopen(p[1], "w");
    tbx_dio_init(wfd);
    check(!is_direct(wfd), "init turned on packet mode");
    n = tbx_dio_write(wfd, ref, len, -1);
    check(n == len, "pipe write n=%zd errno=%d", n, errno);
    tbx_dio_finish(wfd, 0);

    fcntl(p[0], F_SETFL, O_NONBLOCK);  //** So missing data doesn't hang
    for (got=0; got<len; got+=n) {
        n = read(p[0], buf + got, 1000);
        if (n <= 0) break;
    }
    check((got == len) && (memcmp(buf, ref, len) == 0), "the pipe's reader got %d of %d bytes", got, len);

    errno = 0;
    n = tbx_normal_read(rfd, buf, 10, -1);
    check((n == -1) && (errno == EAGAIN), "read of an empty pipe n=%zd errno=%d, not %d", n, errno, EAGAIN);
    errno = 0;
    n = tbx_dio_read(rfd, buf, 10, -1);
    check((n == -1) && (errno == EAGAIN), "direct read of an empty pipe n=%zd errno=%d, not %d", n, errno, EAGAIN);

    fclose(rfd);
    fclose(wfd);
}

//*******************************************************************************
//*******************************************************************************

int main(int argc, char **argv)
{
    const char *dirs[] = { (argc > 1) ? argv[1] : NULL, getenv("TMPDIR"), "/tmp", "/var/tmp", getenv("HT_WORK"), "." };
    FILE *fd;
    int i, aligned;

    if (apr_initialize() != APR_SUCCESS) return(1);

    ref = malloc(FSIZE);
    if ((ref == NULL) || (posix_memalign((void **)&buf, 4096, FSIZE) != 0)) return(1);
    for (i=0; i<FSIZE; i++) ref[i] = (i*7 + i/251) % 256;

    real_fcntl = tbx_io_fcntl;   tbx_io_fcntl = my_fcntl;
    real_pread = tbx_io_pread;   tbx_io_pread = my_pread;
    real_pwrite = tbx_io_pwrite; tbx_io_pwrite = my_pwrite;

    test_pipe();

    aligned = 0; fd = NULL;
    for (i=0; (i<(int)(sizeof(dirs)/sizeof(dirs[0]))) && (!aligned); i++) {
        if (fd) fclose(fd);
        fd = open_file(dirs[i], &aligned);
        if (aligned) printf("using %s\n", dirs[i]);
    }
    if (aligned) {
        test_flags(fd);
        test_data(fd);
        test_retry(fd);
    } else {
        printf("SKIP the file checks: no directory fails misaligned direct I/O.  Give one that does\n");
    }
    if (fd) fclose(fd);

    tbx_io_fcntl = real_fcntl; tbx_io_pread = real_pread; tbx_io_pwrite = real_pwrite;
    free(ref); free(buf);
    apr_terminate();

    printf("RESULT: %s (%d wrong of %d)%s\n", (n_wrong == 0) ? "PASS" : "FAIL", n_wrong, n_checks, (aligned) ? "" : " SKIPPED the file checks");
    return((n_wrong == 0) ? 0 : 1);
}
