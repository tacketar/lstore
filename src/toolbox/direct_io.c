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


#include <sys/types.h>
#include <sys/stat.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <apr_pools.h>
#include <apr_thread_mutex.h>

#include <tbx/fmttypes.h>
#include <tbx/direct_io.h>
#include <tbx/log.h>
#include <tbx/io.h>

//** O_DIRECT is for the whole file so turning it off for a misaligned request affects every thread using it.  The lock's
//** held while changing it, and during the retry, so each thread sees it the way the caller set it.  Files can share a lock.
#define DIO_N_LOCKS 64
static apr_pool_t *_dio_mpool = NULL;
static apr_thread_mutex_t *_dio_lock[DIO_N_LOCKS];
#define DIO_LOCK(nfd)   apr_thread_mutex_lock(_dio_lock[(unsigned int)(nfd) % DIO_N_LOCKS])
#define DIO_UNLOCK(nfd) apr_thread_mutex_unlock(_dio_lock[(unsigned int)(nfd) % DIO_N_LOCKS])

//***********************************************************************
// _dio_init - Makes the locks.  It's called when the toolbox is loaded
//***********************************************************************

void _dio_init()
{
    int i;

    //** This pool we directly create because it exists for the whole program's execution
    if (apr_pool_create(&_dio_mpool, NULL) != APR_SUCCESS) {
        fprintf(stderr, "Could not make direct I/O memory pool\n");
        exit(1);
    }
    for (i=0; i<DIO_N_LOCKS; i++) {
        if (apr_thread_mutex_create(&(_dio_lock[i]), APR_THREAD_MUTEX_DEFAULT, _dio_mpool) != APR_SUCCESS) {
            fprintf(stderr, "Could not make direct I/O mutex\n");
            exit(1);
        }
    }
}

//***********************************************************************
// tbx_dio_init - Preps the FD for direct I/O.  It returns the initial flags
//    for restoring if you want.  Pipes are left alone.  O_DIRECT on them turns
//    on packet mode, where a read smaller than a packet drops the rest of it.
//***********************************************************************

int tbx_dio_init(FILE *fd)
{
    int nfd, flags;
    struct stat sbuf;

    nfd = fileno(fd);

    DIO_LOCK(nfd);
    flags = tbx_io_fcntl(nfd, F_GETFL);
    if ((flags != -1) && ((fstat(nfd, &sbuf) != 0) || (!S_ISFIFO(sbuf.st_mode)))) {
        tbx_io_fcntl(nfd, F_SETFL, flags | O_DIRECT);  //** Enable direct I/O
    }
    DIO_UNLOCK(nfd);

    return(flags);
}

//***********************************************************************
// tbx_dio_finish - Restores the flags tbx_dio_init() returned.
//    If flags == 0 just O_DIRECT is disabled and the rest aren't changed.
//***********************************************************************

void tbx_dio_finish(FILE *fd, int flags)
{
    int nfd;

    nfd = fileno(fd);

    DIO_LOCK(nfd);
    if (flags == 0) {
        flags = tbx_io_fcntl(nfd, F_GETFL);
        if (flags != -1) flags &= ~O_DIRECT;
    }
    if (flags != -1) tbx_io_fcntl(nfd, F_SETFL, flags);  //** Restore the original flags
    DIO_UNLOCK(nfd);
}

//***********************************************************************
// _base_read - Uses either normal or O_DIRECT if possible to read data
//    if offset == -1 then command acts like fread.  If direct I/O is enabled
//    and the request isn't aligned for it then it's retried without it.
//    Threads can share the file if they use offsets.  The retries on it run
//    1 at a time.
//    On an error with nothing read -1 is returned and errno is set.
//***********************************************************************

ssize_t _base_read(FILE *fd, char *buf, ssize_t nbytes, ssize_t offset, int dio_enable)
{
    ssize_t n, ntotal, nleft;
    int nfd, old_flags, err;

    nfd = fileno(fd);

    ntotal = 0;
    nleft = nbytes;
    err = 0;
    do {
        //** Try and do the I/O with direct I/O
        n = (offset != -1) ? tbx_io_pread(nfd, buf + ntotal, nleft, offset + ntotal) : tbx_io_read(nfd, buf + ntotal, nleft);
        err = errno;  //** The lseek() when logging changes it on a pipe
        log_printf(5, "nfd=%d nleft=" SST " got=" SST " ntotal=" SST " lseek=" SST " offset=" SST " errno=%d\n", nfd, nleft, n, ntotal, tbx_io_lseek(nfd, 0L, SEEK_CUR), offset, err);
        if ((n == -1) && (err == EINVAL) && (dio_enable == 1)) {
            DIO_LOCK(nfd);
            old_flags = tbx_io_fcntl(nfd, F_GETFL);
            if ((old_flags != -1) && (old_flags & O_DIRECT)) {  //** It's not aligned so try without Direct I/O
                tbx_io_fcntl(nfd, F_SETFL, old_flags & ~O_DIRECT);

                n = (offset != -1) ? tbx_io_pread(nfd, buf + ntotal, nleft, offset + ntotal) : tbx_io_read(nfd, buf + ntotal, nleft);
                err = errno;  //** The lseek() when logging changes it on a pipe
                log_printf(5, "RETRY nfd=%d nleft=" SST " got=" SST " ntotal=" SST " lseek=" SST " offset=" SST " errno=%d\n", nfd, nleft, n, ntotal, tbx_io_lseek(nfd, 0L, SEEK_CUR), offset, err);

                tbx_io_fcntl(nfd, F_SETFL, old_flags);
            }
            DIO_UNLOCK(nfd);
        }

        if (n > 0) {
            ntotal += n;
            nleft -=n;
        }
    } while ((n > 0) && (nleft > 0));

    if (ntotal == 0) ntotal = n;  //** Got an error

    log_printf(5, "END nfd=%d ntotal=" SST "\n", nfd, ntotal);
    if (n == -1) errno = err;  //** The flag changes and logging can change it
    return(ntotal);
}


//***********************************************************************
// tbx_dio_read - Uses O_DIRECT if possible to read data
//    if offset == -1 then command acts like fread
//***********************************************************************

ssize_t tbx_dio_read(FILE *fd, char *buf, ssize_t nbytes, ssize_t offset)
{
    return(_base_read(fd, buf, nbytes, offset, 1));
}

//***********************************************************************
// tbx_normal_read - Does a normal read op
//    if offset == -1 then command acts like fread
//***********************************************************************

ssize_t tbx_normal_read(FILE *fd, char *buf, ssize_t nbytes, ssize_t offset)
{
    return(_base_read(fd, buf, nbytes, offset, 0));
}

//***********************************************************************
// _base_write - Uses either a normal or O_DIRECT if possible op to write data
//    if offset == -1 then command acts like fwrite.  If direct I/O is enabled
//    and the request isn't aligned for it then it's retried without it.
//    Threads can share the file if they use offsets.  The retries on it run
//    1 at a time.
//    On an error with nothing written -1 is returned and errno is set.
//***********************************************************************

ssize_t _base_write(FILE *fd, char *buf, ssize_t nbytes, ssize_t offset, int dio_enable)
{
    ssize_t n, ntotal, nleft;
    int nfd, old_flags, err;

    nfd = fileno(fd);

    ntotal = 0;
    nleft = nbytes;
    err = 0;
    do {
        //** Try and do the I/O with direct I/O
        n = (offset != -1) ? tbx_io_pwrite(nfd, buf + ntotal, nleft, offset + ntotal) : tbx_io_write(nfd, buf + ntotal, nleft);
        err = errno;  //** The lseek() when logging changes it on a pipe
        log_printf(5, "nfd=%d nleft=" SST " got=" SST " ntotal=" SST " lseek=" SST " offset=" SST " errno=%d\n", nfd, nleft, n, ntotal, tbx_io_lseek(nfd, 0L, SEEK_CUR), offset, err);
        if ((n == -1) && (err == EINVAL) && (dio_enable == 1)) {
            DIO_LOCK(nfd);
            old_flags = tbx_io_fcntl(nfd, F_GETFL);
            if ((old_flags != -1) && (old_flags & O_DIRECT)) {  //** It's not aligned so try without Direct I/O
                tbx_io_fcntl(nfd, F_SETFL, old_flags & ~O_DIRECT);

                n = (offset != -1) ? tbx_io_pwrite(nfd, buf + ntotal, nleft, offset + ntotal) : tbx_io_write(nfd, buf + ntotal, nleft);
                err = errno;  //** The lseek() when logging changes it on a pipe
                log_printf(5, "RETRY nfd=%d nleft=" SST " got=" SST " ntotal=" SST " lseek=" SST " offset=" SST " errno=%d\n", nfd, nleft, n, ntotal, tbx_io_lseek(nfd, 0L, SEEK_CUR), offset, err);

                tbx_io_fcntl(nfd, F_SETFL, old_flags);
            }
            DIO_UNLOCK(nfd);
        }

        if (n > 0) {
            ntotal += n;
            nleft -=n;
        }
    } while ((n > 0) && (nleft > 0));

    if (ntotal == 0) ntotal = n;  //** Got an error

    log_printf(5, "END nfd=%d ntotal=" SST "\n", nfd, ntotal);
    if (n == -1) errno = err;  //** The flag changes and logging can change it
    return(ntotal);
}

//***********************************************************************
// tbx_dio_write - Uses O_DIRECT if possible to write data
//    if offset == -1 then command acts like fwrite
//***********************************************************************

ssize_t tbx_dio_write(FILE *fd, char *buf, ssize_t nbytes, ssize_t offset)
{
    return(_base_write(fd, buf, nbytes, offset, 1));
}

//***********************************************************************
// tbx_normal_write - Does a normal write op
//    if offset == -1 then command acts like fwrite
//***********************************************************************

ssize_t tbx_normal_write(FILE *fd, char *buf, ssize_t nbytes, ssize_t offset)
{
    return(_base_write(fd, buf, nbytes, offset, 0));
}
