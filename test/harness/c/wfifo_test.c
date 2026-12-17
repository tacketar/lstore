//** FIFOs through the LD_PRELOAD wrapper: O_NONBLOCK opens, fcntl(F_SETFL) O_NONBLOCK, pread(), pwrite() and lseek() failing
//** with ESPIPE, and a rename while a reader waits for a writer in this process.  usage: wfifo_test PATH [LOCAL_FILE]
//** The wrapper doesn't wrap mkfifo() so the FIFO's made with open(O_CREAT) and S_IFIFO in the mode, which the wrapper
//** passes to LStore
//** A FIFO has no size and nothing to write out, so ftruncate(), fsync() and fdatasync() fail with EINVAL, like Linux, and
//** syncfs() works.  ftruncate() used to say it worked, and the syncs failed with EBADF since the wrapper didn't wrap them.
//** With LOCAL_FILE it also writes through a 2nd handle after the 1st is closed and a local file opened.  With the work
//** queue on (lfs/n_merge) a FIFO's I/O went through the 1st handle's local end, which a reader had opened read only.
//** Once it was closed the number could be reused, so the write landed in LOCAL_FILE.
#ifndef _GNU_SOURCE
#define _GNU_SOURCE   //** build.sh also sets it
#endif
#include <stdio.h>
#include <stdlib.h>
#include <stdarg.h>
#include <string.h>
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
#include <signal.h>
#include <pthread.h>
#include <sys/stat.h>
#include <sys/uio.h>

static int nbad = 0;
static void check(const char *what, int ok, const char *fmt, ...)
{
    va_list ap; char m[256];
    va_start(ap, fmt); vsnprintf(m, sizeof(m), fmt, ap); va_end(ap);
    printf("  %-58s %s  %s\n", what, ok ? "OK   " : "WRONG", m);
    if (!ok) nbad++;
    fflush(stdout);
}
static void hung(int s) { (void)s; printf("HUNG\nRESULT: FAIL (hung)\n"); fflush(stdout); _exit(3); }
static int rfd_t = -1;
static void *reader(void *a) { rfd_t = open((char *)a, O_RDONLY); return(NULL); }

int main(int argc, char **argv)
{
    char p2[4096], b[8]; int fd, r, w, n, m, e, fl; struct stat s; pthread_t th; off_t o; long l; struct iovec v; FILE *fp;
    const char *p = argv[1];

    snprintf(p2, sizeof(p2), "%s2", p);
    unlink(p); unlink(p2);
    fd = open(p, O_RDWR|O_CREAT|O_EXCL, S_IFIFO|0600);
    memset(&s, 0, sizeof(s)); stat(p, &s);
    check("made a FIFO", (fd >= 0) && S_ISFIFO(s.st_mode), "fd=%d mode=%o", fd, s.st_mode);
    if (fd >= 0) close(fd);

    signal(SIGALRM, hung); alarm(60);
    if (argc > 2) {  //** 2 handles that can both read and write so neither waits, and the 2nd doesn't wait on a read
        const char *lp = argv[2];
        int a2, b2, lf;
        unlink(lp);
        a2 = open(p, O_RDWR); b2 = open(p, O_RDWR|O_NONBLOCK);
        if (a2 >= 0) close(a2);
        lf = open(lp, O_RDWR|O_CREAT|O_TRUNC, 0600);
        n = m = -1; memset(b, 0, sizeof(b)); memset(&s, 0, sizeof(s));
        if ((b2 >= 0) && (lf >= 0)) { n = write(b2, "hello", 5); m = read(b2, b, 5); fstat(lf, &s); }
        check("2 handles, close the 1st, open a local file, write the 2nd", (a2 >= 0) && (b2 >= 0) && (lf >= 0) && (n == 5) && (m == 5) && !memcmp(b, "hello", 5) && (s.st_size == 0),
            "handles=%d,%d local=%d write=%d read=%d got=%.5s local has %ld bytes", a2, b2, lf, n, m, b, (long)s.st_size);
        if (lf >= 0) close(lf);
        if (b2 >= 0) close(b2);
        unlink(lp);
    }
    errno = 0; w = open(p, O_WRONLY|O_NONBLOCK);
    check("O_WRONLY|O_NONBLOCK with no reader is ENXIO", (w == -1) && (errno == ENXIO), "fd=%d errno=%d", w, errno);
    if (w >= 0) close(w);
    r = open(p, O_RDONLY|O_NONBLOCK); check("O_RDONLY|O_NONBLOCK doesn't wait for a writer", r >= 0, "fd=%d errno=%d", r, errno);
    w = open(p, O_WRONLY|O_NONBLOCK); check("   then O_WRONLY|O_NONBLOCK opens", w >= 0, "fd=%d errno=%d", w, errno);
    if ((r >= 0) && (w >= 0)) {
        errno = 0; n = read(r, b, 5); check("   reading it empty is EAGAIN", (n == -1) && (errno == EAGAIN), "returned %d errno=%d", n, errno);
        n = write(w, "hello", 5); memset(b, 0, sizeof(b)); m = read(r, b, 5);
        check("   the data gets through", (n == 5) && (m == 5) && !memcmp(b, "hello", 5), "write=%d read=%d got=%.5s", n, m, b);
        fl = fcntl(r, F_GETFL);
        e = fcntl(r, F_SETFL, fl & ~O_NONBLOCK);
        n = write(w, "again", 5); memset(b, 0, sizeof(b)); m = read(r, b, 5);
        check("fcntl(F_SETFL) without O_NONBLOCK then a read", (fl & O_NONBLOCK) && (e == 0) && (n == 5) && (m == 5) && !memcmp(b, "again", 5), "flags=%o setfl=%d errno=%d write=%d read=%d", fl, e, errno, n, m);
        e = fcntl(r, F_SETFL, fl | O_NONBLOCK); errno = 0; n = read(r, b, 5);
        check("   with it again, reading it empty is EAGAIN", (e == 0) && (n == -1) && (errno == EAGAIN), "setfl=%d read=%d errno=%d", e, n, errno);

        //** A FIFO has no position so these are ESPIPE, like a pipe.  It has data so a read that gets through doesn't wait
        n = write(w, "hello", 5);
        errno = 0; m = pread(r, b, 5, 0); e = errno;
        check("pread() is ESPIPE", (n == 5) && (m == -1) && (e == ESPIPE), "write=%d pread=%d errno=%d", n, m, e);
        errno = 0; m = pwrite(w, "XXXXX", 5, 0); e = errno;
        check("pwrite() is ESPIPE", (m == -1) && (e == ESPIPE), "returned %d errno=%d", m, e);
        v.iov_base = b; v.iov_len = 5; errno = 0; m = preadv(r, &v, 1, 0); e = errno;
        check("preadv() is ESPIPE", (m == -1) && (e == ESPIPE), "returned %d errno=%d", m, e);
        errno = 0; o = lseek(r, 0, SEEK_CUR); e = errno;
        check("lseek() is ESPIPE", (o == -1) && (e == ESPIPE), "returned %ld errno=%d", (long)o, e);
        memset(b, 0, sizeof(b)); m = read(r, b, 5);
        check("   read() gets the data", (m == 5) && !memcmp(b, "hello", 5), "read=%d got=%.5s", m, b);
    }
    if (w >= 0) close(w);
    if (r >= 0) close(r);

    fp = fopen(p, "r+");   //** O_RDWR doesn't wait for the other end
    l = -2; e = 0;
    if (fp) { errno = 0; l = ftell(fp); e = errno; fclose(fp); }
    check("ftell() on a stream is ESPIPE", fp && (l == -1) && (e == ESPIPE), "fopen=%d ftell=%ld errno=%d", fp ? 1 : 0, l, e);

    w = open(p, O_RDWR|O_TRUNC);   //** O_TRUNC is ignored
    check("O_RDWR|O_TRUNC opens it", w >= 0, "fd=%d errno=%d", w, errno);
    if (w >= 0) {
        errno = 0; m = ftruncate(w, 0); e = errno;
        check("   ftruncate() is EINVAL", (m == -1) && (e == EINVAL), "returned %d errno=%d", m, e);
        errno = 0; m = fsync(w); e = errno;
        check("   fsync() is EINVAL", (m == -1) && (e == EINVAL), "returned %d errno=%d", m, e);
        errno = 0; m = fdatasync(w); e = errno;
        check("   fdatasync() is EINVAL", (m == -1) && (e == EINVAL), "returned %d errno=%d", m, e);
        errno = 0; m = syncfs(w); e = errno;
        check("   syncfs() works", m == 0, "returned %d errno=%d", m, e);
        n = write(w, "hello", 5); memset(b, 0, sizeof(b)); m = read(w, b, 5);
        check("   the data still gets through", (n == 5) && (m == 5) && !memcmp(b, "hello", 5), "write=%d read=%d got=%.5s", n, m, b);
        close(w);
    }

    rfd_t = -1; pthread_create(&th, NULL, reader, (void *)p);
    usleep(500000);  //** So the reader's waiting for a writer
    e = rename(p, p2); check("rename it while a reader waits", e == 0, "returned %d errno=%d", e, errno);
    w = open(p2, O_WRONLY);
    pthread_join(th, NULL);
    n = m = -1; memset(b, 0, sizeof(b));
    if ((w >= 0) && (rfd_t >= 0)) { n = write(w, "hello", 5); m = read(rfd_t, b, 5); }
    check("   a writer opens the new name and the data gets through", (w >= 0) && (rfd_t >= 0) && (n == 5) && (m == 5) && !memcmp(b, "hello", 5), "writer=%d reader=%d write=%d read=%d", w, rfd_t, n, m);
    if (w >= 0) close(w);
    if (rfd_t >= 0) close(rfd_t);
    alarm(0);

    unlink(p); unlink(p2);
    check("removed", (stat(p, &s) == -1) && (stat(p2, &s) == -1), "");
    printf("RESULT: %s (%d wrong)\n", nbad ? "FAIL" : "PASS", nbad);
    return(nbad ? 1 : 0);
}
