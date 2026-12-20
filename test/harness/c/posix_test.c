//** Plain POSIX checks for O_TRUNC on an open file, O_APPEND via fcntl, failed writes, lseek from the end, edge cases
//** (negative sizes and offsets, 0 byte writes, opening without O_CREAT, O_RDONLY|O_CREAT|O_EXCL), and the file position
//** (pread() and pwrite() leave it alone, threads sharing a descriptor, counts too big for a ssize_t).
//** Runs on a local disk, FUSE, or with the LD_PRELOAD wrapper.   usage: posix_test FILE trunc|append|readonly|seekend|edges|position|xattr|links
//** links takes a 3rd option, hl, for high-level FUSE.  Each name has its own inode number there and libfuse hides an open file
//** that's being renamed over before it does the rename, so that case is skipped
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <sys/xattr.h>
static int nfail = 0, n = 0;
static const char *f;
static void check(const char *what, int ok, long got, long want) { n++; if (!ok) nfail++; printf("  %s %s got=%ld want=%ld\n", ok ? "ok   " : "WRONG", what, got, want); }
//** Not all of the ways to get the size work with the wrapper, so just read it
static long fsize(int fd) { static char b[1<<20]; long tot = 0, k; while ((k = pread(fd, b, sizeof(b), tot)) > 0) tot += k; return((k < 0) ? -1 : tot); }
static void fill(long sz) { char *b = malloc(sz+1); int fd; memset(b, 'A', sz); unlink(f); fd = open(f, O_CREAT|O_RDWR, 0644); if (fd < 0) { perror("open"); exit(1); } if (write(fd, b, sz) != sz) perror("fill"); close(fd); free(b); }
//** The size after reopening and how many bytes aren't the given letter
static long contents(char c, long *bad) { char b[65536]; long tot = 0, i, k; int fd = open(f, O_RDONLY); *bad = 0; while ((k = read(fd, b, sizeof(b))) > 0) { for (i=0; i<k; i++) if (b[i] != c) (*bad)++; tot += k; } close(fd); return(tot); }
static void check_file(const char *what, char c, long want) { long bad, sz = contents(c, &bad); char w[256]; snprintf(w, sizeof(w), "%s: size", what); check(w, sz == want, sz, want); snprintf(w, sizeof(w), "%s: bytes that aren't '%c'", what, c); check(w, bad == 0, bad, 0); }

static void trunc_open(long sz, int hold_flags, const char *hname)
{
    char w[256], b[100]; int h, fd; FILE *fp;
    snprintf(w, sizeof(w), "O_TRUNC, %ld bytes, held open %s", sz, hname);
    fill(sz); h = open(f, hold_flags); fd = open(f, O_WRONLY|O_TRUNC); check(w, fsize(h) == 0, fsize(h), 0);
    memset(b, 'N', 100); check("   write after", write(fd, b, 100) == 100, 0, 0); close(fd); close(h); check_file("   contents", 'N', 100);
    snprintf(w, sizeof(w), "fopen(w), %ld bytes, held open %s", sz, hname);
    fill(sz); h = open(f, hold_flags); fp = fopen(f, "w"); check(w, fsize(h) == 0, fsize(h), 0); fwrite(b, 1, 100, fp); fclose(fp); close(h); check_file("   contents", 'N', 100);
    fill(sz); h = open(f, hold_flags); fd = open(f, O_RDWR); check("   open without O_TRUNC leaves it alone", fsize(h) == sz, fsize(h), sz); close(fd); close(h); check_file("   contents", 'A', sz);
}
static void append_fcntl(long sz)
{
    char b[100]; int fd, fd2, fl; long bad; struct iovec v[2];
    memset(b, 'A', 100); printf(" O_APPEND via fcntl, %ld byte file\n", sz);
    fill(sz); fd = open(f, O_RDWR); fl = fcntl(fd, F_GETFL); check("   O_APPEND starts off", !(fl & O_APPEND), fl & O_APPEND, 0);
    check("   F_SETFL", fcntl(fd, F_SETFL, fl | O_APPEND) == 0, 0, 0); check("   F_GETFL shows it", (fcntl(fd, F_GETFL) & O_APPEND) != 0, fcntl(fd, F_GETFL) & O_APPEND, O_APPEND);
    lseek(fd, 0, SEEK_SET); if (write(fd, b, 100) != 100) perror("write"); check("   write goes at the end", fsize(fd) == sz+100, fsize(fd), sz+100);
    v[0].iov_base = b; v[0].iov_len = 40; v[1].iov_base = b+40; v[1].iov_len = 60; lseek(fd, 0, SEEK_SET); if (writev(fd, v, 2) != 100) perror("writev"); check("   writev goes at the end", fsize(fd) == sz+200, fsize(fd), sz+200);
    fd2 = dup(fd); lseek(fd2, 0, SEEK_SET); if (write(fd2, b, 100) != 100) perror("write"); check("   and with a dup", fsize(fd) == sz+300, fsize(fd), sz+300); close(fd2);
    fcntl(fd, F_SETFL, fl); lseek(fd, 0, SEEK_SET); memset(b, 'B', 100); if (write(fd, b, 100) != 100) perror("write"); check("   turned off, size stays the same", fsize(fd) == sz+300, fsize(fd), sz+300);
    close(fd); contents('A', &bad); check("   and just the 100 bytes at the start changed", bad == 100, bad, 100);
    fill(sz); fd = open(f, O_RDWR|O_APPEND); fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) & ~O_APPEND); lseek(fd, 0, SEEK_SET); if (write(fd, b, 100) != 100) perror("write"); check("   opened with O_APPEND then turned off", fsize(fd) == sz, fsize(fd), sz); close(fd);
    unlink(f); fd = open("/dev/null", O_RDWR); check("   fcntl on a file that isn't ours", fcntl(fd, F_SETFL, O_APPEND) == 0, 0, 0); close(fd);
}
static void seek_end(long sz)
{
    char b[100], c[2] = { 0, 0 }; int fd; long p, bad;
    memset(b, 'B', 100); printf(" lseek from the end, %ld byte file\n", sz);
    fill(sz); fd = open(f, O_RDWR);
    p = lseek(fd, 0, SEEK_END); check("   lseek(0, SEEK_END) is the size", p == sz, p, sz);
    if (write(fd, b, 100) != 100) perror("write");
    p = lseek(fd, 0, SEEK_CUR); check("   position after writing there", p == sz+100, p, sz+100);
    p = lseek(fd, -50, SEEK_END); check("   lseek(-50, SEEK_END) counts what was just written", p == sz+50, p, sz+50);
    if (write(fd, b, 10) != 10) perror("write");
    p = lseek(fd, 20, SEEK_END); check("   lseek(20, SEEK_END) goes past the end", p == sz+120, p, sz+120);
    if (pread(fd, c, 1, 0) != 1) c[0] = 0; check("   first byte is still 'A'", c[0] == 'A', c[0], 'A');
    close(fd); p = contents('A', &bad); check("   size", p == sz+100, p, sz+100); check("   bytes that aren't 'A'", bad == 100, bad, 100);
}
//** Negative sizes and offsets fail with EINVAL, a write of 0 bytes changes nothing, opening without O_CREAT doesn't make the
//** file, O_RDONLY|O_CREAT|O_EXCL fails if it's there, and reading or writing a descriptor that isn't open for it is
//** EBADF.  The negative truncates are only done to a small file.  On a library without the fix a big one would send a
//** negative truncate to the depots.
#define ERRNO(what, call, want_e) do { errno = 0; long _r = (call); int _e = errno; check(what, (_r == -1) && (_e == (want_e)), (_r == -1) ? -_e : _r, -(want_e)); } while (0)
static int missing(const char *p) { int fd = open(p, O_RDONLY); if (fd >= 0) { close(fd); return(0); } return(errno == ENOENT); }
static void edges()
{
    char b[100], m[4096]; int fd, i; long r, sz[] = { 5000, 3000000 }; FILE *fp; struct iovec v[1] = { { b, 10 } }, v0[1] = { { b, 0 } };
    memset(b, 'B', sizeof(b)); snprintf(m, sizeof(m), "%s.missing", f);

    for (i=0; i<2; i++) {
        printf(" %ld byte file\n", sz[i]);
        fill(sz[i]); fd = open(f, O_RDWR);
        if (sz[i] < 1000000) { ERRNO("   ftruncate(-1) is EINVAL", ftruncate(fd, -1), EINVAL); check("      size", fsize(fd) == sz[i], fsize(fd), sz[i]); }
        ERRNO("   pwrite() at -5 is EINVAL", pwrite(fd, b, 10, -5), EINVAL);
        ERRNO("   pread() at -5 is EINVAL", pread(fd, b, 10, -5), EINVAL);
        ERRNO("   pwritev() at -5 is EINVAL", pwritev(fd, v, 1, -5), EINVAL);
        ERRNO("   preadv() at -5 is EINVAL", preadv(fd, v, 1, -5), EINVAL);
        ERRNO("   pwritev2() at -5 is EINVAL", pwritev2(fd, v, 1, -5, 0), EINVAL);
        lseek(fd, sz[i] + 500, SEEK_SET);
        r = write(fd, b, 0); check("   write() of 0 bytes past the end returns 0", r == 0, (r == -1) ? -errno : r, 0);
        r = pwrite(fd, b, 0, sz[i] + 1000); check("   pwrite() of 0 bytes past the end returns 0", r == 0, (r == -1) ? -errno : r, 0);
        r = writev(fd, v0, 1); check("   writev() of 0 bytes returns 0", r == 0, (r == -1) ? -errno : r, 0);
        check("      size", fsize(fd) == sz[i], fsize(fd), sz[i]);
        close(fd);
        check_file("   after closing", 'A', sz[i]);
    }
    fill(5000); ERRNO("truncate(path, -1) is EINVAL", truncate(f, -1), EINVAL); check_file("   after it", 'A', 5000);

    printf(" opening a file that isn't there\n");
    unlink(m);
    ERRNO("   open(O_WRONLY) is ENOENT", open(m, O_WRONLY), ENOENT); check("      not made", missing(m), missing(m), 1); unlink(m);
    ERRNO("   open(O_RDWR) is ENOENT", open(m, O_RDWR), ENOENT); check("      not made", missing(m), missing(m), 1); unlink(m);
    ERRNO("   open(O_WRONLY|O_EXCL) is ENOENT", open(m, O_WRONLY|O_EXCL), ENOENT); check("      not made", missing(m), missing(m), 1); unlink(m);
    errno = 0; fp = fopen(m, "r+"); check("   fopen(r+) is ENOENT", (fp == NULL) && (errno == ENOENT), fp ? 0 : -errno, -ENOENT); if (fp) fclose(fp);
    check("      not made", missing(m), missing(m), 1); unlink(m);
    ERRNO("   truncate(10) is ENOENT", truncate(m, 10), ENOENT); check("      not made", missing(m), missing(m), 1); unlink(m);

    printf(" O_RDONLY|O_CREAT|O_EXCL\n");
    fill(5000); ERRNO("   on a file that's there is EEXIST", open(f, O_RDONLY|O_CREAT|O_EXCL, 0644), EEXIST);
    fd = open(m, O_RDONLY|O_CREAT|O_EXCL, 0644); check("   on one that isn't makes it", (fd >= 0) && !missing(m), (fd < 0) ? -errno : 0, 0);
    if (fd >= 0) close(fd);
    unlink(m);

    //** The wrapper let an O_WRONLY descriptor read, and gave EINVAL for writes to an O_RDONLY one
    printf(" reads and writes on a descriptor that isn't open for them\n");
    fill(5000); fd = open(f, O_WRONLY);
    ERRNO("   read() on O_WRONLY is EBADF", read(fd, b, 10), EBADF);
    ERRNO("   pread() on O_WRONLY is EBADF", pread(fd, b, 10, 0), EBADF);
    ERRNO("   readv() on O_WRONLY is EBADF", readv(fd, v, 1), EBADF);
    ERRNO("   preadv() on O_WRONLY is EBADF", preadv(fd, v, 1, 0), EBADF);
    close(fd);
    fd = open(f, O_RDONLY);
    ERRNO("   write() on O_RDONLY is EBADF", write(fd, b, 10), EBADF);
    ERRNO("   pwrite() on O_RDONLY is EBADF", pwrite(fd, b, 10, 0), EBADF);
    ERRNO("   writev() on O_RDONLY is EBADF", writev(fd, v, 1), EBADF);
    ERRNO("   pwritev() on O_RDONLY is EBADF", pwritev(fd, v, 1, 0), EBADF);
    ERRNO("   write() of 0 bytes on O_RDONLY is EBADF", write(fd, b, 0), EBADF);
    ERRNO("   ftruncate() on O_RDONLY is EINVAL", ftruncate(fd, 10), EINVAL);
    close(fd);
    fd = open(f, O_WRONLY);
    ERRNO("   read() of 0 bytes on O_WRONLY is EBADF", read(fd, b, 0), EBADF);
    close(fd);
    check_file("   after them", 'A', 5000);
}

//** Threads opening the same missing file with O_CREAT at once.  Without O_EXCL every open works, even though only one
//** of them makes it.  With O_EXCL exactly one works and the rest get EEXIST.
#define CR_T 8
static pthread_barrier_t cr_bar;
static int cr_flags, cr_errno[CR_T];
static void *cr_open(void *a) { long me = (long)a; int fd; pthread_barrier_wait(&cr_bar); fd = open(f, cr_flags, 0644); cr_errno[me] = (fd < 0) ? errno : 0; if (fd >= 0) close(fd); return(NULL); }
static void creat_race(int rounds)
{
    struct { const char *what; int flags, want; } c[] = {
        { "O_WRONLY|O_CREAT", O_WRONLY|O_CREAT, CR_T }, { "O_RDWR|O_CREAT|O_TRUNC", O_RDWR|O_CREAT|O_TRUNC, CR_T },
        { "O_WRONLY|O_CREAT|O_EXCL", O_WRONLY|O_CREAT|O_EXCL, 1 } };
    pthread_t th[CR_T]; long i, k, r, nok, nbad, other; char w[256];

    for (i=0; i<(long)(sizeof(c)/sizeof(c[0])); i++) {
        cr_flags = c[i].flags; nbad = other = 0;
        for (r=0; r<rounds; r++) {
            unlink(f); pthread_barrier_init(&cr_bar, NULL, CR_T);
            for (k=0; k<CR_T; k++) pthread_create(&th[k], NULL, cr_open, (void *)k);
            for (k=0; k<CR_T; k++) pthread_join(th[k], NULL);
            pthread_barrier_destroy(&cr_bar);
            for (nok=0, k=0; k<CR_T; k++) { if (cr_errno[k] == 0) { nok++; } else if (cr_errno[k] != EEXIST) { other++; } }
            if (nok != c[i].want) nbad++;
        }
        snprintf(w, sizeof(w), "%d threads opening a missing file with %s at once: rounds where %d didn't work", CR_T, c[i].what, c[i].want);
        check(w, nbad == 0, nbad, 0);
        snprintf(w, sizeof(w), "   errors other than EEXIST"); check(w, other == 0, other, 0);
    }
}

//** The file position, like Linux.  pread(), pwrite() and the vector calls with an offset leave it alone, even on an
//** O_APPEND descriptor where pwrite() still appends.  A write that fails leaves it alone, as do counts too big for a
//** ssize_t, which fail like they do on Linux: EFAULT for read(), pread() and an iovec total, EINVAL for one iov_len.
//** A negative iovec count is EINVAL too.
//** Threads sharing a descriptor each get their own range, so all of their writes land and no read gets the same data
//** as another.  Each record says which thread wrote it and its number, so each one has to be there exactly once.
#define PT_N 1000
#define PT_LEN 100
static int pt_fd;
static long pt_seen[2][PT_N], pt_bad[2];
static void pt_record(char *r, long t, long i) { memset(r, 'a'+t, PT_LEN); snprintf(r, 16, "%ld %04ld", t, i); r[strlen(r)] = 'a'+t; r[PT_LEN-1] = '\n'; }
//** Counts a record in pt_seen[the thread that wrote it][its number].  Returns 0 if it isn't one
static int pt_count(const char *r) { long t, i; if ((r[PT_LEN-1] != '\n') || (sscanf(r, "%ld %ld", &t, &i) != 2) || (t < 0) || (t > 1) || (i < 0) || (i >= PT_N)) return(0); pt_seen[t][i]++; return(1); }
static void *pt_writer(void *a) { long t = (long)a, i; char r[PT_LEN]; for (i=0; i<PT_N; i++) { pt_record(r, t, i); if (write(pt_fd, r, PT_LEN) != PT_LEN) pt_bad[t]++; } return(NULL); }
static void *pt_reader(void *a) { long t = (long)a, k; char r[PT_LEN]; while ((k = read(pt_fd, r, PT_LEN)) > 0) if ((k != PT_LEN) || !pt_count(r)) pt_bad[t]++; if (k < 0) pt_bad[t]++; return(NULL); }
static void position(long sz)
{
    char b[100], c[16], *all; int fd; long p, r, t, i, wrong, total = 2*PT_N*PT_LEN; pthread_t th[2];
    struct iovec v[2] = { { b, 40 }, { b+40, 60 } }, vbig[2];
    volatile size_t big = SIZE_MAX, too_big = (size_t)SSIZE_MAX + 1;  //** volatile so the compiler doesn't see the buffer's too small
    volatile int neg = -1;  //** A negative iovec count

    memset(b, 'B', sizeof(b)); printf(" %ld byte file\n", sz);
    #define POS(what, call, want_r, want_p) do { r = (call); p = lseek(fd, 0, SEEK_CUR); check(what, (r == (want_r)) && (p == (want_p)), (r == (want_r)) ? p : -1000-r, want_p); } while (0)
    fill(sz); fd = open(f, O_RDWR); lseek(fd, 10, SEEK_SET);
    POS("   pwrite() leaves the position alone", pwrite(fd, b, 3, sz+100), 3, 10);
    POS("   pread()", pread(fd, c, 5, 2), 5, 10);
    POS("   pwritev()", pwritev(fd, v, 2, 20), 100, 10);
    POS("   preadv()", preadv(fd, v, 2, 30), 100, 10);
    POS("   pwritev2() at an offset", pwritev2(fd, v, 2, 40, 0), 100, 10);
    POS("   preadv2() at an offset", preadv2(fd, v, 2, 50, 0), 100, 10);
    POS("   preadv2() at -1 uses the position and moves it", preadv2(fd, v, 2, -1, 0), 100, 110);
    POS("   read() moves it", read(fd, c, 5), 5, 115);
    POS("   write() moves it", write(fd, b, 5), 5, 120);
    close(fd);

    memset(b, 'B', sizeof(b)); fill(sz); fd = open(f, O_WRONLY|O_APPEND);  //** The reads above changed b
    POS("   write() on O_APPEND moves it to the end", write(fd, b, 100), 100, sz+100);
    POS("   pwrite() on O_APPEND appends but leaves it alone", pwrite(fd, b, 100, 0), 100, sz+100);
    close(fd); p = contents('A', &r); check("      size", p == sz+200, p, sz+200); check("      bytes that aren't 'A'", r == 200, r, 200);

    fill(sz); fd = open(f, O_RDONLY); lseek(fd, 10, SEEK_SET);
    POS("   a write() that fails leaves it alone", write(fd, b, 10), -1, 10);
    ERRNO("   read() of SIZE_MAX bytes is EFAULT", read(fd, b, big), EFAULT);
    ERRNO("   pread() of SSIZE_MAX+1 bytes is EFAULT", pread(fd, b, too_big, 0), EFAULT);
    vbig[0].iov_base = b; vbig[0].iov_len = too_big;
    ERRNO("   readv() with an iov_len of SSIZE_MAX+1 is EINVAL", readv(fd, vbig, 1), EINVAL);
    vbig[0].iov_len = SSIZE_MAX; vbig[1].iov_base = b; vbig[1].iov_len = 10;
    ERRNO("   readv() of SSIZE_MAX and 10 bytes is EFAULT", readv(fd, vbig, 2), EFAULT);
    ERRNO("   readv() with a count of -1 is EINVAL", readv(fd, v, neg), EINVAL);
    ERRNO("   preadv() with a count of -1 is EINVAL", preadv(fd, v, neg, 0), EINVAL);
    p = lseek(fd, 0, SEEK_CUR); check("      and they leave the position alone", p == 10, p, 10);
    close(fd); check_file("   contents", 'A', sz);

    fd = open(f, O_RDWR); lseek(fd, 10, SEEK_SET);  //** The wrapper did these as 0 bytes and returned 0
    ERRNO("   writev() with a count of -1 is EINVAL", writev(fd, v, neg), EINVAL);
    ERRNO("   pwritev() with a count of -1 is EINVAL", pwritev(fd, v, neg, 0), EINVAL);
    p = lseek(fd, 0, SEEK_CUR); check("      and they leave the position alone", p == 10, p, 10);
    close(fd); check_file("   contents", 'A', sz);

    //** A read or write ending past the biggest offset is EINVAL.  The wrapper said a write was done when nothing was, and
    //** the position went negative.  Only on the small file, so a wrapper without the fix keeps its data in the metadata.
    if (sz < 1000000) {
        volatile off_t far = INT64_MAX - 5;
        fd = open(f, O_RDWR); lseek(fd, 10, SEEK_SET);
        ERRNO("   pwrite() of 10 bytes at INT64_MAX-5 is EINVAL", pwrite(fd, b, 10, far), EINVAL);
        ERRNO("   pread()", pread(fd, c, 10, far), EINVAL);
        ERRNO("   pwritev()", pwritev(fd, v, 2, far), EINVAL);
        ERRNO("   preadv()", preadv(fd, v, 2, far), EINVAL);
        p = lseek(fd, 0, SEEK_CUR); check("      and they leave the position alone", p == 10, p, 10);
        if (lseek(fd, far, SEEK_SET) == far) {  //** A local file system's limit can be lower.  ext4's is 16T
            ERRNO("   write() of 10 bytes at a position of INT64_MAX-5 is EINVAL", write(fd, b, 10), EINVAL);
            ERRNO("   read()", read(fd, c, 10), EINVAL);
            p = lseek(fd, 0, SEEK_CUR); check("      and they leave the position alone", p == far, p, far);
        }
        close(fd); check_file("   contents", 'A', sz);
    }

    fill(sz); memset(pt_seen, 0, sizeof(pt_seen)); memset(pt_bad, 0, sizeof(pt_bad));
    pt_fd = open(f, O_RDWR); lseek(pt_fd, sz, SEEK_SET);
    for (t=0; t<2; t++) pthread_create(&th[t], NULL, pt_writer, (void *)t);
    for (t=0; t<2; t++) pthread_join(th[t], NULL);
    p = lseek(pt_fd, 0, SEEK_CUR); close(pt_fd);
    check("   2 threads writing through one descriptor: failed writes", pt_bad[0] + pt_bad[1] == 0, pt_bad[0] + pt_bad[1], 0);
    check("      position", p == sz+total, p, sz+total);
    all = malloc(total); fd = open(f, O_RDONLY); r = 0; while ((r < total) && ((p = pread(fd, all+r, total-r, sz+r)) > 0)) r += p;
    for (i=0, wrong=0; i+PT_LEN<=r; i+=PT_LEN) if (!pt_count(all+i)) wrong++;
    p = fsize(fd); close(fd); free(all);
    check("      size", p == sz+total, p, sz+total);
    check("      pieces that aren't a record", wrong == 0, wrong, 0);
    for (t=0, wrong=0; t<2; t++) for (i=0; i<PT_N; i++) if (pt_seen[t][i] != 1) wrong++;
    check("      records that aren't there exactly once", wrong == 0, wrong, 0);

    memset(pt_seen, 0, sizeof(pt_seen)); memset(pt_bad, 0, sizeof(pt_bad));
    pt_fd = open(f, O_RDONLY); lseek(pt_fd, sz, SEEK_SET);
    for (t=0; t<2; t++) pthread_create(&th[t], NULL, pt_reader, (void *)t);
    for (t=0; t<2; t++) pthread_join(th[t], NULL);
    p = lseek(pt_fd, 0, SEEK_CUR); close(pt_fd);
    check("   2 threads reading through one descriptor: bad reads", pt_bad[0] + pt_bad[1] == 0, pt_bad[0] + pt_bad[1], 0);
    check("      position", p == sz+total, p, sz+total);
    for (t=0, wrong=0; t<2; t++) for (i=0; i<PT_N; i++) if (pt_seen[t][i] != 1) wrong++;
    check("      records read more than once or not at all", wrong == 0, wrong, 0);
}

//** An attribute, or the list of them, that doesn't fit in the buffer is ERANGE.  It used to be cut short, and a list that
//** just fit wasn't copied at all
static int in_list(const char *l, long n, const char *name) { long i; for (i=0; i<n; i += strlen(l+i)+1) if (!strcmp(l+i, name)) return(1); return(0); }
static void xattrs()
{
    static char v[3000], b[70000]; int i, fd, sz[] = { 8, 128, 2999 }; long r, want; char w[100]; const char *a = "user.pt_big", *a2 = "user.pt_2nd";
    for (i=0; i<(int)sizeof(v); i++) v[i] = 'a' + i%26;
    fill(10); r = setxattr(f, a, v, sizeof(v), 0); check("set a 3000 byte attribute", r == 0, r, 0); setxattr(f, a2, "x", 1, 0); fd = open(f, O_RDWR);
    r = getxattr(f, a, NULL, 0); check("its size", r == 3000, r, 3000);
    #define TOO_SMALL(call, name) memset(b, 0, sizeof(b)); errno = 0; r = (call); snprintf(w, sizeof(w), "%s with a %d byte buffer is ERANGE", name, sz[i]); check(w, (r == -1) && (errno == ERANGE), (r == -1) ? errno : r, ERANGE)
    for (i=0; i<3; i++) { TOO_SMALL(getxattr(f, a, b, sz[i]), "   getxattr()"); TOO_SMALL(lgetxattr(f, a, b, sz[i]), "   lgetxattr()"); TOO_SMALL(fgetxattr(fd, a, b, sz[i]), "   fgetxattr()"); }
    memset(b, 0, sizeof(b)); r = getxattr(f, a, b, 3000); check("   one that just fits", (r == 3000) && !memcmp(b, v, 3000) && (b[3000] == 0), r, 3000);
    memset(b, 0, sizeof(b)); r = fgetxattr(fd, a, b, 65536); check("   a bigger one", (r == 3000) && !memcmp(b, v, 3000), r, 3000);
    memset(b, 0, sizeof(b)); r = getxattr(f, a2, b, 1); check("   1 byte in a 1 byte buffer", (r == 1) && (b[0] == 'x'), r, 1);
    errno = 0; r = getxattr(f, "user.pt_none", b, 8); check("   a missing one is ENODATA", (r == -1) && (errno == ENODATA), errno, ENODATA);
    want = listxattr(f, NULL, 0); check("the list's size is at least", want >= 24, want, 24); if (want < 24) want = 24;
    memset(b, 0, sizeof(b)); r = listxattr(f, b, want); check("   a buffer that just fits has both", (r == want) && in_list(b, r, a) && in_list(b, r, a2), r, want);
    memset(b, 0, sizeof(b)); r = flistxattr(fd, b, 65536); check("   and a bigger one", (r == want) && in_list(b, r, a) && in_list(b, r, a2), r, want);
    errno = 0; r = listxattr(f, b, want-1); check("   1 byte less is ERANGE", (r == -1) && (errno == ERANGE), (r == -1) ? errno : r, ERANGE);
    errno = 0; r = flistxattr(fd, b, 1); check("   and so's 1 byte", (r == -1) && (errno == ERANGE), (r == -1) ? errno : r, ERANGE);
    close(fd);
}

//** stat() of a symlink is what it points to, lstat() is the link, and stat() of a broken one fails.  Then renaming a hard
//** link over another name of the same file, which does nothing
static void links(int hl)
{
    static char p[7][5000]; const char *e[] = { ".link", ".link2", ".dir", ".dlink", ".broken", ".hard", ".other" }; struct stat t, s; int i, fd, h; long r;
    for (i=0; i<7; i++) { snprintf(p[i], sizeof(p[i]), "%s%s", f, e[i]); unlink(p[i]); rmdir(p[i]); }
    fill(5000); check("make the directory", mkdir(p[2], 0755) == 0, errno, 0); sleep(2);  //** So the links have other times
    check("make the links", (symlink(f, p[0]) == 0) && (symlink(p[0], p[1]) == 0) && (symlink(p[2], p[3]) == 0) && (symlink(p[6], p[4]) == 0), errno, 0);
    r = stat(f, &t); check("stat() of the file", (r == 0) && S_ISREG(t.st_mode) && (t.st_size == 5000), t.st_size, 5000);
    #define SAME(what, call) memset(&s, 0, sizeof(s)); r = (call); check(what, r == 0, r, 0); check("   type and permissions", s.st_mode == t.st_mode, s.st_mode, t.st_mode); \
        check("   size", s.st_size == t.st_size, s.st_size, t.st_size); check("   inode", s.st_ino == t.st_ino, s.st_ino, t.st_ino); check("   links", s.st_nlink == t.st_nlink, s.st_nlink, t.st_nlink); \
        check("   modify time", s.st_mtime == t.st_mtime, s.st_mtime, t.st_mtime)
    SAME("stat() of a link to the file", stat(p[0], &s)); SAME("fstatat() of it", fstatat(AT_FDCWD, p[0], &s, 0)); SAME("stat() of a link to the link", stat(p[1], &s));
    r = stat(p[2], &t); check("stat() of the directory", (r == 0) && S_ISDIR(t.st_mode), t.st_mode, S_IFDIR); SAME("stat() of a link to the directory", stat(p[3], &s));
    for (i=0; i<5; i++) if (i != 2) { memset(&s, 0, sizeof(s)); r = lstat(p[i], &s); check("lstat() of a link is the link", (r == 0) && S_ISLNK(s.st_mode), s.st_mode, S_IFLNK); }
    r = fstatat(AT_FDCWD, p[0], &s, AT_SYMLINK_NOFOLLOW); check("fstatat() with AT_SYMLINK_NOFOLLOW too", (r == 0) && S_ISLNK(s.st_mode), s.st_mode, S_IFLNK);
    errno = 0; r = stat(p[4], &s); check("stat() of a broken link is ENOENT", (r == -1) && (errno == ENOENT), (r == -1) ? errno : r, ENOENT);

    ERRNO("symlink() over a file", symlink(p[2], f), EEXIST); ERRNO("link() of a missing file", link(p[6], p[5]), ENOENT);
    check("make a hard link", link(f, p[5]) == 0, errno, 0); ERRNO("link() over a name that's there", link(f, p[5]), EEXIST); ERRNO("   and itself", link(f, f), EEXIST);
    { static char nd[5100]; snprintf(nd, sizeof(nd), "%s.nodir/a", f); ERRNO("link() into a missing directory", link(f, nd), ENOENT); ERRNO("symlink() into a missing directory", symlink(f, nd), ENOENT); } r = stat(p[5], &t); check("   it has 2 links", t.st_nlink == 2, t.st_nlink, 2); r = stat(f, &t); SAME("stat() of a link to the hard linked file", stat(p[0], &s));
    for (h=0; h<(hl ? 1 : 2); h++) {
        fd = (h) ? open(p[5], O_RDWR) : -1;
        r = rename(f, p[5]); check(h ? "rename over its other name, which is open" : "rename over its other name", r == 0, r, 0);
        r = lstat(f, &s); check("   the 1st name is there", (r == 0) && (s.st_nlink == 2), (r == 0) ? (long)s.st_nlink : -1, 2); r = lstat(p[5], &s); check("   so is the 2nd", (r == 0) && (s.st_nlink == 2), (r == 0) ? (long)s.st_nlink : -1, 2);
        if (fd >= 0) { check("   and it's still the same open file", fsize(fd) == 5000, fsize(fd), 5000); close(fd); }
        check_file("   contents", 'A', 5000);
    }
    fd = open(p[6], O_CREAT|O_WRONLY, 0644); r = write(fd, "other", 5); close(fd); r = rename(p[5], p[6]); check("rename a hard link over another file", r == 0, r, 0);
    r = lstat(p[5], &s); check("   the old name is gone", r == -1, r, -1); r = stat(p[6], &s); check("   and it's the file", (r == 0) && (s.st_size == 5000) && (s.st_nlink == 2), s.st_size, 5000);
    check("   stat() of the link that was broken works now", (stat(p[4], &s) == 0) && (s.st_size == 5000), s.st_size, 5000);

    //** Renaming onto itself.  .dir/self and .dlink/self are the same file
    static char a[2][5100]; snprintf(a[0], sizeof(a[0]), "%s/self", p[2]); snprintf(a[1], sizeof(a[1]), "%s/self", p[3]);
    r = rename(f, f); check("rename to the same name", r == 0, (r == 0) ? 0 : errno, 0); check_file("   contents", 'A', 5000);
    r = rename(f, a[0]); check("move it into the directory", r == 0, r, 0); r = rename(a[0], a[1]); check("rename to itself through the symlinked directory", r == 0, (r == 0) ? 0 : errno, 0);
    r = rename(a[1], a[0]); check("   and back", r == 0, (r == 0) ? 0 : errno, 0); r = rename(a[0], f); check("move it back out", r == 0, (r == 0) ? 0 : errno, 0); check_file("   contents", 'A', 5000);
    for (i=0; i<7; i++) { if (i == 2) rmdir(p[i]); else unlink(p[i]); }
}

int main(int argc, char **argv)
{
    char b[100] = { 0 }; int fd; long r; struct iovec v[2] = { { b, 50 }, { b+50, 50 } };
    f = argv[1]; setvbuf(stdout, NULL, _IOLBF, 0);
    if (!strcmp(argv[2], "trunc")) { long sz[] = { 5000, 3000000 }; for (int i=0; i<2; i++) { trunc_open(sz[i], O_RDONLY, "r"); trunc_open(sz[i], O_RDWR, "rw"); } }
    if (!strcmp(argv[2], "append")) { append_fcntl(5000); append_fcntl(3000000); }
    if (!strcmp(argv[2], "seekend")) { seek_end(5000); seek_end(3000000); }
    if (!strcmp(argv[2], "edges")) edges();
    if (!strcmp(argv[2], "xattr")) xattrs();
    if (!strcmp(argv[2], "links")) links((argc > 3) && !strcmp(argv[3], "hl"));
    if (!strcmp(argv[2], "creatrace")) creat_race((argc > 3) ? atoi(argv[3]) : 20);
    if (!strcmp(argv[2], "position")) { position(5000); position(3000000); }
    if (!strcmp(argv[2], "readonly")) {
        fill(5000); fd = open(f, O_RDONLY);
        #define ERR(what, call) errno = 0; r = (call); check(what " to a read only file fails", (r == -1) && (errno != 0), r, -1);
        ERR("write()", write(fd, b, 100)); ERR("writev()", writev(fd, v, 2)); ERR("pwrite()", pwrite(fd, b, 100, 0)); ERR("pwritev()", pwritev(fd, v, 2, 0)); close(fd);
        FILE *fp = fopen(f, "r"); r = fwrite(b, 1, 100, fp); check("fwrite() to a read only file returns 0", r == 0, r, 0); r = fread(b, 1, 100, fp); check("fread() after that", r == 100, r, 100); fclose(fp);
        check_file("   contents", 'A', 5000);
    }
    unlink(f); printf("RESULT posix %s: %s (%d wrong of %d)\n", argv[2], nfail ? "FAIL" : "PASS", nfail, n); fflush(stdout);
    return(0);
}
