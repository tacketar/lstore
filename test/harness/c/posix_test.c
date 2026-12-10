//** Plain POSIX checks for O_TRUNC on an open file, O_APPEND via fcntl, failed writes, and lseek from the end.  Runs on a local disk, FUSE, or with the LD_PRELOAD wrapper
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/uio.h>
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
int main(int argc, char **argv)
{
    char b[100] = { 0 }; int fd; long r; struct iovec v[2] = { { b, 50 }, { b+50, 50 } };
    f = argv[1]; setvbuf(stdout, NULL, _IOLBF, 0);
    if (!strcmp(argv[2], "trunc")) { long sz[] = { 5000, 3000000 }; for (int i=0; i<2; i++) { trunc_open(sz[i], O_RDONLY, "r"); trunc_open(sz[i], O_RDWR, "rw"); } }
    if (!strcmp(argv[2], "append")) { append_fcntl(5000); append_fcntl(3000000); }
    if (!strcmp(argv[2], "seekend")) { seek_end(5000); seek_end(3000000); }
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
