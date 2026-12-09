//** usage: psym_test name link     Both exist already.   Plain POSIX so it can run on a local disk, with the wrapper, or on FUSE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#include <unistd.h>
static int bad, n;
static void check(int ok, const char *w, long sz) { n++; if (!ok) { bad++; printf("  WRONG size=%ld %s\n", sz, w); } }
static int wr(int fd, char c, long len, long off) { char *b = malloc(len); memset(b, c, len); long r = pwrite(fd, b, len, off); free(b); return(r == len); }
static int is(int fd, char c, long len, long off) { char *b = malloc(len); long i, r = pread(fd, b, len, off); for (i=0; (r == len) && (i < len) && (b[i] == c); i++) {} free(b); return((r == len) && (i == len)); }
int main(int argc, char **argv)
{
    long sizes[] = { 5000, 3000000 }, sz; int s, o, k, f1, f2; char c;
    for (s=0; s<2; s++) for (o=0; o<2; o++) for (k=0; k<2; k++) { const char *p1 = argv[1+o], *p2 = argv[2-o]; sz = sizes[s];
        f1 = open(argv[1], O_RDWR|O_TRUNC); check(f1 >= 0 && wr(f1, 'A', sz, 0), "fill", sz); close(f1);
        f1 = open(p1, O_RDWR); f2 = open(p2, O_RDWR); check(f1 >= 0 && f2 >= 0, "open", sz);
        check(is(f1, 'A', sz, 0) && is(f2, 'A', sz, 0), "first read", sz); check(wr(f1, 'B', 1000, 0) && is(f2, 'B', 1000, 0), "2nd doesn't see the 1st's write", sz); check(wr(f2, 'C', 1000, sz) && is(f1, 'C', 1000, sz), "1st doesn't see the 2nd's write", sz);
        close(k ? f1 : f2); f1 = k ? f2 : f1; check(wr(f1, 'D', 10, 500), "write after a close", sz); close(f1);
        f1 = open(p2, O_RDONLY); check(is(f1, 'B', 500, 0) && is(f1, 'D', 10, 500) && is(f1, 'A', sz-1000, 1000) && is(f1, 'C', 1000, sz) && pread(f1, &c, 1, sz+1000) == 0, "data at the end", sz);
        f2 = open(p1, O_WRONLY|O_TRUNC); check(f2 >= 0 && pread(f1, &c, 1, 0) == 0, "truncate while open", sz); wr(f2, 'E', 77, 0); close(f2); check(is(f1, 'E', 77, 0), "after the truncate", sz); close(f1);
    }
    check(unlink(argv[2]) == 0, "remove the link", 0); f1 = open(argv[1], O_RDONLY); check(is(f1, 'E', 77, 0), "file after removing the link", 0); close(f1); check(open(argv[2], O_RDONLY) < 0, "the link is still there", 0);
    printf("RESULT psym: %s (%d wrong of %d)\n", bad ? "FAIL" : "PASS", bad, n); return(0);
}
