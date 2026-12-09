//** Plain POSIX program run with the LD_PRELOAD wrapper
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/uio.h>
int main(int argc, char **argv)
{
    const char *f = argv[1]; int sz = atoi(argv[2]), i, n, bad; char *b = malloc(sz), x[3][4000]; struct iovec v[3]; long tot = 0, got; int fd;
    for (i=0; i<3; i++) { v[i].iov_base = x[i]; v[i].iov_len = 4000; }
    unlink(f); memset(b, 'A', sz); fd = open(f, O_CREAT|O_RDWR|O_TRUNC, 0644); if (fd < 0) { perror("open"); return(1); }
    n = write(fd, b, sz); close(fd);
    fd = open(f, O_WRONLY|O_APPEND); memset(x, 'x', sizeof(x)); got = writev(fd, v, 3); close(fd); printf("wrote %d then writev with O_APPEND returned %ld\n", n, got);
    fd = open(f, O_RDONLY); n = 0; bad = 0;
    do { memset(x, 'Z', sizeof(x)); got = readv(fd, v, 3); n++; for (i=0; i<got; i++) if (x[i/4000][i%4000] != ((tot+i < sz) ? 'A' : 'x')) bad++; if (got > 0) tot += got; } while ((got > 0) && (n < 100000));
    printf("readv until 0: %ld bytes (should be %d), wrong=%d last=%ld\n", tot, sz+12000, bad, got);
    got = preadv(fd, v, 3, sz+12000-5000); printf("preadv 5000 from the end: %ld\n", got); n = (got == 5000);
    got = preadv(fd, v, 3, sz+12000); printf("preadv at the end: %ld\n", got); n = n && (got == 0);
    close(fd); unlink(f);
    printf("WRAPPER size=%d %s\n", sz, (n && !bad && (tot == sz+12000)) ? "ok" : "WRONG"); fflush(stdout);
    return(0);
}
