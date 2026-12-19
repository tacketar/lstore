//** Plain POSIX program run with the LD_PRELOAD wrapper.  fsync(), fdatasync() and syncfs() on the file and fsync() on its
//** directory have to work.  They used to go to the real call with the LStore number, which failed with EBADF.
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/uio.h>
#include <sys/stat.h>

//** With perms_override on for DIR new files and directories get the caller's UID and GID, and the mode after the umask
static int pbad = 0;
static void perm(const char *what, const char *path, int ok, int mode)
{
    struct stat sb; int e; memset(&sb, 0, sizeof(sb)); e = stat(path, &sb); ok = ok && (e == 0) && (sb.st_uid == getuid()) && (sb.st_gid == getgid()) && ((sb.st_mode & 07777) == mode);
    if (!ok) pbad++;
    printf("  %-30s %s  stat=%d %d:%d %o, should be %d:%d %o\n", what, ok ? "ok" : "WRONG", e, (int)sb.st_uid, (int)sb.st_gid, (int)sb.st_mode & 07777, (int)getuid(), (int)getgid(), mode);
}
static int perms(const char *dir, const char *local)
{
    char p[6][4096]; int i, fd; FILE *f; for (i=0; i<6; i++) snprintf(p[i], sizeof(p[i]), "%s/p%d", dir, i);
    umask(027);
    fd = open(p[0], O_CREAT|O_WRONLY, 0666); if (fd >= 0) close(fd); perm("open with 0666", p[0], fd >= 0, 0640);
    fd = open(p[0], O_CREAT|O_WRONLY, 0777); if (fd >= 0) close(fd); perm("   again with 0777", p[0], fd >= 0, 0640);
    fd = open(p[1], O_CREAT|O_EXCL|O_RDWR, 0700); if (fd >= 0) close(fd); perm("open with 0700", p[1], fd >= 0, 0700);
    f = fopen(p[2], "w"); if (f) fclose(f); perm("fopen", p[2], f != NULL, 0640);
    i = mkdir(p[3], 0777); perm("mkdir with 0777", p[3], i == 0, 0750);
    umask(0); fd = open(p[4], O_CREAT|O_WRONLY, 0666); if (fd >= 0) close(fd); perm("open with 0666 and no umask", p[4], fd >= 0, 0666);
    i = chmod(p[4], 0600); perm("chmod", p[4], i == 0, 0600);
    umask(077); fd = open(local, O_CREAT|O_WRONLY, 0600); if (fd >= 0) close(fd); chmod(local, 0754); i = rename(local, p[5]); perm("rename of a local file", p[5], (fd >= 0) && (i == 0), 0754);
    for (i=0; i<6; i++) { if (i == 3) rmdir(p[i]); else unlink(p[i]); }
    unlink(local);
    printf("RESULT: %s (%d wrong)\n", pbad ? "FAIL" : "PASS", pbad); fflush(stdout);
    return(0);
}

int main(int argc, char **argv)
{
    if ((argc > 3) && (strcmp(argv[1], "perms") == 0)) return(perms(argv[2], argv[3]));
    const char *f = argv[1]; int sz = atoi(argv[2]), i, n, bad; char *b = malloc(sz), x[3][4000], dn[4096], *sl; struct iovec v[3]; long tot = 0, got; int fd, dfd, sy[4];
    for (i=0; i<3; i++) { v[i].iov_base = x[i]; v[i].iov_len = 4000; }
    unlink(f); memset(b, 'A', sz); fd = open(f, O_CREAT|O_RDWR|O_TRUNC, 0644); if (fd < 0) { perror("open"); return(1); }
    n = write(fd, b, sz); sy[0] = fsync(fd); sy[1] = fdatasync(fd); sy[2] = syncfs(fd); close(fd);
    snprintf(dn, sizeof(dn), "%s", f); sl = strrchr(dn, '/'); if (sl && (sl != dn)) *sl = '\0';
    dfd = open(dn, O_RDONLY|O_DIRECTORY); sy[3] = (dfd >= 0) ? fsync(dfd) : -2; if (dfd >= 0) close(dfd);
    printf("fsync %d, fdatasync %d, syncfs %d, fsync on the directory %d\n", sy[0], sy[1], sy[2], sy[3]);
    fd = open(f, O_WRONLY|O_APPEND); memset(x, 'x', sizeof(x)); got = writev(fd, v, 3); close(fd); printf("wrote %d then writev with O_APPEND returned %ld\n", n, got);
    fd = open(f, O_RDONLY); n = 0; bad = 0;
    do { memset(x, 'Z', sizeof(x)); got = readv(fd, v, 3); n++; for (i=0; i<got; i++) if (x[i/4000][i%4000] != ((tot+i < sz) ? 'A' : 'x')) bad++; if (got > 0) tot += got; } while ((got > 0) && (n < 100000));
    printf("readv until 0: %ld bytes (should be %d), wrong=%d last=%ld\n", tot, sz+12000, bad, got);
    got = preadv(fd, v, 3, sz+12000-5000); printf("preadv 5000 from the end: %ld\n", got); n = (got == 5000);
    got = preadv(fd, v, 3, sz+12000); printf("preadv at the end: %ld\n", got); n = n && (got == 0);
    close(fd); unlink(f);
    printf("WRAPPER size=%d %s\n", sz, (n && !bad && (tot == sz+12000) && !sy[0] && !sy[1] && !sy[2] && !sy[3]) ? "ok" : "WRONG"); fflush(stdout);
    return(0);
}
