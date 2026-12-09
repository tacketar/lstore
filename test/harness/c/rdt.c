// rdt DIR make|check|clean   Checks the types from readdir/readdir64/readdir_r.  The 1st letter of the name says what it is
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static int nbad, ntest;
#define CK(c, ...) do { ntest++; if (!(c)) { nbad++; printf("  WRONG  " __VA_ARGS__); printf("\n"); } } while (0)

static const char *tn(int t) { return(t==DT_REG?"file":t==DT_DIR?"dir":t==DT_LNK?"link":t==DT_FIFO?"fifo":t==DT_SOCK?"sock":t==DT_UNKNOWN?"unknown":"other"); }
static int want(const char *n)
{
    if (!strcmp(n, ".") || !strcmp(n, "..")) return(DT_DIR);
    switch (n[0]) { case 'f': case 'x': case 'h': return(DT_REG); case 'd': return(DT_DIR); case 'l': return(DT_LNK); case 'p': return(DT_FIFO); }
    return(-1);
}

static void list(const char *dir, int how, int nwant)
{
    static const char *hn[] = {"readdir", "readdir64", "readdir_r", "fdopendir"};
    struct dirent *de, buf; struct dirent64 *de64; struct statx st; DIR *d; char p[2*PATH_MAX]; const char *name; int n = 0, type, fd;

    if (how == 3) { fd = open(dir, O_RDONLY|O_DIRECTORY); d = (fd < 0) ? NULL : fdopendir(fd); } else d = opendir(dir);
    if (!d) { CK(0, "%s %s: can't open errno=%d", hn[how], dir, errno); return; }
    for (;;) {
        if (how == 1) { de64 = readdir64(d); if (!de64) break; name = de64->d_name; type = de64->d_type; }
        else if (how == 2) { if (readdir_r(d, &buf, &de) || !de) break; name = de->d_name; type = de->d_type; }
        else { de = readdir(d); if (!de) break; name = de->d_name; type = de->d_type; }
        n++;
        CK(type == want(name), "%s %s: %s is a %s instead of a %s", hn[how], strrchr(dir, '/'), name, tn(type), tn(want(name)));
        if (name[0] == '.') continue;
        snprintf(p, sizeof(p), "%s/%s", dir, name);
        if (statx(AT_FDCWD, p, AT_SYMLINK_NOFOLLOW, STATX_BASIC_STATS, &st)) CK(0, "%s: statx errno=%d", p, errno);
        else CK(IFTODT(st.stx_mode) == type, "%s %s: %s is a %s and statx says %s", hn[how], strrchr(dir, '/'), name, tn(type), tn(IFTODT(st.stx_mode)));
    }
    closedir(d);
    if (nwant) CK(n == nwant, "%s %s: %d entries instead of %d", hn[how], dir, n, nwant);
}

int main(int argc, char **argv)
{
    static const char *files[] = {"f0", "f.txt", "x0", "fbig", NULL}, *dirs[] = {"d0", "d1", "d0/d2", NULL};
    // what   -> target (abs = in the test dir)
    static const char *links[][3] = {{"lf","f0",0}, {"ld","d0",0}, {"lbroken","nothing",0}, {"llf","lf",0}, {"lld","ld",0}, {"lx","x0",0}, {"labsf","f0","a"}, {"labsd","d0","a"}, {"labsbroken","nothing","a"}, {"ldot",".",0}, {"lself","lself",0}, {"d0/lup","../f0",0}, {"d0/lupd","../d1",0}, {NULL,NULL,0}};
    char p[PATH_MAX], q[PATH_MAX]; int i, fd, how;
    if (argc < 3) return(2);
    setvbuf(stdout, NULL, _IOLBF, 0);
#define P(n) (snprintf(p, sizeof(p), "%s/%s", argv[1], n), p)
    if (!strcmp(argv[2], "make")) {
        if (mkdir(argv[1], 0777)) printf("mkdir %s errno=%d\n", argv[1], errno);
        for (i=0; dirs[i]; i++) if (mkdir(P(dirs[i]), 0777)) printf("mkdir %s errno=%d\n", p, errno);
        for (i=0; files[i]; i++) { fd = open(P(files[i]), O_CREAT|O_RDWR, files[i][0]=='x'?0777:0666); if (fd < 0) { printf("open %s errno=%d\n", p, errno); continue; } if (write(fd, "abc", 3) != 3) printf("write\n"); close(fd); }
        fd = open(P("d0/f3"), O_CREAT|O_RDWR, 0666); if (fd >= 0) close(fd);
        for (i=0; links[i][0]; i++) { if (links[i][2]) snprintf(q, sizeof(q), "%s/%s", argv[1], links[i][1]); else snprintf(q, sizeof(q), "%s", links[i][1]); if (symlink(q, P(links[i][0]))) printf("symlink %s errno=%d\n", p, errno); }
        snprintf(q, sizeof(q), "%s/f0", argv[1]); if (link(q, P("h0"))) printf("link errno=%d\n", errno);
        return(0);
    }
    if (!strcmp(argv[2], "clean")) {
        unlink(P("h0")); unlink(P("d0/f3")); unlink(P("p0"));
        for (i=0; links[i][0]; i++) unlink(P(links[i][0]));
        for (i=0; files[i]; i++) unlink(P(files[i]));
        rmdir(P("d0/d2")); rmdir(P("d1")); rmdir(P("d0"));
        return(rmdir(argv[1]) ? printf("rmdir errno=%d\n", errno) : 0);
    }
    for (how=0; how<4; how++) {
        list(argv[1], how, 0);
        list(P("d0"), how, 6); list(P("d1"), how, 2); list(P("ld"), how, 6); list(P("lld"), how, 6); list(P("labsd"), how, 6); list(P("d0/lupd"), how, 2);
        list(P("ld/lupd"), how, 2); list(P("ld/d2"), how, 2);
    }
    printf("RESULT rdt: %s (%d wrong of %d)\n", nbad ? "FAIL" : "PASS", nbad, ntest);
    return(nbad != 0);
}
