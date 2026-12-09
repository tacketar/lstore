//** usage: sdw_test base      base/p/d/f is the file, base/pl -> base/p, base/dl -> base/p/d, base/ll -> base/dl.  They've already been made
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
static char B[4096]; static int nc, nf;
static const char *p(const char *a) { static char b[16][5000]; static int n; n = (n+1) % 16; snprintf(b[n], sizeof(b[n]), "%s%s", B, a); return(b[n]); }
static void ck(int ok, const char *w, const char *x) { nc++; if (!ok) { nf++; printf("WRONG %s: %s errno=%d\n", x, w, errno); } }
static int good(const char *f, char c, int sz) { char *b = malloc(sz+1); int fd = open(f, O_RDONLY), i, ok = 1; ssize_t n; if (fd < 0) { free(b); return(0); } n = read(fd, b, sz+1); for (i=0; (i<n) && ok; i++) ok = (b[i] == c); close(fd); free(b); return(ok && (n == sz)); }
static int put(int fd, char c, int sz) { char *b = malloc(sz); ssize_t n; memset(b, c, sz); n = pwrite(fd, b, sz, 0); free(b); return(n == sz); }
int main(int argc, char **argv)
{
    const char *on[] = { "/p/d/f", "/pl/d/f", "/dl/f", "/ll/f" }; int o, k, v, fd, sz, r; char x[200]; const char *end; FILE *fp;
    if (argc < 2) return(1); snprintf(B, sizeof(B), "%s", argv[1]);
    for (v=0; v<3; v++) for (o=0; o<4; o++) for (k=0; k<6; k++) {
        const char *kk[] = { "directory renamed", "directory renamed using the link", "file renamed", "file renamed using the link", "parent renamed", "unlinked using the link" }; sz = (v == 1) ? 3000000 : 5000; snprintf(x, sizeof(x), "%s %s size=%d%s", on[o], kk[k], sz, (v == 2) ? " fopen" : "");
        fd = open(p("/p/d/f"), O_RDWR|O_CREAT|O_TRUNC, 0666); ck(fd >= 0, "create", x); ck(put(fd, 'a', sz), "1st write", x); ck(close(fd) == 0, "1st close", x);
        fp = NULL; if (v == 2) { fp = fopen(p(on[o]), "r+"); ck(fp != NULL, "fopen", x); if (!fp) continue; } else { fd = open(p(on[o]), O_RDWR); ck(fd >= 0, "open", x); ck(put(fd, 'b', sz), "write", x); }
        r = -1; end = NULL; if (k == 0) { r = rename(p("/p/d"), p("/p/e")); end = "/p/e/f"; } if (k == 1) { r = rename(p("/pl/d"), p("/pl/e")); end = "/p/e/f"; } if (k == 2) { r = rename(p("/p/d/f"), p("/p/d/g")); end = "/p/d/g"; } if (k == 3) { r = rename(p("/pl/d/f"), p("/pl/d/g")); end = "/p/d/g"; } if (k == 4) { r = rename(p("/p"), p("/q")); end = "/q/d/f"; } if (k == 5) r = unlink(p("/dl/f"));
        ck(r == 0, "rename/unlink", x);
        if (fp) { char *b = malloc(sz); memset(b, 'c', sz); ck(fwrite(b, sz, 1, fp) == 1, "fwrite", x); free(b); ck(fclose(fp) == 0, "fclose", x); } else { ck(put(fd, 'c', sz), "write after", x); ck(close(fd) == 0, "close", x); }
        if (end) ck(good(p(end), 'c', sz), "WRITES LOST", x); else ck(access(p("/p/d/f"), F_OK) != 0, "still there", x);
        if (k < 2) rename(p("/p/e"), p("/p/d")); if (k == 4) rename(p("/q"), p("/p")); unlink(p("/p/d/f")); unlink(p("/p/d/g"));
    }
    printf("RESULT: %s (%d wrong of %d)\n", nf ? "FAIL" : "PASS", nf, nc); return(0);
}
