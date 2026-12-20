//** Paths that lead out of the server's namespace, through the server.  usage: esc -c cfg mk|chk|rm DIR TAG
//**   mk   makes DIR/esc_TAG -> ../.. with one more .. than DIR is deep, so it leads to the server's base_path, where
//**        file (the namespace) and hardlink are.  The server makes it but refuses the open that follows, so the
//**        make reports a failure.  rm checks it was there
//**   chk  paths above the root, or through the link, have to be refused every way they can be looked up, while ones
//**        that go out and come back in resolve to where they land.  It only looks things up
//**   rm   removes the link.  It can't be looked up, so removing it by name fails, but removing it as a symlink works
//** Run it through esc.sh, which runs chk with and without the attribute cache
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <lio/lio.h>
#include <lio/os.h>

static int nwrong = 0, nchk = 0;

static void check(const char *what, int ok, const char *path, const char *got)
{
    nchk++; if (!ok) nwrong++;
    printf("  %-9s %-60s %s  %s\n", what, path, ok ? "OK   " : "WRONG", got);
}

//** Every way of looking it up has to fail
static void refused(const char *p)
{
    struct stat s; char rp[OS_PATH_MAX], g[64]; int r;
    r = lio_stat(lio_gc, lio_gc->creds, (char *)p, &s, NULL, 0, 0); snprintf(g, sizeof(g), "err=%d", r); check("stat", r != 0, p, g);
    r = lio_stat(lio_gc, lio_gc->creds, (char *)p, &s, NULL, 1, 0); snprintf(g, sizeof(g), "err=%d", r); check("lstat", r != 0, p, g);
    r = lio_exists(lio_gc, lio_gc->creds, (char *)p); snprintf(g, sizeof(g), "ftype=%d", r); check("exists", r == 0, p, g);
    rp[0] = 0; r = lio_realpath(lio_gc, lio_gc->creds, (char *)p, rp); check("realpath", r != 0, p, (r == 0) ? rp : "failed");
}

//** It has to work and have the given realpath
static void works(const char *p, const char *want)
{
    struct stat s; char rp[OS_PATH_MAX], g[OS_PATH_MAX+64]; int r;
    r = lio_stat(lio_gc, lio_gc->creds, (char *)p, &s, NULL, 0, 0); snprintf(g, sizeof(g), "err=%d", r); check("stat", r == 0, p, g);
    r = lio_exists(lio_gc, lio_gc->creds, (char *)p); snprintf(g, sizeof(g), "ftype=%d", r); check("exists", r != 0, p, g);
    rp[0] = 0; r = lio_realpath(lio_gc, lio_gc->creds, (char *)p, rp);
    snprintf(g, sizeof(g), "%s, want %s", (r == 0) ? rp : "failed", want); check("realpath", (r == 0) && (strcmp(rp, want) == 0), p, g);
}

int main(int argc, char **argv)
{
    char lnk[4096], tgt[4096], top[4096], parent[4096], p[8192], *m, *d, *s;
    int r, depth, i;

    lio_init(&argc, &argv);
    if ((argc < 4) || (argv[2][0] != '/') || (strlen(argv[2]) < 2)) { printf("usage: esc -c cfg mk|chk|rm DIR TAG   (DIR is absolute and isn't /)\n"); return(1); }
    setvbuf(stdout, NULL, _IOLBF, 0);
    m = argv[1]; d = argv[2];
    snprintf(lnk, sizeof(lnk), "%s/esc_%s", d, argv[3]);

    //** How deep DIR is, its top directory and its parent
    for (depth=0, s=d; *s; s++) if ((*s == '/') && (s[1] != '/') && (s[1] != '\0')) depth++;
    snprintf(top, sizeof(top), "%s", d); s = strchr(top+1, '/'); if (s) *s = '\0';
    snprintf(parent, sizeof(parent), "%s", d); s = strrchr(parent, '/'); if (s == parent) parent[1] = '\0'; else *s = '\0';
    tgt[0] = '\0'; for (i=0; i<=depth; i++) strcat(tgt, (i == 0) ? ".." : "/..");

    if (strcmp(m, "mk") == 0) {
        //** lio_symlink_object_gop() removes a link whose target can't be opened, so just make the link itself
        r = gop_sync_exec(lio_gc->os->symlink_object(lio_gc->os, lio_gc->creds, tgt, lnk, NULL));
        check("mk", r == OP_STATE_SUCCESS, lnk, (r == OP_STATE_SUCCESS) ? "made" : "can't make it");
        printf("made %s -> %s\n", lnk, tgt);
    } else if (strcmp(m, "chk") == 0) {
        printf("object service %s\n", lio_gc->os->type);
        printf("Above the root\n");
        refused("/.."); refused("/../"); refused("/../hardlink"); refused("/../file/..");
        snprintf(p, sizeof(p), "%s/../..", top); refused(p);
        snprintf(p, sizeof(p), "%s/%s", d, tgt); refused(p);
        snprintf(p, sizeof(p), "%s/%s/hardlink", d, tgt); refused(p);
        printf("Through %s -> %s, which leads out\n", lnk, tgt);
        refused(lnk);
        snprintf(p, sizeof(p), "%s/hardlink", lnk); refused(p);
        snprintf(p, sizeof(p), "%s/file/..", lnk); refused(p);
        snprintf(p, sizeof(p), "%s/.", lnk); refused(p);
        snprintf(p, sizeof(p), "%s/..", lnk); refused(p);
        printf("Out and back in, so they're in the namespace\n");
        snprintf(p, sizeof(p), "%s/file", lnk); works(p, "/");
        snprintf(p, sizeof(p), "%s/file%s", lnk, top); works(p, top);
        works("/../file", "/");
        snprintf(p, sizeof(p), "/../file%s", top); works(p, top);
        printf("Inside\n");
        works("/", "/");
        snprintf(p, sizeof(p), "%s/..", top); works(p, "/");
        works(top, top); works(d, d);
        snprintf(p, sizeof(p), "%s/..", d); works(p, parent);
        snprintf(p, sizeof(p), "%s/.", top); works(p, top);
        snprintf(p, sizeof(p), "%s/./..", d); works(p, parent);
    } else if (strcmp(m, "rm") == 0) {
        r = gop_sync_exec(lio_remove_gop(lio_gc, lio_gc->creds, lnk, NULL, 0));
        check("rm", r != OP_STATE_SUCCESS, lnk, (r == OP_STATE_SUCCESS) ? "removed by name" : "can't be removed by name");
        r = gop_sync_exec(lio_remove_gop(lio_gc, lio_gc->creds, lnk, NULL, OS_OBJECT_SYMLINK_FLAG));
        check("rm", r == OP_STATE_SUCCESS, lnk, (r == OP_STATE_SUCCESS) ? "removed as a symlink" : "not removed as a symlink");
    } else {
        printf("usage: esc -c cfg mk|chk|rm DIR TAG\n");
        return(1);
    }

    printf("RESULT esc %s: %s (%d wrong of %d)\n", m, nwrong ? "FAIL" : "PASS", nwrong, nchk);
    lio_shutdown();
    return(nwrong ? 1 : 0);
}
