//** Object listings through the remote object service client (src/lio/os/remote_client.c) against the server.
//** usage: mq_iter_test -c cfg dir
//** dir has to hold the files a, b and c and nothing else.  run_io.sh mq makes them, each with user.rc1 and user.rc2.
//**   unread   A listing with an attribute glob that never reads the attributes.  Moving to the next object has to drop
//**            the ones left unread from the stream, and every object still has to be listed
//**   alist    A listing with 2000 two letter attribute names, which the request has to have room for
//**   remove   One set on a that removes user.rc2 (a size of -1) and adds user.rc3, for cbuf
//**   cbuf     Attribute list listings of user.rc2 (now on b and c) and user.rc3 (only on a) into the caller's own
//**            64 byte buffer, which isn't reset between objects.  An object without the attribute mustn't cost the
//**            next one its buffer.  Whatever order the objects come in, one of the two has a missing attribute
//**            before one that's there
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include <lio/os.h>
#include <tbx/type_malloc.h>
void _tm_free(void *ptr);  //** What LStore returns is from its tracked malloc
#undef tbx_free
#define tbx_free _tm_free

static int nwrong = 0, nchecks = 0;

//** Checks one attribute of dir/f.  want=NULL means it mustn't be there
static void check_attr(const char *what, const char *dir, const char *f, char *key, const char *want)
{
    char path[4096];
    void *val = NULL;
    int vs = -1024, err;

    nchecks++;
    snprintf(path, sizeof(path), "%s/%s", dir, f);
    err = lio_getattr(lio_gc, lio_gc->creds, path, NULL, key, &val, &vs);
    if ((err != OP_STATE_SUCCESS) || (want && ((vs != (int)strlen(want)) || (val == NULL) || (strcmp(val, want) != 0))) || (!want && (vs >= 0))) {
        nwrong++;
        printf("WRONG: %s: %s %s is %s (size %d, err %d).  Wanted %s\n", what, f, key, (vs > 0 && val) ? (char *)val : "missing", vs, err, want ? want : "missing");
    }
    if (val) tbx_free(val);
}

//** Lists dir's objects with key into a 64 byte buffer of the caller's.  want[] is the value for a, b and c
static void check_cbuf(const char *what, lio_os_regex_table_t *rp, char *key, const char *want[3])
{
    os_object_iter_t *it;
    char buf[64], *fname, *s;
    void *val[1];
    int vs[1], plen, ft, n = 0, k;
    const char *w;

    nchecks++;
    memset(buf, 0, sizeof(buf));
    val[0] = buf; vs[0] = sizeof(buf);
    it = lio_create_object_iter_alist(lio_gc, lio_gc->creds, rp, NULL, OS_OBJECT_FILE_FLAG, 0, &key, val, vs, 1);
    if (it == NULL) { nwrong++; printf("WRONG: %s: the listing couldn't be made\n", what); return; }
    while ((ft = lio_next_object(lio_gc, it, &fname, &plen)) > 0) {
        n++;
        s = strrchr(fname, '/');
        k = (s && (strlen(s) == 2) && (s[1] >= 'a') && (s[1] <= 'c')) ? s[1] - 'a' : -1;
        w = (k >= 0) ? want[k] : NULL;
        if ((val[0] != buf) || (w && ((vs[0] != (int)strlen(w)) || (strcmp(buf, w) != 0))) || (!w && (vs[0] >= 0))) {
            nwrong++;
            printf("WRONG: %s: %s got size %d %s.  Wanted %s in the caller's buffer\n", what, fname, vs[0], (val[0] == buf) ? "in the caller's buffer" : "and the buffer was dropped", w ? w : "missing");
        }
        tbx_free(fname);
        memset(buf, 0, sizeof(buf));  //** So a stale value shows
    }
    lio_destroy_object_iter(lio_gc, it);
    printf("%s: %d objects listed, the last return was %d\n", what, n, ft);
    if ((n != 3) || (ft != 0)) {
        nwrong++;
        printf("WRONG: %s: listed %d objects and ended with %d.  Wanted 3, then 0\n", what, n, ft);
    }
}

//** Lists the objects, checking they're a, b and c in any order
static void check_listing(const char *what, os_object_iter_t *it, char **key, void **val, int *vs, int nk, int vs0)
{
    char *fname, *s;
    int plen, ft, i, seen = 0, n = 0, bad = 0;

    nchecks++;
    if (it == NULL) { nwrong++; printf("WRONG: %s: the listing couldn't be made\n", what); return; }
    while ((ft = lio_next_object(lio_gc, it, &fname, &plen)) > 0) {
        n++;
        s = strrchr(fname, '/');
        if (s && (strlen(s) == 2) && (s[1] >= 'a') && (s[1] <= 'c')) {
            seen |= 1 << (s[1] - 'a');
        } else {
            bad++;
        }
        tbx_free(fname);
        for (i=0; i<nk; i++) {  //** An attribute list's values are handed back for every object
            if (val[i]) { tbx_free(val[i]); val[i] = NULL; }
            vs[i] = vs0;
        }
    }
    lio_destroy_object_iter(lio_gc, it);
    printf("%s: %d objects listed, the last return was %d\n", what, n, ft);
    if ((n != 3) || (seen != 7) || (bad != 0) || (ft != 0)) {
        nwrong++;
        printf("WRONG: %s: listed %d objects (%d not a, b or c) and ended with %d.  Wanted a, b and c, then 0\n", what, n, bad, ft);
    }
}

int main(int argc, char **argv)
{
    lio_os_regex_table_t *rp, *ra;
    os_attr_iter_t *ait = NULL;
    char path[4096], **key;
    void **val;
    int *vs, i, nk = 2000, vs0 = -2000000000;

    lio_init(&argc, &argv);
    if (argc < 2) { printf("usage: mq_iter_test -c cfg dir\n"); return(1); }
    setvbuf(stdout, NULL, _IOLBF, 0);
    snprintf(path, sizeof(path), "%s/*", argv[argc-1]);
    rp = lio_os_path_glob2regex(path);

    //** unread
    ra = lio_os_path_glob2regex("user.rc*");
    check_listing("unread", lio_create_object_iter(lio_gc, lio_gc->creds, rp, NULL, OS_OBJECT_FILE_FLAG, ra, 0, &ait, -1024), NULL, NULL, NULL, 0, 0);
    lio_os_regex_table_destroy(ra);

    //** alist
    key = malloc(sizeof(char *)*nk); val = malloc(sizeof(void *)*nk); vs = malloc(sizeof(int)*nk);
    for (i=0; i<nk; i++) {
        key[i] = malloc(3);
        key[i][0] = 'A' + (i/52);
        key[i][1] = (i%52 < 26) ? ('a' + i%52) : ('A' + i%52 - 26);
        key[i][2] = 0;
        val[i] = NULL; vs[i] = vs0;
    }
    check_listing("alist", lio_create_object_iter_alist(lio_gc, lio_gc->creds, rp, NULL, OS_OBJECT_FILE_FLAG, 0, key, val, vs, nk), key, val, vs, nk, vs0);
    for (i=0; i<nk; i++) free(key[i]);
    free(key); free(val); free(vs);

    //** remove
    {
        char pa[4096], *sk[2] = { "user.rc2", "user.rc3" };
        void *sv[2] = { NULL, "v3_a" };
        int ss[2] = { -1, 4 }, err;

        snprintf(pa, sizeof(pa), "%s/a", argv[argc-1]);
        nchecks++;
        err = lio_multiple_setattr_op(lio_gc, lio_gc->creds, pa, NULL, sk, sv, ss, 2);
        if (err != OP_STATE_SUCCESS) { nwrong++; printf("WRONG: remove: the set failed with %d\n", err); }
        check_attr("remove", argv[argc-1], "a", "user.rc2", NULL);
        check_attr("remove", argv[argc-1], "a", "user.rc3", "v3_a");
        check_attr("remove", argv[argc-1], "a", "user.rc1", "v1_a");
    }

    //** cbuf
    {
        const char *w2[3] = { NULL, "v2_b", "v2_c" }, *w3[3] = { "v3_a", NULL, NULL };
        check_cbuf("cbuf user.rc2", rp, "user.rc2", w2);
        check_cbuf("cbuf user.rc3", rp, "user.rc3", w3);
    }
    lio_os_regex_table_destroy(rp);

    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchecks);
    lio_shutdown();
    return(nwrong ? 1 : 0);
}
