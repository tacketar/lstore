//** Object listings through the remote object service client (src/lio/os/remote_client.c) against the server.
//** usage: mq_iter_test -c cfg dir
//** dir has to hold the files a, b and c and nothing else.  run_io.sh mq makes them, each with user.rc1 and user.rc2.
//**   unread   A listing with an attribute glob that never reads the attributes.  Moving to the next object has to drop
//**            the ones left unread from the stream, and every object still has to be listed
//**   alist    A listing with 2000 two letter attribute names, which the request has to have room for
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
    lio_os_regex_table_destroy(rp);

    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchecks);
    lio_shutdown();
    return(nwrong ? 1 : 0);
}
