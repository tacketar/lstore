//** Copies a range of one LStore file into a new LStore file with lio_cp_lio2lio_gop() and checks the result.
//** usage: range_test LIO_COMMON_OPTIONS case src_file dest_file
//**   case is "setup" to write the source, or one of the copy cases in the table below.
//** Each case is its own run so the log shows which copy path it took.

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <gop/gop.h>
#include <lio/lio.h>

#define SSIZE 4000000   //** Source size.  Above dev2's 1 MiB small file limit so it lives in the segment

typedef struct {
    const char *name;
    ex_off_t soff, doff, len;    //** What to copy.  len -1 means to the end of the source.
    ex_off_t nbytes;             //** How many source bytes should land in the destination
} range_case_t;

static range_case_t cases[] = {
    { "full",    0,       0,      -1,        SSIZE },      //** All of it, so it can still be cloned
    { "fullbig", 0,       0,      2*SSIZE,   SSIZE },      //** All of it with a length past the end
    { "prefix",  0,       0,      2000000,   2000000 },
    { "middle",  1000000, 0,      2000000,   2000000 },
    { "rest",    1000000, 0,      -1,        SSIZE-1000000 },
    { "destoff", 0,       500000, 2000000,   2000000 },
    { NULL, 0, 0, 0, 0 }
};

static lio_fd_t *fopen_lio(lio_path_tuple_t *t, const char *mode)
{
    lio_fd_t *fd = NULL;
    gop_sync_exec(lio_open_gop(t->lc, t->creds, t->path, lio_fopen_flags(mode), NULL, &fd, 60));
    if (fd == NULL) { fprintf(stderr, "open(%s, %s) failed\n", t->path, mode); exit(2); }
    return(fd);
}

int main(int argc, char **argv)
{
    lio_path_tuple_t src, dst;
    lio_fd_t *sfd, *dfd;
    char *data, *want, *buf;
    range_case_t *c;
    ex_off_t i, size, n, wsize, nbad, first;
    int bad = 0;

    lio_init(&argc, &argv);
    if (argc < 4) { fprintf(stderr, "usage: range_test LIO_COMMON_OPTIONS case src_file dest_file\n"); return(1); }
    src = lio_path_resolve(lio_gc->auto_translate, argv[argc-2]);
    dst = lio_path_resolve(lio_gc->auto_translate, argv[argc-1]);

    data = malloc(SSIZE);
    srand(4321);
    for (i=0; i<SSIZE; i++) data[i] = (rand() % 255) + 1;   //** Never 0, so a hole can't pass as data

    if (strcmp(argv[argc-3], "setup") == 0) {
        sfd = fopen_lio(&src, "w+");
        if (lio_write(sfd, data, SSIZE, 0, NULL) != SSIZE) { printf("  source write FAILED\n"); bad++; }
        if (gop_sync_exec(lio_close_gop(sfd)) != OP_STATE_SUCCESS) { printf("  source close FAILED\n"); bad++; }
        goto done;
    }

    for (c=cases; c->name != NULL; c++) if (strcmp(c->name, argv[argc-3]) == 0) break;
    if (c->name == NULL) { fprintf(stderr, "unknown case %s\n", argv[argc-3]); return(1); }

    //** What the destination should hold: zeros before the destination offset, then the source range
    wsize = c->doff + c->nbytes;
    want = calloc(wsize, 1);
    memcpy(want + c->doff, data + c->soff, c->nbytes);

    sfd = fopen_lio(&src, "r");
    dfd = fopen_lio(&dst, "w+");
    if (gop_sync_exec(lio_cp_lio2lio_gop(sfd, dfd, 0, NULL, c->soff, c->doff, c->len, 0, NULL)) != OP_STATE_SUCCESS) { printf("  copy FAILED\n"); bad++; }
    if (gop_sync_exec(lio_close_gop(dfd)) != OP_STATE_SUCCESS) { printf("  dest close FAILED\n"); bad++; }
    gop_sync_exec(lio_close_gop(sfd));

    //** Reopen the destination and compare
    dfd = fopen_lio(&dst, "r");
    size = lio_size(dfd);
    buf = malloc(SSIZE*2);
    memset(buf, 0x55, SSIZE*2);
    n = lio_read(dfd, buf, wsize, 0, NULL);
    gop_sync_exec(lio_close_gop(dfd));
    nbad = 0; first = -1;
    for (i=0; i<wsize; i++) if (buf[i] != want[i]) { nbad++; if (first == -1) first = i; }
    if ((size != wsize) || (n != wsize) || (nbad != 0)) bad++;
    printf("  %-8s src_off=%-8" PRId64 " dest_off=%-7" PRId64 " len=%-8" PRId64 " dest size=%-8" PRId64 " want=%-8" PRId64 " read=%-8" PRId64 " bad_bytes=%" PRId64,
        c->name, c->soff, c->doff, c->len, size, wsize, n, nbad);
    if (nbad) printf(" first_bad=%" PRId64, first);
    printf("  %s\n", (bad == 0) ? "ok" : "BAD");
    free(want); free(buf);

done:
    printf("RESULT: %s\n", (bad == 0) ? "PASS" : "FAIL");
    free(data);
    lio_path_release(&src); lio_path_release(&dst);
    lio_shutdown();
    return((bad == 0) ? 0 : 1);
}
