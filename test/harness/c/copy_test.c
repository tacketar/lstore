//** Copies a range of an LStore file into another LStore file with lio_cp_lio2lio_gop() and checks the destination
//** against copy_file_range() semantics: the range lands at the destination offset, and the rest of the destination,
//** including anything past the range, is left alone.
//** usage: copy_test LIO_COMMON_OPTIONS case big_src small_src dest
//**   case is "setup" to write the sources, or one of the cases in the table below.
//** Each case is its own run so the log shows which copy path it took.

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include "lio.h"     //** Internal: lio_fd_t, lio_file_handle_t and lio_config_t

#define BIG   4000000   //** Big source.  Above dev2's 1 MiB small file limit so it lives in the segment
#define SMALL 500000    //** Small source.  Kept in the metadata
#define MB    1000000

typedef struct {
    const char *name;
    int big;                     //** 1 = copy from the big source, 0 = the small one
    ex_off_t soff, doff, len;    //** What to copy.  len -1 means to the end of the source
    ex_off_t prefill;            //** Destination size before the copy.  0 = a new, empty file
} copy_case_t;

static copy_case_t cases[] = {
    //** Whole source into a new file, the clone path
    { "full",               1, 0,      0,      -1,      0 },
    { "fullbig",            1, 0,      0,      2*BIG,   0 },
    //** Partial ranges into a new file
    { "prefix",             1, 0,      0,      2*MB,    0 },
    { "middle",             1, 1*MB,   0,      2*MB,    0 },
    { "rest",               1, 1*MB,   0,      -1,      0 },
    { "destoff",            1, 0,      500000, 2*MB,    0 },
    //** Into an existing bigger file.  The rest of it has to survive.
    { "big_mid_into_big",   1, 1*MB,   2*MB,   1*MB,    6*MB },
    { "big_all_into_bigger",1, 0,      0,      -1,      6*MB },
    { "big_small_into_big", 1, 0,      0,      100000,  6*MB },
    { "small_into_big",     0, 0,      200000, 100000,  6*MB },
    //** Small ranges and small files
    { "big_small_into_new", 1, 0,      0,      100000,  0 },
    { "small_into_new",     0, 0,      0,      -1,      0 },
    { "small_into_small",   0, 100000, 100000, 100000,  800000 },
    { "small_past_small",   0, 0,      700000, -1,      800000 },
    { "big_mid_into_small", 1, 1*MB,   300000, 2*MB,    800000 },
    { NULL, 0, 0, 0, 0, 0 }
};

static void fill(char *buf, ex_off_t n, unsigned seed)
{
    ex_off_t i;
    srand(seed);
    for (i=0; i<n; i++) buf[i] = (rand() % 255) + 1;   //** Never 0, so a hole can't pass as data
}

static lio_fd_t *fopen_lio(lio_path_tuple_t *t, const char *mode)
{
    lio_fd_t *fd = NULL;
    gop_sync_exec(lio_open_gop(t->lc, t->creds, t->path, lio_fopen_flags(mode), NULL, &fd, 60));
    if (fd == NULL) { fprintf(stderr, "open(%s, %s) failed\n", t->path, mode); exit(2); }
    return(fd);
}

static int write_file(lio_path_tuple_t *t, char *data, ex_off_t n)
{
    lio_fd_t *fd = fopen_lio(t, "w+");
    int bad = 0;
    if (lio_write(fd, data, n, 0, NULL) != n) bad++;
    if (gop_sync_exec(lio_close_gop(fd)) != OP_STATE_SUCCESS) bad++;
    return(bad);
}

int main(int argc, char **argv)
{
    lio_path_tuple_t bsrc, ssrc, dst;
    lio_fd_t *sfd, *dfd;
    char *bdata, *sdata, *pdata, *src, *want, *buf;
    copy_case_t *c;
    ex_off_t ssize, n, fsize, size, got, i, nbad, first, md_max;
    int bad = 0, in_md, want_md;

    lio_init(&argc, &argv);
    if (argc < 5) { fprintf(stderr, "usage: copy_test LIO_COMMON_OPTIONS case big_src small_src dest\n"); return(1); }
    bsrc = lio_path_resolve(lio_gc->auto_translate, argv[argc-3]);
    ssrc = lio_path_resolve(lio_gc->auto_translate, argv[argc-2]);
    dst = lio_path_resolve(lio_gc->auto_translate, argv[argc-1]);

    bdata = malloc(BIG); fill(bdata, BIG, 4321);
    sdata = malloc(SMALL); fill(sdata, SMALL, 99);
    pdata = malloc(6*MB); fill(pdata, 6*MB, 7);   //** What an existing destination starts out holding

    if (strcmp(argv[argc-4], "setup") == 0) {
        if (write_file(&bsrc, bdata, BIG) || write_file(&ssrc, sdata, SMALL)) { printf("  source setup FAILED\n"); bad++; }
        goto done;
    }

    for (c=cases; c->name != NULL; c++) if (strcmp(c->name, argv[argc-4]) == 0) break;
    if (c->name == NULL) { fprintf(stderr, "unknown case %s\n", argv[argc-4]); return(1); }

    //** What the destination should hold afterward
    ssize = (c->big) ? BIG : SMALL;
    src = (c->big) ? bdata : sdata;
    n = ssize - c->soff;
    if ((c->len != -1) && (c->len < n)) n = c->len;
    fsize = c->doff + n;
    if (c->prefill > fsize) fsize = c->prefill;
    want = calloc(fsize, 1);
    memcpy(want, pdata, c->prefill);
    memcpy(want + c->doff, src + c->soff, n);

    //** Set up the destination, then copy
    if (c->prefill > 0) {
        if (write_file(&dst, pdata, c->prefill)) { printf("  destination setup FAILED\n"); bad++; }
        dfd = fopen_lio(&dst, "r+");
    } else {
        dfd = fopen_lio(&dst, "w+");
    }
    sfd = fopen_lio((c->big) ? &bsrc : &ssrc, "r");
    if (gop_sync_exec(lio_cp_lio2lio_gop(sfd, dfd, 0, NULL, c->soff, c->doff, c->len, 0, NULL)) != OP_STATE_SUCCESS) { printf("  copy FAILED\n"); bad++; }
    if (gop_sync_exec(lio_close_gop(dfd)) != OP_STATE_SUCCESS) { printf("  dest close FAILED\n"); bad++; }
    gop_sync_exec(lio_close_gop(sfd));

    //** Reopen the destination and compare
    dfd = fopen_lio(&dst, "r");
    size = lio_size(dfd);
    in_md = (dfd->fh->data_size >= 0) ? 1 : 0;
    md_max = dfd->fh->lc->small_files_in_metadata_max_size;
    buf = malloc(10*MB);
    memset(buf, 0x55, 10*MB);
    got = lio_read(dfd, buf, fsize, 0, NULL);
    gop_sync_exec(lio_close_gop(dfd));
    nbad = 0; first = -1;
    for (i=0; i<fsize; i++) if (buf[i] != want[i]) { nbad++; if (first == -1) first = i; }
    want_md = (fsize < md_max) ? 1 : 0;
    if ((size != fsize) || (got != fsize) || (nbad != 0) || (in_md != want_md)) bad++;
    printf("  %-19s src=%-5s src_off=%-7" PRId64 " dest_off=%-7" PRId64 " len=%-7" PRId64 " prefill=%-7" PRId64 " | size=%-7" PRId64 " want=%-7" PRId64 " tier=%s bad_bytes=%" PRId64,
        c->name, (c->big) ? "big" : "small", c->soff, c->doff, c->len, c->prefill, size, fsize, (in_md) ? "md " : "seg", nbad);
    if (nbad) printf(" first_bad=%" PRId64, first);
    printf("  %s\n", (bad == 0) ? "ok" : "BAD");
    free(want); free(buf);

done:
    printf("RESULT: %s\n", (bad == 0) ? "PASS" : "FAIL");
    free(bdata); free(sdata); free(pdata);
    lio_path_release(&bsrc); lio_path_release(&ssrc); lio_path_release(&dst);
    lio_shutdown();
    return((bad == 0) ? 0 : 1);
}
