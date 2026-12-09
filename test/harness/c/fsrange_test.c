//** Tests lio_fs_copy_file_range(), which FUSE uses, and lio_fs_copy_local2lio() through the lio_fs API.
//** copy_file_range() should return how many bytes it copied: short at the end of the source and 0 past it.
//** usage: fsrange_test LIO_COMMON_OPTIONS local_tmp_file big_src small_src dest

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include <lio/fs.h>

#define BIG   4000000   //** Lives in the segment
#define SMALL 500000    //** Lives in the metadata
#define MB    1000000

typedef struct {
    const char *name;
    int big;
    ex_off_t off_in, off_out;
    size_t size;
    ex_off_t want_ret;
} cfr_case_t;

static cfr_case_t cases[] = {
    { "whole big, huge size",  1, 0,      0,      (size_t)1<<30, BIG },
    { "big, runs past end",    1, 3*MB,   0,      2*MB,          1*MB },
    { "big, starts past end",  1, 5*MB,   0,      1*MB,          0 },
    { "big, inside",           1, 1*MB,   500000, 2*MB,          2*MB },
    { "whole small, past end", 0, 0,      0,      1*MB,          SMALL },
    { "small, runs past end",  0, 400000, 100000, 200000,        100000 },
    { NULL, 0, 0, 0, 0, 0 }
};

static int bad = 0;

static void fill(char *buf, ex_off_t n, unsigned seed)
{
    ex_off_t i;
    srand(seed);
    for (i=0; i<n; i++) buf[i] = (rand() % 255) + 1;
}

static lio_fd_t *fopen_lio(lio_path_tuple_t *t, const char *mode)
{
    lio_fd_t *fd = NULL;
    gop_sync_exec(lio_open_gop(t->lc, t->creds, t->path, lio_fopen_flags(mode), NULL, &fd, 60));
    return(fd);
}

static void write_file(lio_path_tuple_t *t, char *data, ex_off_t n)
{
    lio_fd_t *fd = fopen_lio(t, "w+");
    if ((fd == NULL) || (lio_write(fd, data, n, 0, NULL) != n) || (gop_sync_exec(lio_close_gop(fd)) != OP_STATE_SUCCESS)) { printf("  setup write FAILED\n"); bad++; }
}

static void remove_file(lio_path_tuple_t *t)
{
    int ftype = lio_exists(t->lc, t->creds, t->path);
    if (ftype) gop_sync_exec(lio_remove_gop(t->lc, t->creds, t->path, NULL, ftype));
}

static int check(lio_path_tuple_t *t, char *want, ex_off_t wsize, char *msg, int msize)
{
    lio_fd_t *fd = fopen_lio(t, "r");
    char *buf;
    ex_off_t size, got = 0, i, nbad = 0;

    if (fd == NULL) { snprintf(msg, msize, "destination doesn't exist"); return(0); }
    size = lio_size(fd);
    buf = malloc(wsize+1);
    if (wsize > 0) got = lio_read(fd, buf, wsize, 0, NULL);
    gop_sync_exec(lio_close_gop(fd));
    for (i=0; i<wsize; i++) if (buf[i] != want[i]) nbad++;
    free(buf);
    snprintf(msg, msize, "size=%-7" PRId64 " want=%-7" PRId64 " bad_bytes=%" PRId64, size, wsize, nbad);
    return((size == wsize) && (got == wsize) && (nbad == 0));
}

int main(int argc, char **argv)
{
    lio_path_tuple_t bsrc, ssrc, dst;
    lio_fs_t *fs;
    lio_fd_t *sfd, *dfd;
    cfr_case_t *c;
    char *bdata, *sdata, *pdata, *want, *local, msg[256];
    ex_off_t ret, wsize;
    FILE *fd;
    int ok, err;

    lio_init(&argc, &argv);
    if (argc < 5) { fprintf(stderr, "usage: fsrange_test LIO_COMMON_OPTIONS local_tmp_file big_src small_src dest\n"); return(1); }
    local = argv[argc-4];
    bsrc = lio_path_resolve(lio_gc->auto_translate, argv[argc-3]);
    ssrc = lio_path_resolve(lio_gc->auto_translate, argv[argc-2]);
    dst = lio_path_resolve(lio_gc->auto_translate, argv[argc-1]);
    fs = lio_fs_create(lio_gc->ifd, "lfs", lio_gc, getuid(), getgid());

    bdata = malloc(BIG); fill(bdata, BIG, 4321);
    sdata = malloc(SMALL); fill(sdata, SMALL, 99);
    pdata = malloc(6*MB); fill(pdata, 6*MB, 7);
    want = malloc(6*MB);
    write_file(&bsrc, bdata, BIG);
    write_file(&ssrc, sdata, SMALL);

    printf("copy_file_range into a new file:\n");
    for (c=cases; c->name != NULL; c++) {
        remove_file(&dst);
        sfd = lio_fs_open(fs, NULL, (c->big) ? bsrc.path : ssrc.path, LIO_READ_MODE);
        dfd = lio_fs_open(fs, NULL, dst.path, LIO_WRITE_MODE|LIO_CREATE_MODE);
        if ((sfd == NULL) || (dfd == NULL)) { printf("  %-22s open FAILED\n", c->name); bad++; continue; }
        ret = lio_fs_copy_file_range(fs, sfd, c->off_in, dfd, c->off_out, c->size);
        lio_fs_close(fs, sfd);
        lio_fs_close(fs, dfd);

        wsize = (c->want_ret > 0) ? c->off_out + c->want_ret : 0;
        memset(want, 0, wsize);
        if (c->want_ret > 0) memcpy(want + c->off_out, ((c->big) ? bdata : sdata) + c->off_in, c->want_ret);
        ok = check(&dst, want, wsize, msg, sizeof(msg)) && (ret == c->want_ret);
        if (!ok) bad++;
        printf("  %-22s off_in=%-7" PRId64 " off_out=%-6" PRId64 " size=%-10zu returned=%-8" PRId64 " want=%-7" PRId64 " | %s  %s\n",
            c->name, c->off_in, c->off_out, c->size, ret, c->want_ret, msg, (ok) ? "ok" : "BAD");
    }

    printf("lio_fs_copy_local2lio:\n");
    fd = fopen(local, "w");
    fwrite(bdata, 1, BIG, fd);
    fclose(fd);

    remove_file(&dst);
    err = lio_fs_copy_local2lio(fs, NULL, local, dst.path, 0, NULL, 0, -1, 1, 0, NULL);
    ok = check(&dst, bdata, BIG, msg, sizeof(msg)) && (err == 0);
    if (!ok) bad++;
    printf("  %-30s return=%-3d | %s  %s\n", "into a new file", err, msg, (ok) ? "ok" : "BAD");

    write_file(&dst, pdata, 6*MB);
    memcpy(want, pdata, 6*MB);
    memcpy(want + MB, bdata, BIG);
    err = lio_fs_copy_local2lio(fs, NULL, local, dst.path, 0, NULL, MB, -1, 0, 0, NULL);
    ok = check(&dst, want, 6*MB, msg, sizeof(msg)) && (err == 0);
    if (!ok) bad++;
    printf("  %-30s return=%-3d | %s  %s\n", "into a bigger file at 1000000", err, msg, (ok) ? "ok" : "BAD");
    unlink(local);

    printf("RESULT: %s\n", (bad == 0) ? "PASS" : "FAIL");
    free(bdata); free(sdata); free(pdata); free(want);
    lio_fs_destroy(fs);
    lio_path_release(&bsrc); lio_path_release(&ssrc); lio_path_release(&dst);
    lio_shutdown();
    return((bad == 0) ? 0 : 1);
}
