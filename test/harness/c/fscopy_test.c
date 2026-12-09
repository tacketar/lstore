//** Tests lio_fs_copy_lio2lio(): a copy into a new file, and a copy into an existing bigger file at an offset.
//** usage: fscopy_test LIO_COMMON_OPTIONS src_file dest_file

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include <lio/fs.h>

int lio_fs_copy_lio2lio(lio_fs_t *fs, lio_os_authz_local_t *ug, const char *src_lio_fname, const char *dest_lio_fname, int bufsize, char *buffer, ex_off_t offset, ex_off_t len, lio_copy_hint_t hints, lio_segment_rw_hints_t *rw_hints);

#define SSIZE 4000000
#define DSIZE 6000000
#define DOFF  1000000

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

static void check(lio_path_tuple_t *t, const char *label, char *want, ex_off_t wsize)
{
    lio_fd_t *fd = fopen_lio(t, "r");
    char *buf;
    ex_off_t size = -1, got = -1, i, nbad = 0;
    int ok;

    if (fd == NULL) { printf("  %-34s destination doesn't exist  BAD\n", label); bad++; return; }
    buf = malloc(wsize);
    size = lio_size(fd);
    got = lio_read(fd, buf, wsize, 0, NULL);
    gop_sync_exec(lio_close_gop(fd));
    for (i=0; i<wsize; i++) if (buf[i] != want[i]) nbad++;
    ok = (size == wsize) && (got == wsize) && (nbad == 0);
    if (!ok) bad++;
    printf("  %-34s size=%-7" PRId64 " want=%-7" PRId64 " bad_bytes=%" PRId64 "  %s\n", label, size, wsize, nbad, (ok) ? "ok" : "BAD");
    free(buf);
}

int main(int argc, char **argv)
{
    lio_path_tuple_t src, dst;
    lio_fs_t *fs;
    char *sdata, *ddata, *want;
    int err;

    lio_init(&argc, &argv);
    if (argc < 3) { fprintf(stderr, "usage: fscopy_test LIO_COMMON_OPTIONS src_file dest_file\n"); return(1); }
    src = lio_path_resolve(lio_gc->auto_translate, argv[argc-2]);
    dst = lio_path_resolve(lio_gc->auto_translate, argv[argc-1]);
    fs = lio_fs_create(lio_gc->ifd, "lfs", lio_gc, getuid(), getgid());

    sdata = malloc(SSIZE); fill(sdata, SSIZE, 4321);
    ddata = malloc(DSIZE); fill(ddata, DSIZE, 7);
    write_file(&src, sdata, SSIZE);

    //** A new destination
    gop_sync_exec(lio_remove_gop(dst.lc, dst.creds, dst.path, NULL, lio_exists(dst.lc, dst.creds, dst.path)));
    err = lio_fs_copy_lio2lio(fs, NULL, src.path, dst.path, 0, NULL, 0, -1, 0, NULL);
    printf("  copy into a new file: return=%d\n", err);
    if (err != 0) bad++;
    check(&dst, "new file is the source", sdata, SSIZE);

    //** An existing bigger destination, at an offset
    write_file(&dst, ddata, DSIZE);
    want = malloc(DSIZE);
    memcpy(want, ddata, DSIZE);
    memcpy(want + DOFF, sdata, SSIZE);
    err = lio_fs_copy_lio2lio(fs, NULL, src.path, dst.path, 0, NULL, DOFF, -1, 0, NULL);
    printf("  copy into a bigger file at %d: return=%d\n", DOFF, err);
    if (err != 0) bad++;
    check(&dst, "source at the offset, rest kept", want, DSIZE);

    printf("RESULT: %s\n", (bad == 0) ? "PASS" : "FAIL");
    free(sdata); free(ddata); free(want);
    lio_fs_destroy(fs);
    lio_path_release(&src); lio_path_release(&dst);
    lio_shutdown();
    return((bad == 0) ? 0 : 1);
}
