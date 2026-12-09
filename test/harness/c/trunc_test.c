//** Shrink a file to the middle of a page, extend it again, and check the extended range reads back as zeros.
//** usage: trunc_test LIO_COMMON_OPTIONS lio_file

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <gop/gop.h>
#include <lio/lio.h>

#define PSIZE 98304
#define FSIZE (16*PSIZE)
#define SMALL (11*PSIZE + 5000)  //** Stays above dev2's 1 MiB small file limit so it's in the segment
#define GAPW  (14*PSIZE)

static lio_path_tuple_t tuple;

static lio_fd_t *fopen_lio(const char *mode)
{
    lio_fd_t *fd = NULL;
    gop_sync_exec(lio_open_gop(tuple.lc, tuple.creds, tuple.path, lio_fopen_flags(mode), NULL, &fd, 60));
    if (fd == NULL) { fprintf(stderr, "open(%s) failed\n", mode); exit(2); }
    return(fd);
}

static void fclose_lio(lio_fd_t *fd)
{
    if (gop_sync_exec(lio_close_gop(fd)) != OP_STATE_SUCCESS) fprintf(stderr, "close failed\n");
}

static void ftrunc_lio(lio_fd_t *fd, ex_off_t n)
{
    if (gop_sync_exec(lio_truncate_gop(fd, n)) != OP_STATE_SUCCESS) fprintf(stderr, "truncate(" XOT ") failed\n", n);
}

//** Checks buf[lo,hi) against want (NULL means zeros).  Returns the number of bad bytes.
static char *old_data;  //** What was written originally, to tell stale data from garbage

static ex_off_t check(const char *label, char *buf, char *want, ex_off_t lo, ex_off_t hi)
{
    ex_off_t i, bad = 0, first = -1, last = -1, stale = 0;
    for (i=lo; i<hi; i++) {
        char w = (want) ? want[i] : 0;
        if (buf[i] != w) {
            bad++; if (first == -1) first = i;
            last = i;
            if (buf[i] == old_data[i]) stale++;
        }
    }
    printf("  %-34s [" XOT ", " XOT ") %s", label, lo, hi, (bad) ? "BAD" : "ok");
    if (bad) printf("  bad_bytes=" XOT " range=[" XOT ", " XOT "] old_data_bytes=" XOT, bad, first, last, stale);
    printf("\n");
    return(bad);
}

int main(int argc, char **argv)
{
    char *orig, *buf;
    lio_fd_t *fd;
    ex_off_t i, bad;
    int err;

    lio_init(&argc, &argv);
    if (argc < 2) { fprintf(stderr, "usage: trunc_test LIO_COMMON_OPTIONS lio_file\n"); return(1); }
    tuple = lio_path_resolve(lio_gc->auto_translate, argv[argc-1]);
    if (tuple.is_lio == 0) { fprintf(stderr, "bad path\n"); return(1); }

    orig = malloc(FSIZE);
    buf = malloc(FSIZE);
    srand(12345);
    old_data = orig;
    for (i=0; i<FSIZE; i++) orig[i] = (rand() % 255) + 1;  //** Never zero so stale data can't pass as zeros
    bad = 0;

    //** 1. Shrink, then grow with a truncate.  Each step is its own open so the cache is empty and reads come from disk.
    printf("Test 1: write " XOT ", truncate to " XOT ", truncate to " XOT " (separate opens)\n", (ex_off_t)FSIZE, (ex_off_t)SMALL, (ex_off_t)FSIZE);
    fd = fopen_lio("w+"); err = lio_write(fd, orig, FSIZE, 0, NULL); if (err < 0) fprintf(stderr, "write err=%d\n", err); fclose_lio(fd);
    fd = fopen_lio("r+"); ftrunc_lio(fd, SMALL); fclose_lio(fd);
    fd = fopen_lio("r+"); ftrunc_lio(fd, FSIZE); fclose_lio(fd);
    fd = fopen_lio("r"); memset(buf, 0x55, FSIZE); err = lio_read(fd, buf, FSIZE, 0, NULL); if (err < 0) fprintf(stderr, "read err=%d\n", err);
    bad += check("kept data", buf, orig, 0, SMALL);
    bad += check("grown range is zero", buf, NULL, SMALL, FSIZE);
    fclose_lio(fd);

    //** 2. All in one open: shrink, then grow by writing past the end.  The gap is read from the cache, then from disk.
    printf("Test 2: write, truncate to " XOT ", write 100 bytes at " XOT " (one open), then reread\n", (ex_off_t)SMALL, (ex_off_t)GAPW);
    fd = fopen_lio("w+");
    err = lio_write(fd, orig, FSIZE, 0, NULL); if (err < 0) fprintf(stderr, "write err=%d\n", err);
    ftrunc_lio(fd, SMALL);
    err = lio_write(fd, orig + GAPW, 100, GAPW, NULL); if (err < 0) fprintf(stderr, "write2 err=%d\n", err);
    memset(buf, 0x55, FSIZE); err = lio_read(fd, buf, GAPW+100, 0, NULL); if (err < 0) fprintf(stderr, "read err=%d\n", err);
    bad += check("same open: kept data", buf, orig, 0, SMALL);
    bad += check("same open: gap is zero", buf, NULL, SMALL, GAPW);
    bad += check("same open: new write", buf, orig, GAPW, GAPW+100);
    fclose_lio(fd);
    fd = fopen_lio("r"); memset(buf, 0x55, FSIZE); err = lio_read(fd, buf, GAPW+100, 0, NULL); if (err < 0) fprintf(stderr, "read err=%d\n", err);
    bad += check("reopened: kept data", buf, orig, 0, SMALL);
    bad += check("reopened: gap is zero", buf, NULL, SMALL, GAPW);
    bad += check("reopened: new write", buf, orig, GAPW, GAPW+100);
    fclose_lio(fd);

    printf("RESULT: %s\n", (bad == 0) ? "PASS" : "FAIL");

    free(orig); free(buf);
    lio_path_release(&tuple);
    lio_shutdown();
    return((bad == 0) ? 0 : 1);
}
