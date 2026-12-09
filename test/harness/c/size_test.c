//** Grow a file with appends of 1 byte and of many pages, and check the size and data after each write and after reopening.
//** usage: size_test LIO_COMMON_OPTIONS lio_file

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <gop/gop.h>
#include <lio/lio.h>

#define BASE  2000000     //** Above dev2's 1 MiB small file limit so the file lives in the segment
#define BIG   300000      //** Spans several 98304 byte pages
#define FSIZE (BASE + 2 + BIG)

static lio_path_tuple_t tuple;
static int bad = 0;

static lio_fd_t *fopen_lio(const char *mode)
{
    lio_fd_t *fd = NULL;
    gop_sync_exec(lio_open_gop(tuple.lc, tuple.creds, tuple.path, lio_fopen_flags(mode), NULL, &fd, 60));
    if (fd == NULL) { fprintf(stderr, "open(%s) failed\n", mode); exit(2); }
    return(fd);
}

static void do_write(lio_fd_t *fd, const char *label, char *data, ex_off_t off, ex_off_t len, ex_off_t want_size)
{
    ex_off_t n = lio_write(fd, data + off, len, off, NULL);
    ex_off_t got = lio_size(fd);
    int ok = (n == len) && (got == want_size);
    printf("  %-30s off=%-8" PRId64 " len=%-7" PRId64 " wrote=%-7" PRId64 " size=%-8" PRId64 " want=%-8" PRId64 " %s\n",
        label, off, len, n, got, want_size, (ok) ? "ok" : "BAD");
    if (!ok) bad++;
}

static void do_check(lio_fd_t *fd, const char *label, char *data)
{
    char *buf = malloc(FSIZE);
    ex_off_t size = lio_size(fd);
    ex_off_t n;
    memset(buf, 0x55, FSIZE);
    n = lio_read(fd, buf, FSIZE, 0, NULL);
    int ok = (size == FSIZE) && (n == FSIZE) && (memcmp(buf, data, FSIZE) == 0);
    printf("  %-30s size=%" PRId64 " read=%" PRId64 " want=%d data %s\n", label, size, n, FSIZE, (ok) ? "ok" : "BAD");
    if (!ok) bad++;
    free(buf);
}

int main(int argc, char **argv)
{
    char *data;
    lio_fd_t *fd;
    ex_off_t i;

    lio_init(&argc, &argv);
    if (argc < 2) { fprintf(stderr, "usage: size_test LIO_COMMON_OPTIONS lio_file\n"); return(1); }
    tuple = lio_path_resolve(lio_gc->auto_translate, argv[argc-1]);
    if (tuple.is_lio == 0) { fprintf(stderr, "bad path\n"); return(1); }

    data = malloc(FSIZE);
    srand(4242);
    for (i=0; i<FSIZE; i++) data[i] = (rand() % 255) + 1;

    printf("One open:\n");
    fd = fopen_lio("w+");
    do_write(fd, "base", data, 0, BASE, BASE);
    do_write(fd, "1 byte at the end", data, BASE, 1, BASE+1);
    do_write(fd, "1 more byte at the end", data, BASE+1, 1, BASE+2);
    do_write(fd, "many pages at the end", data, BASE+2, BIG, FSIZE);
    do_write(fd, "10 bytes in the middle", data, BASE/2, 10, FSIZE);
    do_check(fd, "read back", data);
    if (gop_sync_exec(lio_close_gop(fd)) != OP_STATE_SUCCESS) { printf("  close FAILED\n"); bad++; }

    printf("Reopened:\n");
    fd = fopen_lio("r");
    do_check(fd, "read back", data);
    gop_sync_exec(lio_close_gop(fd));

    printf("RESULT: %s\n", (bad == 0) ? "PASS" : "FAIL");
    free(data);
    lio_path_release(&tuple);
    lio_shutdown();
    return((bad == 0) ? 0 : 1);
}
