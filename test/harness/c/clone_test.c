//** Copy a file whose newest data is still dirty in this process's cache, and check the copy has that data.
//** usage: clone_test LIO_COMMON_OPTIONS src_file dest_file partial_dest_file

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <gop/gop.h>
#include <lio/lio.h>

#define BASE   3000000   //** Above dev2's 1 MiB small file limit so the files live in the segment
#define OVOFF  1000000   //** Overwrite in the middle
#define OVLEN  500000
#define GROW   1000000   //** Then grow past the end
#define PART   2000000   //** Length of the partial range copy

static lio_path_tuple_t src, dst, part;
static int bad = 0;

static lio_fd_t *fopen_lio(lio_path_tuple_t *t, const char *mode)
{
    lio_fd_t *fd = NULL;
    gop_sync_exec(lio_open_gop(t->lc, t->creds, t->path, lio_fopen_flags(mode), NULL, &fd, 60));
    if (fd == NULL) { fprintf(stderr, "open(%s, %s) failed\n", t->path, mode); exit(2); }
    return(fd);
}

static void fclose_lio(lio_fd_t *fd)
{
    if (gop_sync_exec(lio_close_gop(fd)) != OP_STATE_SUCCESS) { printf("  close FAILED\n"); bad++; }
}

static void wr(lio_fd_t *fd, char *data, ex_off_t off, ex_off_t len)
{
    if (lio_write(fd, data + off, len, off, NULL) != len) { printf("  write off=%" PRId64 " FAILED\n", off); bad++; }
}

//** Reopens the file and compares it with want[0, size)
static int check(lio_path_tuple_t *t, const char *label, char *want, ex_off_t size)
{
    lio_fd_t *fd = fopen_lio(t, "r");
    ex_off_t got = lio_size(fd), n, i, nbad = 0, first = -1;
    char *buf = malloc(size+1);
    memset(buf, 0x55, size+1);
    n = lio_read(fd, buf, size, 0, NULL);
    for (i=0; i<size; i++) if (buf[i] != want[i]) { nbad++; if (first == -1) first = i; }
    fclose_lio(fd);
    int ok = (got == size) && (n == size) && (nbad == 0);
    printf("  %-44s size=%" PRId64 " want=%" PRId64 " read=%" PRId64 " bad_bytes=%" PRId64, label, got, size, n, nbad);
    if (nbad) printf(" first_bad=%" PRId64, first);
    printf(" %s\n", (ok) ? "ok" : "BAD");
    free(buf);
    return(ok);
}

static void copy(lio_fd_t *sfd, lio_fd_t *dfd, ex_off_t len)
{
    if (gop_sync_exec(lio_cp_lio2lio_gop(sfd, dfd, 0, NULL, 0, 0, len, 0, NULL)) != OP_STATE_SUCCESS) { printf("  copy FAILED\n"); bad++; }
}

int main(int argc, char **argv)
{
    char *data, *want;
    lio_fd_t *sfd, *dfd;
    ex_off_t i;
    int n;

    lio_init(&argc, &argv);
    if (argc < 4) { fprintf(stderr, "usage: clone_test LIO_COMMON_OPTIONS src_file dest_file partial_dest_file\n"); return(1); }
    src = lio_path_resolve(lio_gc->auto_translate, argv[argc-3]);
    dst = lio_path_resolve(lio_gc->auto_translate, argv[argc-2]);
    part = lio_path_resolve(lio_gc->auto_translate, argv[argc-1]);

    n = BASE + GROW;
    data = malloc(n);   //** Original contents
    want = malloc(n);   //** Contents after the cached writes
    srand(777);
    for (i=0; i<n; i++) data[i] = (rand() % 255) + 1;
    for (i=0; i<n; i++) want[i] = (rand() % 255) + 1;
    memcpy(want, data, OVOFF);
    memcpy(want + OVOFF + OVLEN, data + OVOFF + OVLEN, BASE - OVOFF - OVLEN);

    //** The source starts out flushed
    sfd = fopen_lio(&src, "w+"); wr(sfd, data, 0, BASE); fclose_lio(sfd);

    printf("Test 1: overwrite the middle of the source in the cache, then copy it\n");
    sfd = fopen_lio(&src, "r+");
    wr(sfd, want, OVOFF, OVLEN);
    dfd = fopen_lio(&dst, "w+");
    copy(sfd, dfd, -1);
    fclose_lio(dfd);
    if (!check(&dst, "copy has the cached overwrite", want, BASE)) bad++;

    printf("Test 2: grow the source in the cache, then copy it\n");
    wr(sfd, want, BASE, GROW);
    dfd = fopen_lio(&dst, "w+");
    copy(sfd, dfd, -1);
    fclose_lio(dfd);
    if (!check(&dst, "copy has the cached growth", want, BASE+GROW)) bad++;
    fclose_lio(sfd);
    if (!check(&src, "source itself", want, BASE+GROW)) bad++;

    printf("Observation (not part of the result): copy only the first %d bytes\n", PART);
    sfd = fopen_lio(&src, "r");
    dfd = fopen_lio(&part, "w+");
    copy(sfd, dfd, PART);
    fclose_lio(dfd);
    fclose_lio(sfd);
    check(&part, "partial copy", want, PART);

    printf("RESULT: %s\n", (bad == 0) ? "PASS" : "FAIL");
    free(data); free(want);
    lio_path_release(&src); lio_path_release(&dst); lio_path_release(&part);
    lio_shutdown();
    return((bad == 0) ? 0 : 1);
}
