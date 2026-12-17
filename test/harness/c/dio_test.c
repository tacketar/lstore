//** Tests lio_read_ex() with ranges that run past the end of the buffer, which read only what fits, on the cache's
//** direct I/O paths.  Run it 3 ways (run_io.sh does): with the config as it is, where these reads go through the cache
//** pages, with --ini-hint-replace cache-amp-cluster/min_direct=512ki so the big ranges go direct, and with
//** --ini-hint-replace lio/cache=cache-direct, where everything does.
//** usage: dio_test [LIO options] @:path      Makes a 10 MiB file at path and leaves it for the caller to remove
//** Each 8 byte word of the file holds its offset, so a wrong word says where it came from.  "Its start is cached"
//** means a small read of the range's 1st page comes first.  Then the 1st part of the range comes from the cache and
//** the rest is read directly, from further on in the buffer.
//**   whole    a 2 MiB range into a 1 MiB buffer.  It returns 1 MiB, the data at the range's start
//**   past     1 MiB, then 1.5 MiB with its start cached, into a 2 MiB buffer.  The 2nd range gets the last 1 MiB
//**   boff     1.5 MiB with its start cached into a 1.5 MiB buffer from 512 KiB in.  It gets 1 MiB and the bytes
//**            before 512 KiB are left alone
//**   none     1 MiB fills the 1 MiB buffer and a 2nd range has no room.  It returns 1 MiB
//**   fits     1.25 MiB with its start cached into a buffer that holds all of it
//**   write    1 MiB written with its start cached, then read back with the bytes on either side
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <gop/gop.h>
#include <tbx/transfer_buffer.h>
#include <lio/lio.h>

#define KI 1024LL
#define MI (1024LL*1024)
#define FSIZE (10*MI)
#define FILL 0x5A
#define TAG_FILE  0x55ULL       //** The top byte of each word, so a word that isn't file data stands out
#define TAG_WRITE 0x66ULL       //** And for the write case's data

static int nwrong = 0, nchecks = 0;
static lio_path_tuple_t t;

//** Byte i of the file: each 8 byte word is its offset with the tag in the top byte
static char pat(ex_off_t i, uint64_t tag) { uint64_t w = (uint64_t)(i - (i%8)) | (tag << 56); return((char)((w >> (8*(i%8))) & 0xff)); }

static void result(int ok, const char *what, const char *detail)
{
    nchecks++;
    printf("  %-62s %s%s%s\n", what, ok ? "ok" : "WRONG", detail[0] ? ": " : "", detail);
    if (!ok) { nwrong++; printf("  WRONG  %s\n", what); }
}

static lio_fd_t *fopen_lio(const char *mode)
{
    lio_fd_t *fd = NULL;
    gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags(mode), NULL, &fd, 60));
    if (!fd) { printf("open(%s, %s) failed\nRESULT: FAIL (1 wrong of 1)\n", t.path, mode); exit(1); }
    return(fd);
}

//** Caches the page holding off with a small read
static void prime(lio_fd_t *fd, ex_off_t off)
{
    char b[32*KI];
    lio_read(fd, b, sizeof(b), off - (off % (4*KI)), NULL);
}

//** What the word at or after buffer byte p holds, for the message.  p is file offset fo, and words start where the
//** file's do
static void where(char *b, ex_off_t bsize, ex_off_t p, ex_off_t fo, char *s, int ns)
{
    uint64_t w;

    p += (8 - (fo % 8)) % 8;
    s[0] = 0;
    if (p + 8 > bsize) return;
    memcpy(&w, b + p, 8);
    if ((w >> 56) == TAG_FILE) {
        snprintf(s, ns, ", the next word holds file offset %lu", (unsigned long)(w & 0x00ffffffffffffffULL));
    } else if ((w >> 56) == TAG_WRITE) {
        snprintf(s, ns, ", the next word holds written offset %lu", (unsigned long)(w & 0x00ffffffffffffffULL));
    } else {
        snprintf(s, ns, ", the next word isn't file data");
    }
}

//** lio_read_ex() of the ranges into a buffer of bsize bytes from boff.  What fits of each range has to be there in
//** order, the return has to be how much that is, and the bytes before boff have to be left alone.
static void read_case(const char *what, lio_fd_t *fd, int n_iov, ex_tbx_iovec_t *ex, ex_off_t boff, ex_off_t bsize)
{
    char *b = malloc(bsize), detail[256], from[96];
    ex_off_t at = boff, i, k, bad = -1, badfo = 0, want;
    tbx_tbuf_t tb;
    int n;

    memset(b, FILL, bsize);
    tbx_tbuf_single(&tb, bsize, b);
    n = lio_read_ex(fd, n_iov, ex, &tb, boff, NULL);
    for (k=0; k<n_iov; k++) {
        for (i=0; (i<ex[k].len) && (at < bsize); i++, at++) {
            if ((bad < 0) && (b[at] != pat(ex[k].offset + i, TAG_FILE))) { bad = at; badfo = ex[k].offset + i; }
        }
    }
    want = at - boff;
    for (i=0; (i<boff) && (bad < 0); i++) if (b[i] != FILL) bad = i;
    if (bad < 0) {
        snprintf(detail, sizeof(detail), "returned %d, data right", n);
    } else if (bad < boff) {
        snprintf(detail, sizeof(detail), "returned %d, buffer byte %ld before boff changed", n, (long)bad);
    } else {
        where(b, bsize, bad, badfo, from, sizeof(from));
        snprintf(detail, sizeof(detail), "returned %d, wrong from buffer byte %ld, file offset %ld%s", n, (long)bad, (long)badfo, from);
    }
    if (n != want) snprintf(detail + strlen(detail), sizeof(detail) - strlen(detail), ", not %ld", (long)want);
    result((n == want) && (bad < 0), what, detail);
    free(b);
}

int main(int argc, char **argv)
{
    lio_fd_t *fd;
    ex_tbx_iovec_t ex[2];
    char *w, detail[256], from[96];
    ex_off_t i, off, len, bad;
    int n;

    lio_init(&argc, &argv);
    if (argc < 2) { printf("usage: dio_test [LIO options] @:path\n"); return(2); }
    t = lio_path_resolve(lio_gc->auto_translate, argv[1]);

    w = malloc(FSIZE);
    for (i=0; i<FSIZE; i++) w[i] = pat(i, TAG_FILE);
    fd = fopen_lio("w+");
    n = lio_write(fd, w, FSIZE, 0, NULL);
    gop_sync_exec(lio_close_gop(fd));
    if (n != FSIZE) { printf("Writing the file returned %d\nRESULT: FAIL (1 wrong of 1)\n", n); return(1); }

    fd = fopen_lio("r+");
    ex_iovec_single(&ex[0], 100000, 2*MI);
    read_case("whole: 2 MiB into a 1 MiB buffer", fd, 1, ex, 0, MI);

    ex_iovec_single(&ex[0], 0, MI); ex_iovec_single(&ex[1], 2*MI + 512*KI + 5000, MI + 512*KI);
    prime(fd, ex[1].offset);
    read_case("past: 1 MiB, then 1.5 MiB into the 1 MiB left", fd, 2, ex, 0, 2*MI);

    ex_iovec_single(&ex[0], 4*MI + 512*KI + 3000, MI + 512*KI);
    prime(fd, ex[0].offset);
    read_case("boff: 1.5 MiB into a 1.5 MiB buffer from 512 KiB in", fd, 1, ex, 512*KI, MI + 512*KI);

    ex_iovec_single(&ex[0], 0, MI); ex_iovec_single(&ex[1], 7*MI, 256*KI);
    read_case("none: the 2nd range has no room", fd, 2, ex, 0, MI);

    ex_iovec_single(&ex[0], 6*MI + 256*KI + 777, MI + 256*KI);
    prime(fd, ex[0].offset);
    read_case("fits: 1.25 MiB with its start cached", fd, 1, ex, 0, MI + 256*KI);

    //** The write.  The new data has its own tag so it can't be mistaken for the old
    off = 8*MI + 1234; len = MI;
    prime(fd, off);
    for (i=0; i<len; i++) w[i] = pat(off + i, TAG_WRITE);
    n = lio_write(fd, w, len, off, NULL);
    if (n != len) {
        snprintf(detail, sizeof(detail), "returned %d", n);
        result(0, "write: 1 MiB with its start cached", detail);
    } else {
        ex_off_t lo = off - 8*KI, rlen = len + 16*KI;
        n = lio_read(fd, w, rlen, lo, NULL);
        for (i=0, bad=-1; (i<rlen) && (bad < 0); i++) {
            if (w[i] != pat(lo + i, ((lo + i >= off) && (lo + i < off + len)) ? TAG_WRITE : TAG_FILE)) bad = i;
        }
        if (bad >= 0) where(w, rlen, bad, lo + bad, from, sizeof(from));
        if (bad < 0) {
            snprintf(detail, sizeof(detail), "read back %d, data right", n);
        } else {
            snprintf(detail, sizeof(detail), "read back %d, wrong at file offset %ld%s", n, (long)(lo + bad), from);
        }
        result((n == rlen) && (bad < 0), "write: 1 MiB with its start cached, then read back", detail);
    }
    gop_sync_exec(lio_close_gop(fd));
    free(w);

    lio_path_release(&t);
    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchecks);
    lio_shutdown();
    return((nwrong == 0) ? 0 : 1);
}
