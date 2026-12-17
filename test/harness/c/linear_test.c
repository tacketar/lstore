//** Tests the linear segment (src/lio/segment/linear.c) on the depots.  Nothing is made in LStore: each segment is
//** made in memory and allocated with the given resource query, and its allocations are removed at the end.
//** usage: linear_test [LIO options] QUERY template.ex3    Every check, on segments loaded from the template: an exnode
//**                                                       holding a linear segment with no blocks, plain or encrypted
//**        linear_test [LIO options] QUERY -new           The same, on segments from segment_linear_create()
//**        linear_test [LIO options] -use file.ex3 SIZE   Writes SIZE bytes into the linear segment in file.ex3, made
//**                                                       by mk_linear with that size, reads them back, then removes its
//**                                                       allocations.  The exnode holds caps, so nothing of it is printed
//** QUERY is a resource query like an exnode's query_default, without its escapes (linear_test.sh takes them out).
//** The checks, on a segment of 4 blocks of 64K, all written with 0's first:
//**   make     lio_segment_linear_make_gop() grows it to 4 blocks
//**   multi    3 ranges that each cross blocks, in one write and one read, then the read with a 4th range past the end
//**   write2, read2, span   2 ranges in one write or read.  In write2 and read2 each range is in one block
//**   grow race   reads of 2 ranges, the 2nd running past the end, while another thread grows the segment a block at a
//**            time (60 blocks).  Each read has to work and bring back the data
//**   past-end   a read of a range that runs well past the allocated end, then a range in it.  The 2nd range's data has
//**            to land after all of the 1st range in the buffer
//**   bad grow   the query is swapped for one no depot matches, then writes that need a grow: one past the end, one that
//**            crosses it, and 2 ranges with only the 1st in the segment.  Each has to fail, write nothing and leave the
//**            size alone.  Then a write that fits has to work
//**   failed write size   on a 2nd segment, with its allocations removed so the depots fail the write, a write past the
//**            used size but inside the segment's blocks has to fail and leave the size alone
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>
#include <gop/gop.h>
#include <tbx/transfer_buffer.h>
#include <lio/lio.h>
#include <lio/segment.h>
#include <lio/rs.h>
#include <lio/ex3.h>

#define BLOCK 65536
#define TOTAL (4*BLOCK)
#define NGROW 60            //** Blocks the grow race adds
#define TMO 60
#define BAD_QUERY "simple:1:rid_key:1:ht_no_such_rid:1"   //** An exact resource ID no depot has

static int nwrong = 0, nchecks = 0;
static const char *src = NULL;      //** The template, or NULL for segment_linear_create()

static volatile int grow_stop = 0, race_reads = 0;
static lio_segment_t *grow_seg = NULL;

//** One check: prints it and counts it
static void result(int ok, const char *what, const char *detail)
{
    nchecks++;
    printf("  %-44s %s%s%s\n", what, ok ? "ok" : "WRONG", detail[0] ? ": " : "", detail);
    if (!ok) { nwrong++; printf("  WRONG  %s\n", what); }
}

static const char *ok_str(int err) { return((err == OP_STATE_SUCCESS) ? "worked" : "failed"); }

static int rw(lio_segment_t *seg, int write, int n, ex_tbx_iovec_t *ex, char *buf, ex_off_t len)
{
    tbx_tbuf_t tb;
    tbx_tbuf_single(&tb, len, buf);
    return(gop_sync_exec((write) ? segment_write(seg, lio_gc->da, NULL, n, ex, &tb, 0, TMO) : segment_read(seg, lio_gc->da, NULL, n, ex, &tb, 0, TMO)));
}

//** A read or write and its data: the op has to work and the data has to match
static void check_data(const char *what, const char *got, const char *want, int len, int err)
{
    char detail[128];
    int i;
    for (i=0; (i<len) && (got[i] == want[i]); i++) {}
    if (i == len) {
        snprintf(detail, sizeof(detail), "op %s, data right", ok_str(err));
    } else {
        snprintf(detail, sizeof(detail), "op %s, data wrong from byte %d", ok_str(err), i);
    }
    result((err == OP_STATE_SUCCESS) && (i == len), what, detail);
}

//** A new empty segment from the template or segment_linear_create().  *ex gets the template's exnode, which owns it
static lio_segment_t *new_seg(lio_exnode_t **ex)
{
    lio_segment_create_fn_t screate;
    lio_exnode_exchange_t *exp;

    *ex = NULL;
    if (src == NULL) {
        screate = lio_lookup_service(lio_gc->ess, SEG_SM_CREATE, SEGMENT_TYPE_LINEAR);
        return((screate) ? screate(lio_gc->ess) : NULL);
    }
    exp = lio_exnode_exchange_load_file((char *)src);
    if (exp == NULL) return(NULL);
    *ex = lio_exnode_create();
    if (lio_exnode_deserialize(*ex, exp, lio_gc->ess) != 0) {
        lio_exnode_exchange_destroy(exp);
        lio_exnode_destroy(*ex);
        *ex = NULL;
        return(NULL);
    }
    lio_exnode_exchange_destroy(exp);
    return(lio_exnode_default_get(*ex));
}

static void free_seg(lio_segment_t *seg, lio_exnode_t *ex)
{
    if (ex) {
        lio_exnode_destroy(ex);
    } else {
        tbx_obj_put(&seg->obj);
    }
}

//** Grows the segment a block at a time, waiting for a read to start after each.  It never shrinks, so no block is
//** freed while a read has its cap
static void *grower(void *arg)
{
    int *nrounds = (int *)arg;
    int k, seen;
    for (k=1; k<=NGROW; k++) {
        if (gop_sync_exec(lio_segment_truncate(grow_seg, lio_gc->da, TOTAL + (ex_off_t)k*BLOCK, TMO)) != OP_STATE_SUCCESS) { printf("  grow to %d blocks failed\n", 4+k); break; }
        (*nrounds)++;
        seen = race_reads;
        while (race_reads == seen) usleep(500);
    }
    grow_stop = 1;
    return(NULL);
}

//** -use: mk_linear's segment
static int use_mode(const char *fname, ex_off_t size)
{
    lio_exnode_exchange_t *exp;
    lio_exnode_t *ex;
    lio_segment_t *seg;
    ex_tbx_iovec_t m[2];
    char *w, *r, detail[128];
    ex_off_t half = size/2 + 1000;   //** The 2nd range goes 1st in the buffer
    int err, i;

    exp = lio_exnode_exchange_load_file((char *)fname);
    if (exp == NULL) { printf("Can't read %s\n", fname); return(2); }
    ex = lio_exnode_create();
    err = lio_exnode_deserialize(ex, exp, lio_gc->ess);
    lio_exnode_exchange_destroy(exp);
    if (err != 0) { printf("Can't load the exnode in %s\n", fname); lio_exnode_destroy(ex); return(2); }
    seg = lio_exnode_default_get(ex);
    if (seg == NULL) { printf("No default segment in %s\n", fname); lio_exnode_destroy(ex); return(2); }

    printf("mk_linear's segment, %ld bytes\n", (long)size);
    snprintf(detail, sizeof(detail), "type %s, size %ld", seg->header.type, (long)segment_size(seg));
    result((strcmp(seg->header.type, SEGMENT_TYPE_LINEAR) == 0) && (segment_size(seg) == 0), "a linear segment with nothing written", detail);

    w = malloc(size); r = malloc(size);
    for (i=0; i<size; i++) w[i] = (char)(i*13 + 5);
    ex_iovec_single(&m[0], half, size - half);
    ex_iovec_single(&m[1], 0, half);
    err = rw(seg, 1, 2, m, w, size);
    memset(r, 0x5A, size);
    i = rw(seg, 0, 2, m, r, size);
    check_data("all of it in 2 ranges, written and read back", r, w, size, (err == OP_STATE_SUCCESS) ? i : err);
    snprintf(detail, sizeof(detail), "%ld", (long)segment_size(seg));
    result(segment_size(seg) == size, "size after the write", detail);
    free(w); free(r);

    err = gop_sync_exec(segment_remove(seg, lio_gc->da, TMO));
    result(err == OP_STATE_SUCCESS, "removed its allocations", "");
    lio_exnode_destroy(ex);
    return(0);
}

int main(int argc, char **argv)
{
    lio_segment_t *seg, *seg2;
    lio_exnode_t *ex, *ex2;
    rs_query_t *rq, *bad;
    ex_tbx_iovec_t m[4];
    char *zero, a[100], b[100], both[200], got[200], detail[256];
    int i, k, err, e, mode, made = 0;

    lio_init(&argc, &argv);
    if ((argc >= 4) && (strcmp(argv[1], "-use") == 0)) {
        if (use_mode(argv[2], atol(argv[3])) == 2) { lio_shutdown(); return(2); }
        printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchecks);
        lio_shutdown();
        return((nwrong == 0) ? 0 : 1);
    }
    if (argc < 3) {
        printf("usage: linear_test [LIO options] QUERY template.ex3|-new\n       linear_test [LIO options] -use file.ex3 SIZE\n");
        lio_shutdown();
        return(2);
    }
    src = (strcmp(argv[2], "-new") == 0) ? NULL : argv[2];
    rq = rs_query_parse(lio_gc->rs, argv[1]);
    seg = new_seg(&ex);
    if ((rq == NULL) || (seg == NULL)) {
        printf("%s\n", (rq == NULL) ? "Can't parse the query" : "Can't make the segment");
        lio_shutdown();
        return(2);
    }
    printf("segment from %s\n", (src) ? src : "segment_linear_create()");

    //** make
    err = gop_sync_exec(lio_segment_linear_make_gop(seg, lio_gc->da, rq, 1, BLOCK, TOTAL, TMO));
    result(err == OP_STATE_SUCCESS, "make: grown to 4 blocks of 64K", "");
    if (err != OP_STATE_SUCCESS) goto finished;
    made = 1;
    zero = calloc(1, TOTAL);
    ex_iovec_single(&m[0], 0, TOTAL);
    err = rw(seg, 1, 1, m, zero, TOTAL);
    free(zero);
    result(err == OP_STATE_SUCCESS, "make: 0's written over all of it", "");

    //** multi: [32768,98604) [98604,164150) [197608,230383), then 100 bytes well past the end
    {
        int len[4] = { BLOCK + 300, BLOCK + 10, BLOCK/2 + 7, 100 };
        ex_off_t off[4] = { BLOCK/2, BLOCK + BLOCK/2 + 300, 3*BLOCK + 1000, TOTAL + 64*BLOCK };
        int tot = 0;
        char *w, *r;
        for (k=0; k<3; k++) { ex_iovec_single(&m[k], off[k], len[k]); tot += len[k]; }
        ex_iovec_single(&m[3], off[3], len[3]);
        w = malloc(tot + 100); r = malloc(tot + 100);
        for (k=0; k<tot; k++) w[k] = (char)(k*7 + 3);
        printf("multi\n");
        err = rw(seg, 1, 3, m, w, tot);
        result(err == OP_STATE_SUCCESS, "one write of 3 ranges crossing blocks", ok_str(err));
        memset(r, 0x5A, tot); i = rw(seg, 0, 3, m, r, tot);
        check_data("one read of the 3", r, w, tot, i);
        memset(r, 0x5A, tot + 100); i = rw(seg, 0, 4, m, r, tot + 100);
        check_data("one read of the 3 and 1 past the end", r, w, tot, i);
        free(w); free(r);
    }

    //** write2, read2, span
    for (mode=0; mode<3; mode++) {
        ex_off_t offa = (mode == 2) ? BLOCK - 50 : 1000, offb = 2*BLOCK + 5000;
        for (i=0; i<100; i++) { a[i] = 'A' + (i+mode)%26; b[i] = 'a' + (i+mode)%26; }
        memcpy(both, a, 100); memcpy(both+100, b, 100);
        ex_iovec_single(&m[0], offa, 100); ex_iovec_single(&m[1], offb, 100);
        printf("%s: ranges at %ld and %ld\n", (mode == 0) ? "write2" : (mode == 1) ? "read2" : "span", (long)offa, (long)offb);
        if (mode != 1) {   //** One write of both, each read on its own
            e = rw(seg, 1, 2, m, both, 200);
            memset(got, 0x5A, 200); err = rw(seg, 0, 1, &m[0], got, 100);
            check_data("one write of both, 1st range read alone", got, a, 100, (e == OP_STATE_SUCCESS) ? err : e);
            memset(got, 0x5A, 200); err = rw(seg, 0, 1, &m[1], got, 100);
            check_data("one write of both, 2nd range read alone", got, b, 100, (e == OP_STATE_SUCCESS) ? err : e);
        }
        if (mode != 0) {   //** Each written alone, then one read of both
            e = rw(seg, 1, 1, &m[0], a, 100);
            if (e == OP_STATE_SUCCESS) e = rw(seg, 1, 1, &m[1], b, 100);
            memset(got, 0x5A, 200); err = rw(seg, 0, 2, m, got, 200);
            if (e != OP_STATE_SUCCESS) err = e;
            check_data("one read of both, 1st range", got, a, 100, err);
            check_data("one read of both, 2nd range", got+100, b, 100, err);
        }
    }

    //** grow race.  Bytes 0-999 are still 0's, and the range in the segment goes 1st
    {
        pthread_t th;
        int nrounds = 0, nreads = 0, nfail = 0, nbad = 0;
        ex_off_t big = TOTAL + (ex_off_t)NGROW*BLOCK;
        char *r = malloc(big + TOTAL), *z = calloc(1, 1000);
        printf("grow race\n");
        grow_seg = seg; grow_stop = 0; race_reads = 0;
        pthread_create(&th, NULL, grower, &nrounds);
        while (!grow_stop) {
            ex_iovec_single(&m[0], 0, TOTAL);
            ex_iovec_single(&m[1], 0, big);
            memset(r, 0x5A, big + TOTAL);
            if (rw(seg, 0, 2, m, r, big + TOTAL) != OP_STATE_SUCCESS) nfail++;
            if ((memcmp(r, z, 1000) != 0) || (memcmp(r + TOTAL, z, 1000) != 0)) nbad++;
            nreads++;
            race_reads = nreads;
        }
        pthread_join(th, NULL);
        snprintf(detail, sizeof(detail), "%d reads while it grew %d blocks, %d failed, %d with wrong data", nreads, nrounds, nfail, nbad);
        result((nrounds == NGROW) && (nreads >= NGROW) && (nfail == 0) && (nbad == 0), "reads while it grows", detail);
        free(r); free(z);
    }

    //** past-end: the allocations end at TOTAL + NGROW blocks
    {
        ex_off_t end = TOTAL + (ex_off_t)NGROW*BLOCK, past = 64*BLOCK, at;
        char pat[100], *r = malloc(BLOCK + past + 100);
        printf("past-end\n");
        for (k=0; k<100; k++) pat[k] = 'P' + k%10;
        ex_iovec_single(&m[0], 1000, 100);
        e = rw(seg, 1, 1, m, pat, 100);
        ex_iovec_single(&m[0], end - BLOCK, BLOCK + past);
        ex_iovec_single(&m[1], 1000, 100);
        memset(r, 0x5A, BLOCK + past + 100);
        err = rw(seg, 0, 2, m, r, BLOCK + past + 100);
        for (at=0; (at <= BLOCK + past) && (memcmp(r + at, pat, 100) != 0); at++) {}
        snprintf(detail, sizeof(detail), "op %s, at buffer offset %ld of %ld", ok_str((e == OP_STATE_SUCCESS) ? err : e), (long)at, (long)(BLOCK + past));
        result((e == OP_STATE_SUCCESS) && (err == OP_STATE_SUCCESS) && (at == BLOCK + past), "the range after one past the end", detail);
        free(r);
    }

    //** bad grow
    bad = rs_query_parse(lio_gc->rs, BAD_QUERY);
    {
        ex_off_t sz = segment_size(seg), end = TOTAL + (ex_off_t)NGROW*BLOCK, far = end + 200*BLOCK;
        ex_tbx_iovec_t tail;
        char old[100], neww[200], oldtail[50], gottail[50];
        const char *what[3] = { "a write past the end", "a write crossing the end", "2 ranges, only the 1st fits" };
        int same, tail_same;

        printf("bad grow\n");
        err = gop_sync_exec(lio_segment_linear_make_gop(seg, lio_gc->da, bad, 1, BLOCK, -1, TMO));  //** -1 only swaps the query
        result(err == OP_STATE_SUCCESS, "query swapped for one no depot matches", "");
        ex_iovec_single(&m[0], 1000, 100);
        rw(seg, 0, 1, m, old, 100);
        ex_iovec_single(&tail, end - 50, 50);   //** The part of the crossing write that's in the segment
        rw(seg, 0, 1, &tail, oldtail, 50);
        for (k=0; k<200; k++) neww[k] = 'z' - k%26;
        for (k=0; k<3; k++) {
            if (k == 0) {
                ex_iovec_single(&m[0], far, 100); e = rw(seg, 1, 1, m, neww, 100);
            } else if (k == 1) {
                ex_iovec_single(&m[0], end - 50, 100); e = rw(seg, 1, 1, m, neww, 100);
            } else {
                ex_iovec_single(&m[0], 1000, 100); ex_iovec_single(&m[1], far, 100); e = rw(seg, 1, 2, m, neww, 200);
            }
            ex_iovec_single(&m[0], 1000, 100);
            memset(got, 0x5A, 100); rw(seg, 0, 1, m, got, 100);
            memset(gottail, 0x5A, 50); rw(seg, 0, 1, &tail, gottail, 50);
            same = (memcmp(got, old, 100) == 0);
            tail_same = (memcmp(gottail, oldtail, 50) == 0);
            snprintf(detail, sizeof(detail), "op %s, size %ld of %ld, %s, %s", ok_str(e), (long)segment_size(seg), (long)sz,
                     same ? "bytes 1000-1099 kept" : "bytes 1000-1099 CHANGED", tail_same ? "last 50 in the segment kept" : "last 50 in the segment CHANGED");
            result((e != OP_STATE_SUCCESS) && (segment_size(seg) == sz) && same && tail_same, what[k], detail);
        }
        ex_iovec_single(&m[0], 1000, 100);
        e = rw(seg, 1, 1, m, neww, 100);
        memset(got, 0x5A, 100); i = rw(seg, 0, 1, m, got, 100);
        check_data("a write that fits, read back", got, neww, 100, (e == OP_STATE_SUCCESS) ? i : e);
    }
    if (bad) rs_query_destroy(lio_gc->rs, bad);

finished:
    err = gop_sync_exec(segment_remove(seg, lio_gc->da, TMO));
    printf("removing the allocations: %s\n", (err == OP_STATE_SUCCESS) ? "ok" : "failed");
    free_seg(seg, ex);

    //** failed write size, on a segment of its own
    if (made) {   //** Not if the 1st segment couldn't be made
        printf("failed write size\n");
        seg2 = new_seg(&ex2);
        if (seg2 == NULL) {
            result(0, "a 2nd segment", "can't make it");
        } else {
            err = gop_sync_exec(lio_segment_linear_make_gop(seg2, lio_gc->da, rq, 1, BLOCK, TOTAL, TMO));
            e = gop_sync_exec(segment_remove(seg2, lio_gc->da, TMO));
            result((err == OP_STATE_SUCCESS) && (e == OP_STATE_SUCCESS), "a 2nd segment made, its allocations removed", "");
            if ((err == OP_STATE_SUCCESS) && (e == OP_STATE_SUCCESS)) {
                memset(got, 'q', 50);
                ex_iovec_single(&m[0], 1000, 50);
                e = rw(seg2, 1, 1, m, got, 50);
                snprintf(detail, sizeof(detail), "op %s, size %ld", ok_str(e), (long)segment_size(seg2));
                result((e != OP_STATE_SUCCESS) && (segment_size(seg2) == 0), "a write the depots fail leaves the size", detail);
            }
            free_seg(seg2, ex2);
        }
    }

    rs_query_destroy(lio_gc->rs, rq);
    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchecks);
    lio_shutdown();
    return((nwrong == 0) ? 0 : 1);
}
