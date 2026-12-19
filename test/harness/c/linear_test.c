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
//**   grow faults   each on a segment of its own, with the data service's calls wrapped so chosen ones fail here and never
//**            reach a depot.  The last block can't be grown: a new block has to start at its end.  Every 2nd allocation on
//**            the 1st resource fails, then all of them on the 1st 2, then the write of a new block's last byte: only the
//**            failed blocks can be tried again, on another resource, and a block that can't be written is removed.  Some
//**            work and then none do: the grow gives up without trying every resource, removes the ones that worked and leaves the segment as it was
//**   save     a segment with 400 blocks is saved with all of them, each line right
//**   clone    onto a segment that has data, also when half the 1st resource's allocations fail, and of one with no blocks
//**   inspect  4 blocks on 4 resources, 1 of them tried again, pass the placement check.  A full check reads every byte of the blocks, also with a buffer 1 byte short of a block, and one of a
//**            segment with no blocks works.  One with no buffer fails without reading
//**   missing blocks   with a block line taken out of the saved text, an inspect and any read or write that touches the
//**            missing part fail, and nothing is written.  A read past the end fails but isn't counted as a read error
//**   placement   a grow puts many blocks on a few resources, so a check passes and a repair moves nothing
//**   repair   with a query that rules out a resource, a check fails and a full repair moves just the blocks on it, and
//**            reads the moved ones.  After that a check passes.  32 blocks are also moved with some allocations failing
//**   rebalance   a repair told to move some space off a resource moves at least that much, and works if there's nowhere
//**            to move it to
//**   block layout   blocks past the size in the exnode raise the size, so a write doesn't add more on top of them, and a
//**            check fails if 2 blocks have the same range
//**   empty    reads and writes of 0 bytes work and do nothing, also next to ranges with data
//**   name     a segment name with characters that are escaped is the same after each save and load
//**   failed removes   shrinking a segment fails if an allocation can't be removed, but emptying it works
//**   cap offset   a block that starts inside its allocation is grown and shrunk with its data kept
//**   shrink race  a segment is shrunk and grown while another thread reads it.  Each read has to work.  Then a read of the
//**            last block is held up once its data starts to arrive, and a shrink that drops that block has to wait for it
//**   bad exnodes  a block line that's cut short or doesn't add up, and counts and sizes of 0, can't be loaded.  A negative used size is 0
//**   failed write size   on a 2nd segment, with its allocations removed so the depots fail the write, a write past the
//**            used size but inside the segment's blocks has to fail, leave the size alone and count as 1 write error
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>
#include <gop/gop.h>
#include <tbx/string_token.h>
#include <tbx/transfer_buffer.h>
#include <lio/lio.h>
#include <lio/segment.h>
#include <lio/rs.h>
#include <lio/ds.h>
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

//** The grow faults: what to fail, and what was asked for.  One grow runs at a time, but its calls come from other threads
#define MAX_RES 4096
static struct {
    pthread_mutex_t lock;
    int truncate;         //** Fail every truncate
    int n_res;            //** Fail allocations on the 1st n_res resources asked for (-1 is all of them)...
    int every;            //** ...but just every Nth one
    int good_first;       //** Let this many allocations work first, whatever the resource
    int writes;           //** Fail this many writes of 1 byte
    int any_writes;       //** Fail this many writes of any size
    int removes;          //** Say every remove failed.  They're still done, so nothing is left on the depots
    int n_alloc, n_failed, n_trunc, n_remove, n_seen;
    char *seen[MAX_RES];  //** The resources asked for, in order
} flt = { PTHREAD_MUTEX_INITIALIZER };
static lio_ds_allocate_fn_t real_allocate;
static lio_ds_truncate_fn_t real_truncate;
static lio_ds_write_fn_t real_write;
static lio_ds_remove_fn_t real_remove;

static gop_op_generic_t *flt_allocate(lio_data_service_fn_t *ds, char *res, data_attr_t *attr, ds_int_t size, data_cap_set_t *caps, int timeout)
{
    int i, fail;
    pthread_mutex_lock(&flt.lock);
    for (i=0; (i<flt.n_seen) && (strcmp(flt.seen[i], res) != 0); i++) {}
    if ((i == flt.n_seen) && (i < MAX_RES)) flt.seen[flt.n_seen++] = strdup(res);
    flt.n_alloc++;
    fail = (flt.n_alloc > flt.good_first) && ((flt.n_res == -1) || (i < flt.n_res)) && ((flt.n_alloc % flt.every) == 0);
    if (fail) flt.n_failed++;
    pthread_mutex_unlock(&flt.lock);
    return((fail) ? gop_dummy(gop_failure_status) : real_allocate(ds, res, attr, size, caps, timeout));
}

static gop_op_generic_t *flt_truncate(lio_data_service_fn_t *ds, data_attr_t *attr, data_cap_t *mcap, ex_off_t new_size, int timeout)
{
    __sync_fetch_and_add(&flt.n_trunc, 1);
    return((flt.truncate) ? gop_dummy(gop_failure_status) : real_truncate(ds, attr, mcap, new_size, timeout));
}

static gop_op_generic_t *flt_write(lio_data_service_fn_t *ds, data_attr_t *attr, data_cap_t *wcap, ds_int_t off, tbx_tbuf_t *tb, ex_off_t boff, ex_off_t len, int timeout)
{
    int fail = 0;
    pthread_mutex_lock(&flt.lock);
    if ((len == 1) && (flt.writes > 0)) { flt.writes--; fail = 1; }
    if ((!fail) && (flt.any_writes > 0)) { flt.any_writes--; fail = 1; }
    pthread_mutex_unlock(&flt.lock);
    return((fail) ? gop_dummy(gop_failure_status) : real_write(ds, attr, wcap, off, tb, boff, len, timeout));
}

static gop_op_generic_t *flt_remove(lio_data_service_fn_t *ds, data_attr_t *attr, data_cap_t *mcap, int timeout)
{
    __sync_fetch_and_add(&flt.n_remove, 1);
    if (flt.removes) {
        gop_sync_exec(real_remove(ds, attr, mcap, timeout));
        return(gop_dummy(gop_failure_status));
    }
    return(real_remove(ds, attr, mcap, timeout));
}

//** Wraps or unwraps the data service's calls.  Wrapping clears the faults and the counts
static void faults(int on)
{
    int i;
    if (on) {
        for (i=0; i<flt.n_seen; i++) free(flt.seen[i]);
        flt.truncate = flt.n_res = flt.good_first = flt.writes = flt.any_writes = flt.removes = 0;
        flt.every = 1;
        flt.n_alloc = flt.n_failed = flt.n_trunc = flt.n_remove = flt.n_seen = 0;
        real_allocate = lio_gc->ds->allocate;  lio_gc->ds->allocate = flt_allocate;
        real_truncate = lio_gc->ds->truncate;  lio_gc->ds->truncate = flt_truncate;
        real_write = lio_gc->ds->write;        lio_gc->ds->write = flt_write;
        real_remove = lio_gc->ds->remove;      lio_gc->ds->remove = flt_remove;
    } else {
        lio_gc->ds->allocate = real_allocate;
        lio_gc->ds->truncate = real_truncate;
        lio_gc->ds->write = real_write;
        lio_gc->ds->remove = real_remove;
    }
}

//** Grows a segment with faults, then checks the counts and that all its data can be written and read
#define FB 8             //** Blocks the grow adds
#define FBLOCK (2*BLOCK) //** Their size.  Half of one is still a whole encryption stripe, so the last block can be short
static void fault_mode(rs_query_t *rq)
{
    const char *what[5] = { "the last block can't grow", "every 2nd allocation on a resource fails", "2 resources fail every allocation",
                            "the last byte of 2 blocks can't be written", "some allocations work, then none do" };
    lio_segment_t *seg;
    lio_exnode_t *ex;
    ex_tbx_iovec_t m;
    ex_off_t start, end;
    char *w, *r, detail[256], head[64];
    int mode, err, e, i, ok, same;

    printf("grow faults\n");
    w = malloc((2+FB)*FBLOCK); r = malloc((2+FB)*FBLOCK);
    for (mode=0; mode<5; mode++) {
        seg = new_seg(&ex);
        if (seg == NULL) { result(0, what[mode], "can't make the segment"); continue; }
        start = FBLOCK + FBLOCK/2;   //** The last block is half a block
        if ((mode > 0) && (mode < 4)) start = 2*FBLOCK;   //** Full, so only new blocks are needed
        end = start + FB*FBLOCK;
        err = gop_sync_exec(lio_segment_linear_make_gop(seg, lio_gc->da, rq, 1, FBLOCK, start, TMO));
        for (i=0; i<end; i++) w[i] = (char)(i*11 + mode);
        ex_iovec_single(&m, 0, start);
        if (err == OP_STATE_SUCCESS) err = rw(seg, 1, 1, &m, w, start);
        if (err != OP_STATE_SUCCESS) {
            result(0, what[mode], "can't make the segment's 1st blocks");
            gop_sync_exec(segment_remove(seg, lio_gc->da, TMO));
            free_seg(seg, ex);
            continue;
        }

        faults(1);
        if (mode == 0) flt.truncate = 1;
        if (mode == 1) { flt.n_res = 1; flt.every = 2; }
        if (mode == 2) flt.n_res = 2;
        if (mode == 3) flt.writes = 2;
        if (mode == 4) { flt.n_res = -1; flt.good_first = 3; }
        err = gop_sync_exec(lio_segment_truncate(seg, lio_gc->da, end, TMO));
        faults(0);

        ok = 0;
        switch (mode) {
            case 0: ok = (flt.n_trunc == 1) && (flt.n_alloc == FB) && (flt.n_remove == 0); break;
            case 1: ok = (flt.n_failed == FB/2) && (flt.n_alloc == FB + FB/2) && (flt.n_seen == 2) && (flt.n_remove == 0); break;
            case 2: ok = (flt.n_failed == 2*FB) && (flt.n_alloc == 3*FB) && (flt.n_seen == 3) && (flt.n_remove == 0); break;
            case 3: ok = (flt.n_alloc == FB + 2) && (flt.n_seen == 2) && (flt.n_remove == 2); break;
            case 4: ok = (flt.n_trunc == 1) && (flt.n_alloc > FB) && (flt.n_seen <= 50) && (flt.n_alloc - flt.n_failed == 3) && (flt.n_remove == 3); break;
        }
        snprintf(head, sizeof(head), "grow %s", ok_str(err));
        snprintf(detail, sizeof(detail), "%s, %d allocations on %d resources, %d failed, %d truncates, %d removed", head, flt.n_alloc, flt.n_seen, flt.n_failed, flt.n_trunc, flt.n_remove);
        result(ok && ((err == OP_STATE_SUCCESS) == (mode < 4)), what[mode], detail);

        //** What was there is kept.  Then the faults are gone, so a write of all of it has to work, growing it if needed
        ex_iovec_single(&m, 0, start);
        memset(r, 0x5A, start);
        e = rw(seg, 0, 1, &m, r, start);
        same = (e == OP_STATE_SUCCESS) && (memcmp(r, w, start) == 0);
        for (i=0; i<end; i++) w[i] = (char)(i*17 + 3 + mode);
        ex_iovec_single(&m, 0, end);
        err = rw(seg, 1, 1, &m, w, end);
        memset(r, 0x5A, end);
        e = rw(seg, 0, 1, &m, r, end);
        snprintf(detail, sizeof(detail), "old data %s, write %s, read %s, data %s", (same) ? "kept" : "LOST", ok_str(err), ok_str(e), (memcmp(r, w, end) == 0) ? "right" : "wrong");
        result(same && (err == OP_STATE_SUCCESS) && (e == OP_STATE_SUCCESS) && (memcmp(r, w, end) == 0), "  its data after", detail);

        err = gop_sync_exec(segment_remove(seg, lio_gc->da, TMO));
        if (err != OP_STATE_SUCCESS) result(0, "  removing its allocations", "failed");
        free_seg(seg, ex);
    }
    free(w); free(r);
}

//** A segment made on the depots with all its data written, or NULL
static lio_segment_t *made_seg(rs_query_t *rq, int n_rid, ex_off_t block, ex_off_t size, char *w, lio_exnode_t **ex)
{
    ex_tbx_iovec_t m;
    lio_segment_t *seg = new_seg(ex);
    if (seg == NULL) return(NULL);
    ex_iovec_single(&m, 0, size);
    if ((gop_sync_exec(lio_segment_linear_make_gop(seg, lio_gc->da, rq, n_rid, block, size, TMO)) == OP_STATE_SUCCESS) && (rw(seg, 1, 1, &m, w, size) == OP_STATE_SUCCESS)) return(seg);
    gop_sync_exec(segment_remove(seg, lio_gc->da, TMO));
    free_seg(seg, *ex);
    return(NULL);
}

static void drop_seg(lio_segment_t *seg, lio_exnode_t *ex)
{
    gop_sync_exec(segment_remove(seg, lio_gc->da, TMO));
    free_seg(seg, ex);
}

//** Loads linear segment ID from an exnode's text
static lio_segment_t *load_seg(char *text, ex_id_t id)
{
    lio_segment_t *(*sload)(void *, ex_id_t, lio_exnode_exchange_t *) = lio_lookup_service(lio_gc->ess, "segment_load", SEGMENT_TYPE_LINEAR);
    lio_exnode_exchange_t *exp = lio_exnode_exchange_text_parse(tbx_stk_strdup(text));
    lio_segment_t *seg = sload(lio_gc->ess, id, exp);
    lio_exnode_exchange_destroy(exp);
    return(seg);
}

//** Whether a read of the range works and matches
static int same_data(lio_segment_t *seg, ex_off_t off, ex_off_t len, char *want)
{
    ex_tbx_iovec_t m;
    char *r = malloc(len);
    int ok;
    memset(r, 0x5A, len);
    ex_iovec_single(&m, off, len);
    ok = (rw(seg, 0, 1, &m, r, len) == OP_STATE_SUCCESS) && (memcmp(r, want, len) == 0);
    free(r);
    return(ok);
}

//** Inspects a segment.  What it prints holds caps so it's thrown away.  Returns the op's status
//** A repair moves blocks, and the old ones are removed if it worked, the way lio_inspect does it
static rs_query_t *inspect_query = NULL;   //** Added to the segment's query if set
static apr_hash_t *inspect_changes = NULL;  //** Resources to move data off, if set.  It needs the lock
static apr_thread_mutex_t *inspect_lock = NULL;
static gop_op_status_t inspect(lio_segment_t *seg, int mode, ex_off_t bufsize)
{
    lio_inspect_args_t args;
    gop_op_generic_t *gop;
    gop_op_status_t status;
    FILE *fd = fopen("/dev/null", "w");
    tbx_log_fd_t *ifd = tbx_info_create(fd, INFO_HEADER_NONE, 0);
    memset(&args, 0, sizeof(args));
    args.query = inspect_query;
    args.rid_changes = inspect_changes;
    args.rid_lock = inspect_lock;
    args.qs = gop_opque_new();
    args.qf = gop_opque_new();
    gop = segment_inspect(seg, lio_gc->da, ifd, mode, bufsize, &args, TMO);
    gop_waitall(gop);
    status = gop_get_status(gop);
    gop_free(gop, OP_DESTROY);
    if ((status.op_status == OP_STATE_SUCCESS) && (gop_opque_task_count(args.qs) > 0)) opque_waitall(args.qs);
    gop_opque_free(args.qs, OP_DESTROY);
    gop_opque_free(args.qf, OP_DESTROY);
    tbx_info_destroy(ifd);
    fclose(fd);
    return(status);
}

static lio_ds_read_fn_t real_read;
static ex_off_t read_bytes = 0;
static gop_op_generic_t *count_read(lio_data_service_fn_t *ds, data_attr_t *attr, data_cap_t *rcap, ds_int_t off, tbx_tbuf_t *tb, ex_off_t boff, ex_off_t len, int timeout)
{
    __sync_fetch_and_add(&read_bytes, len);
    return(real_read(ds, attr, rcap, off, tb, boff, len, timeout));
}

//** The read caps used, to see which allocations a read went to.  They're never printed
#define MAX_USED 16
static pthread_mutex_t used_lock = PTHREAD_MUTEX_INITIALIZER;
static char *used_cap[3][MAX_USED];
static int n_used[3], used_set = 0;
static gop_op_generic_t *cap_read(lio_data_service_fn_t *ds, data_attr_t *attr, data_cap_t *rcap, ds_int_t off, tbx_tbuf_t *tb, ex_off_t boff, ex_off_t len, int timeout)
{
    int i;
    pthread_mutex_lock(&used_lock);
    for (i=0; (i<n_used[used_set]) && (strcmp(used_cap[used_set][i], (char *)rcap) != 0); i++) {}
    if ((i == n_used[used_set]) && (i < MAX_USED)) used_cap[used_set][n_used[used_set]++] = strdup((char *)rcap);
    pthread_mutex_unlock(&used_lock);
    return(real_read(ds, attr, rcap, off, tb, boff, len, timeout));
}

//** How many of set a's allocations are in set b
static int n_shared(int a, int b)
{
    int i, j, n = 0;
    for (i=0; i<n_used[a]; i++) for (j=0; j<n_used[b]; j++) if (strcmp(used_cap[a][i], used_cap[b][j]) == 0) { n++; break; }
    return(n);
}

//** The saved text of a segment.  It has caps so it's never printed
static char *seg_text(lio_segment_t *seg)
{
    lio_exnode_exchange_t *exp = lio_exnode_exchange_create(EX_TEXT);
    char *t;
    ((lio_segment_vtable_t *)seg->obj.vtable)->serialize(seg, exp);
    t = strdup(exp->text.text);
    lio_exnode_exchange_destroy(exp);
    return(t);
}

//** Gets the resource of each block and returns how many there are
static int seg_rids(lio_segment_t *seg, char rid[][256], int max)
{
    char *t = seg_text(seg), *p;
    int n = 0;
    for (p=t; (n < max) && ((p = strstr(p, "\nrid_key=")) != NULL); p++) if (sscanf(p, "\nrid_key=%255s", rid[n]) == 1) n++;
    free(t);
    return(n);
}

//** Moves some of a segment's blocks off their resource to make space on it.  All 4 blocks are on 1 resource
static void rebalance_mode(rs_query_t *rq, char *w)
{
    static const char *name[] = {"rebalance 1 of 4 blocks", "rebalance 2 of 4, n_rid_default=4", "rebalance with no room elsewhere"};
    lio_segment_t *seg, *other, *use;
    lio_exnode_t *ex, *ex2;
    lio_rid_change_entry_t from, to[4];
    lio_rid_inspect_tweak_t tweak;
    apr_pool_t *mp;
    apr_hash_t *pool;
    char rid[4][256], target[4][256], detail[200], *t, *p;
    int i, n, mode, left, ok, want;
    gop_op_status_t status;

    for (mode=0; mode<3; mode++) {
        seg = made_seg(rq, 1, BLOCK, TOTAL, w, &ex);
        other = made_seg(rq, 4, BLOCK, TOTAL, w, &ex2);   //** Its resources are the ones to move to
        if ((seg == NULL) || (other == NULL) || (seg_rids(seg, rid, 4) != 4) || (seg_rids(other, target, 4) != 4)) { result(0, name[mode], "can't make the segments"); return; }
        use = seg;
        if (mode == 1) {   //** The same blocks, with more resources allowed
            t = seg_text(seg);
            p = strstr(t, "n_rid_default=1");
            if (p) p[strlen("n_rid_default=")] = '4';
            use = load_seg(t, segment_id(seg));
            free(t);
            if ((p == NULL) || (use == NULL)) { result(0, name[mode], "can't load it"); return; }
        }
        apr_pool_create(&mp, NULL);
        inspect_changes = apr_hash_make(mp);
        pool = apr_hash_make(mp);
        apr_thread_mutex_create(&inspect_lock, APR_THREAD_MUTEX_DEFAULT, mp);
        want = (mode == 2) ? 0 : mode + 1;
        memset(&from, 0, sizeof(from));
        memset(to, 0, sizeof(to));
        from.rid_key = rid[0]; from.tolerance = 100; from.delta = (mode == 1) ? -2*BLOCK : -BLOCK;
        tweak.rid = &from; tweak.pick_pool = pool;
        apr_hash_set(inspect_changes, rid[0], APR_HASH_KEY_STRING, &tweak);
        for (i=0; i<4; i++) {
            if (strcmp(target[i], rid[0]) == 0) continue;
            to[i].rid_key = target[i]; to[i].tolerance = 100;
            to[i].delta = (mode == 2) ? 0 : TOTAL; to[i].state = (mode == 2) ? 1 : 0;
            apr_hash_set(pool, target[i], APR_HASH_KEY_STRING, &to[i]);
        }
        status = inspect(use, INSPECT_QUICK_REPAIR, BLOCK);
        inspect_changes = NULL;
        inspect_lock = NULL;
        n = seg_rids(use, target, 4);
        for (i=0, left=0; i<n; i++) if (strcmp(target[i], rid[0]) == 0) left++;
        ok = same_data(use, 0, TOTAL, w);
        snprintf(detail, sizeof(detail), "%d moved, repair %s, data %s", n-left, ok_str(status.op_status), ok ? "kept" : "LOST");
        result((n == 4) && ((want == 0) ? (n == left) : (n-left >= want)) && (status.op_status == OP_STATE_SUCCESS) && ok, name[mode], detail);
        apr_pool_destroy(mp);
        if (use != seg) {   //** It has the blocks in use now
            gop_sync_exec(segment_remove(use, lio_gc->da, TMO));
            tbx_obj_put(&use->obj);
            free_seg(seg, ex);
        } else {
            drop_seg(seg, ex);
        }
        drop_seg(other, ex2);
    }
}

//** Exnodes with blocks past the size, and with 2 blocks for the same range
static void layout_mode(rs_query_t *rq, char *w)
{
    lio_segment_t *seg, *seg2;
    lio_exnode_t *ex;
    ex_tbx_iovec_t m;
    char detail[200], line[200], *t, *t2, *p;
    int i, err, q, n;

    seg = made_seg(rq, 4, BLOCK, TOTAL, w, &ex);
    if (seg == NULL) { result(0, "layout", "can't make the segment"); return; }
    for (i=0; i<2; i++) {
        t = seg_text(seg);
        t2 = malloc(strlen(t) + sizeof(line));
        if (i == 0) {   //** The size only covers 2 of the blocks
            p = strstr(strstr(t, "type=linear"), "\nmax_size=");
            snprintf(line, sizeof(line), "\nmax_size=%d", 2*BLOCK);
        } else {        //** The 2nd block is there twice
            p = strstr(strstr(t, "\nblock=") + 1, "\nblock=");
            snprintf(line, sizeof(line), "%.*s", (int)strcspn(p+1, "\n") + 1, p);
        }
        n = p - t;
        memcpy(t2, t, n);
        strcpy(t2 + n, line);
        strcat(t2, (i == 0) ? strchr(p+1, '\n') : p);
        free(t);
        seg2 = load_seg(t2, segment_id(seg));
        free(t2);
        if (seg2 == NULL) { result(0, "layout", "can't load it"); break; }
        q = inspect(seg2, INSPECT_QUICK_CHECK, BLOCK).op_status;
        if (i == 0) {
            ex_iovec_single(&m, 0, TOTAL);
            faults(1);
            err = rw(seg2, 1, 1, &m, w, TOTAL);
            faults(0);
            snprintf(detail, sizeof(detail), "size %ld, check %s, write of all 4 %s, %d allocations", (long)segment_size(seg2), ok_str(q), ok_str(err), flt.n_alloc);
            result((segment_size(seg2) == TOTAL) && (q == OP_STATE_SUCCESS) && (err == OP_STATE_SUCCESS) && (flt.n_alloc == 0) && same_data(seg2, 0, TOTAL, w), "4 blocks and a size for 2", detail);
        } else {
            snprintf(detail, sizeof(detail), "check %s", ok_str(q));
            result(q != OP_STATE_SUCCESS, "2 blocks for the same range", detail);
        }
        tbx_obj_put(&seg2->obj);
    }
    drop_seg(seg, ex);
}

//** The size after each kind of truncate.  A negative one only reserves space
static void size_mode(rs_query_t *rq, char *w)
{
    struct { const char *what; ex_off_t to, want; } step[] = {
        { "shrink inside a block", 100, 100 },           { "reserve 4 blocks", -TOTAL, 100 },
        { "to exactly what's reserved", TOTAL, TOTAL },  { "shrink to 100 again", 100, 100 },
        { "past the allocated space", TOTAL+10, TOTAL+10 }, { "to the size it has", TOTAL+10, TOTAL+10 } };
    lio_segment_t *seg, *seg2;
    lio_exnode_t *ex;
    char detail[200], *t;
    ex_off_t sz, saved;
    int i, e;

    seg = made_seg(rq, 4, BLOCK, TOTAL, w, &ex);
    if (seg == NULL) { result(0, "truncate sizes", "can't make the segment"); return; }
    for (i=0; i<(int)(sizeof(step)/sizeof(step[0])); i++) {
        e = gop_sync_exec(lio_segment_truncate(seg, lio_gc->da, step[i].to, TMO));
        sz = segment_size(seg);
        t = seg_text(seg);
        seg2 = load_seg(t, segment_id(seg));
        free(t);
        saved = (seg2) ? segment_size(seg2) : -1;
        if (seg2) tbx_obj_put(&seg2->obj);
        snprintf(detail, sizeof(detail), "truncate %s, size %ld, %ld saved, expected %ld", ok_str(e), (long)sz, (long)saved, (long)step[i].want);
        result((e == OP_STATE_SUCCESS) && (sz == step[i].want) && (saved == sz), step[i].what, detail);
    }

    //** A grow that fails keeps the size
    faults(1);
    flt.truncate = 1;
    flt.n_res = -1;
    e = gop_sync_exec(lio_segment_truncate(seg, lio_gc->da, TOTAL + 2*BLOCK, TMO));
    faults(0);
    snprintf(detail, sizeof(detail), "truncate %s, size %ld", ok_str(e), (long)segment_size(seg));
    result((e != OP_STATE_SUCCESS) && (segment_size(seg) == TOTAL+10), "a grow that fails", detail);
    drop_seg(seg, ex);
}

//** Write and read errors stay until an inspect that reads all the data finds nothing wrong
static gop_op_generic_t *fail_read(lio_data_service_fn_t *ds, data_attr_t *attr, data_cap_t *rcap, ds_int_t off, tbx_tbuf_t *tb, ex_off_t boff, ex_off_t len, int timeout)
{
    return(gop_dummy(gop_failure_status));
}
static int n_errors(lio_segment_t *seg, int which) { return(inspect(seg, which, BLOCK).error_code); }
static void errors_mode(rs_query_t *rq, char *w)
{
    struct { const char *what; int mode; } full[4] = { { "scan check", INSPECT_SCAN_CHECK }, { "full check", INSPECT_FULL_CHECK },
                                                       { "scan repair", INSPECT_SCAN_REPAIR }, { "full repair", INSPECT_FULL_REPAIR } };
    lio_segment_t *seg, *seg2;
    lio_exnode_t *ex;
    ex_tbx_iovec_t m;
    gop_op_status_t st;
    char detail[250], head[64], *t, *r;
    int i, err, e, ok, n[2], k[2], a[2], saved, quick[2], bad;

    seg = made_seg(rq, 4, BLOCK, TOTAL, w, &ex);
    if (seg == NULL) { result(0, "errors", "can't make the segment"); return; }
    r = malloc(TOTAL);
    ex_iovec_single(&m, 0, TOTAL);
    for (i=0; i<4; i++) {
        //** A write and a read that fail, then a write that works
        faults(1);
        flt.any_writes = 1;
        err = rw(seg, 1, 1, &m, w, TOTAL);
        faults(0);
        real_read = lio_gc->ds->read;
        lio_gc->ds->read = fail_read;
        e = rw(seg, 0, 1, &m, r, TOTAL);
        lio_gc->ds->read = real_read;
        ok = (err != OP_STATE_SUCCESS) && (e != OP_STATE_SUCCESS) && (rw(seg, 1, 1, &m, w, TOTAL) == OP_STATE_SUCCESS);
        n[0] = n_errors(seg, INSPECT_WRITE_ERRORS); n[1] = n_errors(seg, INSPECT_HARD_ERRORS);

        //** The quick ones don't read the data, and one that can't read it isn't clean
        quick[0] = inspect(seg, INSPECT_QUICK_CHECK, BLOCK).op_status;
        quick[1] = inspect(seg, INSPECT_QUICK_REPAIR, BLOCK).op_status;
        lio_gc->ds->read = fail_read;
        st = inspect(seg, full[i].mode, BLOCK);
        lio_gc->ds->read = real_read;
        bad = st.op_status;
        k[0] = n_errors(seg, INSPECT_WRITE_ERRORS); k[1] = n_errors(seg, INSPECT_HARD_ERRORS);
        snprintf(head, sizeof(head), "errors kept without a clean %s", full[i].what);
        snprintf(detail, sizeof(detail), "%d write and %d read errors, quick check %s, quick repair %s, unreadable %s, then %d and %d", n[0], n[1], ok_str(quick[0]), ok_str(quick[1]), ok_str(bad), k[0], k[1]);
        result(ok && (n[0] == 1) && (n[1] == 1) && (quick[0] != OP_STATE_SUCCESS) && (quick[1] != OP_STATE_SUCCESS) && (bad != OP_STATE_SUCCESS) && (k[0] == 1) && (k[1] == 1), head, detail);

        //** A clean one clears them, also in what's saved
        st = inspect(seg, full[i].mode, BLOCK);
        a[0] = n_errors(seg, INSPECT_WRITE_ERRORS); a[1] = n_errors(seg, INSPECT_HARD_ERRORS);
        t = seg_text(seg);
        seg2 = load_seg(t, segment_id(seg));
        free(t);
        saved = (seg2) ? n_errors(seg2, INSPECT_WRITE_ERRORS) : -1;
        quick[0] = inspect(seg, INSPECT_QUICK_CHECK, BLOCK).op_status;
        snprintf(head, sizeof(head), "  cleared by a clean %s", full[i].what);
        snprintf(detail, sizeof(detail), "%s, full check flag %d, %d write and %d read errors, %d saved, quick check %s", ok_str(st.op_status), (st.error_code & INSPECT_RESULT_FULL_CHECK) ? 1 : 0, a[0], a[1], saved, ok_str(quick[0]));
        result((st.op_status == OP_STATE_SUCCESS) && (st.error_code & INSPECT_RESULT_FULL_CHECK) && (a[0] == 0) && (a[1] == 0) && (saved == 0) && (quick[0] == OP_STATE_SUCCESS) && (seg2) && same_data(seg2, 0, TOTAL, w), head, detail);
        if (seg2) tbx_obj_put(&seg2->obj);
    }
    free(r);
    drop_seg(seg, ex);
}

//** For an inspect with no buffer, which can't read anything.  If it tries it'd never stop, so this ends the test
static int no_buf_reads = 0;
static gop_op_generic_t *no_buf_read(lio_data_service_fn_t *ds, data_attr_t *attr, data_cap_t *rcap, ds_int_t off, tbx_tbuf_t *tb, ex_off_t boff, ex_off_t len, int timeout)
{
    if (__sync_add_and_fetch(&no_buf_reads, 1) >= 1000) {
        result(0, "an inspect with no buffer", "never finishes");
        printf("RESULT: FAIL (%d wrong of %d)\n", nwrong, nchecks);
        fflush(stdout);
        _exit(1);
    }
    return(gop_dummy(gop_failure_status));
}

static volatile int shrink_stop = 0, shrink_reads = 0, shrink_bad = 0;
static void *shrink_reader(void *arg)
{
    char *want = (char *)arg, *r = malloc(TOTAL);
    ex_tbx_iovec_t m;
    while (!shrink_stop) {
        ex_iovec_single(&m, 0, TOTAL);
        memset(r, 0x5A, TOTAL);
        if ((rw(grow_seg, 0, 1, &m, r, TOTAL) != OP_STATE_SUCCESS) || (memcmp(r, want, BLOCK) != 0)) shrink_bad++;   //** Only the 1st block is never dropped
        shrink_reads++;
    }
    free(r);
    return(NULL);
}

//** A buffer for a read that's held up at its 1st piece until the shrink is done, or for 2 seconds
static volatile int held = 0, shrunk = 0, shrunk_early = 0;
static int held_next_block(tbx_tbuf_t *tb, size_t pos, tbx_tbuf_var_t *tbv)
{
    int i;
    if (__sync_bool_compare_and_swap(&held, 0, 1)) {
        for (i=0; (i<200) && (!shrunk); i++) usleep(10000);
        shrunk_early = shrunk;
    }
    return(tbx_tbuf_next((tbx_tbuf_t *)tb->arg, pos, tbv));
}

static void *held_shrink(void *arg)
{
    int i;
    for (i=0; (i<3000) && (!held); i++) usleep(10000);
    *(int *)arg = gop_sync_exec(lio_segment_truncate(grow_seg, lio_gc->da, TOTAL - BLOCK, TMO));
    shrunk = 1;
    return(NULL);
}

#define NSAVE 400       //** Blocks in the segment that's saved
static void more_checks(rs_query_t *rq)
{
    lio_segment_t *seg, *seg2;
    lio_exnode_t *ex, *ex2;
    lio_exnode_exchange_t *exp;
    gop_op_status_t status;
    pthread_t th[2];
    char *w = malloc(TOTAL), *z = calloc(1, TOTAL), *p, detail[256], text[1024];
    int i, j, n, err, e;

    for (i=0; i<TOTAL; i++) w[i] = (char)(i*19 + i/BLOCK + 1);

    printf("save\n");
    seg = new_seg(&ex);
    err = gop_sync_exec(lio_segment_linear_make_gop(seg, lio_gc->da, rq, 1, BLOCK, (ex_off_t)NSAVE*BLOCK, TMO));
    exp = lio_exnode_exchange_create(EX_TEXT);
    e = ((lio_segment_vtable_t *)seg->obj.vtable)->serialize(seg, exp);
    for (n=0, i=0, p=exp->text.text; (p = strstr(p, "\nblock=")) != NULL; p++, n++) {
        long off, cap, end, len;
        unsigned long long bid;
        char sec[64];
        if ((sscanf(p, "\nblock=%llu:%ld:%ld:%ld:%ld\n", &bid, &off, &cap, &end, &len) != 5) || (off != (long)n*BLOCK) || (cap != 0) || (end != off + BLOCK - 1) || (len != BLOCK)) { i++; continue; }
        snprintf(sec, sizeof(sec), "[block-%llu]", bid);
        if (strstr(exp->text.text, sec) == NULL) i++;
    }
    snprintf(detail, sizeof(detail), "grow %s, %d of %d saved, %d wrong", ok_str(err), n, NSAVE, i);
    result((err == OP_STATE_SUCCESS) && (e == 0) && (n == NSAVE) && (i == 0), "every block is saved", detail);
    lio_exnode_exchange_destroy(exp);
    drop_seg(seg, ex);

    printf("clone\n");
    for (i=0; i<2; i++) {
        seg = made_seg(rq, 1, BLOCK, TOTAL, w, &ex);
        seg2 = made_seg(rq, 1, BLOCK, 2*BLOCK, z, &ex2);
        if ((seg == NULL) || (seg2 == NULL)) { result(0, "clone", "can't make the segments"); return; }
        faults(1);
        if (i == 1) { flt.n_res = 1; flt.every = 2; }
        err = gop_sync_exec(segment_clone(seg, lio_gc->da, &seg2, CLONE_STRUCT_AND_DATA, NULL, TMO));
        faults(0);
        n = same_data(seg2, 0, TOTAL, w);
        snprintf(detail, sizeof(detail), "clone %s, %d allocations, %d failed, size %ld, data %s, source %s", ok_str(err), flt.n_alloc, flt.n_failed, (long)segment_size(seg2),
                 n ? "right" : "wrong", same_data(seg, 0, TOTAL, w) ? "kept" : "CHANGED");
        result((err == OP_STATE_SUCCESS) && n && (segment_size(seg2) == TOTAL) && same_data(seg, 0, TOTAL, w) && (flt.n_failed == 2*i) && (flt.n_alloc == 4 + 2*i),
               (i == 0) ? "onto a segment that has data" : "onto one, with 2 failed allocations", detail);
        drop_seg(seg, ex);
        drop_seg(seg2, ex2);
    }

    printf("inspect\n");
    faults(1);
    flt.n_res = 1;   //** Each block goes on its own resource, and the query can want that, also for one that's tried again
    seg = made_seg(rq, 4, BLOCK, TOTAL, w, &ex);
    faults(0);
    if (seg == NULL) { result(0, "inspect", "can't make the segment"); return; }
    result((flt.n_failed == 1) && (flt.n_alloc == 5) && (flt.n_seen == 5), "4 blocks on 4 resources, 1 tried again", "");
    real_read = lio_gc->ds->read; lio_gc->ds->read = count_read; read_bytes = 0;
    status = inspect(seg, INSPECT_FULL_CHECK, BLOCK-1);
    lio_gc->ds->read = real_read;
    snprintf(detail, sizeof(detail), "check %s, read %ld of %d", ok_str(status.op_status), (long)read_bytes, TOTAL);
    result((status.op_status == OP_STATE_SUCCESS) && (read_bytes == TOTAL), "a full check reads every byte", detail);
    lio_gc->ds->read = no_buf_read;
    for (i=0, err=0; i<2; i++) {
        status = inspect(seg, INSPECT_FULL_CHECK, -i);
        if (status.op_status != OP_STATE_SUCCESS) err++;
    }
    lio_gc->ds->read = real_read;
    snprintf(detail, sizeof(detail), "%d of 2 failed, %d reads", err, no_buf_reads);
    result((err == 2) && (no_buf_reads == 0), "an inspect with no buffer", detail);
    drop_seg(seg, ex);

    //** Each block is on its own resource so the placement is good, and only the missing block can fail the check
    printf("missing blocks\n");
    faults(1);
    flt.n_res = 1;
    seg = made_seg(rq, 4, BLOCK, TOTAL, w, &ex);
    faults(0);
    if (seg == NULL) { result(0, "missing blocks", "can't make the segment"); return; }
    for (i=1; i<4; i+=2) {   //** A block in the middle, then the last one
        char *t, *a;
        int k, q1, q2, rcross, wcross, same;
        ex_tbx_iovec_t m;
        exp = lio_exnode_exchange_create(EX_TEXT);
        ((lio_segment_vtable_t *)seg->obj.vtable)->serialize(seg, exp);
        t = strdup(exp->text.text);
        lio_exnode_exchange_destroy(exp);
        for (k=0, a=t; k<=i; k++) a = strstr(a, "\nblock=") + 1;
        p = strchr(a, '\n') + 1;
        memmove(a, p, strlen(p) + 1);
        seg2 = load_seg(t, segment_id(seg));
        free(t);
        if (seg2 == NULL) { result(0, "missing blocks", "can't load it"); break; }
        q1 = inspect(seg, INSPECT_QUICK_CHECK, BLOCK).op_status;
        q2 = inspect(seg2, INSPECT_QUICK_CHECK, BLOCK).op_status;
        snprintf(detail, sizeof(detail), "check %s with every block, %s without", ok_str(q1), ok_str(q2));
        result((q1 == OP_STATE_SUCCESS) && (q2 != OP_STATE_SUCCESS), (i == 1) ? "inspect finds a missing middle block" : "inspect finds a missing last block", detail);
        ex_iovec_single(&m, 0, TOTAL);
        p = malloc(TOTAL);
        rcross = rw(seg2, 0, 1, &m, p, TOTAL);
        wcross = rw(seg2, 1, 1, &m, z, TOTAL);   //** 0's, so it shows if any of it's written
        free(p);
        same = same_data(seg2, 0, BLOCK, w) && same_data(seg, 0, TOTAL, w);
        snprintf(detail, sizeof(detail), "read of all of it %s, write %s, data %s", ok_str(rcross), ok_str(wcross), same ? "kept" : "CHANGED");
        result((rcross != OP_STATE_SUCCESS) && (wcross != OP_STATE_SUCCESS) && same, "  reads and writes of it fail", detail);
        tbx_obj_put(&seg2->obj);
    }
    {
        ex_tbx_iovec_t m;
        ex_iovec_single(&m, TOTAL + BLOCK, 100);
        err = rw(seg, 0, 1, &m, text, 100);
        status = inspect(seg, INSPECT_HARD_ERRORS, BLOCK);
        snprintf(detail, sizeof(detail), "read %s, %d read errors", ok_str(err), status.error_code);
        result((err != OP_STATE_SUCCESS) && (status.error_code == 0), "a read past the end isn't a read error", detail);
    }
    drop_seg(seg, ex);

    printf("placement\n");
    for (i=1; i<=4; i+=3) {   //** More blocks than resources, so some share 1
        seg = made_seg(rq, i, BLOCK/8, TOTAL, w, &ex);
        if (seg == NULL) { result(0, "placement", "can't make the segment"); return; }
        status = inspect(seg, INSPECT_QUICK_CHECK, BLOCK);
        faults(1);
        err = inspect(seg, INSPECT_QUICK_REPAIR, BLOCK).op_status;
        faults(0);
        snprintf(detail, sizeof(detail), "check %s, repair %s, %d moved", ok_str(status.op_status), ok_str(err), flt.n_alloc);
        result((status.op_status == OP_STATE_SUCCESS) && (err == OP_STATE_SUCCESS) && (flt.n_alloc == 0), (i == 1) ? "32 blocks on 1 resource" : "32 blocks on 4 resources", detail);
        drop_seg(seg, ex);
    }

    //** The repair's query rules out the 1st block's resource.  That's all the blocks, then just 1 of them
    printf("repair\n");
    for (j=1; j<=4; j+=3) {
        char rid[256];
        int want = (j == 1) ? 4 : 1;
        seg = made_seg(rq, j, BLOCK, TOTAL, w, &ex);
        if (seg == NULL) { result(0, "repair", "can't make the segment"); return; }
        exp = lio_exnode_exchange_create(EX_TEXT);
        ((lio_segment_vtable_t *)seg->obj.vtable)->serialize(seg, exp);
        p = strstr(exp->text.text, "\nrid_key=");
        if ((p == NULL) || (sscanf(p, "\nrid_key=%255s", rid) != 1)) { result(0, "repair", "no resource in the saved text"); return; }
        lio_exnode_exchange_destroy(exp);
        inspect_query = rs_query_new(lio_gc->rs);
        rs_query_add(lio_gc->rs, &inspect_query, RSQ_BASE_OP_KV, "rid_key", RSQ_BASE_KV_EXACT, rid, RSQ_BASE_KV_EXACT);
        rs_query_add(lio_gc->rs, &inspect_query, RSQ_BASE_OP_NOT, NULL, 0, NULL, 0);
        err = inspect(seg, INSPECT_QUICK_CHECK, BLOCK).op_status;   //** It has to notice
        real_read = lio_gc->ds->read; lio_gc->ds->read = cap_read;
        n_used[0] = n_used[1] = n_used[2] = 0;
        used_set = 0; same_data(seg, 0, TOTAL, w);
        used_set = 1;
        faults(1);
        status = inspect(seg, INSPECT_FULL_REPAIR, BLOCK);
        faults(0);
        used_set = 2; n = same_data(seg, 0, TOTAL, w);
        lio_gc->ds->read = real_read;
        e = inspect(seg, INSPECT_QUICK_CHECK, BLOCK).op_status;
        rs_query_destroy(lio_gc->rs, inspect_query);
        inspect_query = NULL;
        i = 4 - n_shared(0, 2);   //** How many were moved
        snprintf(detail, sizeof(detail), "check %s, repair %s, %d moved, %d old ones removed, it read %d of the 4 in use, then check %s, data %s", ok_str(err), ok_str(status.op_status), i, flt.n_remove, n_shared(1, 2), ok_str(e), n ? "kept" : "LOST");
        result((err != OP_STATE_SUCCESS) && (status.op_status == OP_STATE_SUCCESS) && (e == OP_STATE_SUCCESS) && (n_used[0] == 4) && (n_used[2] == 4) && (i == want) && (flt.n_remove == want) && (n_used[1] == 4) && (n_shared(1, 2) == 4) && n, (j == 1) ? "a repair moves the 4 bad blocks" : "a repair moves just the bad block", detail);
        for (i=0; i<3; i++) while (n_used[i] > 0) free(used_cap[i][--n_used[i]]);
        drop_seg(seg, ex);
    }

    //** Many blocks moved at once, with every allocation on 1 of the other resources failing
    {
        char rid[32][256];
        seg = made_seg(rq, 1, BLOCK/8, TOTAL, w, &ex);
        if ((seg == NULL) || (seg_rids(seg, rid, 32) != 32)) { result(0, "repair", "can't make the segment"); return; }
        inspect_query = rs_query_new(lio_gc->rs);
        rs_query_add(lio_gc->rs, &inspect_query, RSQ_BASE_OP_KV, "rid_key", RSQ_BASE_KV_EXACT, rid[0], RSQ_BASE_KV_EXACT);
        rs_query_add(lio_gc->rs, &inspect_query, RSQ_BASE_OP_NOT, NULL, 0, NULL, 0);
        faults(1);
        flt.n_res = 1;
        status = inspect(seg, INSPECT_FULL_REPAIR, BLOCK);
        faults(0);
        e = inspect(seg, INSPECT_QUICK_CHECK, BLOCK).op_status;
        rs_query_destroy(lio_gc->rs, inspect_query);
        inspect_query = NULL;
        n = same_data(seg, 0, TOTAL, w);
        snprintf(detail, sizeof(detail), "repair %s, %d allocations, %d failed, %d removed, then check %s, data %s", ok_str(status.op_status), flt.n_alloc, flt.n_failed, flt.n_remove, ok_str(e), n ? "kept" : "LOST");
        //** A depot can fail one for real too, which takes another allocation
        result((status.op_status == OP_STATE_SUCCESS) && (e == OP_STATE_SUCCESS) && (flt.n_failed > 0) && (flt.n_alloc - flt.n_failed >= 32) && (flt.n_remove >= 32) && n, "a repair moves 32 bad blocks", detail);
        drop_seg(seg, ex);
    }

    printf("rebalance\n");
    rebalance_mode(rq, w);

    printf("block layout\n");
    layout_mode(rq, w);
    errors_mode(rq, w);
    size_mode(rq, w);

    printf("empty reads and writes\n");
    seg = made_seg(rq, 1, BLOCK, TOTAL, w, &ex);
    if (seg == NULL) { result(0, "empty", "can't make the segment"); return; }
    {
        ex_tbx_iovec_t m[3];
        ex_off_t off[3] = {5, TOTAL + 5000, TOTAL + 10*BLOCK};
        char b[200];
        faults(1);
        for (i=0, n=0; i<3; i++) {
            ex_iovec_single(m, off[i], 0);
            if (rw(seg, 0, 1, m, b, 0) != OP_STATE_SUCCESS) n++;
            if (rw(seg, 1, 1, m, b, 0) != OP_STATE_SUCCESS) n++;
        }
        ex_iovec_single(m, 5, 0); ex_iovec_single(m+1, 100, 200); ex_iovec_single(m+2, TOTAL + 5000, 0);  //** Just the middle one has any
        err = rw(seg, 1, 3, m, w + 100, 200);
        memset(b, 0, sizeof(b));
        e = rw(seg, 0, 3, m, b, 200);
        faults(0);
        i = inspect(seg, INSPECT_HARD_ERRORS, BLOCK).error_code + inspect(seg, INSPECT_WRITE_ERRORS, BLOCK).error_code;
        snprintf(detail, sizeof(detail), "%d of 6 failed, mixed write %s, read %s, %d errors counted, %d allocations, size %ld", n, ok_str(err), ok_str(e), i, flt.n_alloc, (long)segment_size(seg));
        result((n == 0) && (err == OP_STATE_SUCCESS) && (e == OP_STATE_SUCCESS) && (memcmp(b, w + 100, 200) == 0) && (i == 0) && (flt.n_alloc == 0) && (segment_size(seg) == TOTAL) && same_data(seg, 0, TOTAL, w), "empty ranges do nothing", detail);
    }
    drop_seg(seg, ex);

    printf("name\n");
    seg = load_seg("[segment-7]\ntype=linear\nname=a\\=b\\\\c\nquery_default=simple:1:host:1:any:67\n", 7);
    for (i=0, n=0; (i<3) && (seg != NULL); i++) {   //** Saved and loaded 3 times
        if ((seg->header.name != NULL) && (strcmp(seg->header.name, "a=b\\c") == 0)) n++;
        exp = lio_exnode_exchange_create(EX_TEXT);
        ((lio_segment_vtable_t *)seg->obj.vtable)->serialize(seg, exp);
        p = strdup(exp->text.text);
        lio_exnode_exchange_destroy(exp);
        tbx_obj_put(&seg->obj);
        seg = load_seg(p, 7);
        free(p);
    }
    snprintf(detail, sizeof(detail), "right %d of 3 times", n);
    result((n == 3) && (seg != NULL), "a name with = and \\ is kept", detail);
    if (seg) tbx_obj_put(&seg->obj);

    printf("failed removes\n");
    seg = made_seg(rq, 1, BLOCK, TOTAL, w, &ex);
    if (seg == NULL) { result(0, "failed removes", "can't make the segment"); return; }
    faults(1);
    flt.removes = 1;
    err = gop_sync_exec(lio_segment_truncate(seg, lio_gc->da, BLOCK, TMO));
    e = gop_sync_exec(lio_segment_truncate(seg, lio_gc->da, 0, TMO));
    faults(0);
    snprintf(detail, sizeof(detail), "shrunk to a block %s, emptied %s, %d removes, size %ld", ok_str(err), ok_str(e), flt.n_remove, (long)segment_size(seg));
    result((err != OP_STATE_SUCCESS) && (e == OP_STATE_SUCCESS) && (flt.n_remove == 4) && (segment_size(seg) == 0), "only emptying it ignores them", detail);
    {
        ex_tbx_iovec_t m;
        ex_iovec_single(&m, 0, TOTAL);
        err = rw(seg, 1, 1, &m, w, TOTAL);
        n = same_data(seg, 0, TOTAL, w);
        snprintf(detail, sizeof(detail), "write %s, data %s", ok_str(err), n ? "right" : "wrong");
        result((err == OP_STATE_SUCCESS) && n, "  written again after", detail);
    }
    drop_seg(seg, ex);

    //** The saved text is changed so its 1 block is the 2nd half of the allocation.  It holds caps, so it's never printed
    printf("cap offset\n");
    seg = made_seg(rq, 1, 2*BLOCK, 2*BLOCK, w, &ex);
    exp = lio_exnode_exchange_create(EX_TEXT);
    ((lio_segment_vtable_t *)seg->obj.vtable)->serialize(seg, exp);
    {
        char *t = malloc(strlen(exp->text.text) + 100), *q;
        ex_id_t id = segment_id(seg);
        p = strstr(exp->text.text, "\nblock=") + 1;
        q = strchr(p, ':');
        sprintf(t, "%.*s:0:%d:%d:%d%s", (int)(q - exp->text.text), exp->text.text, BLOCK, BLOCK-1, BLOCK, strchr(p, '\n'));
        memcpy(strstr(t, "\nmax_size="), "\nxax_size=", 10);
        memcpy(strstr(t, "\nused_size="), "\nxsed_size=", 11);
        q = strstr(t, "\nblock=");   //** Put the new sizes before it
        memmove(q + 35, q, strlen(q) + 1);
        memcpy(q, "\nmax_size=00065536\nused_size=065536", 35);
        seg2 = load_seg(t, id);
        free(t);
    }
    lio_exnode_exchange_destroy(exp);
    if (seg2 == NULL) {
        result(0, "a block inside its allocation", "can't load it");
    } else {
        ex_tbx_iovec_t m;
        ex_iovec_single(&m, 0, BLOCK);
        err = rw(seg2, 1, 1, &m, w, BLOCK);
        faults(1);
        e = gop_sync_exec(lio_segment_truncate(seg2, lio_gc->da, 2*BLOCK, TMO));
        faults(0);
        ex_iovec_single(&m, BLOCK, BLOCK);
        if (err == OP_STATE_SUCCESS) err = rw(seg2, 1, 1, &m, w + BLOCK, BLOCK);
        n = same_data(seg2, 0, 2*BLOCK, w);
        snprintf(detail, sizeof(detail), "grow %s, %d truncates, %d allocations, write %s, data %s", ok_str(e), flt.n_trunc, flt.n_alloc, ok_str(err), n ? "right" : "wrong");
        result((e == OP_STATE_SUCCESS) && (err == OP_STATE_SUCCESS) && n && (flt.n_trunc == 1) && (flt.n_alloc == 0), "grown in its allocation", detail);
        e = gop_sync_exec(lio_segment_truncate(seg2, lio_gc->da, BLOCK, TMO));
        n = same_data(seg2, 0, BLOCK, w);
        snprintf(detail, sizeof(detail), "shrink %s, data %s", ok_str(e), n ? "kept" : "LOST");
        result((e == OP_STATE_SUCCESS) && n, "shrunk in its allocation", detail);
        tbx_obj_put(&seg2->obj);
    }
    drop_seg(seg, ex);

    printf("shrink race\n");
    grow_seg = made_seg(rq, 1, BLOCK, TOTAL, w, &ex);
    shrink_stop = shrink_reads = shrink_bad = 0;
    for (i=0; i<2; i++) pthread_create(&th[i], NULL, shrink_reader, w);
    for (n=0, err=0; n<20; n++) {
        if (gop_sync_exec(lio_segment_truncate(grow_seg, lio_gc->da, BLOCK, TMO)) != OP_STATE_SUCCESS) err++;
        if (gop_sync_exec(lio_segment_truncate(grow_seg, lio_gc->da, TOTAL, TMO)) != OP_STATE_SUCCESS) err++;
    }
    shrink_stop = 1;
    for (i=0; i<2; i++) pthread_join(th[i], NULL);
    snprintf(detail, sizeof(detail), "%d rounds, %d truncates failed, %d reads, %d wrong", n, err, shrink_reads, shrink_bad);
    result((err == 0) && (shrink_reads > 0) && (shrink_bad == 0), "reads while it shrinks and grows", detail);
    {
        tbx_tbuf_t tb, real;
        ex_tbx_iovec_t m;
        char *r = malloc(BLOCK);
        ex_iovec_single(&m, 0, TOTAL);
        n = rw(grow_seg, 1, 1, &m, w, TOTAL);
        memset(r, 0x5A, BLOCK);
        tbx_tbuf_single(&real, BLOCK, r);
        tbx_tbuf_fn(&tb, BLOCK, &real, held_next_block);
        held = shrunk = shrunk_early = 0;
        pthread_create(&th[0], NULL, held_shrink, &e);
        ex_iovec_single(&m, TOTAL - BLOCK, BLOCK);
        err = gop_sync_exec(segment_read(grow_seg, lio_gc->da, NULL, 1, &m, &tb, 0, TMO));
        pthread_join(th[0], NULL);
        i = (memcmp(r, w + TOTAL - BLOCK, BLOCK) == 0);
        snprintf(detail, sizeof(detail), "read %s, data %s, shrink %s %s", ok_str(err), i ? "right" : "wrong", ok_str(e), shrunk_early ? "WITHOUT WAITING" : "after it");
        result((n == OP_STATE_SUCCESS) && (err == OP_STATE_SUCCESS) && i && (e == OP_STATE_SUCCESS) && held && (!shrunk_early), "a shrink waits for a read of its block", detail);
        free(r);
    }
    drop_seg(grow_seg, ex);

    printf("bad exnodes, and segments with no blocks\n");
    {
        const char *bad[6] = { "block=5:0:0", "block=5:0:0:99:50", "n_rid_default=0", "n_rid_default=-1", "max_block_size=0", "stripe_size=0" };
        for (i=0; i<6; i++) {
            snprintf(text, sizeof(text), "[segment-7]\ntype=linear\nquery_default=simple:1:host:1:any:67\n%s\n[block-5]\ntype=ibp\nref_count=1\nsize=100\nmax_size=100\n", bad[i]);
            seg = load_seg(text, 7);
            result(seg == NULL, bad[i], (seg) ? "it loaded" : "refused");
            if (seg) tbx_obj_put(&seg->obj);
        }
    }
    seg = load_seg("[segment-7]\ntype=linear\nquery_default=simple:1:host:1:any:67\nmax_size=0\nused_size=-5\n", 7);
    snprintf(detail, sizeof(detail), "size %ld", (seg) ? (long)segment_size(seg) : -1);
    result((seg != NULL) && (segment_size(seg) == 0), "used_size=-5", detail);
    if (seg) tbx_obj_put(&seg->obj);
    seg = new_seg(&ex);
    seg2 = NULL;
    if (src == NULL) gop_sync_exec(lio_segment_linear_make_gop(seg, lio_gc->da, rq, 1, BLOCK, -1, TMO));   //** Only gives it a query
    err = gop_sync_exec(segment_clone(seg, lio_gc->da, &seg2, CLONE_STRUCT_AND_DATA, NULL, TMO));
    result(err == OP_STATE_SUCCESS, "clone of a segment with no blocks", ok_str(err));
    if (seg2) tbx_obj_put(&seg2->obj);
    status = inspect(seg, INSPECT_QUICK_CHECK, BLOCK);
    result(status.op_status == OP_STATE_SUCCESS, "inspect of a segment with no blocks", ok_str(status.op_status));
    free_seg(seg, ex);
    free(w); free(z);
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
    result((strcmp(seg->header.type, SEGMENT_TYPE_LINEAR) == 0) && (segment_size(seg) == size), "a linear segment of that size", detail);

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

    if (made) { fault_mode(rq); more_checks(rq); }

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
                result((e != OP_STATE_SUCCESS) && (segment_size(seg2) == TOTAL), "a write the depots fail leaves the size", detail);
                e = inspect(seg2, INSPECT_WRITE_ERRORS, BLOCK).error_code;
                snprintf(detail, sizeof(detail), "%d", e);
                result(e == 1, "write errors counted for it", detail);
            }
            free_seg(seg2, ex2);
        }
    }

    rs_query_destroy(lio_gc->rs, rq);
    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchecks);
    lio_shutdown();
    return((nwrong == 0) ? 0 : 1);
}
