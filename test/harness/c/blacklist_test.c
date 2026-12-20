//** Erasure coded files with blacklisted RIDs, which the LUN segment skips, up to the number of parity devices, and with
//** depots that fail.  The data has to survive as long as no more devices really fail than there's parity for, so the
//** blacklist can't turn a working write or read into a failure.  It needs the blacklist turned on:
//** usage: blacklist_test [LIO options] --ini-hint-add lio/blacklist=blacklist @:path
//** NOTE: This assumes new files at path are 6+3 JErasure, so 6 data and 3 parity devices.  The number of RIDs that are
//** blacklisted or fail, and which cases should work, all depend on it.  It checks for 9 RIDs and fails if there aren't.
//** It makes a 4 MiB file at path and leaves it for the caller to remove.  The RIDs holding it are blacklisted in this
//** process only.  Failures are made here too, by replacing the data service's
//** read and write calls for the RIDs picked, so nothing's sent to them.
//**   write   New data with 0 to all RIDs blacklisted and 0 to 3 others failing, then read back with neither.  When
//**           2 or more were blacklisted and none failed the last retry is without the blacklist, so every device
//**           has to have the new data.  It's read again with the 1st 3 and then the last 3 failing.
//**   read    The same on reads, with up to 3 failing, then with 4, which has to fail.
//**   last    A write with 4 failing, which has to fail.  The cache can retry it for a couple of minutes.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <pthread.h>
#include <apr_hash.h>
#include <apr_time.h>
#include <gop/gop.h>
#include <tbx/transfer_buffer.h>
#include <lio/lio.h>
#include <lio/ds.h>
#include "blacklist.h"

#define FSIZE (4*1024*1024)
#define MAX_RID 64

static int nwrong = 0, nchecks = 0;
#define CHECK(cond, ...) do { nchecks++; if (!(cond)) { nwrong++; printf("  WRONG  "); printf(__VA_ARGS__); printf("\n"); } } while (0)

static lio_path_tuple_t t;
static lio_blacklist_t *bl;
static char rid[MAX_RID][32];
static lio_blacklist_ibp_rid_t entry[MAX_RID];
static int n_rid = 0, fails[MAX_RID], learn = 0;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static lio_ds_read_fn_t real_read;
static lio_ds_write_fn_t real_write;
static lio_ds_readv_fn_t real_readv;
static lio_ds_writev_fn_t real_writev;

//** Returns 1 if the op should fail.  The RID is between the host's / and the # in the capability
static int check_cap(data_cap_t *cap)
{
    char *s = (char *)cap, *e, r[32];
    int i, n;

    if ((s == NULL) || ((s = strstr(s, "://")) == NULL) || ((s = strchr(s+3, '/')) == NULL) || ((e = strchr(s, '#')) == NULL)) return(0);
    s++; n = e - s;
    if ((n <= 0) || (n >= (int)sizeof(r))) return(0);
    memcpy(r, s, n); r[n] = 0;
    pthread_mutex_lock(&lock);
    for (i=0; i<n_rid; i++) if (strcmp(rid[i], r) == 0) break;
    if ((i == n_rid) && (learn) && (n_rid < MAX_RID)) strcpy(rid[n_rid++], r);
    n = (i < n_rid) ? fails[i] : 0;
    pthread_mutex_unlock(&lock);
    return(n);
}
static gop_op_generic_t *my_read(lio_data_service_fn_t *d, data_attr_t *a, data_cap_t *c, ds_int_t o, tbx_tbuf_t *b, ds_int_t p, ds_int_t l, int to) { return(check_cap(c) ? gop_dummy(gop_failure_status) : real_read(d, a, c, o, b, p, l, to)); }
static gop_op_generic_t *my_write(lio_data_service_fn_t *d, data_attr_t *a, data_cap_t *c, ds_int_t o, tbx_tbuf_t *b, ds_int_t p, ds_int_t l, int to) { return(check_cap(c) ? gop_dummy(gop_failure_status) : real_write(d, a, c, o, b, p, l, to)); }
static gop_op_generic_t *my_readv(lio_data_service_fn_t *d, data_attr_t *a, data_cap_t *c, int n, ex_tbx_iovec_t *v, tbx_tbuf_t *b, ds_int_t p, ds_int_t l, int to) { return(check_cap(c) ? gop_dummy(gop_failure_status) : real_readv(d, a, c, n, v, b, p, l, to)); }
static gop_op_generic_t *my_writev(lio_data_service_fn_t *d, data_attr_t *a, data_cap_t *c, int n, ex_tbx_iovec_t *v, tbx_tbuf_t *b, ds_int_t p, ds_int_t l, int to) { return(check_cap(c) ? gop_dummy(gop_failure_status) : real_writev(d, a, c, n, v, b, p, l, to)); }

//** Blacklists the 1st n_bl RIDs and has n_fail of them fail starting at fail_start
static void setup(int n_bl, int fail_start, int n_fail)
{
    int i;

    apr_thread_mutex_lock(bl->lock);
    pthread_mutex_lock(&lock);
    for (i=0; i<n_rid; i++) {
        entry[i].rid = rid[i]; entry[i].rs_added = 0; entry[i].recheck_time = apr_time_now() + apr_time_from_sec(3600);
        apr_hash_set(bl->table, rid[i], APR_HASH_KEY_STRING, (i < n_bl) ? &entry[i] : NULL);
        fails[i] = ((i >= fail_start) && (i < fail_start + n_fail)) ? 1 : 0;
    }
    pthread_mutex_unlock(&lock);
    apr_thread_mutex_unlock(bl->lock);
}

static lio_fd_t *fopen_lio(const char *mode)
{
    lio_fd_t *fd = NULL;
    gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags(mode), NULL, &fd, 60));
    if (!fd) { printf("open(%s, %s) failed\nRESULT: FAIL (1 wrong of 1)\n", t.path, mode); fflush(stdout); _exit(1); }
    return(fd);
}

static void fill(char *b, int seed) { int i; for (i=0; i<FSIZE; i++) b[i] = (char)(i*7 + (i>>11) + seed*31); }

static int do_write(char *b, const char *mode)
{
    lio_fd_t *fd = fopen_lio(mode);
    ex_off_t n = lio_write(fd, b, FSIZE, 0, NULL);
    int err = gop_sync_exec(lio_close_gop(fd));
    return((n == FSIZE) && (err == OP_STATE_SUCCESS));
}

//** Returns 1 if the read worked and has the right data, 0 if it failed and -1 if it worked but the data's wrong
static int do_read(char *want, char *b)
{
    lio_fd_t *fd = fopen_lio("r");
    ex_off_t n;

    memset(b, 0, FSIZE);
    n = lio_read(fd, b, FSIZE, 0, NULL);
    gop_sync_exec(lio_close_gop(fd));
    if (n != FSIZE) return(0);
    return((memcmp(want, b, FSIZE) == 0) ? 1 : -1);
}

int main(int argc, char **argv)
{
    static const int n_bl[] = { 0, 1, 2, 3, 5, 99 };  //** These and the failure counts below are for 6+3
    char *w, *r;
    int i, f, k, b, ok, seed = 1;

    setvbuf(stdout, NULL, _IOLBF, 0);
    lio_init(&argc, &argv);
    if (argc < 2) { printf("usage: blacklist_test [LIO options] --ini-hint-add lio/blacklist=blacklist @:path\n"); return(2); }
    t = lio_path_resolve(lio_gc->auto_translate, argv[1]);
    bl = t.lc->blacklist;
    if (bl == NULL) { printf("The blacklist isn't on.  Add --ini-hint-add lio/blacklist=blacklist\nRESULT: FAIL (1 wrong of 1)\n"); return(1); }
    bl->min_io_time = apr_time_from_sec(3600);  //** Only what's picked here gets blacklisted

    real_read = t.lc->ds->read; t.lc->ds->read = my_read;
    real_write = t.lc->ds->write; t.lc->ds->write = my_write;
    real_readv = t.lc->ds->readv; t.lc->ds->readv = my_readv;
    real_writev = t.lc->ds->writev; t.lc->ds->writev = my_writev;

    w = malloc(FSIZE); r = malloc(FSIZE);
    fill(w, 0);
    learn = 1; ok = do_write(w, "w+"); learn = 0;
    printf("made the file: %s, on %d RIDs\n", (ok) ? "ok" : "FAILED", n_rid);
    if ((!ok) || (n_rid != 9)) { printf("This test assumes a 6+3 JErasure file, so 9 RIDs\nRESULT: FAIL (1 wrong of 1)\n"); fflush(stdout); _exit(1); }

    for (i=0; i<6; i++) {
        b = (n_bl[i] > n_rid) ? n_rid : n_bl[i];
        for (f=0; f<4; f++) {
            fill(w, seed++);
            setup(b, n_rid-f, f);
            ok = do_write(w, "r+");
            setup(0, 0, 0);
            CHECK(ok, "write with %d RIDs blacklisted and %d failing: failed", b, f);
            if (!ok) { printf("  stopping since the file's damaged\n"); goto done; }
            k = do_read(w, r);
            CHECK(k == 1, "write with %d RIDs blacklisted and %d failing: reading it back %s", b, f, (k == 0) ? "failed" : "got the wrong data");
            if ((b >= 2) && (f == 0)) {
                setup(0, 0, 3); k = do_read(w, r);
                CHECK(k == 1, "write with %d RIDs blacklisted: reading it with the 1st 3 failing %s", b, (k == 0) ? "failed" : "got the wrong data");
                setup(0, n_rid-3, 3); k = do_read(w, r);
                CHECK(k == 1, "write with %d RIDs blacklisted: reading it with the last 3 failing %s", b, (k == 0) ? "failed" : "got the wrong data");
                setup(0, 0, 0);
            }
        }
    }

    fill(w, seed++);
    ok = do_write(w, "r+");
    CHECK(ok, "write with nothing wrong failed");
    for (i=0; i<6; i++) {
        b = (n_bl[i] > n_rid) ? n_rid : n_bl[i];
        for (f=0; f<5; f++) {
            setup(b, n_rid-f, f);
            k = do_read(w, r);
            CHECK(k == ((f < 4) ? 1 : 0), "read with %d RIDs blacklisted and %d failing: %s", b, f, (k == 0) ? "failed" : ((k == 1) ? "worked" : "got the wrong data"));
        }
    }

    //** It's left failing for the close in do_write()
    fill(w, seed++);
    setup(0, 0, 4);
    ok = do_write(w, "r+");
    CHECK(ok == 0, "write with 4 RIDs failing: worked");

done:
    setup(0, 0, 0);
    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchecks);
    free(w); free(r);
    lio_path_release(&t);
    lio_shutdown();
    return((nwrong == 0) ? 0 : 1);
}
