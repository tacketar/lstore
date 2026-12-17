//** crypt_unit - Unit test of the encryption at rest code in src/lio/segment.c: crypt_loadkeys() and the crypt
//** next_block routines the LUN and linear segments use for their device I/O.  liblio doesn't export them, so build.sh
//** copies that part of segment.c to crypt_code.c, which is included here.
//**
//** usage: crypt_unit [iterations [seed]]       Default: 300 iterations per layout and a seed from the clock
//**
//** Known answers.  A key and nonce stored the way an exnode stores them, the scale for 9 devices of 16388 byte chunks,
//** and the ciphertext of fixed data at fixed places: whole chunks, a repair's write of some stripes, part of a chunk,
//** and devices that rotate (n_shift).  A round trip can't catch a change to where a chunk's keystream starts since
//** the same code writes and reads.  These can, and data already on the depots needs the same answers.  The ciphertext
//** is also checked against each chunk's keystream worked out here, with the scale of 257 the data was written with.
//**
//** Random ops.  For 12 layouts, 6 with rotating devices, each op writes or reads a random list of one device's ranges
//** of any size and alignment, like a repair's writes or the inspect scan's 4 byte reads, at a random offset in the
//** buffer.  The "transport" asks for random amounts and some of the time starts over, like a retry.  Writes are
//** checked against each chunk's keystream and reads have to give back the data.  Some chunks were never written and
//** have to read back as 0's.  A piece of a chunk whose ciphertext is all 0's is taken to be such a hole, so the data
//** is made with no 0 bytes of ciphertext.
//**
//** A buffer shorter than the ranges.  A write has to fail at the piece that doesn't fit instead of handing back what
//** was in crypt_buffer, and a read has to fail once it can't copy a piece, after copying what fits.

#define _log_module_index 160

#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <sodium.h>
#include <zmq.h>
#include <tbx/iniparse.h>
#include <tbx/log.h>
#include <tbx/random.h>
#include <tbx/string_token.h>
#include <tbx/transfer_buffer.h>
#include <tbx/type_malloc.h>
#include <lio/segment.h>
#include "ds.h"
#include "ex3.h"
#include "ex3/types.h"
#include "data_block.h"
#include "segment.h"

#include "crypt_code.c"

#define MAX_WRONG_SHOWN 20
#define KAT_CHUNK 16388     //** 16384 of data and jerasure's 4 byte magic
#define KAT_NDEV  9
#define KAT_SCALE 257       //** The scale the data on the depots was written with for KAT_NDEV x KAT_CHUNK

static int nwrong = 0, nchecks = 0;

static void wrong(const char *fmt, ...)
{
    va_list ap;

    nwrong++;
    if (nwrong > MAX_WRONG_SHOWN) return;
    printf("  WRONG  ");
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    printf("\n");
}

//** The layout being tested.  A device holds M chunks.  Device chunk d is in stripe d of a row that starts at Lbase
//** in the segment.  Its place in the stripe is (DEVI + d*NSH) % NDEV, like lun_row_decompose()
static int64_t C, NDEV, SS, M, Lbase, NSH, DEVI;
static crypt_info_t ci;

static int64_t rnd(int64_t lo, int64_t hi) { return lo + (int64_t)(random() % (hi - lo + 1)); }

static int64_t chunk_lun(int64_t d) { return Lbase + d*SS + ((DEVI + d*NSH) % NDEV)*C; }

//** The keystream of the chunk that starts at L in the segment
static void chunk_keystream(unsigned char *ks, int64_t L, int64_t scale)
{
    memset(ks, 0, C);
    crypto_stream_xchacha20_xor_ic(ks, ks, C, (unsigned char *)ci.crypt_nonce, (uint64_t)(L/C)*scale, (unsigned char *)ci.crypt_key);
}

//** The crypt state for an op on the device ranges a[]/len[], with the buffer starting at boff
static void setup(crypt_rw_t *rw, int n, int64_t *a, int64_t *len, ex_tbx_iovec_t *ex, ex_off_t *lo, ex_off_t *co, ex_off_t *cd, int64_t boff, char *cb)
{
    int i;

    memset(rw, 0, sizeof(*rw));
    rw->info = &ci; rw->prev_bufoff = -1; rw->n_ex = n; rw->ex_iov = ex; rw->lun_offset = lo; rw->chunk_off = co;
    rw->chunk_dev = cd; rw->n_shift = NSH; rw->n_devices = NDEV; rw->buf_off = boff; rw->crypt_buffer = cb;
    for (i=0; i<n; i++) {
        ex[i].offset = a[i]; ex[i].len = len[i];
        cd[i] = (DEVI + (a[i]/C)*NSH) % NDEV;
        lo[i] = chunk_lun(a[i]/C);
        co[i] = a[i] % C;
    }
}

//** Device position of op position q
static int64_t op2dev(int n, int64_t *a, int64_t *len, int64_t q)
{
    int i;

    for (i=0; i<n; i++) {
        if (q < len[i]) return(a[i] + q);
        q -= len[i];
    }
    return(-1);
}

//** The user's buffer as pieces of random sizes.  iov needs room for total pieces
static void make_tbuf(tbx_tbuf_t *tb, unsigned char *buf, int64_t total, tbx_iovec_t *iov)
{
    int64_t p = 0, l;
    int n = 0;

    while (p < total) {
        l = rnd(1, (rnd(0,1) ? 7 : C+5));
        if (p + l > total) l = total - p;
        iov[n].iov_base = buf + p; iov[n].iov_len = l; n++; p += l;
    }
    tbx_tbuf_vec(tb, total, n, iov);
}

//** Runs the op like a transport does: asks for up to step bytes at a time, or a random amount if step is 0, and
//** copies each block handed back to or from dev.  It's 0 if the routine did what it should.
static int transport(tbx_tbuf_t *tb, int is_write, int n, int64_t *a, int64_t *len, int64_t boff, int64_t total, unsigned char *dev, int step, int retry, const char *what)
{
    tbx_tbuf_var_t tbv;
    int64_t pos, want, i;
    int k, err;

    tbx_tbuf_var_init(&tbv);
    for (k=0; k<2; k++) {  //** The 2nd pass starts over, like a retry
        pos = boff;
        while (pos < boff + total) {
            want = (step > 0) ? step : rnd(1, (rnd(0,1) ? 9 : 2*C));
            if (pos + want > boff + total) want = boff + total - pos;
            tbv.nbytes = want;
            err = tbx_tbuf_next(tb, pos, &tbv);
            if ((err != TBUFFER_OK) || (tbv.n_iov != 1) || (tbv.nbytes <= 0) || ((int64_t)tbv.nbytes > want)) {
                wrong("%s: next_block at %ld asked for %ld: err=%d n_iov=%d nbytes=%zu", what, pos, want, err, tbv.n_iov, tbv.nbytes);
                return(1);
            }
            for (i=0; i<(int64_t)tbv.nbytes; i++) {
                if (is_write) {
                    dev[op2dev(n, a, len, pos - boff + i)] = ((unsigned char *)tbv.buffer[0].iov_base)[i];
                } else {
                    ((unsigned char *)tbv.buffer[0].iov_base)[i] = dev[op2dev(n, a, len, pos - boff + i)];
                }
            }
            pos += tbv.nbytes;
        }
        if (!retry) break;
    }
    tbv.nbytes = 10;
    if (tbx_tbuf_next(tb, boff + total, &tbv) != TBUFFER_OUTOFSPACE) {
        wrong("%s: the end of the op isn't TBUFFER_OUTOFSPACE", what);
        return(1);
    }
    return(0);
}

//*************************************************************************************************
// Known answers
//*************************************************************************************************

//** crypt_bin2etext() of key byte i = i*7+3 and nonce byte i = i*11+5, as an exnode stores them
static const char *kat_key_text = "0\\$2RSa0@M@j3(Ins6/DOB9-y\\[KcVujTfPpK:iJk<";
static const char *kat_nonce_text = "1RqR1f*4\\%7u1!qdIiKTjWzo\\#p&Q3pu";

typedef struct {
    const char *name;
    int64_t nshift, dev, row;      //** row is where the row starts, in stripes
    int n;
    int64_t a[3], len[3];          //** The device ranges: where each starts on the device, and its length
    const char *hash;              //** BLAKE2b-128 of the ciphertext in op order, in hex
} kat_t;

static kat_t kat[] = {
    { "3 whole chunks", 0, 4, 5, 1, { 2*KAT_CHUNK }, { 3*KAT_CHUNK }, "247268b2fdad7a5d862bfe6238de9998" },
    { "3 ranges like a repair's write, the last part of a chunk", 0, 7, 0, 3, { KAT_CHUNK, 4*KAT_CHUNK, 7*KAT_CHUNK+100 }, { KAT_CHUNK, 2*KAT_CHUNK, 3900 }, "b41a7312a3af03ee4aa4d7160fc1f54c" },
    { "devices rotating by 1 each stripe", 1, 3, 2, 2, { 0, 6*KAT_CHUNK+5 }, { 4*KAT_CHUNK, 2*KAT_CHUNK }, "fa35b62c8c0a920a0e4989d2df01c394" }
};

static void kat_load(int64_t chunk, int64_t stripe)
{
    char ini[1024];
    tbx_inip_file_t *fd;

    snprintf(ini, sizeof(ini), "[lun]\ncrypt_key=%s\ncrypt_nonce=%s\n", kat_key_text, kat_nonce_text);
    fd = tbx_inip_string_read(ini, 0);
    memset(&ci, 0, sizeof(ci));
    if (crypt_loadkeys(&ci, fd, "lun", 0, chunk, stripe) != 0) wrong("crypt_loadkeys() failed for the known key");
    tbx_inip_destroy(fd);
}

static void hex(unsigned char *b, int n, char *out)
{
    int i;
    for (i=0; i<n; i++) sprintf(out + 2*i, "%02x", b[i]);
}

static void known_answers()
{
    unsigned char kb[SEGMENT_CRYPT_KEY_LEN], nb[SEGMENT_CRYPT_NONCE_LEN], h[16], *pt, *ct, *back, *ks;
    char hs[33], *etext, cb[KAT_CHUNK];
    int64_t a[3], len[3], total, q, x, d, i;
    ex_tbx_iovec_t ex[3]; ex_off_t lo[3], co[3], cd[3];
    crypt_rw_t rw;
    tbx_tbuf_t tb, tbu;
    int k, bad, nw0;

    for (i=0; i<SEGMENT_CRYPT_KEY_LEN; i++) kb[i] = i*7 + 3;
    for (i=0; i<SEGMENT_CRYPT_NONCE_LEN; i++) nb[i] = i*11 + 5;

    //** The table's filled in from this when it's made.  Data on the depots needs it to stay the same
    if ((kat_key_text[0] == 0) || (kat_nonce_text[0] == 0)) {
        etext = crypt_bin2etext((char *)kb, SEGMENT_CRYPT_KEY_LEN); printf("  key text: %s\n", etext); tbx_free(etext);
        etext = crypt_bin2etext((char *)nb, SEGMENT_CRYPT_NONCE_LEN); printf("  nonce text: %s\n", etext); tbx_free(etext);
        wrong("the known answer key and nonce aren't filled in");
        return;
    }

    C = KAT_CHUNK; NDEV = KAT_NDEV; SS = C*NDEV;
    kat_load(C, SS);
    nchecks++;
    if ((ci.crypt_key == NULL) || (memcmp(ci.crypt_key, kb, SEGMENT_CRYPT_KEY_LEN) != 0) || (memcmp(ci.crypt_nonce, nb, SEGMENT_CRYPT_NONCE_LEN) != 0)) {
        wrong("crypt_loadkeys() didn't decode the stored key and nonce to the known bytes");
        return;
    }
    nchecks++;
    if (ci.crypt_chunk_scale != KAT_SCALE) wrong("the scale for %d devices of %d byte chunks is %ld, not %d", KAT_NDEV, KAT_CHUNK, ci.crypt_chunk_scale, KAT_SCALE);

    ks = malloc(C);
    for (k=0; k<(int)(sizeof(kat)/sizeof(kat[0])); k++) {
        NSH = kat[k].nshift; DEVI = kat[k].dev; Lbase = kat[k].row*SS; nw0 = nwrong;
        total = 0;
        for (i=0; i<kat[k].n; i++) { a[i] = kat[k].a[i]; len[i] = kat[k].len[i]; total += len[i]; }
        pt = malloc(total); ct = calloc(1, 12*C); back = malloc(total);
        for (q=0; q<total; q++) { x = op2dev(kat[k].n, a, len, q); pt[q] = (x*131 + (x/C)*7 + 17) & 0xff; }

        //** Write it.  The ciphertext lands in ct at its place on the device
        tbx_tbuf_single(&tbu, total, (char *)pt);
        setup(&rw, kat[k].n, a, len, ex, lo, co, cd, 0, cb);
        rw.tbuf_crypt = tbu;
        tbx_tbuf_fn(&tb, total, &rw, crypt_write_op_next_block);
        nchecks++;
        if (transport(&tb, 1, kat[k].n, a, len, 0, total, ct, 5000, 0, kat[k].name) != 0) goto next;

        //** Against each chunk's keystream with the scale the data was written with
        bad = 0; d = -1;
        for (q=0; q<total; q++) {
            x = op2dev(kat[k].n, a, len, q);
            if (x/C != d) { d = x/C; chunk_keystream(ks, chunk_lun(d), KAT_SCALE); }
            if (ct[x] != (pt[q] ^ ks[x%C])) { bad = 1; break; }
        }
        nchecks++;
        if (bad) wrong("%s: the ciphertext at device byte %ld isn't the keystream of the chunk at segment offset %ld", kat[k].name, x, chunk_lun(x/C));

        //** and the stored answer
        for (q=0; q<total; q++) back[q] = ct[op2dev(kat[k].n, a, len, q)];
        crypto_generichash(h, sizeof(h), back, total, NULL, 0);
        hex(h, sizeof(h), hs);
        nchecks++;
        if (kat[k].hash[0] == 0) {
            printf("  %s: hash %s\n", kat[k].name, hs);
            wrong("%s: the known answer isn't filled in", kat[k].name);
        } else if (strcmp(hs, kat[k].hash) != 0) {
            wrong("%s: the ciphertext's hash is %s, not %s", kat[k].name, hs, kat[k].hash);
        }

        //** Read it back
        memset(back, 0, total);
        tbx_tbuf_single(&tbu, total, (char *)back);
        setup(&rw, kat[k].n, a, len, ex, lo, co, cd, 0, cb);
        memset(cb, 0, sizeof(cb));
        rw.tbuf_crypt = tbu;
        tbx_tbuf_fn(&tb, total, &rw, crypt_read_op_next_block);
        nchecks++;
        if (transport(&tb, 0, kat[k].n, a, len, 0, total, ct, 7000, 0, kat[k].name) == 0) {
            rw.crypt_flush = 1;
            if (crypt_read_op_next_block(&tb, 0, NULL) != TBUFFER_OK) wrong("%s: the read's final call failed", kat[k].name);
            if (memcmp(back, pt, total) != 0) wrong("%s: it didn't read back", kat[k].name);
        }
next:
        if (nwrong == nw0) printf("  %s: ok\n", kat[k].name);
        free(pt); free(ct); free(back);
    }
    free(ks);
    crypt_destroykeys(&ci);
}

//*************************************************************************************************
// Random ops
//*************************************************************************************************

static unsigned char *KS, *P;  //** Keystream and data, for the device's M chunks

//** Random ranges that don't touch, so they aren't merged.  1 in 4 times they're whole chunks, like a repair's write
static int make_ranges(int64_t *a, int64_t *len, int maxr)
{
    int n = rnd(1, maxr), i, j, k;
    int64_t pos, end = M*C, t;

    if (rnd(0, 3) == 0) {
        pos = rnd(0, 2) * C;
        for (i=0; (i<n) && (pos < end); i++) {
            a[i] = pos; len[i] = rnd(1, 3) * C;
            if (a[i] + len[i] > end) len[i] = end - a[i];
            pos = a[i] + len[i] + rnd(1, 2) * C;
        }
        return(i);
    }

    pos = rnd(0, C*2);
    for (i=0; (i<n) && (pos < end - 1); i++) {
        a[i] = pos;
        k = rnd(0, 3);
        if (k == 0) {
            len[i] = rnd(1, 8);
        } else if (k == 1) {
            len[i] = C - (pos % C);
        } else {
            len[i] = rnd(1, 3*C);
        }
        if (a[i] + len[i] > end) len[i] = end - a[i];
        pos = a[i] + len[i] + rnd(1, C);
    }
    n = i;
    if (rnd(0, 1)) {  //** Any order
        for (i=n-1; i>0; i--) { j = rnd(0, i); t = a[i]; a[i] = a[j]; a[j] = t; t = len[i]; len[i] = len[j]; len[j] = t; }
    }
    return(n);
}

static void random_op(int it, int is_write)
{
    int64_t a[16], len[16], total, boff, i, d, q;
    ex_tbx_iovec_t ex[16]; ex_off_t lo[16], co[16], cd[16];
    unsigned char *ubuf, *dev, want;
    tbx_iovec_t *uiov;
    char *cb = malloc(C);
    crypt_rw_t rw;
    tbx_tbuf_t tb, tbu;
    char what[128];
    int n;

    n = make_ranges(a, len, 12);
    total = 0;
    for (i=0; i<n; i++) total += len[i];
    boff = rnd(0, 1) ? 0 : rnd(1, 3*C);
    ubuf = malloc(boff + total);
    uiov = malloc(sizeof(tbx_iovec_t) * (boff + total));
    dev = malloc(M*C);
    snprintf(what, sizeof(what), "C=%ld n_devices=%ld n_shift=%ld dev=%ld op %d %s with %d ranges", C, NDEV, NSH, DEVI, it, is_write ? "write" : "read", n);
    nchecks++;

    if (is_write) {  //** The user's buffer has the data and the device gets ciphertext
        memset(cb, 0xA5, C);
        memset(ubuf, 0x5A, boff);
        for (q=0; q<total; q++) ubuf[boff+q] = P[op2dev(n, a, len, q)];
        make_tbuf(&tbu, ubuf, boff + total, uiov);
        setup(&rw, n, a, len, ex, lo, co, cd, boff, cb);
        rw.tbuf_crypt = tbu;
        tbx_tbuf_fn(&tb, total, &rw, crypt_write_op_next_block);
        memset(dev, 0, M*C);
        if (transport(&tb, 1, n, a, len, boff, total, dev, 0, rnd(0, 3) == 0, what) != 0) goto done;
        for (q=0; q<total; q++) {
            d = op2dev(n, a, len, q);
            if (dev[d] != (P[d] ^ KS[d])) { wrong("%s: ciphertext wrong at op byte %ld, device byte %ld", what, q, d); goto done; }
        }
        for (i=0; i<boff; i++) if (ubuf[i] != 0x5A) { wrong("%s: the buffer before the op changed", what); goto done; }
    } else {  //** The device has ciphertext, or 0's for a chunk that was never written.  The user gets the data or 0's
        for (d=0; d<M; d++) {
            if (d % 5 == 3) { memset(dev + d*C, 0, C); continue; }
            for (i=d*C; i<(d+1)*C; i++) dev[i] = P[i] ^ KS[i];
        }
        memset(ubuf, 0x5A, boff + total);
        make_tbuf(&tbu, ubuf, boff + total, uiov);
        setup(&rw, n, a, len, ex, lo, co, cd, boff, cb);
        memset(cb, 0, C);
        rw.tbuf_crypt = tbu;
        tbx_tbuf_fn(&tb, total, &rw, crypt_read_op_next_block);
        if (transport(&tb, 0, n, a, len, boff, total, dev, 0, rnd(0, 3) == 0, what) != 0) goto done;
        rw.crypt_flush = 1;
        if (crypt_read_op_next_block(&tb, 0, NULL) != TBUFFER_OK) { wrong("%s: the final call failed", what); goto done; }
        for (q=0; q<total; q++) {
            d = op2dev(n, a, len, q);
            want = ((d/C) % 5 == 3) ? 0 : P[d];
            if (ubuf[boff+q] != want) { wrong("%s: read %d at op byte %ld, device byte %ld, not %d", what, ubuf[boff+q], q, d, want); goto done; }
        }
        for (i=0; i<boff; i++) if (ubuf[i] != 0x5A) { wrong("%s: the buffer before the op changed", what); goto done; }
        for (i=0; i<C; i++) if (cb[i] != 0) { wrong("%s: crypt_buffer wasn't cleared", what); goto done; }
    }
done:
    free(ubuf); free(uiov); free(dev); free(cb);
}

static void random_ops(int iters)
{
    //** C, n_devices, row start in chunks, n_shift, device.  With rotation the row starts on a stripe
    int64_t geo[][5] = { {16388, 9, 0, 0, 0}, {16384, 9, 0, 0, 0}, {100, 3, 7, 0, 0}, {64, 1, 5, 0, 0}, {130, 4, 0, 0, 0}, {16388, 16, 3, 0, 0},
                         {16388, 9, 0, 1, 3}, {16388, 9, 0, 1, 8}, {16388, 9, 18, 2, 0}, {100, 3, 6, 1, 2}, {130, 4, 0, 3, 1}, {64, 5, 5, 7, 4} };
    int g, it, nw0;
    int64_t d;

    for (g=0; g<(int)(sizeof(geo)/sizeof(geo[0])); g++) {
        C = geo[g][0]; NDEV = geo[g][1]; SS = C*NDEV; M = 12; Lbase = geo[g][2]*C; NSH = geo[g][3]; DEVI = geo[g][4];
        kat_load(C, SS);
        KS = malloc(M*C); P = malloc(M*C);
        for (d=0; d<M; d++) chunk_keystream(KS + d*C, chunk_lun(d), ci.crypt_chunk_scale);
        randombytes_buf(P, M*C);
        for (d=0; d<M*C; d++) if ((P[d] ^ KS[d]) == 0) P[d] ^= 1;  //** No 0 bytes of ciphertext.  See the top
        nw0 = nwrong;
        for (it=0; it<iters; it++) random_op(it, it % 2);
        printf("  C=%ld n_devices=%ld n_shift=%ld dev=%ld: %d ops, %d wrong\n", C, NDEV, NSH, DEVI, iters, nwrong - nw0);
        free(KS); free(P);
        crypt_destroykeys(&ci);
    }
}

//*************************************************************************************************
// A buffer shorter than the ranges
//*************************************************************************************************

//** Drives the op like transport() but stops at the 1st error.  It's the op position it failed at, or total if it didn't
static int64_t run_until_error(tbx_tbuf_t *tb, int is_write, int n, int64_t *a, int64_t *len, int64_t boff, int64_t total, unsigned char *dev)
{
    tbx_tbuf_var_t tbv;
    int64_t pos, want, i;

    tbx_tbuf_var_init(&tbv);
    for (pos = boff; pos < boff + total; pos += tbv.nbytes) {
        want = 7;
        if (pos + want > boff + total) want = boff + total - pos;
        tbv.nbytes = want;
        if (tbx_tbuf_next(tb, pos, &tbv) != TBUFFER_OK) return(pos - boff);
        for (i=0; i<(int64_t)tbv.nbytes; i++) {
            if (is_write) {
                dev[op2dev(n, a, len, pos - boff + i)] = ((unsigned char *)tbv.buffer[0].iov_base)[i];
            } else {
                ((unsigned char *)tbv.buffer[0].iov_base)[i] = dev[op2dev(n, a, len, pos - boff + i)];
            }
        }
    }
    return(total);
}

//** Ranges of 250 and 120 bytes on a device with 100 byte chunks, so the op's pieces start at 0, 90, 190, 250 and 350.
//** The buffer ends in the piece at 90, or in the last one.  A write has to fail at the start of the piece that doesn't
//** fit, and what it handed back before that has to be the ciphertext.  A read has to fail when that piece is finished:
//** at the start of the next one, or the final call for the last.  What fits has to be the data, and the bytes before
//** the op's place in the buffer are left alone.
static void short_buffer()
{
    int64_t a[2] = { 10, 400 }, len[2] = { 250, 120 }, total = 370, boff = 7, q, d, at, x;
    int64_t have[2] = { 150, 360 }, wfail[2] = { 90, 350 }, rfail[2] = { 190, 370 };
    ex_tbx_iovec_t ex[2]; ex_off_t lo[2], co[2], cd[2];
    unsigned char *ubuf, *dev;
    char *cb;
    crypt_rw_t rw;
    tbx_tbuf_t tb, tbu;
    char what[96];
    int c, err;

    C = 100; NDEV = 3; SS = C*NDEV; M = 12; Lbase = 0; NSH = 0; DEVI = 0;
    kat_load(C, SS);
    KS = malloc(M*C); P = malloc(M*C); dev = malloc(M*C); cb = malloc(C); ubuf = malloc(boff + total);
    for (d=0; d<M; d++) chunk_keystream(KS + d*C, chunk_lun(d), ci.crypt_chunk_scale);
    randombytes_buf(P, M*C);
    for (d=0; d<M*C; d++) if ((P[d] ^ KS[d]) == 0) P[d] ^= 1;

    for (c=0; c<2; c++) {
        //** The write
        snprintf(what, sizeof(what), "write of %ld bytes from a buffer with %ld", total, have[c]);
        for (q=0; q<have[c]; q++) ubuf[boff+q] = P[op2dev(2, a, len, q)];
        tbx_tbuf_single(&tbu, boff + have[c], (char *)ubuf);
        setup(&rw, 2, a, len, ex, lo, co, cd, boff, cb);
        memset(cb, 0xA5, C);
        rw.tbuf_crypt = tbu;
        tbx_tbuf_fn(&tb, total, &rw, crypt_write_op_next_block);
        memset(dev, 0, M*C);
        at = run_until_error(&tb, 1, 2, a, len, boff, total, dev);
        nchecks++;
        if (at != wfail[c]) {
            wrong("%s: it failed at op byte %ld, not %ld where the piece that doesn't fit starts", what, at, wfail[c]);
        } else {
            for (q=0; q<at; q++) {
                x = op2dev(2, a, len, q);
                if (dev[x] != (P[x] ^ KS[x])) { wrong("%s: ciphertext wrong at op byte %ld", what, q); break; }
            }
            if (q == at) printf("  %s: ok, failed at op byte %ld\n", what, at);
        }

        //** The read
        snprintf(what, sizeof(what), "read of %ld bytes into a buffer with room for %ld", total, have[c]);
        for (d=0; d<M*C; d++) dev[d] = P[d] ^ KS[d];
        memset(ubuf, 0x5A, boff + have[c]);
        tbx_tbuf_single(&tbu, boff + have[c], (char *)ubuf);
        setup(&rw, 2, a, len, ex, lo, co, cd, boff, cb);
        memset(cb, 0, C);
        rw.tbuf_crypt = tbu;
        tbx_tbuf_fn(&tb, total, &rw, crypt_read_op_next_block);
        at = run_until_error(&tb, 0, 2, a, len, boff, total, dev);
        rw.crypt_flush = 1;
        err = crypt_read_op_next_block(&tb, 0, NULL);
        nchecks++;
        if ((at < total) ? (at != rfail[c]) : ((rfail[c] != total) || (err == TBUFFER_OK))) {
            wrong("%s: %s at op byte %ld and the final call %s.  It should fail %s", what, (at < total) ? "it failed" : "it didn't fail", at,
                  (err == TBUFFER_OK) ? "worked" : "failed", (rfail[c] < total) ? "at the next piece" : "in the final call");
        } else {
            for (q=0; q<have[c]; q++) if (ubuf[boff+q] != P[op2dev(2, a, len, q)]) break;
            for (x=0; x<boff; x++) if (ubuf[x] != 0x5A) break;
            if (q < have[c]) {
                wrong("%s: the data that fits is wrong at op byte %ld", what, q);
            } else if (x < boff) {
                wrong("%s: the buffer before the op changed", what);
            } else {
                printf("  %s: ok, failed %s\n", what, (at < total) ? "at the next piece" : "in the final call");
            }
        }
    }

    free(KS); free(P); free(dev); free(cb); free(ubuf);
    crypt_destroykeys(&ci);
}

int main(int argc, char **argv)
{
    int iters = (argc > 1) ? atoi(argv[1]) : 300;
    unsigned int seed = (argc > 2) ? (unsigned int)strtoul(argv[2], NULL, 10) : (unsigned int)time(NULL);

    if (sodium_init() < 0) { printf("sodium_init() failed\nRESULT: FAIL (1 wrong of 1)\n"); return(1); }
    srandom(seed);
    printf("crypt_unit: %d ops per layout, seed %u\n", iters, seed);

    printf("Known answers\n");
    known_answers();
    printf("Random ops\n");
    random_ops(iters);
    printf("A buffer shorter than the ranges\n");
    short_buffer();

    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchecks);
    return((nwrong == 0) ? 0 : 1);
}
