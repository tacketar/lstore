/*
   Copyright 2016 Vanderbilt University

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

#define _log_module_index 165

#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <limits.h>
#include <string.h>

#include "tbx/assert_result.h"
#include "tbx/log.h"
#include "tbx/random.h"
#include "tbx/type_malloc.h"
#include "transfer_buffer.h"

void tbx_tbuf_var_nbytes_set(tbx_tbuf_var_t *tbv, size_t nbytes) {
    tbv->nbytes = nbytes;
}

tbx_iovec_t * tbx_tbuf_var_buffer_get(tbx_tbuf_var_t *tbv) {
    return tbv->buffer;
}

int tbx_tbuf_var_n_iov_get(tbx_tbuf_var_t *tbv) {
    return tbv->n_iov;
}

int tbx_tbuf_next_block(tbx_tbuf_t *tb, size_t off, tbx_tbuf_var_t *tbv) {
    return tb->next_block(tb, off, tbv);
}

size_t tbx_tbuf_var_size() {
    return sizeof(tbx_tbuf_var_t);
}

int tbx_tbuf_next(tbx_tbuf_t *tb, size_t off, tbx_tbuf_var_t *tbv) {
    return tb->next_block(tb, off, tbv);
}

//*************************************************************
// tbx_tbuf_var_create - Creates a transfer buffer VARIABLE containing
//     tbuffer state information
//*************************************************************

tbx_tbuf_var_t *tbx_tbuf_var_create()
{
    tbx_tbuf_var_t *tbv;

    tbx_type_malloc(tbv, tbx_tbuf_var_t, 1);
    tbx_tbuf_var_init(tbv);

    return(tbv);
}

//*************************************************************
// tbx_tbuf_var_destroy - Destroys a previously created transfer buffer
//    VARIABLE
//*************************************************************

void tbx_tbuf_var_destroy(tbx_tbuf_var_t *tbv)
{
    tbx_free(tbv);
}

//*************************************************************
// tbx_tbuf_create - Creates a transfer buffer
//*************************************************************

tbx_tbuf_t *tbx_tbuf_create()
{
    tbx_tbuf_t *tb;

    tbx_type_malloc_clear(tb, tbx_tbuf_t, 1);

    return(tb);
}

//*************************************************************
// tbx_tbuf_destroy - Destroys a previously created transfer buffer
//*************************************************************

void tbx_tbuf_destroy(tbx_tbuf_t *tb)
{
    tbx_free(tb);
}

//*************************************************************
//  tbuf_next_block - Default routine for buffer transfers R/W data.  It hands back at most what was asked for and
//     never past the buffer's size, so the pieces it returns hold exactly tbv->nbytes.  Callers like the socket and
//     file segment code give all of the pieces to readv()/writev().  Past the size it's TBUFFER_OUTOFSPACE, and past
//     the pieces too, if they hold less than the size.  The pieces can hold more, or less, than the size since
//     tbx_tbuf_vec() is given both.
//*************************************************************

int tb_next_block(tbx_tbuf_t *tb, size_t pos, tbx_tbuf_var_t *tbv)
{
    tbx_tbuf_info_t   *ti = &(tb->buf);
    tbx_iovec_t    *v = ti->iov;
    int i, slot;
    size_t sum, ds, len, want, eoff;

    if (pos >= ti->total_bytes) {
        log_printf(15, "ERROR pos=%zu >= ti->total_bytes=%zu\n", pos, ti->total_bytes);
        return(TBUFFER_OUTOFSPACE);
    }
    want = ti->total_bytes - pos;  //** What's left of the buffer.  It's not added to pos, so a huge length can't wrap
    if (tbv->nbytes < want) want = tbv->nbytes;

    //** Find the piece holding pos.  The search starts at the one found last time unless that's past pos, or the
    //** tbv was used on another buffer with fewer pieces.
    sum = tbv->priv.slot_total_pos;
    if ((pos < sum) || (tbv->priv.curr_slot < 0) || (tbv->priv.curr_slot >= ti->n)) {
        sum = 0;
        tbv->priv.curr_slot = 0;
    }
    for (i=tbv->priv.curr_slot; i<ti->n; i++) {
        ds = sum + v[i].iov_len;
        if (ds > pos) break;
        sum = ds;
    }
    if (i >= ti->n) {  //** The pieces ran out before the size did.  Or there aren't any
        log_printf(15, "ERROR pos=%zu is past the pieces, which hold %zu of total_bytes=%zu\n", pos, sum, ti->total_bytes);
        return(TBUFFER_OUTOFSPACE);
    }

    //** Found my slot.  The offset into it isn't an int since an element can be 2G or more
    slot = i;
    tbv->priv.slot_total_pos = sum;
    tbv->priv.curr_slot = slot;
    eoff = pos - sum;

    if ((eoff > 0) || (v[slot].iov_len >= want)) {  //** Mid piece, or the piece holds all that's wanted, so it's part of the piece
        tbv->priv.single.iov_base = (v[slot].iov_base != NULL) ? (char *)v[slot].iov_base + eoff : NULL;
        len = v[slot].iov_len - eoff;
        tbv->priv.single.iov_len = (len > want) ? want : len;
        tbv->buffer = &(tbv->priv.single);
        tbv->n_iov = 1;
        tbv->nbytes = tbv->priv.single.iov_len;
        return(TBUFFER_OK);
    }

    //** Starts at a piece and wants more than it holds.  Hand back the whole pieces that fit.  If the next one doesn't,
    //** the caller comes back for it.  It's compared with what's still wanted so the sum can't wrap.
    len = 0;
    for (i=slot; (i<ti->n) && (v[i].iov_len <= want - len); i++) len += v[i].iov_len;
    tbv->buffer = &(v[slot]);
    tbv->n_iov = i - slot;   //** At least 1 since the 1st piece is smaller than what's wanted
    tbv->nbytes = len;

    return(TBUFFER_OK);
}

//***************************************************************************
//  tbuffer_single - Simple single buffer transfer
//***************************************************************************

void tbx_tbuf_single(tbx_tbuf_t *tb, size_t nbytes, char *buffer)
{
    tb->buf.n = 1;
    tb->buf.total_bytes = nbytes;
    tb->buf.iov = &(tb->buf.io_single);
    tb->arg = NULL;

    tb->next_block = tb_next_block;

    tb->buf.iov->iov_base = buffer;
    tb->buf.iov->iov_len = nbytes;
}

//***************************************************************************
//  tbuffer_vec - Mulitple buffer transfer
//***************************************************************************

void tbx_tbuf_vec(tbx_tbuf_t *tb, size_t total_bytes, size_t n_vec, tbx_iovec_t *iov)
{
    tb->buf.n = n_vec;
    tb->buf.total_bytes = total_bytes;
    tb->buf.iov = iov;
    tb->arg = NULL;

    tb->next_block = tb_next_block;
}


//***************************************************************************
//  tbuffer_fn - User specified transfer function
//***************************************************************************

void tbx_tbuf_fn(tbx_tbuf_t *tb, size_t total_bytes, void *arg, int (*next_block)(tbx_tbuf_t *tb, size_t pos, tbx_tbuf_var_t *tbv))

{
    tb->arg = arg;
    tb->next_block = next_block;
    tb->buf.total_bytes = total_bytes;
}


//***************************************************************************
//  tbuffer_size - Returns the buffer size
//***************************************************************************

size_t tbx_tbuf_size(tbx_tbuf_t *tb)
{
    return(tb->buf.total_bytes);
}

//***************************************************************************
//  tbuffer_copy - Copies nbytes from tb_s at off_s to tb_d at off_d, a piece at a time, using tbx_tbuf_next() on
//     each buffer to find where the bytes are.  Where a source piece has no memory (a NULL iov_base) and
//     blank_missing = 1, the destination's bytes are set to 0.  Otherwise they're left untouched.  Destination pieces
//     with no memory are skipped.  Returns how many bytes were skipped since the source or destination had no memory
//     for them, capped at INT_MAX.  It stops where either buffer runs out, and the return value doesn't say so.
//
//     It also stops if a next_block routine hands back nothing, or pieces that hold nothing.  Otherwise it would ask
//     for the same place forever.  And it doesn't step past the pieces it got, even if they hold less than it was told.
//
//     *nleft_out gets how many of the nbytes it didn't get to, which is 0 unless it stopped early.
//***************************************************************************

static int _tbuf_copy(tbx_tbuf_t *tb_s, size_t off_s, tbx_tbuf_t *tb_d, size_t off_d, size_t nbytes, int blank_missing, size_t *nleft_out)
{
    int si, di, err;
    size_t n, nleft, nstart, spos, dpos, len, sp_ele, dp_ele, slen_ele, dlen_ele, nskipped;   //** Byte counts aren't ints.  A copy can be 2G or more
    tbx_tbuf_var_t stv;
    tbx_tbuf_var_t dtv;

    tbx_tbuf_var_init(&stv);
    tbx_tbuf_var_init(&dtv);

    nskipped = 0;
    nleft = nbytes;
    err = TBUFFER_OK;
    spos = off_s;
    dpos = off_d;
    while ((nleft > 0) && (err == TBUFFER_OK)) {
        stv.nbytes = nleft;
        err = tbx_tbuf_next(tb_s, spos, &stv);
        if (err == TBUFFER_OK) {
            dtv.nbytes = nleft;
            err = tbx_tbuf_next(tb_d, dpos, &dtv);
            if (err == TBUFFER_OK) {
                n = (stv.nbytes > dtv.nbytes) ? dtv.nbytes : stv.nbytes;
                if (n > nleft) n = nleft;  //** A next_block routine can hand back more than was asked for
                if ((n == 0) || (stv.n_iov <= 0) || (dtv.n_iov <= 0)) break;  //** Nothing to copy.  See above
                nstart = nleft;
                si = di = 0;
                sp_ele = dp_ele = 0;
                slen_ele = stv.buffer[si].iov_len;
                dlen_ele = dtv.buffer[di].iov_len;
                while (n > 0) {
                    len = (slen_ele > dlen_ele) ? dlen_ele : slen_ele;
                    if (len > n) len = n;  //** n's unsigned so it can't go past 0
                    if ((dtv.buffer[di].iov_base != NULL) && (stv.buffer[si].iov_base != NULL)) {
//log_printf(15, "dtv.buffer[%d].iov_base=%p stv.buffer[%d].iov_base=%p\n", di, dtv.buffer[di].iov_base, si, stv.buffer[si].iov_base); tbx_log_flush();
                        memcpy(dtv.buffer[di].iov_base+dp_ele, stv.buffer[si].iov_base+sp_ele, len);
                    } else {
                        log_printf(15, "ERROR dtv.buffer[%d].iov_base=%p stv.buffer[%d].iov_base=%p\n", di, dtv.buffer[di].iov_base, si, stv.buffer[si].iov_base);
                        if ((blank_missing != 0) && (dtv.buffer[di].iov_base != NULL)) memset(dtv.buffer[di].iov_base+dp_ele, 0, len);
                        nskipped += len;
                    }

                    n -= len;
                    spos += len;
                    dpos += len;
                    nleft -= len;

                    if (n>0) {
                        dlen_ele -= len;
                        dp_ele += len;
                        if (dlen_ele == 0) {
                            if (++di >= dtv.n_iov) break;  //** Its pieces held less than it said.  Ask again from here
                            dlen_ele = dtv.buffer[di].iov_len;
                            dp_ele = 0;
                        }

                        slen_ele -= len;
                        sp_ele += len;
                        if (slen_ele == 0) {
                            if (++si >= stv.n_iov) break;  //** Same for the source
                            slen_ele = stv.buffer[si].iov_len;
                            sp_ele = 0;
                        }
                    }
                }
                if (nleft == nstart) break;  //** Nothing was copied, like when all the pieces hold nothing.  See above
            }
        }
    }

    *nleft_out = nleft;
    return((nskipped > INT_MAX) ? INT_MAX : nskipped);  //** It's an int.  More than that can't wrap and look like nothing was skipped
}

int tbx_tbuf_copy(tbx_tbuf_t *tb_s, size_t off_s, tbx_tbuf_t *tb_d, size_t off_d, size_t nbytes, int blank_missing)
{
    size_t nleft;

    return(_tbuf_copy(tb_s, off_s, tb_d, off_d, nbytes, blank_missing, &nleft));
}

//***************************************************************************
//  tbx_tbuf_copy_all - The same as tbx_tbuf_copy() but for a caller that needs all nbytes.  Returns -1 if it stopped
//     before copying them all, like when either buffer runs out, after copying what came before.  Otherwise it
//     returns how many bytes were skipped for having no memory, like tbx_tbuf_copy().
//***************************************************************************

int tbx_tbuf_copy_all(tbx_tbuf_t *tb_s, size_t off_s, tbx_tbuf_t *tb_d, size_t off_d, size_t nbytes, int blank_missing)
{
    size_t nleft;
    int nskipped;

    nskipped = _tbuf_copy(tb_s, off_s, tb_d, off_d, nbytes, blank_missing, &nleft);
    return((nleft > 0) ? -1 : nskipped);
}

//***************************************************************************
// tbuffer_memset - Similar to memset but for tbuffers.  Returns 0, or -1 if the range runs past the buffer, and then
//     nothing is set.  It's also -1 if the buffer's pieces run out before its size does, or a next_block routine hands
//     back pieces that hold nothing, after setting what came before.  A piece with no memory is skipped.
//
//     The range is checked without adding off to nbytes, so a start past the end can't wrap and look like it fits.
//     Only the bytes asked for are set, even where the pieces hold more than the buffer's size.
//***************************************************************************

int tbx_tbuf_memset(tbx_tbuf_t *tb, size_t off, int c, size_t nbytes)
{
    tbx_iovec_t *v;
    int i;
    size_t nleft, dn, nclear, pos, size;
    tbx_tbuf_var_t tbv;

    tbx_tbuf_var_init(&tbv);

    //** Make sure the buffer has enough space
    size = tbx_tbuf_size(tb);
    if ((off > size) || (nbytes > (size - off))) return(-1);

    //** Now actually do the setting
    nleft = nbytes;
    pos = off;
    while (nleft > 0) {
        tbv.nbytes = nleft;
        if (tbx_tbuf_next(tb, pos, &tbv) != TBUFFER_OK) return(-1);  //** The pieces ran out before the size did
        v = tbv.buffer;
        nclear = 0;
        for (i=0; (i<tbv.n_iov) && (nleft > 0); i++) {
            dn = v[i].iov_len;
            if (dn > nleft) dn = nleft;  //** Just what was asked for
            if (v[i].iov_base != NULL) memset(v[i].iov_base, c, dn);
            nleft -= dn;
            nclear += dn;
            pos += dn;
        }
        if (nclear == 0) return(-1);  //** Nothing more to set.  Otherwise it would loop forever
    }

    return(0);
}

//***************************************************************************
// tbx_tbuf_test_read - Verifies the data to be accessed is correct
//***************************************************************************

int tbx_tbuf_test_read(tbx_tbuf_t *tbuf, char *buffer, int bufsize, int off, int len)
{
    char output[len+1], c;
    int i, err, pos, nleft, opos;
    tbx_tbuf_var_t tv;
    tbx_iovec_t *iov;

    memset(output, '-', sizeof(output));
    output[len] = 0;

//log_printf(0, "tbx_tbuf_test_read: START n_iov=%d off=%d len=%d \n", tbuf->buf.n, off, len);

    tbx_tbuf_var_init(&tv);

    nleft = len;
    pos = off;
    opos = 0;
    while (nleft > 0) {
        tv.nbytes = nleft;
        err = tbx_tbuf_next(tbuf, pos, &tv);
        iov = tv.buffer;
        if (err != TBUFFER_OK) {
            log_printf(0, "tbx_tbuf_test_read:  Error from tbuffer_next! off=%d len=%d bufsize=%d nleft=%d pos=%d opos=%d\n", off, len, bufsize, nleft, pos, opos);
            return(1);
        }

//log_printf(0, "tbx_tbuf_test_read: n_iov=%d off=%d len=%d bufsize=%d nleft=%d pos=%d opos=%d\n", tv.n_iov, off, len, bufsize, nleft, pos, opos);
        for (i=0; i<tv.n_iov; i++) {
//err = iov[i].iov_len;
//log_printf(0, "tbx_tbuf_test_read: iov=%d iov.len=%d nleft=%d pos=%d opos=%d\n", i, err, nleft, pos, opos);
            memcpy(&(output[opos]), iov[i].iov_base, iov[i].iov_len);
            nleft = nleft - iov[i].iov_len;
            opos = opos + iov[i].iov_len;
            pos = pos + iov[i].iov_len;
        }
//log_printf(0, "tbx_tbuf_test_read: after loop n_iov=%d off=%d len=%d bufsize=%d nleft=%d pos=%d opos=%d\n", tv.n_iov, off, len, bufsize, nleft, pos, opos);
    }

//tbx_log_flush();

    err = memcmp(&(buffer[off]), output, len);
    if (err != 0) {
        log_printf(0, "tbx_tbuf_test_read: ERROR with compare! off=%d len=%d\n", off, len);
        opos = 0;
        if (len > 40) {
            opos = len - 40;
            off = off + len - 40;
            len = 40;

        }
        log_printf(0, "tbx_tbuf_test_read: ERROR with compare! Printing substring off=%d len=%d\n", off, len);
        c = buffer[off+len];
        buffer[off+len] = 0;
        output[opos+len] = 0;  //** The end of the part printed below
        log_printf(0, "tbx_tbuf_test_read: buffer=!%s!\n", &(buffer[off]));
        log_printf(0, "tbx_tbuf_test_read: output=!%s!\n", &(output[opos]));
        buffer[off+len] = c;
        err = 1;
    }

//log_printf(0, "tbx_tbuf_test_read: END n_iov=%d off=%d len=%d \n", tbuf->buf.n, off, len);

    return(err);
}


//***************************************************************************
// tbuffer_next_test_iovec - Performs a test with the given iovec size
//***************************************************************************

int tbuffer_next_test_iovec(int n_iovec, int n_random, char *buffer, int bufsize)
{
    tbx_iovec_t iov[n_iovec];
    tbx_tbuf_t tbuf;
    int i, err, off, len, maxlen;
    double frac;

    //** Make the iov array
    off = 0;
    len = 0;
    for (i=0; i<n_iovec; i++) {
        frac = (i+1.0)/(n_iovec*1.0);
        maxlen = frac*bufsize - off;
//log_printf(0, "tbuffer_next_text_iovec: n_iovec=%d i=%d frac=%lf maxlen=%d\n", n_iovec, i, frac,maxlen);
        len = tbx_random_get_int64(0, maxlen);
        iov[i].iov_base = &(buffer[off]);
        iov[i].iov_len = len;
        off += len;
    }
    iov[n_iovec-1].iov_len = len + (bufsize - off);  //** Make sure the last element covers the whole buffer

//log_printf(0, "tbuffer_next_text_iovec: n_iovec=%d nbytes=%d\n", n_iovec, bufsize);
//off = 0;
//for (i=0; i<n_iovec; i++) {
//  len = iov[i].iov_len;
//  log_printf(0, "tbuffer_next_test_iovec:       i=%d off=%d len=%d\n", i, off, len);
//  off += len;
//}

    tbx_tbuf_vec(&tbuf, bufsize, n_iovec, iov);

    //** Read and verify the buffer in a single read
    err = tbx_tbuf_test_read(&tbuf, buffer, bufsize, 0, bufsize);
    if (err != 0) {
        log_printf(0, "tbuffer_next_test_iovec: Error with single full read: n_iovec=%d\n", n_iovec);
        return(1);
    }

    //** Now do the random offset/len tests
    for (i=0; i<n_random; i++) {
        off = tbx_random_get_int64(0, bufsize);
        len = tbx_random_get_int64(0, bufsize - off);
        err = tbx_tbuf_test_read(&tbuf, buffer, bufsize, off, len);
        if (err != 0) {
            log_printf(0, "tbuffer_next_test_iovec: Error with random read: n_iovec=%d off=%d len=%d\n", n_iovec, off, len);
            return(2);
        }
    }

    return(0);
}

//***************************************************************************
// tbuffer_next_test - Test the tbuffer's next routine
//***************************************************************************

int tbuffer_next_test()
{
    int n_random = 100;
    int iovsize = 10;
    int bufsize = 1024;
    char buffer[bufsize+1];
    int i, err;

    //** Make the initial buffer
    for (i=0; i<bufsize; i++) buffer[i] = 'a' + (i % 27);
    buffer[bufsize] = 0;

    for (i=1; i<iovsize; i++) {
        log_printf(1, "tbuffer_next_test: Performing test with i=%d n_iovec=%d\n", i, iovsize);
        err = tbuffer_next_test_iovec(i, n_random, buffer, bufsize);
        if (err != 0) {
            log_printf(0, "tbuffer_next_test: Error with iovec size=%d\n", i);
            return(i);
        }
    }

    log_printf(0, "PASSED!\n");
    return(0);
}


//***************************************************************************
// tbuffer_copy_test_iovec - Performs a copy test with the given iovec sizes
//***************************************************************************

int tbuffer_copy_test_iovec(int n1_iovec, int n2_iovec, int n_random, char *buffer, int bufsize)
{
    char output[bufsize+1];
    tbx_iovec_t iov1[n1_iovec];
    tbx_iovec_t iov2[n2_iovec];
    tbx_tbuf_t tbuf1, tbuf2;
    int i, err, off1, off2, len, maxlen;
    double frac;

    //** Make the iov arrays
    off1 = 0;
    len = 0;
    for (i=0; i<n1_iovec; i++) {
        frac = (i+1.0)/(n1_iovec*1.0);
        maxlen = frac*bufsize - off1;
        len = tbx_random_get_int64(0, maxlen);
        iov1[i].iov_base = &(buffer[off1]);
        iov1[i].iov_len = len;
        off1 += len;
    }
    iov1[n1_iovec-1].iov_len = len + (bufsize - off1);  //** Make sure the last element covers the whole buffer

//log_printf(1, "tbuffer_copy_test_iovec: n1_iovec=%d nbytes=%d\n", n1_iovec, bufsize);
//off1 = 0;
//for (i=0; i<n1_iovec; i++) {
//  len = iov1[i].iov_len;
//  log_printf(0, "tbuffer_copy_test_iovec:       i=%d off=%d len=%d\n", i, off1, len);
//  off1 += len;
//}

    tbx_tbuf_vec(&tbuf1, bufsize, n1_iovec, iov1);

    //** Make the iov arrays
    off2 = 0;
    for (i=0; i<n2_iovec; i++) {
        frac = (i+1.0)/(n2_iovec*1.0);
        maxlen = frac*bufsize - off2;
        len = tbx_random_get_int64(0, maxlen);
        iov2[i].iov_base = &(output[off2]);
        iov2[i].iov_len = len;
        off2 += len;
    }
    iov2[n2_iovec-1].iov_len = len + (bufsize - off2);  //** Make sure the last element covers the whole buffer

//log_printf(1, "tbuffer_copy_test_iovec: n2_iovec=%d nbytes=%d\n", n2_iovec, bufsize);
//off1 = 0;
//for (i=0; i<n2_iovec; i++) {
//  len = iov2[i].iov_len;
//  log_printf(0, "tbuffer_copy_test_iovec:       i=%d off=%d len=%d\n", i, off1, len);
//  off1 += len;
//}

    tbx_tbuf_vec(&tbuf2, bufsize, n2_iovec, iov2);

    //** Read and verify the buffer in a single read
    memset(output, '-', bufsize);
    output[bufsize] = 0;
    tbx_tbuf_copy(&tbuf1, 0, &tbuf2, 0, bufsize, 1);
    err = tbx_tbuf_test_read(&tbuf2, buffer, bufsize, 0, bufsize);
    if (err != 0) {
        log_printf(0, "tbuffer_copy_test_iovec: Error with single full read: n_iovec1=%d n_iovec2=%d\n", n1_iovec, n2_iovec);
        return(1);
    }

    //** Now do the random offset/len tests.  Each copies len bytes from off1 to off2, so what's at off2 has to match the
    //** source at off1 and nothing else can change.
    for (i=0; i<n_random; i++) {
        off1 = tbx_random_get_int64(0, bufsize);
        off2 = tbx_random_get_int64(0, bufsize);
        len = (off1 > off2) ?  bufsize - off1 : bufsize - off2;
        len = tbx_random_get_int64(0, len);
        memset(output, '-', bufsize);
        output[bufsize] = 0;
        tbx_tbuf_copy(&tbuf1, off1, &tbuf2, off2, len, 1);
        err = (memcmp(&(output[off2]), &(buffer[off1]), len) != 0) ? 1 : 0;
        for (maxlen=0; (err == 0) && (maxlen<bufsize); maxlen++) {   //** Everything else is untouched
            if (((maxlen < off2) || (maxlen >= off2+len)) && (output[maxlen] != '-')) err = 1;
        }
        if (err != 0) {
            log_printf(0, "tbuffer_copy_test_iovec: Error with random copy: n_iovec1=%d n_iovec2=%d off1=%d off2=%d len=%d\n", n1_iovec, n2_iovec, off1, off2, len);
            return(2);
        }
    }

    return(0);
}


//***************************************************************************
// tbuffer_copy_test - Test the tbuffer_copy routine
//***************************************************************************

int tbuffer_copy_test()
{
    int n_random = 100;
    int iovsize = 10;
    int bufsize = 1024;
    char buffer[bufsize+1];
    int i, j, err;

    //** Make the initial buffer
    for (i=0; i<bufsize; i++) buffer[i] = 'a' + (i % 27);
    buffer[bufsize] = 0;

    for (i=1; i<iovsize; i++) {
        log_printf(1, "tbuffer_copy_test: Performing test with i=%d n_iovec=%d\n", i, iovsize);
        for (j=1; j<iovsize; j++) {
            err = tbuffer_copy_test_iovec(i, j, n_random, buffer, bufsize);
            if (err != 0) {
                log_printf(0, "tbuffer_copy_test: Error i=%d j=%d\n", i, j);
                return(i);
            }
        }
    }

    log_printf(0, "PASSED!\n");
    return(0);
}

//***************************************************************************
// tbx_tbuf_test - Test the tbuffer copy and next routines
//***************************************************************************

int tbx_tbuf_test()
{
    int err_next, err_copy;

    err_next = tbuffer_next_test();
    err_copy = tbuffer_copy_test();

    return(err_next+err_copy);
}

