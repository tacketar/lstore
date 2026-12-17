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

#include <apr_time.h>
#include <errno.h>
#include <gop/gop.h>
#include <gop/mq.h>
#include <gop/opque.h>
#include <gop/portal.h>
#include <gop/tp.h>
#include <gop/types.h>
#include <lio/segment.h>
#include <poll.h>
#include <stdio.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <tbx/apr_wrapper.h>
#include <tbx/assert_result.h>
#include <tbx/atomic_counter.h>
#include <tbx/fmttypes.h>
#include <tbx/io.h>
#include <tbx/list.h>
#include <tbx/log.h>
#include <tbx/que.h>
#include <tbx/stack.h>
#include <tbx/transfer_buffer.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>

#include "authn.h"
#include "blacklist.h"
#include "cache.h"
#include "ex3.h"
#include "ex3/compare.h"
#include "ex3/types.h"
#include "lio.h"
#include "os.h"

gop_op_generic_t *lio_read_ex_gop_aio(lio_rw_op_t *op);
gop_op_generic_t *lio_write_ex_gop_aio(lio_rw_op_t *op);
int lio_tier_check_and_handle(lio_rw_op_t *op, int rw_mode, int *in_flight);
void _lio_resize_end(lio_file_handle_t *fh);
void _lio_dec_in_flight_and_unlock(lio_fd_t *fd, int in_flight);

//*************************************************************************
// _lio_pos_giveback - A read or write at the file position took its range and moved the position past it when it was
//    made.  If it fails the position goes back, like a failed read() or write(), as long as nothing has moved it since.
//    An append moves the position once it's written so it has nothing to give back.
//    NOTE: Assumes the segment lock is held
//*************************************************************************

static void _lio_pos_giveback(lio_rw_op_t *op)
{
    if ((op->at_pos == 0) || (op->append)) return;
    if (op->fd->curr_offset == op->pos_end) op->fd->curr_offset = op->pos_start;
}

//==========================================================================
//  These are the Asynchronous I/O routines
//==========================================================================

//*************************************************************************
// _stream_flush - Writes the stream buffer's dirty data to the segment
//
//    Just the dirty range is written.  The rest of the buffer was read from
//    the segment, which someone could have changed since.
//
//    If it fails the data is kept, and still flagged as dirty, so it'll be tried
//    again.  The caller has to leave the buffer's dirty data alone in that case.
//
//    NOTE: Assumes the fh lock is held
//*************************************************************************

int _stream_flush(lio_fd_t *fd)
{
    int err;
    ex_tbx_iovec_t iov;
    ex_off_t n_stream;
    stream_buf_t *stream = fd->fh->stream;

    if (stream->is_dirty == 0) return(OP_STATE_SUCCESS);  //** Nothing to do so kick out

    iov.offset = stream->dirty_lo;
    iov.len = stream->dirty_hi - stream->dirty_lo + 1;
    if (iov.len == 0) {  //** It was a 0 byte write
        stream->is_dirty = 0;
        return(OP_STATE_SUCCESS);
    }

    tbx_monitor_obj_message(&fd->fh->mo, "_stream_flush");
    n_stream = iov.offset + iov.len;  //** Get our size and post it while we flush
    tbx_atomic_set(fd->fh->is_stream_flushing_size, n_stream);
    err = gop_sync_exec(segment_write(fd->fh->seg, fd->fh->lc->da, NULL, 1, &iov, &(stream->tbuf), iov.offset - stream->offset, fd->fh->lc->timeout));
    tbx_atomic_set(fd->fh->is_stream_flushing_size, 0);  //** Clear it when we're done
    if (err != OP_STATE_SUCCESS) {
        log_printf(1, "ERROR: WRITE_ERROR while flushing the stream at fname=%s sid=" XIDT " offset=" XOT " len=" XOT "\n", fd->fh->fname, segment_id(fd->fh->seg), iov.offset, iov.len);
        return(OP_STATE_FAILURE);
    }

    stream->is_dirty = 0;
    return(OP_STATE_SUCCESS);
}

//*************************************************************************
// _stream_trim - Throws away everything in the stream buffer that's not dirty.
//
//    NOTE: Assumes the fh lock is held
//*************************************************************************

void _stream_trim(stream_buf_t *stream)
{
    if (stream->is_dirty == 0) {
        stream->offset = 0;
        stream->offset_end = -1;
        stream->used = 0;
        return;
    }

    stream->used = stream->dirty_hi - stream->dirty_lo + 1;
    memmove(stream->buf, stream->buf + (stream->dirty_lo - stream->offset), stream->used);
    stream->offset = stream->dirty_lo;
    stream->offset_end = stream->dirty_hi;
}

//*************************************************************************
// _stream_drop - Flushes any dirty data and empties the stream buffer.
//
//    Anything changing the segment without going through the buffer needs to
//    do this when it's done.  Otherwise the buffer holds what used to be there.
//    If there could be dirty data in the way it should be done before as well.
//
//    If the flush fails just the dirty data is left in the buffer.
//
//    NOTE: Assumes the fh lock is held
//*************************************************************************

int _stream_drop(lio_fd_t *fd)
{
    int err;

    err = _stream_flush(fd);
    _stream_trim(fd->fh->stream);

    return(err);
}

//*************************************************************************
// stream_flush/stream_drop - Same as above but these get the fh lock and
//    handle not having a stream buffer
//*************************************************************************

int stream_flush(lio_fd_t *fd)
{
    int err;

    if (fd->fh->stream == NULL) return(OP_STATE_SUCCESS);

    apr_thread_mutex_lock(fd->fh->lock);
    err = _stream_flush(fd);
    apr_thread_mutex_unlock(fd->fh->lock);

    return(err);
}

int stream_drop(lio_fd_t *fd)
{
    int err;

    if (fd->fh->stream == NULL) return(OP_STATE_SUCCESS);

    apr_thread_mutex_lock(fd->fh->lock);
    err = _stream_drop(fd);
    apr_thread_mutex_unlock(fd->fh->lock);

    return(err);
}

//*************************************************************************
// _stream_overlap - Returns 1 if any of the ranges overlap the stream buffer
//*************************************************************************

int _stream_overlap(stream_buf_t *stream, int n_iov, ex_tbx_iovec_t *iov)
{
    int i;

    for (i=0; i<n_iov; i++) {
        if ((iov[i].offset <= stream->offset_end) && ((iov[i].offset + iov[i].len) > stream->offset)) return(1);
    }

    return(0);
}

//*************************************************************************
// _stream_add_dirty - Flags the range as dirty.  If it fails nothing is changed.
//*************************************************************************

int _stream_add_dirty(lio_fd_t *fd, ex_off_t lo, ex_off_t hi)
{
    stream_buf_t *stream = fd->fh->stream;

    //** We only keep up with a single dirty range so if this doesn't overlap or touch it then it needs to be flushed
    if ((stream->is_dirty) && ((lo > stream->dirty_hi + 1) || (hi < stream->dirty_lo - 1))) {
        if (_stream_flush(fd) != OP_STATE_SUCCESS) return(OP_STATE_FAILURE);
    }

    if (stream->is_dirty) {
        if (lo < stream->dirty_lo) stream->dirty_lo = lo;
        if (hi > stream->dirty_hi) stream->dirty_hi = hi;
    } else {
        stream->is_dirty = 1;
        stream->dirty_lo = lo;
        stream->dirty_hi = hi;
    }

    return(OP_STATE_SUCCESS);
}

//*************************************************************************
// _tbuf_zero - Zeros len bytes of the buffer at off, or what of it is in the buffer.  A range can be longer than the
//    buffer, like lio_read()'s readahead or a lio_read_ex() range, and only what fits is stored.  tbx_tbuf_memset() does
//    nothing if it doesn't all fit, so a read that lost a race with a truncate left the end of the buffer as it was and
//    said it read it.  If it started past the buffer it looped forever, holding the fh lock.
//*************************************************************************

static void _tbuf_zero(tbx_tbuf_t *buffer, ex_off_t off, ex_off_t len)
{
    ex_off_t room = (ex_off_t)tbx_tbuf_size(buffer) - off;

    if (len > room) len = room;
    if (len > 0) tbx_tbuf_memset(buffer, off, 0, len);
}

//*************************************************************************
// stream_read - Does the read using the stream buffer
//
//    Returns OP_STATE_RETRY if the caller should read it from the segment instead
//    and OP_STATE_FAILURE if it can't be read.
//*************************************************************************

int stream_read(lio_rw_op_t *op)
{
    lio_fd_t *fd = op->fd;
    lio_config_t *lc = fd->lc;
    ex_tbx_iovec_t *iov = op->iov;
    ex_tbx_iovec_t siov;
    tbx_tbuf_t *buffer = op->buffer;
    stream_buf_t *stream = fd->fh->stream;
    ex_off_t boff, pend, dn, dm, len;
    int i, err;

    tbx_monitor_thread_group(&fd->fh->mo, MON_MY_THREAD);

    boff = op->boff;
    apr_thread_mutex_lock(fd->fh->lock);
    for (i=0; i<op->n_iov; i++) {
        tbx_monitor_obj_message(&fd->fh->mo, "stream_read: i=%d offset=" XOT " len=" XOT, i, iov[i].offset, iov[i].len);

        pend = iov[i].offset + iov[i].len - 1;
        if (iov[i].len > stream->max_size) { //** Kick out if request is bigger than the stream buf
            //** If it overlaps flush before kicking out.  We check all the ranges since they're all going to be read from the segment.
            //** We also flush if the dirty data goes past the end of the segment.  Otherwise reading a hole in front of it looks like it's past EOF.
            if ((_stream_overlap(stream, op->n_iov, iov)) || ((stream->is_dirty) && (stream->dirty_hi >= segment_size(fd->fh->seg)))) {
                if (_stream_flush(fd) != OP_STATE_SUCCESS) goto flush_failed;
            }
            err = OP_STATE_RETRY;
            goto failure;
        }

        if ((iov[i].offset >= stream->offset) && (pend <= stream->offset_end)) { //** Full overlap
            dn = iov[i].offset - stream->offset;
            tbx_tbuf_copy(&(stream->tbuf), dn, buffer, boff, iov[i].len, 1);
        } else {     //** Need to populate the stream buffer first
            //** See if we can copy anything from the existing buffer
            len = iov[i].len;
            dm = 0;
            if ((iov[i].offset >= stream->offset) && (iov[i].offset <= stream->offset_end)) { //** partial
                dn = iov[i].offset - stream->offset;
                dm = stream->offset_end - iov[i].offset + 1;
                if (dm) tbx_tbuf_copy(&(stream->tbuf), dn, buffer, boff, dm, 1);
                len -= dm;
            }

            //** Now flush and get the rest
            if (_stream_flush(fd) != OP_STATE_SUCCESS) goto flush_failed;
            stream->offset = iov[i].offset + dm;
            stream->offset_end = stream->offset + stream->max_size - 1;
            dn = segment_size(fd->fh->seg);
            if (stream->offset_end >= dn) stream->offset_end = dn - 1;
            stream->used = stream->offset_end - stream->offset + 1;
            siov.offset = iov[i].offset + dm;
            siov.len = stream->used;
            tbx_monitor_obj_message(&fd->fh->mo, "stream_read: i=%d offset=" XOT " len=" XOT " GOP_SYNC_EXEC", i, iov[i].offset, iov[i].len);
            if ((siov.len <= 0) ||  //** The file could have been truncated after the size was checked
                (gop_sync_exec(segment_read(fd->fh->seg, lc->da, op->rw_hints, 1, &siov, &(stream->tbuf), 0, lc->timeout)) != OP_STATE_SUCCESS)) {
                _stream_trim(stream);  //** The buffer's contents aren't any good
                err = OP_STATE_RETRY;
                goto failure;
            }
            if (stream->used >= len) {
                tbx_tbuf_copy(&(stream->tbuf), 0, buffer, boff+dm, len, 1);
            } else {  //** It was truncated after the size was checked.  What's past the new end is gone so it reads as 0's
                tbx_tbuf_copy(&(stream->tbuf), 0, buffer, boff+dm, stream->used, 1);
                _tbuf_zero(buffer, boff+dm+stream->used, len - stream->used);
            }
        }

        boff += iov[i].len;
    }
    apr_thread_mutex_unlock(fd->fh->lock);
    tbx_monitor_thread_ungroup(&fd->fh->mo, MON_MY_THREAD);

    return(OP_STATE_SUCCESS);

flush_failed:  //** The dirty data has to stay in the buffer but as long as we don't need any of it we can still get the rest from the segment
    _stream_trim(stream);
    err = (_stream_overlap(stream, op->n_iov, iov)) ? OP_STATE_FAILURE : OP_STATE_RETRY;

failure:
    apr_thread_mutex_unlock(fd->fh->lock);
    tbx_monitor_thread_ungroup(&fd->fh->mo, MON_MY_THREAD);

    return(err);
}

//*************************************************************************
// stream_write - Does the write using the stream buffer
//
//    Returns OP_STATE_RETRY if the caller should write it to the segment instead
//    and OP_STATE_FAILURE if what's already in the buffer is in the way and can't
//    be flushed.  Sending it to the segment isn't an option then since the older
//    data would land on top of it when it's finally flushed.
//*************************************************************************

int stream_write(lio_rw_op_t *op)
{
    lio_fd_t *fd = op->fd;
    ex_tbx_iovec_t *iov = op->iov;
    tbx_tbuf_t *buffer = op->buffer;
    stream_buf_t *stream = fd->fh->stream;
    ex_off_t boff, pend, dn;
    int i, err;

    boff = op->boff;
    apr_thread_mutex_lock(fd->fh->lock);
    for (i=0; i<op->n_iov; i++) {
        tbx_monitor_obj_message(&fd->fh->mo, "stream_write: i=%d offset=" XOT " len=" XOT, i, iov[i].offset, iov[i].len);
        pend = iov[i].offset + iov[i].len - 1;
        if (iov[i].len > stream->max_size) { //** Kick out if request is bigger than the stream buf
            //** If it overlaps flush before kicking out so the older data doesn't land on top of it later.  We check all the
            //** ranges since they're all going to be written to the segment.
            err = OP_STATE_RETRY;
            if ((_stream_overlap(stream, op->n_iov, iov)) && (_stream_flush(fd) != OP_STATE_SUCCESS)) err = OP_STATE_FAILURE;
            goto failure;   //** Now we can kick out since we flushed the data if needed.
        }

        //** If we made it here then we know the request is small enough to fit in the stream buffer
        //** Check for a full overlap
        dn = stream->offset + stream->max_size - 1;
        if ((iov[i].offset >= stream->offset) && (pend <= dn)) { //** **Could** be a full overlap
            if (iov[i].offset <= (stream->offset_end+1))  { //** Starts within the existing range so fully in or can be grown
                err = _stream_add_dirty(fd, iov[i].offset, pend);
                if (err != OP_STATE_SUCCESS) goto failure;
                if (pend > stream->offset_end) stream->offset_end = pend;
                stream->used = stream->offset_end - stream->offset + 1;
                tbx_tbuf_copy(buffer, boff, &(stream->tbuf), iov[i].offset - stream->offset, iov[i].len, 1);
            } else {  //**It's a hole. So flush and reposition
                err = _stream_flush(fd);
                if (err != OP_STATE_SUCCESS) goto failure;

                //** Reposition the stream and dump the data
                _stream_add_dirty(fd, iov[i].offset, pend);
                stream->offset = iov[i].offset;
                stream->offset_end = pend;
                stream->used = iov[i].len;
                tbx_tbuf_copy(buffer, boff, &(stream->tbuf), 0, iov[i].len, 1);
            }
        } else {  //** Need to reposition the buffer
            err = _stream_flush(fd);  //** Flush the existing data
            if (err != OP_STATE_SUCCESS) goto failure;

            //** Reposition the stream and dump the data
            _stream_add_dirty(fd, iov[i].offset, pend);
            stream->offset = iov[i].offset;
            stream->offset_end = pend;
            stream->used = iov[i].len;
            tbx_tbuf_copy(buffer, boff, &(stream->tbuf), 0, iov[i].len, 1);
        }

        boff += iov[i].len;
    }
    apr_thread_mutex_unlock(fd->fh->lock);

    return(OP_STATE_SUCCESS);

failure:
    apr_thread_mutex_unlock(fd->fh->lock);
    return(err);
}

//*************************************************************************
//  special_read - Just used for FIFO SOCKET files and only via native or LD_PRELOAD.
//     FUSE directly handles it bypassing the framework
//
//     Returns the bytes read, which is 0 at the EOF, or -errno.
//*************************************************************************

ex_off_t special_read(lio_rw_op_t *op)
{
    ssize_t n;
    tbx_tbuf_var_t tbv;

    if (op->n_iov > 1) {
        log_printf(0, "ERROR: n_iov>1!!! n_iov=%d\n", op->n_iov);
        return(-EINVAL);
    }

    tbx_tbuf_var_init(&tbv);

    tbv.nbytes = op->iov[0].len;
    if (tbx_tbuf_next(op->buffer, op->boff, &tbv) != TBUFFER_OK) {  //** The buffer has nothing there.  For 0 bytes that's fine
        if (op->iov[0].len > 0) log_printf(0, "ERROR: the buffer has nothing at boff=" XOT " len=" XOT "\n", op->boff, op->iov[0].len);
        return((op->iov[0].len > 0) ? -EINVAL : 0);
    }
    if (tbv.n_iov > IOV_MAX) tbv.n_iov = IOV_MAX;  //** Make sure we don't have to many entries
    n = tbx_io_readv(op->fd->sfd, tbv.buffer, tbv.n_iov);
    if (n < 0) n = (errno > 0) ? -errno : -EIO;

    return(n);
}

//*************************************************************************
// _lio_segment_read - Reads the op's ranges from the segment.
//
//    The size is checked when the op is made, but a truncate can shrink the file before the read gets here, and the
//    segment fails a read past its end.  So if it fails and a range now goes past the end, the ranges are read again
//    cut off there, and the rest reads as 0's, like data stored as metadata and the stream buffer do.  Each range is
//    read by itself since it keeps its place in the buffer.  Before, a read that lost the race failed with EIO.  If all
//    of it is there it's a real error.  It gives up if the size keeps changing.
//
//    NOTE: The data is held in the segment so it can't change tiers
//*************************************************************************

static int _lio_segment_read(lio_rw_op_t *op)
{
    lio_fd_t *fd = op->fd;
    lio_config_t *lc = fd->lc;
    ex_tbx_iovec_t cut;
    ex_off_t ssize, have, bpos, n;
    int i, err, tries;

    err = gop_sync_exec(segment_read(fd->fh->seg, lc->da, op->rw_hints, op->n_iov, op->iov, op->buffer, op->boff, lc->timeout));

    have = tbx_tbuf_size(op->buffer);
    for (tries=0; (err != OP_STATE_SUCCESS) && (tries < 5); tries++) {
        ssize = segment_size(fd->fh->seg);
        for (i=0; i<op->n_iov; i++) {
            if ((op->iov[i].offset + op->iov[i].len) > ssize) break;
        }
        if (i == op->n_iov) return(err);  //** It's all there so it didn't lose a race

        log_printf(1, "Read past the end after a truncate.  Reading what's there.  fname=%s size=" XOT "\n", fd->path, ssize);
        err = OP_STATE_SUCCESS;
        bpos = op->boff;
        for (i=0; (i<op->n_iov) && (err == OP_STATE_SUCCESS); i++) {
            n = ssize - op->iov[i].offset;  //** How much of it is there and fits in the buffer
            if (n > op->iov[i].len) n = op->iov[i].len;
            if (n > (have - bpos)) n = have - bpos;
            if (n > 0) {
                ex_iovec_single(&cut, op->iov[i].offset, n);
                err = gop_sync_exec(segment_read(fd->fh->seg, lc->da, op->rw_hints, 1, &cut, op->buffer, bpos, lc->timeout));
            } else {
                n = 0;
            }
            _tbuf_zero(op->buffer, bpos + n, op->iov[i].len - n);
            bpos += op->iov[i].len;
        }
    }

    return(err);
}

//*************************************************************************

gop_op_status_t lio_read_ex_fn_aio(void *arg, int id)
{
    lio_rw_op_t *op = (lio_rw_op_t *)arg;
    lio_fd_t *fd = op->fd;
    ex_tbx_iovec_t *iov = op->iov;
    tbx_tbuf_t *buffer = op->buffer;
    gop_op_status_t status;
    int i, err, in_flight;
    ex_off_t size, ret_size;  //** The read's at most LIO_RW_MAX so it fits in the status.  But with readahead the iovec can be more
    apr_time_t now;
    double dt;
    ex_off_t t1, t2;

    in_flight = 0;

    status = gop_success_status;
    if (op->n_iov <=0) return(status);

    //** Calculate the size read
    size = iov[0].len;
    for (i=1; i < op->n_iov; i++) {
        tbx_monitor_obj_message(&fd->fh->mo, "lio_read_ex_fn_aio: i=%d offset=" XOT " len=" XOT, i, iov[i].offset, iov[i].len);
        size += iov[i].len;
    }

    t1 = iov[0].len;
    t2 = iov[0].offset;
    log_printf(2, "fname=%s n_iov=%d iov[0].len=" XOT " iov[0].offset=" XOT "\n", fd->path, op->n_iov, t1, t2);
    tbx_log_flush();

    if (tbx_log_level() > 0) {
        for (i=0; i < op->n_iov; i++) {
            t2 = iov[i].offset+iov[i].len-1;
            log_printf(2, "LFS_READ:START " XOT " " XOT "\n", iov[i].offset, t2);
            log_printf(2, "LFS_READ:END " XOT "\n", t2);
        }
    }

    now = apr_time_now();

    //** Do the read op
    if (fd->fh->is_special) {
        ret_size = special_read(op);
        if (ret_size < 0) {  //** It has to come back as an error.  A count of 0 would look like the EOF
            log_printf(1, "ERROR with read! fname=%s err=" XOT "\n", fd->path, ret_size);
            _op_set_status(status, OP_STATE_FAILURE, ret_size);
            goto error;
        }
        status.op_status = OP_STATE_SUCCESS;
        size = ret_size;
        goto done;
    } else if ((err = lio_tier_check_and_handle(op, 0, &in_flight)) == OP_STATE_RETRY) {
        if (fd->fh->stream) {
            if ((err = stream_read(op)) == OP_STATE_RETRY) err = _lio_segment_read(op);
        } else {
            err = _lio_segment_read(op);
        }
    }

    dt = apr_time_now() - now;
    dt /= APR_USEC_PER_SEC;
    log_printf(2, "END fname=%s seg=" XIDT " dt=%lf\n", fd->path, segment_id(fd->fh->seg), dt);
    tbx_log_flush();

    if (err != OP_STATE_SUCCESS) {
        log_printf(2, "ERROR with read! fname=%s\n", fd->path);
        _op_set_status(status, OP_STATE_FAILURE, -EIO);
        goto error;
    }

    //** Update the stats.  A read at the file position already moved it when it was made
    //** Only what fits in the buffer past boff is stored.  lio_read()'s readahead goes past it, and lio_read_ex() can
    //** have ranges longer than it.  Its count used to leave out boff so it said more was stored than was.
    t2 = tbx_tbuf_size(buffer) - op->boff;
    if (t2 < 0) t2 = 0;
    ret_size = (size > t2) ? t2 : size;
done:
    apr_thread_mutex_lock(fd->fh->lock);
    segment_lock(fd->fh->seg);
    fd->tally_ops[0]++;
    fd->tally_bytes[0] += size;
    _lio_dec_in_flight_and_unlock(fd, in_flight);

    status.error_code = ret_size;
    return(status);

error:  //** Only make it here on an error
    apr_thread_mutex_lock(fd->fh->lock);
    segment_lock(fd->fh->seg);
    _lio_pos_giveback(op);
    fd->tally_error_ops[0]++;
    fd->tally_error_bytes[0] += size;
    _lio_dec_in_flight_and_unlock(fd, in_flight);
    return(status);
}

//*************************************************************************
//  special_write - Just used for FIFO SOCKET files and only via native or LD_PRELOAD.
//     FUSE directly handles it bypassing the framework
//
//     Returns the bytes written or -errno.
//*************************************************************************

ex_off_t special_write(lio_rw_op_t *op)
{
    ssize_t n;
    tbx_tbuf_var_t tbv;

    if (op->n_iov > 1) {
        log_printf(0, "ERROR: n_iov>1!!! n_iov=%d\n", op->n_iov);
        return(-EINVAL);
    }

    tbx_tbuf_var_init(&tbv);

    tbv.nbytes = op->iov[0].len;
    if (tbx_tbuf_next(op->buffer, op->boff, &tbv) != TBUFFER_OK) {  //** The buffer has nothing there.  For 0 bytes that's fine
        if (op->iov[0].len > 0) log_printf(0, "ERROR: the buffer has nothing at boff=" XOT " len=" XOT "\n", op->boff, op->iov[0].len);
        return((op->iov[0].len > 0) ? -EINVAL : 0);
    }
    if (tbv.n_iov > IOV_MAX) tbv.n_iov = IOV_MAX;  //** Make sure we don't have to many entries
    n = tbx_io_writev(op->fd->sfd, tbv.buffer, tbv.n_iov);
    if (n < 0) n = (errno > 0) ? -errno : -EIO;

    return(n);
}

//*************************************************************************

gop_op_status_t lio_write_ex_fn_aio(void *arg, int id)
{
    lio_rw_op_t *op = (lio_rw_op_t *)arg;
    lio_fd_t *fd = op->fd;
    lio_config_t *lc = op->fd->fh->lc;
    ex_tbx_iovec_t *iov = op->iov;
    tbx_tbuf_t *buffer = op->buffer;
    gop_op_status_t status;
    int i, err, in_flight;
    int werr = -EIO;  //** What a failed write returns.  A FIFO or socket returns its own error
    ex_off_t size;  //** The write's at most LIO_RW_MAX so it fits in the status
    apr_time_t now;
    double dt;
    ex_off_t t1, t2;

    in_flight = 0;

    if ((fd->mode & LIO_WRITE_MODE) == 0) {  //** Not open for writing, like write()
        segment_lock(fd->fh->seg);
        _lio_pos_giveback(op);
        segment_unlock(fd->fh->seg);
        _op_set_status(status, OP_STATE_FAILURE, -EBADF);
        return(status);
    }
    if (op->n_iov <=0) return(gop_success_status);

    t1 = iov[0].len;
    t2 = iov[0].offset;
    log_printf(2, "START fname=%s n_iov=%d iov[0].len=" XOT " iov[0].offset=" XOT "\n", fd->path, op->n_iov, t1, t2);
    tbx_log_flush();
    if (tbx_log_level() > 0) {
        for (i=0; i < op->n_iov; i++) {
            t2 = iov[i].offset+iov[i].len-1;
            log_printf(2, "LFS_WRITE:START " XOT " " XOT "\n", iov[i].offset, t2);
            log_printf(2, "LFS_WRITE:END " XOT "\n", t2);
        }
    }

    if (tbx_monitor_enabled()) {
        for (i=1; i < op->n_iov; i++) {
            tbx_monitor_obj_message(&fd->fh->mo, "lio_write_ex_fn_aio: i=%d offset=" XOT " len=" XOT, i, iov[i].offset, iov[i].len);
        }
    }

    now = apr_time_now();

    //** Do the write op
    if (fd->fh->is_special) {
        size = special_write(op);
        if (size < 0) {  //** It's -errno
            werr = size;
            size = 0;
            err = OP_STATE_FAILURE;
        } else {
            err = OP_STATE_SUCCESS;
        }
        goto done;
    } else if ((err = lio_tier_check_and_handle(op, 1, &in_flight)) == OP_STATE_RETRY) {
        if (fd->fh->stream) {
            if ((err = stream_write(op)) == OP_STATE_RETRY) {
                err = gop_sync_exec(segment_write(fd->fh->seg, lc->da, op->rw_hints, op->n_iov, iov, op->buffer, op->boff, lc->timeout));

                //** The buffer could have the old data.  This has to be done after the write since a small read could load it at any time up to now
                apr_thread_mutex_lock(fd->fh->lock);
                if (_stream_overlap(fd->fh->stream, op->n_iov, iov)) _stream_drop(fd);
                apr_thread_mutex_unlock(fd->fh->lock);
            }
        } else {
            err = gop_sync_exec(segment_write(fd->fh->seg, lc->da, op->rw_hints, op->n_iov, iov, op->buffer, op->boff, lc->timeout));
        }
    }
    if (err < 0) {  //** It's -errno.  Like an append past the biggest a file can be, which is EFBIG
        werr = err;
        err = OP_STATE_FAILURE;
    }

    dt = apr_time_now() - now;
    dt /= APR_USEC_PER_SEC;
    log_printf(2, "END fname=%s seg=" XIDT " dt=%lf\n", fd->path, segment_id(fd->fh->seg), dt);
    tbx_log_flush();

    if ((fd->fh->write_table != NULL) && (err == OP_STATE_SUCCESS)) {  //** Only what was written goes in the checksum
        tbx_tbuf_t tb;
        lfs_adler32_t *a32, *old_a32;
        unsigned char *buf = NULL;
        ex_off_t blen = 0;
        ex_off_t bpos = op->boff;
        for (i=0; i < op->n_iov; i++) {
            tbx_type_malloc(a32, lfs_adler32_t, 1);
            a32->offset = iov[i].offset;
            a32->len = iov[i].len;
            a32->adler32 = adler32(0L, Z_NULL, 0);

            //** This is sloppy should use tbuffer_next to do this but this is all going ot be thrown away once we track
            //** down the gridftp plugin issue
            if (blen < a32->len) {
                if (buf != NULL) tbx_free(buf);
                blen = a32->len;
                tbx_type_malloc(buf, unsigned char, blen);
            }
            tbx_tbuf_single(&tb, a32->len, (char *)buf);
            tbx_tbuf_copy(buffer, bpos, &tb, 0, a32->len, 1);
            a32->adler32 = adler32(a32->adler32, buf, a32->len);
            bpos += a32->len;  //** Done with it before it's put in the table, which can free it
            segment_lock(fd->fh->seg);
            //** A write at the same offset replaces the old one.  The list doesn't free what it replaces, and its key points
            //** into the old one, so that's updated in place instead.
            old_a32 = tbx_list_search(fd->fh->write_table, &(a32->offset));
            if (old_a32) {
                *old_a32 = *a32;
                tbx_free(a32);
            } else {
                tbx_list_insert(fd->fh->write_table, &(a32->offset), a32);
            }
            segment_unlock(fd->fh->seg);
        }

        if (buf != NULL) tbx_free(buf);
    }

    //** Calculate the total bytes written
    size = iov[0].len;
    for (i=1; i< op->n_iov; i++) size += iov[i].len;

done:
    if (err != OP_STATE_SUCCESS) {
        log_printf(1, "ERROR with write! fname=%s err=%d\n", fd->path, werr);
        _op_set_status(status, OP_STATE_FAILURE, werr);
        apr_thread_mutex_lock(fd->fh->lock);
        segment_lock(fd->fh->seg);
        fd->tally_error_ops[1]++;
        fd->tally_error_bytes[1] += size;
        _lio_pos_giveback(op);
        if (op->append) _lio_resize_end(fd->fh);
        _lio_dec_in_flight_and_unlock(fd, in_flight);
        return(status);
    }

    //** An append at the file position moves it past what was written.  The others already moved it when they were made
    apr_thread_mutex_lock(fd->fh->lock);
    segment_lock(fd->fh->seg);
    if ((op->append) && (op->at_pos)) fd->curr_offset = iov[0].offset + iov[0].len;
    fd->tally_ops[1]++;
    fd->tally_bytes[1] += size;
    if (op->append) _lio_resize_end(fd->fh);
     _lio_dec_in_flight_and_unlock(fd, in_flight);
    _op_set_status(status, OP_STATE_SUCCESS, size);
    return(status);
}


//==========================================================================
//==========================================================================

//==========================================================================
//  All the work queue related code is below
//==========================================================================

#define IN_FLIGHT_MAX 256
#define OP_READ  0
#define OP_WRITE 1

typedef struct {  //** Backend task
    struct iovec *iov;
    ex_off_t     offset;
    ex_off_t     len;
    int          task_start_index;
    int          task_end_index;
    int          n_iov;
    int          rw_type;
} wq_merged_t;

typedef struct {
    gop_op_generic_t gop;
    gop_op_data_t    dop;
    lio_rw_op_t      *rw;
    wq_context_t     *ctx;
    tbx_iovec_t      *iov;
    int              rw_mode;
    int              n_iov;
} wq_op_t;

typedef struct {    //** R/W working struct
    wq_op_t         **tasks;
    struct iovec      *iov;
    wq_merged_t       *merged;
    int               n_tasks;
    int               n_iov;
    int               n_merged;
} wq_work_t;

struct wq_context_s {    //** Device context
    gop_portal_context_t *pc;
    lio_fd_t          *fd;
    struct iovec      *iov;
    apr_pool_t        *mpool;
    tbx_stack_t       *wq;
    wq_work_t         work[2];
    int max_tasks;
    int n_iov;
    int max_iov;
    apr_thread_t *backend_thread;
    lio_path_tuple_t tuple;
    int shutdown;
    tbx_atomic_int_t op_count;
};

typedef struct {
    apr_thread_t *thread;
    apr_pool_t *mpool;
    apr_thread_mutex_t *lock;
    tbx_que_t *pipe;
    int n_parallel;
} wq_global_t;

static wq_global_t *wq_global = NULL;

void wq_ctx_shutdown(wq_context_t *ctx);
void wq_ctx_init(wq_context_t *ctx);


//--------------------------------------------------------------------------
//  Routines for plugging into the GOP framework
//--------------------------------------------------------------------------

// *** Simple submit for the HPortal *****
void _wqp_submit_op(void *arg, gop_op_generic_t *gop)
{
    wq_op_t *op = gop->op->priv;

    log_printf(15, "_wqp_submit_op: gid=%d\n", gop_id(gop));

    tbx_que_put(wq_global->pipe, &op, TBX_QUE_BLOCK);
}

//*************************************************************

static gop_portal_fn_t _wqp_base_portal = {
    .dup_connect_context = NULL,
    .destroy_connect_context = NULL,
    .connect = NULL,
    .close_connection = NULL,
    .sort_tasks = NULL,
    .submit = _wqp_submit_op,
    .sync_exec = NULL
};

//*************************************************************

wq_context_t *wq_context_create(lio_fd_t *fd, int max_tasks)
{
    wq_context_t *ctx;

    tbx_type_malloc_clear(ctx, wq_context_t, 1);

    //** We need an FD that will persist for as long as the CTX is in use.
    //** The shared FD fields will peresist as long as an FD is using the CTX.
    //** The path, the OS FD and a FIFO or socket's local end belong to the FD that made the CTX, so the path is duped
    //** and the others dropped.
    tbx_type_malloc(ctx->fd, lio_fd_t, 1);
    *ctx->fd = *fd;
    ctx->fd->id = 1;  //** This flags that the work is being done by a WQ vs normail I/O for reporting
    //** Every handle on the file shares the CTX, so it can't keep the open mode of the one that made it.  Otherwise a
    //** read only handle opened first makes everyone's writes fail, or a write only one everyone's reads.  Each handle's
    //** own mode is checked before its read or write is queued.
    ctx->fd->mode |= LIO_READ_MODE|LIO_WRITE_MODE;
    ctx->fd->path = tbx_stk_strdup(fd->path);
    //** The OS FD isn't ours.  It's closed with the handle it belongs to, which can happen while the others still use the CTX.
    //** Without one the attributes are stored by the file's name, which doesn't wait on the handles' locks.
    ctx->fd->ofd = NULL;
    ctx->fd->fs_fop = NULL;
    //** The local end is closed with its handle and the number reused, so the CTX's I/O must never use it
    ctx->fd->sfd = -1;

    ctx->max_tasks = (max_tasks <= 0) ? IN_FLIGHT_MAX : max_tasks;
    wq_ctx_init(ctx);
    ctx->pc = gop_hp_context_create(&_wqp_base_portal, "WQ");  //** Really just used for the submit

    return(ctx);
}

//*************************************************************

void wq_context_destroy(wq_context_t *ctx)
{
    wq_ctx_shutdown(ctx);
    gop_hp_context_destroy(ctx->pc);
    tbx_free(ctx->fd->path);
    tbx_free(ctx->fd);
    tbx_free(ctx);
}

//*************************************************************

void _wqp_op_free(gop_op_generic_t *gop, int mode)
{
    wq_op_t *op = gop->op->priv;

    gop_generic_free(gop, OP_FINALIZE);  //** I free the actual op
    if (mode == OP_DESTROY) {
        if (op->iov) tbx_free(op->iov);
        tbx_free(op->rw);
        tbx_free(gop->free_ptr);
    }
}

//*************************************************************

gop_op_generic_t *wq_op_new(wq_context_t *ctx, lio_rw_op_t *rw_op, int rw_mode)
{
    wq_op_t *op;
    gop_op_generic_t *gop;
    tbx_tbuf_var_t tv;
    gop_op_status_t default_status = {OP_STATE_ERROR, -3000};
    ex_off_t pos, left, before;
    int i, n_max;

    tbx_type_malloc_clear(op, wq_op_t, 1);
    op->ctx = ctx;
    op->rw = rw_op;
    op->rw_mode = rw_mode;

    //** Make our own list of the buffer's pieces for the I/O.  tbx_tbuf_next() can hand back an iovec that's kept in tv,
    //** which is gone once we return, and the pieces can run past the end of the I/O.  Those extra bytes would end up
    //** in front of the next task's data when the tasks are merged.  The buffer's sanity checked and gracefully handled
    //** earlier, so it has all the bytes.  See lio_read_ex_gop_wq() and lio_write_ex_gop_wq().
    pos = rw_op->boff;
    left = rw_op->iov->len;
    n_max = 0;
    while (left > 0) {
        tbx_tbuf_var_init(&tv);
        tv.nbytes = left;
        FATAL_UNLESS(tbx_tbuf_next(rw_op->buffer, pos, &tv) == TBUFFER_OK);
        before = left;
        for (i=0; (i<tv.n_iov) && (left > 0); i++) {
            if (op->n_iov == n_max) {
                n_max += 4;
                tbx_type_realloc(op->iov, tbx_iovec_t, n_max);
            }
            op->iov[op->n_iov] = tv.buffer[i];
            if ((ex_off_t)op->iov[op->n_iov].iov_len > left) op->iov[op->n_iov].iov_len = left;
            pos += op->iov[op->n_iov].iov_len;
            left -= op->iov[op->n_iov].iov_len;
            op->n_iov++;
        }
        FATAL_UNLESS(left < before);  //** The buffer ran out
    }

    //** Now munge the pointers
    gop = &(op->gop);
    gop_init(gop);
    gop->op = &(op->dop);
    gop->op->priv = op;
    gop->type = Q_TYPE_OPERATION;
    op->dop.priv = op;
    op->dop.pc = ctx->pc;
    gop->base.free = _wqp_op_free;
    gop->free_ptr = op;
    gop->base.pc = ctx->pc;
    gop->base.status = default_status;
    return(gop);
}

//--------------------------------------------------------------------------
// Actual Work Queue code
//--------------------------------------------------------------------------

// *************************************************************************
//  wq_compare - Sort comparison function
// *************************************************************************

int wq_compare(const void *p1, const void *p2)
{
    wq_op_t *t1, *t2;

    t1 = *(wq_op_t **)p1;
    t2 = *(wq_op_t **)p2;

    if (t1->rw->iov->offset < t2->rw->iov->offset) {
        return(-1);
    } else if (t1->rw->iov->offset == t2->rw->iov->offset) {
        return(0);
    }

    return(1);
}

//***********************************************************************
// wq_add_task - Adds a task for execution
//***********************************************************************

void wq_add_task(wq_op_t *op)
{
    tbx_que_put(wq_global->pipe, &op, TBX_QUE_BLOCK);
}

//***********************************************************************
// wq_fetch_tasks - Fetches the incoming tasks for execution
//***********************************************************************

int wq_fetch_tasks(apr_hash_t *table, tbx_que_t *que)
{
    wq_op_t *t;
    int n;


    n = 0;
    while (tbx_que_get(que, &t, (n == 0) ? TBX_QUE_BLOCK : 0) == 0) {
        if (t == NULL) break;
        if (t == (void *)1) return(-(n+1));  //** Kick out.  The n tasks before the stop marker still need to be done

        //** Check if we need to add it to the processing list
        if (apr_hash_get(table, &(t->ctx), sizeof(t->ctx)) == NULL) {
            apr_hash_set(table, &(t->ctx), sizeof(t->ctx), t->ctx);
        }
        tbx_stack_push(t->ctx->wq, t);
        n++;
    }

    return(n);
}

//***********************************************************************
// wq_ctx_fetch_tasks - Fetches the incoming tasks for an individual FD
//***********************************************************************

int wq_ctx_fetch_tasks(wq_context_t *ctx)
{
    wq_op_t *t;
    int n, i, n_iov;

    n = 0;
    n_iov = 0;
    ctx->work[0].n_tasks = 0;
    ctx->work[1].n_tasks = 0;
    for (n=0; n < ctx->max_tasks; n++) {
        t = tbx_stack_pop_bottom(ctx->wq);

        if (t == NULL) break;

        i = t->rw_mode;
        ctx->work[i].tasks[ctx->work[i].n_tasks] = t;
        ctx->work[i].n_tasks++;
        n_iov += t->n_iov;
    }

    //** Make sure we have enough IOV space to process everything
    if (n_iov > ctx->max_iov) {
        tbx_free(ctx->iov);
        ctx->max_iov = 1.5* n_iov;
        tbx_type_malloc_clear(ctx->iov, struct iovec, ctx->max_iov);
    }

    return(tbx_stack_count(ctx->wq));
}

//***********************************************************************
// wq_new_merged - Starts a new merged task
//***********************************************************************

wq_merged_t wq_new_merged(wq_context_t *ctx, wq_op_t *t, int index, int rw_type)
{
    wq_merged_t m;

    memset(&m, 0, sizeof(m));

    m.rw_type = rw_type;
    m.task_start_index = index;
    m.task_end_index = index;
    m.iov = &ctx->iov[ctx->n_iov];
    memcpy(m.iov, t->iov, t->n_iov*sizeof(struct iovec));
    ctx->n_iov += t->n_iov;
    m.n_iov = t->n_iov;
    m.offset = t->rw->iov->offset;
    m.len = t->rw->iov->len;

    return(m);
}

//***********************************************************************
// wq_sort_and_merge_tasks
//***********************************************************************

void wq_sort_and_merge_tasks(wq_context_t *ctx)
{
    int rw, i, k, j;
    ex_off_t end;
    wq_work_t *w;
    wq_merged_t *m;
    wq_op_t *t;

    ctx->n_iov = 0;
    for (rw=0; rw<2; rw++) {
        w = &ctx->work[rw];

        //** Sort the index table
        qsort(w->tasks, w->n_tasks, sizeof(wq_op_t *), wq_compare);

        //** Now cycle through them and do the merging
        w->n_merged = 0;
        if (w->n_tasks > 0) {
            t = w->tasks[0];
            m = &w->merged[w->n_merged];
            *m = wq_new_merged(ctx, t, 0, rw);
            end = t->rw->iov->offset + t->rw->iov->len;
            log_printf(10, "rw=%d i=%d n_merged=%d off=" XOT " end=" XOT " len=" XOT " gid=%d\n", rw, 0, w->n_merged, t->rw->iov->offset, end, t->rw->iov->len, gop_get_id(&t->gop));
            w->n_merged++;

            for (i=1; i < w->n_tasks; i++) {
                t = w->tasks[i];
                if (end != t->rw->iov->offset) { //** offset doesn't match up with previous
                    k = w->n_merged;
                    j = 0;
                    m = &w->merged[w->n_merged];
                    *m = wq_new_merged(ctx, t, i, rw);
                    w->n_merged++;
                } else {
                    j=m->n_iov;
                    memcpy(&m->iov[m->n_iov], t->iov, t->n_iov * sizeof(struct iovec));
                    ctx->n_iov += t->n_iov;
                    m->n_iov += t->n_iov;
                    m->task_end_index = i;
                    m->len += t->rw->iov->len;
                    k = w->n_merged-1;
                }
                end = t->rw->iov->offset + t->rw->iov->len;
                log_printf(10, "rw=%d i=%d n_merged=%d off=" XOT " end=" XOT " len=" XOT " [ogid=%d m=%d n_iov_slot=%d]\n", rw, i, w->n_merged, t->rw->iov->offset, end, t->rw->iov->len, gop_get_id(&t->gop), k, j);
            }
        }
    }
}

//***********************************************************************
// wq_execute_tasks -Execute the tasks and process the results
//***********************************************************************

void wq_execute_tasks(wq_context_t *ctx)
{
    int rw, i, end_index;
    gop_opque_t *q;
    gop_op_generic_t *gop;
    gop_op_status_t status;
    wq_work_t *w;
    wq_merged_t *m;
    wq_op_t *t, **tasks;
    lio_rw_op_t *op;
    ex_off_t mend, n;

    q = gop_opque_new();
    for (rw=0; rw<2; rw++) {
        w = &ctx->work[rw];

        for (i=0; i<w->n_merged; i++) {
            m = &w->merged[i];
            tbx_type_malloc_clear(op, lio_rw_op_t, 1);
            op->fd = ctx->fd;
            op->n_iov = 1;
            op->iov = &(op->iov_dummy);
            op->buffer = &(op->buffer_dummy);
            op->boff = 0;
            op->rw_hints = NULL;
            tbx_tbuf_vec(&(op->buffer_dummy), m->len, m->n_iov, m->iov);
            ex_iovec_single(op->iov, m->offset, m->len);

            if (rw == OP_READ) {
                gop = lio_read_ex_gop_aio(op);
            } else {
                gop = lio_write_ex_gop_aio(op);
            }
            log_printf(10, "rw=%d m=%d off=" XOT " len=" XOT " gid=%d\n", rw, i, m->offset, m->len, gop_get_id(gop));
            gop_set_private(gop, m);
            gop_set_myid(gop, rw);
            gop_opque_add(q, gop);
        }
    }

    while ((gop = opque_waitany(q)) != NULL) {
        status = gop_get_status(gop);
        m = gop_get_private(gop);
        rw = gop_get_myid(gop);
        log_printf(10, "rw=%d off=" XOT " len=" XOT " status=%d SUCCESS=%d\n", rw, m->offset, m->len, status.op_status, OP_STATE_SUCCESS);

        //** Once the last task is marked as completed the file can be closed, which destroys the ctx.  That includes the
        //** merged task (m), so get what we need to finish the loop now and don't touch either after that.
        tasks = ctx->work[rw].tasks;
        end_index = m->task_end_index;
        mend = m->offset + status.error_code;  //** Where a read ended.  If it came back short the tasks past that get less
        for (i=m->task_start_index; i<=end_index; i++) {
            t = tasks[i];
            if (status.op_status == OP_STATE_SUCCESS) {
                n = t->rw->iov->len;
                if (rw == OP_READ) {
                    n = mend - t->rw->iov->offset;
                    if (n > t->rw->iov->len) n = t->rw->iov->len;
                    if (n < 0) n = 0;
                }
                status.error_code = n;  //** Store the bytes read or written corresponding to the task.
                segment_lock(t->rw->fd->fh->seg);  //** A task at the file position moved it when it was made
                t->rw->fd->tally_ops[rw]++;
                t->rw->fd->tally_bytes[rw] += n;
                segment_unlock(t->rw->fd->fh->seg);
            } else {
                if (status.error_code >= 0) status.error_code = -EIO;  //** A 0 would look like an EOF
                segment_lock(t->rw->fd->fh->seg);
                _lio_pos_giveback(t->rw);
                t->rw->fd->tally_error_ops[rw]++;
                t->rw->fd->tally_error_bytes[rw] += t->rw->iov->len;
                segment_unlock(t->rw->fd->fh->seg);
            }
            gop_mark_completed(&t->gop, status);
        }
        gop_free(gop, OP_DESTROY);
    }

    gop_opque_free(q, OP_DESTROY);
}

//***********************************************************************
//  wq_ctx_process_fn - Processes all the pending taks for the FD
//***********************************************************************

gop_op_status_t wq_ctx_process_fn(void *arg, int id)
{
    wq_context_t *ctx = (wq_context_t *)arg;
    int more;

    log_printf(10, "START fname=%s CTX=%p\n", ctx->fd->path, ctx);
    do {
        //** We get back how many tasks are pending.  This needed because
        //** after the tasks execute the file could be closed making the
        //** ctx invalid for checking
        more = wq_ctx_fetch_tasks(ctx);
        log_printf(10, "CTX=%p more=%d\n", ctx, more);
        wq_sort_and_merge_tasks(ctx);
        wq_execute_tasks(ctx);
    } while (more > 0);
    log_printf(10, "END CTX=%p\n", ctx);

    return(gop_success_status);
}

//***********************************************************************
// wq_process - Processes all the pending WQ tasks
//***********************************************************************

void wq_process(wq_global_t *wq, apr_hash_t *table, apr_pool_t *mpool)
{
    apr_hash_index_t *hi;
    wq_context_t *ctx;
    gop_opque_t *q;
    gop_op_generic_t *gop;
    int n, n_max;

    q = gop_opque_new();
    n = 0;
    n_max = (wq->n_parallel > 0) ? wq->n_parallel : 1;  //** How many files can have their tasks run at once
    //** The table's own iterator is used.  Only this thread touches the table, and one made from mpool would never be freed
    for (hi=apr_hash_first(NULL, table); hi; hi = apr_hash_next(hi)) {
        apr_hash_this(hi, NULL, NULL, (void **)&ctx);
        apr_hash_set(table, &ctx, sizeof(ctx), NULL);

        if (n >= n_max) {  //** Wait for one to finish before starting another
            gop = opque_waitany(q);
            gop_free(gop, OP_DESTROY);
            n--;
        }

        gop_opque_add(q, gop_tp_op_new(lio_gc->tpc_unlimited, NULL, wq_ctx_process_fn, (void *)ctx, NULL, 0));
        n++;
    }

    opque_waitall(q);
    gop_opque_free(q, OP_DESTROY);

    return;
}

//***********************************************************************
//  wq_backend_thread - Backend executor for all WQ FDs
//***********************************************************************

void *wq_backend_thread(apr_thread_t *th, void *data)
{
    wq_global_t *wq = (wq_global_t *)data;
    apr_pool_t *mpool;
    apr_hash_t *table;;
    int finished;

    tbx_monitor_thread_create(MON_MY_THREAD, "wq_backend_thread");

    tbx_apr_pool_create(&mpool, NULL);
    table = apr_hash_make(mpool);

    //** A negative count means the stop marker came in, maybe with tasks ahead of it.  They're done before we stop
    finished = 0;
    while (finished >= 0) {
        finished = wq_fetch_tasks(table, wq->pipe);
        if (finished != 0) wq_process(wq, table, mpool);
    }

    tbx_apr_pool_destroy(mpool);

    tbx_monitor_thread_destroy(MON_MY_THREAD);
    return(NULL);
}

//***********************************************************************
//  wq_ctx_init - Configures the context
//***********************************************************************

void wq_ctx_init(wq_context_t *ctx)
{
    int i;

    ctx->wq = tbx_stack_new();
    ctx->max_iov = 2*ctx->max_tasks;
    tbx_type_malloc_clear(ctx->iov, struct iovec, ctx->max_iov);

    for (i=0; i<2; i++) {
        tbx_type_malloc_clear(ctx->work[i].tasks, wq_op_t *, ctx->max_tasks);
        tbx_type_malloc_clear(ctx->work[i].merged, wq_merged_t, ctx->max_tasks);
    }

    tbx_apr_pool_create(&(ctx->mpool), NULL);
}

//***********************************************************************
//  wq_ctx_shutdown - Shuts down the backend
//***********************************************************************

void wq_ctx_shutdown(wq_context_t *ctx)
{
    tbx_stack_free(ctx->wq, 0);

    tbx_free(ctx->iov);
    tbx_free(ctx->work[OP_READ].tasks); tbx_free(ctx->work[OP_WRITE].tasks);
    tbx_free(ctx->work[OP_READ].merged); tbx_free(ctx->work[OP_WRITE].merged);

    tbx_apr_pool_destroy(ctx->mpool);
}

//***********************************************************************
// lio_wq_startup - Starts up the WQ background process
//***********************************************************************

void lio_wq_startup(int n_parallel)
{
    tbx_type_malloc_clear(wq_global, wq_global_t, 1);
    wq_global->n_parallel = n_parallel;

    wq_global->pipe = tbx_que_create(10000, sizeof(wq_op_t *));

    tbx_apr_pool_create(&(wq_global->mpool), NULL);
    apr_thread_mutex_create(&(wq_global->lock), APR_THREAD_MUTEX_DEFAULT, wq_global->mpool);

    // ** Launch the backend thread
    tbx_thread_create_assert(&(wq_global->thread), NULL, wq_backend_thread,
                                 (void *)wq_global, lio_gc->mpool);
}

//***********************************************************************
// lio_wq_shutdown - Shuts down the WQ backend processor
//***********************************************************************

void lio_wq_shutdown()
{
    wq_op_t *op;
    apr_status_t value;

    //** Notify the backend thread
    op = (void *)1;
    tbx_que_put(wq_global->pipe, &op, TBX_QUE_BLOCK);

    //** Wait for it to exit
    apr_thread_join(&value, wq_global->thread);

    //** Close the pipe
    if (wq_global->pipe) tbx_que_destroy(wq_global->pipe);

    //** Cleanup the lock
    apr_thread_mutex_destroy(wq_global->lock);
    tbx_apr_pool_destroy(wq_global->mpool);

    //** And free the structure
    tbx_free(wq_global);
}
