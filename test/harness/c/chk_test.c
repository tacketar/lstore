//** Stream checksums, with no server, the way the depot and the IBP client use them: the writer injects a digest every
//** blocksize bytes, the reader checks each one, and both flush the last partial block at the end.  A thread here is
//** the writer, on a local port, writing with 1 s timeouts the way the IBP client does.  The write and read sizes are
//** random, up to 300 KiB so some are past a 256 KiB packet, and both sockets have 4 KiB buffers, so writes go in
//** pieces.
//**   roundtrip  Plain and encrypted, MD5 and SHA256, with blocks of 100 bytes, 4093 bytes, 64 KiB, 256 KiB (a packet)
//**              and 300007 bytes: all the data has to arrive intact, no read or write can fail, and both final
//**              flushes have to work.
//**   stall      Encrypted, 64 KiB and 300007 byte blocks, with the reader stopping partway until a write times out
//**              with a packet partly sent (at most 5 s), so the next write finishes it before anything else.  The
//**              data and digests have to come through the same, and the write has to have timed out that way.
//**   corrupt    Plain, with 1 byte flipped on the wire: the reader has to get NS_CHKSUM.
//** The seed picks the sizes and the data, so a run can be repeated.  To see a packet still being sent this uses the
//** toolbox's private network.h.
//** usage: chk_test [seed [port]]      Defaults: seed 1, the 1st free port from 46000 + (pid % 1000)*2

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <pthread.h>
#include <stdatomic.h>
#include <sys/uio.h>
#include <apr_general.h>
#include <apr_time.h>
#include <tbx/network.h>
#include <tbx/net_sock.h>
#include <tbx/dns_cache.h>
#include <tbx/transfer_buffer.h>
#include <tbx/chksum.h>
#include <tbx/io.h>
#include "network.h"   //** The private one, for ns->enc->wlen

#define TCPSIZE  4096          //** Socket buffer size for both ends
#define MAXCHUNK (300*1024)    //** Largest write or read
#define NBIG     (1024*1024 + 17)
#define NSMALL   (200*1024)    //** For the 100 byte blocks
#define STALL_AT (300*1024)    //** Where a stall case's reader stops, for at most STALL_MAX seconds
#define STALL_MAX 5

static int nwrong = 0, nchecks = 0;
#define CHECK(cond, ...) do { nchecks++; if (!(cond)) { nwrong++; printf("    WRONG  "); printf(__VA_ARGS__); printf("\n"); } } while (0)

static uint64_t next_rnd(uint64_t *s) { *s ^= *s << 13; *s ^= *s >> 7; *s ^= *s << 17; return(*s); }
static uint64_t rs;   //** The main thread's

//** Flips byte 10 of the next write over 100 bytes once it's armed, on the wire only, so the writer's buffer and digest
//** are untouched.  It stays armed until a write gets past that byte, since with small socket buffers a write can
//** send only part.  Only the writer thread writes
static atomic_int corrupt = 0;
static ssize_t (*real_writev)(int fd, const struct iovec *iov, int iovcnt);
static ssize_t fake_writev(int fd, const struct iovec *iov, int iovcnt)
{
    static char tmp[65536];
    struct iovec v;
    ssize_t r;

    if ((iovcnt >= 1) && (iov[0].iov_len > 100) && atomic_load(&corrupt)) {
        v.iov_len = (iov[0].iov_len > sizeof(tmp)) ? sizeof(tmp) : iov[0].iov_len;
        memcpy(tmp, iov[0].iov_base, v.iov_len);
        tmp[10] ^= 0x5a;
        v.iov_base = tmp;
        r = real_writev(fd, &v, 1);
        if (r > 10) atomic_store(&corrupt, 0);
        return(r);
    }
    return(real_writev(fd, iov, iovcnt));
}

typedef struct {
    int port, encrypt, type, n;
    int64_t bsize;
    char *data;
    uint64_t seed;
    int err, flush_err;   //** The writer's
    atomic_int inflight;  //** How many of its writes came back with a packet partly sent.  A stalled reader waits for it
} job_t;

static void ncs_make(tbx_ns_chksum_t *ncs, int type, int64_t bsize)
{
    tbx_chksum_t cs;

    tbx_chksum_set(&cs, type);
    memset(ncs, 0, sizeof(*ncs));
    tbx_ns_chksum_set(ncs, &cs, bsize);
}

//** The writer: connects, writes all the data in random sizes with a digest every block, then flushes the last one.
//** Each piece is written with 1 s timeouts until it's all gone, the same data again after a write that sent only
//** part, the way tbx_ns_write_block() and the IBP client do.  That's what a packet partly sent needs
static void *writer(void *arg)
{
    job_t *j = (job_t *)arg;
    tbx_ns_t *ns;
    tbx_ns_timeout_t dt;
    tbx_tbuf_t tb;
    tbx_ns_chksum_t ncs;
    int off, c, done, n;
    apr_time_t end;
    uint64_t s = j->seed;

    ns = tbx_ns_new();
    tbx_ns_sock_config(ns, TCPSIZE);
    if (j->encrypt) tbx_ns_encrypt_enable(ns);
    tbx_ns_timeout_set(&dt, 10, 0);
    if (tbx_ns_connect(ns, "127.0.0.1", j->port, dt) != 0) {
        j->err = -100;
        tbx_ns_destroy(ns);
        return(NULL);
    }
    ncs_make(&ncs, j->type, j->bsize);
    tbx_ns_chksum_write_set(ns, ncs);
    tbx_ns_chksum_write_enable(ns);

    tbx_tbuf_single(&tb, j->n, j->data);
    tbx_ns_timeout_set(&dt, 1, 0);
    for (off=0; (off<j->n) && (j->err == 0); off += c) {
        c = 1 + next_rnd(&s) % MAXCHUNK;
        if (off + c > j->n) c = j->n - off;
        end = apr_time_now() + apr_time_from_sec(30);
        for (done=0; done<c; done += n) {
            n = tbx_ns_write(ns, &tb, off + done, c - done, dt);
            if (n < 0) { j->err = n; break; }
            if (ns->enc && (ns->enc->wlen > 0)) j->inflight++;
            if ((n == 0) && (apr_time_now() > end)) { j->err = NS_TIMEOUT; break; }
        }
    }
    if (j->err == 0) j->flush_err = tbx_ns_chksum_write_flush(ns);

    tbx_ns_destroy(ns);   //** TCP delivers what was sent before the close
    return(NULL);
}

//** One transfer.  Returns the reader's 1st error, or 0.  *flush_err gets the reader's final flush and *nbad how many
//** bytes didn't match, which after an error includes the ones never read
static int one(tbx_network_t *net, int port, int encrypt, int type, int64_t bsize, int n, int stall, int do_corrupt, int *flush_err, int *nbad, job_t *j)
{
    pthread_t th;
    tbx_ns_t *ns;
    tbx_tbuf_t tb;
    tbx_ns_chksum_t ncs;
    char *got;
    int off, c, i, err = 0, got_conn = -1;
    apr_time_t t1;

    memset(j, 0, sizeof(*j));
    j->port = port; j->encrypt = encrypt; j->type = type; j->bsize = bsize; j->n = n;
    j->seed = next_rnd(&rs) | 1;
    j->data = malloc(n);
    got = malloc(n);
    for (i=0; i<n; i++) j->data[i] = next_rnd(&rs);
    memset(got, 0, n);
    *flush_err = -999;

    atomic_store(&corrupt, do_corrupt);
    pthread_create(&th, NULL, writer, j);

    ns = tbx_ns_new();
    for (i=0; (i<10) && (got_conn != 0); i++) {
        if (tbx_network_wait_for_connection(net, 1) > 0) got_conn = tbx_network_accept_pending_connection(net, 0, ns);
    }
    if (got_conn != 0) { err = -100; goto done; }
    if (encrypt && (tbx_ns_encrypt_server_handshake(ns) != 0)) { err = -101; goto done; }
    ncs_make(&ncs, type, bsize);
    tbx_ns_chksum_read_set(ns, ncs);
    tbx_ns_chksum_read_enable(ns);

    tbx_tbuf_single(&tb, n, got);
    for (off=0; off<n; off += c) {
        c = 1 + next_rnd(&rs) % MAXCHUNK;
        if (off + c > n) c = n - off;
        err = tbx_ns_read_block(ns, apr_time_now() + apr_time_from_sec(30), &tb, off, c);
        if (err != 0) break;
        if (stall && (off + c >= STALL_AT)) {  //** The writer is ahead, so it's what times out
            t1 = apr_time_now();
            while ((atomic_load(&j->inflight) == 0) && ((apr_time_now() - t1) < apr_time_from_sec(STALL_MAX))) usleep(10000);
            stall = 0;
        }
    }
    if (err == 0) *flush_err = tbx_ns_chksum_read_flush(ns);

done:
    tbx_ns_destroy(ns);   //** Before the join, so a writer this stopped reading from gets an error, not a 30 s wait
    pthread_join(th, NULL);
    *nbad = 0;
    for (i=0; i<n; i++) if (got[i] != j->data[i]) (*nbad)++;
    free(got);
    free(j->data);
    return(err);
}

int main(int argc, char **argv)
{
    tbx_network_t *net;
    tbx_ns_t *bns;
    int port, enc, t, b, n, err, ferr, nbad, ncases, i;
    int types[2] = { CHKSUM_MD5, CHKSUM_SHA256 };
    int64_t bsizes[5] = { 100, 4093, 65536, 262144, 300007 };
    apr_time_t t0;
    job_t j;

    setvbuf(stdout, NULL, _IONBF, 0);
    signal(SIGPIPE, SIG_IGN);   //** The reader closes early on an error while the writer is still writing
    rs = (argc > 1) ? strtoull(argv[1], NULL, 10) : 1;
    if (rs == 0) rs = 1;
    printf("seed %llu\n", (unsigned long long)rs);

    apr_initialize();
    tbx_dnsc_startup_sized(10);
    real_writev = tbx_io_writev;
    tbx_io_writev = fake_writev;

    net = tbx_network_new();
    for (port=(argc > 2) ? atoi(argv[2]) : 46000 + (getpid() % 1000)*2; ; port++) {
        bns = tbx_ns_new();
        tbx_ns_sock_config(bns, TCPSIZE);
        if (tbx_network_bind(net, bns, "127.0.0.1", port, 10, 0) == 0) break;
        tbx_ns_destroy(bns);
    }
    printf("listening on 127.0.0.1:%d\n", port);

    t0 = apr_time_now();
    ncases = 0;
    for (enc=0; enc<2; enc++) {
        for (t=0; t<2; t++) {
            for (b=0; b<5; b++) {
                n = (bsizes[b] < 1000) ? NSMALL : NBIG;
                err = one(net, port, enc, types[t], bsizes[b], n, 0, 0, &ferr, &nbad, &j);
                ncases++;
                CHECK((err == 0) && (ferr == 0) && (nbad == 0) && (j.err == 0) && (j.flush_err == 0),
                      "roundtrip %s %s block=%lld: read err=%d flush=%d wrong bytes=%d; write err=%d flush=%d",
                      enc ? "encrypted" : "plain", (t == 0) ? "MD5" : "SHA256", (long long)bsizes[b], err, ferr, nbad, j.err, j.flush_err);
            }
        }
    }
    printf("  roundtrip  %d transfers, plain and encrypted, MD5 and SHA256, 5 block sizes, in %.1f s\n", ncases, (apr_time_now() - t0) / 1.0e6);

    for (i=0; i<2; i++) {
        t0 = apr_time_now();
        b = (i == 0) ? 2 : 4;
        err = one(net, port, 1, types[i], bsizes[b], NBIG, 1, 0, &ferr, &nbad, &j);
        printf("  stall      encrypted %s block=%lld: read err=%d flush=%d wrong bytes=%d; write err=%d flush=%d; writes back with a packet partly sent: %d; %.1f s\n",
               (i == 0) ? "MD5" : "SHA256", (long long)bsizes[b], err, ferr, nbad, j.err, j.flush_err, atomic_load(&j.inflight), (apr_time_now() - t0) / 1.0e6);
        CHECK((err == 0) && (ferr == 0) && (nbad == 0) && (j.err == 0) && (j.flush_err == 0), "stall: block=%lld didn't come through", (long long)bsizes[b]);
        CHECK(atomic_load(&j.inflight) > 0, "stall: block=%lld no write came back with a packet partly sent, so that wasn't tested", (long long)bsizes[b]);
    }

    t0 = apr_time_now();
    err = one(net, port, 0, CHKSUM_MD5, 65536, NBIG, 0, 1, &ferr, &nbad, &j);
    printf("  corrupt    the reader got %d (NS_CHKSUM is %d) in %.1f s\n", err, NS_CHKSUM, (apr_time_now() - t0) / 1.0e6);
    CHECK(err == NS_CHKSUM, "corrupt: the flipped byte wasn't caught");

    tbx_network_destroy(net);
    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchecks);
    fflush(stdout);
    _exit(nwrong ? 1 : 0);
}
