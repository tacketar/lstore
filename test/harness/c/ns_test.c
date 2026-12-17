//** Encrypted connections when the other end stalls, with no server: a thread here plays the other end on a local
//** port, and the main thread reads and writes with 1 s timeouts the way the IBP client does.  Each read or write has
//** to come back within about its timeout so the caller's own timeout can run, and the data has to come through whole.
//**   read stalls   The other end waits 3 s before a packet, inside a packet's size, and inside its ciphertext.
//**   write stall   The other end doesn't read for 3 s while 8 MB is written through a small socket buffer.
//**   controls      1 MB each way, so packets come over several socket reads, and 2 packets read 50 bytes at a time.
//** The other end builds the packets it sends in pieces itself, so this uses the toolbox's private network.h.
//** usage: ns_test [port]      Default: the 1st free port from 47000 + (pid % 1000)*2
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>
#include <apr_general.h>
#include <apr_time.h>
#include <sodium.h>
#include <tbx/network.h>
#include <tbx/net_sock.h>
#include <tbx/transfer_buffer.h>
#include <tbx/dns_cache.h>
#include "network.h"

#define BIG (1024*1024)
#define WBIG (8*1024*1024)
#define TOO_LONG 1.6     //** A 1 s read or write that takes longer than this waited past its timeout

static int port;
static tbx_network_t *net;
static pthread_barrier_t bar;
static int nwrong = 0, nchecks = 0;
static int srv_got, srv_bad;   //** What the other end read in a case, for the main thread to report

#define WRONG(...) do { nwrong++; printf("    WRONG  "); printf(__VA_ARGS__); printf("\n"); } while (0)

static char pat(int i) { return 'a' + (i % 26); }
static double now() { return apr_time_now() / 1e6; }
static void die(const char *m) { printf("FATAL: %s\n", m); printf("RESULT: FAIL (%s)\n", m); fflush(stdout); _exit(2); }

static int count_bad(char *buf, int start, int len)
{
    int i, nbad = 0;
    for (i=0; i<len; i++) if (buf[i] != pat(start + i)) nbad++;
    return(nbad);
}

//** Reads len bytes with 1 s reads until they're all in, it fails, or 20 s pass.  Returns how many came, the longest
//** a read took and how many came back empty.  chunk > 0 caps each read
static int read_all(tbx_ns_t *ns, char *buf, int len, int chunk, double *maxdt, int *nzero)
{
    tbx_tbuf_t tb; tbx_ns_timeout_t dt; int got = 0, n, want; double t0, t, start = now();
    tbx_tbuf_single(&tb, len, buf); tbx_ns_timeout_set(&dt, 1, 0);
    *maxdt = 0; *nzero = 0;
    while ((got < len) && (now() - start < 20)) {
        want = len - got; if ((chunk > 0) && (want > chunk)) want = chunk;
        t0 = now(); n = tbx_ns_read(ns, &tb, got, want, dt); t = now() - t0;
        if (t > *maxdt) *maxdt = t;
        if (n < 0) return(-1);
        if (n == 0) (*nzero)++;
        got += n;
    }
    return(got);
}

//** The same for writes
static int write_all(tbx_ns_t *ns, char *buf, int len, double *maxdt, int *nzero)
{
    tbx_tbuf_t tb; tbx_ns_timeout_t dt; int put = 0, n; double t0, t, start = now();
    tbx_tbuf_single(&tb, len, buf); tbx_ns_timeout_set(&dt, 1, 0);
    *maxdt = 0; *nzero = 0;
    while ((put < len) && (now() - start < 20)) {
        t0 = now(); n = tbx_ns_write(ns, &tb, put, len - put, dt); t = now() - t0;
        if (t > *maxdt) *maxdt = t;
        if (n < 0) return(-1);
        if (n == 0) (*nzero)++;
        put += n;
    }
    return(put);
}

//** The other end
static void raw_send(tbx_ns_t *ns, unsigned char *p, int len)
{
    tbx_tbuf_t tb; tbx_ns_timeout_t dt; long r; int n = 0;
    tbx_tbuf_single(&tb, len, (char *)p); tbx_ns_timeout_set(&dt, 1, 0);
    while (n < len) { r = ns->write(ns->sock, &tb, n, len - n, dt); if (r < 0) die("the other end's send failed"); n += r; }
}

//** A packet of len bytes of the pattern from start, laid out the way the toolbox sends one: the size, then the ciphertext
static int make_packet(tbx_ns_t *ns, int start, int len, unsigned char *out)
{
    unsigned char *d = malloc(len); int i;
    for (i=0; i<len; i++) d[i] = pat(start + i);
    out[0] = len % 256; out[1] = (len / 256) % 256; out[2] = len / 65536;
    crypto_secretstream_xchacha20poly1305_push(&(ns->enc->state_write), out + 3, NULL, d, len, NULL, 0, 0);
    free(d);
    return(3 + crypto_secretstream_xchacha20poly1305_ABYTES + len);
}

static tbx_ns_t *srv_accept()
{
    tbx_ns_t *ns = tbx_ns_new();
    if (tbx_network_wait_for_connection(net, 10) <= 0) die("no connection came");
    if (tbx_network_accept_pending_connection(net, 0, ns) != 0) die("the accept failed");
    if ((tbx_ns_encrypt_server_handshake(ns) != 0) || (tbx_ns_encrypt_status(ns) != 1)) die("the other end's handshake failed");
    pthread_barrier_wait(&bar);
    return(ns);
}

static void srv_done(tbx_ns_t *ns) { pthread_barrier_wait(&bar); tbx_ns_close(ns); tbx_ns_destroy(ns); }

static void *other_end(void *arg)
{
    unsigned char *p = malloc(2*N_ENCRYPT_PACKET_SIZE);
    char *buf = malloc(WBIG);
    tbx_ns_t *ns;
    double maxdt; int n, nz;

    ns = srv_accept();  //** Waits before a packet
    sleep(3); n = make_packet(ns, 0, 1000, p); raw_send(ns, p, n);
    srv_done(ns);

    ns = srv_accept();  //** Waits inside the size
    n = make_packet(ns, 0, 1000, p); raw_send(ns, p, 1); sleep(3); raw_send(ns, p + 1, n - 1);
    srv_done(ns);

    ns = srv_accept();  //** Waits inside the ciphertext
    n = make_packet(ns, 0, 1000, p); raw_send(ns, p, 503); sleep(3); raw_send(ns, p + 503, n - 503);
    srv_done(ns);

    ns = srv_accept();  //** Doesn't read for 3 s
    sleep(3);
    srv_got = read_all(ns, buf, WBIG, 0, &maxdt, &nz);
    srv_bad = (srv_got == WBIG) ? count_bad(buf, 3, WBIG) : -1;
    srv_done(ns);

    ns = srv_accept();  //** 1 MB each way
    srv_got = read_all(ns, buf, BIG, 0, &maxdt, &nz);
    srv_bad = (srv_got == BIG) ? count_bad(buf, 7, BIG) : -1;
    for (n=0; n<BIG; n++) buf[n] = pat(11 + n);
    if (write_all(ns, buf, BIG, &maxdt, &nz) != BIG) die("the other end's 1 MB write failed");
    srv_done(ns);

    ns = srv_accept();  //** 2 packets at once
    n = make_packet(ns, 0, 100, p); n += make_packet(ns, 100, 200, p + n); raw_send(ns, p, n);
    srv_done(ns);

    free(p); free(buf);
    return(NULL);
}

//** This end
static tbx_ns_t *cli_connect(int tcpsize)
{
    tbx_ns_t *ns = tbx_ns_new(); tbx_ns_timeout_t dt;
    tbx_ns_sock_config(ns, tcpsize); tbx_ns_encrypt_enable(ns); tbx_ns_timeout_set(&dt, 5, 0);
    if (tbx_ns_connect(ns, "127.0.0.1", port, dt) != 0) die("the connect failed");
    if (tbx_ns_encrypt_status(ns) != 1) die("the connection isn't encrypted");
    pthread_barrier_wait(&bar);
    return(ns);
}

static void cli_done(tbx_ns_t *ns) { pthread_barrier_wait(&bar); tbx_ns_close(ns); tbx_ns_destroy(ns); }

static void read_stall(const char *what)
{
    tbx_ns_t *ns = cli_connect(0); char buf[1000]; double maxdt; int nz, got, nbad;
    nchecks++;
    got = read_all(ns, buf, 1000, 0, &maxdt, &nz);
    nbad = (got == 1000) ? count_bad(buf, 0, 1000) : -1;
    printf("  read stall %-18s got %4d bytes, %d wrong, %d reads came back empty, the longest took %.1f s\n", what, got, nbad, nz, maxdt);
    if ((got != 1000) || (nbad != 0)) WRONG("read stall %s: the data didn't come through", what);
    if (maxdt > TOO_LONG) WRONG("read stall %s: a read waited %.1f s, past its 1 s timeout", what, maxdt);
    cli_done(ns);
}

static int bind_port(int want)
{
    tbx_ns_t *bns;
    int p, last = (want > 0) ? want : 47000 + (getpid() % 1000)*2 + 49;

    for (p = (want > 0) ? want : last - 49; p <= last; p++) {
        bns = tbx_ns_new(); tbx_ns_sock_config(bns, 0);
        if (tbx_network_bind(net, bns, "127.0.0.1", p, 10, 0) == 0) return(p);
    }
    return(-1);
}

int main(int argc, char **argv)
{
    pthread_t th; tbx_ns_t *ns; char *buf = malloc(WBIG);
    double maxdt; int nz, got, nbad, k;

    apr_initialize(); tbx_dnsc_startup_sized(10);
    if (sodium_init() < 0) die("sodium_init failed");
    net = tbx_network_new();
    port = bind_port((argc > 1) ? atoi(argv[1]) : 0);
    if (port < 0) die("no port to listen on");
    printf("listening on 127.0.0.1:%d\n", port);
    pthread_barrier_init(&bar, NULL, 2);
    pthread_create(&th, NULL, other_end, NULL);

    read_stall("before a packet");
    read_stall("in the size");
    read_stall("in the ciphertext");

    ns = cli_connect(64*1024); nchecks++;
    for (k=0; k<WBIG; k++) buf[k] = pat(3 + k);
    got = write_all(ns, buf, WBIG, &maxdt, &nz);
    pthread_barrier_wait(&bar);
    printf("  write stall                   wrote %d bytes, %d writes came back empty, the longest took %.1f s; the other end got %d, %d wrong\n", got, nz, maxdt, srv_got, srv_bad);
    if ((got != WBIG) || (srv_got != WBIG) || (srv_bad != 0)) WRONG("write stall: the data didn't come through");
    if (maxdt > TOO_LONG) WRONG("write stall: a write waited %.1f s, past its 1 s timeout", maxdt);
    if ((nz == 0) && (maxdt <= TOO_LONG)) WRONG("write stall: no write came back empty or waited, so the socket never filled up and nothing was checked");
    tbx_ns_close(ns); tbx_ns_destroy(ns);

    ns = cli_connect(0); nchecks++;
    for (k=0; k<BIG; k++) buf[k] = pat(7 + k);
    if (write_all(ns, buf, BIG, &maxdt, &nz) != BIG) die("the 1 MB write failed");
    got = read_all(ns, buf, BIG, 0, &maxdt, &nz);
    nbad = (got == BIG) ? count_bad(buf, 11, BIG) : -1;
    pthread_barrier_wait(&bar);
    printf("  1 MB each way                 the other end got %d bytes, %d wrong; this end got %d bytes, %d wrong\n", srv_got, srv_bad, got, nbad);
    if ((srv_got != BIG) || (srv_bad != 0) || (got != BIG) || (nbad != 0)) WRONG("1 MB each way: the data didn't come through");
    tbx_ns_close(ns); tbx_ns_destroy(ns);

    ns = cli_connect(0); nchecks++;
    got = read_all(ns, buf, 300, 50, &maxdt, &nz);
    nbad = (got == 300) ? count_bad(buf, 0, 300) : -1;
    printf("  2 packets, 50 bytes a read    got %d bytes, %d wrong\n", got, nbad);
    if ((got != 300) || (nbad != 0)) WRONG("2 packets: the data didn't come through");
    cli_done(ns);

    pthread_join(th, NULL);
    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchecks);
    fflush(stdout);
    _exit(nwrong ? 1 : 0);   //** Skips tearing down the listener and APR, which isn't what's checked
}
