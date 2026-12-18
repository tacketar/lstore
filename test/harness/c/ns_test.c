//** Encrypted connections when the other end stalls, with no server: a thread here plays the other end on a local
//** port, and the main thread reads and writes with 1 s timeouts the way the IBP client does.  Each read or write has
//** to come back within about its timeout so the caller's own timeout can run, and the data has to come through whole.
//**   read stalls   The other end waits 3 s before a packet, inside a packet's size, and inside its ciphertext.
//**   write stall   The other end doesn't read for 3 s while 8 MB is written through a small socket buffer.
//**   controls      1 MB each way, so packets come over several socket reads, and 2 packets read 50 bytes at a time.
//** Then the handshake and the server side, where one end is made by hand here:
//**   handshake     The toolbox's server side with the client's packet and header each sent in 2 pieces 300 ms apart,
//**                 and its client side with the server's key and header sent that way.  A packet then goes each way.
//**   plain         The server side with plain clients, which mustn't be held up: one sends a command first and it
//**                 has to arrive whole, one sends nothing and the handshake has to give up after its 100 ms.  Then a
//**                 server read with a 1 s timeout has to take 1 s.
//**   key fails     The server's send of its key fails.  The handshake has to give up at once, not wait for the header.
//**   reconnect     One stream closed and connected again, encrypted both times.  The close has to free the
//**                 encryption state, or the next connect drops it and it leaks.
//** Then lines, on a plain connection, read into a 16 byte buffer followed by a canary that has to be untouched:
//**   readline      tbx_ns_readline_raw() with a line that just fits, one too long, one that follows another line in
//**                 the same read, and one whose newline comes 300 ms after the rest.  The string always ends with a
//**                 NUL inside the buffer, so a line can have at most 15 characters.
//**   IBP loop      gop_readline_with_timeout()'s loop (ibp_loop.inc, copied from src/ibp/op_cmd.c by build.sh), with
//**                 the line in 2 or 3 pieces 1.5 s apart, and too long, which has to stop at once.
//**   depot loop    read_command()'s loop (depot_loop.inc, from src/ibp-server/server_lib.c), the same way.
//** And the stream itself:
//**   failed handshake  An encrypted connect to a server that closes at once has to fail, closed, with
//**                 encryption still enabled so connecting again tries it again.
//**   sock_config   tbx_ns_sock_config() on a connected stream has to close its socket.
//**   negative timeout  A read with one has to come back at once, not wait forever.
//** The other end builds the packets it sends in pieces itself, so this uses the toolbox's private network.h.
//** usage: ns_test [port]      Default: the 1st free port from 47000 + (pid % 1000)*2
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <stdatomic.h>
#include <unistd.h>
#include <signal.h>
#include <dirent.h>
#include <apr_general.h>
#include <apr_time.h>
#include <sodium.h>
#include <tbx/network.h>
#include <tbx/net_sock.h>
#include <tbx/transfer_buffer.h>
#include <tbx/dns_cache.h>
#include <tbx/io.h>
#include <tbx/fmttypes.h>
#include <tbx/log.h>
#include <errno.h>
#include <sys/uio.h>
#include "network.h"

#define BIG (1024*1024)
#define WBIG (8*1024*1024)
#define TOO_LONG 1.6     //** A 1 s read or write that takes longer than this waited past its timeout
#define HDR crypto_secretstream_xchacha20poly1305_HEADERBYTES
#define AB crypto_secretstream_xchacha20poly1305_ABYTES
#define PK crypto_kx_PUBLICKEYBYTES
#define PAUSE 300000     //** Between the 2 pieces of a handshake message
#define HS_NOTHING 0.2   //** The handshake's 100 ms wait for a plain client that sends nothing.  Unfixed it was 0.31 s
#define READ_1S 1.15     //** A server read with a 1 s timeout.  Unfixed it was 1.21 s

static int port;
static tbx_network_t *net;
static pthread_barrier_t bar;
static int nwrong = 0, nchecks = 0;
static int srv_got, srv_bad;   //** What the other end read in a case, for the main thread to report
static int hs_ok, hs_rn;       //** What the other end found in a handshake case
static double hs_dt, hs_rdt;
static char hs_line[100];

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

//** Plain I/O for the hand made end of a handshake case, each within 5 s
static apr_time_t in5() { return apr_time_now() + apr_time_make(5, 0); }
static int wr(tbx_ns_t *ns, void *p, int n) { tbx_tbuf_t tb; tbx_tbuf_single(&tb, n, p); return(tbx_ns_write_block(ns, in5(), &tb, 0, n) == NS_OK); }
static int rd(tbx_ns_t *ns, void *p, int n) { tbx_tbuf_t tb; tbx_tbuf_single(&tb, n, p); return(tbx_ns_read_block(ns, in5(), &tb, 0, n) == NS_OK); }
static int wr_pieces(tbx_ns_t *ns, unsigned char *p, int n, int first) { if (!wr(ns, p, first)) return(0); usleep(PAUSE); return(wr(ns, p + first, n - first)); }

//** A packet of len c's sent or read by hand, laid out the way the toolbox does
static int send_packet(tbx_ns_t *ns, crypto_secretstream_xchacha20poly1305_state *st, char c, int len)
{
    unsigned char d[2000], out[2100];
    memset(d, c, len);
    out[0] = len % 256; out[1] = (len / 256) % 256; out[2] = len / 65536;
    crypto_secretstream_xchacha20poly1305_push(st, out + 3, NULL, d, len, NULL, 0, 0);
    return(wr(ns, out, 3 + AB + len));
}

static int recv_packet(tbx_ns_t *ns, crypto_secretstream_xchacha20poly1305_state *st, char c, int len)
{
    unsigned char sz[3], cbuf[2100], d[2000], tag; int n, i;
    if (!rd(ns, sz, 3)) return(0);
    n = sz[0] + 256*sz[1] + 65536*sz[2];
    if ((n != len) || !rd(ns, cbuf, AB + n)) return(0);
    if (crypto_secretstream_xchacha20poly1305_pull(st, d, NULL, &tag, cbuf, AB + n, NULL, 0) != 0) return(0);
    for (i=0; i<n; i++) if (d[i] != c) return(0);
    return(1);
}

//** The toolbox end's side of the packets: 1000 of out, then 500 of in
static int tb_trade(tbx_ns_t *ns, char out, char in)
{
    char b[1000]; tbx_tbuf_t tb; int i;
    memset(b, out, 1000); tbx_tbuf_single(&tb, 1000, b);
    if (tbx_ns_write_block(ns, in5(), &tb, 0, 1000) != NS_OK) return(0);
    memset(b, 0, 1000);
    if (tbx_ns_read_block(ns, in5(), &tb, 0, 500) != NS_OK) return(0);
    for (i=0; i<500; i++) if (b[i] != in) return(0);
    return(1);
}

//** Fails a socket write of exactly a public key while fail_key is set.  Only the server's key send is that size.
//** Both are atomic since every thread's writes come through here while the other end sets them.
static atomic_int fail_key = 0, key_fails = 0;
static ssize_t (*real_writev)(int fd, const struct iovec *iov, int iovcnt);
static ssize_t fake_writev(int fd, const struct iovec *iov, int iovcnt)
{
    if (fail_key && (iovcnt == 1) && (iov[0].iov_len == PK)) { key_fails++; errno = EPIPE; return(-1); }
    return(real_writev(fd, iov, iovcnt));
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

//** A connection with no handshake, for the handshake cases
static tbx_ns_t *plain_accept()
{
    tbx_ns_t *ns = tbx_ns_new();
    if (tbx_network_wait_for_connection(net, 10) <= 0) die("no connection came");
    if (tbx_network_accept_pending_connection(net, 0, ns) != 0) die("the accept failed");
    return(ns);
}

//** The toolbox's server handshake, timed
static int srv_handshake(tbx_ns_t *ns, int want_encrypted)
{
    double t0 = now();
    int err = tbx_ns_encrypt_server_handshake(ns);
    hs_dt = now() - t0;
    return((err == 0) && (tbx_ns_encrypt_status(ns) == want_encrypted));
}

//** The other end's half of the handshake cases
static void other_end_handshakes(unsigned char *p)
{
    tbx_ns_t *ns; tbx_tbuf_t tb; tbx_ns_timeout_t dt; double t0; int ok, k, st, n, err;
    unsigned char pk[PK], sk[PK], rpk[PK], rx[crypto_kx_SESSIONKEYBYTES], tx[crypto_kx_SESSIONKEYBYTES];
    unsigned char first[8+PK], h_in[HDR], h_out[HDR];
    crypto_secretstream_xchacha20poly1305_state sr, sw;

    //** The client's messages in pieces: this is the toolbox's server side
    ns = plain_accept();
    hs_ok = srv_handshake(ns, 1);
    if (hs_ok) hs_ok = tb_trade(ns, 'S', 'c');
    pthread_barrier_wait(&bar); tbx_ns_close(ns); tbx_ns_destroy(ns);

    //** The server's messages in pieces: this is a server made by hand
    ns = plain_accept();
    ok = rd(ns, first, 8 + PK) && (memcmp(first, "ENCYRPT:", 8) == 0);
    if (ok) { memcpy(rpk, first + 8, PK); crypto_kx_keypair(pk, sk); ok = wr_pieces(ns, pk, PK, 10); }
    if (ok) ok = (crypto_kx_server_session_keys(rx, tx, pk, sk, rpk) == 0);
    if (ok) ok = rd(ns, h_in, HDR);
    if (ok) {
        crypto_secretstream_xchacha20poly1305_init_pull(&sr, h_in, rx);
        crypto_secretstream_xchacha20poly1305_init_push(&sw, h_out, tx);
        ok = wr_pieces(ns, h_out, HDR, 8);
    }
    if (ok) ok = recv_packet(ns, &sr, 'S', 1000) && send_packet(ns, &sw, 'c', 500);
    hs_ok = ok;
    pthread_barrier_wait(&bar); tbx_ns_close(ns); tbx_ns_destroy(ns);

    //** A plain client's command: this is the toolbox's server side, the same from here on
    ns = plain_accept();
    hs_ok = srv_handshake(ns, 0);
    memset(hs_line, 0, sizeof(hs_line)); tbx_tbuf_single(&tb, sizeof(hs_line), hs_line); tbx_ns_timeout_set(&dt, 1, 0);
    for (k=0, st=0; (k<5) && (st == 0); k++) tbx_ns_readline_raw(ns, &tb, 0, sizeof(hs_line), dt, &st);
    if (st != 1) hs_line[0] = 0;
    pthread_barrier_wait(&bar); tbx_ns_close(ns); tbx_ns_destroy(ns);

    //** A plain client that sends nothing, then a read with a 1 s timeout
    ns = plain_accept();
    hs_ok = srv_handshake(ns, 0);
    tbx_tbuf_single(&tb, sizeof(hs_line), hs_line); tbx_ns_timeout_set(&dt, 1, 0);
    t0 = now(); hs_rn = tbx_ns_read(ns, &tb, 0, 10, dt); hs_rdt = now() - t0;
    pthread_barrier_wait(&bar); tbx_ns_close(ns); tbx_ns_destroy(ns);

    //** The key send fails.  The handshake has to return an error and leave the connection plain
    ns = plain_accept();
    key_fails = 0; fail_key = 1;
    t0 = now(); err = tbx_ns_encrypt_server_handshake(ns); hs_dt = now() - t0;
    fail_key = 0;
    hs_ok = (err != 0) && (key_fails > 0) && (tbx_ns_encrypt_status(ns) == 0);
    pthread_barrier_wait(&bar); tbx_ns_close(ns); tbx_ns_destroy(ns);

    //** Reconnect: 100 bytes on each of 2 connections
    for (k=0; k<2; k++) {
        ns = srv_accept();
        n = make_packet(ns, 0, 100, p); raw_send(ns, p, n);
        srv_done(ns);
    }
}

//** The line cases.  The other end sends each one's pieces with a gap between them.  This end reads them into a
//** 16 byte buffer followed by a canary, and has to end up with want, NUL terminated inside the buffer, after
//** reading want_n characters with a final status (or the IBP loop's err) of want_st, within max_dt if that's set.
#define LSZ 16
#define LGAP 1500000
#define CANARY 'Z'
typedef enum { RL, RL_AFTER, RL_SPLIT, IBP, DEPOT } line_kind_t;
typedef struct { line_kind_t kind; const char *label; const char *piece[3]; int gap; const char *want; int want_n, want_st; double max_dt; } line_case_t;
typedef struct { char buf[LSZ]; char canary[16]; } guarded_t;

static char rep_buf[12][64];
static char *rep(int k, char c, int n, const char *tail) { memset(rep_buf[k], c, n); strcpy(rep_buf[k] + n, tail); return(rep_buf[k]); }

static line_case_t line_case[9];
#define N_LINE_CASES ((int)(sizeof(line_case)/sizeof(line_case[0])))
static void make_line_cases()
{
    line_case_t *c = line_case;
    char *after = rep(4, 's', 44, "\n");   //** "abc\n", then a line too long

    memcpy(after, "abc\n", 4);
    *c++ = (line_case_t){ RL,       "readline, exact fit",     { rep(0, 'e', 15, "\n") },      0,      rep(1, 'e', 15, ""), 15, 1, 0 };
    *c++ = (line_case_t){ RL,       "readline, too long",      { rep(2, 'l', 40, "\n") },      0,      rep(3, 'l', 15, ""), 15, 0, 0 };
    *c++ = (line_case_t){ RL_AFTER, "readline, after a line",  { after },                      0,      rep(5, 's', 15, ""), 15, 0, 0 };
    *c++ = (line_case_t){ RL_SPLIT, "readline, newline later", { rep(6, 'f', 15, ""), "\n" },  300000, rep(7, 'f', 15, ""), 15, 1, 0 };
    *c++ = (line_case_t){ IBP,      "IBP loop, 2 pieces",      { "12345", "67890\n" },         LGAP,   "1234567890", 10, 1, 0 };
    *c++ = (line_case_t){ IBP,      "IBP loop, 3 pieces",      { "1234", "5678", "9ABC\n" },   LGAP,   "123456789ABC", 12, 1, 0 };
    *c++ = (line_case_t){ IBP,      "IBP loop, too long",      { rep(8, 'x', 40, "\n") },      0,      rep(9, 'x', 15, ""), 15, 0, 2 };
    *c++ = (line_case_t){ DEPOT,    "depot loop, 2 pieces",    { "12345", "67890\n" },         LGAP,   "1234567890", 10, 1, 0 };
    *c++ = (line_case_t){ DEPOT,    "depot loop, too long",    { rep(10, 'y', 40, "\n") },     0,      rep(11, 'y', 15, ""), 15, 0, 0 };
}

//** gop_readline_with_timeout()'s loop.  Its end time is fixed here, so a loop that spins runs to it and gets caught
static apr_time_t fixed_end;
#define gop_get_end_time(gop, state) (fixed_end)
static int ibp_loop(tbx_ns_t *ns, char *buffer, int size, int *nbytes_out)
{
    int nbytes, n, nleft, pos;
    int err, state;
    apr_time_t dt = apr_time_from_sec(1);
    apr_time_t end_time;
    tbx_tbuf_t tbuf;
    void *gop = NULL;

    state = 0;
    nbytes = 0;
    err = 0;
    nleft = size;
    tbx_tbuf_single(&tbuf, size, buffer);
    pos = 0;
    fixed_end = apr_time_now() + apr_time_make(10, 0);
    end_time = gop_get_end_time(gop, &state);
#include "ibp_loop.inc"
    *nbytes_out = nbytes;
    return(err);
}

//** read_command()'s loop, and the helpers it calls
static int request_task_close() { return(0); }
static int server_ns_readline_raw(tbx_ns_t *ns, char *buffer, int bsize, tbx_ns_timeout_t dt, int *status)
{
    tbx_tbuf_t tbuf;

    tbx_tbuf_single(&tbuf, bsize, buffer);
    return (tbx_ns_readline_raw(ns, &tbuf, 0, bsize, dt, status));
}
static int depot_loop(tbx_ns_t *ns, guarded_t *g, int *status_out)
{
    int nbytes, status, offset, count, close_request;
    apr_time_t endtime;
    tbx_ns_timeout_t dt;
#define buffer (g->buf)
    tbx_ns_timeout_set(&dt, 1, 0);
    offset = 0;
    count = sizeof(buffer);
    endtime = apr_time_now() + apr_time_make(10, 0);
    close_request = 0;
#include "depot_loop.inc"
#undef buffer
    *status_out = status;
    return(offset);
}

//** The other end's half of the line cases, the failed handshake and sock_config
static void other_end_lines()
{
    tbx_ns_t *ns; int i, k;

    ns = plain_accept();
    pthread_barrier_wait(&bar);
    for (i=0; i<N_LINE_CASES; i++) {   //** Each case: start, the writes, the writes are done, this end drained
        pthread_barrier_wait(&bar);
        for (k=0; (k<3) && line_case[i].piece[k]; k++) {
            if (k > 0) usleep(line_case[i].gap);
            if (!wr(ns, (void *)line_case[i].piece[k], strlen(line_case[i].piece[k]))) die("the other end's line write failed");
        }
        pthread_barrier_wait(&bar);
        pthread_barrier_wait(&bar);
    }
    pthread_barrier_wait(&bar);   //** This end's sock_config closed its side
    tbx_ns_close(ns); tbx_ns_destroy(ns);

    //** The failed handshake: close it at once
    ns = plain_accept();
    tbx_ns_close(ns); tbx_ns_destroy(ns);
    pthread_barrier_wait(&bar);
}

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

    other_end_handshakes(p);
    other_end_lines();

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

//** A connection, encrypted or not, that doesn't die if the connect or handshake fails
static tbx_ns_t *try_connect(int encrypt, int *ok)
{
    tbx_ns_t *ns = tbx_ns_new(); tbx_ns_timeout_t dt;
    tbx_ns_sock_config(ns, 0); if (encrypt) tbx_ns_encrypt_enable(ns); tbx_ns_timeout_set(&dt, 5, 0);
    *ok = ((tbx_ns_connect(ns, "127.0.0.1", port, dt) == 0) && (tbx_ns_encrypt_status(ns) == encrypt));
    return(ns);
}

//** This end's half of the handshake cases
static void handshakes(char *buf)
{
    tbx_ns_t *ns; tbx_ns_timeout_t dt; double maxdt; int ok, k, nz, got, enc_left;
    unsigned char pk[PK], sk[PK], rpk[PK], rx[crypto_kx_SESSIONKEYBYTES], tx[crypto_kx_SESSIONKEYBYTES];
    unsigned char first[8+PK], h_in[HDR], h_out[HDR];
    crypto_secretstream_xchacha20poly1305_state sr, sw;

    //** The client's messages in pieces: this is a client made by hand
    nchecks++;
    ns = try_connect(0, &ok);
    crypto_kx_keypair(pk, sk);
    memcpy(first, "ENCYRPT:", 8); memcpy(first + 8, pk, PK);   //** The encrypt command, then the key
    if (ok) ok = wr_pieces(ns, first, 8 + PK, 3);
    if (ok) ok = rd(ns, rpk, PK);
    if (ok) ok = (crypto_kx_client_session_keys(rx, tx, pk, sk, rpk) == 0);
    if (ok) { crypto_secretstream_xchacha20poly1305_init_push(&sw, h_out, tx); ok = wr_pieces(ns, h_out, HDR, 10); }
    if (ok) ok = rd(ns, h_in, HDR);
    if (ok) { crypto_secretstream_xchacha20poly1305_init_pull(&sr, h_in, rx); ok = recv_packet(ns, &sr, 'S', 1000) && send_packet(ns, &sw, 'c', 500); }
    pthread_barrier_wait(&bar);
    printf("  handshake, client in pieces   the handshake and packets: %s at the client, %s at the server\n", ok ? "ok" : "FAILED", hs_ok ? "ok" : "FAILED");
    if (!ok || !hs_ok) WRONG("handshake, client in pieces: the handshake or the packets after it failed");
    tbx_ns_close(ns); tbx_ns_destroy(ns);

    //** The server's messages in pieces: this is the toolbox's client side
    nchecks++;
    ns = try_connect(1, &ok);
    if (ok) ok = tb_trade(ns, 'S', 'c');
    pthread_barrier_wait(&bar);
    printf("  handshake, server in pieces   the handshake and packets: %s at the client, %s at the server\n", ok ? "ok" : "FAILED", hs_ok ? "ok" : "FAILED");
    if (!ok || !hs_ok) WRONG("handshake, server in pieces: the handshake or the packets after it failed");
    tbx_ns_close(ns); tbx_ns_destroy(ns);

    //** A plain client's command
    nchecks++;
    ns = try_connect(0, &ok);
    if (ok) ok = wr(ns, "1 2 hello\n", 10);
    pthread_barrier_wait(&bar);
    printf("  plain, a command first        the handshake took %.2f s, %s; the server read \"%s\"\n", hs_dt, hs_ok ? "not encrypted" : "WRONG STATE", hs_line);
    if (!ok || !hs_ok || (hs_dt > 0.5) || (strcmp(hs_line, "1 2 hello") != 0)) WRONG("plain, a command first: it was held up or lost");
    tbx_ns_close(ns); tbx_ns_destroy(ns);

    //** A plain client that sends nothing
    nchecks++;
    ns = try_connect(0, &ok);
    pthread_barrier_wait(&bar);
    printf("  plain, nothing sent           the handshake took %.2f s, %s; then a 1 s read got %d bytes in %.2f s\n", hs_dt, hs_ok ? "not encrypted" : "WRONG STATE", hs_rn, hs_rdt);
    if (!ok || !hs_ok || (hs_dt > HS_NOTHING)) WRONG("plain, nothing sent: the handshake took %.2f s, past its 100 ms", hs_dt);
    if ((hs_rn != 0) || (hs_rdt > READ_1S)) WRONG("plain, nothing sent: the server's 1 s read took %.2f s", hs_rdt);
    tbx_ns_close(ns); tbx_ns_destroy(ns);

    //** The server's key send fails.  This end sends its packet, then nothing
    nchecks++;
    ns = try_connect(0, &ok);
    crypto_kx_keypair(pk, sk);
    memcpy(first, "ENCYRPT:", 8); memcpy(first + 8, pk, PK);
    if (ok) ok = wr(ns, first, 8 + PK);
    pthread_barrier_wait(&bar);
    printf("  key send fails                the handshake gave up after %.2f s, %s (key sends failed: %d)\n", hs_dt, hs_ok ? "with an error" : "WRONG STATE", key_fails);
    if (!ok || !hs_ok || (hs_dt > 0.5)) WRONG("key send fails: the handshake didn't stop at once with an error");
    tbx_ns_close(ns); tbx_ns_destroy(ns);

    //** Reconnect: one stream closed and connected again, the way hportal does
    nchecks++;
    ns = tbx_ns_new(); tbx_ns_timeout_set(&dt, 5, 0); ok = 1; enc_left = 0;
    for (k=0; k<2; k++) {
        tbx_ns_sock_config(ns, 0); tbx_ns_encrypt_enable(ns);
        if ((tbx_ns_connect(ns, "127.0.0.1", port, dt) != 0) || (tbx_ns_encrypt_status(ns) != 1)) ok = 0;
        pthread_barrier_wait(&bar);
        got = read_all(ns, buf, 100, 0, &maxdt, &nz);
        if ((got != 100) || (count_bad(buf, 0, 100) != 0)) ok = 0;
        pthread_barrier_wait(&bar);
        tbx_ns_close(ns);
        if (ns->enc != NULL) enc_left++;
    }
    tbx_ns_destroy(ns);
    printf("  reconnect                     2 encrypted connections on 1 stream: %s; encryption state left after a close: %d of 2\n", ok ? "ok" : "FAILED", enc_left);
    if (!ok) WRONG("reconnect: a connection or its packet failed");
    if (enc_left) WRONG("reconnect: the close left the encryption state, so the next connect drops it and it leaks");
}

//** A readline, tried a few times while nothing comes
static int rl(tbx_ns_t *ns, char *buf, unsigned int boff, int size, int *st)
{
    tbx_tbuf_t tb; tbx_ns_timeout_t dt; int n = 0, k;
    tbx_tbuf_single(&tb, boff + size, buf); tbx_ns_timeout_set(&dt, 1, 0);
    *st = 0;
    for (k=0; (k<5) && (n == 0) && (*st == 0); k++) n = tbx_ns_readline_raw(ns, &tb, boff, size, dt, st);
    return(n);
}

//** Reads what's left of a case's lines, until nothing comes for 200 ms
static void drain(tbx_ns_t *ns)
{
    char junk[200]; tbx_tbuf_t tb; tbx_ns_timeout_t dt; int st, k;
    tbx_tbuf_single(&tb, sizeof(junk), junk); tbx_ns_timeout_set(&dt, 0, 200000);
    for (k=0; k<10; k++) { st = 0; if ((tbx_ns_readline_raw(ns, &tb, 0, sizeof(junk), dt, &st) == 0) && (st == 0)) break; }
}

static int count_fds() { DIR *d = opendir("/proc/self/fd"); int n = 0; while (readdir(d)) n++; closedir(d); return(n); }

static void line_check(tbx_ns_t *ns, line_case_t *lc)
{
    guarded_t g; char first[64], shown[LSZ+1]; int n = 0, st = 0, hits, k; double t0, dt;

    nchecks++;
    memset(g.buf, '.', LSZ); memset(g.canary, CANARY, sizeof(g.canary));
    t0 = now();
    switch (lc->kind) {
    case RL_AFTER:
        usleep(200000);   //** Both lines in before the 1st read
        if ((rl(ns, first, 0, sizeof(first), &st) != 3) || (st != 1) || (strcmp(first, "abc") != 0)) WRONG("%s: the line before wasn't \"abc\"", lc->label);
        /* fall through */
    case RL:
        n = rl(ns, g.buf, 0, LSZ, &st);
        break;
    case RL_SPLIT:   //** The newline then goes in the byte left for the NUL
        n = rl(ns, g.buf, 0, LSZ, &st);
        if ((n == LSZ-1) && (st == 0)) n += rl(ns, g.buf, LSZ-1, 1, &st);
        break;
    case IBP:
        st = ibp_loop(ns, g.buf, LSZ, &n);
        break;
    case DEPOT:
        n = depot_loop(ns, &g, &st);
        break;
    }
    dt = now() - t0;

    for (k=0, hits=0; k<(int)sizeof(g.canary); k++) if (g.canary[k] != CANARY) hits++;
    memcpy(shown, g.buf, LSZ); shown[LSZ] = 0;
    printf("  %-29s got \"%s\", %d chars, status %d, in %.1f s; bytes past the buffer changed: %d\n", lc->label, shown, n, st, dt, hits);
    if (hits) WRONG("%s: it wrote %d byte(s) past the %d byte buffer", lc->label, hits, LSZ);
    if ((n != lc->want_n) || (st != lc->want_st) || (memchr(g.buf, 0, LSZ) == NULL) || (strcmp(g.buf, lc->want) != 0))
        WRONG("%s: wanted \"%s\", %d chars, status %d", lc->label, lc->want, lc->want_n, lc->want_st);
    if ((lc->max_dt > 0) && (dt > lc->max_dt)) WRONG("%s: it took %.1f s", lc->label, dt);
}

//** This end's half of the line cases, the failed handshake and sock_config
static void lines()
{
    tbx_ns_t *ns; tbx_ns_timeout_t dt; int ok, i, fd0, fd1, err, enc, open;

    ns = try_connect(0, &ok);
    if (!ok) die("the plain connect failed");
    pthread_barrier_wait(&bar);
    for (i=0; i<N_LINE_CASES; i++) {
        pthread_barrier_wait(&bar);
        line_check(ns, &line_case[i]);
        pthread_barrier_wait(&bar);
        drain(ns);
        pthread_barrier_wait(&bar);
    }

    //** sock_config on the connected stream has to close its socket
    nchecks++;
    fd0 = count_fds(); tbx_ns_sock_config(ns, 0); fd1 = count_fds();
    printf("  %-29s open fds before %d, after %d\n", "sock_config, connected", fd0, fd1);
    if (fd1 != fd0 - 1) WRONG("sock_config, connected: it didn't close the socket the stream had");
    pthread_barrier_wait(&bar);
    tbx_ns_destroy(ns);

    //** The other end closes this one at once, so the handshake fails
    nchecks++;
    ns = tbx_ns_new(); tbx_ns_sock_config(ns, 0); tbx_ns_encrypt_enable(ns); tbx_ns_timeout_set(&dt, 5, 0);
    err = tbx_ns_connect(ns, "127.0.0.1", port, dt);
    enc = tbx_ns_encrypt_status(ns); open = (ns->sock != NULL);
    pthread_barrier_wait(&bar);
    printf("  %-29s the connect returned %d; encryption %s; %s\n", "failed handshake", err, enc ? "still enabled" : "OFF", open ? "STILL CONNECTED" : "closed");
    if (err == 0) WRONG("failed handshake: the connect worked");
    if ((enc != 1) || open) WRONG("failed handshake: it has to close the connection and leave encryption enabled");
    tbx_ns_destroy(ns);
}

//** A read with a negative timeout, on a connection nobody writes to, has to come back at once.  Unfixed it waited
//** forever, so an alarm ends the test after 5 s
static void on_alarm(int sig)
{
    printf("  %-29s the read was still waiting after 5 s\n", "negative timeout");
    printf("    WRONG  negative timeout: the read waits forever\n");
    printf("RESULT: FAIL (%d wrong of %d)\n", nwrong + 1, nchecks);
    fflush(stdout);
    _exit(1);
}

static void negative_timeout()
{
    tbx_ns_t *ns; tbx_tbuf_t tb; char b[10]; double t0, dt; int ok, n;

    nchecks++;
    ns = try_connect(0, &ok);
    if (!ok) die("the plain connect failed");
    tbx_tbuf_single(&tb, sizeof(b), b);
    signal(SIGALRM, on_alarm); alarm(5);
    t0 = now(); n = tbx_ns_read(ns, &tb, 0, sizeof(b), -apr_time_from_sec(1)); dt = now() - t0;
    alarm(0);
    printf("  %-29s a read with a -1 s timeout got %d bytes in %.3f s\n", "negative timeout", n, dt);
    if ((n != 0) || (dt > 0.5)) WRONG("negative timeout: the read didn't come back at once with nothing");
    tbx_ns_close(ns); tbx_ns_destroy(ns);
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
    real_writev = tbx_io_writev; tbx_io_writev = fake_writev;   //** For the key send fails case
    make_line_cases();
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

    handshakes(buf);
    lines();

    pthread_join(th, NULL);
    negative_timeout();   //** Last, since unfixed it ends the test
    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchecks);
    fflush(stdout);
    _exit(nwrong ? 1 : 0);   //** Skips tearing down the listener and APR, which isn't what's checked
}
