//** depot_copy - The depot's copies, aliases, RID modes and allocation locks, against a scratch depot and 3 fake
//** remote depots (fake_remote.py: one that pauses 4 s in the middle of what it sends and one that sends each reply
//** line in 2 pieces).  It makes and removes its
//** own allocations.  The RID's mode is changed for some checks and always set back to 7.  The depot has to be
//** running this source's build.
//**
//**   alias       same depot copies into and out of an alias stay inside it, an alias that starts past the
//**               master's data probes as empty, an alias of an alias isn't made, and an append pull through an
//**               alias that starts past the master's data is refused while one through a whole master alias works
//**   remote      a push whose remote fails the write after the data gets the remote's -63, and a pull from a remote
//**               that pauses 4 s keeps the data in order
//**   split       with a remote that sends each reply line in 2 pieces 0.3 s apart, a push still gets the remote's
//**               -63 (not -6) and a pull still gets its data in order
//**   modes       with manage off (mode 3) merge, rename and alias allocate are refused; with reads and writes off
//**               (mode 4) get_chksum and validate are refused; with writes off (mode 6) validate+correct and a same
//**               depot copy into the RID are refused
//**   locks       merge, rename and alias allocate with a missing ID don't leave the ID's lock slot held
//**   chksum      get_chksum of a 1 block disk checksummed allocation sends the block's MD5
//**   disk        only with data_dir and depot_pid (the depot is on this host): a same depot copy from a corrupted
//**               source fails without leaving the files open after they're removed, and a corrupted block isn't
//**               corrected with writes off
//**
//** usage: depot_copy host port rid fake_port fake_stall_port fake_split_port [data_dir depot_pid]
#include <dirent.h>
#include <netdb.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>
#include <gop/gop.h>
#include <gop/opque.h>
#include <ibp/ibp.h>
#include <tbx/chksum.h>
#include <tbx/random.h>
#include <tbx/transfer_buffer.h>

//** Depot side numbers the client headers don't have, from src/ibp-server/ibp_server.h
#define IBP_OK 1
#define INTERNAL_SET_MODE 90
#define E_FILE_READ  -15
#define E_FILE_WRITE -16
#define E_FILE_ACCESS -17
#define E_WOULD_EXCEED_LIMIT -19
#define E_INVALID_MANAGE_CAP -10
#define E_CHKSUM -63

static ibp_context_t *ic;
static ibp_depot_t depot;
static const char *host, *port, *rid;
static int nwrong = 0, nchk = 0;
static char tag[64];

static void check(const char *what, int ok, const char *got)
{
    nchk++;
    if (!ok) nwrong++;
    printf("  %-74s %s  %s\n", what, ok ? "OK   " : "WRONG", got);
}

static double now()
{
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return(tv.tv_sec + tv.tv_usec/1e6);
}

//** Sends a command and returns the 1st line of the depot's reply and up to extra bytes after it.  n is the length
static char *send_cmd(const char *cmd, int extra, int *n)
{
    struct addrinfo hints, *ai;
    struct pollfd pfd;
    int fd, got, max = 64*1024;
    char *buf = calloc(1, max + 1), *nl;

    *n = 0;
    memset(&hints, 0, sizeof(hints));
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, port, &hints, &ai) != 0) return(buf);
    fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if ((fd < 0) || (connect(fd, ai->ai_addr, ai->ai_addrlen) != 0)) {
        if (fd >= 0) close(fd);
        freeaddrinfo(ai);
        return(buf);
    }
    freeaddrinfo(ai);
    if (write(fd, cmd, strlen(cmd)) != (ssize_t)strlen(cmd)) { close(fd); return(buf); }
    pfd.fd = fd;
    pfd.events = POLLIN;
    while (*n < max) {
        if (poll(&pfd, 1, 10000) <= 0) break;
        got = read(fd, buf + *n, max - *n);
        if (got <= 0) break;
        *n += got;
        nl = memchr(buf, '\n', *n);
        if (nl && (*n >= (nl - buf) + 1 + extra)) break;
    }
    close(fd);
    return(buf);
}

static int code(const char *reply)
{
    int c;
    return((sscanf(reply, "%d", &c) == 1) ? c : -9999);
}

static char *first_line(const char *reply, char *line, int len)
{
    snprintf(line, len, "%.*s", (int)strcspn(reply, "\n"), reply);
    return(line);
}

//** Splits a cap, ibp://host:port/key/id/TYPE, into its key and id
static void cap_split(const char *cap, char *key, int klen, char *id, int ilen)
{
    const char *k, *i, *e;

    key[0] = id[0] = '\0';
    k = strstr(cap, "://");
    if (!k || !(k = strchr(k + 3, '/'))) return;
    k++;
    if (!(i = strchr(k, '/')) || !(e = strchr(i + 1, '/'))) return;
    snprintf(key, klen, "%.*s", (int)(i - k), k);
    snprintf(id, ilen, "%.*s", (int)(e - i - 1), i + 1);
}

//** Finds the cap ending with suffix in the reply's 1st line
static int find_cap(const char *reply, const char *suffix, char *cap, int len)
{
    char line[4096], *bstate, *t;

    first_line(reply, line, sizeof(line));
    for (t = strtok_r(line, " ", &bstate); t; t = strtok_r(NULL, " ", &bstate)) {
        if ((strlen(t) > strlen(suffix)) && (strcmp(t + strlen(t) - strlen(suffix), suffix) == 0)) {
            snprintf(cap, len, "%s", t);
            return(0);
        }
    }
    cap[0] = '\0';
    return(1);
}

static int alloc(ibp_capset_t *caps, ibp_off_t size, int cs)
{
    ibp_attributes_t attr;
    memset(caps, 0, sizeof(*caps));
    ibp_attributes_set(&attr, time(NULL) + 600, IBP_SOFT, IBP_BYTEARRAY);
    return(gop_sync_exec(ibp_alloc_gop(ic, caps, size, &depot, &attr, cs ? CHKSUM_MD5 : CHKSUM_NONE, cs ? 65536 : 0, 30)));
}

static int wr(ibp_cap_t *cap, ibp_off_t off, char *buf, int len)
{
    tbx_tbuf_t tb;
    tbx_tbuf_single(&tb, len, buf);
    return(gop_sync_exec(ibp_write_gop(ic, cap, off, &tb, 0, len, 30)));
}

//** Reads len bytes into buf, NULL terminated.  Returns 0 on success
static int rd(ibp_cap_t *cap, ibp_off_t off, char *buf, int len)
{
    tbx_tbuf_t tb;
    memset(buf, 0, len + 1);
    tbx_tbuf_single(&tb, len, buf);
    return((gop_sync_exec(ibp_read_gop(ic, cap, off, &tb, 0, len, 30)) == OP_STATE_SUCCESS) ? 0 : 1);
}

//** Returns 0 for success or the depot's error code
static int copy(int mode, ibp_cap_t *src, ibp_cap_t *dest, ibp_off_t soff, ibp_off_t doff, ibp_off_t len)
{
    gop_op_status_t st = gop_sync_exec_status(ibp_copy_gop(ic, mode, NS_TYPE_SOCK, NULL, src, dest, soff, doff, len, 30, 30, 30));
    return((st.op_status == OP_STATE_SUCCESS) ? 0 : ((st.error_code != 0) ? st.error_code : -9999));
}

static void rm(ibp_capset_t *c)
{
    gop_sync_exec(ibp_remove_gop(ic, ibp_cap_get(c, IBP_MANAGECAP), 30));
}

//** Sets the RID's mode.  Returns the reply's code
static int set_mode(int mode)
{
    char cmd[256], *r;
    int n, c;

    snprintf(cmd, sizeof(cmd), "1 %d %s %d 30\n", INTERNAL_SET_MODE, rid, mode);
    r = send_cmd(cmd, 0, &n);
    c = code(r);
    free(r);
    return(c);
}

//** Makes an alias of the allocation and returns its cap of type suffix ("/READ", "/WRITE", "/MANAGE")
static int make_alias(ibp_capset_t *m, long long off, long long len, const char *suffix, char *cap, int clen)
{
    char key[1024], id[256], cmd[2048], *r;
    int n, err;

    cap_split(ibp_cap_get(m, IBP_MANAGECAP), key, sizeof(key), id, sizeof(id));
    snprintf(cmd, sizeof(cmd), "1 %d %s %s %lld %lld 0 30\n", IBP_ALIAS_ALLOCATE, key, id, off, len);
    r = send_cmd(cmd, 0, &n);
    err = (code(r) == IBP_OK) ? find_cap(r, suffix, cap, clen) : 1;
    free(r);
    return(err);
}

static void alias(const char *fake_port)
{
    ibp_capset_t m, s;
    ibp_capstatus_t ps;
    ibp_attributes_t at;
    char buf[1024], got[1025], got2[17], acap_r[2048], acap_w[2048], acap_m[2048], fcap[256], msg[256], line[64];
    char key[1024], id[256], cmd[2048], *r;
    int err, n, rc, wc;
    ibp_off_t cs, ms;

    printf("== alias\n");
    alloc(&m, 1024, 0);
    memset(buf, 'A', 512);
    memset(buf + 512, 'B', 512);
    wr(ibp_cap_get(&m, IBP_WRITECAP), 0, buf, 1024);
    alloc(&s, 64, 0);
    memset(buf, 'C', 16);
    wr(ibp_cap_get(&s, IBP_WRITECAP), 0, buf, 16);
    make_alias(&m, 512, 512, "/READ", acap_r, sizeof(acap_r));
    make_alias(&m, 512, 512, "/WRITE", acap_w, sizeof(acap_w));   //** A 2nd alias over the same range
    err = copy(IBP_PUSH, ibp_cap_get(&s, IBP_READCAP), acap_w, 0, 0, 16);
    rd(ibp_cap_get(&m, IBP_READCAP), 0, got, 16);
    rd(ibp_cap_get(&m, IBP_READCAP), 512, got2, 16);
    snprintf(msg, sizeof(msg), "status=%d master[0..15]=%.16s master[512..527]=%.16s", err, got, got2);
    check("a push to an alias over 512-1023 at offset 0 lands at master 512", (err == 0) && (strcmp(got, "AAAAAAAAAAAAAAAA") == 0) && (strcmp(got2, "CCCCCCCCCCCCCCCC") == 0), msg);
    err = copy(IBP_PULL, ibp_cap_get(&s, IBP_WRITECAP), acap_r, 32, 16, 16);
    rd(ibp_cap_get(&s, IBP_READCAP), 32, got, 16);
    snprintf(msg, sizeof(msg), "status=%d data=%.16s", err, got);
    check("a pull from the alias at offset 16 reads master 528 (B's)", (err == 0) && (strncmp(got, "BBBBBBBBBBBBBBBB", 16) == 0), msg);
    rm(&m);
    rm(&s);

    //** An alias past the master's data, and an alias of it
    alloc(&m, 1024, 0);
    memset(buf, 'M', 64);
    wr(ibp_cap_get(&m, IBP_WRITECAP), 0, buf, 64);
    make_alias(&m, 512, 256, "/MANAGE", acap_m, sizeof(acap_m));
    memset(&ps, 0, sizeof(ps));
    err = gop_sync_exec(ibp_probe_gop(ic, acap_m, &ps, 30));
    ibp_cap_getstatus(&ps, &rc, &wc, &cs, &ms, &at);
    snprintf(msg, sizeof(msg), "status=%d size=%lld max_size=%lld", err, (long long)cs, (long long)ms);
    check("an alias at 512-767 of a master with 64 bytes probes as size 0 of 256", (err == OP_STATE_SUCCESS) && (cs == 0) && (ms == 256), msg);
    cap_split(acap_m, key, sizeof(key), id, sizeof(id));
    snprintf(cmd, sizeof(cmd), "1 %d %s %s 0 0 0 30\n", IBP_ALIAS_ALLOCATE, key, id);
    r = send_cmd(cmd, 0, &n);
    snprintf(msg, sizeof(msg), "reply=%s", first_line(r, line, 8));
    check("an alias of an alias isn't made", code(r) == E_INVALID_MANAGE_CAP, msg);
    free(r);

    //** Appends through an alias have to start inside it
    make_alias(&m, 512, 256, "/WRITE", acap_w, sizeof(acap_w));
    snprintf(fcap, sizeof(fcap), "ibp://localhost:%s/1#fakekey/7/READ", fake_port);
    err = copy(IBP_PULL, acap_w, fcap, -1, 0, 32);
    snprintf(msg, sizeof(msg), "status=%d master[64..95] readable=%s", err, (rd(ibp_cap_get(&m, IBP_READCAP), 64, got, 32) == 0) ? got : "no");
    check("an append pull through the 512-767 alias is refused", err == E_WOULD_EXCEED_LIMIT, msg);
    make_alias(&m, 0, 1024, "/WRITE", acap_w, sizeof(acap_w));
    err = copy(IBP_PULL, acap_w, fcap, -1, 0, 32);
    rd(ibp_cap_get(&m, IBP_READCAP), 64, got, 32);
    snprintf(msg, sizeof(msg), "status=%d master[64..95]=%.32s", err, got);
    check("an append pull through a whole master alias lands after the data", (err == 0) && (strcmp(got, "PPPPPPPPPPPPPPPPQQQQQQQQQQQQQQQQ") == 0), msg);
    rm(&m);
}

static void remote(const char *fake_port, const char *stall_port)
{
    ibp_capset_t s;
    char buf[64], got[65], fcap[256], msg[256];
    int err;
    double t0;

    printf("== remote\n");
    alloc(&s, 1024, 0);
    memset(buf, 'F', 64);
    wr(ibp_cap_get(&s, IBP_WRITECAP), 0, buf, 64);
    snprintf(fcap, sizeof(fcap), "ibp://localhost:%s/1#fakekey/7/WRITE", fake_port);
    err = copy(IBP_PUSH, ibp_cap_get(&s, IBP_READCAP), fcap, 0, 0, 64);
    snprintf(msg, sizeof(msg), "status=%d", err);
    check("a push the remote fails after the data gets the remote's -63", err == E_CHKSUM, msg);

    snprintf(fcap, sizeof(fcap), "ibp://localhost:%s/1#fakekey/7/READ", stall_port);
    t0 = now();
    err = copy(IBP_PULL, ibp_cap_get(&s, IBP_WRITECAP), fcap, 0, 0, 64);
    rd(ibp_cap_get(&s, IBP_READCAP), 0, got, 64);
    snprintf(msg, sizeof(msg), "status=%d in %.1fs data=%.8s...%.8s", err, now() - t0, got, got + 56);
    check("a pull from a remote that pauses 4 s keeps the data in order", (err == 0) &&
          (strcmp(got, "PPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPQQQQQQQQQQQQQQQQQQQQQQQQQQQQQQQQ") == 0), msg);
    rm(&s);
}

static void split(const char *split_port)
{
    ibp_capset_t s;
    char buf[64], got[65], fcap[256], msg[256];
    int err;

    printf("== split\n");
    alloc(&s, 1024, 0);
    memset(buf, 'F', 64);
    wr(ibp_cap_get(&s, IBP_WRITECAP), 0, buf, 64);
    snprintf(fcap, sizeof(fcap), "ibp://localhost:%s/1#fakekey/7/WRITE", split_port);
    err = copy(IBP_PUSH, ibp_cap_get(&s, IBP_READCAP), fcap, 0, 0, 64);
    snprintf(msg, sizeof(msg), "status=%d", err);
    check("a push whose remote sends -63 as -6 then 3 gets -63", err == E_CHKSUM, msg);

    snprintf(fcap, sizeof(fcap), "ibp://localhost:%s/1#fakekey/7/READ", split_port);
    err = copy(IBP_PULL, ibp_cap_get(&s, IBP_WRITECAP), fcap, 0, 0, 64);
    rd(ibp_cap_get(&s, IBP_READCAP), 0, got, 64);
    snprintf(msg, sizeof(msg), "status=%d data=%.8s...%.8s", err, got, got + 56);
    check("a pull whose remote splits its reply line keeps the data in order", (err == 0) &&
          (strcmp(got, "PPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPQQQQQQQQQQQQQQQQQQQQQQQQQQQQQQQQ") == 0), msg);
    rm(&s);
}

static void modes()
{
    ibp_capset_t m, c2, s, d, k;
    char key[1024], id[256], ckey[1024], cid[256], cmd[4096], msg[256], line[64], buf[64], got[65], *r;
    int n, err, i;
    const char *req[3] = {"1 %d %s %s 1 30\n", "1 %d %s %s 0 30\n", "1 %d %s %s 1 30\n"};
    int cmdn[3] = {IBP_GET_CHKSUM, IBP_VALIDATE_CHKSUM, IBP_VALIDATE_CHKSUM};
    const char *what[3] = {"get_chksum", "validate", "validate+correct"};

    printf("== modes\n");
    alloc(&m, 64, 0);
    alloc(&c2, 64, 0);
    alloc(&s, 64, 0);
    alloc(&k, 1024, 1);
    memset(buf, 'K', 64);
    wr(ibp_cap_get(&k, IBP_WRITECAP), 0, buf, 64);

    err = set_mode(3);
    cap_split(ibp_cap_get(&m, IBP_MANAGECAP), key, sizeof(key), id, sizeof(id));
    cap_split(ibp_cap_get(&c2, IBP_MANAGECAP), ckey, sizeof(ckey), cid, sizeof(cid));
    snprintf(cmd, sizeof(cmd), "1 %d %s %s %s %s 30\n", IBP_MERGE_ALLOCATE, key, id, ckey, cid);
    r = send_cmd(cmd, 0, &n);
    snprintf(msg, sizeof(msg), "set_mode=%d reply=%s", err, first_line(r, line, 8));
    check("mode 3 (no manage): merge is refused", code(r) == E_FILE_ACCESS, msg);
    free(r);
    snprintf(cmd, sizeof(cmd), "1 %d %s %s 0 16 0 30\n", IBP_ALIAS_ALLOCATE, key, id);
    r = send_cmd(cmd, 0, &n);
    snprintf(msg, sizeof(msg), "reply=%s", first_line(r, line, 8));
    check("mode 3 (no manage): alias allocate is refused", code(r) == E_FILE_ACCESS, msg);
    free(r);
    cap_split(ibp_cap_get(&s, IBP_MANAGECAP), key, sizeof(key), id, sizeof(id));
    snprintf(cmd, sizeof(cmd), "1 %d %s %s 30\n", IBP_RENAME, key, id);
    r = send_cmd(cmd, 0, &n);
    snprintf(msg, sizeof(msg), "reply=%s", first_line(r, line, 8));
    check("mode 3 (no manage): rename is refused", code(r) == E_FILE_ACCESS, msg);
    free(r);

    cap_split(ibp_cap_get(&k, IBP_MANAGECAP), key, sizeof(key), id, sizeof(id));
    set_mode(4);
    for (i = 0; i < 3; i++) {
        snprintf(cmd, sizeof(cmd), req[i], cmdn[i], key, id);
        r = send_cmd(cmd, 0, &n);
        snprintf(cmd, sizeof(cmd), "mode 4 (no read or write): %s is refused", what[i]);
        snprintf(msg, sizeof(msg), "reply=%s", first_line(r, line, 8));
        check(cmd, code(r) == E_FILE_READ, msg);
        free(r);
    }
    set_mode(6);
    for (i = 0; i < 3; i++) {
        snprintf(cmd, sizeof(cmd), req[i], cmdn[i], key, id);
        r = send_cmd(cmd, 0, &n);
        snprintf(msg, sizeof(msg), "reply=%s", first_line(r, line, 16));
        snprintf(cmd, sizeof(cmd), "mode 6 (no write): %s is %s", what[i], (i == 2) ? "refused" : "answered");
        check(cmd, (i == 2) ? (code(r) == E_FILE_WRITE) : (code(r) == IBP_OK), msg);
        free(r);
    }
    set_mode(7);
    alloc(&d, 64, 0);
    memset(buf, 'S', 16);
    wr(ibp_cap_get(&s, IBP_WRITECAP), 0, buf, 16);
    memset(buf, 'O', 16);
    wr(ibp_cap_get(&d, IBP_WRITECAP), 0, buf, 16);
    set_mode(6);
    err = copy(IBP_PUSH, ibp_cap_get(&s, IBP_READCAP), ibp_cap_get(&d, IBP_WRITECAP), 0, 0, 16);
    i = set_mode(7);
    rd(ibp_cap_get(&d, IBP_READCAP), 0, got, 16);
    snprintf(msg, sizeof(msg), "status=%d dest=%.16s (mode 7 back: %d)", err, got, i);
    check("mode 6 (no write): a same depot copy into the RID is refused", (err == E_FILE_WRITE) && (strncmp(got, "OOOOOOOOOOOOOOOO", 16) == 0), msg);

    rm(&m); rm(&c2); rm(&s); rm(&d); rm(&k);
}

static void locks()
{
    ibp_capset_t m;
    ibp_capstatus_t ps;
    char key[1024], id[256], cmd[4096], msg[256], line[64], *r;
    const char *what[3] = {"merge", "rename", "alias allocate"};
    unsigned long long mid;
    int i, n, err;
    double t0;

    printf("== locks\n");
    for (i = 0; i < 3; i++) {
        alloc(&m, 64, 0);
        cap_split(ibp_cap_get(&m, IBP_MANAGECAP), key, sizeof(key), id, sizeof(id));
        mid = strtoull(id, NULL, 10);
        if (i == 0) snprintf(cmd, sizeof(cmd), "1 %d %s %llu %s %llu 30\n", IBP_MERGE_ALLOCATE, key, mid + 256, key, mid + 512);
        if (i == 1) snprintf(cmd, sizeof(cmd), "1 %d %s %llu 30\n", IBP_RENAME, key, mid + 256);
        if (i == 2) snprintf(cmd, sizeof(cmd), "1 %d %s %llu 0 16 0 30\n", IBP_ALIAS_ALLOCATE, key, mid + 256);
        r = send_cmd(cmd, 0, &n);
        t0 = now();
        err = gop_sync_exec(ibp_probe_gop(ic, ibp_cap_get(&m, IBP_MANAGECAP), &ps, 10));
        snprintf(msg, sizeof(msg), "reply=%s probe=%d in %.1fs", first_line(r, line, 8), err, now() - t0);
        snprintf(cmd, sizeof(cmd), "%s with a missing ID leaves its lock slot free", what[i]);
        check(cmd, (err == OP_STATE_SUCCESS) && (now() - t0 < 5), msg);
        free(r);
        rm(&m);
    }
}

static void chksum()
{
    ibp_capset_t m;
    tbx_chksum_t c;
    tbx_tbuf_t tb;
    char data[1024], want[64], key[1024], id[256], cmd[2048], msg[256], line[64], *r;
    int n, h, err;

    printf("== chksum\n");
    alloc(&m, 1024, 1);
    memset(data, 'Q', sizeof(data));
    err = wr(ibp_cap_get(&m, IBP_WRITECAP), 0, data, sizeof(data));
    cap_split(ibp_cap_get(&m, IBP_MANAGECAP), key, sizeof(key), id, sizeof(id));
    snprintf(cmd, sizeof(cmd), "1 %d %s %s 0 30\n", IBP_GET_CHKSUM, key, id);
    r = send_cmd(cmd, 16, &n);
    h = strcspn(r, "\n") + 1;
    tbx_tbuf_single(&tb, sizeof(data), data);
    tbx_chksum_set(&c, CHKSUM_MD5);
    tbx_chksum_add(&c, sizeof(data), &tb, 0);
    tbx_chksum_get(&c, CHKSUM_DIGEST_BIN, want);
    snprintf(msg, sizeof(msg), "write=%d reply=%s bytes after it=%d", err, first_line(r, line, 32), n - h);
    check("get_chksum of a 1 block allocation sends the block's MD5", (code(r) == IBP_OK) && (n - h == 16) && (memcmp(r + h, want, 16) == 0), msg);
    free(r);
    rm(&m);
}

//** Flips a byte in the depot's file of the block that starts with the tag and fill.  Returns 1 if found
static int corrupt(const char *ddir, char fill)
{
    char path[4096], want[64], *data;
    DIR *d, *sd;
    struct dirent *e, *f;
    FILE *fd;
    long n, i;
    int done = 0;

    memset(want, fill, sizeof(want));
    memcpy(want, tag, strlen(tag));
    d = opendir(ddir);
    while (d && !done && (e = readdir(d))) {
        if (e->d_name[0] == '.') continue;
        snprintf(path, sizeof(path), "%s/%s", ddir, e->d_name);
        sd = opendir(path);
        while (sd && !done && (f = readdir(sd))) {
            if (f->d_name[0] == '.') continue;
            snprintf(path, sizeof(path), "%s/%s/%s", ddir, e->d_name, f->d_name);
            if (!(fd = fopen(path, "r+"))) continue;
            fseek(fd, 0, SEEK_END);
            n = ftell(fd);
            if ((n <= 0) || (n > (1<<22))) { fclose(fd); continue; }
            data = malloc(n);
            fseek(fd, 0, SEEK_SET);
            n = fread(data, 1, n, fd);
            for (i = 0; i + (long)sizeof(want) <= n; i++) {
                if (memcmp(data + i, want, sizeof(want)) == 0) {
                    fseek(fd, i + sizeof(want) + 10, SEEK_SET);
                    fputc(fill ^ 0x55, fd);
                    printf("    corrupted %s at %ld\n", path, i + (long)sizeof(want) + 10);
                    done = 1;
                    break;
                }
            }
            free(data);
            fclose(fd);
        }
        if (sd) closedir(sd);
    }
    if (d) closedir(d);
    return(done);
}

//** Counts the depot's open files under its data directory, or -1 if they can't be listed
static int open_files(const char *ddir, const char *pid)
{
    char path[512], target[4096];
    DIR *d;
    struct dirent *e;
    ssize_t len;
    int n = 0;

    snprintf(path, sizeof(path), "/proc/%s/fd", pid);
    if (!(d = opendir(path))) return(-1);
    while ((e = readdir(d))) {
        if (e->d_name[0] == '.') continue;
        snprintf(path, sizeof(path), "/proc/%s/fd/%s", pid, e->d_name);
        len = readlink(path, target, sizeof(target) - 1);
        if (len <= 0) continue;
        target[len] = '\0';
        if (strncmp(target, ddir, strlen(ddir)) == 0) n++;
    }
    closedir(d);
    return(n);
}

static void disk(const char *ddir, const char *pid)
{
    ibp_capset_t s, d, k;
    char buf[1024], key[1024], id[256], cmd[2048], msg[256], line[64], *r;
    int n0, n1, n2, err, found, n, i, bad[3];
    const char *req[3] = {"1 %d %s %s 0 30\n", "1 %d %s %s 1 30\n", "1 %d %s %s 0 30\n"};
    int mode[3] = {7, 6, 7};

    printf("== disk\n");
    n0 = open_files(ddir, pid);
    if (n0 < 0) {
        printf("  SKIP: can't list the depot's open files in /proc/%s/fd\n", pid);
    } else {
        alloc(&s, 200000, 1);
        alloc(&d, 200000, 0);
        memset(buf, 'V', sizeof(buf));   //** corrupt() changes a byte past the 1st 64 so the block has to be longer
        memcpy(buf, tag, strlen(tag));
        wr(ibp_cap_get(&s, IBP_WRITECAP), 0, buf, sizeof(buf));
        found = corrupt(ddir, 'V');
        err = copy(IBP_PUSH, ibp_cap_get(&s, IBP_READCAP), ibp_cap_get(&d, IBP_WRITECAP), 0, 0, 64);
        n1 = open_files(ddir, pid);
        rm(&s);
        rm(&d);
        usleep(500000);
        n2 = open_files(ddir, pid);
        snprintf(msg, sizeof(msg), "corrupted=%d copy=%d open files %d -> %d -> %d after the removes", found, err, n0, n1, n2);
        check("a same depot copy from a corrupted source fails and its files are closed", found && (err != 0) && (n1 <= n0) && (n2 <= n0), msg);
    }

    alloc(&k, 200000, 1);
    memset(buf, 'W', sizeof(buf));
    memcpy(buf, tag, strlen(tag));
    wr(ibp_cap_get(&k, IBP_WRITECAP), 0, buf, sizeof(buf));
    found = corrupt(ddir, 'W');
    cap_split(ibp_cap_get(&k, IBP_MANAGECAP), key, sizeof(key), id, sizeof(id));
    line[0] = '\0';
    for (i = 0; i < 3; i++) {
        set_mode(mode[i]);
        snprintf(cmd, sizeof(cmd), req[i], IBP_VALIDATE_CHKSUM, key, id);
        r = send_cmd(cmd, 0, &n);
        bad[i] = (code(r) == IBP_OK) ? atoi(strchr(r, ' ') ? strchr(r, ' ') + 1 : "-1") : code(r);
        if (i == 1) first_line(r, line, 8);
        free(r);
    }
    set_mode(7);
    snprintf(msg, sizeof(msg), "corrupted=%d bad blocks %d, mode 6 correct=%s, then %d", found, bad[0], line, bad[2]);
    check("with writes off (mode 6) a corrupted block isn't corrected", found && (bad[0] == 1) && (bad[1] == E_FILE_WRITE) && (bad[2] == 1), msg);
    rm(&k);
}

int main(int argc, char **argv)
{
    if (argc < 7) {
        printf("usage: depot_copy host port rid fake_port fake_stall_port fake_split_port [data_dir depot_pid]\n");
        return(1);
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    host = argv[1]; port = argv[2]; rid = argv[3];
    snprintf(tag, sizeof(tag), "depot_copy-%d-", (int)getpid());

    gop_init_opque_system();
    tbx_random_startup();
    ic = ibp_context_create();
    ibp_depot_set(&depot, argv[1], atoi(argv[2]), ibp_str2rid(argv[3]));

    alias(argv[4]);
    remote(argv[4], argv[5]);
    split(argv[6]);
    modes();
    locks();
    chksum();
    if (argc >= 9) {
        disk(argv[7], argv[8]);
    } else {
        printf("== disk\n  SKIP: no data_dir and depot_pid\n");
    }
    set_mode(7);

    ibp_context_destroy(ic);
    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchk);
    return((nwrong == 0) ? 0 : 1);
}
