//** depot_req - The depot's checks on the requests it's sent, against a scratch depot.  It makes and removes its own
//** allocation and sends the depot requests it has to refuse.  Its RID's mode and data aren't changed when the depot
//** refuses them.  The depot has to be running this source's build.
//**
//**   alias       an alias over the 2nd half of an allocation reads the 2nd half at offset 0, a read at -512 is
//**               refused, and aliases with a negative offset or length or an overflowing range aren't made
//**   ranges      a read of 2^63 bytes or at an offset near 2^63 is refused, an allocation with a duration of -5 is
//**               refused, and a status request with a timeout of 3 million years is answered right away
//**   internal    the admin commands' refusals: set_mode 8, set_mode on a RID that isn't mounted (with 1 reply),
//**               attaching with force_rebuild -1, and undelete with a duration that isn't a number
//**   status      the version reply has the RID with its References count, and get_config hides the password
//**
//** usage: depot_req host port rid
#include <errno.h>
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
#include <tbx/random.h>
#include <tbx/transfer_buffer.h>

#define SIZE 1024

//** Depot side numbers the client headers don't have, from src/ibp-server/ibp_server.h and cmd_send.c
#define IBP_OK 1
#ifndef IBP_ST_VERSION
#define IBP_ST_VERSION 5
#endif
#define INTERNAL_SET_MODE   90
#define INTERNAL_MOUNT      91
#define INTERNAL_GET_CONFIG 94
#define INTERNAL_UNDELETE   96

static ibp_context_t *ic;
static ibp_depot_t depot;
static const char *host, *port, *rid;
static int nwrong = 0, nchk = 0;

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

//** How much of a reply send_cmd() waits for.  The depot keeps the connection open after it replies
#define R_LINE  0    //** The 1st line and extra bytes after it
#define R_SIZED -1   //** The 1st line, "1 size", and size bytes after it
#define R_END   -2   //** Up to an END line
#define R_IDLE  -3   //** Everything until the depot goes quiet for idle seconds

//** Returns 1 if the reply has all that's wanted
static int reply_done(const char *buf, int n, int want)
{
    const char *nl = memchr(buf, '\n', n);
    int size;

    if (want == R_IDLE) return(0);
    if (want == R_END) return((strncmp(buf, "END\n", 4) == 0) || (strstr(buf, "\nEND\n") != NULL) || ((nl != NULL) && (buf[0] == '-')));
    if (nl == NULL) return(0);
    if (want == R_SIZED) {
        if ((sscanf(buf, "1 %d", &size) != 1) || (size < 0)) return(1);
        want = size;
    }
    return(n >= (nl - buf) + 1 + want);
}

//** Sends a command and returns the depot's reply: what want asks for, all it sends before it closes the
//** connection or goes quiet for idle seconds, or max bytes.  The reply is NULL terminated and n is its length.
static char *send_cmd(const char *cmd, double idle, int *n, int want)
{
    struct addrinfo hints, *ai;
    struct pollfd pfd;
    int fd, got, max = 256*1024;
    char *buf = calloc(1, max + 1);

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
        if (poll(&pfd, 1, (int)(idle * 1000)) <= 0) break;
        got = read(fd, buf + *n, max - *n);
        if (got <= 0) break;
        *n += got;
        if (reply_done(buf, *n, want)) break;
    }
    close(fd);
    return(buf);
}

//** Returns the 1st line's status code, or -9999 if there isn't one
static int code(const char *reply)
{
    int c;
    return((sscanf(reply, "%d", &c) == 1) ? c : -9999);
}

//** Copies the 1st line of the reply into line
static char *first_line(const char *reply, char *line, int len)
{
    snprintf(line, len, "%.*s", (int)strcspn(reply, "\n"), reply);
    return(line);
}

//** Splits a cap, ibp://host:port/key/id/TYPE, into its key and id
static int cap_split(const char *cap, char *key, int klen, char *id, int ilen)
{
    const char *k, *i, *e;

    k = strstr(cap, "://");
    if (!k) return(1);
    k = strchr(k + 3, '/');
    if (!k) return(1);
    k++;
    i = strchr(k, '/');
    if (!i) return(1);
    e = strchr(i + 1, '/');
    if (!e) return(1);
    snprintf(key, klen, "%.*s", (int)(i - k), k);
    snprintf(id, ilen, "%.*s", (int)(e - i - 1), i + 1);
    return(0);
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
    return(1);
}

//** Removes an allocation the depot shouldn't have made
static void remove_made(const char *reply)
{
    char mcap[4096];
    if ((code(reply) == IBP_OK) && (find_cap(reply, "/MANAGE", mcap, sizeof(mcap)) == 0)) {
        gop_sync_exec(ibp_remove_gop(ic, mcap, 30));
    }
}

static void alias_and_ranges(ibp_capset_t *caps)
{
    char key[1024], id[256], akey[1024], aid[256], cmd[4096], msg[256], line[256], acap[4096], *r;
    char want[16];
    int n, i;
    double t0;
    struct { long long off, len; const char *what; } bad[] = {
        {-512, 512, "an alias at offset -512 isn't made"},
        {512, -100, "an alias with length -100 isn't made"},
        {9223372036854775807LL, 1, "an alias at offset 2^63-1 isn't made"}};

    printf("== alias\n");
    cap_split(ibp_cap_get(caps, IBP_MANAGECAP), key, sizeof(key), id, sizeof(id));
    snprintf(cmd, sizeof(cmd), "1 %d %s %s 512 512 0 30\n", IBP_ALIAS_ALLOCATE, key, id);
    r = send_cmd(cmd, 10, &n, R_LINE);
    i = find_cap(r, "/READ", acap, sizeof(acap));
    check("an alias over the 2nd half is made", (code(r) == IBP_OK) && (i == 0), first_line(r, line, 6));
    free(r);
    if (i != 0) return;
    cap_split(acap, akey, sizeof(akey), aid, sizeof(aid));

    snprintf(cmd, sizeof(cmd), "1 %d %s %s 0 16 30\n", IBP_LOAD, akey, aid);
    r = send_cmd(cmd, 10, &n, 16);
    memset(want, 'B', 16);
    i = strcspn(r, "\n") + 1;
    snprintf(msg, sizeof(msg), "reply=%s data=%.16s", first_line(r, line, 16), (n >= i + 16) ? r + i : "(short)");
    check("the alias at offset 0 reads the 2nd half", (code(r) == IBP_OK) && (n >= i + 16) && (memcmp(r + i, want, 16) == 0), msg);
    free(r);

    snprintf(cmd, sizeof(cmd), "1 %d %s %s -512 16 30\n", IBP_LOAD, akey, aid);
    r = send_cmd(cmd, 10, &n, R_LINE);
    snprintf(msg, sizeof(msg), "reply=%s", first_line(r, line, 16));
    check("a read of the alias at -512 is refused", (code(r) < 0) && (code(r) != -9999) && (strchr(r, 'A') == NULL), msg);
    free(r);

    for (i = 0; i < (int)(sizeof(bad)/sizeof(bad[0])); i++) {
        snprintf(cmd, sizeof(cmd), "1 %d %s %s %lld %lld 0 30\n", IBP_ALIAS_ALLOCATE, key, id, bad[i].off, bad[i].len);
        r = send_cmd(cmd, 10, &n, R_LINE);
        snprintf(msg, sizeof(msg), "reply=%s", first_line(r, line, 8));
        check(bad[i].what, code(r) == IBP_E_INVALID_PARAMETER, msg);
        remove_made(r);
        free(r);
    }

    printf("== ranges\n");
    cap_split(ibp_cap_get(caps, IBP_READCAP), key, sizeof(key), id, sizeof(id));
    snprintf(cmd, sizeof(cmd), "1 %d %s %s 0 9223372036854775808 30\n", IBP_LOAD, key, id);
    r = send_cmd(cmd, 10, &n, R_LINE);
    snprintf(msg, sizeof(msg), "reply=%s", first_line(r, line, 16));
    check("a read of 2^63 bytes is refused", (code(r) < 0) && (code(r) != -9999), msg);
    free(r);
    snprintf(cmd, sizeof(cmd), "1 %d %s %s 9223372036854775797 100 30\n", IBP_LOAD, key, id);
    r = send_cmd(cmd, 10, &n, R_LINE);
    snprintf(msg, sizeof(msg), "reply=%s", first_line(r, line, 16));
    check("a read of 100 bytes at 2^63-11 is refused", (code(r) < 0) && (code(r) != -9999), msg);
    free(r);

    snprintf(cmd, sizeof(cmd), "1 %d %s %d %d -5 1024 30\n", IBP_ALLOCATE, rid, IBP_SOFT, IBP_BYTEARRAY);
    r = send_cmd(cmd, 10, &n, R_LINE);
    snprintf(msg, sizeof(msg), "reply=%s", first_line(r, line, 8));
    check("an allocation with a duration of -5 is refused", code(r) == IBP_E_INVALID_PARAMETER, msg);
    remove_made(r);
    free(r);

    t0 = now();
    snprintf(cmd, sizeof(cmd), "1 %d %d 99999999999999\n", IBP_STATUS, IBP_ST_VERSION);
    r = send_cmd(cmd, 10, &n, R_END);
    snprintf(msg, sizeof(msg), "reply=%s in %.1fs", first_line(r, line, 8), now() - t0);
    check("a status request with a 3 million year timeout is answered", (code(r) == IBP_OK) && (now() - t0 < 5), msg);
    free(r);
}

//** Counts the reply's lines that aren't the depot's -66 backoff notice
static int n_replies(const char *r)
{
    int n = 0;
    const char *l;

    for (l = r; *l; l = strchr(l, '\n') ? strchr(l, '\n') + 1 : l + strlen(l)) {
        if ((*l != '\n') && (strncmp(l, "-66", 3) != 0)) n++;
    }
    return(n);
}

static void internal()
{
    char cmd[1024], msg[256], line[64], *r;
    int n;

    printf("== internal\n");
    snprintf(cmd, sizeof(cmd), "1 %d %s 8 30\n", INTERNAL_SET_MODE, rid);
    r = send_cmd(cmd, 10, &n, R_LINE);
    snprintf(msg, sizeof(msg), "reply=%s", first_line(r, line, 8));
    check("set_mode 8 is refused", code(r) == IBP_E_INVALID_PARAMETER, msg);
    if (code(r) == IBP_OK) {   //** Put the usual mode back
        free(r);
        snprintf(cmd, sizeof(cmd), "1 %d %s 7 30\n", INTERNAL_SET_MODE, rid);
        r = send_cmd(cmd, 10, &n, R_LINE);
        printf("    RID %s's mode was changed to 8 and set back to 7: %s\n", rid, first_line(r, line, 8));
    }
    free(r);

    snprintf(cmd, sizeof(cmd), "1 %d depot_req_no_such_rid 3 30\n", INTERNAL_SET_MODE);
    r = send_cmd(cmd, 2, &n, R_IDLE);
    snprintf(msg, sizeof(msg), "1st reply=%s replies=%d", first_line(r, line, 8), n_replies(r));
    check("set_mode on a RID that isn't mounted gets 1 refusal", (code(r) == IBP_E_INVALID_RID) && (n_replies(r) == 1), msg);
    free(r);

    snprintf(cmd, sizeof(cmd), "1 %d %s -1 none 30 0\n", INTERNAL_MOUNT, rid);
    r = send_cmd(cmd, 10, &n, R_LINE);
    snprintf(msg, sizeof(msg), "reply=%s", first_line(r, line, 8));
    check("an attach with force_rebuild -1 is refused", code(r) == IBP_E_INVALID_PARAMETER, msg);
    free(r);

    snprintf(cmd, sizeof(cmd), "1 %d %s 0 depot_req_no_such_id abc 30\n", INTERNAL_UNDELETE, rid);
    r = send_cmd(cmd, 10, &n, R_LINE);
    snprintf(msg, sizeof(msg), "reply=%s", first_line(r, line, 8));
    check("an undelete with a duration that isn't a number is refused", code(r) == IBP_E_BAD_FORMAT, msg);
    free(r);
}

static void status()
{
    char cmd[1024], msg[256], line[64], want[256], *r, *l, *p;
    int n, nbad;

    printf("== status\n");
    snprintf(cmd, sizeof(cmd), "1 %d %d 30\n", IBP_STATUS, IBP_ST_VERSION);
    r = send_cmd(cmd, 10, &n, R_END);
    snprintf(want, sizeof(want), "RID: %s ", rid);
    l = strstr(r, want);
    p = (l) ? strstr(l, "References: ") : NULL;
    snprintf(msg, sizeof(msg), "%.*s", (p) ? (int)strcspn(p, "\n") : 20, (p) ? p : (l) ? "no References" : "no RID line");
    check("the version reply has the RID and its References count", (p != NULL) && (p < l + strcspn(l, "\n")), msg);
    free(r);

    snprintf(cmd, sizeof(cmd), "1 %d 30\n", INTERNAL_GET_CONFIG);
    r = send_cmd(cmd, 10, &n, R_SIZED);
    nbad = 0;
    for (l = r; (l = strstr(l, "\npassword")) != NULL; l++) {
        if (strncmp(l, "\npassword = <hidden>\n", 21) != 0) nbad++;
    }
    snprintf(msg, sizeof(msg), "reply=%s password lines not hidden=%d", first_line(r, line, 16), nbad);
    check("get_config hides the password", (code(r) == IBP_OK) && (nbad == 0), msg);
    free(r);
}

int main(int argc, char **argv)
{
    ibp_capset_t caps;
    ibp_attributes_t attr;
    tbx_tbuf_t tb;
    char buf[SIZE], msg[256];
    int err, err2;

    if (argc < 4) {
        printf("usage: depot_req host port rid\n");
        return(1);
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    host = argv[1]; port = argv[2]; rid = argv[3];

    gop_init_opque_system();
    tbx_random_startup();
    ic = ibp_context_create();
    ibp_depot_set(&depot, argv[1], atoi(argv[2]), ibp_str2rid(argv[3]));

    memset(&caps, 0, sizeof(caps));
    ibp_attributes_set(&attr, time(NULL) + 600, IBP_SOFT, IBP_BYTEARRAY);
    err = gop_sync_exec(ibp_alloc_gop(ic, &caps, SIZE, &depot, &attr, CHKSUM_NONE, 0, 30));
    memset(buf, 'A', SIZE/2);
    memset(buf + SIZE/2, 'B', SIZE/2);
    tbx_tbuf_single(&tb, SIZE, buf);
    err2 = (err == OP_STATE_SUCCESS) ? gop_sync_exec(ibp_write_gop(ic, ibp_cap_get(&caps, IBP_WRITECAP), 0, &tb, 0, SIZE, 30)) : -1;
    snprintf(msg, sizeof(msg), "alloc=%d write=%d", err, err2);
    check("an allocation with A's in the 1st half and B's in the 2nd", (err == OP_STATE_SUCCESS) && (err2 == OP_STATE_SUCCESS), msg);

    if (err2 == OP_STATE_SUCCESS) alias_and_ranges(&caps);
    internal();
    status();

    if (err == OP_STATE_SUCCESS) gop_sync_exec(ibp_remove_gop(ic, ibp_cap_get(&caps, IBP_MANAGECAP), 30));
    ibp_capset_clear(&caps);
    ibp_context_destroy(ic);

    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchk);
    return((nwrong == 0) ? 0 : 1);
}
