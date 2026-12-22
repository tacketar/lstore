//** ibp_unit - The IBP client's op constructors, command lines, append coalescing and cap parsing on their own, with
//** no depot.  It includes src/ibp/op.c, op_cmd.c and misc.c so it can see the ops' fields and the static helpers, and
//** catches what an op writes to the network and its monitor label.  build.sh compiles the rest of libibp next to it.
//**
//**   copy        copy labels, and the checksum command codes picked when a copy is sent
//**   ops         checksum get keeps its buffer, depot modify has a hostport, modify count with bad arguments,
//**               merge's connection settings, the workload of a 3 GiB write
//**   append      an append isn't coalesced with a write, and 2 writes still are
//**   hostport    bad hosts are flagged by set_hostport() and change_hostport_cc()
//**   replies     replies fed to the receive routines: a RID list error, bulk warm failures past the caps or
//**               missing, a checksum reply with a negative size, a probe without its fields, a 3 GiB write
//**               block, and no keys in the logs of a failed copy, write or command
//**   config      a new context's section, connect types other than socket refused, tcpsize reaching the connections, the dump's [ibp_connect] section, no memory kept by repeated
//**               config loads, and a connect in RID mode leaving the shared host string alone
//**   types       ibp_cap2depot(): host, port and RID, no port, a key without a #, a cap missing everything; sizes over 2GiB from ibp_cap_getstatus()
//**   cap         parse_cap(): rid, keys without a #, bad ports, a cap with 1 slash after ibp:, a cap without a port, the RID and round robin
//**               suffixes and the counter wrapping, rr_size from the config, and no keys in the log
//**
//** usage: ibp_unit [log_dir]       The log check writes a scratch log in log_dir (default .)

#include <apr_general.h>
#include <apr_time.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <ctype.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <gop/gop.h>
#include <gop/opque.h>
#include <gop/portal.h>
#include <gop/types.h>
#include <ibp/protocol.h>
#include <tbx/chksum.h>
#include <tbx/iniparse.h>
#include <tbx/log.h>
#include <tbx/monitor.h>
#include <tbx/network.h>
#include <tbx/random.h>
#include <tbx/stack.h>
#include <tbx/string_token.h>
#include <tbx/transfer_buffer.h>
#include <tbx/type_malloc.h>

//** What an op writes to the network and its monitor label are caught here.  With cap_nodata set writes are only
//** counted, so a block can be bigger than its memory.  Replies come from cap_reply[], a line at a time.
static char sent[4096], label[1024];
static int cap_nodata = 0, cap_nreply = 0, cap_ireply = 0;
static int64_t cap_wcalls = 0, cap_wbytes = 0;
static const char *cap_reply[4];

static void feed(const char *a, const char *b)
{
    cap_nreply = cap_ireply = 0;
    cap_reply[cap_nreply++] = a;
    if (b) cap_reply[cap_nreply++] = b;
}

int cap_readline(tbx_ns_t *ns, tbx_tbuf_t *b, unsigned int boff, int size, tbx_ns_timeout_t to, int *status)
{
    tbx_tbuf_var_t tbv;
    int n;

    if (cap_ireply >= cap_nreply) { *status = -1; return(0); }   //** Nothing left so the connection's dead
    tbx_tbuf_var_init(&tbv);
    tbv.nbytes = size;
    tbx_tbuf_next(b, boff, &tbv);
    n = strlen(cap_reply[cap_ireply]);
    if (n >= size) n = size-1;
    memcpy(tbv.buffer[0].iov_base, cap_reply[cap_ireply], n);
    ((char *)tbv.buffer[0].iov_base)[n] = '\0';
    cap_ireply++;
    *status = 1;
    return(n);
}

int cap_ns_write(tbx_ns_t *ns, tbx_tbuf_t *b, unsigned int boff, int bsize, tbx_ns_timeout_t to)
{
    tbx_tbuf_var_t tbv;
    int i, n = 0;

    cap_wcalls++;
    if (cap_nodata) {
        if (bsize <= 0) return(-1);
        cap_wbytes += bsize;
        return(bsize);
    }

    tbx_tbuf_var_init(&tbv);
    tbv.nbytes = bsize;
    tbx_tbuf_next(b, boff, &tbv);
    for (i=0; i<tbv.n_iov; i++) {
        if (n + (int)tbv.buffer[i].iov_len >= (int)sizeof(sent)) break;
        memcpy(sent+n, tbv.buffer[i].iov_base, tbv.buffer[i].iov_len);
        n += tbv.buffer[i].iov_len;
    }
    sent[n] = '\0';
    return(bsize);
}

void cap_label(tbx_mon_object_t *obj, const char *fmt, ...)
{
    va_list a;
    va_start(a, fmt); vsnprintf(label, sizeof(label), fmt, a); va_end(a);
}

void cap_label_irate(tbx_mon_object_t *obj, int64_t n, const char *fmt, ...)
{
    va_list a;
    va_start(a, fmt); vsnprintf(label, sizeof(label), fmt, a); va_end(a);
}

#define tbx_ns_write cap_ns_write
#define tbx_ns_readline_raw cap_readline
#define tbx_monitor_obj_label cap_label
#define tbx_monitor_obj_label_irate cap_label_irate

#include "op.c"
#undef _log_module_index
#include "op_cmd.c"
#undef _log_module_index
#include "misc.c"

#undef tbx_ns_write
#undef tbx_ns_readline_raw
#undef tbx_monitor_obj_label
#undef tbx_monitor_obj_label_irate

int ibp_config_load(ibp_context_t *ic, tbx_inip_file_t *keyfile, char *section);
int _ibp_connect(tbx_ns_t *ns, void *connect_context, char *host, int port, tbx_ns_timeout_t timeout);

//** Bytes of heap in use
#if defined(__SANITIZE_ADDRESS__)
size_t __sanitizer_get_current_allocated_bytes(void);   //** From ASan, which may not have installed its headers
static size_t heap_used() { return(__sanitizer_get_current_allocated_bytes()); }
#else
#include <malloc.h>
static size_t heap_used() { return(mallinfo2().uordblks); }
#endif

static int nwrong = 0, nchk = 0;

static void check(const char *what, int ok, const char *got)
{
    nchk++;
    if (!ok) nwrong++;
    printf("  %-66s %s  %s\n", what, ok ? "OK   " : "WRONG", got);
}

//** Returns field i of a command line as an int
static int field(const char *line, int i)
{
    char b[1024], *bs, *t;
    int f, k;

    snprintf(b, sizeof(b), "%s", line);
    t = tbx_stk_string_token(b, " ", &bs, &f);
    for (k=0; k<i; k++) t = tbx_stk_string_token(NULL, " ", &bs, &f);
    return(atoi(t));
}

static char *rcap = "ibp://127.0.0.1:6714/117#rkey/123/READ";
static char *wcap = "ibp://127.0.0.1:6714/117#wkey/123/WRITE";

static void copy(ibp_context_t *ic, tbx_ns_t *ns, tbx_ns_chksum_t *ncs)
{
    gop_op_generic_t *gop;
    char got[512];

    printf("copy labels and command codes\n");
    gop = ibp_copy_gop(ic, IBP_PUSH, NS_TYPE_SOCK, NULL, rcap, wcap, 0, 0, 10, 5, 5, 5);
    check("a push is labelled IBP_PUSH", strncmp(label, "IBP_PUSH:", 9) == 0, label);
    pushpull_command(gop, ns); snprintf(got, sizeof(got), "%.50s", sent);
    check("it sends IBP_PUSH", field(sent, 1) == IBP_PUSH, got);
    ibp_op_ncs_set(gop, ncs);
    pushpull_command(gop, ns); snprintf(got, sizeof(got), "%.50s", sent);
    check("with a checksum set afterwards it sends IBP_PUSH_CHKSUM", field(sent, 1) == IBP_PUSH_CHKSUM, got);
    gop_free(gop, OP_DESTROY);

    gop = ibp_copy_gop(ic, IBP_PULL, NS_TYPE_SOCK, NULL, rcap, wcap, 0, 0, 10, 5, 5, 5);
    check("a pull is labelled IBP_PULL", strncmp(label, "IBP_PULL:", 9) == 0, label);
    ibp_op_ncs_set(gop, ncs);
    pushpull_command(gop, ns); snprintf(got, sizeof(got), "%.50s", sent);
    check("with a checksum it sends IBP_PULL_CHKSUM", field(sent, 1) == IBP_PULL_CHKSUM, got);
    gop_free(gop, OP_DESTROY);

    gop = ibp_copyappend_gop(ic, NS_TYPE_SOCK, NULL, rcap, wcap, 0, 10, 5, 5, 5);
    copyappend_command(gop, ns); snprintf(got, sizeof(got), "%.50s", sent);
    check("a copy append sends IBP_SEND", field(sent, 1) == IBP_SEND, got);
    ibp_op_ncs_set(gop, ncs);
    copyappend_command(gop, ns); snprintf(got, sizeof(got), "%.50s", sent);
    check("with a checksum it sends IBP_SEND_CHKSUM", field(sent, 1) == IBP_SEND_CHKSUM, got);
    gop_free(gop, OP_DESTROY);
}

static void ops(ibp_context_t *ic, tbx_ns_t *ns)
{
    gop_op_generic_t *gop;
    ibp_op_t *op;
    ibp_depot_t depot;
    char buf[64], got[512];
    int a, b, d;
    ibp_off_t c, f, g;
    int64_t want;

    printf("op setup\n");
    gop = ibp_alloc_chksum_get_gop(ic, rcap, 0, &a, &b, &c, &f, &g, buf, sizeof(buf), 5);
    op = ibp_get_iop(gop);
    snprintf(got, sizeof(got), "buffer=%s bufsize=" I64T, (op->ops.get_chksum_op.buffer == buf) ? "caller's" : "other", op->ops.get_chksum_op.bufsize);
    check("checksum get keeps the caller's buffer and size", (op->ops.get_chksum_op.buffer == buf) && (op->ops.get_chksum_op.bufsize == sizeof(buf)), got);
    gop_free(gop, OP_DESTROY);

    memset(&depot, 0, sizeof(depot));
    snprintf(depot.host, sizeof(depot.host), "127.0.0.1");
    depot.port = 6714;
    depot.rid = ibp_str2rid("117");
    label[0] = '\0';
    gop = ibp_depot_modify_gop(ic, &depot, "pw", 1, 1, 1, 5);
    op = ibp_get_iop(gop);
    snprintf(got, sizeof(got), "hostport=%s", op->dop.cmd.hostport ? op->dop.cmd.hostport : "(null)");
    check("depot modify has the depot's hostport", (op->dop.cmd.hostport != NULL) && (strstr(op->dop.cmd.hostport, "127.0.0.1") != NULL), got);
    check("and a monitor label", strncmp(label, "IBP_DEPOT_MODIFY", 16) == 0, label);
    gop_free(gop, OP_DESTROY);

    gop = ibp_modify_count_gop(ic, rcap, 99, IBP_READCAP, 5);
    check("modify count with a bad mode gives NULL", gop == NULL, gop ? "op" : "NULL");
    gop = ibp_proxy_modify_count_gop(ic, rcap, rcap, IBP_INCR, 99, 5);
    check("proxy modify count with a bad cap type gives NULL", gop == NULL, gop ? "op" : "NULL");
    gop = ibp_modify_count_gop(ic, rcap, IBP_DECR, IBP_READCAP, 5);
    op = (gop) ? ibp_get_iop(gop) : NULL;
    check("good arguments still give an op", (op != NULL) && (op->dop.cmd.send_command == modify_count_command), gop ? op->dop.cmd.hostport : "NULL");
    if (gop) gop_free(gop, OP_DESTROY);

    gop = ibp_merge_alloc_gop(ic, wcap, wcap, 5);
    op = ibp_get_iop(gop);
    d = (int)((ibp_connect_context_t *)op->dop.cmd.connect_context - ic->cc);
    snprintf(got, sizeof(got), "cc index=%d", d);
    check("merge uses cc[IBP_MERGE_ALLOCATE]", d == IBP_MERGE_ALLOCATE, got);
    merge_command(gop, ns); snprintf(got, sizeof(got), "%.60s", sent);
    check("and sends IBP_MERGE_ALLOCATE", field(sent, 1) == IBP_MERGE_ALLOCATE, got);
    gop_free(gop, OP_DESTROY);

    want = (int64_t)ic->rw_new_command + 3LL*1024*1024*1024;
    gop = ibp_write_gop(ic, wcap, 0, NULL, 0, 3LL*1024*1024*1024, 5);
    snprintf(got, sizeof(got), "workload=" I64T " want=" I64T, (int64_t)gop->op->cmd.workload, want);
    check("a 3 GiB write's workload isn't truncated", gop->op->cmd.workload == want, got);
    gop_free(gop, OP_DESTROY);
}

//** Queues the ops like hportal does, lets the 1st one coalesce and sends it
static void queue_and_send(gop_op_generic_t *g1, gop_op_generic_t *g2, tbx_ns_t *ns)
{
    tbx_stack_t *pending = tbx_stack_new();

    tbx_stack_push(pending, g1);
    if (g1->op->cmd.on_submit) g1->op->cmd.on_submit(pending, tbx_stack_get_current_ptr(pending));
    tbx_stack_push(pending, g2);
    if (g2->op->cmd.on_submit) g2->op->cmd.on_submit(pending, tbx_stack_get_current_ptr(pending));
    if (g1->op->cmd.before_exec) g1->op->cmd.before_exec(g1);
    sent[0] = '\0';
    g1->op->cmd.send_command(g1, ns);
    tbx_stack_free(pending, 0);
}

static void append(ibp_context_t *ic, tbx_ns_t *ns)
{
    gop_op_generic_t *w, *a, *w2, *w3;
    tbx_tbuf_t tb;
    char data[64], got[512];
    int save = ic->coalesce_enable;

    printf("append coalescing\n");
    ic->coalesce_enable = 1;
    memset(data, 'x', sizeof(data));
    tbx_tbuf_single(&tb, sizeof(data), data);

    w = ibp_write_gop(ic, wcap, 100, &tb, 0, 10, 5);
    a = ibp_append_gop(ic, wcap, &tb, 10, 10, 5);
    queue_and_send(w, a, ns);
    snprintf(got, sizeof(got), "%.60s", sent);
    check("a write queued with an append on its cap goes alone", (field(sent, 1) == IBP_WRITE) && (strstr(sent, " 0 10 ") == NULL), got);
    if (a->op->cmd.before_exec) a->op->cmd.before_exec(a);
    sent[0] = '\0';
    a->op->cmd.send_command(a, ns);
    snprintf(got, sizeof(got), "%.60s", sent);
    check("the append is sent as IBP_STORE", field(sent, 1) == IBP_STORE, got);
    gop_free(w, OP_DESTROY);
    gop_free(a, OP_DESTROY);

    w2 = ibp_write_gop(ic, "ibp://127.0.0.1:6714/117#k2/123/WRITE", 200, &tb, 0, 10, 5);
    w3 = ibp_write_gop(ic, "ibp://127.0.0.1:6714/117#k2/123/WRITE", 300, &tb, 0, 10, 5);
    queue_and_send(w2, w3, ns);
    snprintf(got, sizeof(got), "%.60s", sent);
    check("2 writes on a cap are still sent as 1 vector write", strstr(sent, " 2 200 10 300 10 ") != NULL, got);
    gop_free(w2, OP_DESTROY);
    gop_free(w3, OP_DESTROY);

    ic->coalesce_enable = save;
}

static void hostport()
{
    char hp[256];
    char *c2;
    ibp_connect_context_t cc;

    printf("hostports from bad hosts\n");
    memset(&cc, 0, sizeof(cc));
    cc.type = NS_TYPE_SOCK;
    set_hostport(hp, sizeof(hp), "depot1", 6714, &cc);
    check("a good host is kept", strcmp(hp, "depot1|6714|1|0") == 0, hp);
    set_hostport(hp, sizeof(hp), "a|99", 6714, &cc);
    check("a host with the separator is flagged", strncmp(hp, "ERROR_WITH_HOSTNAME-a|6714|", 27) == 0, hp);
    set_hostport(hp, sizeof(hp), "", 6714, &cc);
    check("an empty host is flagged", strncmp(hp, "ERROR_WITH_HOSTNAME-|6714|", 26) == 0, hp);
    set_hostport(hp, sizeof(hp), "bad\001x", 6714, &cc);
    check("a non-printable host is flagged", strncmp(hp, "ERROR_WITH_HOSTNAME-bad|6714|", 29) == 0, hp);
    c2 = change_hostport_cc("|-1|1|0", &cc);
    check("changing an empty host's hostport keeps it flagged", strncmp(c2, "ERROR_WITH_HOSTNAME", 19) == 0, c2);
    tbx_free(c2);
    c2 = change_hostport_cc("depot1|6714|1|0", &cc);
    check("changing a good one keeps the host and port", strncmp(c2, "depot1|6714|", 12) == 0, c2);
    tbx_free(c2);
}

//** Returns 1 if the log has "SECRET" in it
static int log_has_key(const char *lf)
{
    char line[4096];
    int saw = 0;
    FILE *fd = fopen(lf, "r");

    while (fd && fgets(line, sizeof(line), fd)) {
        if (strstr(line, "SECRET")) saw = 1;
    }
    if (fd) fclose(fd);
    return(saw);
}

static void replies(ibp_context_t *ic, tbx_ns_t *ns, const char *log_dir)
{
    gop_op_generic_t *gop;
    gop_op_status_t st;
    ibp_depot_t depot;
    ibp_ridlist_t *rl;
    ibp_capstatus_t probe;
    tbx_tbuf_t tb;
    char got[512], lf[512], cbuf[64], data[64];
    int n_fail, res[2], cst, css, saw;
    ibp_off_t bs, nb, ncb, big = 3LL*1024*1024*1024;
    ibp_cap_t *caps[2] = { "ibp://depot1:6714/117#a/1/MANAGE", "ibp://depot1:6714/117#b/1/MANAGE" };

    printf("replies\n");
    memset(&depot, 0, sizeof(depot));
    snprintf(depot.host, sizeof(depot.host), "depot1");
    depot.port = 6714;
    depot.rid = ibp_str2rid("117");

    rl = ibp_ridlist_create();
    gop = ibp_query_resources_gop(ic, &depot, rl, 5);
    feed("-22", NULL); st = query_res_recv(gop, ns);
    snprintf(got, sizeof(got), "op_status=%d error_code=%d", st.op_status, st.error_code);
    check("a RID list error reply fails", (st.op_status == OP_STATE_FAILURE) && (st.error_code == -22), got);
    gop_free(gop, OP_DESTROY);
    ibp_ridlist_destroy(rl);
    rl = ibp_ridlist_create();
    gop = ibp_query_resources_gop(ic, &depot, rl, 5);
    feed("1 117 200", NULL); st = query_res_recv(gop, ns);
    snprintf(got, sizeof(got), "op_status=%d n_rids=%d", st.op_status, ibp_ridlist_size_get(rl));
    check("and a good one lists the RIDs", (st.op_status == OP_STATE_SUCCESS) && (ibp_ridlist_size_get(rl) == 2), got);
    gop_free(gop, OP_DESTROY);
    ibp_ridlist_destroy(rl);

    //** A results array of 2 for 2 caps.  ASan stops it if 5 failures are written
    gop = ibp_rid_bulk_warm_gop(ic, &depot, 60, 2, caps, &n_fail, res, 5);
    feed("1 5 0 1 2 3 4", NULL); st = rid_bulk_warm_recv(gop, ns);
    snprintf(got, sizeof(got), "op_status=%d n_fail=%d", st.op_status, n_fail);
    check("bulk warm with more failures than caps fails", (st.op_status == OP_STATE_FAILURE) && (n_fail <= 2), got);
    gop_free(gop, OP_DESTROY);
    gop = ibp_rid_bulk_warm_gop(ic, &depot, 60, 2, caps, &n_fail, res, 5);
    feed("1 2 1", NULL); st = rid_bulk_warm_recv(gop, ns);
    snprintf(got, sizeof(got), "op_status=%d n_fail=%d", st.op_status, n_fail);
    check("bulk warm missing a failed index fails", st.op_status == OP_STATE_FAILURE, got);
    gop_free(gop, OP_DESTROY);
    gop = ibp_rid_bulk_warm_gop(ic, &depot, 60, 2, caps, &n_fail, res, 5);
    feed("1 1 7", NULL); st = rid_bulk_warm_recv(gop, ns);
    snprintf(got, sizeof(got), "op_status=%d n_fail=%d", st.op_status, n_fail);
    check("bulk warm with an index past the caps fails", st.op_status == OP_STATE_FAILURE, got);
    gop_free(gop, OP_DESTROY);
    gop = ibp_rid_bulk_warm_gop(ic, &depot, 60, 2, caps, &n_fail, res, 5);
    feed("1 1 1", NULL); st = rid_bulk_warm_recv(gop, ns);
    snprintf(got, sizeof(got), "op_status=%d n_fail=%d res[0]=%d", st.op_status, n_fail, res[0]);
    check("and 1 good failed index is kept", (st.op_status == OP_STATE_SUCCESS) && (n_fail == 1) && (res[0] == 1), got);
    gop_free(gop, OP_DESTROY);

    gop = ibp_alloc_chksum_get_gop(ic, rcap, 0, &cst, &css, &bs, &nb, &ncb, cbuf, sizeof(cbuf), 5);
    feed("1 1 16 65536 1 -5", NULL); st = get_chksum_recv(gop, ns);
    snprintf(got, sizeof(got), "op_status=%d", st.op_status);
    check("a checksum reply with a negative size fails, not retries", st.op_status == OP_STATE_FAILURE, got);
    gop_free(gop, OP_DESTROY);

    gop = ibp_probe_gop(ic, rcap, &probe, 5);
    feed("1", NULL); st = probe_recv(gop, ns);
    snprintf(got, sizeof(got), "op_status=%d", st.op_status);
    check("an OK probe reply without its fields fails", st.op_status == OP_STATE_FAILURE, got);
    gop_free(gop, OP_DESTROY);
    gop = ibp_probe_gop(ic, rcap, &probe, 5);
    feed("1 1 1 100 4096 600 2 1", NULL); st = probe_recv(gop, ns);
    snprintf(got, sizeof(got), "op_status=%d size=" I64T " max=" I64T, st.op_status, probe.currentSize, probe.maxSize);
    check("and a whole one works", (st.op_status == OP_STATE_SUCCESS) && (probe.currentSize == 100) && (probe.maxSize == 4096), got);
    gop_free(gop, OP_DESTROY);

    //** The block is never read, only counted
    tbx_tbuf_single(&tb, big, (char *)0x1000);
    gop = ibp_write_gop(ic, wcap, 0, &tb, 0, big, 30);
    cap_nodata = 1; cap_wcalls = cap_wbytes = 0;
    st = gop_write_block(ns, gop, &tb, 0, big);
    cap_nodata = 0;
    snprintf(got, sizeof(got), "op_status=%d calls=" I64T " bytes=" I64T, st.op_status, cap_wcalls, cap_wbytes);
    check("a 3 GiB write block sends it all, in pieces", (st.op_status == OP_STATE_SUCCESS) && (cap_wbytes == big) && (cap_wcalls >= 3), got);
    gop_free(gop, OP_DESTROY);

    //** Failures logged at levels 0 and 1, and every command at 5
    snprintf(lf, sizeof(lf), "%s/ibp_unit_replies.%d", log_dir, getpid());
    tbx_log_open(lf, 0);
    tbx_set_log_level(20);
    gop = ibp_copy_gop(ic, IBP_PUSH, NS_TYPE_SOCK, NULL, "ibp://depot1:6714/117#SRCSECRET/1/READ", "ibp://depot1:6714/117#DSTSECRET/1/WRITE", 0, 0, 10, 5, 5, 5);
    pushpull_command(gop, ns);
    feed("-5 0", NULL); copy_recv(gop, ns);
    gop_free(gop, OP_DESTROY);
    memset(data, 'x', sizeof(data));
    tbx_tbuf_single(&tb, sizeof(data), data);
    gop = ibp_write_gop(ic, "ibp://depot1:6714/117#WSECRET/1/WRITE", 0, &tb, 0, 10, 5);
    feed("1", "-5 0"); write_recv(gop, ns);
    gop_free(gop, OP_DESTROY);
    tbx_log_flush();
    tbx_set_log_level(-1);
    saw = log_has_key(lf);
    check("failed copies and writes, and commands, don't log keys", !saw, saw ? "a key was logged" : "no keys");
    unlink(lf);
}

static void config()
{
    ibp_context_t *ic;
    tbx_inip_file_t *kf, *kf2;
    tbx_ns_t *ns;
    struct sockaddr_in sa;
    socklen_t slen = sizeof(sa);
    size_t h0, h1;
    ibp_connect_context_t cc;
    char got[256], *pg;
    int k, lfd, err;

    printf("config\n");
    ic = ibp_context_create();
    check("a new context's section is ibp", (ic->section != NULL) && (strcmp(ic->section, "ibp") == 0), ic->section ? ic->section : "(null)");

    kf = tbx_inip_string_read("[ibp]\nrr_size = 2\n[ibp_connect]\ndefault = socket\nibp_load = phoebus\nibp_write = ssl1\n", 1);
    ibp_config_load(ic, kf, "ibp");
    snprintf(got, sizeof(got), "ibp_load=%d ibp_write=%d socket=%d", ic->cc[IBP_LOAD].type, ic->cc[IBP_WRITE].type, NS_TYPE_SOCK);
    check("connect types other than socket are refused", (ic->cc[IBP_LOAD].type == NS_TYPE_SOCK) && (ic->cc[IBP_WRITE].type == NS_TYPE_SOCK), got);

    kf2 = tbx_inip_string_read("[ibp]\ntcpsize = 262144\n", 1);
    ibp_config_load(ic, kf2, "ibp");
    tbx_inip_destroy(kf2);
    snprintf(got, sizeof(got), "load=%d write=%d status=%d", ic->cc[IBP_LOAD].tcpsize, ic->cc[IBP_WRITE].tcpsize, ic->cc[IBP_STATUS].tcpsize);
    check("tcpsize in the config reaches the connect settings", (ic->cc[IBP_LOAD].tcpsize == 262144) && (ic->cc[IBP_WRITE].tcpsize == 262144) && (ic->cc[IBP_STATUS].tcpsize == 262144), got);
    ibp_tcpsize_set(ic, 131072);
    snprintf(got, sizeof(got), "load=%d write=%d get=%d", ic->cc[IBP_LOAD].tcpsize, ic->cc[IBP_WRITE].tcpsize, ibp_context_tcpsize_get(ic));
    check("and so does ibp_tcpsize_set()", (ic->cc[IBP_LOAD].tcpsize == 131072) && (ic->cc[IBP_WRITE].tcpsize == 131072) && (ibp_context_tcpsize_get(ic) == 131072), got);

    //** A dump read back keeps the settings and has the connect types where they're loaded from
    {
        char *dump = NULL, *ctype;
        size_t dlen = 0;
        FILE *mfd = open_memstream(&dump, &dlen);
        int64_t tsize;

        ibp_print_running_config(ic, mfd, 1);
        fclose(mfd);
        kf2 = tbx_inip_string_read(dump, 1);
        ctype = (kf2) ? tbx_inip_get_string(kf2, "ibp_connect", "ibp_load", NULL) : NULL;
        tsize = (kf2) ? tbx_inip_get_integer(kf2, "ibp", "tcpsize", -1) : -1;
        snprintf(got, sizeof(got), "[ibp_connect] ibp_load=%s [ibp] tcpsize=" I64T, (ctype) ? ctype : "(missing)", tsize);
        check("the config dump puts the connect types under [ibp_connect]", (ctype != NULL) && (strcmp(ctype, "socket") == 0) && (tsize == 131072), got);
        if (ctype) tbx_free(ctype);
        if (kf2) tbx_inip_destroy(kf2);
        free(dump);
    }

    //** Each load used to keep its connect types and the old section name
    ibp_config_load(ic, kf, "ibp");
    h0 = heap_used();
    for (k=0; k<200; k++) ibp_config_load(ic, kf, "ibp");
    h1 = heap_used();
    snprintf(got, sizeof(got), "%ld bytes more after 200 loads", (long)h1 - (long)h0);
    check("config loads don't keep memory", (long)h1 - (long)h0 < 2000, got);
    tbx_inip_destroy(kf);

    //** The host is on a read only page so any write to it stops the test
    lfd = socket(AF_INET, SOCK_STREAM, 0);
    memset(&sa, 0, sizeof(sa));
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    bind(lfd, (struct sockaddr *)&sa, sizeof(sa));
    listen(lfd, 4);
    getsockname(lfd, (struct sockaddr *)&sa, &slen);
    pg = mmap(NULL, 4096, PROT_READ|PROT_WRITE, MAP_PRIVATE|MAP_ANONYMOUS, -1, 0);
    snprintf(pg, 4096, "127.0.0.1#117");
    mprotect(pg, 4096, PROT_READ);
    ns = tbx_ns_new();
    memset(&cc, 0, sizeof(cc));
    cc.type = NS_TYPE_SOCK;
    err = _ibp_connect(ns, &cc, pg, ntohs(sa.sin_port), apr_time_from_sec(5));
    snprintf(got, sizeof(got), "err=%d host=%s", err, pg);
    check("a RID mode connect works without changing the shared host", (err == 0) && (strcmp(pg, "127.0.0.1#117") == 0), got);
    tbx_ns_destroy(ns);
    munmap(pg, 4096);
    close(lfd);

    ibp_context_destroy(ic);
}

static void cap(ibp_context_t *ic, const char *log_dir)
{
    char host[MAX_HOST_SIZE], key[MAX_KEY_SIZE], typekey[MAX_KEY_SIZE], rid[MAX_HOST_SIZE], got[256], hs[64];
    char lf[512], line[4096];
    int port, k, bad, saw_key, saw_host, smode = ic->connection_mode, srr = ic->rr_size;
    ibp_rid_t r = ibp_str2rid("117");
    tbx_inip_file_t *kf;
    FILE *fd;

    printf("parse_cap\n");
    parse_cap(ic, "ibp://depot1:6714/117#key/1/READ", host, &port, key, typekey, rid);
    snprintf(got, sizeof(got), "host=%s port=%d rid=%s key=%s typekey=%s", host, port, rid, key, typekey);
    check("a normal cap", (strcmp(host, "depot1") == 0) && (port == 6714) && (strcmp(rid, "117") == 0) && (strcmp(key, "117#key") == 0) && (strcmp(typekey, "1") == 0), got);
    k = parse_cap(ic, "ibp://depot1:abc/117#k/t/READ", host, &port, key, typekey, rid);
    snprintf(got, sizeof(got), "ret=%d port=%d", k, port);
    check("a port that isn't a number fails with port -1", (k == 1) && (port == -1), got);
    k = parse_cap(ic, "ibp://depot1:70000/117#k/t/READ", host, &port, key, typekey, rid);
    snprintf(got, sizeof(got), "ret=%d port=%d", k, port);
    check("a port past 65535 fails", k == 1, got);
    k = parse_cap(ic, "ibp://depot1:6714/117#k/t/READ", host, &port, key, typekey, rid);
    snprintf(got, sizeof(got), "ret=%d port=%d", k, port);
    check("a good cap succeeds", (k == 0) && (port == 6714), got);
    k = parse_cap(ic, "ibp://depot1:6714abc/117#k/t/READ", host, &port, key, typekey, rid);
    snprintf(got, sizeof(got), "ret=%d port=%d", k, port);
    check("a port with junk after it fails", (k == 1) && (port == -1), got);
    k = parse_cap(ic, "ibp://depot1:4294973010/117#k/t/READ", host, &port, key, typekey, rid);
    snprintf(got, sizeof(got), "ret=%d port=%d", k, port);
    check("a port that wraps to 6714 as an int fails", (k == 1) && (port == -1), got);
    parse_cap(ic, "ibp://depot1:6714/NOHASHSECRET/t/READ", host, &port, key, typekey, rid);
    snprintf(got, sizeof(got), "rid=%s", rid);
    check("a key without a # has no RID", rid[0] == '\0', got);
    ic->connection_mode = IBP_CMODE_RID;
    parse_cap(ic, "ibp://depot1:6714/NOHASHSECRET/t/READ", host, &port, key, typekey, rid);
    ic->connection_mode = smode;
    check("and in RID mode its key isn't added to the host", strcmp(host, "depot1") == 0, host);
    parse_cap(ic, "ibp:/depot1:6714/117#k/t/READ", host, &port, key, typekey, rid);
    snprintf(got, sizeof(got), "host=%s port=%d", host, port);
    check("a cap with 1 slash after ibp: keeps the host's 1st character", strcmp(host, "depot1") == 0, got);
    parse_cap(ic, "ibp://depot1/117#SECRET", host, &port, key, typekey, rid);
    snprintf(got, sizeof(got), "host=%s", host);
    check("a cap without a port doesn't put its key in the host", strcmp(host, "depot1") == 0, got);

    ic->connection_mode = IBP_CMODE_RID;
    parse_cap(ic, "ibp://depot1:6714/117#key/1/READ", host, &port, key, typekey, rid);
    check("RID mode adds #117", strcmp(host, "depot1#117") == 0, host);
    ibppc_form_host(ic, hs, sizeof(hs), "depot1", r);
    check("and so does ibppc_form_host()", strcmp(hs, "depot1#117") == 0, hs);

    ic->connection_mode = IBP_CMODE_ROUND_ROBIN;
    ic->rr_size = 4;
    ic->rr_count = 2147483645;   //** The counter wraps
    bad = 0; got[0] = '\0';
    for (k=0; k<6; k++) {
        parse_cap(ic, "ibp://depot1:6714/117#k/t/READ", host, &port, key, typekey, rid);
        if ((strncmp(host, "depot1#", 7) != 0) || (!isdigit(host[7])) || (atoi(host+7) >= 4)) bad++;
        ibppc_form_host(ic, hs, sizeof(hs), "depot1", r);
        if ((strncmp(hs, "depot1#", 7) != 0) || (!isdigit(hs[7])) || (atoi(hs+7) >= 4)) bad++;
        strncat(got, host+6, sizeof(got)-strlen(got)-1);
        strncat(got, hs+6, sizeof(got)-strlen(got)-1);
    }
    check("round robin suffixes stay in 0..rr_size-1 when the counter wraps", bad == 0, got);
    ic->connection_mode = smode;

    kf = tbx_inip_string_read("[ibp]\nrr_size = 0\n", 1);
    ibp_config_load(ic, kf, "ibp");
    snprintf(got, sizeof(got), "rr_size=%d", ic->rr_size);
    check("rr_size=0 in the config becomes 1", ic->rr_size == 1, got);
    tbx_inip_destroy(kf);
    kf = tbx_inip_string_read("[ibp]\nrr_size = 3\n", 1);
    ibp_config_load(ic, kf, "ibp");
    snprintf(got, sizeof(got), "rr_size=%d", ic->rr_size);
    check("rr_size=3 is kept", ic->rr_size == 3, got);
    tbx_inip_destroy(kf);
    ic->rr_size = srr;

    snprintf(lf, sizeof(lf), "%s/ibp_unit_log.%d", log_dir, getpid());
    tbx_log_open(lf, 0);
    tbx_set_log_level(20);
    parse_cap(ic, "ibp://depot1:6714/117#SECRETKEY/SECRETTYPE/READ", host, &port, key, typekey, rid);
    parse_cap(ic, "ibp://depot1/117#BADSECRET", host, &port, key, typekey, rid);
    ic->connection_mode = IBP_CMODE_RID;
    parse_cap(ic, "ibp://depot1:6714/NOHASHSECRET/t/READ", host, &port, key, typekey, rid);
    ic->connection_mode = smode;
    tbx_log_flush();
    tbx_set_log_level(-1);
    saw_key = saw_host = 0;
    fd = fopen(lf, "r");
    while (fd && fgets(line, sizeof(line), fd)) {
        if (strstr(line, "parse_cap")) {
            if (strstr(line, "SECRET")) saw_key = 1;
            if (strstr(line, "depot1")) saw_host = 1;
        }
    }
    if (fd) fclose(fd);
    check("parse_cap() doesn't log the keys", !saw_key, saw_key ? "a key was logged" : "no keys");
    check("but does log the host", saw_host, saw_host ? "host logged" : "no host");
    unlink(lf);
}

//** ibp_cap2depot() and ibp_cap_getstatus() from types.c

static void types()
{
    ibp_depot_t d;
    ibp_capstatus_t cs;
    ibp_attributes_t a;
    ibp_off_t csize, msize;
    int rc, wc;
    char rb[RID_LEN], got[512];

    printf("== types\n");
    memset(&d, 0, sizeof(d));
    ibp_cap2depot("ibp://depot1:6714/117#SECRETKEY/SECRETTYPE/READ", &d);
    snprintf(got, sizeof(got), "host=%s port=%d rid=%s", d.host, d.port, ibp_rid2str(d.rid, rb));
    check("ibp_cap2depot() gets the host, port and RID", (strcmp(d.host, "depot1") == 0) && (d.port == 6714) && (strcmp(rb, "117") == 0), got);

    memset(&d, 0, sizeof(d));
    ibp_cap2depot("ibp://depot1/117#SECRETKEY/SECRETTYPE/READ", &d);
    snprintf(got, sizeof(got), "host=%s port=%d", d.host, d.port);
    check("a cap without a port leaves the keys out of the host", (strcmp(d.host, "depot1") == 0) && (d.port == -1), got);

    memset(&d, 0, sizeof(d));
    ibp_cap2depot("ibp://depot1:6714/NOHASHSECRET/SECRETTYPE/READ", &d);
    snprintf(got, sizeof(got), "rid=%s", ibp_rid2str(d.rid, rb));
    check("a key without a # gives the empty RID", (strstr(rb, "SECRET") == NULL) && ibp_rid_is_empty(d.rid), got);

    memset(&cs, 0, sizeof(cs));
    cs.currentSize = 3LL*1024*1024*1024;
    cs.maxSize = 5LL*1024*1024*1024;
    ibp_cap_getstatus(&cs, &rc, &wc, &csize, &msize, &a);
    snprintf(got, sizeof(got), "current=" I64T " max=" I64T, csize, msize);
    check("ibp_cap_getstatus() returns sizes over 2GiB", (csize == 3LL*1024*1024*1024) && (msize == 5LL*1024*1024*1024), got);

    memset(&d, 0, sizeof(d));
    ibp_cap2depot("garbage", &d);
    snprintf(got, sizeof(got), "host=%s port=%d", d.host, d.port);
    check("a cap that's missing everything has no host or port", (d.host[0] == '\0') && (d.port == -1), got);
}

int main(int argc, char **argv)
{
    ibp_context_t *ic;
    tbx_ns_t *ns;
    tbx_ns_chksum_t ncs;
    tbx_chksum_t cs;

    apr_initialize();
    gop_init_opque_system();
    tbx_random_startup();
    ic = ibp_context_create();
    ns = tbx_ns_new();
    tbx_chksum_set(&cs, CHKSUM_MD5);
    ibp_tbx_chksum_set(&ncs, &cs, 0);

    copy(ic, ns, &ncs);
    ops(ic, ns);
    append(ic, ns);
    hostport();
    replies(ic, ns, (argc > 1) ? argv[1] : ".");
    config();
    cap(ic, (argc > 1) ? argv[1] : ".");
    types();

    tbx_ns_destroy(ns);
    ibp_context_destroy(ic);
    printf("RESULT: %s (%d wrong of %d)\n", nwrong ? "FAIL" : "PASS", nwrong, nchk);
    return(nwrong ? 1 : 0);
}
