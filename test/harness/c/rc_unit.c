//** The remote object service client (src/lio/os/remote_client.c) with no server.  It's included here and the messages
//** it makes are captured instead of sent, so the checks can look at them and feed its reply handlers made up replies.
//** usage: rc_unit [check ...]      With no checks it runs them all
//**   fsck      fsck_object's ftype, resolution and timeout are sent after it returns, so they can't be on its stack.  Run
//**             with ASAN_OPTIONS=detect_stack_use_after_return=1 to catch it reading its old stack
//**   badcreds  A -ENOKEY reply to an attribute set, copy, symlink or move, or a user lock.  Their reply handlers are given
//**             the op, not the object service, and have to log to the service's notify handle
//**   abort     The regex remove and regex set aborts send the op's own ID
//**   negsize   Attribute sets and creates with negative sizes (removes), which don't send a value
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stddef.h>
#include <gop/gop.h>
#include <gop/mq.h>
#include <tbx/random.h>

static mq_msg_t *cap_msg;
static void *cap_arg;
static gop_op_status_t (*cap_fn)(void *arg, int id);
static void (*cap_af)(void *arg);

//** Frees what the last message captured left, as sending it would have
static void cap_release()
{
    if (cap_msg) gop_mq_msg_destroy(cap_msg);
    if (cap_af && cap_arg) cap_af(cap_arg);
    cap_msg = NULL; cap_arg = NULL; cap_af = NULL;
}

//** Takes the message instead of sending it.  The handle returned is a dummy op
static gop_op_generic_t *cap_op_new(gop_mq_context_t *ctx, mq_msg_t *msg, gop_op_status_t (*fn)(void *, int), void *arg, void (*af)(void *), int dt)
{
    cap_release();
    cap_msg = msg; cap_arg = arg; cap_fn = fn; cap_af = af;
    return(gop_dummy(gop_success_status));
}
#define gop_mq_op_new cap_op_new
#include "os/remote_client.c"
#undef gop_mq_op_new

//** liblio keeps these to itself.  remote_client.c needs them to link, but the checks only call notify_printf()
static tbx_notify_t *notify_seen;
static int notify_calls;
void notify_printf(tbx_notify_t *nlog, int do_lock, lio_creds_t *creds, const char *fmt, ...) { notify_seen = nlog; notify_calls++; }
int os_regex_table_pack(lio_os_regex_table_t *regex, unsigned char *buffer, int bufsize) { return(0); }
lio_object_service_fn_t *object_service_remote_server_create(lio_service_manager_t *ess, tbx_inip_file_t *fd, char *section) { return(NULL); }

static int nwrong = 0, nchecks = 0;
static lio_object_service_fn_t os;
static lio_osrc_priv_t osrc;
static lio_creds_t cr;
static char cred_handle[] = "cred";
static int notify_sentinel;

static void check(const char *what, int ok, const char *detail)
{
    nchecks++;
    if (!ok) { nwrong++; printf("WRONG: %s: %s\n", what, detail); }
}

static void *get_handle(lio_creds_t *c, int *len) { *len = 4; return(cred_handle); }

//** Overwrites the stack where the function that just returned had its locals
static int clobber(int n) { volatile unsigned char b[256]; int i; for (i=0; i<256; i++) b[i] = 0xEE; return((n > 0) ? clobber(n-1) + b[n] : b[0]); }

//** The last data frame of the captured message, the one before the empty frame that ends it
static int last_frame(unsigned char **data)
{
    gop_mq_frame_t *f;
    unsigned char *d, *last = NULL;
    int len, last_len = -1;

    for (f = gop_mq_msg_first(cap_msg); f != NULL; f = gop_mq_msg_next(cap_msg)) {
        gop_mq_get_frame(f, (void **)&d, &len);
        if (len > 0) { last = d; last_len = len; }
    }
    *data = last;
    return(last_len);
}

static void t_fsck()
{
    unsigned char want[32], *data;
    gop_op_generic_t *gop;
    int n, len;

    gop = osrc_fsck_object(&os, &cr, "/x", 1, 4);
    clobber(20);
    n = tbx_zigzag_encode(1, want); n += tbx_zigzag_encode(4, &want[n]); n += tbx_zigzag_encode(osrc.timeout, &want[n]);
    len = last_frame(&data);
    check("fsck: ftype, resolution and timeout", (len == n) && (memcmp(data, want, n) == 0), "the frame doesn't hold what was asked for");
    gop_free(gop, OP_DESTROY);
}

//** Feeds the captured reply handler a -ENOKEY reply
static void badcreds_reply(const char *what)
{
    gop_mq_task_t task;
    mq_msg_t *m;
    unsigned char st[32], *sp;
    gop_op_status_t status;
    int k;
    char detail[256];

    m = gop_mq_msg_new();
    gop_mq_msg_append_mem(m, NULL, 0, MQF_MSG_KEEP_DATA);   //** The header the handler drops
    gop_mq_msg_append_mem(m, "v", 1, MQF_MSG_KEEP_DATA);
    gop_mq_msg_append_mem(m, "c", 1, MQF_MSG_KEEP_DATA);
    gop_mq_msg_append_mem(m, "x", 1, MQF_MSG_KEEP_DATA);
    k = tbx_zigzag_encode(OP_STATE_FAILURE, st); k += tbx_zigzag_encode(-ENOKEY, &(st[k]));
    tbx_type_malloc(sp, unsigned char, k); memcpy(sp, st, k);
    gop_mq_msg_append_mem(m, sp, k, MQF_MSG_AUTO_FREE);
    memset(&task, 0, sizeof(task)); task.response = m; task.arg = cap_arg;
    notify_seen = NULL; notify_calls = 0;
    status = cap_fn(&task, 0);
    snprintf(detail, sizeof(detail), "status=%d %d notify calls=%d handle=%s", status.op_status, status.error_code, notify_calls, (notify_seen == (tbx_notify_t *)&notify_sentinel) ? "the service's" : "WRONG");
    check(what, (status.op_status == OP_STATE_FAILURE) && (status.error_code == -ENOKEY) && (notify_calls == 1) && (notify_seen == (tbx_notify_t *)&notify_sentinel), detail);
    gop_mq_msg_destroy(m);
}

static void t_badcreds()
{
    osrc_object_fd_t fd;
    char handle[sizeof(intptr_t)] = { 0 };
    char *k[1] = { "user.k" }, *k2[1] = { "user.k2" }, *sp[1] = { "/src" };
    void *v[1] = { "v" };
    int vs[1] = { 1 };
    gop_op_generic_t *gop;

    fd.os = &os; fd.data = handle; fd.size = sizeof(handle);

    gop = osrc_set_multiple_attrs(&os, &cr, &fd, k, v, vs, 1); badcreds_reply("badcreds: set"); gop_free(gop, OP_DESTROY);
    gop = osrc_copy_multiple_attrs(&os, &cr, &fd, k, &fd, k2, 1); badcreds_reply("badcreds: copy"); gop_free(gop, OP_DESTROY);
    gop = osrc_symlink_multiple_attrs(&os, &cr, sp, k, &fd, k2, 1); badcreds_reply("badcreds: symlink"); gop_free(gop, OP_DESTROY);
    gop = osrc_move_multiple_attrs(&os, &cr, &fd, k, k2, 1); badcreds_reply("badcreds: move"); gop_free(gop, OP_DESTROY);
    gop = osrc_lock_user_object(&os, &fd, 1, 1); badcreds_reply("badcreds: user lock"); gop_free(gop, OP_DESTROY);
}

static void t_abort()
{
    osrc_remove_regex_t *rop;
    osrc_set_regex_t *sop;
    gop_op_generic_t *g, *ag;
    unsigned char *data;
    char *k[1] = { "user.k" };
    void *v[1] = { "v" };
    int vs[1] = { 1 }, len;

    g = osrc_remove_regex_object(&os, &cr, NULL, NULL, 0, 0);
    rop = gop_get_private(g);
    check("abort: the regex remove keeps its op for the abort", rop != NULL, "no private data");
    if (rop) {
        ag = osrc_abort_remove_regex_object(&os, g);
        clobber(20);
        len = last_frame(&data);
        check("abort: regex remove's ID", (len == 1 + (int)sizeof(rop->my_id)) && (memcmp(data + 1, &(rop->my_id), sizeof(rop->my_id)) == 0), "the abort doesn't send the remove's ID");
        gop_free(ag, OP_DESTROY);
    }
    gop_free(g, OP_DESTROY);

    g = osrc_regex_object_set_multiple_attrs(&os, &cr, NULL, NULL, NULL, 0, 0, k, v, vs, 1);
    sop = gop_get_private(g);
    ag = osrc_abort_regex_object_set_multiple_attrs(&os, g);
    clobber(20);
    len = last_frame(&data);
    check("abort: regex set's ID", (len == 1 + (int)sizeof(sop->my_id)) && (memcmp(data + 1, &(sop->my_id), sizeof(sop->my_id)) == 0), "the abort doesn't send the set's ID");
    gop_free(ag, OP_DESTROY);
    gop_free(g, OP_DESTROY);
}

//** Decodes the attribute frame's 1st attribute: count, key length, key, value length
static int attr_frame_ok(unsigned char *d, int len, int skip, const char *key, int vsize)
{
    int64_t n, klen, vlen;
    int pos = 0, i;

    for (i=0; i<skip; i++) pos += tbx_zigzag_decode(d + pos, len - pos, &n);   //** The timeout
    pos += tbx_zigzag_decode(d + pos, len - pos, &n);
    if (n != 1) return(0);
    pos += tbx_zigzag_decode(d + pos, len - pos, &klen);
    if ((klen != (int64_t)strlen(key)) || (memcmp(d + pos, key, klen) != 0)) return(0);
    pos += klen;
    pos += tbx_zigzag_decode(d + pos, len - pos, &vlen);
    return((vlen == vsize) && (pos == len));
}

static void t_negsize()
{
    char *k[1] = { "user.k" }, what[128];
    void *v[1] = { NULL };
    int vs[1], sizes[] = { -1, -14, -100, -2000000000 }, i, len;
    unsigned char *data;
    gop_op_generic_t *gop;

    for (i=0; i<4; i++) {
        vs[0] = sizes[i];
        gop = osrc_set_multiple_attrs_immediate(&os, &cr, "/x", k, v, vs, 1);
        len = last_frame(&data);
        snprintf(what, sizeof(what), "negsize: set with v_size=%d", sizes[i]);
        check(what, attr_frame_ok(data, len, 1, "user.k", sizes[i]), "the attribute frame is wrong");
        gop_free(gop, OP_DESTROY);

        gop = osrc_create_object_with_attrs(&os, &cr, "/x", OS_OBJECT_FILE_FLAG, NULL, k, v, vs, 1);
        len = last_frame(&data);
        snprintf(what, sizeof(what), "negsize: create with v_size=%d", sizes[i]);
        check(what, attr_frame_ok(data, len, 0, "user.k", sizes[i]), "the attribute frame is wrong");
        gop_free(gop, OP_DESTROY);
    }
}

int main(int argc, char **argv)
{
    int i, all = (argc < 2);

    setvbuf(stdout, NULL, _IOLBF, 0);
    apr_initialize();
    gop_init_opque_system();

    memset(&cr, 0, sizeof(cr)); cr.get_handle = get_handle;
    memset(&os, 0, sizeof(os)); memset(&osrc, 0, sizeof(osrc));
    os.priv = &osrc;
    os.print_running_config = osrc_print_running_config;   //** What a real service has where the replies used to look
    osrc.timeout = 60;
    osrc.remote_host = gop_mq_msg_new();
    osrc.host_id = "rc_unit:1"; osrc.host_id_len = strlen(osrc.host_id) + 1;
    osrc.notify = (tbx_notify_t *)&notify_sentinel;   //** notify_printf() above only records which handle it got
    osrc.tpc = gop_tp_context_create("rc_unit", 1, 4, 1);

#define RUN(name, fn) do { int r = all; for (i=1; i<argc; i++) if (strcmp(argv[i], name) == 0) r = 1; if (r) fn(); } while (0)
    RUN("fsck", t_fsck);
    RUN("badcreds", t_badcreds);
    RUN("abort", t_abort);
    RUN("negsize", t_negsize);

    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchecks);
    cap_release();
    gop_mq_msg_destroy(osrc.remote_host);
    gop_tp_context_destroy(osrc.tpc);
    gop_shutdown();
    tbx_random_shutdown();   //** The message IDs started it
    return(nwrong ? 1 : 0);
}
