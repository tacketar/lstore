//** The remote object service server (src/lio/os/remote_server.c) with no network.  It's included here, requests are
//** built by hand the way the client sends them, and replies and stream writes are captured.  The child object
//** service is a stub whose regex ops run until they're aborted.
//** usage: rs_unit [check ...]      With no checks it runs them all
//**   rmhb       A regex remove whose client stops heartbeating is aborted
//**   rmabort    The client's regex remove abort finds the op, aborts it and the reply goes back to the abort's ID
//**   setabort   The same for a regex attribute set
//**   attriter   An attribute listing on a handle the server doesn't know fails without using the child
//**   openabort  An open abort arriving just as the open finishes.  ASan reports a freed gop if it's used
//**   lockabort  The same for a user lock
//**   lockparse  A lock whose mode doesn't parse still releases the open file
//**   attrpos    An attribute listing with a positive size still has the values allocated
//**   abortkind  An open abort naming a pending lock, or a lock abort naming a pending open, leaves it alone
//**   config     ongoing_interval and active_size below 1 fall back to the defaults with a warning
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <gop/gop.h>
#include <gop/mq.h>
#include <gop/mq_stream.h>
#include <gop/mq_ongoing.h>
#include <tbx/varint.h>
#include <tbx/type_malloc.h>
#include <lio/os.h>

//** What the server sends
static mq_msg_t *cap_reply;
static int cap_submit(gop_mq_portal_t *p, gop_mq_task_t *t) { if (cap_reply) gop_mq_msg_destroy(cap_reply); cap_reply = (mq_msg_t *)t; return(0); }
#define gop_mq_submit cap_submit
#define gop_mq_task_new(c, m, a, b, t) ((gop_mq_task_t *)(m))

static unsigned char cap_stream[4096]; static int cap_stream_len; static gop_mq_frame_t *cap_stream_fid;
static gop_mq_stream_t *cap_stream_create(gop_mq_context_t *mqc, gop_mq_portal_t *p, gop_mq_ongoing_t *on, char t, int ms, int to, mq_msg_t *a, gop_mq_frame_t *fid, gop_mq_frame_t *hid, int ongoing)
{ cap_stream_len = 0; cap_stream_fid = fid; return((gop_mq_stream_t *)cap_stream); }
static int cap_stream_write(gop_mq_stream_t *s, void *d, int n) { if (cap_stream_len + n <= (int)sizeof(cap_stream)) { memcpy(cap_stream + cap_stream_len, d, n); cap_stream_len += n; } return(0); }
static void cap_stream_destroy(gop_mq_stream_t *s) { }
#define gop_mq_stream_write_create cap_stream_create
#define gop_mq_stream_write cap_stream_write
#define gop_mq_stream_destroy cap_stream_destroy

//** Open files: only key 77 from host "h1" is known
static int fake_fd_data = 5;
static void *cap_ongoing_get(gop_mq_ongoing_t *on, char *id, int id_len, intptr_t key, gop_mq_ongoing_handle_t *oh) { return((key == 77) ? &fake_fd_data : NULL); }
static int n_release;
static void cap_ongoing_release(gop_mq_ongoing_t *on, gop_mq_ongoing_handle_t *oh) { n_release++; }
#define gop_mq_ongoing_get cap_ongoing_get
#define gop_mq_ongoing_release cap_ongoing_release
#define gop_mq_long_running_set(p, n)   //** Needs the portal's threads

//** One regex table per byte
#define os_regex_table_unpack(b, size, n) cap_unpack(b, size, n)
static lio_os_regex_table_t *cap_unpack(unsigned char *b, int size, int *n) { lio_os_regex_table_t *t; *n = (size > 0) ? 1 : 0; if (size <= 0) return(NULL); tbx_type_malloc_clear(t, lio_os_regex_table_t, 1); return(t); }

//** Lets a check run something right after an op's gop_sync_exec_status() returns, like an abort arriving then
static void (*after_sync)(void) = NULL;
static gop_op_status_t hook_sync_exec_status(gop_op_generic_t *g);
#define gop_sync_exec_status hook_sync_exec_status
static int hook_waitall(gop_op_generic_t *g);
#define gop_waitall hook_waitall

//** Service lookups for the server create in the config check.  The child service is the stub, nothing listens
static void *cap_lookup(lio_service_manager_t *sm, char *section, char *name);
#define lio_lookup_service cap_lookup
static void cap_command_set(gop_mq_command_table_t *t, void *cmd, int cmd_size, void *arg, gop_mq_exec_fn_t fn) { }
#define gop_mq_command_set cap_command_set
#define gop_mq_portal_command_table(p) NULL
#define tbx_siginfo_handler_add(s, f, a)

#include "os/remote_server.c"

#undef gop_sync_exec_status
#undef gop_waitall
static int hook_waitall(gop_op_generic_t *g)
{
    int s = gop_waitall(g);
    if (after_sync) { void (*f)(void) = after_sync; after_sync = NULL; f(); }
    return(s);
}
static gop_op_status_t hook_sync_exec_status(gop_op_generic_t *g)
{
    gop_op_status_t s = gop_sync_exec_status(g);
    if (after_sync) { void (*f)(void) = after_sync; after_sync = NULL; f(); }
    return(s);
}

//** liblio keeps these to itself
void notify_printf(tbx_notify_t *nlog, int do_lock, lio_creds_t *creds, const char *fmt, ...) { }
tbx_notify_t *os_notify_handle = NULL;

static int nwrong = 0, nchecks = 0;
static void check(const char *what, int ok, const char *detail) { nchecks++; printf("%-60s %s %s\n", what, ok ? "OK   " : "WRONG", detail); if (!ok) nwrong++; }

//** The child object service: ops that run until they're aborted or 10 s pass
typedef struct { int aborted; } slow_t;
static slow_t *last_slow; static gop_op_generic_t *last_gop; static int child_aborts; static gop_op_generic_t *aborted_gop; static int attr_iter_null;
static gop_op_status_t slow_fn(void *arg, int id) { slow_t *s = arg; int i; for (i=0; (i<1000) && !s->aborted; i++) usleep(10000); return(s->aborted ? gop_failure_status : gop_success_status); }
static gop_thread_pool_context_t *tpc;
static void slow_free(void *a) { tbx_free(a); }
static gop_op_generic_t *slow_gop() { tbx_type_malloc_clear(last_slow, slow_t, 1); last_gop = gop_tp_op_new(tpc, NULL, slow_fn, last_slow, slow_free, 1); gop_set_private(last_gop, last_slow); return(last_gop); }
static gop_op_generic_t *c_rm(lio_object_service_fn_t *os, lio_creds_t *c, lio_os_regex_table_t *p, lio_os_regex_table_t *o, int t, int d) { return(slow_gop()); }
static gop_op_generic_t *c_set(lio_object_service_fn_t *os, lio_creds_t *c, char *id, lio_os_regex_table_t *p, lio_os_regex_table_t *o, int t, int d, char **k, void **v, int *vs, int n) { return(slow_gop()); }
static gop_op_generic_t *c_abort(lio_object_service_fn_t *os, gop_op_generic_t *g)
{
    slow_t *s = gop_get_private(g);   //** A freed or NULL gop is caught here
    s->aborted = 1; child_aborts++; aborted_gop = g;
    return(gop_dummy(gop_success_status));
}
static int attr_iter_vmax = -12345;
static os_attr_iter_t *c_attr_iter(lio_object_service_fn_t *os, lio_creds_t *c, os_fd_t *fd, lio_os_regex_table_t *a, int v) { if (fd == NULL) attr_iter_null++; attr_iter_vmax = v; return(NULL); }
static gop_op_generic_t *c_open(lio_object_service_fn_t *os, lio_creds_t *c, char *p, int m, char *id, os_fd_t **fd, int w) { if (fd) *fd = (os_fd_t *)&fake_fd_data; tbx_type_malloc_clear(last_slow, slow_t, 1); last_slow->aborted = 1; last_gop = gop_tp_op_new(tpc, NULL, slow_fn, last_slow, slow_free, 1); gop_set_private(last_gop, last_slow); return(last_gop); }
static gop_op_generic_t *c_lock(lio_object_service_fn_t *os, os_fd_t *fd, int m, int w) { return(c_open(os, NULL, NULL, 0, NULL, NULL, 0)); }

static void cred_destroy(lio_creds_t *c) { }
static lio_creds_t the_creds;
static lio_creds_t *cred_init(lio_authn_t *an, int type, void **args) { the_creds.destroy = cred_destroy; return(&the_creds); }

static lio_object_service_fn_t os, child;
static lio_osrs_priv_t osrs;
static lio_authn_t authn;

//** A request the way the client sends it: the routing frames, ID, command, then the rest
static mq_msg_t *request(const char *cmd, int ncmd, ...)
{
    mq_msg_t *m = gop_mq_msg_new();
    va_list ap; void *d; int n;
    gop_mq_msg_append_mem(m, NULL, 0, MQF_MSG_KEEP_DATA);
    gop_mq_msg_append_mem(m, MQF_VERSION_KEY, MQF_VERSION_SIZE, MQF_MSG_KEEP_DATA);
    gop_mq_msg_append_mem(m, MQF_EXEC_KEY, MQF_EXEC_SIZE, MQF_MSG_KEEP_DATA);
    gop_mq_msg_append_mem(m, "CMDID", 5, MQF_MSG_KEEP_DATA);
    gop_mq_msg_append_mem(m, (void *)cmd, ncmd, MQF_MSG_KEEP_DATA);
    va_start(ap, ncmd);
    while ((d = va_arg(ap, void *)) != NULL) { n = va_arg(ap, int); gop_mq_msg_append_mem(m, d, n, MQF_MSG_KEEP_DATA); }
    va_end(ap);
    gop_mq_msg_append_mem(m, NULL, 0, MQF_MSG_KEEP_DATA);
    return(m);
}

static void reply_status(mq_msg_t *r, char *id, int *op)  //** The reply's ID frame and status
{
    gop_mq_frame_t *f; char *d; int n; gop_op_status_t s;
    id[0] = 0; *op = -1;
    if (!r) return;
    for (f = gop_mq_msg_first(r); f != NULL; f = gop_mq_msg_next(r)) {  //** Past the return address to the RESPONSE frame
        gop_mq_get_frame(f, (void **)&d, &n);
        if ((n == MQF_RESPONSE_SIZE) && (memcmp(d, MQF_RESPONSE_KEY, n) == 0)) break;
    }
    if (f == NULL) return;
    f = gop_mq_msg_next(r);   //** ID
    gop_mq_get_frame(f, (void **)&d, &n); snprintf(id, 32, "%.*s", n, d ? d : "");
    s = gop_mq_read_status_frame(gop_mq_msg_next(r), 0); *op = s.op_status;
}

static unsigned char spin_id[8] = { 1, 2, 3, 4, 5, 6, 7, 8 };
static int regex_buf(unsigned char *b, int hb_timeout, int with_attrs)
{
    int n = 0;
    n += tbx_zigzag_encode(30, b + n);                   //** timeout
    n += tbx_zigzag_encode(sizeof(spin_id), b + n); memcpy(b + n, spin_id, sizeof(spin_id)); n += sizeof(spin_id);
    n += tbx_zigzag_encode(hb_timeout, b + n);
    n += tbx_zigzag_encode(0, b + n);                    //** recurse depth
    n += tbx_zigzag_encode(OS_OBJECT_FILE_FLAG, b + n);
    b[n++] = 0; b[n++] = 0;                              //** The 2 regex tables
    if (with_attrs) { n += tbx_zigzag_encode(1, b + n); n += tbx_zigzag_encode(1, b + n); b[n++] = 'k'; n += tbx_zigzag_encode(1, b + n); b[n++] = 'v'; }
    return(n);
}

typedef struct { int set; } run_arg_t;
static void *run_regex(apr_thread_t *th, void *arg)
{
    run_arg_t *a = arg; unsigned char b[256]; int n = regex_buf(b, 600, a->set);
    if (a->set) {
        osrs_regex_set_mult_attr_cb(&os, &(gop_mq_task_t){ .msg = request(OSR_REGEX_SET_MULT_ATTR_KEY, OSR_REGEX_SET_MULT_ATTR_SIZE, "h1", 2, "cred", 4, "callid", 7, b, n, NULL) });
    } else {
        osrs_remove_regex_object_cb(&os, &(gop_mq_task_t){ .msg = request(OSR_REMOVE_REGEX_OBJECT_KEY, OSR_REMOVE_REGEX_OBJECT_SIZE, "h1", 2, "cred", 4, b, n, NULL) });
    }
    return(NULL);
}

static void t_abort(int set)
{
    apr_thread_t *th; apr_pool_t *mp; apr_status_t ds; run_arg_t a = { set };
    unsigned char ab[32]; int n, op; char id[32], d[128];
    apr_pool_create(&mp, NULL);
    child_aborts = 0; last_gop = NULL;
    apr_thread_create(&th, NULL, run_regex, &a, mp);
    while (last_gop == NULL) usleep(10000);
    usleep(100000);
    n = tbx_zigzag_encode(sizeof(spin_id), ab); memcpy(ab + n, spin_id, sizeof(spin_id)); n += sizeof(spin_id);  //** The client's abort
    if (set) {
        osrs_abort_regex_set_mult_attr_cb(&os, &(gop_mq_task_t){ .msg = request(OSR_ABORT_REGEX_SET_MULT_ATTR_KEY, OSR_ABORT_REGEX_SET_MULT_ATTR_SIZE, "h1", 2, "cred", 4, ab, n, NULL) });
    } else {
        osrs_abort_remove_regex_object_cb(&os, &(gop_mq_task_t){ .msg = request(OSR_ABORT_REMOVE_REGEX_OBJECT_KEY, OSR_ABORT_REMOVE_REGEX_OBJECT_SIZE, "h1", 2, "cred", 4, ab, n, NULL) });
    }
    reply_status(cap_reply, id, &op);
    snprintf(d, sizeof(d), "child aborts=%d", child_aborts);
    check(set ? "setabort: the regex set is aborted" : "rmabort: the regex remove is aborted", (child_aborts == 1) && (aborted_gop == last_gop), d);
    snprintf(d, sizeof(d), "reply ID=%s status=%d", id, op);
    check("   the reply goes back to the abort's ID with success", (strcmp(id, "CMDID") == 0) && (op == OP_STATE_SUCCESS), d);
    if (child_aborts == 0) last_slow->aborted = 1;   //** Let it finish anyway
    apr_thread_join(&ds, th);
    apr_pool_destroy(mp);
}

static void t_rmhb()
{
    unsigned char b[256]; int n = regex_buf(b, 0, 0); char d[64];
    child_aborts = 0;
    osrs_remove_regex_object_cb(&os, &(gop_mq_task_t){ .msg = request(OSR_REMOVE_REGEX_OBJECT_KEY, OSR_REMOVE_REGEX_OBJECT_SIZE, "h1", 2, "cred", 4, b, n, NULL) });
    snprintf(d, sizeof(d), "child aborts=%d", child_aborts);
    check("rmhb: a regex remove whose heartbeats stop is aborted", (child_aborts == 1) && (aborted_gop == last_gop), d);
}

static void t_attriter()
{
    intptr_t key = 12345; unsigned char b[32]; int n = 0; char d[64]; int64_t op;
    n += tbx_zigzag_encode(30, b + n); n += tbx_zigzag_encode(-100, b + n); b[n++] = 0;
    attr_iter_null = 0;
    osrs_attr_iter_cb(&os, &(gop_mq_task_t){ .msg = request(OSR_ATTR_ITER_KEY, OSR_ATTR_ITER_SIZE, "h1", 2, "cred", 4, &key, (int)sizeof(key), b, n, NULL) });
    tbx_zigzag_decode(cap_stream, cap_stream_len, &op);
    snprintf(d, sizeof(d), "child calls with no file=%d status=%d", attr_iter_null, (int)op);
    check("attriter: an unknown handle fails without using the child", (attr_iter_null == 0) && (op == OP_STATE_FAILURE), d);
}

static char open_handle[] = "h1:42";
static void abort_open_now() { osrs_abort_open_object_cb(&os, &(gop_mq_task_t){ .msg = request(OSR_ABORT_OPEN_OBJECT_KEY, OSR_ABORT_OPEN_OBJECT_SIZE, open_handle, (int)sizeof(open_handle), NULL) }); }
static void abort_lock_now() { osrs_abort_lock_user_object_cb(&os, &(gop_mq_task_t){ .msg = request(OSR_ABORT_LOCK_USER_OBJECT_KEY, OSR_ABORT_LOCK_USER_OBJECT_SIZE, open_handle, (int)sizeof(open_handle), NULL) }); }

static void t_openabort()
{
    unsigned char b[32]; int n = 0;
    n += tbx_zigzag_encode(OS_MODE_READ_IMMEDIATE, b + n); n += tbx_zigzag_encode(5, b + n);
    after_sync = abort_open_now;   //** The abort arrives just as the open finishes
    osrs_open_object_cb(&os, &(gop_mq_task_t){ .msg = request(OSR_OPEN_OBJECT_KEY, OSR_OPEN_OBJECT_SIZE, "cred", 4, "me", 3, "/f", 3, b, n, "h1", 2, open_handle, (int)sizeof(open_handle), NULL) });
    check("openabort: an abort as the open finishes", 1, "(ASan reports a freed gop)");
}

static void t_lockabort()
{
    intptr_t key = 77; unsigned char b[32]; int n = 0;
    n += tbx_zigzag_encode(OS_MODE_READ_BLOCKING, b + n); n += tbx_zigzag_encode(5, b + n);
    after_sync = abort_lock_now;
    osrs_lock_user_object_cb(&os, &(gop_mq_task_t){ .msg = request(OSR_LOCK_USER_OBJECT_KEY, OSR_LOCK_USER_OBJECT_SIZE, "h1", 2, open_handle, (int)sizeof(open_handle), &key, (int)sizeof(key), b, n, NULL) });
    check("lockabort: an abort as the lock finishes", 1, "(ASan reports a freed gop)");
}

static void t_lockparse()
{
    intptr_t key = 77; unsigned char b[32]; int n = 0; char d[64];
    n += tbx_zigzag_encode(0, b + n); n += tbx_zigzag_encode(5, b + n);   //** A mode of 0 doesn't parse
    n_release = 0;
    osrs_lock_user_object_cb(&os, &(gop_mq_task_t){ .msg = request(OSR_LOCK_USER_OBJECT_KEY, OSR_LOCK_USER_OBJECT_SIZE, "h1", 2, open_handle, (int)sizeof(open_handle), &key, (int)sizeof(key), b, n, NULL) });
    snprintf(d, sizeof(d), "releases=%d", n_release);
    check("lockparse: a lock that doesn't parse releases the open file", n_release == 1, d);
}

static void t_attrpos()   //** The server has no buffer for the values, so the child has to allocate them
{
    intptr_t key = 77; unsigned char b[32]; int n = 0; char d[64];
    n += tbx_zigzag_encode(30, b + n); n += tbx_zigzag_encode(100, b + n); b[n++] = 0;
    osrs_attr_iter_cb(&os, &(gop_mq_task_t){ .msg = request(OSR_ATTR_ITER_KEY, OSR_ATTR_ITER_SIZE, "h1", 2, "cred", 4, &key, (int)sizeof(key), b, n, NULL) });
    snprintf(d, sizeof(d), "child got v_max=%d", attr_iter_vmax);
    check("attrpos: a positive size reaches the child as a size to allocate", attr_iter_vmax == -100, d);
}

//** A lock abort naming a pending open, and an open abort naming a pending lock, have to leave it alone
static void lock_abort_on_open() { child_aborts = 0; abort_lock_now(); }
static void open_abort_on_lock() { child_aborts = 0; abort_open_now(); }
static void t_abortkind()
{
    intptr_t key = 77; unsigned char b[32]; int n = 0; char d[64];
    n += tbx_zigzag_encode(OS_MODE_READ_IMMEDIATE, b + n); n += tbx_zigzag_encode(5, b + n);
    child_aborts = -1;
    after_sync = lock_abort_on_open;
    osrs_open_object_cb(&os, &(gop_mq_task_t){ .msg = request(OSR_OPEN_OBJECT_KEY, OSR_OPEN_OBJECT_SIZE, "cred", 4, "me", 3, "/f", 3, b, n, "h1", 2, open_handle, (int)sizeof(open_handle), NULL) });
    snprintf(d, sizeof(d), "child aborts=%d", child_aborts);
    check("abortkind: a lock abort leaves a pending open alone", child_aborts == 0, d);

    n = 0; n += tbx_zigzag_encode(OS_MODE_READ_BLOCKING, b + n); n += tbx_zigzag_encode(5, b + n);
    child_aborts = -1;
    after_sync = open_abort_on_lock;
    osrs_lock_user_object_cb(&os, &(gop_mq_task_t){ .msg = request(OSR_LOCK_USER_OBJECT_KEY, OSR_LOCK_USER_OBJECT_SIZE, "h1", 2, open_handle, (int)sizeof(open_handle), &key, (int)sizeof(key), b, n, NULL) });
    snprintf(d, sizeof(d), "child aborts=%d", child_aborts);
    check("   an open abort leaves a pending lock alone", child_aborts == 0, d);
}

static lio_object_service_fn_t *cap_child_create(lio_service_manager_t *ess, tbx_inip_file_t *fd, char *section) { return(&child); }
static int cap_dummy;
static void *cap_lookup(lio_service_manager_t *sm, char *section, char *name)
{
    if (strcmp(section, OS_AVAILABLE) == 0) return((void *)cap_child_create);
    if (strcmp(name, ESS_TPC_UNLIMITED) == 0) return(tpc);
    if (strcmp(name, ESS_AUTHN) == 0) return(&authn);
    return(&cap_dummy);   //** The MQ context, server portal and ongoing table aren't used
}

static void t_config()   //** Settings below 1 fall back to the defaults, others are kept
{
    char d[128];
    lio_object_service_fn_t *s;
    lio_osrs_priv_t *p;
    tbx_inip_file_t *ifd;

    ifd = tbx_inip_string_read("[rs]\nongoing_interval=0\nactive_size=-3\nos_local=child\n[child]\ntype=stub\n", 1);
    s = object_service_remote_server_create(NULL, ifd, "rs");
    p = (lio_osrs_priv_t *)s->priv;
    snprintf(d, sizeof(d), "ongoing_interval=%d active_size=%d", p->ongoing_interval, p->max_active);
    check("config: settings below 1 use the defaults", (p->ongoing_interval == osrs_default_options.ongoing_interval) && (p->max_active == osrs_default_options.max_active), d);
    tbx_inip_destroy(ifd);

    ifd = tbx_inip_string_read("[rs]\nongoing_interval=7\nactive_size=9\nos_local=child\n[child]\ntype=stub\n", 1);
    s = object_service_remote_server_create(NULL, ifd, "rs");
    p = (lio_osrs_priv_t *)s->priv;
    snprintf(d, sizeof(d), "ongoing_interval=%d active_size=%d", p->ongoing_interval, p->max_active);
    check("   settings of 1 or more are kept", (p->ongoing_interval == 7) && (p->max_active == 9), d);
    tbx_inip_destroy(ifd);
}

int main(int argc, char **argv)
{
    apr_initialize();
    gop_init_opque_system();
    tpc = gop_tp_context_create("rs", 1, 8, 1);

    memset(&child, 0, sizeof(child));
    child.remove_regex_object = c_rm; child.abort_remove_regex_object = c_abort;
    child.regex_object_set_multiple_attrs = c_set; child.abort_regex_object_set_multiple_attrs = c_abort;
    child.create_attr_iter = c_attr_iter;
    child.open_object = c_open; child.abort_open_object = c_abort;
    child.lock_user_object = c_lock; child.abort_lock_user_object = c_abort;

    memset(&os, 0, sizeof(os)); memset(&osrs, 0, sizeof(osrs));
    os.priv = &osrs;
    authn.cred_init = cred_init;
    osrs.authn = &authn;
    osrs.os_child = &child;
    osrs.max_stream = 1024*1024;
    osrs.max_active = 16;
    tbx_apr_pool_create(&(osrs.mpool), NULL);
    apr_thread_mutex_create(&(osrs.lock), APR_THREAD_MUTEX_DEFAULT, osrs.mpool);
    apr_thread_mutex_create(&(osrs.abort_lock), APR_THREAD_MUTEX_DEFAULT, osrs.mpool);
    osrs.abort = apr_hash_make(osrs.mpool); osrs.spin = apr_hash_make(osrs.mpool);
    osrs.pending_lock_table = apr_hash_make(osrs.mpool); osrs.active_table = apr_hash_make(osrs.mpool); osrs.active_lru = tbx_stack_new();

    {
        int i, all = (argc < 2);
#define RUN(name, call) do { int r = all; for (i=1; i<argc; i++) if (strcmp(argv[i], name) == 0) r = 1; if (r) call; } while (0)
        RUN("rmhb", t_rmhb());
        RUN("rmabort", t_abort(0));
        RUN("setabort", t_abort(1));
        RUN("attriter", t_attriter());
        RUN("openabort", t_openabort());
        RUN("lockabort", t_lockabort());
        RUN("lockparse", t_lockparse());
        RUN("attrpos", t_attrpos());
        RUN("abortkind", t_abortkind());
        RUN("config", t_config());
    }

    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchecks);
    fflush(stdout);
    _exit(nwrong ? 1 : 0);   //** The captured frames aren't tracked, so skip the teardown
}
