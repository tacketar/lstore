//** depot_unit - Depot code on its own, with no depot running.  It includes src/ibp-server/activity_log.c, links the
//** rest of the depot library, and includes depot_ranges.inc, which build.sh copies out of parse_commands.c
//** (_bad_range, _bad_total) and handle_commands.c (_alias_shift).
//**
//**   ranges      a command's offset and length: lengths past 2^63-1 and offset+length overflows are refused, an
//**               alias offset can't go negative or wrap, and the edges right at 2^63-1 are still allowed
//**   alog_lock   every activity log record writer takes and releases the log lock once, even when the write fails
//**               at any byte (the log is an fmemopen() buffer of each size from 1 to 119 bytes)
//**   alog_cap    a copy record keeps only the RID part of the remote key and no type key
//**   alog_read   print_alog's readers on made up logs: a RID list with a gap in its slot numbers, a checksum error
//**               result, an error code past the end of the name table, a status inquiry for an unknown RID (255),
//**               and the date with its full year
//**   picks       RID picks never return a read-only RID: only read-only RIDs, an empty slot left by a detach and
//**               the most free policy all give no RID; round robin picks only the writable RID
//**   pending     the pending attach list: a 2nd attach of the same RID is refused, a failed attach can be retried,
//**               an attach while the RID is still detaching is refused (2) until the detach is done
//**   refs        a lookup holds a reference until the thread releases its lookups; an iterator holds one on the RID
//**               it's on
//**   envelope    activity log envelopes with the network reads stubbed: an ack is cmd 1 with size 0, a read that
//**               fails after an ack reports the failure instead of the earlier ack, a nonzero size is returned,
//**               and sizes and commands with the top bit set decode and round trip as unsigned
//**   acl         [access_control] lists, with 10.1.2.3 as the depot's own address: prefix masks keep exactly their
//**               bits, an address with no /bits is just that address, "local" in a list adds nothing, spaces and
//**               empty entries are skipped, long lists work, and a bad entry (not an IPv4 address, bits outside 0-32,
//**               "open" past the 1st entry) stops the depot: it's run again as "depot_unit --acl list", which has
//**               to abort with a "Bad ACL entry" message
//**   print       print_allocation() on a made up allocation: the CA id lists bytes 0-31, an IBP_DECR record shows
//**               the reference counts it holds, a merge record is named with no made up reliability or expiration
//**   stats       send_stats() on a 4-entry transfer history, with the network write stubbed: an empty history, a
//**               partly full one, a full one that just wrapped, ones that wrapped more than once, and a start time
//**               that leaves out older transfers, and a 0.0.0.0 1st interface named as the host.  Each runs as
//**               "depot_unit --stats n_added start_time iface" so a bad
//**               read of the table fails only that check.  The reply must be the time, the transfers newer than the
//**               start time from newest to oldest (at most 4) with the right direction, and a blank line
//**
//** usage: depot_unit [log_dir]       The activity log checks write scratch logs in log_dir (default .)
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <apr_general.h>
#include <apr_thread_mutex.h>
#include <signal.h>
#include <spawn.h>
#include <fcntl.h>
#include <sys/wait.h>
#include <tbx/dns_cache.h>
#include "subnet.h"
#include "envelope.h"
#include "envelope_net.h"

//** Count the activity log lock's lock and unlock calls made by the activity log code
extern apr_thread_mutex_t *_alog_lock;
static int n_lock = 0, n_unlock = 0;
static apr_status_t cnt_lock(apr_thread_mutex_t *m) { if (m == _alog_lock) n_lock++; return apr_thread_mutex_lock(m); }
static apr_status_t cnt_unlock(apr_thread_mutex_t *m) { if (m == _alog_lock) n_unlock++; return apr_thread_mutex_unlock(m); }
#define apr_thread_mutex_lock(m) cnt_lock(m)
#define apr_thread_mutex_unlock(m) cnt_unlock(m)
#include "activity_log.c"
#undef apr_thread_mutex_lock
#undef apr_thread_mutex_unlock

#include "resource.h"
#include "resource_list.h"
#include "print_alloc.h"
#include "depot_ranges.inc"

static int nwrong = 0, nchk = 0;
static const char *log_dir = ".";
static apr_pool_t *mpool;

static void check(const char *what, int ok, const char *got)
{
    nchk++;
    if (!ok) nwrong++;
    printf("  %-74s %s  %s\n", what, ok ? "OK   " : "WRONG", got);
}

//************************************************************************
// ranges
//************************************************************************

static void ranges()
{
    char msg[256];
    int i, got;
    ibp_off_t off;
    struct { long long off; unsigned long long len; int want; const char *what; } r[] = {
        {0, 1, 0, "offset 0 length 1"},
        {0, (unsigned long long)INT64_MAX, 0, "length 2^63-1"},
        {0, (unsigned long long)INT64_MAX + 1, 1, "length 2^63 is refused"},
        {0, ~0ULL, 1, "length 2^64-1 is refused"},
        {INT64_MAX - 10, 10, 0, "offset+length = 2^63-1"},
        {INT64_MAX - 10, 11, 1, "offset+length past 2^63-1 is refused"},
        {INT64_MAX, 1, 1, "offset 2^63-1 with length 1 is refused"},
        {-1, 5, 0, "an append (offset -1) is left to the caller"}};
    struct { long long off, len, aoff; int want; long long after; const char *what; } a[] = {
        {0, 16, 512, 0, 512, "alias offset 0 moves to the alias start"},
        {-512, 16, 512, 1, 0, "a negative offset into an alias is refused"},
        {-1, 16, 0, 1, 0, "a negative offset with no alias is refused"},
        {INT64_MAX - 513, 1, 512, 0, INT64_MAX - 1, "a range ending at 2^63-1 is allowed"},
        {INT64_MAX - 512, 1, 512, 1, 0, "a range ending past 2^63-1 is refused"},
        {INT64_MAX - 511, 1, 512, 1, 0, "an offset that wraps with the alias start is refused"},
        {0, -5, 0, 1, 0, "a negative length is refused"}};

    printf("== ranges\n");
    for (i = 0; i < (int)(sizeof(r)/sizeof(r[0])); i++) {
        got = _bad_range(r[i].off, r[i].len);
        snprintf(msg, sizeof(msg), "_bad_range(%lld, %llu)=%d", r[i].off, r[i].len, got);
        check(r[i].what, got == r[i].want, msg);
    }
    got = _bad_total(INT64_MAX - 5, 5);
    snprintf(msg, sizeof(msg), "_bad_total(2^63-6, 5)=%d", got);
    check("an iovec total reaching 2^63-1", got == 0, msg);
    got = _bad_total(INT64_MAX - 5, 6);
    snprintf(msg, sizeof(msg), "_bad_total(2^63-6, 6)=%d", got);
    check("an iovec total past 2^63-1 is refused", got == 1, msg);

    for (i = 0; i < (int)(sizeof(a)/sizeof(a[0])); i++) {
        off = a[i].off;
        got = _alias_shift(&off, a[i].len, a[i].aoff);
        snprintf(msg, sizeof(msg), "_alias_shift(%lld, %lld, %lld)=%d off=%lld", a[i].off, a[i].len, a[i].aoff, got, (long long)off);
        check(a[i].what, (got == a[i].want) && ((got != 0) || (off == a[i].after)), msg);
    }
}

//************************************************************************
// The activity log checks
//************************************************************************

static void alog_lock_balance()
{
    char addr[16] = {127, 0, 0, 1}, buf[4096], fname[4096], msg[256];
    int size, which, bad[2] = {0, 0};
    FILE *real;

    printf("== alog_lock\n");
    snprintf(fname, sizeof(fname), "%s/depot_unit_lock.alog", log_dir);
    for (which = 0; which < 2; which++) {
        for (size = 1; size < 120; size++) {
            remove(fname);
            _alog = activity_log_open(fname, 16, ALOG_APPEND);
            _alog_max_size = 1LL<<40;
            real = _alog->fd;
            _alog->fd = fmemopen(buf, size, "w");
            setvbuf(_alog->fd, NULL, _IONBF, 0);
            n_lock = n_unlock = 0;
            if (which == 0) {
                alog_append_dd_copy(IBP_SEND, 1, 0, 0, 7, 10, 0, 0, 0, IBP_TCP, "", 6714, AF_INET, addr, "117#somekey", "sometypekey");
            } else {
                alog_append_thread_open(1, 5, AF_INET, addr);
            }
            if (n_lock != n_unlock) bad[which]++;
            fclose(_alog->fd);
            _alog->fd = real;
            activity_log_close(_alog);
        }
    }
    remove(fname);
    snprintf(msg, sizeof(msg), "unbalanced=%d of 119", bad[0]);
    check("a copy record with the write failing at each byte", bad[0] == 0, msg);
    snprintf(msg, sizeof(msg), "unbalanced=%d of 119", bad[1]);
    check("a thread open record with the write failing at each byte", bad[1] == 0, msg);
}

//** Reads every record in fname and returns what print_alog would print
static char *read_log(const char *fname)
{
    activity_log_t *alog;
    char *out = NULL;
    size_t n = 0;
    FILE *fd = open_memstream(&out, &n);

    alog = activity_log_open(fname, 0, ALOG_READ);
    if (alog) {
        while (activity_log_read_next_entry(alog, fd) == 0) {}
        activity_log_close(alog);
    }
    fclose(fd);
    return(out);
}

static void alog_cap()
{
    char addr[16] = {127, 0, 0, 1}, fname[4096], msg[256], *out, *k;

    printf("== alog_cap\n");
    snprintf(fname, sizeof(fname), "%s/depot_unit_cap.alog", log_dir);
    remove(fname);
    _alog = activity_log_open(fname, 16, ALOG_APPEND);
    _alog_max_size = 1LL<<40;
    alog_append_dd_copy(IBP_SEND, 1, 0, 0, 7, 10, 0, 0, 0, IBP_TCP, "", 6714, AF_INET, addr, "117#SecretKeyText", "SecretTypeKey");
    activity_log_close(_alog);
    out = read_log(fname);
    k = (out) ? strstr(out, "key:") : NULL;
    snprintf(msg, sizeof(msg), "%.*s", (k) ? (int)strcspn(k, "\n") : 12, (k) ? k : "no key field");
    check("a copy record shows only the key's RID# and no type key",
          (k != NULL) && (strncmp(k, "key:117# typekey: ", 18) == 0) && (strstr(out, "Secret") == NULL), msg);
    free(out);
    remove(fname);
}

static void put_hdr(FILE *fd, int cmd)
{
    alog_header1_t h;
    h.time = 1798055882;   //** Wed Dec 23 2026
    h.command = cmd;
    h.thread_id = 0;
    fwrite(&h, sizeof(h), 1, fd);
}

static void alog_read()
{
    char fname[4096], msg[256], *out;
    FILE *fd;
    uint64_t h64[4] = {1, 1798055882, 1798055882, 1};
    uint32_t n32 = 16;
    uint16_t n16;
    uint8_t n8;

    printf("== alog_read\n");
    snprintf(fname, sizeof(fname), "%s/depot_unit_read.alog", log_dir);
    fd = fopen(fname, "w");
    fwrite(h64, sizeof(h64), 1, fd);
    put_hdr(fd, ALOG_REC_OPEN); fwrite(&n32, sizeof(n32), 1, fd);
    put_hdr(fd, ALOG_REC_RESOURCE_LIST);
    n16 = 1; fwrite(&n16, sizeof(n16), 1, fd);                //** 1 RID ...
    n16 = 40; fwrite(&n16, sizeof(n16), 1, fd);               //** ... in slot 40
    n8 = 4; fwrite(&n8, 1, 1, fd); fwrite("9999", 4, 1, fd);
    put_hdr(fd, ALOG_REC_CMD_RESULT); n8 = -IBP_E_CHKSUM; fwrite(&n8, 1, 1, fd);
    put_hdr(fd, ALOG_REC_CMD_RESULT); n8 = 200; fwrite(&n8, 1, 1, fd);
    put_hdr(fd, ALOG_REC_STATUS_INQ); n8 = 255; fwrite(&n8, 1, 1, fd);
    put_hdr(fd, ALOG_REC_STATUS_INQ); n8 = 40; fwrite(&n8, 1, 1, fd);
    fclose(fd);

    out = read_log(fname);
    if (out == NULL) out = strdup("");
    check("a RID list with RID 9999 in slot 40", strstr(out, "40 - 9999") != NULL, strstr(out, "40 - 9999") ? "40 - 9999" : "missing");
    check("a checksum error result is named", strstr(out, "RESULT: IBP_E_CHKSUM(-63)") != NULL, strstr(out, "IBP_E_CHKSUM") ? "IBP_E_CHKSUM(-63)" : "missing");
    check("an error past the end of the name table prints BAD", strstr(out, "RESULT: BAD(-200)") != NULL, strstr(out, "BAD(-200)") ? "BAD(-200)" : "missing");
    check("a status inquiry for RID index 255 prints RID:BAD", strstr(out, "IP_ST_INQ  RID:BAD") != NULL, strstr(out, "RID:BAD") ? "RID:BAD" : "missing");
    check("a status inquiry for slot 40 prints RID 9999", strstr(out, "IP_ST_INQ  RID:9999") != NULL, strstr(out, "RID:9999") ? "RID:9999" : "missing");
    snprintf(msg, sizeof(msg), "%.40s", out);
    check("the record dates keep the full year", strstr(out, "2026(1798055882)") != NULL, msg);
    free(out);
    remove(fname);
}

//************************************************************************
// The resource list checks
//************************************************************************

//** Stand-ins: the picks only need the free space and the mode
uint64_t resource_allocable(Resource_t *r) { return(1000); }

static Resource_t *mk(const char *rid, int mode)
{
    Resource_t *r;
    tbx_type_malloc_clear(r, Resource_t, 1);
    r->name = tbx_stk_strdup(rid);
    ibps_str2rid((char *)rid, &(r->rid));
    r->rwm_mode = mode;
    apr_thread_mutex_create(&(r->mutex), APR_THREAD_MUTEX_DEFAULT, mpool);
    return(r);
}

static void picks()
{
    Resource_list_t *rl;
    Resource_t *r, *w;
    rid_t rid;
    char msg[256], crid[RID_LEN];
    int i, nro;

    printf("== picks\n");
    rl = create_resource_list(1);
    resource_list_insert(rl, mk("101", RES_MODE_READ));
    r = resource_pick(rl, &rid);
    snprintf(msg, sizeof(msg), "pick=%s rid=%s", r ? r->name : "none", ibps_rid2str(rid, crid));
    check("only a read-only RID gives no RID", (r == NULL) && ibps_rid_is_empty(rid), msg);

    w = mk("102", RES_MODE_WRITE|RES_MODE_READ);
    resource_list_insert(rl, w);
    resource_list_delete(rl, w);
    resource_list_detach_done(rl, "102");
    for (i = 0, nro = 0; i < 4; i++) if (resource_pick(rl, &rid) != NULL) nro++;
    snprintf(msg, sizeof(msg), "RIDs picked=%d of 4", nro);
    check("a read-only RID next to a detached RID's empty slot gives no RID", nro == 0, msg);

    resource_set_pick_policy(rl, RL_PICK_MOST_FREE);
    r = resource_pick(rl, &rid);
    check("the most free policy with only a read-only RID gives no RID", r == NULL, r ? r->name : "none");

    resource_set_pick_policy(rl, RL_PICK_ROUND_ROBIN);
    resource_list_insert(rl, mk("103", RES_MODE_WRITE|RES_MODE_READ));
    for (i = 0, nro = 0; i < 4; i++) {
        r = resource_pick(rl, &rid);
        if ((r == NULL) || (strcmp(r->name, "103") != 0)) nro++;
    }
    snprintf(msg, sizeof(msg), "picks other than 103=%d of 4", nro);
    check("round robin picks only the writable RID", nro == 0, msg);
}

static void pending()
{
    Resource_list_t *rl;
    Resource_t *r;
    char crid[32], msg[256];
    int e1, e2, e3;

    printf("== pending\n");
    rl = create_resource_list(1);
    strcpy(crid, "117");
    e1 = resource_list_pending_insert(rl, crid);
    e2 = resource_list_pending_insert(rl, crid);
    snprintf(msg, sizeof(msg), "1st=%d 2nd=%d", e1, e2);
    check("a 2nd attach of a pending RID is refused", (e1 == 0) && (e2 != 0), msg);

    resource_list_pending_remove(rl, crid);   //** The mount failed
    e1 = resource_list_pending_insert(rl, crid);
    strcpy(crid, "garbage");                  //** The task's copy goes away
    resource_list_pending_activate(rl, "117", mk("117", RES_MODE_WRITE|RES_MODE_READ));
    r = resource_lookup(rl, "117");
    snprintf(msg, sizeof(msg), "retry insert=%d mounted=%s pending=%d", e1, r ? "yes" : "no", tbx_stack_count(rl->pending));
    check("a failed attach can be retried", (e1 == 0) && (r != NULL) && (tbx_stack_count(rl->pending) == 0), msg);
    resource_list_release_held(rl);

    r = resource_lookup(rl, "117");
    resource_list_release_held(rl);
    resource_list_delete(rl, r);              //** A detach starts
    e1 = resource_list_pending_insert(rl, "117");
    resource_list_detach_done(rl, "117");     //** and finishes
    e2 = resource_list_pending_insert(rl, "117");
    e3 = resource_list_pending_remove(rl, "117");
    snprintf(msg, sizeof(msg), "during=%d after=%d", e1, e2);
    check("an attach during a detach is refused with 2, and allowed after", (e1 == 2) && (e2 == 0), msg);
}

static void refs()
{
    Resource_list_t *rl;
    Resource_t *r, *x;
    resource_list_iterator_t it;
    char msg[256];
    int n1, n2, n3, n4;

    printf("== refs\n");
    rl = create_resource_list(1);
    resource_list_insert(rl, mk("201", RES_MODE_WRITE|RES_MODE_READ));
    n1 = resource_list_refs(rl, resource_lookup(rl, "201"));
    r = resource_lookup(rl, "201");
    n2 = resource_list_refs(rl, r);
    resource_list_release_held(rl);
    n3 = resource_list_refs(rl, r);
    it = resource_list_iterator(rl);
    x = resource_list_iterator_next(rl, &it);
    n4 = resource_list_refs(rl, x);
    resource_list_iterator_destroy(rl, &it);
    snprintf(msg, sizeof(msg), "1 lookup=%d 2 lookups=%d released=%d iterator=%d after=%d", n1, n2, n3, n4, resource_list_refs(rl, r));
    check("lookups and iterators hold references until they're released", (n1 == 1) && (n2 == 2) && (n3 == 0) && (n4 == 1) && (resource_list_refs(rl, r) == 0), msg);
}

//************************************************************************
// envelope
//************************************************************************

//** build.sh renames server_ns_read_block()/server_ns_write_block() to these for depot_unit.  A read gives du_reply
//** unless du_read_fail is set, when it fails without touching the buffer like a dead connection
static unsigned char du_reply[8];
static int du_read_fail = 0;
int du_ns_read_block(tbx_ns_t *ns, apr_time_t end_time, char *buffer, int size)
{
    if (du_read_fail) return(-1);
    memcpy(buffer, du_reply, (size < 8) ? size : 8);
    return(0);
}
//** Block writes always succeed.  They're kept here so the stats checks can read send_stats()'s reply
static char du_out[65536];
static int du_nout = 0;
int du_ns_write_block(tbx_ns_t *ns, apr_time_t end_time, char *buffer, int size)
{
    int n = size;
    if (n > (int)sizeof(du_out) - 1 - du_nout) n = sizeof(du_out) - 1 - du_nout;
    memcpy(du_out + du_nout, buffer, n);
    du_nout += n;
    du_out[du_nout] = '\0';
    return(0);
}

static void envelope_checks(tbx_ns_t *ns)
{
    unsigned char ack[8] = {1, 0, 0, 0, 0, 0, 0, 0}, sized[8] = {1, 0, 0, 0, 5, 0, 0, 0};
    unsigned char big[8] = {0xFF, 0x01, 0x02, 0x83, 0x04, 0x03, 0x02, 0xFE}, buf[8];
    envelope_t env, env2;
    env_command_t ecmd;
    uint32_t response;
    char got[128];
    int err;

    //** The same order _alog_transfer_data() uses: the header's ack, then the data's
    memcpy(du_reply, ack, 8); du_read_fail = 0; response = 99;
    err = envelope_simple_recv(ns, &response);
    snprintf(got, sizeof(got), "err=%d response=%u", err, response);
    check("envelope ack is err=0 response=1", (err == 0) && (response == 1), got);
    du_read_fail = 1; response = 99;
    err = envelope_simple_recv(ns, &response);
    snprintf(got, sizeof(got), "err=%d response=%u", err, response);
    check("envelope read that fails after an ack reports the failure", (err != 0) && (response == 99), got);
    du_read_fail = 0;

    memcpy(du_reply, sized, 8); response = 99;
    err = envelope_simple_recv(ns, &response);
    snprintf(got, sizeof(got), "err=%d response=%u", err, response);
    check("envelope reply with size 5 returns 5", (err == 5) && (response == 99), got);

    envelope_parse(&env, big);
    snprintf(got, sizeof(got), "size=0x%08x cmd=0x%08x", envelope_get_size(&env), get_env_command_uint32(&(env.cmd)));
    check("envelope size and command with the top bit set decode as unsigned", (envelope_get_size(&env) == 0xFE020304u) && (get_env_command_uint32(&(env.cmd)) == 0x830201FFu), got);
    set_env_command_uint32(&ecmd, 0xFFFFFFFFu);
    envelope_set(&env, ecmd, 0xFFFFFFFFu);
    envelope_encode(&env, buf);
    envelope_parse(&env2, buf);
    snprintf(got, sizeof(got), "size=0x%08x cmd=0x%08x", envelope_get_size(&env2), get_env_command_uint32(&(env2.cmd)));
    check("envelope of all ones round trips", (envelope_get_size(&env2) == 0xFFFFFFFFu) && (get_env_command_uint32(&(env2.cmd)) == 0xFFFFFFFFu), got);
}

//************************************************************************
// acl
//************************************************************************

static int acl_ok(const char *list, const char *peer)
{
    subnet_list_t *sl;
    int ok;

    sl = new_subnet_list((char *)list);
    ok = subnet_list_validate(sl, (char *)peer);
    destroy_subnet_list(sl);
    return(ok);
}

//** Runs "self --acl list" and returns 1 if it aborted with the Bad ACL entry message
static int acl_refused(const char *self, const char *list, char *got, int gsize)
{
    char out[4096], text[8192];
    char *args[4];
    pid_t pid;
    int status, fd, n;
    posix_spawn_file_actions_t fa;
    extern char **environ;

    snprintf(out, sizeof(out), "%s/acl_child.out", log_dir);
    posix_spawn_file_actions_init(&fa);
    posix_spawn_file_actions_addopen(&fa, 1, out, O_WRONLY|O_CREAT|O_TRUNC, 0600);
    posix_spawn_file_actions_adddup2(&fa, 1, 2);
    args[0] = (char *)self; args[1] = "--acl"; args[2] = (char *)list; args[3] = NULL;
    if (posix_spawn(&pid, self, &fa, NULL, args, environ) != 0) {
        posix_spawn_file_actions_destroy(&fa);
        snprintf(got, gsize, "spawn failed");
        return(0);
    }
    posix_spawn_file_actions_destroy(&fa);
    waitpid(pid, &status, 0);

    text[0] = '\0';
    fd = open(out, O_RDONLY);
    if (fd >= 0) {
        n = read(fd, text, sizeof(text)-1);
        text[(n > 0) ? n : 0] = '\0';
        close(fd);
    }
    snprintf(got, gsize, "%s%s", (WIFSIGNALED(status) && (WTERMSIG(status) == SIGABRT)) ? "aborted" : "exit",
        strstr(text, "Bad ACL entry") ? " with the message" : " without the message");
    return(WIFSIGNALED(status) && (WTERMSIG(status) == SIGABRT) && (strstr(text, "Bad ACL entry") != NULL));
}

static void acl(const char *self)
{
    struct { const char *list, *peer; int ok; } t[] = {
        { "open", "200.1.1.1", 1 },
        { "local", "10.1.2.3", 1 },  { "local", "10.1.2.4", 0 },
        { "1.2.3.4", "10.0.11.91", 0 },  { "1.2.3.4", "200.0.0.1", 0 },  { "1.2.3.4", "1.2.3.4", 1 },
        { "1.2.3.4", "1.2.3.5", 0 },  { "1.2.3.4", "10.1.2.3", 1 },
        { "10.0.11.0/24", "10.0.11.200", 1 },  { "10.0.11.0/24", "10.0.11.91", 1 },  { "10.0.11.0/24", "10.0.12.1", 0 },
        { "10.0.11.0/25", "10.0.11.91", 1 },  { "10.0.11.0/25", "10.0.11.128", 0 },  { "10.0.11.128/25", "10.0.11.91", 0 },
        { "10.0.11.128/25", "10.0.11.255", 1 },  { "0.0.0.0/4", "10.0.11.91", 1 },  { "0.0.0.0/4", "16.0.0.1", 0 },
        { "0.0.0.0/0", "250.9.9.9", 1 },  { "10.0.11.91/32", "10.0.11.91", 1 },  { "10.0.11.91/32", "10.0.11.90", 0 },
        { "129.59.59.0/24;local", "10.0.11.91", 0 },  { "129.59.59.0/24;local", "10.1.2.3", 1 },
        { "local;10.0.11.0/24", "10.0.11.91", 1 },  { " 10.0.11.91 / 32 ; ;", "10.0.11.91", 1 },
        { " 10.0.11.91 / 32 ; ;", "10.0.11.92", 0 },
        { "open;1.2.3.4", "200.1.1.1", 1 },
    };
    const char *bad[] = { "bogus", "10.0.11.0/32;bogus", "129.59.59.12/200", "129.59.59.12/-3", "1.2.3.4/", "1.2.3.4/33",
        "1.2.3.4/8x", "10.0.11", "local;open", "my.host.name" };
    char what[256], got[128], big[8192];
    int i, n;

    tbx_dnsc_startup_sized(10);
    init_subnet_list("10.1.2.3");

    for (i = 0; i < (int)(sizeof(t)/sizeof(t[0])); i++) {
        n = acl_ok(t[i].list, t[i].peer);
        snprintf(what, sizeof(what), "acl \"%s\" %s %s", t[i].list, t[i].ok ? "accepts" : "refuses", t[i].peer);
        check(what, n == t[i].ok, n ? "accepted" : "refused");
    }

    //** 150 entries with the peer last
    big[0] = '\0';
    for (i = 0; i < 150; i++) {
        n = strlen(big);
        snprintf(big + n, sizeof(big) - n, "1.1.%d.%d;", i / 100, i % 100);
    }
    n = strlen(big);
    snprintf(big + n, sizeof(big) - n, "10.0.11.91");
    check("acl with 151 entries accepts its last entry", acl_ok(big, "10.0.11.91") == 1, "");
    check("acl with 151 entries refuses others", acl_ok(big, "10.0.11.92") == 0, "");

    for (i = 0; i < (int)(sizeof(bad)/sizeof(bad[0])); i++) {
        snprintf(what, sizeof(what), "acl \"%s\" stops the depot", bad[i]);
        n = acl_refused(self, bad[i], got, sizeof(got));
        check(what, n, got);
    }
    snprintf(what, sizeof(what), "acl \"%s\" is accepted by the --acl run", "10.0.11.0/24");
    n = acl_refused(self, "10.0.11.0/24", got, sizeof(got));
    check(what, (n == 0) && (strncmp(got, "exit", 4) == 0), got);

    tbx_dnsc_shutdown();
}

//************************************************************************
// stats

#define DU_STATS_SIZE 4

//** Child run for the stats checks: adds n_added transfers (id 100+i, start 1000+i, nbytes i, odd ones going out)
//** to a DU_STATS_SIZE history and prints send_stats()'s reply
static int stats_child(int n_added, int start_time, const char *iface)
{
    Config_t cfg;
    interface_t ifc;
    Transfer_stat_t s;
    tbx_ns_t *ns;
    int i;

    memset(&cfg, 0, sizeof(cfg));
    memset(&ifc, 0, sizeof(ifc));
    ifc.hostname = (char *)iface;        //** "depot", or "0.0.0.0" which has to be reported as the host's name
    cfg.server.hostname = "depot";
    cfg.server.iface = &ifc;
    cfg.server.n_iface = 1;
    global_config = &cfg;
    init_stats(DU_STATS_SIZE);
    for (i = 0; i < n_added; i++) {
        memset(&s, 0, sizeof(s));
        s.id = 100 + i;
        s.start = 1000 + i;
        s.nbytes = i;
        s.dir = (i % 2) ? DIR_OUT : DIR_IN;
        strcpy(s.address, "10.0.0.1");
        add_stat(&s);
    }
    ns = tbx_ns_new();
    du_nout = 0;
    send_stats(ns, start_time, apr_time_now() + apr_time_from_sec(10));
    tbx_ns_destroy(ns);
    free_stats();
    fputs(du_out, stdout);
    return(0);
}

//** Runs "self --stats n_added start_time iface" and checks the reply it prints.  The depot has to be named
//** "depot" in every transfer line
static void stats_case(const char *self, int n_added, int start_time, const char *iface)
{
    char out[4096], text[16384], expect[4096], got[256], what[160], *args[6], na[16], st[16], *p, *line;
    char src[64], dst[64];
    pid_t pid;
    int status, fd, n, i, ok, lo, tnow, ts, te, nb, id, fl, nline, used;
    posix_spawn_file_actions_t fa;
    extern char **environ;

    snprintf(out, sizeof(out), "%s/stats_child.out", log_dir);
    snprintf(na, sizeof(na), "%d", n_added);
    snprintf(st, sizeof(st), "%d", start_time);
    posix_spawn_file_actions_init(&fa);
    posix_spawn_file_actions_addopen(&fa, 1, out, O_WRONLY|O_CREAT|O_TRUNC, 0600);
    posix_spawn_file_actions_adddup2(&fa, 1, 2);
    args[0] = (char *)self; args[1] = "--stats"; args[2] = na; args[3] = st; args[4] = (char *)iface; args[5] = NULL;
    snprintf(what, sizeof(what), "stats reply with %d transfers added, newer than %d%s", n_added, start_time,
        (strcmp(iface, "depot") == 0) ? "" : ", 1st interface 0.0.0.0 named as the host");
    if (posix_spawn(&pid, self, &fa, NULL, args, environ) != 0) {
        posix_spawn_file_actions_destroy(&fa);
        check(what, 0, "spawn failed");
        return;
    }
    posix_spawn_file_actions_destroy(&fa);
    waitpid(pid, &status, 0);
    text[0] = '\0';
    fd = open(out, O_RDONLY);
    if (fd >= 0) {
        n = read(fd, text, sizeof(text)-1);
        text[(n > 0) ? n : 0] = '\0';
        close(fd);
    }
    if (!WIFEXITED(status) || (WEXITSTATUS(status) != 0)) {
        snprintf(got, sizeof(got), "child %s %d%s", WIFSIGNALED(status) ? "signal" : "exit",
            WIFSIGNALED(status) ? WTERMSIG(status) : WEXITSTATUS(status), strstr(text, "AddressSanitizer") ? " (AddressSanitizer)" : "");
        check(what, 0, got);
        return;
    }

    //** What it should hold: the newest transfers first, down to the oldest still in the history
    expect[0] = '\0'; used = 0;
    lo = (n_added > DU_STATS_SIZE) ? n_added - DU_STATS_SIZE : 0;
    for (i = n_added - 1; (i >= lo) && (1000 + i > start_time); i--) {
        used += snprintf(expect + used, sizeof(expect) - used, "%s %s %d %d %d 1\n", (i % 2) ? "depot" : "10.0.0.1",
            (i % 2) ? "10.0.0.1" : "depot", 1000 + i, i, 100 + i);
    }

    //** What it holds, with each transfer's end time dropped since it's the time it was added
    ok = 1; nline = 0; used = 0; tnow = -1;
    char have[4096]; have[0] = '\0';
    p = text;
    line = strsep(&p, "\n");
    if ((line == NULL) || (sscanf(line, "%d", &tnow) != 1) || (tnow < 1000000000)) ok = 0;
    while (ok && (p != NULL)) {
        line = strsep(&p, "\n");
        if (line[0] == '\0') break;     //** The blank line that ends the reply
        if (sscanf(line, "%63s %63s %d %d %d %d %d", src, dst, &ts, &te, &nb, &id, &fl) != 7) { ok = 0; break; }
        used += snprintf(have + used, sizeof(have) - used, "%s %s %d %d %d %d\n", src, dst, ts, nb, id, fl);
        nline++;
    }
    if ((p == NULL) || ((p[0] != '\0') && (p[0] != '\n'))) ok = 0;   //** No blank line, or more after it
    if (strcmp(have, expect) != 0) ok = 0;
    snprintf(got, sizeof(got), "%d transfer lines%s", nline, ok ? "" : " (not the expected reply)");
    check(what, ok, got);
}

//** print_allocation() on a made up allocation: the CA id has to list bytes 0-31, IBP_INCR/IBP_DECR records have
//** to show the reference counts they hold, and merge records have a name and no made up reliability or expiration
static void print_checks()
{
    static char buffer[65536];
    static Allocation_manage_ts_t mts[2];
    Allocation_t a;
    Allocation_history_db_t h;
    char *p, *e, got[256];
    int used = 0, i;

    printf("== print\n");
    memset(&a, 0, sizeof(a)); memset(&h, 0, sizeof(h)); memset(mts, 0, sizeof(mts));
    for (i = 0; i < 32; i++) a.creation_cert.u.cid[i] = i;
    a.id = 42; a.expiration = ibp_time_now() + 3600; a.reliability = ALLOC_SOFT; a.type = IBP_BYTEARRAY;
    mts[0].ts.time = ibp_time_now(); mts[0].cmd = IBP_MANAGE; mts[0].subcmd = IBP_DECR;   //** What a decrement leaving 1 read and 2 write refs stores
    mts[0].reliability = 1; mts[0].expiration = 2; mts[0].size = 4096; mts[0].id = 42;
    mts[1].ts.time = ibp_time_now(); mts[1].cmd = IBP_MERGE_ALLOCATE;                       //** What handle_merge stores
    mts[1].size = 4096;
    h.manage_ts = mts; h.n_manage = 2;
    print_allocation(buffer, &used, sizeof(buffer) - 1, &a, &h, 0, CHKSUM_NONE, 0, 0);

    #define DU_LINE(pat) ((p = strstr(buffer, pat)) ? (e = strchr(p, '\n'), snprintf(got, sizeof(got), "%.*s", (int)(e ? e - p : 60), p), 1) : (snprintf(got, sizeof(got), "no line"), 0))
    DU_LINE("Certified by");
    check("the CA id lists bytes 0-31 in order", strstr(got, ".29.30.31)") != NULL, strrchr(got, '(') ? strrchr(got, '(') : got);
    DU_LINE("IBP_DECR");
    check("an IBP_DECR record shows its read and write ref counts, no expiration", strstr(got, "* read refs=1 write refs=2 * 4096 * - * -") != NULL, got);
    DU_LINE("IBP_MERGE_ALLOCATE");
    check("a merge record is named, with no reliability or expiration", (strstr(got, "IBP_MERGE_ALLOCATE") != NULL) && (strstr(got, "* - * 4096 * - * -") != NULL), got);
    #undef DU_LINE
}

static void stats_checks(const char *self)
{
    printf("== stats\n");
    stats_case(self, 0, 1, "depot");       //** Empty history
    stats_case(self, 1, 1, "depot");
    stats_case(self, 3, 1, "depot");       //** Partly full
    stats_case(self, 4, 1, "depot");       //** Full and just wrapped back to slot 0
    stats_case(self, 6, 1, "depot");       //** Wrapped, the newest in the middle
    stats_case(self, 9, 1, "depot");       //** Wrapped twice
    stats_case(self, 6, 1003, "depot");    //** Only the transfers after 1003
    stats_case(self, 3, 1, "0.0.0.0");     //** A 0.0.0.0 1st interface is reported as the host's name
}

int main(int argc, char **argv)
{
    setvbuf(stdout, NULL, _IOLBF, 0);   //** Keep the results printed before a sanitizer abort
    if ((argc > 3) && (strcmp(argv[1], "--stats") == 0)) {    //** Child run for the stats checks
        apr_initialize();
        tbx_log_open("/dev/null", 0);
        return(stats_child(atoi(argv[2]), atoi(argv[3]), (argc > 4) ? argv[4] : "depot"));
    }
    if ((argc > 2) && (strcmp(argv[1], "--acl") == 0)) {    //** Child run for the acl checks: parse the list and exit
        apr_initialize();
        tbx_log_open("/dev/null", 0);
        destroy_subnet_list(new_subnet_list(argv[2]));
        printf("parsed\n");
        return(0);
    }
    if (argc > 1) log_dir = argv[1];
    apr_initialize();
    apr_pool_create(&mpool, NULL);
    tbx_log_open("/dev/null", 0);
    alog_init();
    _alog_init_constants();

    ranges();
    alog_lock_balance();
    alog_cap();
    alog_read();
    picks();
    pending();
    refs();
    {
        tbx_ns_t *ns = tbx_ns_new();
        envelope_checks(ns);
        tbx_ns_destroy(ns);
    }
    acl("/proc/self/exe");
    stats_checks("/proc/self/exe");
    print_checks();

    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchk);
    return((nwrong == 0) ? 0 : 1);
}
