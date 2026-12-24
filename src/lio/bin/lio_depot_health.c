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

//*****************************************************
// lio_depot_health - Runs a short I/O test on every writable RID and looks for the outliers
//
// The depots are checked first.  Each check step is sent to all the depots at once, and the RID
// space inquiries to all of a depot's RIDs at once, so a bad depot or RID only costs its own timeout.
//
// For the test, each depot gets its own set of workers and each worker has its own IBP context limited
// to a single connection.  A request that gets stuck on a bad disk can't then delay, and add to the
// timings of, the requests for the other RIDs.
//
// A test round for a RID has 2 steps:
//     write - Allocate space, do a small write, and then write the rest of the data
//     read  - Do a small read, read everything back and verify it, and remove the allocation
// A depot's RIDs all do the write step before they start on the read step.
//*****************************************************

#define _log_module_index 225

#include <errno.h>
#include <apr_errno.h>
#include <apr_thread_cond.h>
#include <apr_thread_mutex.h>
#include <apr_thread_proc.h>
#include <apr_time.h>
#include <math.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <unistd.h>

#include <gop/gop.h>
#include <gop/opque.h>
#include <ibp/op.h>
#include <ibp/protocol.h>
#include <ibp/types.h>
#include <lio/lio.h>
#include <lio/rs.h>
#include <tbx/apr_pool_wrapper.h>
#include <tbx/assert_result.h>
#include <tbx/chksum.h>
#include <tbx/constructor.h>
#include <tbx/fmttypes.h>
#include <tbx/iniparse.h>
#include <tbx/log.h>
#include <tbx/random.h>
#include <tbx/string_token.h>
#include <tbx/transfer_buffer.h>
#include <tbx/type_malloc.h>

#include "rs.h"

#define DEFAULT_PORT   6714
#define FREE_RESERVE   (1024LL*1024*1024)   //** Most free space that has to be left over after the test
#define SMALL_IO       4096           //** Size of the small read and write
#define MAX_IO         (1024LL*1024*1024)   //** Depots can be configured to refuse allocations of 2Gi or more
#define CHUNK_SIZE     (1024*1024)    //** The bulk I/O is done using requests of this size
#define MIN_PEERS      5              //** Min number of values needed to look for outliers
#define MAX_RID_ERRORS 2              //** Quit testing a RID after this many errors
#define STATUS_SIZE    (1024*1024)    //** Buffer size for the depot's status. The depot limits it to 100KB
#define IDLE_CHECK     apr_time_from_sec(10)  //** Remake an idle connection before timing anything on it
#define FD_RESERVE     256            //** Files used for things other than the depot connections
#define CHECK_HOST_CONN  32           //** Max connections to a depot while checking its RIDs
#define CHECK_TOTAL_CONN 4096         //** Max connections in total while checking the depots

//** What's timed
#define M_ALLOC   0
#define M_SWRITE  1
#define M_WRITE   2
#define M_SREAD   3
#define M_READ    4
#define M_REMOVE  5
#define M_SIZE    6

static char *m_name[M_SIZE] = { "allocate", "small write", "write", "small read", "read", "remove" };

//** RID states
#define RID_OK         0   //** Tested or waiting to be tested
#define RID_READ_ONLY  1   //** Too small so it's read-only
#define RID_FULL       2   //** Not enough free space for the test
#define RID_NO_INQ     3   //** The depot is up but didn't return the RID's space
#define RID_MISSING    4   //** The depot is up but doesn't have the RID
#define RID_UNKNOWN    6   //** Ran out of time before getting the RID's space
#define RID_PENDING    5   //** The depot has the RID listed as pending, so it's not mounted

typedef struct {
    double *v;     //** Sample times in secs
    int n;
    int n_max;     //** Space in v.  It's grown as needed
    double med;    //** Median.  Negative if there are no samples
    double max;
} samples_t;

typedef struct host_s host_t;

typedef struct {
    char *name;
    host_t *host;
    ibp_depot_t *depot;
    int state;
    int64_t total;
    int64_t free;
    int64_t n_corrupt_alloc;  //** Corrupt allocations reported by the depot
    int n_errors;        //** Failed requests.  Doesn't include n_timeout or n_corrupt
    int n_timeout;       //** Requests that timed out
    int n_corrupt;       //** Reads that returned the wrong data
    int n_stall;         //** Requests that worked but took longer than the stall time
    double worst;        //** Longest request that worked
    int worst_metric;
    int err_metric;      //** What failed first
    int err_code;        //** and the IBP error
    samples_t m[M_SIZE];
} rid_t;

typedef struct {         //** A single test stream for a RID
    rid_t *r;
    ibp_capset_t *caps;  //** Current allocation or NULL if none
    int step;            //** Next step to run.  Steps are always done in order
    int written;         //** The data was successfully written
    int seed;            //** Determines the data written
} job_t;

struct host_s {
    char *name;
    int port;
    rid_t **rid;
    int n_rids;
    int max_rids;
    int up;
    int no_status;       //** The depot is up but the status command failed
    int n_tested;
    int n_unreachable;   //** Number of times the depot quit responding during the test
    int n_left;          //** Allocations that weren't removed
    int inq_failed;      //** A RID's space inquiry failed so the depot needs to be probed
    job_t *job;
    int n_jobs;
    int64_t next_item;   //** Next work item: item = step*n_jobs + job
    int64_t n_items;     //** Number of work items.  It's lowered if the test is cut short
    int stopping;        //** The test was cut short and n_items has been lowered
    double med[M_SIZE];  //** Median of the RID medians
    apr_thread_mutex_t *lock;
    apr_thread_cond_t *cond;
};

typedef struct {
    host_t *h;
    ibp_context_t *ic;
    char *buffer;
    apr_time_t last_used;    //** Last successful request. 0 if the connection needs to be checked
    apr_thread_t *thread;
} worker_t;

//** Test options
static int n_rounds = 10;
static int n_streams = 1;
static int n_per_depot = 4;
static int n_parallel = 64;
static int timeout = 15;
static int time_limit = 90;
static int64_t io_size = CHUNK_SIZE;
static int64_t min_rid_size = 1024LL*1024*1024;  //** Anything smaller than this is a read-only RID
static double opt_ratio = 3;
static double opt_sigma = 5;
static double opt_min_diff = 0.100;
static double opt_stall = 3;

//** Shared state
static apr_pool_t *mpool;
static apr_thread_mutex_t *lock;
static apr_thread_cond_t *cond;
static int n_active = 0;
static apr_time_t deadline;
static volatile sig_atomic_t stop_requested = 0;
static char *pattern;         //** 2 chunks of random data
static host_t **host_list = NULL;
static int n_hosts = 0;
static int max_hosts = 0;

//*************************************************************************
// stop_handler - Stop testing, clean up, and print what we have
//    The default action is restored so a 2nd signal kills the program.
//*************************************************************************

static void stop_handler(int sig)
{
    (void)sig;
    stop_requested = 1;
}

//*************************************************************************
// out_of_time - Returns 1 if no more tests should be started
//*************************************************************************

static int out_of_time()
{
    return((stop_requested) || (apr_time_now() > deadline));
}

//*************************************************************************
// host_get - Returns the host structure, making it if needed
//*************************************************************************

static host_t *host_get(const char *name, int port)
{
    host_t *h;
    int i;

    for (i=0; i<n_hosts; i++) {
        if ((host_list[i]->port == port) && (strcmp(host_list[i]->name, name) == 0)) return(host_list[i]);
    }

    if (n_hosts == max_hosts) {
        max_hosts = 2*max_hosts + 16;
        tbx_type_realloc(host_list, host_t *, max_hosts);
    }

    tbx_type_malloc_clear(h, host_t, 1);
    h->name = tbx_stk_strdup(name);
    h->port = port;
    apr_thread_mutex_create(&(h->lock), APR_THREAD_MUTEX_DEFAULT, mpool);
    apr_thread_cond_create(&(h->cond), mpool);
    host_list[n_hosts] = h;
    n_hosts++;

    return(h);
}

//*************************************************************************
// host_add_rid - Adds a RID to the host
//*************************************************************************

static rid_t *host_add_rid(host_t *h, const char *name)
{
    rid_t *r;

    if (h->n_rids == h->max_rids) {
        h->max_rids = 2*h->max_rids + 16;
        tbx_type_realloc(h->rid, rid_t *, h->max_rids);
    }

    tbx_type_malloc_clear(r, rid_t, 1);
    r->name = tbx_stk_strdup(name);
    r->host = h;
    r->depot = ibp_depot_new();
    ibp_depot_set(r->depot, h->name, h->port, ibp_str2rid(r->name));
    h->rid[h->n_rids] = r;
    h->n_rids++;

    return(r);
}

//*************************************************************************
// host_find_rid - Returns the host's RID or NULL if it doesn't have it
//*************************************************************************

static rid_t *host_find_rid(host_t *h, const char *name)
{
    int i;

    for (i=0; i<h->n_rids; i++) {
        if (strcmp(h->rid[i]->name, name) == 0) return(h->rid[i]);
    }
    return(NULL);
}

//*************************************************************************
// hosts_destroy - Frees all the hosts and RIDs
//*************************************************************************

static void hosts_destroy()
{
    host_t *h;
    rid_t *r;
    int i, j, k;

    for (i=0; i<n_hosts; i++) {
        h = host_list[i];
        for (j=0; j<h->n_rids; j++) {
            r = h->rid[j];
            for (k=0; k<M_SIZE; k++) {
                if (r->m[k].v) tbx_free(r->m[k].v);
            }
            ibp_depot_destroy(r->depot);
            tbx_free(r->name);
            tbx_free(r);
        }
        if (h->rid) tbx_free(h->rid);
        if (h->job) tbx_free(h->job);
        tbx_free(h->name);
        tbx_free(h);
    }
    if (host_list) tbx_free(host_list);
}

//*************************************************************************
// host_probe - Checks if the depot is responding.  If rlist is provided it's
//    filled in with the depot's RIDs.  Returns 1 if the depot is up.
//*************************************************************************

static int host_probe(worker_t *w, ibp_ridlist_t *rlist)
{
    gop_op_status_t status;
    ibp_ridlist_t *rl;
    ibp_depot_t *depot;

    rl = (rlist) ? rlist : ibp_ridlist_create();
    depot = ibp_depot_new();
    ibp_depot_set(depot, w->h->name, w->h->port, ibp_str2rid("0"));
    status = gop_sync_exec_status(ibp_query_resources_gop(w->ic, depot, rl, timeout));
    ibp_depot_destroy(depot);
    if (!rlist) ibp_ridlist_destroy(rl);

    w->last_used = (status.op_status == OP_STATE_SUCCESS) ? apr_time_now() : 0;
    return((status.op_status == OP_STATE_SUCCESS) ? 1 : 0);
}

//*************************************************************************
// rid_set_space - Stores the RID's space and determines if it can be tested
//*************************************************************************

static void rid_set_space(rid_t *r, int64_t total, int64_t nfree)
{
    int64_t reserve = (min_rid_size < FREE_RESERVE) ? min_rid_size : FREE_RESERVE;  //** Small RIDs can't spare the full amount

    r->total = total;
    r->free = nfree;
    if (total < min_rid_size) {
        r->state = RID_READ_ONLY;
    } else if (nfree < reserve + n_rounds*n_streams*io_size) {  //** The depot keeps removed allocations for a while
        r->state = RID_FULL;
    } else {
        r->state = RID_OK;
    }
}

//*************************************************************************
// host_status_parse - Gets the state of all the RIDs from the depot's version command
//    output, which is what get_version prints.  If all_rids is set then every RID the depot
//    has is added. Otherwise only the RIDs already on the list are updated.
//*************************************************************************

static void host_status_parse(host_t *h, char *buffer, int all_rids)
{
    char *line, *next, *name, *p, *bstate;
    rid_t *r;
    char rid[128];
    int64_t total, nfree, corrupt;
    int i, fin;

    for (i=0; i<h->n_rids; i++) h->rid[i]->state = RID_MISSING;

    for (line = buffer; line != NULL; line = next) {
        next = strchr(line, '\n');
        if (next) {
            *next = '\0';
            next++;
        }

        if (strncmp(line, "Pending RID list: ", 18) == 0) {  //** RIDs having problems
            for (name = tbx_stk_string_token(line + 18, " ", &bstate, &fin); name[0] != '\0'; name = tbx_stk_string_token(NULL, " ", &bstate, &fin)) {
                r = host_find_rid(h, name);
                if ((!r) && (all_rids)) r = host_add_rid(h, name);
                if (r) r->state = RID_PENDING;
                if (fin) break;
            }
        } else if (sscanf(line, "RID: %127s Max: " I64T, rid, &total) == 2) {
            p = strstr(line, " Free: ");
            if ((!p) || (sscanf(p, " Free: " I64T, &nfree) != 1)) continue;
            corrupt = 0;
            p = strstr(line, " Corrupt count: ");
            if (p) sscanf(p, " Corrupt count: " I64T, &corrupt);

            r = host_find_rid(h, rid);
            if ((!r) && (all_rids)) r = host_add_rid(h, rid);
            if (!r) continue;
            rid_set_space(r, total, nfree);
            r->n_corrupt_alloc = corrupt;
        }
    }
}

//*************************************************************************
// check_context_create - Makes the IBP context used to check the depots.
//    Each request gets its own connection so one stuck on a bad depot or RID
//    doesn't hold up the requests queued behind it.
//*************************************************************************

static ibp_context_t *check_context_create()
{
    ibp_context_t *ic;
    tbx_inip_file_t *ifd;
    char text[512];

    snprintf(text, sizeof(text), "[ibp]\nmax_retry=1\nmin_host_conn=1\nmax_host_conn=%d\nmax_workload_conn=1\nmax_connections=%d\ndead_disable=1\n",
             CHECK_HOST_CONN, CHECK_TOTAL_CONN);
    ifd = tbx_inip_string_read(text, 1);
    FATAL_UNLESS(ifd != NULL);
    ic = ibp_context_create();
    ibp_config_load(ic, ifd, "ibp");
    tbx_inip_destroy(ifd);

    return(ic);
}

//*************************************************************************
// hosts_probe - Checks if the depots are responding, all at once.  Each gop is
//    tagged with the depot's slot.  If rlist is provided it's filled in with
//    each depot's RIDs.  Sets h->up for each depot.
//*************************************************************************

static void hosts_probe(ibp_context_t *ic, host_t **hl, int n, ibp_ridlist_t **rlist)
{
    gop_opque_t *q;
    gop_op_generic_t *gop;
    ibp_depot_t **depot;
    ibp_ridlist_t **rl;
    int i;

    if (n == 0) return;

    tbx_type_malloc_clear(depot, ibp_depot_t *, n);
    tbx_type_malloc_clear(rl, ibp_ridlist_t *, n);
    q = gop_opque_new();
    for (i=0; i<n; i++) {
        rl[i] = (rlist) ? rlist[i] : ibp_ridlist_create();
        depot[i] = ibp_depot_new();
        ibp_depot_set(depot[i], hl[i]->name, hl[i]->port, ibp_str2rid("0"));
        gop = ibp_query_resources_gop(ic, depot[i], rl[i], timeout);
        gop_set_myid(gop, i);
        gop_opque_add(q, gop);
    }

    opque_start_execution(q);
    while ((gop = opque_waitany(q)) != NULL) {
        i = gop_get_myid(gop);
        hl[i]->up = (gop_get_status(gop).op_status == OP_STATE_SUCCESS) ? 1 : 0;
        gop_free(gop, OP_DESTROY);
    }
    gop_opque_free(q, OP_DESTROY);

    for (i=0; i<n; i++) {
        ibp_depot_destroy(depot[i]);
        if (!rlist) ibp_ridlist_destroy(rl[i]);
    }
    tbx_free(depot);
    tbx_free(rl);
}

//*************************************************************************
// hosts_status - Gets the depots' status, all at once.  A depot whose status
//    fails is flagged with no_status.
//*************************************************************************

static void hosts_status(ibp_context_t *ic, host_t **hl, int n, int *all_rids)
{
    gop_opque_t *q;
    gop_op_generic_t *gop;
    ibp_depot_t **depot;
    char **buffer;
    int i;

    if (n == 0) return;

    tbx_type_malloc_clear(depot, ibp_depot_t *, n);
    tbx_type_malloc_clear(buffer, char *, n);
    q = gop_opque_new();
    for (i=0; i<n; i++) {
        tbx_type_malloc_clear(buffer[i], char, STATUS_SIZE);
        depot[i] = ibp_depot_new();
        ibp_depot_set(depot[i], hl[i]->name, hl[i]->port, ibp_str2rid("0"));
        gop = ibp_version_gop(ic, depot[i], buffer[i], STATUS_SIZE, timeout);
        gop_set_myid(gop, i);
        gop_opque_add(q, gop);
    }

    opque_start_execution(q);
    while ((gop = opque_waitany(q)) != NULL) {
        i = gop_get_myid(gop);
        if (gop_get_status(gop).op_status == OP_STATE_SUCCESS) {
            buffer[i][STATUS_SIZE-1] = '\0';
            host_status_parse(hl[i], buffer[i], all_rids[i]);
        } else {
            hl[i]->no_status = 1;
        }
        gop_free(gop, OP_DESTROY);
    }
    gop_opque_free(q, OP_DESTROY);

    for (i=0; i<n; i++) {
        ibp_depot_destroy(depot[i]);
        tbx_free(buffer[i]);
    }
    tbx_free(depot);
    tbx_free(buffer);
}

//*************************************************************************
// hosts_inquire_rids - Gets the space for each RID using individual requests.
//    This is only used if the depot is up but its status failed. That can happen
//    if a single bad disk is blocking the depot from making the list.  All the
//    requests are done at once, each tagged with its slot in the RID list, so a
//    stuck RID doesn't delay the others.  The depots with a failed request are
//    probed again to see if it's the depot or the RID.
//*************************************************************************

static void hosts_inquire_rids(ibp_context_t *ic, host_t **hl, int n)
{
    gop_opque_t *q;
    gop_op_generic_t *gop;
    gop_op_status_t status;
    ibp_depotinfo_t *di;
    rid_t **rl, *r;
    host_t **failed;
    int i, j, n_rids, n_failed;

    for (n_rids=0, i=0; i<n; i++) n_rids += hl[i]->n_rids;
    if (n_rids == 0) return;

    tbx_type_malloc_clear(rl, rid_t *, n_rids);
    tbx_type_malloc_clear(di, ibp_depotinfo_t, n_rids);
    tbx_type_malloc_clear(failed, host_t *, n);
    q = gop_opque_new();
    for (n_rids=0, i=0; i<n; i++) {
        for (j=0; j<hl[i]->n_rids; j++) {
            r = hl[i]->rid[j];
            if (out_of_time()) {
                r->state = RID_UNKNOWN;
                continue;
            }
            rl[n_rids] = r;
            gop = ibp_depot_inq_gop(ic, r->depot, "ibp", &(di[n_rids]), timeout);
            gop_set_myid(gop, n_rids);
            gop_opque_add(q, gop);
            n_rids++;
        }
    }

    if (n_rids > 0) {
        opque_start_execution(q);
        while ((gop = opque_waitany(q)) != NULL) {
            i = gop_get_myid(gop);
            r = rl[i];
            status = gop_get_status(gop);
            if (status.op_status == OP_STATE_SUCCESS) {
                rid_set_space(r, di[i].TotalConfigured, di[i].SoftAllocable);
            } else {
                r->state = (status.error_code == IBP_E_INVALID_RID) ? RID_MISSING : RID_NO_INQ;
                r->err_code = status.error_code;
                r->host->inq_failed = 1;
            }
            gop_free(gop, OP_DESTROY);
        }
    }
    gop_opque_free(q, OP_DESTROY);

    //** See if it's the depot and not the RIDs
    for (n_failed=0, i=0; i<n; i++) {
        if (hl[i]->inq_failed) failed[n_failed++] = hl[i];
    }
    hosts_probe(ic, failed, n_failed, NULL);

    tbx_free(rl);
    tbx_free(di);
    tbx_free(failed);
}

//*************************************************************************
// hosts_check - Checks that the depots are up and gets the state of their RIDs.
//    Each step is done for all the depots at once.
//*************************************************************************

static void hosts_check()
{
    ibp_context_t *ic;
    ibp_ridlist_t **rlist;
    host_t **hl, *h;
    int *all_rids, *up_all;
    int i, j, n;
    char name[256];

    ic = check_context_create();
    tbx_type_malloc_clear(up_all, int, n_hosts);
    tbx_type_malloc_clear(rlist, ibp_ridlist_t *, n_hosts);
    tbx_type_malloc_clear(all_rids, int, n_hosts);
    tbx_type_malloc_clear(hl, host_t *, n_hosts);
    for (i=0; i<n_hosts; i++) {
        rlist[i] = ibp_ridlist_create();
        all_rids[i] = (host_list[i]->n_rids == 0) ? 1 : 0;
    }

    //** Probe them all and get the status of those that are up
    hosts_probe(ic, host_list, n_hosts, rlist);
    for (n=0, i=0; i<n_hosts; i++) {
        if (!host_list[i]->up) continue;
        up_all[n] = all_rids[i];
        hl[n++] = host_list[i];
    }
    hosts_status(ic, hl, n, up_all);

    //** For those that didn't return their status, see if they're still up
    for (n=0, i=0; i<n_hosts; i++) {
        if ((host_list[i]->up) && (host_list[i]->no_status)) hl[n++] = host_list[i];
    }
    hosts_probe(ic, hl, n, NULL);

    //** and get the space for each RID on those that are
    for (n=0, i=0; i<n_hosts; i++) {
        h = host_list[i];
        if ((!h->up) || (!h->no_status)) continue;
        if (all_rids[i]) {
            for (j=0; j<ibp_ridlist_size_get(rlist[i]); j++) {
                host_add_rid(h, ibp_rid2str(ibp_ridlist_element_get(rlist[i], j), name));
            }
        }
        hl[n++] = h;
    }
    hosts_inquire_rids(ic, hl, n);

    for (i=0; i<n_hosts; i++) ibp_ridlist_destroy(rlist[i]);
    tbx_free(rlist);
    tbx_free(all_rids);
    tbx_free(up_all);
    tbx_free(hl);
    ibp_context_destroy(ic);
}

//*************************************************************************
// rid_exec - Runs the request and updates the RID's counters. The time taken is
//    added to dt. Returns 0 if it worked.
//*************************************************************************

static int rid_exec(worker_t *w, rid_t *r, int metric, gop_op_generic_t *gop, double *dt)
{
    gop_op_status_t status;
    apr_time_t start;
    double t;
    int up;

    start = apr_time_now();
    status = gop_sync_exec_status(gop);
    t = (double)(apr_time_now() - start) / APR_USEC_PER_SEC;

    if (status.op_status == OP_STATE_SUCCESS) {
        w->last_used = apr_time_now();
        *dt += t;
        apr_thread_mutex_lock(r->host->lock);
        if (t > r->worst) {
            r->worst = t;
            r->worst_metric = metric;
        }
        if (t >= opt_stall) r->n_stall++;
        apr_thread_mutex_unlock(r->host->lock);
        return(0);
    }

    //** See if the problem is the RID or the whole depot.  This also gives us a fresh connection
    up = host_probe(w, NULL);

    apr_thread_mutex_lock(r->host->lock);
    if (!up) {
        r->host->n_unreachable++;
    } else {
        if (r->n_errors + r->n_timeout + r->n_corrupt == 0) {
            r->err_metric = metric;
            r->err_code = status.error_code;
        }
        if (t >= 0.9*timeout) {
            r->n_timeout++;
        } else {
            r->n_errors++;
        }
    }
    apr_thread_mutex_unlock(r->host->lock);

    return(1);
}

//*************************************************************************
// host_gone - Returns 1 if the depot has quit responding too many times to keep using it.
//    The host lock should be held.
//*************************************************************************

static int host_gone(host_t *h)
{
    return((h->n_unreachable > n_per_depot) ? 1 : 0);
}

//*************************************************************************
// rid_skip - Returns 1 if the RID should no longer be tested
//*************************************************************************

static int rid_skip(rid_t *r)
{
    int skip;

    apr_thread_mutex_lock(r->host->lock);
    skip = ((r->n_timeout > 0) || (r->n_errors + r->n_corrupt >= MAX_RID_ERRORS) ||
            (host_gone(r->host))) ? 1 : 0;
    apr_thread_mutex_unlock(r->host->lock);

    return(skip);
}

//*************************************************************************
// add_sample - Adds a time to the RID
//*************************************************************************

static void add_sample(rid_t *r, int metric, double dt)
{
    samples_t *m = &(r->m[metric]);

    apr_thread_mutex_lock(r->host->lock);
    if (m->n == m->n_max) {
        m->n_max = 2*m->n_max + 16;
        tbx_type_realloc(m->v, double, m->n_max);
    }
    m->v[m->n] = dt;
    m->n++;
    apr_thread_mutex_unlock(r->host->lock);
}

//*************************************************************************
// job_data - Returns the data that belongs at the given offset.  It's different for each round
//*************************************************************************

static char *job_data(job_t *j, int64_t offset)
{
    int64_t round = j->step / 2;

    return(pattern + (((int64_t)j->seed * 4099 + round * 65537 + (offset / CHUNK_SIZE) * 257) % CHUNK_SIZE));
}

//*************************************************************************
// job_write_step - Makes an allocation and fills it with data
//*************************************************************************

static void job_write_step(worker_t *w, job_t *j)
{
    ibp_attributes_t attr;
    tbx_tbuf_t tbuf;
    rid_t *r = j->r;
    int64_t off, len;
    double dt;

    j->written = 0;
    if (out_of_time() || rid_skip(r)) return;

    //** The allocations expire shortly after the test in case we get killed
    ibp_attributes_set(&attr, time_limit + 1800, IBP_HARD, IBP_BYTEARRAY);
    j->caps = ibp_capset_new();
    dt = 0;
    if (rid_exec(w, r, M_ALLOC, ibp_alloc_gop(w->ic, j->caps, io_size, r->depot, &attr, CHKSUM_DEFAULT, 0, timeout), &dt) != 0) {
        ibp_capset_destroy(j->caps);
        j->caps = NULL;
        return;
    }
    add_sample(r, M_ALLOC, dt);

    tbx_tbuf_single(&tbuf, SMALL_IO, job_data(j, 0));
    dt = 0;
    if (rid_exec(w, r, M_SWRITE, ibp_write_gop(w->ic, ibp_cap_get(j->caps, IBP_WRITECAP), 0, &tbuf, 0, SMALL_IO, timeout), &dt) != 0) return;
    add_sample(r, M_SWRITE, dt);

    dt = 0;
    for (off=0; off<io_size; off += len) {
        if (out_of_time()) return;
        len = ((io_size-off) > CHUNK_SIZE) ? CHUNK_SIZE : io_size - off;
        tbx_tbuf_single(&tbuf, len, job_data(j, off));
        if (rid_exec(w, r, M_WRITE, ibp_write_gop(w->ic, ibp_cap_get(j->caps, IBP_WRITECAP), off, &tbuf, 0, len, timeout), &dt) != 0) return;
    }
    add_sample(r, M_WRITE, dt);
    j->written = 1;
}

//*************************************************************************
// job_verify - Reads a range and checks the data. Returns 0 if it's good
//*************************************************************************

static int job_verify(worker_t *w, job_t *j, int metric, int64_t off, int64_t len, double *dt)
{
    tbx_tbuf_t tbuf;
    rid_t *r = j->r;

    memset(w->buffer, 0, len);
    tbx_tbuf_single(&tbuf, len, w->buffer);
    if (rid_exec(w, r, metric, ibp_read_gop(w->ic, ibp_cap_get(j->caps, IBP_READCAP), off, &tbuf, 0, len, timeout), dt) != 0) return(1);
    if (memcmp(w->buffer, job_data(j, off), len) == 0) return(0);

    apr_thread_mutex_lock(r->host->lock);
    if (r->n_errors + r->n_timeout + r->n_corrupt == 0) r->err_metric = metric;
    r->n_corrupt++;
    apr_thread_mutex_unlock(r->host->lock);
    return(1);
}

//*************************************************************************
// job_abandon - Forgets about the job's allocation, if there is one, without removing it.
//    The depot removes it when it expires.
//*************************************************************************

static void job_abandon(job_t *j)
{
    host_t *h = j->r->host;

    if (j->caps == NULL) return;

    ibp_capset_destroy(j->caps);
    j->caps = NULL;

    apr_thread_mutex_lock(h->lock);
    h->n_left++;
    apr_thread_mutex_unlock(h->lock);
}

//*************************************************************************
// job_read_step - Reads the data back and removes the allocation
//*************************************************************************

static void job_read_step(worker_t *w, job_t *j)
{
    rid_t *r = j->r;
    int64_t off, len;
    double dt;

    if (j->caps == NULL) return;

    if ((j->written) && (!out_of_time()) && (!rid_skip(r))) {
        dt = 0;
        if (job_verify(w, j, M_SREAD, 0, SMALL_IO, &dt) != 0) goto cleanup;
        add_sample(r, M_SREAD, dt);

        dt = 0;
        for (off=0; off<io_size; off += len) {
            if (out_of_time()) goto cleanup;
            len = ((io_size-off) > CHUNK_SIZE) ? CHUNK_SIZE : io_size - off;
            if (job_verify(w, j, M_READ, off, len, &dt) != 0) goto cleanup;
        }
        add_sample(r, M_READ, dt);
    }

cleanup:
    dt = 0;
    if ((w->last_used == 0) ||   //** The depot isn't responding so there's no point in waiting on it again
        (rid_exec(w, r, M_REMOVE, ibp_remove_gop(w->ic, ibp_cap_get(j->caps, IBP_MANAGECAP), timeout), &dt) != 0)) {
        job_abandon(j);
        return;
    }
    add_sample(r, M_REMOVE, dt);

    ibp_capset_destroy(j->caps);
    j->caps = NULL;
}

//*************************************************************************
// test_thread - Runs the tests for a depot
//*************************************************************************

static void *test_thread(apr_thread_t *th, void *arg)
{
    worker_t *w = arg;
    host_t *h = w->h;
    job_t *j;
    int64_t item, n_round;
    int step, up, gone;

    (void)th;

    n_round = 2*h->n_jobs;
    for (;;) {
        //** Get the next item and wait for the job's previous step to finish
        apr_thread_mutex_lock(h->lock);
        if ((!h->stopping) && (out_of_time() || host_gone(h))) {  //** Just finish the current round to clean up its allocations
            h->stopping = 1;
            h->n_items = ((h->next_item + n_round - 1) / n_round) * n_round;
        }
        item = h->next_item;
        if (item >= h->n_items) {
            apr_thread_mutex_unlock(h->lock);
            break;
        }
        h->next_item++;
        j = &(h->job[item % h->n_jobs]);
        step = item / h->n_jobs;
        while (j->step != step) apr_thread_cond_wait(h->cond, h->lock);
        gone = host_gone(h);
        apr_thread_mutex_unlock(h->lock);
        if (gone) job_abandon(j);

        //** Nothing to do if we've run out of time and there's no allocation to remove
        if ((j->caps) || ((!out_of_time()) && (!rid_skip(j->r)))) {
            //** Limit how much we do at once
            apr_thread_mutex_lock(lock);
            while (n_active >= n_parallel) apr_thread_cond_wait(cond, lock);
            n_active++;
            apr_thread_mutex_unlock(lock);

            //** We don't want to time making the connection
            up = 1;
            if (apr_time_now() > w->last_used + IDLE_CHECK) {
                up = host_probe(w, NULL);
                if (!up) {
                    apr_thread_mutex_lock(h->lock);
                    h->n_unreachable++;
                    apr_thread_mutex_unlock(h->lock);
                }
            }

            if (!up) {
                job_abandon(j);
            } else if ((step % 2) == 0) {
                job_write_step(w, j);
            } else {
                job_read_step(w, j);
            }

            apr_thread_mutex_lock(lock);
            n_active--;
            apr_thread_cond_signal(cond);
            apr_thread_mutex_unlock(lock);
        }

        apr_thread_mutex_lock(h->lock);
        j->step++;
        apr_thread_cond_broadcast(h->cond);
        apr_thread_mutex_unlock(h->lock);
    }

    return(NULL);
}

//*************************************************************************
// workers_create - Makes the workers for the host
//*************************************************************************

static void workers_create(worker_t *w, int n, host_t *h)
{
    tbx_inip_file_t *ifd;
    int i;

    //** A retry would hide the problem and we do our own checks for a dead depot
    ifd = tbx_inip_string_read("[ibp]\nmax_retry=1\nmin_host_conn=1\nmax_host_conn=1\ndead_disable=1\n", 1);
    FATAL_UNLESS(ifd != NULL);

    for (i=0; i<n; i++) {
        w[i].h = h;
        w[i].ic = ibp_context_create();
        ibp_config_load(w[i].ic, ifd, "ibp");
        tbx_type_malloc(w[i].buffer, char, CHUNK_SIZE);
    }

    tbx_inip_destroy(ifd);
}

//*************************************************************************
// workers_run - Runs the routine on all the workers and waits for them to finish
//*************************************************************************

static void workers_run(worker_t *w, int n, apr_thread_start_t fn)
{
    apr_status_t dummy;
    int i;

    for (i=0; i<n; i++) {
        assert_result(apr_thread_create(&(w[i].thread), NULL, fn, &(w[i]), mpool), APR_SUCCESS);
    }
    for (i=0; i<n; i++) apr_thread_join(&dummy, w[i].thread);
}

//*************************************************************************
// workers_destroy - Destroys the workers
//*************************************************************************

static void workers_destroy(worker_t *w, int n)
{
    int i;

    for (i=0; i<n; i++) {
        ibp_context_destroy(w[i].ic);
        tbx_free(w[i].buffer);
    }
    tbx_free(w);
}

//*************************************************************************
// load_config_rids - Gets the RIDs from the LStore resource service
//    Only those marked as up are added.  The others are just counted.
//*************************************************************************

static int load_config_rids(int *n_status)
{
    lio_rs_mapping_notify_t notify;
    tbx_inip_file_t *kf;
    tbx_inip_group_t *ig;
    tbx_inip_element_t *ele;
    char *config, *key, *value, *ds_key, *host, *p, *rid;
    int status, port;

    memset(&notify, 0, sizeof(notify));
    notify.lock = lock;
    notify.cond = cond;
    rs_register_mapping_updates(lio_gc->rs, &notify);
    config = rs_get_rid_config(lio_gc->rs);
    rs_unregister_mapping_updates(lio_gc->rs, &notify);
    if (config == NULL) return(1);

    kf = tbx_inip_string_read(config, 1);
    tbx_free(config);
    if (kf == NULL) return(1);

    for (ig = tbx_inip_group_first(kf); ig != NULL; ig = tbx_inip_group_next(ig)) {
        if (strcmp(tbx_inip_group_get(ig), "rid") != 0) continue;
        status = 0;
        ds_key = NULL;
        for (ele = tbx_inip_ele_first(ig); ele != NULL; ele = tbx_inip_ele_next(ele)) {
            key = tbx_inip_ele_get_key(ele);
            value = tbx_inip_ele_get_value(ele);
            if ((key == NULL) || (value == NULL)) continue;
            if (strcmp(key, "ds_key") == 0) ds_key = value;
            if (strcmp(key, "status") == 0) status = atoi(value);
        }
        if (ds_key == NULL) continue;
        if ((status < 0) || (status > 3)) status = 3;
        n_status[status]++;
        if (status != RS_STATUS_UP) continue;

        //** Format is host:port/rid
        host = tbx_stk_strdup(ds_key);
        rid = strrchr(host, '/');
        if (rid) {
            *rid = '\0';
            rid++;
            port = DEFAULT_PORT;
            p = strrchr(host, ':');
            if (p) {
                *p = '\0';
                port = atoi(p+1);
            }
            host_add_rid(host_get(host, port), rid);
        }
        tbx_free(host);
    }

    tbx_inip_destroy(kf);
    return(0);
}

//*************************************************************************
// Sorting helpers
//*************************************************************************

static int cmp_double(const void *a, const void *b)
{
    double x = *(const double *)a;
    double y = *(const double *)b;
    return((x < y) ? -1 : ((x > y) ? 1 : 0));
}

static int cmp_host(const void *a, const void *b)
{
    return(strverscmp((*(host_t **)a)->name, (*(host_t **)b)->name));
}

static int cmp_rid(const void *a, const void *b)
{
    return(strverscmp((*(rid_t **)a)->name, (*(rid_t **)b)->name));
}

//*************************************************************************
// percentile - Returns the percentile from the sorted list. Negative if the list is empty
//*************************************************************************

static double percentile(double *v, int n, double p)
{
    double x;
    int i;

    if (n == 0) return(-1);
    x = p * (n-1);
    i = x;
    if (i >= n-1) return(v[n-1]);
    return(v[i] + (x-i)*(v[i+1] - v[i]));
}

//*************************************************************************
// group_t - Describes what's normal for a group of times.
//    The times are compared using logs because they're always positive and
//    have a long tail.
//*************************************************************************

typedef struct {
    int n;
    double med;
    double sigma;   //** Robust standard deviation of the log
    double p95;
    double max;
} group_t;

static group_t group_make(double *v, int n)
{
    group_t g;
    double *d;
    int i;

    memset(&g, 0, sizeof(g));
    g.n = n;
    g.med = -1;
    if (n == 0) return(g);

    qsort(v, n, sizeof(double), cmp_double);
    g.med = percentile(v, n, 0.5);
    g.p95 = percentile(v, n, 0.95);
    g.max = v[n-1];

    tbx_type_malloc(d, double, n);
    for (i=0; i<n; i++) d[i] = fabs(log(v[i]/g.med));
    qsort(d, n, sizeof(double), cmp_double);
    g.sigma = 1.4826 * percentile(d, n, 0.5);
    tbx_free(d);

    return(g);
}

//*************************************************************************
// group_outlier - Returns 1 if the time is much slower than the group
//*************************************************************************

static int group_outlier(group_t *g, double v)
{
    if ((g->n < MIN_PEERS) || (v < 0)) return(0);
    if (v < g->med + opt_min_diff) return(0);
    if (v < g->med * opt_ratio) return(0);
    return((log(v/g->med) >= opt_sigma * g->sigma) ? 1 : 0);
}

//*************************************************************************
// time_str - Pretty prints the time
//*************************************************************************

static char *time_str(double t, char *buf)
{
    if (t < 0) {
        strcpy(buf, "-");
    } else if (t < 0.01) {
        sprintf(buf, "%.2lfms", 1000*t);
    } else if (t < 1) {
        sprintf(buf, "%.0lfms", 1000*t);
    } else {
        sprintf(buf, "%.1lfs", t);
    }
    return(buf);
}

//*************************************************************************
// error_str - Returns a description of the IBP error
//*************************************************************************

static char *error_str(int err, char *buf)
{
    const char *e = NULL;

    switch (err) {
    case IBP_E_CAP_NOT_FOUND: e = "allocation not found"; break;
    case IBP_E_FILE_OPEN: e = "can't open the file"; break;
    case IBP_E_FILE_READ: e = "file read error"; break;
    case IBP_E_FILE_WRITE: e = "file write error"; break;
    case IBP_E_FILE_ACCESS: e = "can't access the file"; break;
    case IBP_E_FILE_SEEK_ERROR: e = "file seek error"; break;
    case IBP_E_WOULD_EXCEED_LIMIT: e = "can't make the allocation or I/O beyond its end"; break;
    case IBP_E_LONG_DURATION: e = "allocation duration is too long"; break;
    case IBP_E_INVALID_RID: e = "the depot doesn't have the RID"; break;
    case IBP_E_CHKSUM: e = "checksum error"; break;
    case IBP_E_OUT_OF_SOCKETS: e = "the depot is too busy"; break;
    }

    if (e) {
        sprintf(buf, " - %s (IBP error %d)", e, err);
    } else if (err < 0) {
        sprintf(buf, " - IBP error %d", err);
    } else {
        buf[0] = '\0';
    }
    return(buf);
}

//*************************************************************************
// print_table_row - Prints the times for a depot or RID
//*************************************************************************

static void print_table_row(const char *host, const char *rid, double *t)
{
    char buf[64];
    int k;

    printf("%-30s %-10s", host, rid);
    for (k=0; k<M_SIZE; k++) printf(" %11s", time_str(t[k], buf));
    printf("\n");
}

//*************************************************************************
// report_rid - Prints the RID's problems. Returns 1 if it has any
//*************************************************************************

static int report_rid(rid_t *r, group_t *all, group_t *peers)
{
    char b1[128], b2[64];
    const char *verdict;
    int k, slow, n_slow, bad;
    int is_slow[M_SIZE];

    bad = ((r->state != RID_OK) || (r->n_errors + r->n_timeout + r->n_corrupt > 0)) ? 1 : 0;

    //** A RID has to stand out from both the other RIDs on the depot and all the RIDs.
    //** If it's only slow compared to all the RIDs then the problem is with the depot.
    n_slow = 0;
    for (k=0; k<M_SIZE; k++) {
        slow = 0;
        if (group_outlier(&(all[k]), r->m[k].med)) {
            slow = (peers[k].n < MIN_PEERS) ? 1 : group_outlier(&(peers[k]), r->m[k].med);
        }
        is_slow[k] = slow;
        n_slow += slow;
    }

    if ((!bad) && (n_slow == 0) && (r->n_stall == 0)) return(0);

    verdict = (bad) ? "FAILED" : ((r->n_stall > 0) ? "STALLS" : "SLOW");
    printf("  %-6s  %s:%d RID %s\n", verdict, r->host->name, r->host->port, r->name);
    if (r->state == RID_MISSING) printf("            The depot is up but doesn't have this RID\n");
    if (r->state == RID_PENDING) printf("            The depot is up but the RID isn't mounted. It's on the depot's pending list\n");
    if (r->state == RID_NO_INQ) printf("            The depot is up but the RID's space inquiry failed%s\n", error_str(r->err_code, b1));
    if (r->n_corrupt) printf("            Wrong data returned: %d\n", r->n_corrupt);
    if (r->n_timeout) printf("            Requests with no answer in %d secs: %d\n", timeout, r->n_timeout);
    if (r->n_errors) printf("            Failed requests: %d\n", r->n_errors);
    if (r->n_errors + r->n_timeout + r->n_corrupt > 0) {
        printf("            First problem was with: %s%s\n", m_name[r->err_metric], error_str(r->err_code, b1));
    }
    if (r->n_stall) {
        printf("            Requests taking over %s: %d   Longest: %s (%s)\n", time_str(opt_stall, b1), r->n_stall,
               time_str(r->worst, b2), m_name[r->worst_metric]);
    }
    if (r->n_corrupt_alloc) printf("            Corrupt allocations reported by the depot: " I64T "\n", r->n_corrupt_alloc);
    for (k=0; k<M_SIZE; k++) {
        if (!is_slow[k]) continue;
        printf("            Slow %s: %s which is %.1lfx the typical RID (%s)", m_name[k], time_str(r->m[k].med, b1),
               r->m[k].med/all[k].med, time_str(all[k].med, b2));
        if ((n_hosts > 1) && (peers[k].n >= MIN_PEERS)) {
            printf(" and %.1lfx those on its depot (%s)", r->m[k].med/peers[k].med, time_str(peers[k].med, b2));
        }
        printf("\n");
    }

    return(1);
}

//*************************************************************************
// report_corrupt - Prints the RIDs with corrupt allocations.  This comes from the depot's status
//    so it includes the RIDs that were skipped.
//*************************************************************************

static void report_corrupt()
{
    host_t *h;
    rid_t *r;
    char depot[300];
    int i, j, n, n_unknown;

    n = n_unknown = 0;
    printf("\nRIDs with corrupt allocations\n");
    for (i=0; i<n_hosts; i++) {
        h = host_list[i];
        if ((!h->up) || (h->no_status)) {
            n_unknown++;
            continue;
        }
        for (j=0; j<h->n_rids; j++) {
            r = h->rid[j];
            if (r->n_corrupt_alloc <= 0) continue;
            if (n == 0) printf("  %-34s %-10s %s\n", "Depot", "RID", "Corrupt allocations");
            snprintf(depot, sizeof(depot), "%s:%d", h->name, h->port);
            printf("  %-34s %-10s " I64T "\n", depot, r->name, r->n_corrupt_alloc);
            n++;
        }
    }
    if (n == 0) printf("  None\n");
    if (n_unknown) printf("  NOTE: Not known for %d depot(s) because they didn't return their status\n", n_unknown);
}

//*************************************************************************
// report - Analyzes the results and prints them. Returns the number of problems.
//    n_untested is the number of RIDs that should have been tested but didn't finish a single round.
//*************************************************************************

static int report(int show_depots, int show_rids, int show_corrupt, int *n_untested)
{
    group_t all[M_SIZE], depots[M_SIZE], *peers;
    host_t *h;
    rid_t *r;
    double *v, t[M_SIZE];
    char b1[64], b2[64], b3[64], b4[64], b5[64];
    int64_t corrupt;
    int i, j, k, n, n_rids, n_up, n_tested, n_complete, n_ro, n_full, n_problems, n_bad_depots, n_corrupt, n_missed, n_partial, n_left, slow;

    //** Get the counts and the medians
    n_rids = n_up = n_tested = n_complete = n_ro = n_full = n_corrupt = n_missed = n_partial = n_left = 0;
    corrupt = 0;
    for (i=0; i<n_hosts; i++) {
        h = host_list[i];
        n_rids += h->n_rids;
        n_left += h->n_left;
        if (!h->up) continue;
        n_up++;
        for (j=0; j<h->n_rids; j++) {
            r = h->rid[j];
            if (r->state == RID_READ_ONLY) n_ro++;
            if (r->state == RID_FULL) n_full++;
            if (r->n_corrupt_alloc > 0) {
                n_corrupt++;
                corrupt += r->n_corrupt_alloc;
            }
            for (k=0; k<M_SIZE; k++) {
                if (r->m[k].n > 0) qsort(r->m[k].v, r->m[k].n, sizeof(double), cmp_double);
                r->m[k].med = percentile(r->m[k].v, r->m[k].n, 0.5);
                r->m[k].max = percentile(r->m[k].v, r->m[k].n, 1);
            }
            if (r->state == RID_UNKNOWN) n_missed++;
            if (r->state != RID_OK) continue;
            if (r->n_errors + r->n_timeout + r->n_corrupt > 0) {
                h->n_tested++;
            } else if (r->m[M_READ].n > 0) {
                h->n_tested++;
                if (r->m[M_READ].n < n_rounds*n_streams) n_partial++;
            } else {
                n_missed++;
            }
            if (r->m[M_REMOVE].n >= n_rounds*n_streams) n_complete++;
        }
        n_tested += h->n_tested;
    }
    *n_untested = n_missed;

    tbx_type_malloc_clear(v, double, n_rids + n_hosts + 1);
    tbx_type_malloc_clear(peers, group_t, (n_hosts+1)*M_SIZE);
    for (k=0; k<M_SIZE; k++) {
        for (i=0; i<n_hosts; i++) {
            h = host_list[i];
            for (n=0, j=0; j<h->n_rids; j++) {
                if ((h->up) && (h->rid[j]->m[k].n > 0)) v[n++] = h->rid[j]->m[k].med;
            }
            peers[i*M_SIZE+k] = group_make(v, n);
            h->med[k] = peers[i*M_SIZE+k].med;
        }
        for (n=0, i=0; i<n_hosts; i++) {
            if (host_list[i]->med[k] >= 0) v[n++] = host_list[i]->med[k];
        }
        depots[k] = group_make(v, n);
        for (n=0, i=0; i<n_hosts; i++) {
            h = host_list[i];
            for (j=0; j<h->n_rids; j++) {
                if ((h->up) && (h->rid[j]->m[k].n > 0)) v[n++] = h->rid[j]->m[k].med;
            }
        }
        all[k] = group_make(v, n);
    }

    for (n=0; n<2; n++) {  //** Depots and then the RIDs
        if (((n == 0) && (!show_depots)) || ((n == 1) && (!show_rids))) continue;
        printf("\nMedian times for each %s\n", (n == 1) ? "RID" : "depot");
        printf("%-30s %-10s", "Depot", (n == 1) ? "RID" : "RIDs");
        for (k=0; k<M_SIZE; k++) printf(" %11s", m_name[k]);
        printf("\n");
        for (i=0; i<n_hosts; i++) {
            h = host_list[i];
            if (!h->up) continue;
            if (n == 0) {
                snprintf(b1, sizeof(b1), "%d", h->n_tested);
                print_table_row(h->name, b1, h->med);
                continue;
            }
            for (j=0; j<h->n_rids; j++) {
                r = h->rid[j];
                if (r->state != RID_OK) continue;
                for (k=0; k<M_SIZE; k++) t[k] = r->m[k].med;
                print_table_row(h->name, r->name, t);
            }
        }
    }

    printf("\nDepots: %d   Up: %d   Not responding: %d\n", n_hosts, n_up, n_hosts-n_up);
    printf("RIDs tested: %d   Finished all %d rounds: %d   Skipped: %d read-only (under %s), %d without enough free space\n",
           n_tested, n_rounds, n_complete, n_ro, tbx_stk_pretty_print_double_with_scale(1024, (double)min_rid_size, b1), n_full);
    if (n_missed) printf("RIDs not tested because the test ran out of time, was stopped, or the depot quit responding: %d\n", n_missed);
    if (n_partial) printf("RIDs that only finished some of the rounds because the test was cut short: %d\n", n_partial);
    if (n_left) printf("Test allocations that couldn't be removed: %d   They'll expire %d minutes or less from now\n", n_left, (time_limit + 1800 + 59) / 60);
    if (n_corrupt) printf("The depots report " I64T " corrupt allocations on %d RIDs. %s\n", corrupt, n_corrupt,
                          (show_corrupt) ? "They are listed below." : "Use --corrupt to list them.");

    if (n_tested > 0) {
        tbx_stk_pretty_print_double_with_scale(1024, (double)io_size, b1);
        printf("\nTypical times.  The write and read are %s and the small ones are %d bytes.\n", b1, SMALL_IO);
        printf("  %-12s %10s %10s %10s %14s\n", "", "median", "95%", "slowest", "median speed");
        for (k=0; k<M_SIZE; k++) {
            strcpy(b4, "");
            if (((k == M_WRITE) || (k == M_READ)) && (all[k].med > 0)) {
                sprintf(b4, "%s/s", tbx_stk_pretty_print_double_with_scale(1024, io_size/all[k].med, b5));
            }
            if (all[k].n == 0) continue;
            printf("  %-12s %10s %10s %10s %14s\n", m_name[k], time_str(all[k].med, b1), time_str(all[k].p95, b2), time_str(all[k].max, b3), b4);
        }
    }

    if (show_corrupt) report_corrupt();

    //** Now the depot problems
    n_bad_depots = 0;
    printf("\nDepot problems\n");
    for (i=0; i<n_hosts; i++) {
        h = host_list[i];
        if (!h->up) {
            printf("  DOWN    %s:%d is not responding\n", h->name, h->port);
            n_bad_depots++;
            continue;
        }
        slow = 0;
        if (h->no_status) {
            printf("  FAILED  %s:%d is up but didn't return its status. A bad disk can cause this\n", h->name, h->port);
            slow = 1;
        }
        if (h->n_unreachable > 0) {
            printf("  FAILED  %s:%d quit responding %d times during the test\n", h->name, h->port, h->n_unreachable);
            slow = 1;
        }
        for (k=0; k<M_SIZE; k++) {
            if (group_outlier(&(depots[k]), h->med[k])) {
                printf("  SLOW    %s:%d %s: %s which is %.1lfx the typical depot (%s)\n", h->name, h->port, m_name[k],
                       time_str(h->med[k], b1), h->med[k]/depots[k].med, time_str(depots[k].med, b2));
                slow = 1;
            }
        }
        n_bad_depots += slow;
    }
    if (n_bad_depots == 0) printf("  None\n");

    //** and the RID problems
    n_problems = 0;
    printf("\nRID problems\n");
    for (i=0; i<n_hosts; i++) {
        h = host_list[i];
        if (!h->up) continue;
        for (j=0; j<h->n_rids; j++) {
            if ((h->rid[j]->state == RID_READ_ONLY) || (h->rid[j]->state == RID_FULL) || (h->rid[j]->state == RID_UNKNOWN)) continue;
            n_problems += report_rid(h->rid[j], all, &(peers[i*M_SIZE]));
        }
    }
    if (n_problems == 0) printf("  None\n");
    if ((n_tested > 0) && (n_tested < MIN_PEERS)) printf("  NOTE: Need at least %d RIDs to look for slow ones\n", MIN_PEERS);

    tbx_free(v);
    tbx_free(peers);

    return(n_problems + n_bad_depots);
}

//*************************************************************************
// fd_limit_raise - Raises the open file limit to the max allowed.  Every depot
//    connection needs a file, and when they run out the depot looks like it's down.
//    Warns if the limit is still under what the depots need.
//*************************************************************************

static void fd_limit_raise(int64_t n_needed)
{
    struct rlimit rl;

    if (getrlimit(RLIMIT_NOFILE, &rl) != 0) return;
    if (rl.rlim_cur < rl.rlim_max) {
        rl.rlim_cur = rl.rlim_max;
        if (setrlimit(RLIMIT_NOFILE, &rl) != 0) getrlimit(RLIMIT_NOFILE, &rl);
    }

    if ((rl.rlim_cur != RLIM_INFINITY) && ((int64_t)rl.rlim_cur < n_needed)) {
        fprintf(stderr, "WARNING: The open file limit is " I64T " but testing these depots can need up to " I64T ".\n"
                "WARNING: Depots that can't be connected to for lack of files are reported as not responding.\n"
                "WARNING: Raise the limit with ulimit -n or use fewer depots or a lower --per-depot.\n",
                (int64_t)rl.rlim_cur, n_needed);
    }
}

//*************************************************************************
// print_help
//*************************************************************************

static void print_help()
{
    printf("\n");
    printf("lio_depot_health LIO_COMMON_OPTIONS [test options]\n");
    printf("lio_depot_health -a | --depot host [port] [--depot ...] [test options]\n");
    printf("lio_depot_health [-h | --help]\n");
    printf("\n");
    printf("Runs an I/O test on every writable RID and reports those that fail, stall, or are much slower than the rest.\n");
    printf("The depots are checked first and only the RIDs on those that are up get tested.\n");
    printf("RIDs under 1Gi are considered read-only and skipped. Use --min-rid-size to change this.\n");
    printf("At least one option is needed to run a test, for example --quick. With no options this help is printed.\n");
    printf("\n");
    printf("By default the RIDs come from the LStore config.  The options below get them from the depot instead\n");
    printf("and don't need an LStore config. In that case the LIO_COMMON_OPTIONS can't be used.\n");
    printf("    -a                 - Use the local host and default port\n");
    printf("    --depot host [port]- Use the depot given. Can be used multiple times. Default port is %d\n", DEFAULT_PORT);
    printf("                         host:port also works\n");
    printf("\n");
    printf("Tests:\n");
    printf("    --quick            - Takes a minute or 2 at most. This is the default if another option is given.\n");
    printf("                         Same as: --rounds 10 --size 1Mi --streams 1 --per-depot 4 --parallel 64 --timeout 15 --time 90\n");
    printf("    --long             - More samples and data\n");
    printf("                         Same as: --rounds 20 --size 16Mi --streams 1 --per-depot 4 --parallel 64 --timeout 60 --time 1800\n");
    printf("    --stress           - Like --long but with a much heavier load. This can slow down other users!\n");
    printf("                         Same as: --rounds 20 --size 16Mi --streams 4 --per-depot 16 --parallel 256 --timeout 60 --time 3600\n");
    printf("  These change the test selected\n");
    printf("    --rounds n         - Number of times to test each RID\n");
    printf("    --size n           - Amount of data to write and read each time. Units are supported, for example 4Mi. Max is 1Gi\n");
    printf("    --streams n        - Number of simultaneous tests for each RID\n");
    printf("    --per-depot n      - Max number of simultaneous requests for each depot\n");
    printf("    --parallel n       - Max number of simultaneous requests in total\n");
    printf("    --timeout secs     - How long to wait for a request before considering it failed\n");
    printf("    --time secs        - Don't start anything new after this long.  Any allocations are still removed\n");
    printf("                         unless the depot has quit responding. In that case they expire on their own.\n");
    printf("    --min-rid-size n   - Skip RIDs with a total size smaller than this since they're considered read-only. Default is 1Gi\n");
    printf("                         Units are supported, for example 500Mi. Use 1 to test every RID.\n");
    printf("\n");
    printf("What's considered a problem:\n");
    printf("    --ratio x          - A slow RID takes at least this many times longer than the median. Default is %.1lf\n", opt_ratio);
    printf("    --sigma x          - and is this many standard deviations from it. Default is %.1lf\n", opt_sigma);
    printf("    --min-diff ms      - and takes at least this many ms longer. Default is %.0lf\n", 1000*opt_min_diff);
    printf("    --stall secs       - Report any request taking longer than this. Default is %.1lf\n", opt_stall);
    printf("                         A RID is only considered slow if at least half of its requests are, so use a lower value,\n");
    printf("                         for example --stall 1, to look for RIDs that are just slow some of the time.\n");
    printf("\n");
    printf("Output:\n");
    printf("    --show-depots      - Also print the times for each depot\n");
    printf("    --show-rids        - Also print the times for each RID\n");
    printf("    --corrupt          - Also print the RIDs with corrupt allocations and how many each has. The counts come from the depots.\n");
    printf("\n");
    printf("The reads normally come from the depot's memory so they check the data and the network and not the disk.\n");
    printf("Depots keep removed allocations in the trash for a while.  Each RID will have up to rounds*streams*size bytes there.\n");
    printf("The exit code is 0 if everything is fine, 1 if a problem was found, and 2 if no problem was found but\n");
    printf("the test couldn't be run, was stopped, or ran out of time before every RID was tested at least once.\n");
    printf("\n");
    lio_print_options(stdout);
}

//*************************************************************************
// option_value - Returns the value for the option or exits if it's missing
//*************************************************************************

static char *option_value(int argc, char **argv, int i)
{
    if (i+1 >= argc) {
        fprintf(stderr, "ERROR: Missing value for %s\n", argv[i]);
        exit(2);
    }
    return(argv[i+1]);
}

//*************************************************************************
// parse_int - Returns the positive integer or 0 if it's not one or it's over the max
//*************************************************************************

static int64_t parse_int(const char *v, int64_t max)
{
    char *end;
    int64_t n;

    errno = 0;
    n = strtoll(v, &end, 10);
    if ((v[0] < '0') || (v[0] > '9') || (*end != '\0') || (errno != 0) || (n > max)) return(0);
    return(n);
}

//*************************************************************************
// option_int - Same as option_value but for a positive integer
//*************************************************************************

static int64_t option_int(int argc, char **argv, int i, int64_t max)
{
    char *v = option_value(argc, argv, i);
    int64_t n = parse_int(v, max);

    if (n == 0) {
        fprintf(stderr, "ERROR: Invalid value for %s: %s\n", argv[i], v);
        exit(2);
    }
    return(n);
}

//*************************************************************************
// option_size - Same as option_value but for a size in bytes.  Fractions and units can be used, for example 1.5Gi
//*************************************************************************

static int64_t option_size(int argc, char **argv, int i, int64_t max)
{
    char *v = option_value(argc, argv, i);
    char *end;
    double x;

    if ((v[0] >= '0') && (v[0] <= '9')) {
        strtod(v, &end);
        if ((*end != '\0') && (strchr("KkMmGgTtPp", *end) != NULL)) {
            end++;
            if (*end == 'i') end++;
        }
        x = tbx_stk_string_get_double(v);
        if ((*end == '\0') && (x >= 1) && (x <= max)) return(x);
    }

    fprintf(stderr, "ERROR: Invalid value for %s: %s\n", argv[i], v);
    exit(2);
}

//*************************************************************************
// option_double - Same as option_value but for a positive number
//*************************************************************************

static double option_double(int argc, char **argv, int i)
{
    char *v = option_value(argc, argv, i);
    char *end;
    double x = strtod(v, &end);

    if ((end == v) || (*end != '\0') || (!(x > 0))) {
        fprintf(stderr, "ERROR: Invalid value for %s: %s\n", argv[i], v);
        exit(2);
    }
    return(x);
}

//*************************************************************************
// set_test - Sets all the options for a test
//*************************************************************************

static void set_test(int rounds, int64_t size, int streams, int per_depot, int parallel, int to, int limit)
{
    n_rounds = rounds;
    io_size = size;
    n_streams = streams;
    n_per_depot = per_depot;
    n_parallel = parallel;
    timeout = to;
    time_limit = limit;
}

//*************************************************************************
//*************************************************************************

int main(int argc, char **argv)
{
    int i, j, k, n, n_workers, standalone, show_depots, show_rids, show_corrupt, n_problems, n_tests, n_untested;
    int n_status[4] = { 0, 0, 0, 0 };
    int n_depot_args;
    char **depot_args;
    int *depot_ports;
    char hostname[1024], text[64];
    char *p;
    host_t *h;
    worker_t *w;
    struct sigaction action;
    apr_time_t start;

    if (argc < 2) {
        print_help();
        return(0);
    }

    standalone = 0;
    for (i=1; i<argc; i++) {
        if ((strcmp(argv[i], "--help") == 0) || (strcmp(argv[i], "-h") == 0)) {
            print_help();
            return(0);
        }
        if ((strcmp(argv[i], "-a") == 0) || (strcmp(argv[i], "--depot") == 0)) standalone = 1;
    }

    if (standalone) {
        tbx_construct_fn_static();
        gop_init_opque_system();
        tbx_random_startup();
        tbx_set_log_level(-1);
    } else {
        lio_init(&argc, &argv);
    }

    start = apr_time_now();
    show_depots = show_rids = show_corrupt = 0;
    n_depot_args = 0;
    tbx_type_malloc_clear(depot_args, char *, argc+1);
    tbx_type_malloc_clear(depot_ports, int, argc+1);

    //** The test has to be selected first since the other options change it
    for (i=1; i<argc; i++) {
        if (strcmp(argv[i], "--long") == 0) {
            set_test(20, 16*1024*1024, 1, 4, 64, 60, 1800);
        } else if (strcmp(argv[i], "--stress") == 0) {
            set_test(20, 16*1024*1024, 4, 16, 256, 60, 3600);
        }
    }

    for (i=1; i<argc; i++) {
        if ((strcmp(argv[i], "--quick") == 0) || (strcmp(argv[i], "--long") == 0) || (strcmp(argv[i], "--stress") == 0)) {
            continue;
        } else if (strcmp(argv[i], "-a") == 0) {
            if (gethostname(hostname, sizeof(hostname)-1) != 0) {
                fprintf(stderr, "ERROR: Unable to get the local host name\n");
                return(2);
            }
            hostname[sizeof(hostname)-1] = '\0';
            depot_args[n_depot_args] = hostname;
            depot_ports[n_depot_args] = DEFAULT_PORT;
            n_depot_args++;
        } else if (strcmp(argv[i], "--depot") == 0) {
            p = option_value(argc, argv, i); i++;
            k = DEFAULT_PORT;
            if ((i+1 < argc) && (argv[i+1][0] >= '0') && (argv[i+1][0] <= '9')) {
                i++;
                k = parse_int(argv[i], 65535);
            } else if (strrchr(p, ':')) {
                k = parse_int(strrchr(p, ':') + 1, 65535);
                *strrchr(p, ':') = '\0';
            }
            if ((p[0] == '\0') || (k == 0)) {
                fprintf(stderr, "ERROR: Invalid host or port for --depot\n");
                return(2);
            }
            depot_args[n_depot_args] = p;
            depot_ports[n_depot_args] = k;
            n_depot_args++;
        } else if (strcmp(argv[i], "--rounds") == 0) {
            n_rounds = option_int(argc, argv, i, 100000); i++;
        } else if (strcmp(argv[i], "--size") == 0) {
            io_size = option_size(argc, argv, i, MAX_IO); i++;
            if (io_size < SMALL_IO) io_size = SMALL_IO;
        } else if (strcmp(argv[i], "--streams") == 0) {
            n_streams = option_int(argc, argv, i, 128); i++;
        } else if (strcmp(argv[i], "--per-depot") == 0) {
            n_per_depot = option_int(argc, argv, i, 128); i++;
        } else if (strcmp(argv[i], "--parallel") == 0) {
            n_parallel = option_int(argc, argv, i, 4096); i++;
        } else if (strcmp(argv[i], "--timeout") == 0) {
            timeout = option_int(argc, argv, i, 3600); i++;
        } else if (strcmp(argv[i], "--time") == 0) {
            time_limit = option_int(argc, argv, i, 7*86400); i++;
        } else if (strcmp(argv[i], "--min-rid-size") == 0) {
            min_rid_size = option_size(argc, argv, i, 1LL<<60); i++;
        } else if (strcmp(argv[i], "--ratio") == 0) {
            opt_ratio = option_double(argc, argv, i); i++;
        } else if (strcmp(argv[i], "--sigma") == 0) {
            opt_sigma = option_double(argc, argv, i); i++;
        } else if (strcmp(argv[i], "--min-diff") == 0) {
            opt_min_diff = option_double(argc, argv, i) / 1000; i++;
        } else if (strcmp(argv[i], "--stall") == 0) {
            opt_stall = option_double(argc, argv, i); i++;
        } else if (strcmp(argv[i], "--show-depots") == 0) {
            show_depots = 1;
        } else if (strcmp(argv[i], "--show-rids") == 0) {
            show_rids = 1;
        } else if (strcmp(argv[i], "--corrupt") == 0) {
            show_corrupt = 1;
        } else {
            fprintf(stderr, "ERROR: Unknown option: %s\n", argv[i]);
            return(2);
        }
    }

    assert_result(tbx_apr_pool_create(&mpool, NULL), APR_SUCCESS);
    apr_thread_mutex_create(&lock, APR_THREAD_MUTEX_DEFAULT, mpool);
    apr_thread_cond_create(&cond, mpool);
    tbx_type_malloc(pattern, char, 2*CHUNK_SIZE);
    tbx_random_get_bytes(pattern, 2*CHUNK_SIZE);
    deadline = start + apr_time_from_sec(time_limit);

    //** Get the depots and RIDs
    if (standalone) {
        for (i=0; i<n_depot_args; i++) {
            host_get(depot_args[i], depot_ports[i]);
        }
    } else {
        if (load_config_rids(n_status) != 0) {
            fprintf(stderr, "ERROR: Unable to get the RIDs from the LStore config\n");
            return(2);
        }
        printf("RIDs in the LStore config: %d   Up: %d   Ignored: %d   Out of space: %d   Down: %d   Only those that are up are tested.\n",
               n_status[0] + n_status[1] + n_status[2] + n_status[3], n_status[RS_STATUS_UP], n_status[RS_STATUS_IGNORE],
               n_status[RS_STATUS_OUT_OF_SPACE], n_status[RS_STATUS_DOWN]);
    }
    if (n_hosts == 0) {
        fprintf(stderr, "ERROR: No depots to test\n");
        return(2);
    }
    qsort(host_list, n_hosts, sizeof(host_t *), cmp_host);

    //** A connection to each depot for the checks or up to n_per_depot for the test, and the files we already use
    fd_limit_raise((int64_t)n_hosts * (n_per_depot + 1) + FD_RESERVE);

    memset(&action, 0, sizeof(action));
    action.sa_handler = stop_handler;
    action.sa_flags = SA_RESETHAND;
    sigemptyset(&(action.sa_mask));
    sigaction(SIGINT, &action, NULL);
    sigaction(SIGTERM, &action, NULL);

    //** See which depots are up and get the RID information
    printf("Checking %d depot(s)\n", n_hosts);
    fflush(stdout);
    hosts_check();

    //** Make the list of things to do
    n_workers = n_tests = 0;
    for (i=0; i<n_hosts; i++) {
        h = host_list[i];
        if (!h->up) continue;
        qsort(h->rid, h->n_rids, sizeof(rid_t *), cmp_rid);
        tbx_type_malloc_clear(h->job, job_t, h->n_rids*n_streams + 1);
        for (k=0; k<n_streams; k++) {
            for (j=0; j<h->n_rids; j++) {
                if (h->rid[j]->state != RID_OK) continue;
                h->job[h->n_jobs].r = h->rid[j];
                h->job[h->n_jobs].seed = n_tests + h->n_jobs;
                h->n_jobs++;
            }
        }
        h->n_items = 2LL*n_rounds*h->n_jobs;
        n_tests += h->n_jobs;
        n_workers += (h->n_jobs < n_per_depot) ? h->n_jobs : n_per_depot;
    }

    //** and do it
    tbx_stk_pretty_print_double_with_scale(1024, (double)io_size, text);
    printf("Testing %d RID(s): %d round(s) of %s using %d stream(s) for each RID. Stopping after %d secs.\n",
           n_tests/n_streams, n_rounds, text, n_streams, time_limit);
    fflush(stdout);
    if (n_workers > 0) {
        tbx_type_malloc_clear(w, worker_t, n_workers);
        for (n=0, i=0; i<n_hosts; i++) {
            h = host_list[i];
            k = (h->n_jobs < n_per_depot) ? h->n_jobs : n_per_depot;
            workers_create(&(w[n]), k, h);
            n += k;
        }
        workers_run(w, n_workers, test_thread);
        workers_destroy(w, n_workers);
    }

    n_problems = report(show_depots, show_rids, show_corrupt, &n_untested);
    printf("\nProblems: %d   Time: %.0lf secs%s\n", n_problems, (double)(apr_time_now() - start)/APR_USEC_PER_SEC,
           (stop_requested) ? "   Stopped early" : "");

    //** Clean up
    hosts_destroy();
    tbx_free(depot_args);
    tbx_free(depot_ports);
    tbx_free(pattern);
    tbx_apr_pool_destroy(mpool);
    if (standalone) {
        tbx_random_shutdown();
        gop_shutdown();
    } else {
        lio_shutdown();
    }

    if (n_problems) return(1);
    return(((n_tests == 0) || (n_untested > 0) || (stop_requested)) ? 2 : 0);
}
