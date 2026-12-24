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

#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <apr_thread_mutex.h>
#include <apr_pools.h>
#include "ibp_server.h"
#include "ibp_time.h"
#include <tbx/network.h>
#include <tbx/log.h>
#include <tbx/apr_pool_wrapper.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
#include <tbx/fmttypes.h>

typedef struct {
    Transfer_stat_t *table;     //** This is where we store everything
    int pos;                    //** Current position
    int size;                   //** Size of the stats
    char *host;                 //** Depot IP address
    apr_thread_mutex_t *lock;
    apr_pool_t *pool;
    uint64_t read_bytes, write_bytes, copy_bytes;       //** total amount of data R/W
} Stats_t;

static Stats_t stats;           //** Global container

//****************************************************************
//  init_stats - Inits the stats data structures
//****************************************************************

void init_stats(int n)
{
    int i;

    tbx_type_malloc_clear(stats.table, Transfer_stat_t, n);

    tbx_apr_pool_create(&(stats.pool), NULL);
    apr_thread_mutex_create(&(stats.lock), APR_THREAD_MUTEX_DEFAULT, stats.pool);

    //** The depot's name is its 1st interface, or this host's name when that's the 0.0.0.0 wildcard
    stats.host = (strcmp(global_config->server.iface[0].hostname, "0.0.0.0") == 0) ? global_config->server.hostname : global_config->server.iface[0].hostname;
    stats.host = tbx_stk_strdup(stats.host);
    stats.pos = 0;
    stats.size = n;
    stats.read_bytes = 0;
    stats.write_bytes = 0;
    stats.copy_bytes = 0;

    for (i = 0; i < stats.size; i++) {
        stats.table[i].start = 0;
        stats.table[i].end = 0;
    }
}

//****************************************************************
//  free_stats - Frees the stats data structures
//****************************************************************

void free_stats()
{
    tbx_free(stats.table);
    tbx_free(stats.host);
    apr_thread_mutex_destroy(stats.lock);
    tbx_apr_pool_destroy(stats.pool);
}

//****************************************************************
// clear_stat - Wipes a stats contents
//****************************************************************

void clear_stat(Transfer_stat_t *s)
{
    memset((void *) s, 0, sizeof(Transfer_stat_t));
}

//****************************************************************
// get_transfer_stats - Returns the amount of data R/W
//****************************************************************

void get_transfer_stats(uint64_t *rbytes, uint64_t *wbytes, uint64_t *copybytes)
{
    apr_thread_mutex_lock(stats.lock);
    *rbytes = stats.read_bytes;
    *wbytes = stats.write_bytes;
    *copybytes = stats.copy_bytes;
    apr_thread_mutex_unlock(stats.lock);
}

//****************************************************************
// add_stat - Adds a completed task to the stats list
//****************************************************************

void add_stat(Transfer_stat_t *s)
{
    Transfer_stat_t *entry;

    apr_thread_mutex_lock(stats.lock);

    //** Update the global bytes transfered
    if (s->dir == DIR_IN) {
        stats.write_bytes += s->nbytes; //** This is not from the NIC but from the apps standpoint
    } else {
        stats.read_bytes += s->nbytes;
        if (s->dir == DEPOT_COPY_OUT)
            stats.copy_bytes += s->nbytes;
    }

    entry = &(stats.table[stats.pos]);
    *entry = *s;
    entry->end = ibp_time_now();
    log_printf(15, "add_stat: i=%d host=%s start=%d end=%d nbytes=" I64T " dir=%d\n",
               stats.pos, entry->address, entry->start, entry->end, entry->nbytes, entry->dir);
    stats.pos = (stats.pos + 1) % stats.size;
    clear_stat(s);
    apr_thread_mutex_unlock(stats.lock);
}

//****************************************************************
// send_stats - Sends the depot's time and then the completed transfers newer than
//    start_time, newest first, ending with a blank line.  The transfers are copied
//    while the stats lock is held and sent after it's released, so a slow client
//    doesn't hold up add_stat().  Returns 0 if the whole reply was sent by end_time
//    and -1 otherwise.
//****************************************************************

int send_stats(tbx_ns_t *ns, ibp_time_t start_time, apr_time_t end_time)
{
    int bufsize = 1024 * 1024;
    int line_max, i, j, n, used, currtime, err;
    char *buffer;
    Transfer_stat_t *snap;

    //** Copy the transfers to send, newest first, starting just before stats.pos
    apr_thread_mutex_lock(stats.lock);
    tbx_type_malloc(snap, Transfer_stat_t, stats.size);
    n = 0;
    i = (stats.pos + stats.size - 1) % stats.size;
    for (j = 0; (j < stats.size) && (stats.table[i].start > start_time); j++) {
        snap[n++] = stats.table[i];
        i = (i == 0) ? stats.size - 1 : i - 1;
    }
    currtime = ibp_time_now();
    apr_thread_mutex_unlock(stats.lock);

    log_printf(15, "send_stats: ns=%d start=%lu n=%d\n", tbx_ns_getid(ns), start_time, n);

    //** Format and send them a buffer at a time.  A line is the 2 addresses and 6 numbers.
    line_max = strlen(stats.host) + IP_LEN + 6 * 22 + 8;
    tbx_type_malloc(buffer, char, bufsize);
    used = snprintf(buffer, bufsize, "%d\n", currtime);
    err = 0;
    for (i = 0; (i < n) && (err == 0); i++) {
        if (snap[i].dir == DIR_IN) {
            used += snprintf(buffer + used, bufsize - used, "%s %s %d %d " I64T " %d 1\n", snap[i].address,
                             stats.host, snap[i].start, snap[i].end, snap[i].nbytes, snap[i].id);
        } else {
            used += snprintf(buffer + used, bufsize - used, "%s %s %d %d " I64T " %d 1\n", stats.host,
                             snap[i].address, snap[i].start, snap[i].end, snap[i].nbytes, snap[i].id);
        }
        if (used > bufsize - line_max) {
            if (server_ns_write_block(ns, end_time, buffer, used) != NS_OK) err = -1;
            used = 0;
        }
    }

    if (err == 0) {
        used += snprintf(buffer + used, bufsize - used, "\n");
        if (server_ns_write_block(ns, end_time, buffer, used) != NS_OK) err = -1;
    }
    if (err != 0) log_printf(5, "send_stats: ns=%d Failed sending the stats\n", tbx_ns_getid(ns));

    tbx_free(buffer);
    tbx_free(snap);
    return (err);
}
