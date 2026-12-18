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

//**************************************************************************
//
//  Provides a simple DNS cache
//
//**************************************************************************

#define _log_module_index 115

#include <apr_errno.h>
#include <apr_hash.h>
#include <tbx/apr_pool_wrapper.h>
#include <apr_thread_mutex.h>
#include <apr_time.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <string.h>
#include <stdlib.h>

#include "tbx/assert_result.h"
#include "tbx/dns_cache.h"
#include "tbx/log.h"
#include "tbx/type_malloc.h"

#define DNS_NAME_MAX 256  //** Room for the longest name that's cached, with its NULL.  DNS names are at most 253 characters.
#define DNS_TTL 600       //** How long an address is used before it's looked up again, in seconds
#define DNS_RETRY 60      //** and how long an expired one is still used after a failed lookup

typedef struct {
    char name[DNS_NAME_MAX];
    unsigned char addr[DNS_ADDR_MAX];
    char ip_addr[INET_ADDRSTRLEN];
    tbx_dns_ip_t family;
    apr_time_t expire_time;
} DNS_entry_t;

typedef struct {
    apr_pool_t *mpool;
    apr_pool_t *lockpool;
    apr_hash_t *table;
    unsigned int size;
    apr_thread_mutex_t *lock;
} DNS_cache_t;

static DNS_cache_t *_cache = NULL;


//**************************************************************************
//  wipe_entries - Wipes the existing entries
//**************************************************************************

static void wipe_entries(DNS_cache_t *cache)
{
    if (cache->mpool != NULL) tbx_apr_pool_destroy(cache->mpool);

    assert_result(tbx_apr_pool_create(&(cache->mpool), NULL), APR_SUCCESS);
    cache->table = apr_hash_make(cache->mpool);FATAL_UNLESS(cache->table != NULL);
}

//**************************************************************************
// hostname2ip - Looks up the host's IPv4 address.  Returns 0, or getaddrinfo()'s
//     error code.
//**************************************************************************

static int hostname2ip(const char *name, unsigned char *ip_bytes, char *ip_text, int ip_text_size)
{
    struct addrinfo hints;
    struct addrinfo *result;
    int err;

    memset(&hints, 0, sizeof(struct addrinfo));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_CANONNAME;

    if ((err = getaddrinfo(name, NULL, &hints, &result)) != 0) return(err);

    if (ip_bytes) memcpy(ip_bytes, &((struct sockaddr_in *)result->ai_addr)->sin_addr, 4);
    if (ip_text) inet_ntop(AF_INET, &((struct sockaddr_in *)result->ai_addr)->sin_addr, ip_text, ip_text_size);

    freeaddrinfo(result);
    return(0);
}


//**************************************************************************
//  tbx_dnsc_lookup - Looks up the host's address, copying its DNS_ADDR_MAX
//      bytes to byte_addr and its text form to ip_addr, which needs room for
//      INET_ADDRSTRLEN characters.  Either can be NULL.  Returns 0, 1 if the
//      name is NULL or empty, or -1 if it can't be resolved or the cache isn't
//      started.
//
//      Addresses are kept for DNS_TTL seconds.  An expired one is looked up
//      again by the 1st lookup after it expires, while the others go on using
//      it.  If that fails it's used for DNS_RETRY more seconds before it's
//      tried again.  Lookups are done without holding the cache's lock, and
//      names that don't fit in DNS_NAME_MAX are looked up every time.
//**************************************************************************

int tbx_dnsc_lookup(const char *name, char *byte_addr, char *ip_addr)
{
    char ip_text[INET_ADDRSTRLEN];
    unsigned char addr[DNS_ADDR_MAX];
    DNS_entry_t *h;
    apr_time_t now;
    int err, have_old, cache_it;

    if ((name == NULL) || (name[0] == '\0')) return(1);
    if (_cache == NULL) {
        log_printf(0, "ERROR: the DNS cache isn't started. name=%s\n", name);
        return(-1);
    }

    log_printf(20, "start name=%s\n", name);

    have_old = 0;
    cache_it = (strlen(name) < DNS_NAME_MAX);
    if (cache_it) {
        apr_thread_mutex_lock(_cache->lock);
        h = (DNS_entry_t *)apr_hash_get(_cache->table, name, APR_HASH_KEY_STRING);
        if (h != NULL) {  //** Got a hit!!
            if (ip_addr != NULL) strcpy(ip_addr, h->ip_addr);
            if (byte_addr != NULL) memcpy(byte_addr, h->addr, DNS_ADDR_MAX);

            now = apr_time_now();
            if (h->expire_time >= now) {
                apr_thread_mutex_unlock(_cache->lock);
                return(0);
            }

            //** It's expired.  The others use it while it's looked up, and for a while if that fails.
            h->expire_time = now + apr_time_make(DNS_RETRY, 0);
            have_old = 1;
        }
        apr_thread_mutex_unlock(_cache->lock);
    }

    //** Look it up without the lock since it can take a while
    err = hostname2ip(name, addr, ip_text, sizeof(ip_text));
    if (err != 0) {
        if (have_old) {
            log_printf(1, "host=%s lookup failed, using its old address. error=%s\n", name, gai_strerror(err));
            return(0);
        }
        log_printf(0, "ERROR: can't resolve host=%s error=%s\n", name, gai_strerror(err));
        return(-1);
    }

    if (cache_it) {
        apr_thread_mutex_lock(_cache->lock);
        h = (DNS_entry_t *)apr_hash_get(_cache->table, name, APR_HASH_KEY_STRING);  //** The table can change while it's unlocked
        if (h == NULL) {
            if (apr_hash_count(_cache->table) > _cache->size) wipe_entries(_cache);  //** Crude way to cap the size of the table
            h = (DNS_entry_t *)apr_palloc(_cache->mpool, sizeof(DNS_entry_t));       //** It's in the pool for easy cleanup
            memset(h, 0, sizeof(DNS_entry_t));
            strcpy(h->name, name);
            apr_hash_set(_cache->table, h->name, APR_HASH_KEY_STRING, h);
        }
        h->family = DNS_IPV4;
        memcpy(h->addr, addr, DNS_ADDR_MAX);
        strcpy(h->ip_addr, ip_text);
        h->expire_time = apr_time_now() + apr_time_make(DNS_TTL, 0);
        apr_thread_mutex_unlock(_cache->lock);
    }

    log_printf(20, "end host=%s address=%s\n", name, ip_text);

    if (ip_addr != NULL) strcpy(ip_addr, ip_text);
    if (byte_addr != NULL) memcpy(byte_addr, addr, DNS_ADDR_MAX);

    return(0);
}

//**************************************************************************

int tbx_dnsc_startup()
{
    return tbx_dnsc_startup_sized(10000);
}

//**************************************************************************

int tbx_dnsc_startup_sized(int size)
{
    if (_cache != NULL) return 0;

    tbx_type_malloc(_cache, DNS_cache_t, 1);
    FATAL_UNLESS(_cache != NULL);

    _cache->size = size;
    _cache->mpool = NULL;
    assert_result(tbx_apr_pool_create(&(_cache->lockpool), NULL), APR_SUCCESS);
    apr_thread_mutex_create(&(_cache->lock), APR_THREAD_MUTEX_DEFAULT,_cache->lockpool);

    wipe_entries(_cache);
    return 0;
}

//**************************************************************************

int tbx_dnsc_shutdown()
{
    if (_cache == NULL) return 0;

    apr_thread_mutex_destroy(_cache->lock);

    if (_cache->mpool != NULL) tbx_apr_pool_destroy(_cache->mpool);
    if (_cache->lockpool != NULL) tbx_apr_pool_destroy(_cache->lockpool);

    tbx_free(_cache);

    _cache = NULL;
    return 0;
}


