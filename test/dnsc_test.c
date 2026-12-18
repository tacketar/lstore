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

#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>
#include <unistd.h>
#include <apr_general.h>
#include <apr_time.h>
#include <tbx/dns_cache.h>

//** Checks the DNS cache in src/toolbox/dns_cache.c, with no DNS.  It defines its own getaddrinfo(), freeaddrinfo()
//** and apr_time_now(), which the toolbox uses instead of the system's, so lookups can be made slow or fail, every
//** address can change and the clock can jump past an entry's expiry.  Lookups before startup and after shutdown,
//** NULL and empty names, hits, an expired entry with DNS failing (one lookup refreshes it while the rest use the
//** old address), the retry interval after a failed refresh, the new address once DNS is back, a slow lookup not
//** holding up hits on other names, names too long to cache and the shorter names they start with, more names than
//** the table holds, and 8 threads with clock jumps, failures and address changes.  Prints "  WRONG  ..." for each
//** failed check, then RESULT: PASS|FAIL (n wrong of N).  It takes about 2 seconds.  Give part names to run only
//** those.

#define TTL 600    //** dns_cache.c's DNS_TTL
#define RETRY 60   //** and DNS_RETRY

static volatile int fail_mode = 0;    //** getaddrinfo() fails
static volatile int delay_ms = 0;     //** and takes this long
static volatile int gen = 0;          //** Every address changes with this
static volatile long long offset_us = 0;
static int n_gai = 0;
static pthread_mutex_t gai_lock = PTHREAD_MUTEX_INITIALIZER;

static int n_checks = 0;
static int n_wrong = 0;

//*******************************************************************************
//  The stand-ins for the system's routines.  The build hides symbols by default, and these have to be seen
//  by the toolbox.
//*******************************************************************************

#define STANDIN __attribute__((visibility("default")))

STANDIN apr_time_t apr_time_now(void)
{
    struct timeval tv;

    gettimeofday(&tv, NULL);
    return((apr_time_t)tv.tv_sec * 1000000 + tv.tv_usec + offset_us);
}

static unsigned int name_hash(const char *s)
{
    unsigned int h = 5381;

    while (*s) h = h*33 + (unsigned char)*s++;
    return(h);
}

//** The name's address for the generation: 10.x.y.z
static unsigned int addr_of(const char *name, int g)
{
    return(0x0a000000 | ((name_hash(name) + 7919*g) & 0xffffff));
}

STANDIN int getaddrinfo(const char *node, const char *service, const struct addrinfo *hints, struct addrinfo **res)
{
    struct { struct addrinfo ai; struct sockaddr_in sa; } *r;
    int g = gen;

    pthread_mutex_lock(&gai_lock);
    n_gai++;
    pthread_mutex_unlock(&gai_lock);
    if (delay_ms) usleep(delay_ms * 1000);
    if (fail_mode || (strncmp(node, "bad", 3) == 0)) return(EAI_AGAIN);

    r = calloc(1, sizeof(*r));
    r->sa.sin_family = AF_INET;
    r->sa.sin_addr.s_addr = htonl(addr_of(node, g));
    r->ai.ai_family = AF_INET;
    r->ai.ai_addr = (struct sockaddr *)&(r->sa);
    r->ai.ai_addrlen = sizeof(r->sa);
    *res = &(r->ai);
    return(0);
}

STANDIN void freeaddrinfo(struct addrinfo *ai)
{
    free(ai);
}

//*******************************************************************************
//  Helpers
//*******************************************************************************

static void check(int ok, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static void check(int ok, const char *fmt, ...)
{
    va_list args;

    n_checks++;
    if (ok) return;

    n_wrong++;
    printf("  WRONG  ");
    va_start(args, fmt);
    vprintf(fmt, args);
    va_end(args);
    printf("\n");
}

static double now()
{
    struct timeval tv;

    gettimeofday(&tv, NULL);
    return(tv.tv_sec + 1e-6*tv.tv_usec);
}

static void advance(int sec)
{
    offset_us += (long long)sec * 1000000;
}

static int gai_calls()
{
    int n;

    pthread_mutex_lock(&gai_lock);
    n = n_gai;
    pthread_mutex_unlock(&gai_lock);
    return(n);
}

//** Looks the name up, returning the address as a host order int, or 0 if it isn't filled in
static unsigned int look(const char *name, int *rc, char *text)
{
    unsigned char b[DNS_ADDR_MAX];

    memset(b, 0, sizeof(b));
    if (text) text[0] = '\0';
    *rc = tbx_dnsc_lookup(name, (char *)b, text);
    return(((unsigned int)b[0] << 24) | ((unsigned int)b[1] << 16) | ((unsigned int)b[2] << 8) | b[3]);
}

//** Starts the cache with DNS working
static void start(int size)
{
    fail_mode = 0;
    delay_ms = 0;
    gen = 0;
    tbx_dnsc_startup_sized(size);
}

typedef struct {
    const char *name;
    int rc;
    unsigned int addr;
    double dt;
} lookup_t;

static void *lookup_thread(void *arg)
{
    lookup_t *l = (lookup_t *)arg;
    double t0 = now();

    l->addr = look(l->name, &(l->rc), NULL);
    l->dt = now() - t0;
    return(NULL);
}

//*******************************************************************************
//  The checks
//*******************************************************************************

static void check_notstarted()
{
    int rc;

    look("hostA", &rc, NULL);
    check(rc == -1, "notstarted: a lookup before startup gave %d, wanted -1", rc);
    check(tbx_dnsc_shutdown() == 0, "notstarted: a shutdown before startup failed");

    start(100);
    look("hostA", &rc, NULL);
    check(rc == 0, "notstarted: a lookup after startup gave %d", rc);
    tbx_dnsc_shutdown();
    check(tbx_dnsc_shutdown() == 0, "notstarted: a 2nd shutdown failed");
    look("hostA", &rc, NULL);
    check(rc == -1, "notstarted: a lookup after shutdown gave %d, wanted -1", rc);
}

static void check_names()
{
    char text[INET_ADDRSTRLEN], want[INET_ADDRSTRLEN];
    struct in_addr ia;
    unsigned int a;
    int rc, before;

    start(100);
    check(tbx_dnsc_lookup("", NULL, NULL) == 1, "names: an empty name didn't give 1");
    check(tbx_dnsc_lookup(NULL, NULL, NULL) == 1, "names: a NULL name didn't give 1");

    before = gai_calls();
    a = look("hostA", &rc, text);
    ia.s_addr = htonl(addr_of("hostA", 0));
    inet_ntop(AF_INET, &ia, want, sizeof(want));
    check((rc == 0) && (a == addr_of("hostA", 0)) && (strcmp(text, want) == 0), "names: hostA gave rc=%d %08x %s, wanted 0 %08x %s", rc, a, text, addr_of("hostA", 0), want);
    a = look("hostA", &rc, text);
    check((rc == 0) && (a == addr_of("hostA", 0)) && (strcmp(text, want) == 0), "names: hostA's hit gave rc=%d %08x %s", rc, a, text);
    look("hostB", &rc, NULL);
    check(gai_calls() - before == 2, "names: hostA twice and hostB looked up %d times, wanted 2", gai_calls() - before);

    look("badhost", &rc, NULL);
    check(rc == -1, "names: a name that can't be resolved gave %d, wanted -1", rc);
    tbx_dnsc_shutdown();
}

//** Both names expired with DNS failing slowly: one lookup of each, and the others use the old addresses right away
static void check_expired()
{
    pthread_t t[8];
    lookup_t l[8];
    int i, rc, before, slow;

    start(100);
    look("hostA", &rc, NULL);
    look("hostB", &rc, NULL);
    advance(TTL + 1);
    fail_mode = 1;
    delay_ms = 300;
    before = gai_calls();
    for (i=0; i<8; i++) {
        l[i].name = (i%2) ? "hostB" : "hostA";
        pthread_create(&(t[i]), NULL, lookup_thread, &(l[i]));
    }
    for (i=0; i<8; i++) pthread_join(t[i], NULL);

    for (slow=0, i=0; i<8; i++) {
        if (l[i].dt > 0.2) slow++;
        check((l[i].rc == 0) && (l[i].addr == addr_of(l[i].name, 0)), "expired: %s gave rc=%d %08x, wanted 0 and its old %08x", l[i].name, l[i].rc, l[i].addr, addr_of(l[i].name, 0));
    }
    check((gai_calls() - before == 2) && (slow == 2), "expired: 8 lookups of 2 expired names with DNS failing made %d lookups and %d waited, wanted 2 and 2", gai_calls() - before, slow);
    tbx_dnsc_shutdown();
}

//** After a failed refresh the old address is used for RETRY seconds
static void check_retry()
{
    unsigned int a;
    int rc, before;

    start(100);
    look("hostA", &rc, NULL);
    advance(TTL + 1);
    fail_mode = 1;
    before = gai_calls();
    a = look("hostA", &rc, NULL);
    check((rc == 0) && (a == addr_of("hostA", 0)) && (gai_calls() - before == 1), "retry: the failed refresh gave rc=%d %08x after %d lookups", rc, a, gai_calls() - before);
    advance(RETRY - 1);
    before = gai_calls();
    a = look("hostA", &rc, NULL);
    check((rc == 0) && (a == addr_of("hostA", 0)) && (gai_calls() == before), "retry: %d s later it gave rc=%d %08x after %d lookups, wanted the old address and none", RETRY - 1, rc, a, gai_calls() - before);
    advance(2);
    a = look("hostA", &rc, NULL);
    check((rc == 0) && (a == addr_of("hostA", 0)) && (gai_calls() == before + 1), "retry: %d s later it gave rc=%d %08x after %d lookups, wanted the old address and 1", RETRY + 1, rc, a, gai_calls() - before);
    tbx_dnsc_shutdown();
}

//** DNS is back with new addresses
static void check_recover()
{
    unsigned int a;
    int rc, before;

    start(100);
    look("hostA", &rc, NULL);
    advance(TTL + 1);
    fail_mode = 1;
    look("hostA", &rc, NULL);
    advance(RETRY + 1);
    fail_mode = 0;
    gen = 1;
    before = gai_calls();
    a = look("hostA", &rc, NULL);
    check((rc == 0) && (a == addr_of("hostA", 1)), "recover: the refresh gave rc=%d %08x, wanted the new %08x", rc, a, addr_of("hostA", 1));
    a = look("hostA", &rc, NULL);
    check((a == addr_of("hostA", 1)) && (gai_calls() - before == 1), "recover: then it gave %08x after %d lookups, wanted the new address and 1", a, gai_calls() - before);
    tbx_dnsc_shutdown();
}

//** A slow lookup of one name doesn't hold up hits on others
static void check_slow()
{
    pthread_t t;
    lookup_t l;
    unsigned int a;
    double t0, dt;
    int rc;

    start(100);
    look("hostA", &rc, NULL);
    delay_ms = 500;
    l.name = "newhost";
    pthread_create(&t, NULL, lookup_thread, &l);
    usleep(100000);
    t0 = now();
    a = look("hostA", &rc, NULL);
    dt = now() - t0;
    check((dt < 0.1) && (a == addr_of("hostA", 0)), "slow: a hit took %.2f s while another name was being looked up", dt);
    pthread_join(t, NULL);
    check((l.rc == 0) && (l.addr == addr_of("newhost", 0)), "slow: the slow lookup gave rc=%d %08x", l.rc, l.addr);
    tbx_dnsc_shutdown();
}

//** Names up to 255 characters are cached and longer ones aren't.  A shorter name never gets a longer one's address.
static void check_long()
{
    char name[300], prefix[300];
    unsigned int a;
    int rc, before;

    start(100);
    memset(name, 'a', 255);
    name[255] = '\0';
    before = gai_calls();
    look(name, &rc, NULL);
    a = look(name, &rc, NULL);
    check((a == addr_of(name, 0)) && (gai_calls() - before == 1), "long: a 255 character name looked up twice made %d lookups, wanted 1", gai_calls() - before);

    memset(name, 'a', 256);
    name[256] = '\0';
    before = gai_calls();
    look(name, &rc, NULL);
    a = look(name, &rc, NULL);
    check((rc == 0) && (a == addr_of(name, 0)) && (gai_calls() - before == 2), "long: a 256 character name looked up twice gave rc=%d %08x and made %d lookups, wanted 0 %08x and 2",
        rc, a, gai_calls() - before, addr_of(name, 0));

    memset(name, 'a', 280);
    name[280] = '\0';
    name[200] = 'b';
    look(name, &rc, NULL);
    memcpy(prefix, name, 127);
    prefix[127] = '\0';
    a = look(prefix, &rc, NULL);
    check(a == addr_of(prefix, 0), "long: the 1st 127 characters of a longer name gave %08x, wanted their own %08x", a, addr_of(prefix, 0));
    memcpy(prefix, name, 255);
    prefix[255] = '\0';
    a = look(prefix, &rc, NULL);
    check(a == addr_of(prefix, 0), "long: the 1st 255 characters of a longer name gave %08x, wanted their own %08x", a, addr_of(prefix, 0));
    tbx_dnsc_shutdown();
}

//** More names than the table holds, so it's wiped
static void check_wipe()
{
    char name[32];
    int i, rc, bad;

    start(100);
    for (i=0; i<350; i++) {
        snprintf(name, sizeof(name), "n%d", i);
        look(name, &rc, NULL);
    }
    for (bad=0, i=0; i<350; i++) {
        snprintf(name, sizeof(name), "n%d", i);
        if (look(name, &rc, NULL) != addr_of(name, 0)) bad++;
    }
    check(bad == 0, "wipe: %d of 350 names in a table of 100 had the wrong address", bad);
    tbx_dnsc_shutdown();
}

//** 8 threads looking up 300 names while the clock jumps, DNS fails and the addresses change
static volatile int stress_stop = 0;
static volatile int stress_bad = 0;

static void *stress_thread(void *arg)
{
    char name[32];
    unsigned int seed = (unsigned int)(unsigned long)arg;
    unsigned int a;
    int rc, g, ok;

    while (!stress_stop) {
        snprintf(name, sizeof(name), "h%d", rand_r(&seed) % 300);
        a = look(name, &rc, NULL);
        if (rc != 0) continue;  //** DNS is failing and it hasn't got an address yet
        for (ok=0, g=0; g<=gen; g++) {
            if (a == addr_of(name, g)) { ok = 1; break; }
        }
        if (!ok && !stress_bad) {
            stress_bad = 1;
            check(0, "stress: %s gave %08x, which it never had", name, a);
        }
    }
    return(NULL);
}

static void check_stress()
{
    pthread_t t[8];
    int i;

    start(100);
    stress_stop = 0;
    stress_bad = 0;
    for (i=0; i<8; i++) pthread_create(&(t[i]), NULL, stress_thread, (void *)(unsigned long)(i+1));
    for (i=0; i<300; i++) {
        usleep(2000);
        advance(30 + i % 90);
        if ((i % 7) == 0) fail_mode = !fail_mode;
        if ((i % 11) == 0) gen++;
    }
    stress_stop = 1;
    for (i=0; i<8; i++) pthread_join(t[i], NULL);
    check(stress_bad == 0, "stress: an address was wrong");
    tbx_dnsc_shutdown();
}

//*******************************************************************************

typedef struct {
    const char *name;
    void (*fn)();
} part_t;

static part_t parts[] = {
    { "notstarted", check_notstarted }, { "names", check_names }, { "expired", check_expired }, { "retry", check_retry },
    { "recover", check_recover }, { "slow", check_slow }, { "long", check_long }, { "wipe", check_wipe }, { "stress", check_stress }
};

int main(int argc, char **argv)
{
    int i, j, np;

    setvbuf(stdout, NULL, _IOLBF, 0);  //** So the WRONG lines aren't lost if a later check crashes
    np = sizeof(parts) / sizeof(part_t);
    for (i=1; i<argc; i++) {
        for (j=0; j<np; j++) if (strcmp(argv[i], parts[j].name) == 0) break;
        if (j == np) {
            printf("dnsc_test [part ...]\n    With no parts it runs them all.  The parts:");
            for (j=0; j<np; j++) printf(" %s", parts[j].name);
            printf("\n");
            return(1);
        }
    }

    apr_initialize();

    for (j=0; j<np; j++) {
        if (argc > 1) {
            for (i=1; i<argc; i++) if (strcmp(argv[i], parts[j].name) == 0) break;
            if (i == argc) continue;
        }
        parts[j].fn();
    }

    apr_terminate();

    printf("RESULT: %s (%d wrong of %d)\n", (n_wrong == 0) ? "PASS" : "FAIL", n_wrong, n_checks);
    return((n_wrong == 0) ? 0 : 1);
}
