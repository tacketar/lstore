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
#include <unistd.h>
#include <assert.h>
#include <ctype.h>
#include <stdio.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <ifaddrs.h>
#include <netinet/in.h>
#include "subnet.h"
#include <tbx/dns_cache.h>
#include <tbx/string_token.h>
#include <tbx/log.h>
#include <tbx/type_malloc.h>

typedef char subnet_addr_t[16];
static subnet_addr_t *local_address = NULL;     //** The depot's own addresses
static int n_local = 0;

//*************************************************************************
// ipdecstr2address - Converts a "." string representation to a byte version
//    This routine is for internal use and so doesn't worry with
//    host/network format.  dest is 16 bytes and the bytes past the
//    address are zeroed.  It always returns AF_INET.
//*************************************************************************

int ipdecstr2address(char *src, char *dest)
{
    int j, fin;
    char *number, *bstate;
    memset(dest, 0, 16);

    char *srcdup = tbx_stk_strdup(src);

    j = 0;                      //** Parse the address and determine the address type
    number = tbx_stk_string_token(srcdup, ".", &bstate, &fin);
    while ((number != NULL) && (j < 16)) {
        dest[j] = atoi(number);
        j++;
        number = tbx_stk_string_token(NULL, ".", &bstate, &fin);
    }

    fin = AF_INET;
    if (j > 3)
        fin = AF_INET;

    tbx_free(srcdup);

    return (fin);
}

//*************************************************************************
// address2ipdecstr - Converts a byte version to a string representation
//    This routine is for internal use and so doesn't worry with
//    host/network format.
//    The adress type is returned AF_INET or AF_INET6 or -1 for an error
//*************************************************************************

void address2ipdecstr(char *dest, char *byteaddress, int family)
{
    int i, n, val;
    char dec[8];
    n = 4;
    if (family == AF_INET6)
        n = 16;

    dest[0] = '\0';
    for (i = 0; i < n - 1; i++) {
        val = (unsigned char) byteaddress[i];
        sprintf(dec, "%d.", val);
        strcat(dest, dec);
    }

    val = (unsigned char) byteaddress[n - 1];
    sprintf(dec, "%d", val);
    strcat(dest, dec);
}

//*************************************************************************
// apply_subnet_mask - Keeps the first bits bits of the 16 byte address and
//    zeros the rest.  bits is clipped to 0..128.
//*************************************************************************

void apply_subnet_mask(int bits, char *address, char *masked_address)
{
    int j, n;

    if (masked_address != address)
        memcpy(masked_address, address, 16);

    if (bits < 0) bits = 0;
    if (bits > 128) bits = 128;

    n = bits / 8;
    if (n == 16) return;

    masked_address[n] = masked_address[n] & ((0xFF << (8 - (bits % 8))) & 0xFF);  //** Keep bits%8 bits of the partial byte
    for (j = n + 1; j < 16; j++)
        masked_address[j] = 0;  // Blank the lower bytes
}

//*************************************************************************
// subnet_trim - Strips the leading and trailing whitespace in place
//*************************************************************************

static char *subnet_trim(char *str)
{
    char *end;

    while (isspace((unsigned char)*str)) str++;
    end = str + strlen(str);
    while ((end > str) && isspace((unsigned char)end[-1])) end--;
    *end = '\0';
    return (str);
}

//*************************************************************************
// subnet_parse - Parses an "a.b.c.d[/bits]" ACL entry.  Without /bits the
//    entry is the single address (/32).  Returns 0 on success and -1 if the
//    address isn't an IPv4 address or bits isn't 0..32.
//*************************************************************************

static int subnet_parse(const char *entry_text, subnet_t *s)
{
    char entry[128];
    char *slash, *end;
    long bits;
    struct in_addr in;

    if (strlen(entry_text) >= sizeof(entry)) return (-1);
    strcpy(entry, entry_text);
    memset(s, 0, sizeof(*s));
    s->type = AF_INET;
    bits = 32;
    slash = strchr(entry, '/');
    if (slash) {
        *slash = '\0';
        if (*subnet_trim(slash + 1) == '\0') return (-1);
        bits = strtol(subnet_trim(slash + 1), &end, 10);
        if ((*end != '\0') || (bits < 0) || (bits > 32)) return (-1);
    }
    if (inet_pton(AF_INET, subnet_trim(entry), &in) != 1) return (-1);

    memcpy(s->mask, &in, 4);
    s->bits = bits;
    apply_subnet_mask(s->bits, s->mask, s->mask);
    return (0);
}

//*************************************************************************
// new_subnet_list - Creates a new subnet list from a ";" separated list.
//    "open" first accepts any address.  Otherwise the list is the
//    "a.b.c.d[/bits]" entries plus the depot's own address, which is always
//    accepted, so "local" alone or as an entry adds nothing.  A bad entry
//    aborts the depot.
//*************************************************************************

subnet_list_t *new_subnet_list(char *list_string)
{
    int n, i;
    subnet_list_t *sn;
    char *entry, *bstate, *e;
    char *list_str = tbx_stk_strdup(list_string);

    tbx_type_malloc_clear(sn, subnet_list_t, 1);
    sn->mode = SUBNET_LOCAL;
    sn->n = 0;
    sn->range = NULL;

    //** Count the entries for the table size
    n = 1;
    for (i = 0; list_str[i] != '\0'; i++) {
        if (list_str[i] == ';') n++;
    }

    i = 0;
    for (entry = strtok_r(list_str, ";", &bstate); entry != NULL; entry = strtok_r(NULL, ";", &bstate)) {
        e = subnet_trim(entry);
        if (*e == '\0') continue;
        if ((i == 0) && (sn->n == 0) && (strcmp(e, "open") == 0)) { //** Accept any connections
            sn->mode = SUBNET_OPEN;
            if (strtok_r(NULL, ";", &bstate) != NULL) {
                log_printf(0, "new_subnet_list: Entries after open are ignored! list=%s\n", list_string);
            }
            break;
        }
        i++;
        if (strcmp(e, "local") == 0) continue;   //** The depot's own address is always accepted

        if (sn->range == NULL) tbx_type_malloc_clear(sn->range, subnet_t, n);
        if (subnet_parse(e, &(sn->range[sn->n])) != 0) {
            log_printf(0, "new_subnet_list: Bad ACL entry \"%s\" in \"%s\".  Use open, local or a.b.c.d[/bits] with bits 0-32\n", e, list_string);
            fprintf(stderr, "new_subnet_list: Bad ACL entry \"%s\" in \"%s\".  Use open, local or a.b.c.d[/bits] with bits 0-32\n", e, list_string);
            fflush(stderr);
            abort();
        }
        log_printf(15, "new_subnet_list: entry=%s bits=%d\n", e, sn->range[sn->n].bits);
        sn->n++;
    }

    if (sn->n > 0) sn->mode = SUBNET_LIST;

    tbx_free(list_str);
    return (sn);
}

//*************************************************************************
// destroy_subnet_list - Destroys a subnet list structure
//*************************************************************************

void destroy_subnet_list(subnet_list_t *sn)
{
    tbx_free(sn->range);
    tbx_free(sn);
}

//*************************************************************************
// subnet_validate - Checks if the address is in the specified subnet
//       and returns 1 if Ok and 0 otherwise.
//*************************************************************************

int subnet_validate(subnet_t *sn, char *address)
{
    int result;
    subnet_t madd;

    apply_subnet_mask(sn->bits, address, madd.mask);

    result = memcmp(madd.mask, sn->mask, sizeof(sn->mask));
    if (result == 0) {
        result = 1;
    } else {
        result = 0;
    }

    return (result);
}


//*************************************************************************
// subnet_list_validate - Checks if the address is in one of the specified
//       subnets and returns 1 if Ok and 0 otherwise.
//*************************************************************************

int subnet_list_validate(subnet_list_t *sl, char *address)
{
    int result, i;
    subnet_t sadd;
    char *add;

    result = 0;

    switch (sl->mode) {
    case SUBNET_OPEN:
        return (1);
        break;
    case SUBNET_LIST:
    case SUBNET_LOCAL:
        add = tbx_stk_strdup(address);
        ipdecstr2address(add, sadd.mask);
        tbx_free(add);

        for (i = 0; i < sl->n; i++) {
            if (subnet_validate(&(sl->range[i]), sadd.mask) == 1) {
                return (1);
            }
        }

        //** check if they are connecting from one of the depot's own addresses
        for (i = 0; i < n_local; i++) {
            if (memcmp(local_address[i], sadd.mask, 16) == 0) {
                result = 1;
                break;
            }
        }
        break;
    }

    return (result);
}

//*************************************************************************
// add_local_address - Adds the IPv4 address text to the depot's own
//    addresses unless it's already there
//*************************************************************************

static void add_local_address(const char *ip_address, const char *why)
{
    char add[16];
    int i;

    ipdecstr2address((char *)ip_address, add);
    for (i = 0; i < n_local; i++) {
        if (memcmp(local_address[i], add, 16) == 0) return;
    }

    tbx_type_realloc(local_address, subnet_addr_t, n_local + 1);
    memcpy(local_address[n_local], add, 16);
    n_local++;
    log_printf(5, "init_subnet_list: own address %s from %s\n", ip_address, why);
}

//*************************************************************************
// init_subnet_list - Adds the hostname's address to the depot's own
//    addresses, which the ACLs always accept.  It's called once for each
//    interface.  An address already in the list isn't added again.  An
//    interface on 0.0.0.0 listens on every address, so each of the host's
//    IPv4 addresses and 127.0.0.1 are added instead of 0.0.0.0.  A hostname
//    that can't be resolved stops the depot.
//*************************************************************************

void init_subnet_list(char *hostname)
{
    char in_addr[16];
    char ip_address[512];
    struct ifaddrs *ifa_list, *ifa;
    struct sockaddr_in *sin;

    memset(in_addr, 0, sizeof(in_addr));
    if (tbx_dnsc_lookup(hostname, in_addr, NULL) != 0) {
        log_printf(0, "init_subnet_list: Can't resolve the interface hostname %s\n", hostname);
        fprintf(stderr, "init_subnet_list: Can't resolve the interface hostname %s\n", hostname);
        fflush(stderr);
        tbx_log_flush();
        abort();
    }

    if (inet_ntop(AF_INET, in_addr, ip_address, sizeof(ip_address)) == NULL) {
        log_printf(0, "init_subnet_list: Can't convert the address of interface %s\n", hostname);
        fprintf(stderr, "init_subnet_list: Can't convert the address of interface %s\n", hostname);
        fflush(stderr);
        tbx_log_flush();
        abort();
    }

    if (strcmp(ip_address, "0.0.0.0") != 0) {
        add_local_address(ip_address, hostname);
        return;
    }

    //** Listening on every address so they're all the depot's own
    add_local_address("127.0.0.1", hostname);
    if (getifaddrs(&ifa_list) != 0) {
        log_printf(0, "init_subnet_list: getifaddrs failed for interface %s.  Only 127.0.0.1 is local\n", hostname);
        fprintf(stderr, "init_subnet_list: getifaddrs failed for interface %s.  Only 127.0.0.1 is local\n", hostname);
        return;
    }
    for (ifa = ifa_list; ifa != NULL; ifa = ifa->ifa_next) {
        if ((ifa->ifa_addr == NULL) || (ifa->ifa_addr->sa_family != AF_INET)) continue;
        sin = (struct sockaddr_in *)ifa->ifa_addr;
        if (sin->sin_addr.s_addr == htonl(INADDR_ANY)) continue;
        if (inet_ntop(AF_INET, &(sin->sin_addr), ip_address, sizeof(ip_address)) != NULL) {
            add_local_address(ip_address, hostname);
        }
    }
    freeifaddrs(ifa_list);
}

//*************************************************************************
// destroy_subnet_local - Frees the depot's own address list
//*************************************************************************

void destroy_subnet_local()
{
    tbx_free(local_address);
    local_address = NULL;
    n_local = 0;
}
