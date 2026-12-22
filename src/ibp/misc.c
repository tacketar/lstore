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

#define _log_module_index 131

#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <tbx/atomic_counter.h>
#include <tbx/log.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>

#include "op.h"
#include "types.h"

//*************************************************************
// ibppc_form_host forms the host string for the portal context
//    based on the IC connection mode
//*************************************************************

void ibppc_form_host(ibp_context_t *ic, char *hoststr, int n_host, char *host, ibp_rid_t rid)
{
    int i, j, n;
    char rr[16];

    //** Everybody gets the host copied
    for (i=0 ; (i<n_host) && (host[i] != '\0') ; i++) hoststr[i] = host[i];
    if (i>=n_host-2) { //** Space isn't big enough so truncate and return
        hoststr[(i<n_host) ? i : n_host-1] = '\0';
        return;
    }

    //** If we make it here we have enough space for at least "# ? NULL"

    switch (ic->connection_mode) {
    case IBP_CMODE_RID:     //** Add the "#RID"
        hoststr[i] = '#';
        i++;
        for (j=0; (i<n_host) && (rid.name[j] != '\0'); i++, j++) hoststr[i] = rid.name[j];
        break;
    case IBP_CMODE_ROUND_ROBIN:
        hoststr[i] = '#';
        i++;
        n = (unsigned int)tbx_atomic_inc(ic->rr_count) % (unsigned int)ic->rr_size;  //** Unsigned so it stays in range when the counter wraps
        snprintf(rr, sizeof(rr), "%d", n);
        for (j=0; (i<n_host) && (rr[j] != '\0'); i++, j++) {
            hoststr[i] = rr[j];
        }
        break;
    }

    if (i<n_host) {
        hoststr[i] = '\0';
    } else {
        hoststr[n_host-1] = '\0';
    }

    return;
}


//*************************************************************
// parse_cap - Parses the provided capability
//    host and rid have to be MAX_HOST_SIZE and key and typekey MAX_KEY_SIZE.
//    They're always terminated, empty for any part of the cap that's missing.
//    The rid is the part of the key before its "#", and empty if the key has none.
//    Returns 0 on success and 1 if the cap is missing parts or its port
//    isn't a number from 1 to 65535, in which case the port is -1.
//    With no context the host is used as is, as in the host connection mode.
//*************************************************************

int parse_cap(ibp_context_t *ic, ibp_cap_t *cap, char *host, int *port, char *key, char *typekey, char *rid)
{
    char *bstate, *kptr, *rptr, *pend;
    int finished = 0;
    int i, j, n;
    long lport;
    char rr[16];

    host[MAX_HOST_SIZE-1] = '\0';
    host[0] = '\0';
    key[MAX_KEY_SIZE-1] = '\0';
    key[0] = '\0';
    typekey[MAX_KEY_SIZE-1] = '\0';
    typekey[0] = '\0';
    if (rid) rid[0] = '\0';
    *port = -1;

    if (cap == NULL) return(1);

    char *temp = tbx_stk_strdup(cap);
    char *ptr;
    tbx_stk_string_token(temp, "/", &bstate, &finished); //** gets the ibp:/
    ptr = tbx_stk_string_token(NULL, ":", &bstate, &finished); //** This should be the hostname
    if (finished) goto error;
    if (ptr[0] == '/') ptr = &(ptr[1]);  //** Skip the 2nd "/" of "ibp://"
    kptr = tbx_stk_string_token(NULL, "/", &bstate, &finished);  //** The port has to be the whole field
    lport = strtol(kptr, &pend, 10);
    *port = ((pend == kptr) || (*pend != '\0') || (lport < 1) || (lport > 65535)) ? -1 : lport;
    strncpy(host,  ptr, MAX_HOST_SIZE-1); //** This should be the host name
    kptr = strchr(host, '/');    //** Without a port the rest of the cap, keys and all, would end up in the host
    if (kptr) *kptr = '\0';

    strncpy(key, tbx_stk_string_token(NULL, "/", &bstate, &finished), MAX_KEY_SIZE-1);
    strncpy(typekey, tbx_stk_string_token(NULL, "/", &bstate, &finished), MAX_KEY_SIZE-1);

    //** The RID is the part of the key before the "#".  A key without one has no RID, since it's all secret
    rptr = strchr(key, '#');
    if (rid && rptr) {
        n = rptr - key;
        memcpy(rid, key, n);
        rid[n] = '\0';
    }

    switch ((ic) ? ic->connection_mode : IBP_CMODE_HOST) {
    case IBP_CMODE_RID:   //** Add "#RID" if there's a RID and room for at least "#?"
        n = strlen(host);
        if ((rptr != NULL) && (rptr != key) && (n < MAX_HOST_SIZE-2)) {
            host[n] = '#';
            n++;
            for (i=0; (key[i] != '\0') && (key[i] != '#') && (n < MAX_HOST_SIZE-1); i++, n++) host[n] = key[i];
            host[n] = '\0';
        }
        break;
    case IBP_CMODE_ROUND_ROBIN:   //** Add "#n" if there's room for at least "#?"
        j = (unsigned int)tbx_atomic_inc(ic->rr_count) % (unsigned int)ic->rr_size;  //** Unsigned so it stays in range when the counter wraps
        snprintf(rr, sizeof(rr), "%d", j);
        n = strlen(host);
        if (n < MAX_HOST_SIZE-2) {
            host[n] = '#';
            n++;
            for (j=0; (rr[j] != '\0') && (n < MAX_HOST_SIZE-1); j++, n++) host[n] = rr[j];
            host[n] = '\0';
        }
    }

error:
    tbx_free(temp);

    if ((*port < 1) || (*port > 65535)) finished = 1;  //** No usable port

    //** The keys are what grant access so only the host and port are logged
    log_printf(14, "parse_cap: host=%s port=%d\n", host, *port);

    if (finished == 1) log_printf(0, "parse_cap:  Error parsing the cap. host=%s port=%d\n", host, *port);

    return(finished);
}

//*****************************************************************************
// ibp_configure_signals - Configures the signals
//*****************************************************************************

void ibp_configure_signals()
{
#ifdef SIGPIPE
    //** Ignore SIGPIPE
    struct sigaction action;
    action.sa_handler = SIG_IGN;
    sigemptyset(&(action.sa_mask));
    action.sa_flags = 0;
    sigaction(SIGPIPE, &action, NULL);
#endif
}


