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

#define _log_module_index 134

#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <tbx/assert_result.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
#include <tbx/log.h>
#include <time.h>

#include "misc.h"
#include "op.h"
#include "types.h"

//*****************************************************************
//  ibp_depot_new -Creates a new ibp_depot_t structure
//*****************************************************************

ibp_depot_t *ibp_depot_new()
{
    ibp_depot_t *depot;

    tbx_type_malloc_clear(depot, ibp_depot_t, 1);
    return(depot);
}


//*****************************************************************
//  destroy_ibp_depot - Destrots the ibp_depot_t structure
//*****************************************************************

void ibp_depot_destroy(ibp_depot_t *d)
{
    tbx_free(d);
}


//*****************************************************************
//  ibp_depot_set - Initializes an ibp_depot_struct
//*****************************************************************

void ibp_depot_set(ibp_depot_t *d, char *host, int port, ibp_rid_t rid)
{
    strncpy(d->host, host, sizeof(d->host));
    d->host[sizeof(d->host)-1]='\0';

    d->port = port;
    d->rid = rid;
}

//*****************************************************************
//  ibp_cap2depot - Takes a capability and stores its depot: host, port and RID.
//    The cap is parsed like any other so a cap that's missing parts gives an
//    empty host and a port of -1.  Only the part of the key before the "#"
//    is the RID.  Without one the RID is the empty RID, "0", which no depot has.
//*****************************************************************

void ibp_cap2depot(const ibp_cap_t *cap, ibp_depot_t *d)
{
    char host[MAX_HOST_SIZE];
    char rid[MAX_HOST_SIZE];
    char key[MAX_KEY_SIZE];
    char typekey[MAX_KEY_SIZE];
    int port;

    parse_cap(NULL, (ibp_cap_t *)cap, host, &port, key, typekey, rid);
    ibp_depot_set(d, host, port, ibp_str2rid(rid));
    if (rid[0] == '\0') ibp_rid_empty(&(d->rid));  //** An empty field would shift the rest of a command

    //** Don't leave the keys on the stack
    memset(key, 0, sizeof(key));
    memset(typekey, 0, sizeof(typekey));
}

//===================================================================

//*****************************************************************
//  new_ibp_attributes -Creates a new ibp_attributes_t structure
//*****************************************************************

ibp_attributes_t *new_ibp_attributes()
{
    ibp_attributes_t *a;

    tbx_type_malloc_clear(a, ibp_attributes_t, 1);
    return(a);
}


//*****************************************************************
//  destroy_ibp_attributes - Destrots the ibp_attributes_t structure
//*****************************************************************

void destroy_ibp_attributes(ibp_attributes_t *attr)
{
    tbx_free(attr);
}

//*****************************************************************
// ibp_attributes_set - Initializes the data structure
//*****************************************************************

void ibp_attributes_set(ibp_attributes_t *attr, time_t duration, int reliability, int type)
{
    attr->duration = duration;
    attr->reliability = reliability;
    attr->type = type;
}

//*****************************************************************
// ibp_attributes_get - Returns the ibp attributes
//*****************************************************************

void ibp_attributes_get(ibp_attributes_t *attr, time_t *duration, int *reliability, int *type)
{
    *duration = attr->duration;
    *reliability = attr->reliability;
    *type = attr->type;
}


//===================================================================

//*****************************************************************
//  new_ibp_timer -Creates a new ibp_timer_t structure
//*****************************************************************

ibp_timer_t *new_ibp_timer()
{
    ibp_timer_t *t;

    tbx_type_malloc_clear(t, ibp_timer_t, 1);
    if (t == NULL) return(NULL);

    t->ClientTimeout = 0;
    t->ServerSync = 0;

    return(t);
}


//*****************************************************************
//  destroy_ibp_attributes - Destrots the ibp_attributes_t structure
//*****************************************************************

void destroy_ibp_timer(ibp_timer_t *t)
{
    tbx_free(t);
}

//*****************************************************************
// ibp_timer_set - Initializes the data structure
//*****************************************************************

void ibp_timer_set(ibp_timer_t *t, int client_timeout, int server_timeout)
{
    t->ClientTimeout = client_timeout;
    t->ServerSync = server_timeout;
}

//*****************************************************************
// ibp_timer_set - Retreives the timer information
//*****************************************************************

void get_ibp_timer(ibp_timer_t *t, int *client_timeout, int *server_timeout)
{
    *client_timeout = t->ClientTimeout;
    *server_timeout = t->ServerSync;
}

//===================================================================


//*****************************************************************
//  ibp_cap_destroy
//*****************************************************************

void ibp_cap_destroy(ibp_cap_t *cap)
{
    tbx_free(cap);
}

//*****************************************************************
// dup_ibp_cap - Duplicates an IBP capability.  A missing cap stays NULL.
//*****************************************************************

ibp_cap_t *dup_ibp_cap(ibp_cap_t *src)
{
    if (src == NULL) return(NULL);
    return(tbx_stk_strdup(src));
}

//===================================================================

//*****************************************************************
//  ibp_capset_new -Creates a new ibp_capset_t structure
//*****************************************************************

ibp_capset_t *ibp_capset_new()
{
    ibp_capset_t *c;

    tbx_type_malloc_clear(c, ibp_capset_t, 1);
    if (c == NULL) return(NULL);

    c->readCap = NULL;
    c->writeCap = NULL;;
    c->manageCap = NULL;

    return(c);
}

//*****************************************************************
// ibp_capset_clear - Frees the existing caps in the set
//*****************************************************************

void ibp_capset_clear(ibp_capset_t *caps)
{
    ibp_cap_destroy(caps->readCap);   caps->readCap = NULL;
    ibp_cap_destroy(caps->writeCap);  caps->writeCap = NULL;
    ibp_cap_destroy(caps->manageCap); caps->manageCap = NULL;
}

//*****************************************************************
//  ibp_capset_destroy - Destroys the ibp_capset_t structure
//*****************************************************************

void ibp_capset_destroy(ibp_capset_t *caps)
{
    ibp_capset_clear(caps);
    tbx_free(caps);
}

//*****************************************************************
// copy_ibp_cap - Copies a set of IBP capabilities
//*****************************************************************

void copy_ibp_capset(ibp_capset_t *src, ibp_capset_t *dest)
{
    dest->readCap = dup_ibp_cap(src->readCap);
    dest->writeCap = dup_ibp_cap(src->writeCap);
    dest->manageCap = dup_ibp_cap(src->manageCap);
}

//*****************************************************************
// ibp_cap_get - Returns the requested capability
//*****************************************************************

ibp_cap_t *ibp_cap_get(ibp_capset_t *caps, int ctype)
{
    ibp_cap_t *c;

    if (ctype == IBP_READCAP) {
        c = caps->readCap;
    } else if (ctype == IBP_WRITECAP) {
        c = caps->writeCap;
    } else if (ctype == IBP_MANAGECAP) {
        c = caps->manageCap;
    } else {
        c = NULL;
    }

    return(c);
}

//*****************************************************************
// ibp_cap_set - Sets the requested capability and optionally frees the old one
//*****************************************************************

int ibp_cap_set(ibp_capset_t *caps, int ctype, ibp_cap_t *c, int dofree)
{
    int err = 0;

    if (ctype == IBP_READCAP) {
        if (dofree && caps->readCap) tbx_free(caps->readCap);
        caps->readCap = c;
    } else if (ctype == IBP_WRITECAP) {
        if (dofree && caps->writeCap) tbx_free(caps->writeCap);
        caps->writeCap = c;
    } else if (ctype == IBP_MANAGECAP) {
        if (dofree && caps->manageCap) tbx_free(caps->manageCap);
        caps->manageCap = c;
    } else {
        err = 1;
    }

    return(err);
}

//===================================================================

//*****************************************************************
//  new_ibp_proxy_capstatus -Creates a new ibp_proxy_capstatus_t structure
//*****************************************************************

ibp_proxy_capstatus_t *new_ibp_proxy_capstatus()
{
    ibp_proxy_capstatus_t *cs;

    tbx_type_malloc_clear(cs, ibp_proxy_capstatus_t, 1);
    if (cs == NULL) return(NULL);


    cs->read_refcount = -1;
    cs->write_refcount = -1;
    cs->offset = 0;
    cs->size = 0;
    cs->duration = 0;

    return(cs);
}


//*****************************************************************
//  destroy_ibp_proxy_capstatus - Destroys the ibp_proxy_capstatus_t structure
//*****************************************************************

void destroy_ibp_proxy_capstatus(ibp_proxy_capstatus_t *cs)
{
    tbx_free(cs);
}

//*****************************************************************
// copy_ibp_proxy_capstatus - Copies a the proxy_capstatus info
//*****************************************************************

void copy_ibp_proxy_capstatus(ibp_proxy_capstatus_t *src, ibp_proxy_capstatus_t *dest)
{
    memcpy(dest, src, sizeof(ibp_proxy_capstatus_t));
}

//*****************************************************************
// get_ibp_proxy_capstatus - Returns the requested proxy caps status info
//*****************************************************************

void get_ibp_proxy_capstatus(ibp_proxy_capstatus_t *cs, int *readcount, int *writecount,
                             ibp_off_t *offset, ibp_off_t *size, int *duration)
{
    *readcount = cs->read_refcount;
    *writecount = cs->write_refcount;
    *offset = cs->offset;
    *size = cs->size;
    *duration = cs->duration;
}

//===================================================================

//*****************************************************************
//  new_ibp_capstatus -Creates a new ibp_capstatus_t structure
//*****************************************************************

ibp_capstatus_t *new_ibp_capstatus()
{
    ibp_capstatus_t *cs;

    tbx_type_malloc_clear(cs, ibp_capstatus_t, 1);
    if (cs == NULL) return(NULL);


    cs->readRefCount = -1;
    cs->writeRefCount = -1;
    cs->currentSize = -1;
    cs->maxSize = 0;
    ibp_attributes_set(&(cs->attrib), 0, -1, -1);

    return(cs);
}


//*****************************************************************
//  ibp_cap_destroystatus - Destroys the ibp_capstatus_t structure
//*****************************************************************

void ibp_cap_destroystatus(ibp_capstatus_t *cs)
{
    tbx_free(cs);
}

//*****************************************************************
// copy_ibp_capstatus - Copies a the capstatus info
//*****************************************************************

void copy_ibp_capstatus(ibp_capstatus_t *src, ibp_capstatus_t *dest)
{
    memcpy(dest, src, sizeof(ibp_capstatus_t));
}

//*****************************************************************
// ibp_cap_getstatus - Returns the requested caps status info
//    The attrib pointer is redirected to the CapStatus's attrib
//    field.  As a result it should NOT point to "new"ed attribute
//    structure.
//*****************************************************************

void ibp_cap_getstatus(ibp_capstatus_t *cs, int *readcount, int *writecount,
                       ibp_off_t *current_size, ibp_off_t *max_size, ibp_attributes_t *attrib)
{
    *readcount = cs->readRefCount;
    *writecount = cs->writeRefCount;
    *current_size = cs->currentSize;
    *max_size = cs->maxSize;
    *attrib = cs->attrib;
}

//===================================================================
//  ibp_ridlist_t manipulation routines
//===================================================================

//*****************************************************************

//** Any list already there is replaced

void ridlist_init(ibp_ridlist_t *rlist, int size)
{
    if (rlist->rl) tbx_free(rlist->rl);
    tbx_type_malloc_clear(rlist->rl, ibp_rid_t, size);
    FATAL_UNLESS(rlist->rl != NULL);

    rlist->n = size;
}

//*****************************************************************

ibp_ridlist_t *ibp_ridlist_create()
{
  ibp_ridlist_t *rlist;

  tbx_type_malloc_clear(rlist, ibp_ridlist_t, 1);
  return(rlist);
}

//*****************************************************************

void ibp_ridlist_destroy(ibp_ridlist_t *rlist)
{
    tbx_free(rlist->rl);
    tbx_free(rlist);
}

//*****************************************************************

int ibp_ridlist_size_get(ibp_ridlist_t *rlist)
{
    return(rlist->n);
}

//*****************************************************************

ibp_rid_t ibp_ridlist_element_get(ibp_ridlist_t *rlist, int index)
{
    if ((index < 0) || (index >= rlist->n)) {
        log_printf(0, "ibp_ridlist_element_get:  Invalid index!  size=%d index=%d\n", rlist->n, index);
        ibp_rid_t rid;
        ibp_rid_empty(&rid);
        return(rid);
    }

    return(rlist->rl[index]);
}

//*****************************************************************

char *ibp_rid2str(ibp_rid_t rid, char *buffer)
{
    strncpy(buffer, rid.name, RID_LEN);

    return(buffer);
}

//*****************************************************************

ibp_rid_t ibp_str2rid(char *rid_str)
{
    ibp_rid_t rid;
    strncpy(rid.name, rid_str, RID_LEN-1);
    rid.name[RID_LEN-1] = '\0';

    return(rid);
}

//*****************************************************************

void ibp_rid_empty(ibp_rid_t *rid)
{
    sprintf(rid->name, "0");
}

//*****************************************************************

int ibp_rid_is_empty(ibp_rid_t rid)
{
    if (strcmp(rid.name, "0") == 0) {
        return(1);
    }

    return(0);
}

//*****************************************************************

int ibp_rid_compare(ibp_rid_t rid1, ibp_rid_t rid2)
{
    return(strncmp(rid1.name, rid2.name, RID_LEN));
}




