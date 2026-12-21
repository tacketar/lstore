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

//***********************************************************************
// Server side Pre-shared Key AuthN
//***********************************************************************

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sodium.h>
#include <ex3/system.h>
#include <gop/mq.h>
#include <gop/mq_helpers.h>
#include <gop/mq_stream.h>
#include <tbx/apr_wrapper.h>
#include <tbx/assert_result.h>
#include <tbx/chksum.h>
#include <tbx/fmttypes.h>
#include <tbx/iniparse.h>
#include <tbx/log.h>
#include <tbx/random.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
#include <unistd.h>

#include "authn.h"
#include "psk.h"
#include "service_manager.h"

#define PSK_HANDLE_LEN 32

typedef struct {
    char *account;
    char *key;
    int key_len;
    tbx_stack_t *creds;
    psk_context_t *old_ctx;
} psk_account_t;

typedef struct {
    lio_creds_t c;
    lio_authn_t *an;
    psk_account_t *a;
    tbx_stack_ele_t *ele;
    char handle[PSK_HANDLE_LEN];
    char *hb;         //** Set while the ongoing table has an entry for the creds.  The entry holds a reference.
    int hb_len;
    int count;
    int logged_out;   //** The login's reference has been dropped.  See _apsk_cred_logout().
} psk_creds_t;

static gop_op_status_t bad_creds_status = {.op_status = OP_STATE_FAILURE, .error_code = -ENOKEY };
void apsk_cred_destroy(lio_creds_t *c);

//***********************************************************************
// _psk_key_free - Wipes and frees an account key
//***********************************************************************

static void _psk_key_free(char *key, int key_len)
{
    if (!key) return;
    sodium_memzero(key, key_len);
    tbx_free(key);
}

//***********************************************************************
// _psk_ctx_new - Makes an empty PSK context
//***********************************************************************

static psk_context_t *_psk_ctx_new()
{
    psk_context_t *ctx;

    tbx_type_malloc_clear(ctx, psk_context_t, 1);
    assert_result(tbx_apr_pool_create(&(ctx->mpool), NULL), APR_SUCCESS);
    ctx->accounts = apr_hash_make(ctx->mpool);
    ctx->creds = apr_hash_make(ctx->mpool);
    return(ctx);
}

//***********************************************************************
// _psk_destroy -Destroys the PSK context
//***********************************************************************

void _psk_destroy(lio_authn_t *an)
{
    lio_authn_psk_server_priv_t *ap = an->priv;
    psk_context_t *ctx = ap->ctx;
    apr_ssize_t hlen;
    apr_hash_index_t *hi;
    psk_account_t *pa;
    psk_creds_t *pc;

    //** Teardown the accounts and all creds
    for (hi=apr_hash_first(NULL, ctx->accounts); hi != NULL; hi = apr_hash_next(hi)) {
        apr_hash_this(hi, NULL, &hlen, (void **)&pa);
        while ((pc = tbx_stack_pop(pa->creds)) != NULL) {
            if (pc->c.id != NULL) tbx_free(pc->c.id);
            if (pc->c.descriptive_id) tbx_free(pc->c.descriptive_id);
            if (pc->c.account) tbx_free(pc->c.account);
            if (pc->hb) tbx_free(pc->hb);
            tbx_free(pc);
        }

        tbx_stack_free(pa->creds, 0);
        tbx_free(pa->account);
        _psk_key_free(pa->key, pa->key_len);
        tbx_free(pa);
    }

    //** This destroys both hashes.  Everything in the creds hash was handled in the account purge
    tbx_apr_pool_destroy(ctx->mpool);
    tbx_free(ctx);
}

//***********************************************************************
// _psk_load - Load the creds for use. Each cred has the form:
//
//   [account-<account>]
//   key=<Pre-shared key>
//***********************************************************************

void _psk_load(lio_authn_t *an)
{
    lio_authn_psk_server_priv_t *ap = an->priv;
    tbx_inip_file_t *fd;
    psk_context_t *ctx;
    tbx_inip_group_t *ig;
    tbx_inip_element_t *ele;
    char *key, *value, *account, *etpsk;
    psk_account_t *a;
    psk_creds_t *pc;
    apr_ssize_t hlen;
    apr_hash_index_t *hi;
    char *psk, *text;
    int n, err;

    fd = tbx_inip_file_read(ap->fname, 1);
    if (!fd) {
        log_printf(0, "ERROR: Can't open the PSK file! fname:%s\n", ap->fname);
        fprintf(stderr, "ERROR: Can't open the PSK file! fname:%s\n", ap->fname);
        if (!ap->ctx) ap->ctx = _psk_ctx_new();  //** No accounts until the file can be read
        return;
    }

    //** Make the new context
    ctx = _psk_ctx_new();

    ig = tbx_inip_group_first(fd);
    while (ig != NULL) {
        if (strncmp("account-", tbx_inip_group_get(ig), 8) == 0) { //** Got a PSK
            value = tbx_inip_group_get(ig);
            account = value + 8;  //** Skip over the prefix
            ele = tbx_inip_ele_first(ig);
            etpsk = NULL;
            while (ele != NULL) {
                key = tbx_inip_ele_get_key(ele);
                value = tbx_inip_ele_get_value(ele);
                if (strcmp(key, "key") == 0) etpsk = value;  //** Got a PSK
                ele = tbx_inip_ele_next(ele);
            }

            if ((account) && (etpsk) && (apr_hash_get(ctx->accounts, account, APR_HASH_KEY_STRING))) {  //** Already have it
                log_printf(0, "ERROR: Duplicate section for account %s!  Using the first one. fname:%s\n", account, ap->fname);
                fprintf(stderr, "ERROR: Duplicate section for account %s!  Using the first one. fname:%s\n", account, ap->fname);
            } else if (account && etpsk) { //** Got a valid entry
                //** Convert the PSK to binary
                text = tbx_stk_unescape_text('\\', etpsk);
                tbx_type_malloc_clear(psk, char, PSK_KEY_BYTES);
                n = PSK_KEY_BYTES;
                err = psk_key_decode(psk, text);
                sodium_memzero(text, strlen(text)); tbx_free(text);
                if (err) {  //** A bad key would decode to all zeros, which anyone could use
                    log_printf(0, "ERROR: Bad key for account %s!  It should be %d characters of Z85 text.  Skipping it. fname:%s\n", account, PSK_KEY_TEXT_LEN, ap->fname);
                    fprintf(stderr, "ERROR: Bad key for account %s!  It should be %d characters of Z85 text.  Skipping it. fname:%s\n", account, PSK_KEY_TEXT_LEN, ap->fname);
                    _psk_key_free(psk, n);
                    goto next;
                }

                //** See if it exists in the old context
                a = (ap->ctx) ? apr_hash_get(ap->ctx->accounts, account, APR_HASH_KEY_STRING) : NULL;
                if (a) {  //** It's in the old table
                    if ((n == a->key_len) && (memcmp(a->key, psk, n) == 0)) {  //** And the PSK's are the same so just move everything over
                        _psk_key_free(psk, n);
                        apr_hash_set(ctx->accounts, a->account, APR_HASH_KEY_STRING, a);  //** Add it to the new one
                        apr_hash_set(ap->ctx->accounts, a->account, APR_HASH_KEY_STRING, NULL);  //** Add remove it from the old one

                        //** Now add all the creds to the new table and remove them from the old
                        tbx_stack_move_to_top(a->creds);

                        while ((pc = tbx_stack_get_current_data(a->creds)) != NULL) {
                            apr_hash_set(ctx->creds, pc->handle, PSK_HANDLE_LEN, pc);
                            apr_hash_set(ap->ctx->creds, pc->handle, PSK_HANDLE_LEN, NULL);
                            tbx_stack_move_down(a->creds);
                        }
                    } else {
                        if (tbx_stack_count(a->creds) == 0) { //** No creds so can safely remove
                            apr_hash_set(ap->ctx->accounts, a->account, APR_HASH_KEY_STRING, NULL);  //** Add remove it from the old one
                            tbx_stack_free(a->creds, 0);
                            tbx_free(a->account);
                            _psk_key_free(a->key, a->key_len);
                            tbx_free(a);
                        }
                        a = NULL;
                    }
                }

                //** check if it's new
                if (!a) {
                    tbx_type_malloc_clear(a, psk_account_t, 1);
                    a->creds = tbx_stack_new();
                    a->account = tbx_stk_strdup(account);
                    a->key = psk;
                    a->key_len = n;
                    apr_hash_set(ctx->accounts, a->account, APR_HASH_KEY_STRING, a);  //** Add it to the new one
                }
            }
        }

next:
        ig = tbx_inip_group_next(ig);
    }

    tbx_inip_destroy(fd);

    //** Handle the remainders.  Ones without creds are removed now and the rest are flagged to be
    //** purged when their last creds are destroyed.
    if (ap->ctx) {
        for (hi=apr_hash_first(NULL, ap->ctx->accounts); hi != NULL; hi = apr_hash_next(hi)) {
            apr_hash_this(hi, NULL, &hlen, (void **)&a);
            if (tbx_stack_count(a->creds) == 0) {
                apr_hash_set(ap->ctx->accounts, a->account, APR_HASH_KEY_STRING, NULL);  //** Deleting the current entry is safe
                tbx_stack_free(a->creds, 0);
                tbx_free(a->account);
                _psk_key_free(a->key, a->key_len);
                tbx_free(a);
            } else {
                a->old_ctx = ap->ctx;
            }
        }
        if (apr_hash_count(ap->ctx->accounts) == 0) { //** Nothing left so we can go ahead and clean up
            tbx_apr_pool_destroy(ap->ctx->mpool);
            tbx_free(ap->ctx);
        }
    }
    ap->ctx = ctx;  //** Swing the context
}

//***********************************************************************
//  psk_check_thread - checks for changes in the PSK's
//***********************************************************************

void *psk_check_thread(apr_thread_t *th, void *data)
{
    lio_authn_t *an = data;
    lio_authn_psk_server_priv_t *ap = an->priv;
    apr_time_t dt;
    struct stat sbuf;
    struct timespec modify_time;
    off_t modify_size;

    tbx_monitor_thread_create(MON_MY_THREAD, "psk_check_thread: Monitoring file=%s", ap->fname);
    dt = apr_time_from_sec(ap->check_interval);
    memset(&sbuf, 0, sizeof(sbuf)); stat(ap->fname, &sbuf); modify_time = sbuf.st_mtim; modify_size = sbuf.st_size;

    apr_thread_mutex_lock(ap->lock);
    do {
        log_printf(5, "LOOP START check_interval=%d\n", ap->check_interval);
        tbx_monitor_thread_message(MON_MY_THREAD, "Checking");
        if (stat(ap->fname, &sbuf) != 0) {
            tbx_monitor_thread_message(MON_MY_THREAD, "ERROR: PSK file missing!");
            log_printf(1, "PSK file missing!!! Using old definition. fname=%s\n", ap->fname);
        } else if ((modify_time.tv_sec != sbuf.st_mtim.tv_sec) || (modify_time.tv_nsec != sbuf.st_mtim.tv_nsec) || (modify_size != sbuf.st_size)) {  //** File changed so reload it
            modify_time = sbuf.st_mtim; modify_size = sbuf.st_size;
            tbx_monitor_thread_message(MON_MY_THREAD, "Reloading");
            _psk_load(an);  //** Do a quick check and see if the file has changed
        }
        if (ap->shutdown == 0) apr_thread_cond_timedwait(ap->cond, ap->lock, dt);
    } while (ap->shutdown == 0);
    apr_thread_mutex_unlock(ap->lock);

    return(NULL);
}

//***********************************************************************
// authn_psk_server_get_type - Returns the type
//***********************************************************************

char *authn_psk_server_get_type(lio_creds_t *c)
{
    return(AUTHN_TYPE_PSK_SERVER);
}

//***********************************************************************
// apsk_cred_init - Returns the internal creds if they exists
//***********************************************************************

lio_creds_t *apsk_cred_init(lio_authn_t *an, int type, void **args)
{
    lio_authn_psk_server_priv_t *ap = an->priv;
    lio_creds_t *c = NULL;
    psk_creds_t *pc;
    psk_account_t *a;
    char *ca = (char *)args[0];
    char buf[1024];

    if (type == AUTHN_INIT_LOOKUP) {
        apr_thread_mutex_lock(ap->lock);
        pc = apr_hash_get(ap->ctx->creds, args[0], *(int *)args[1]);
        if (pc) {
            pc->count++;
            if (tbx_log_level() > 5) { notify_printf(ap->notify, 1, NULL, "CREDS_INCR: count=%d creds_id=%s\n", pc->count, pc->c.descriptive_id); }
            c = &(pc->c);
        }
        apr_thread_mutex_unlock(ap->lock);
    } else if (type == AUTHN_INIT_DEFAULT) { //** This can ONLY be called from the current process so we make a creds for use without checking PW
        //** Make the new creds
        apr_thread_mutex_lock(ap->lock);
        a = apr_hash_get(ap->ctx->accounts, ca, APR_HASH_KEY_STRING);
        if (a == NULL) {
            fprintf(stderr, "ERROR: apsk_cred_init: Unknown user: %s\n", ca);
            apr_thread_mutex_unlock(ap->lock);
            return(NULL);
        }

        tbx_type_malloc_clear(pc, psk_creds_t, 1);
        cred_default_init(&(pc->c), NULL, NULL);
        pc->an = an;
        pc->count = 1;
        pc->c.priv = pc;
        pc->c.destroy = apsk_cred_destroy;
        if (pc->c.id) tbx_free(pc->c.id);
        snprintf(buf, sizeof(buf), "%s:INTERNAL", ca);
        pc->c.id = tbx_stk_strdup(ca); pc->c.id_len = strlen(ca);
        if (pc->c.account) tbx_free(pc->c.account);
        pc->c.account = tbx_stk_strdup(ca); pc->c.account_len = strlen(ca);
        if (pc->c.descriptive_id) tbx_free(pc->c.descriptive_id);
        pc->c.descriptive_id = tbx_stk_strdup(buf); pc->c.descriptive_id_len = strlen(buf);
        tbx_random_get_bytes(pc->handle, PSK_HANDLE_LEN);
        pc->c.handle = pc->handle;
        pc->c.handle_len = PSK_HANDLE_LEN;
        pc->a = a;
        tbx_stack_push(a->creds, pc);
        pc->ele = tbx_stack_get_current_ptr(a->creds);
        apr_hash_set(ap->ctx->creds, pc->c.handle, pc->c.handle_len, pc);
        c = &(pc->c);
        apr_thread_mutex_unlock(ap->lock);  //** Held so a login or reload can't change the tables underneath us
    }
    return(c);
}

//***********************************************************************
//  apsk_cred_destroy - Releases the credential
//***********************************************************************

void apsk_cred_destroy(lio_creds_t *c)
{
    psk_creds_t *pc = c->priv;
    lio_authn_psk_server_priv_t *ap = pc->an->priv;
    psk_context_t *ctx;
    psk_account_t *a;
    intptr_t key;

    apr_thread_mutex_lock(ap->lock);
    pc->count--;
    if (pc->count == 0) {  //** This one is done so reap it
        //** Remove it from the ongoing if it's listed.  The entry holds a reference so it should already be gone.
        if (pc->hb) {
            key = ONGOING_PTR2KEY(c);
            gop_mq_ongoing_remove(ap->ongoing, pc->hb, pc->hb_len, key, 1);
            tbx_free(pc->hb);
            pc->hb = NULL;
            pc->hb_len = 0;
        }

        notify_printf(ap->notify, 1, NULL, "CREDS_DESTROY: creds=%s\n", pc->c.descriptive_id);
        if (pc->c.id != NULL) tbx_free(pc->c.id);
        if (pc->c.account != NULL) tbx_free(pc->c.account);
        if (pc->c.descriptive_id) tbx_free(pc->c.descriptive_id);
        tbx_stack_move_to_ptr(pc->a->creds, pc->ele);
        tbx_stack_delete_current(pc->a->creds, 0, 0);

        apr_hash_set(ap->ctx->creds, pc->c.handle, pc->c.handle_len, NULL);

        a = pc->a; //** Get the account before freeing the creds
        tbx_free(pc);

        if (a->old_ctx) { //** check if we do garbage collection
            ctx = a->old_ctx;
            if (tbx_stack_count(a->creds) == 0) {
                apr_hash_set(ctx->accounts, a->account, APR_HASH_KEY_STRING, NULL);
                tbx_free(a->account);
                _psk_key_free(a->key, a->key_len);
                tbx_stack_free(a->creds, 0);
                tbx_free(a);

                if (apr_hash_count(ctx->accounts) == 0) { //** Nothing left
                    tbx_apr_pool_destroy(ctx->mpool);
                    tbx_free(ctx);
                }
            }
        }
    } else {
        if (tbx_log_level() > 5) { notify_printf(ap->notify, 1, NULL, "CREDS_DECR: count=%d creds=%s\n", pc->count, pc->c.descriptive_id); }
    }
    apr_thread_mutex_unlock(ap->lock);

    return;
}

//***********************************************************************
// apsk_frame_is_string - Returns 1 if the frame data is a NULL terminated
//    string that fits in the frame and 0 otherwise.
//***********************************************************************

static int apsk_frame_is_string(const char *s, int len)
{
    return(((s) && (len > 0) && (s[len-1] == '\0')) ? 1 : 0);
}

//***********************************************************************
// apsk_login - Does the Actual AuthN.  The id and did have to be NULL
//    terminated strings and the encrypted packet no bigger than the
//    client can send.
//***********************************************************************

lio_creds_t *apsk_login(lio_authn_t *an, char *id, int id_len, char *did, int did_len, char *encrypted, int encrypted_len, char *nonce, int nonce_len, char **nonce_new, char **p_new, int *p_len)
{
    lio_authn_psk_server_priv_t *ap = an->priv;
    psk_creds_t *pc;
    psk_account_t *a;
    lio_creds_t *c = NULL;
    int n;
    char decrypted[PSK_MAX_PACKET+1024];

    if ((!apsk_frame_is_string(id, id_len)) || (!apsk_frame_is_string(did, did_len))) return(NULL);
    if ((encrypted_len < 0) || (encrypted_len > (int)(PSK_MAX_PACKET + crypto_secretbox_MACBYTES))) return(NULL);

    apr_thread_mutex_lock(ap->lock);
    a = apr_hash_get(ap->ctx->accounts, id, APR_HASH_KEY_STRING);
    if (!a) goto fail;

    //** Decrypt the message
    if (nonce_len != crypto_secretbox_NONCEBYTES) goto fail;
    n = encrypted_len-crypto_secretbox_MACBYTES;
    if (n < SALT_BYTES) goto fail;
    if (crypto_secretbox_open_easy((unsigned char *)decrypted, (unsigned char *)encrypted, encrypted_len, (unsigned char *)nonce, (unsigned char *)a->key) != 0) goto fail;

    decrypted[n] = '\0';

    //** Validate the did matches
    if (strcmp(did, decrypted + SALT_BYTES) != 0) goto fail;

    //** Make the new creds
    tbx_type_malloc_clear(pc, psk_creds_t, 1);
    cred_default_init(&(pc->c), NULL, NULL);
    pc->an = an;
    pc->count = 1;
    pc->c.priv = pc;
    pc->c.destroy = apsk_cred_destroy;
    if (pc->c.id) tbx_free(pc->c.id);
    pc->c.id = tbx_stk_strdup(id); pc->c.id_len = strlen(id);
    if (pc->c.account) tbx_free(pc->c.account);
    pc->c.account = tbx_stk_strdup(id); pc->c.account_len = strlen(id);
    if (pc->c.descriptive_id) tbx_free(pc->c.descriptive_id);
    pc->c.descriptive_id = tbx_stk_strdup(did); pc->c.descriptive_id_len = strlen(did);
    tbx_random_get_bytes(pc->handle, PSK_HANDLE_LEN);
    pc->c.handle = pc->handle;
    pc->c.handle_len = PSK_HANDLE_LEN;
    pc->a = a;
    tbx_stack_push(a->creds, pc);
    pc->ele = tbx_stack_get_current_ptr(a->creds);
    apr_hash_set(ap->ctx->creds, pc->c.handle, pc->c.handle_len, pc);
    c = &(pc->c);

    //** Package it up using the original salt
    tbx_type_malloc_clear(*nonce_new, char, crypto_secretbox_NONCEBYTES);
    tbx_random_get_bytes(*nonce_new, crypto_secretbox_NONCEBYTES);  //** This is the nonce
    *p_len = crypto_secretbox_MACBYTES + SALT_BYTES + c->handle_len;
    tbx_type_malloc_clear(*p_new, char, *p_len);
    memcpy(decrypted + SALT_BYTES, c->handle, c->handle_len);
    crypto_secretbox_easy((unsigned char *)(*p_new), (unsigned char *)decrypted, SALT_BYTES+c->handle_len, (unsigned char *)(*nonce_new), (unsigned char *)a->key);

fail:
    apr_thread_mutex_unlock(ap->lock);

    return(c);
}

//***********************************************************************
// _apsk_cred_logout - Ends a login.  The client's logout and the ongoing
//    close of its heartbeat can both happen, in either order, so the login's
//    reference is only dropped by the first one.  The ongoing entry has its
//    own reference, which keeps the creds around until its close is done with
//    them.  It's dropped by whoever takes the entry out of the table: the close,
//    flagged by ongoing_closed, or this routine on a logout.
//    The caller holds ap->lock and drops the references flagged in drop_login
//    and drop_ongoing with an_cred_destroy() after unlocking.
//***********************************************************************

static void _apsk_cred_logout(lio_authn_psk_server_priv_t *ap, psk_creds_t *pc, int ongoing_closed, int *drop_login, int *drop_ongoing)
{
    *drop_login = (pc->logged_out == 0);
    pc->logged_out = 1;

    *drop_ongoing = 0;
    if (pc->hb) {
        if (ongoing_closed) {
            *drop_ongoing = 1;
        } else if (gop_mq_ongoing_remove(ap->ongoing, pc->hb, pc->hb_len, ONGOING_PTR2KEY(&(pc->c)), 0) != NULL) {
            *drop_ongoing = 1;  //** We took it out so it won't be closed.  If it's not there a close has it.
        }

        if (*drop_ongoing) {
            tbx_free(pc->hb);
            pc->hb = NULL;
            pc->hb_len = 0;
        }
    }
}

//***********************************************************************
// apsk_cred_logout_fn - Actual cred logout routine
//***********************************************************************

gop_op_status_t apsk_cred_logout_fn(void *arg, int id)
{
    lio_creds_t *c = arg;
    psk_creds_t *pc = c->priv;
    lio_authn_psk_server_priv_t *ap = pc->an->priv;

    notify_printf(ap->notify, 1, NULL, "CREDS_LOGOUT: count=%d creds=%s\n", pc->count, c->descriptive_id);
    an_cred_destroy(c);

    return(gop_success_status);
}

//***********************************************************************
// apsk_cred_logout_gop - Does the logout when clients close
//***********************************************************************

gop_op_generic_t *apsk_cred_logout_gop(void *arg, void *handle)
{
    lio_authn_t *an = arg;
    lio_authn_psk_server_priv_t *ap = an->priv;
    lio_creds_t *c = handle;

    return(gop_tp_op_new(ap->tpc, NULL, apsk_cred_logout_fn, (void *)c, NULL, 1));
}

//***********************************************************************
// apsk_cred_logout_ongoing_fn - Cred logout routine from a failed heartbeat
//***********************************************************************

gop_op_status_t apsk_cred_logout_ongoing_fn(void *arg, int id)
{
    lio_creds_t *c = arg;
    psk_creds_t *pc = c->priv;
    lio_authn_psk_server_priv_t *ap = pc->an->priv;
    int drop_login, drop_ongoing;

    //** The ongoing entry's reference keeps the creds valid until we drop it
    apr_thread_mutex_lock(ap->lock);
    notify_printf(ap->notify, 1, NULL, "CREDS_LOGOUT: ONGOING_FAIL - count=%d logged_out=%d creds=%s\n", pc->count, pc->logged_out, c->descriptive_id);
    _apsk_cred_logout(ap, pc, 1, &drop_login, &drop_ongoing);
    apr_thread_mutex_unlock(ap->lock);

    if (drop_login) an_cred_destroy(c);
    if (drop_ongoing) an_cred_destroy(c);

    return(gop_success_status);
}

//***********************************************************************
// apsk_cred_logout_ongoing_gop - Does the logout when clients close
//***********************************************************************

gop_op_generic_t *apsk_cred_logout_ongoing_gop(void *arg, void *handle)
{
    lio_authn_t *an = arg;
    lio_authn_psk_server_priv_t *ap = an->priv;
    lio_creds_t *c = handle;

    return(gop_tp_op_new(ap->tpc, NULL, apsk_cred_logout_ongoing_fn, (void *)c, NULL, 1));
}

//***********************************************************************
// apsk_authn_cb - Processes the Login callback
//***********************************************************************

void apsk_authn_cb(void *arg, gop_mq_task_t *task)
{
    lio_authn_t *an = arg;
    lio_creds_t *c;
    psk_creds_t *pc;
    lio_authn_psk_server_priv_t *ap = an->priv;
    gop_mq_frame_t *cid, *fid, *fdid, *fnonce, *fpacket, *fhb;
    char *id, *did, *encrypted, *nonce, *nonce_new, *return_packet, *hb;
    int id_len, did_len, encrypted_len, nonce_len, hb_len, return_len;
    mq_msg_t *msg, *response;
    gop_op_status_t status;

    log_printf(5, "Processing incoming request\n");

    //** Parse the command.
    msg = task->msg;
    gop_mq_remove_header(msg, 0);

    cid = mq_msg_pop(msg);  //** This is the command ID
    gop_mq_frame_destroy(mq_msg_pop(msg));  //** Drop the application command frame

    fid = mq_msg_pop(msg);  //** This has the Account/ID
    gop_mq_get_frame(fid, (void **)&id, &id_len);
    fdid = mq_msg_pop(msg);  //** This has the Descriptive Account/ID
    gop_mq_get_frame(fdid, (void **)&did, &did_len);
    fnonce = mq_msg_pop(msg);  //** This has the nonce
    gop_mq_get_frame(fnonce, (void **)&nonce, &nonce_len);
    fpacket = mq_msg_pop(msg);  //** This has the encrypted packet
    gop_mq_get_frame(fpacket, (void **)&encrypted, &encrypted_len);

    //** Make the new creds
    c = apsk_login(an, id, id_len, did, did_len, encrypted, encrypted_len, nonce, nonce_len, &nonce_new, &return_packet, &return_len);
    if (c) {
        notify_printf(ap->notify, 1, NULL, "CREDS_LOGIN: creds=%s\n", c->descriptive_id);
        status = gop_success_status;
        fhb = mq_msg_pop(msg);  //** This has the heartbeat from for tracking
        gop_mq_get_frame(fhb, (void **)&hb, &hb_len);
        pc = c->priv;
        apr_thread_mutex_lock(ap->lock);
        tbx_type_malloc(pc->hb, char, hb_len+1);  //** The frame isn't NULL terminated so copy it by length
        if (hb_len > 0) memcpy(pc->hb, hb, hb_len);
        pc->hb[hb_len] = '\0';
        pc->hb_len = hb_len;
        pc->count++;  //** The ongoing entry's reference.  See _apsk_cred_logout().
        apr_thread_mutex_unlock(ap->lock);
        gop_mq_ongoing_add(ap->ongoing, 1, hb, hb_len, ONGOING_PTR2KEY(c), (void *)c, (gop_mq_ongoing_fail_fn_t)apsk_cred_logout_ongoing_gop, an, NULL, NULL);
        gop_mq_frame_destroy(fhb);
    } else {
        if (!apsk_frame_is_string(id, id_len)) id = "NULL";
        if (!apsk_frame_is_string(did, did_len)) did = "NULL";
        notify_printf(ap->notify, 1, NULL, "CREDS_LOGIN: ERROR: Failed login!!!  cred_id=%s cred_did=%s\n", id, did);
        gop_mq_frame_destroy(mq_msg_pop(msg));  //** This has the heartbeat from for tracking which we don't need on failure
        status = bad_creds_status;
    }

    gop_mq_frame_destroy(fid);
    gop_mq_frame_destroy(fdid);
    gop_mq_frame_destroy(fpacket);
    gop_mq_frame_destroy(fnonce);

    //** Form the response
    response = gop_mq_make_response_core_msg(msg, cid);
    gop_mq_msg_append_frame(response, gop_mq_make_status_frame(status));  //** Status
    if (c) {  //** Add the nonce and creds packet
        gop_mq_msg_append_mem(response, nonce_new, crypto_secretbox_NONCEBYTES, MQF_MSG_AUTO_FREE);  //** Nonce
        gop_mq_msg_append_mem(response, return_packet, return_len, MQF_MSG_AUTO_FREE);  //** Creds handle
    }
    gop_mq_msg_append_mem(response, NULL, 0, MQF_MSG_KEEP_DATA);  //** Empty frame

    //** Lastly send it
    gop_mq_submit(ap->server_portal, gop_mq_task_new(ap->mqc, response, NULL, NULL, 30));
    log_printf(5, "END status=%d\n", status.op_status);
}


//***********************************************************************
// apsk_logout_cb - Processes the Logout callback
//***********************************************************************

void apsk_logout_cb(void *arg, gop_mq_task_t *task)
{
    lio_authn_t *an = arg;
    int len, drop_login, drop_ongoing;
    void *ptr;
    lio_authn_psk_server_priv_t *ap = an->priv;
    psk_creds_t *pc;
    gop_mq_frame_t *cid, *fcred;
    mq_msg_t *msg, *response;
    gop_op_status_t status;

    log_printf(5, "Processing incoming request\n");

    //** Parse the command.
    msg = task->msg;
    gop_mq_remove_header(msg, 0);

    cid = mq_msg_pop(msg);  //** This is the command ID
    gop_mq_frame_destroy(mq_msg_pop(msg));  //** Drop the application command frame

    fcred = mq_msg_pop(msg); //** This is the creds handle
    gop_mq_get_frame(fcred, &ptr, &len);

    //** Decide what to drop while we hold the lock.  Once it's released the creds are only safe while we still
    //** hold the login's reference.
    drop_login = drop_ongoing = 0;
    apr_thread_mutex_lock(ap->lock);
    pc = apr_hash_get(ap->ctx->creds, ptr, len);
    if (pc) {
        notify_printf(ap->notify, 1, NULL, "CREDS_LOGOUT: count=%d logged_out=%d creds=%s\n", pc->count, pc->logged_out, pc->c.descriptive_id);
        _apsk_cred_logout(ap, pc, 0, &drop_login, &drop_ongoing);
    }
    apr_thread_mutex_unlock(ap->lock);

    if (drop_login) an_cred_destroy(&(pc->c));
    if (drop_ongoing) an_cred_destroy(&(pc->c));
    status = (pc) ? gop_success_status : gop_failure_status;

    gop_mq_frame_destroy(fcred);

    //** Form the response
    response = gop_mq_make_response_core_msg(msg, cid);
    gop_mq_msg_append_frame(response, gop_mq_make_status_frame(status));  //** Status
    gop_mq_msg_append_mem(response, NULL, 0, MQF_MSG_KEEP_DATA);  //** Empty frame

    //** Lastly send it
    gop_mq_submit(ap->server_portal, gop_mq_task_new(ap->mqc, response, NULL, NULL, 30));
    log_printf(5, "END status=%d\n", status.op_status);
}

//***********************************************************************
// apsk_server_account_print_'running_config - Prints the running config accounts
//***********************************************************************

void apsk_server_accounts_print_running_config(lio_authn_t *an, FILE *fd)
{
    lio_authn_psk_server_priv_t *ap = an->priv;
    psk_context_t *ctx;
    apr_ssize_t hlen;
    apr_hash_index_t *hi;
    psk_account_t *pa;
    psk_creds_t *pc;
    unsigned char fp[8];
    char fp_hex[2*sizeof(fp)+1];

    fprintf(fd, "#----------------PSK Accounts start------------------\n");

    apr_thread_mutex_lock(ap->lock);
    ctx = ap->ctx;  //** A reload can replace it so only look at it while locked
    for (hi=apr_hash_first(NULL, ctx->accounts); hi != NULL; hi = apr_hash_next(hi)) {
        apr_hash_this(hi, NULL, &hlen, (void **)&pa);
        fprintf(fd, "[account-%s]\n", pa->account);
        if (pa->key_len != PSK_KEY_BYTES) {
            fprintf(fd, "#ERROR: Key is the wrong size! keylen=%d\n", pa->key_len);
        } else {  //** Only a fingerprint so no key material lands in the dump
            crypto_generichash(fp, sizeof(fp), (unsigned char *)pa->key, pa->key_len, NULL, 0);
            sodium_bin2hex(fp_hex, sizeof(fp_hex), fp, sizeof(fp));
            fprintf(fd, "key_fingerprint = %s  #BLAKE2b-64 of the key\n", fp_hex);
        }
        tbx_stack_move_to_top(pa->creds);
        while ((pc = tbx_stack_get_current_data(pa->creds)) != NULL) {
            fprintf(fd, "creds=%s\n", an_cred_get_descriptive_id(&(pc->c), NULL));
            tbx_stack_move_down(pa->creds);
        }
        fprintf(fd, "\n");
    }
    apr_thread_mutex_unlock(ap->lock);

    fprintf(fd, "#----------------PSK Accounts end------------------\n");
    fprintf(fd, "\n");
}

//***********************************************************************
// apsk_server_print_running_config - Prints the running config
//***********************************************************************

void apsk_server_print_running_config(lio_authn_t *an, FILE *fd, int print_section_heading)
{
    lio_authn_psk_server_priv_t *ap = an->priv;

    if (print_section_heading) fprintf(fd, "[%s]\n", ap->section);
    fprintf(fd, "type = %s\n", AUTHN_TYPE_PSK_SERVER);
    if (ap->hostname) {
        fprintf(fd, "address = %s\n", ap->hostname);
        fprintf(fd, "ongoing_interval = %d #seconds\n", ap->ongoing_interval);
    } else {
        fprintf(fd, "# Using global host portal for address\n");
        fprintf(fd, "# Using global host portal for ongoing_interval\n");
    }
    fprintf(fd, "fname = %s\n", ap->fname);
    fprintf(fd, "check_interval = %d\n", ap->check_interval);
    fprintf(fd, "\n");

    //** Now dump the accounts and active credentials
    apsk_server_accounts_print_running_config(an, fd);
}

//***********************************************************************
// authn_psk_server_destroy - Destroys the PSK server AuthN service
//***********************************************************************

void authn_psk_server_destroy(lio_authn_t *an)
{
    lio_authn_psk_server_priv_t *ap = an->priv;
    apr_status_t value;

    apr_thread_mutex_lock(ap->lock);
    ap->shutdown = 1;
    apr_thread_cond_broadcast(ap->cond);
    apr_thread_mutex_unlock(ap->lock);

    //** Wait for it to shutdown
    apr_thread_join(&value, ap->check_thread);

    //** Remove the server portal if needed)
    if (ap->hostname) {
        gop_mq_portal_remove(ap->mqc, ap->server_portal);
        gop_mq_ongoing_destroy(ap->ongoing);  //** Shutdown the ongoing thread and task
        gop_mq_portal_destroy(ap->server_portal);
        tbx_free(ap->hostname);
    }

    _psk_destroy(an);

    if (ap->section) tbx_free(ap->section);
    if (ap->fname) tbx_free(ap->fname);

    apr_thread_mutex_destroy(ap->lock);
    apr_thread_cond_destroy(ap->cond);
    tbx_apr_pool_destroy(ap->mpool);
    tbx_free(ap);
    tbx_free(an);
}

//***********************************************************************
// authn_psk_server_create - Create a Fake AuthN service
//***********************************************************************

lio_authn_t *authn_psk_server_create(lio_service_manager_t *ess, tbx_inip_file_t *ifd, char *section)
{
    lio_authn_t *an;
    lio_authn_psk_server_priv_t *ap;
    gop_mq_command_table_t *ctable;

    tbx_type_malloc(an, lio_authn_t, 1);
    tbx_type_malloc(ap, lio_authn_psk_server_priv_t, 1);
    an->priv = ap;

    ap->section = tbx_stk_strdup(section);
    ap->fname = tbx_inip_get_string(ifd, section, "fname", "psk.cfg");  //** Get the file to monitor
    ap->check_interval = tbx_inip_get_integer(ifd, section, "check_interval", 60);
    if (ap->check_interval < 1) {  //** 0 would have the check thread spin
        log_printf(0, "WARNING: check_interval=%d is too small.  Using 60 seconds\n", ap->check_interval);
        fprintf(stderr, "WARNING: check_interval=%d is too small.  Using 60 seconds\n", ap->check_interval);
        ap->check_interval = 60;
    }
    ap->ongoing_interval = tbx_inip_get_integer(ifd, section, "ongoing_interval", 60);
    ap->hostname = tbx_inip_get_string(ifd, section, "address", NULL);

    //** Make the locks and cond variables
    assert_result(tbx_apr_pool_create(&(ap->mpool), NULL), APR_SUCCESS);
    apr_thread_mutex_create(&(ap->lock), APR_THREAD_MUTEX_DEFAULT, ap->mpool);
    apr_thread_cond_create(&(ap->cond), ap->mpool);

    an->print_running_config = apsk_server_print_running_config;
    an->cred_init = apsk_cred_init;
    an->destroy = authn_psk_server_destroy;

    //** Load the credentials
    _psk_load(an);

    //** Spawn the thread checking for changes
    tbx_thread_create_assert(&(ap->check_thread), NULL, psk_check_thread, (void *)an, ap->mpool);

    //** Get the notify handle
    ap->notify = lio_lookup_service(ess, ESS_RUNNING, ESS_NOTIFY); FATAL_UNLESS(ap->notify != NULL);

    //** Get the thread pool
    ap->tpc = lio_lookup_service(ess, ESS_RUNNING, ESS_TPC_UNLIMITED); FATAL_UNLESS(ap->tpc != NULL);

    //** Get the MQC
    ap->mqc = lio_lookup_service(ess, ESS_RUNNING, ESS_MQ); FATAL_UNLESS(ap->mqc != NULL);

    //** Install the commands in the server portal and create the ongoing object if needed
    if (ap->hostname) {
        ap->server_portal = gop_mq_portal_create(ap->mqc, ap->hostname, MQ_CMODE_SERVER);
    } else {
        ap->server_portal = lio_lookup_service(ess, ESS_RUNNING, ESS_SERVER_PORTAL); FATAL_UNLESS(ap->server_portal != NULL);
    }

    //** Get the command table and install our command
    ctable = gop_mq_portal_command_table(ap->server_portal);
    gop_mq_command_set(ctable, PSK_CLIENT_AUTHN_KEY, PSK_CLIENT_AUTHN_KEY_SIZE, an, apsk_authn_cb);
    gop_mq_command_set(ctable, PSK_CLIENT_LOGOUT_KEY, PSK_CLIENT_LOGOUT_KEY_SIZE, an, apsk_logout_cb);

    //** See if we need to set up our own ongoing process
    if (ap->hostname) {
        ap->ongoing = gop_mq_ongoing_create(ap->mqc, ap->server_portal, ap->ongoing_interval, ONGOING_SERVER, (gop_thread_pool_context_t *)lio_lookup_service(ess, ESS_RUNNING, ESS_TPC_ONGOING));
        FATAL_UNLESS(ap->ongoing != NULL);

        //** This is to handle client stream responses
        gop_mq_command_set(ctable, MQS_MORE_DATA_KEY, MQS_MORE_DATA_SIZE, ap->ongoing, gop_mqs_server_more_cb);
        gop_mq_portal_install(ap->mqc, ap->server_portal);
    } else {
        ap->ongoing = lio_lookup_service(ess, ESS_RUNNING, ESS_ONGOING_SERVER); FATAL_UNLESS(ap->ongoing != NULL);
    }

    return(an);
}
