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
// client side Pre-shared Key AuthN
//***********************************************************************

#include <sys/types.h>
#include <sys/stat.h>
#include <linux/limits.h>
#include <sodium.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <gop/mq_helpers.h>
#include <tbx/assert_result.h>
#include <tbx/fmttypes.h>
#include <tbx/iniparse.h>
#include <tbx/log.h>
#include <tbx/random.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
#include <unistd.h>
#include <ex3/system.h>

#include "authn.h"
#include "psk.h"
#include "service_manager.h"

typedef struct {
    char *psk;
    char *salt;
    lio_creds_t *c;
} psk_exchange_state_t;

static lio_authn_psk_client_priv_t psk_default_options = {
    .remote_host_string = "${host}",
    .heartbeat = 60,
};

//***********************************************************************
// authn_psk_client_get_type - Returns the type
//***********************************************************************

char *authn_psk_client_get_type(lio_creds_t *c)
{
    return(AUTHN_TYPE_PSK_CLIENT);
}

//***********************************************************************
// psk_response_status - Handles a response that just returns the status
//***********************************************************************

gop_op_status_t psk_response_status(void *task_arg, int tid)
{
    gop_mq_task_t *task = (gop_mq_task_t *)task_arg;
    gop_op_status_t status;

    log_printf(5, "START\n");

    //** Parse the response
    gop_mq_remove_header(task->response, 1);

    status = gop_mq_read_status_frame(gop_mq_msg_first(task->response), 0);
    log_printf(5, "END status=%d %d\n", status.op_status, status.error_code);

    return(status);
}

//***********************************************************************
// psk_logout - Does the logout exchange
//***********************************************************************

void psk_logout(lio_authn_t *an, lio_creds_t *c)
{
    lio_authn_psk_client_priv_t *ap = an->priv;
    mq_msg_t *msg;
    void *chandle;
    int len;

    //** Form the message
    msg = gop_mq_make_exec_core_msg(ap->remote_host, 1);
    gop_mq_msg_append_mem(msg, PSK_CLIENT_LOGOUT_KEY, PSK_CLIENT_LOGOUT_KEY_SIZE, MQF_MSG_KEEP_DATA);
    chandle = an_cred_get_handle(c, &len);
    gop_mq_msg_append_mem(msg, chandle, len, MQF_MSG_KEEP_DATA);
    gop_mq_msg_append_mem(msg, NULL, 0, MQF_MSG_KEEP_DATA);

    //** Make the gop
    gop_sync_exec(gop_mq_op_new(ap->mqc, msg, psk_response_status, &an, NULL, 60));

    return;
}

//***********************************************************************
// authn_psk_client_cred_destroy - Destroy the psk_client credentials
//***********************************************************************

void authn_psk_client_cred_destroy(lio_creds_t *c)
{
    lio_authn_t *an = c->priv;
    lio_authn_psk_client_priv_t *ap = an->priv;

    psk_logout(an, c);
    notify_printf(ap->notify, 1, NULL, "CREDS_DESTROY: creds=%s\n", c->descriptive_id);
    if (c->handle != NULL) tbx_free(c->handle);
    if (c->id != NULL) tbx_free(c->id);
    if (c->account != NULL) tbx_free(c->account);
    if (c->descriptive_id != NULL) tbx_free(c->descriptive_id);
    tbx_free(c);
}


//***********************************************************************
// psk_response_exchange - Handles the PSK exchange response
//***********************************************************************

gop_op_status_t psk_response_exchange(void *task_arg, int tid)
{
    gop_mq_task_t *task = (gop_mq_task_t *)task_arg;
    psk_exchange_state_t *pxs = task->arg;
    lio_creds_t *c = pxs->c;
    lio_authn_t *an = c->priv;
    lio_authn_psk_client_priv_t *ap = an->priv;
    gop_op_status_t status;
    unsigned char *nonce;
    char *data, *decrypted;
    int len, nonce_len;

    log_printf(10, "Processing PSK response. account=%s\n", an_cred_get_id(c, NULL));

    //** Parse the response
    gop_mq_remove_header(task->response, 1);

    //** Get the status frame
    status = gop_mq_read_status_frame(gop_mq_msg_first(task->response), 0);

    log_printf(10, "Processing PSK response. account=%s status=%d\n", an_cred_get_id(c, NULL), status.op_status);

    if (status.op_status != OP_STATE_SUCCESS) {
        log_printf(0, "ERROR: PSK exchange failed! account:%s\n", an_cred_get_id(c, NULL));
        fprintf(stderr, "ERROR: PSK exchange failed! account:%s\n", an_cred_get_id(c, NULL));
        exit(1);
    }

    //** Get the nonce
    gop_mq_get_frame(gop_mq_msg_next(task->response), (void **)&nonce, &nonce_len);
    if (nonce_len != crypto_secretbox_NONCEBYTES) {
        log_printf(0, "ERROR: PSK exchange failed! Missing nonce! account:%s nonce_len=%d\n", an_cred_get_id(c, NULL), nonce_len);
        fprintf(stderr, "ERROR: PSK exchange failed! Missing nonce! account:%s nonce_len=%d\n", an_cred_get_id(c, NULL), nonce_len);
        exit(2);
    }

    //** This is the frame with the encrypted handle
    gop_mq_get_frame(gop_mq_msg_next(task->response), (void **)&data, &len);
    if (data == NULL) {
        log_printf(0, "ERROR: PSK exchange failed! Missing creds handle! account:%s\n", an_cred_get_id(c, NULL));
        fprintf(stderr, "ERROR: PSK exchange failed! Missing creds handle! account:%s\n", an_cred_get_id(c, NULL));
        exit(3);
    }

    //** Decrypt the message
    tbx_type_malloc_clear(decrypted, char, len);
    if (crypto_secretbox_open_easy((unsigned char *)decrypted, (unsigned char *)data, len, nonce, (unsigned char *)pxs->psk) != 0) {
        tbx_free(decrypted);
        log_printf(0, "ERROR: PSK exchange failed! Forged message! account:%s\n", an_cred_get_id(c, NULL));
        fprintf(stderr, "ERROR: PSK exchange failed! Forged message! account:%s\n", an_cred_get_id(c, NULL));
        exit(4);
    }

    //** Validate it by checking the salt
    if (memcmp(decrypted, pxs->salt, SALT_BYTES) != 0) {
        tbx_free(decrypted);
        log_printf(0, "ERROR: PSK exchange failed! Salt doesn't match! account:%s\n", an_cred_get_id(c, NULL));
        fprintf(stderr, "ERROR: PSK exchange failed! Salt doesn't match! account:%s\n", an_cred_get_id(c, NULL));
        exit(5);
    }

    //** Get the handle
    c->handle_len = len - crypto_secretbox_MACBYTES - SALT_BYTES;
    tbx_type_malloc(c->handle, char, c->handle_len);
    memcpy(c->handle, decrypted + SALT_BYTES, c->handle_len);

    tbx_free(decrypted);

    //** Add it to the tracking
    gop_mq_ongoing_host_inc(ap->ongoing, ap->remote_host, ap->host_id, ap->host_id_len, ap->heartbeat);
    return(status);
}

//***********************************************************************
// _psk_exchange - Does the key exchange with the server
//***********************************************************************

void psk_exchange(lio_authn_t *an, lio_creds_t *c, char *key)
{
    lio_authn_psk_client_priv_t *ap = an->priv;
    mq_msg_t *msg;
    int len;
    int n;
    char *ptr;
    char salt[SALT_BYTES];
    unsigned char nonce[crypto_secretbox_NONCEBYTES];
    char bufin[PSK_MAX_PACKET];
    char bufout[PSK_MAX_PACKET+crypto_secretbox_MACBYTES];
    psk_exchange_state_t pxs;


    //** Get the salt and make the box
    tbx_random_get_bytes(salt, SALT_BYTES);
    tbx_random_get_bytes(nonce, sizeof(nonce));
    memcpy(bufin, salt, SALT_BYTES);
    ptr = an_cred_get_descriptive_id(c, &len);
    memcpy(bufin + SALT_BYTES, ptr, len+1);
    n = SALT_BYTES+len+1;
    crypto_secretbox_easy((unsigned char *)bufout, (unsigned char *)bufin, n, nonce, (unsigned char *)key);
    pxs.psk = key;
    pxs.salt = salt;
    pxs.c = c;

    //** Form the message
    msg = gop_mq_make_exec_core_msg(ap->remote_host, 1);
    gop_mq_msg_append_mem(msg, PSK_CLIENT_AUTHN_KEY, PSK_CLIENT_AUTHN_KEY_SIZE, MQF_MSG_KEEP_DATA);
    ptr = an_cred_get_id(c, &len); gop_mq_msg_append_mem(msg, ptr, len+1, MQF_MSG_KEEP_DATA);
    ptr = an_cred_get_descriptive_id(c, &len); gop_mq_msg_append_mem(msg, ptr, len+1, MQF_MSG_KEEP_DATA);
    gop_mq_msg_append_mem(msg, nonce, sizeof(nonce), MQF_MSG_KEEP_DATA);
    gop_mq_msg_append_mem(msg, bufout, crypto_secretbox_MACBYTES+n, MQF_MSG_KEEP_DATA);
    gop_mq_msg_append_mem(msg, ap->host_id, ap->host_id_len, MQF_MSG_KEEP_DATA);  //** Heartbeat frame
    gop_mq_msg_append_mem(msg, NULL, 0, MQF_MSG_KEEP_DATA);

    //** Make the gop
    if (gop_sync_exec(gop_mq_op_new(ap->mqc, msg, psk_response_exchange, &pxs, NULL, 60)) != OP_STATE_SUCCESS) {
        log_printf(0, "ERROR: Failed to connect to PSK server! account:%s\n", an_cred_get_id(c, NULL)); tbx_log_flush();
        fprintf(stderr, "ERROR: Failed to connecto to PSK server! account:%s\n", an_cred_get_id(c, NULL)); fflush(stderr);
        exit(1);
    }

    return;
}

//***********************************************************************
// _get_psk - Get's the PSK. The format for the PSK file is:
//
// [default]
// account = <account-NAME>
//
// [account-NAME]
// user=<user>
// key=<psk_key>
//
//  The default section will be used if no user has been specified.
//  The account name and user name can be the same.  Only the account name
//  is used for searching.  If no user is specified in the account secion then the section
//  name is used.  Multipel account sections are supported
//
//***********************************************************************

int get_psk(lio_authn_t *an, lio_creds_t *c, char *psk_name, char *a, int do_fail, mode_t bad_mode)
{
    struct stat st;
    tbx_inip_file_t *fd;
    int n, err;
    char account_section[128];
    char *account, *psk, *etext, *text, *user;

    //** Check the perms
    if (stat(psk_name, &st) != 0) {
        if (do_fail) {
            log_printf(0, "ERROR: PSK file missing! fname:%s\n", psk_name);
            fprintf(stderr, "ERROR: PSK file missing! fname:%s\n", psk_name);
            abort();
        }
        return(1);
    }

    if ((st.st_mode & bad_mode) > 0) {
        if (do_fail) {
            log_printf(0, "ERROR: PSK file has bad perms! Should only have user RW perms on local PSKs or group/other read-only perms for the global file. fname:%s\n", psk_name);
            fprintf(stderr, "ERROR: PSK file has bad perms! Should only have user RW perms on local PSKs or group/other read-only perms for the global file. fname:%s\n", psk_name);
            abort();
        }
        return(1);
    }

    //** Get the account and PSK
    fd = tbx_inip_file_read(psk_name, 1);
    if (!fd) {
        if (do_fail) {
            log_printf(0, "ERROR: Can't open the PSK file! fname:%s\n", psk_name);
            fprintf(stderr, "ERROR: Can't open the PSK file! fname:%s\n", psk_name);
            abort();
        }
        return(1);
    }

    //** Determine the account to use
    if (a) {
        account = tbx_stk_strdup(a);
    } else {
        account = tbx_inip_get_string(fd, "default", "account", NULL);
        if (!account) {
            if (do_fail) {
                log_printf(0, "ERROR: PSK default account undefined! fname:%s\n", psk_name);
                fprintf(stderr, "ERROR: PSK default account undefined! fname:%s\n", psk_name);
                abort();
            }
            tbx_inip_destroy(fd);
            return(1);
        }
    }
    snprintf(account_section, sizeof(account_section)-1, "account-%s", account); account_section[sizeof(account_section)-1] = '\0';

    user = tbx_inip_get_string(fd, account_section, "user", account);
    etext = tbx_inip_get_string(fd, account_section, "key", NULL);
    tbx_inip_destroy(fd);
    if (!etext) {
        if (do_fail) {
            log_printf(0, "ERROR: PSK key missing! account=%s fname:%s\n", account, psk_name);
            fprintf(stderr, "ERROR: PSK key missing! account=%s fname:%s\n", account, psk_name);
            abort();
        }
        tbx_free(account);
        tbx_free(user);
        return(1);
    }

    //** Convert the PSK to binary
    text = tbx_stk_unescape_text('\\', etext);
    n = PSK_KEY_BYTES;
    tbx_type_malloc_clear(psk, char, n);
    err = psk_key_decode(psk, text);
    sodium_memzero(etext, strlen(etext)); tbx_free(etext);
    sodium_memzero(text, strlen(text)); tbx_free(text);
    if (err) {  //** A bad key would decode to all zeros so never use it
        log_printf(0, "ERROR: Bad PSK key! It should be %d characters of Z85 text. account=%s fname:%s\n", PSK_KEY_TEXT_LEN, account, psk_name);
        fprintf(stderr, "ERROR: Bad PSK key! It should be %d characters of Z85 text. account=%s fname:%s\n", PSK_KEY_TEXT_LEN, account, psk_name);
        abort();
    }

    //** Set the default ID's
    cred_default_set_ids(c, user, account);

    //** Do the validation with the server
    psk_exchange(an, c, psk);

    tbx_free(account);
    tbx_free(user);
    sodium_memzero(psk, n); tbx_free(psk);  //** Clear the key before freeing it

    return(0);
}

//***********************************************************************
// authn_psk_client_cred_init - Creates a PSK client AuthN credential
//***********************************************************************

lio_creds_t *authn_psk_client_cred_init(lio_authn_t *an, int type, void **args)
{
    lio_creds_t *c;
    char fname[PATH_MAX];
    char *home, *key_prefix, *fcreds;
    mode_t bad_mode;
    lio_authn_psk_client_priv_t *ap = an->priv;

    c = cred_default_create(NULL, NULL);
    c->priv = an;
    c->get_type = authn_psk_client_get_type;
    c->destroy = authn_psk_client_cred_destroy;

    //** Load the PSK Key
    key_prefix = getenv(LIO_ENV_KEY_PREFIX);  //** Set up for searching the prefixes

    bad_mode = S_IRWXO|S_IRWXG|S_IXUSR;

    //** 1st see if we have a specific file to use
    fcreds = getenv(LIO_ENV_KEY_FILE);
    if (fcreds) {
        snprintf(fname, sizeof(fname)-1, "%s", fcreds); fname[sizeof(fname)-1] = '\0';
        if (get_psk(an, c, fname, (char *)args[0], 1, bad_mode) == 0) goto success;
    }

    //** Now check for a local account
    if (key_prefix) {
        snprintf(fname, sizeof(fname)-1, "%s/accounts.psk", key_prefix); fname[sizeof(fname)-1] = '\0';
        key_prefix = NULL;
    } else {
        home = getenv("HOME");
        snprintf(fname, sizeof(fname)-1, "%s/.lio/accounts.psk", home); fname[sizeof(fname)-1] = '\0';
    }

    if (get_psk(an, c, fname, (char *)args[0], 0, bad_mode) == 0) goto success;

    //** Now check the global location for anonymous creds and fail if nothing works
    bad_mode = S_IWOTH|S_IXOTH|S_IWGRP|S_IXGRP|S_IXUSR;
    if (get_psk(an, c, "/etc/lio/default.psk", (char *)args[0], 1, bad_mode) == 0) goto success;

    //** We should  never make it here since we'll exit() on failure
    return(NULL);

success:
    notify_printf(ap->notify, 1, NULL, "CREDS_CREATE: creds=%s\n", c->descriptive_id);

    return(c);
}

//***********************************************************************
// apsk_server_print_running_config - Prints the running config
//***********************************************************************

void apsk_client_print_running_config(lio_authn_t *an, FILE *fd, int print_section_heading)
{
    lio_authn_psk_client_priv_t *ap = an->priv;

    if (print_section_heading) fprintf(fd, "[%s]\n", ap->section);
    fprintf(fd, "type = %s\n", AUTHN_TYPE_PSK_CLIENT);
    fprintf(fd, "remote_address = %s\n", ap->remote_host_string);
    fprintf(fd, "heartbeat = %d #seconds\n", ap->heartbeat);
    fprintf(fd, "\n");
}

//***********************************************************************
// authn_psk_client_destroy - Destroys the PSK client AuthN service
//***********************************************************************

void authn_psk_client_destroy(lio_authn_t *an)
{
    lio_authn_psk_client_priv_t *ap = an->priv;

    if (ap->section) tbx_free(ap->section);
    tbx_free(ap->remote_host_string);
    gop_mq_msg_destroy(ap->remote_host);
    tbx_free(ap);
    tbx_free(an);
}

//***********************************************************************
// authn_psk_client_create - Create a Fake AuthN service
//***********************************************************************

lio_authn_t *authn_psk_client_create(lio_service_manager_t *ess, tbx_inip_file_t *ifd, char *section)
{
    lio_authn_t *an;
    lio_authn_psk_client_priv_t *ap;

    tbx_type_malloc(an, lio_authn_t, 1);
    tbx_type_malloc_clear(ap, lio_authn_psk_client_priv_t, 1);
    an->priv = ap;
    an->print_running_config = apsk_client_print_running_config;
    an->cred_init = authn_psk_client_cred_init;
    an->destroy = authn_psk_client_destroy;

    ap->section = tbx_stk_strdup(section);
    ap->remote_host_string = tbx_inip_get_string(ifd, section, "remote_address", psk_default_options.remote_host_string);
    ap->remote_host = gop_mq_string_to_address(ap->remote_host_string);
    ap->heartbeat = tbx_inip_get_integer(ifd, section, "heartbeat", psk_default_options.heartbeat);

    ap->notify = lio_lookup_service(ess, ESS_RUNNING, ESS_NOTIFY); FATAL_UNLESS(ap->notify != NULL);
    ap->mqc = lio_lookup_service(ess, ESS_RUNNING, ESS_MQ); FATAL_UNLESS(ap->mqc != NULL);
    ap->ongoing = lio_lookup_service(ess, ESS_RUNNING, ESS_ONGOING_CLIENT); FATAL_UNLESS(ap->ongoing != NULL);
    ap->host_id = lio_lookup_service(ess, ESS_RUNNING, ESS_ONGOING_HOST_ID); FATAL_UNLESS(ap->host_id != NULL);
    ap->host_id_len = strlen(ap->host_id)+1;
    return(an);
}
