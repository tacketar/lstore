//** Throwaway encryption keys for the MQ portal tests.  See mq_test_keys.h.

#include <errno.h>
#include <gop/mq.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <tbx/iniparse.h>
#include <tbx/string_token.h>
#include <tbx/type_malloc.h>
#include <unistd.h>
#include <zmq.h>

#include "mq_test_keys.h"

//***************************************************************************
// key_address - The keys are looked up by the address after the "NAME|" prefix
//***************************************************************************

static const char *key_address(const char *host)
{
    const char *bar = strchr(host, '|');

    return((bar) ? bar + 1 : host);
}

//***************************************************************************
// keys_write - Writes one of the key files and exits on failure
//***************************************************************************

static void keys_write(const char *dir, const char *name, const char *text)
{
    char fname[PATH_MAX];
    FILE *fd;

    snprintf(fname, sizeof(fname), "%s/%s", dir, name);
    fd = fopen(fname, "w");
    if ((fd == NULL) || (fputs(text, fd) == EOF) || (fclose(fd) != 0)) {
        fprintf(stderr, "ERROR: Unable to write %s errno=%d\n", fname, errno);
        exit(1);
    }
}

//***************************************************************************
// mq_test_keys_create - Makes the keys and sets LIO_KEY_PREFIX
//***************************************************************************

char *mq_test_keys_create(const char *server_host, const char *client_host)
{
    char public_key[41], secret_key[41];
    char path[PATH_MAX], text[2048];
    char *tmpdir, *dir, *pub, *sec;

    if (zmq_curve_keypair(public_key, secret_key) != 0) {
        fprintf(stderr, "ERROR: Unable to make a CURVE key pair.  Is libzmq built with CURVE support?\n");
        exit(1);
    }

    tmpdir = getenv("TMPDIR");
    snprintf(path, sizeof(path), "%s/mq_test_keys.XXXXXX", (tmpdir) ? tmpdir : "/tmp");
    if (mkdtemp(path) == NULL) {   //** Only we can read it
        fprintf(stderr, "ERROR: Unable to make the key directory %s errno=%d\n", path, errno);
        exit(1);
    }
    dir = tbx_stk_strdup(path);

    pub = tbx_stk_escape_text(TBX_INIP_ESCAPE_CHARS, '\\', public_key);
    sec = tbx_stk_escape_text(TBX_INIP_ESCAPE_CHARS, '\\', secret_key);

    //** The server finds its key pair by the address it binds to
    snprintf(text, sizeof(text), "[mappings]\n%s = mq_test\n\n[mq_test]\npublic_key = %s\nsecret_key = %s\n", key_address(server_host), pub, sec);
    keys_write(dir, "authorized_keys", text);

    //** and the client finds the server's public key by the address it connects to
    snprintf(text, sizeof(text), "[mappings]\n%s = mq_test\n\n[mq_test]\npublic_key = %s\n", key_address(client_host), pub);
    keys_write(dir, "known_hosts", text);

    tbx_free(pub);
    tbx_free(sec);

    setenv(LIO_ENV_KEY_PREFIX, dir, 1);

    return(dir);
}

//***************************************************************************
// mq_test_keys_destroy - Removes the keys
//***************************************************************************

void mq_test_keys_destroy(char *dir)
{
    char fname[PATH_MAX];

    snprintf(fname, sizeof(fname), "%s/authorized_keys", dir);
    unlink(fname);
    snprintf(fname, sizeof(fname), "%s/known_hosts", dir);
    unlink(fname);
    rmdir(dir);
    tbx_free(dir);
}
