//** The PSK authentication code on its own, with no server.  usage: psk_test [scratch_psk_file]
//**   keys:   psk_key_decode() with key text that's right, too short, too long, has a character Z85 doesn't use,
//**           is empty or NULL.  Bad text has to fail and leave an all zero key
//**   reload: _psk_load() with a scratch PSK file of random keys: a missing file gives an empty table, a second
//**           section for an account keeps the first key, an account with a bad key isn't loaded, accounts dropped
//**           from the file go away (one with a login stays in the old table until its last login ends), and a reload
//**           of the same file keeps what's there.  ASan reports a leak if an old table isn't freed.  B's login
//**           ending has to be in the notify log, <scratch_psk_file>.notify, once
//** It includes src/lio/authn/psk_server.c, so build.sh compiles it with liblio's memory tracking define and links
//** src/lio/notify.c and src/lio/cred_default.c, which liblio doesn't export

#include "psk_server.c"
#include <tbx/constructor.h>

char *_lio_exe_name = "psk_test";  //** Normally lio_init() sets it

static int nwrong = 0, nchecks = 0;
static void check(int ok, const char *what)
{
    nchecks++;
    if (!ok) { nwrong++; printf("WRONG: %s\n", what); }
}

//*************************************************************************

static void key_checks()
{
    char key[PSK_KEY_BYTES], msg[256];
    struct { const char *t; int want; const char *what; } c[] = {
        {"Hp=Kz1yWb$C@4wP&H.f7ofuUQ<J^9:QnRSwF-9&!", 0, "40 valid characters"},
        {"Hp=Kz1yWb$C@4wP&H.f7ofuUQ<J^9:QnRSwF-9&", 1, "39 characters"},
        {"Hp=Kz1yWb$C@4wP&H.f7ofuUQ<J^9:QnRSwF-9&!Hp=Kz", 1, "45 characters"},
        {"Hp=Kz1yWb$C@4wP&H.f7ofuUQ<J^9:QnRSwF-9&\"", 1, "a character Z85 doesn't use"},
        {"", 1, "empty text"}, {NULL, 1, "NULL text"} };
    int i, k, r, zero;

    for (i=0; i<(int)(sizeof(c)/sizeof(c[0])); i++) {
        memset(key, 0x55, sizeof(key));
        r = psk_key_decode(key, c[i].t);
        zero = 1;
        for (k=0; k<PSK_KEY_BYTES; k++) if (key[k]) zero = 0;
        snprintf(msg, sizeof(msg), "keys: %s: psk_key_decode()=%d (wanted %d)%s", c[i].what, r, c[i].want, (r && !zero) ? " and the key isn't zeroed" : "");
        check((r == c[i].want) && (r == 0 || zero), msg);
        if (r == 0) check(!zero, "keys: a good key decoded to all zeros");
    }
}

//*************************************************************************

static char *fname, nfname[2048];

static void write_psk(const char *body)
{
    FILE *fd = fopen(fname, "w");
    if (!fd) { printf("WRONG: can't write %s\n", fname); exit(2); }
    fputs(body, fd);
    fclose(fd);
}

//** A random key's text, escaped the way a real PSK file has it
static void random_key(char *out)
{
    unsigned char b[PSK_KEY_BYTES];
    char z[PSK_KEY_TEXT_LEN+1], *e;

    tbx_random_get_bytes(b, sizeof(b));
    zmq_z85_encode(z, b, sizeof(b));
    e = tbx_stk_escape_text(TBX_INIP_ESCAPE_CHARS, '\\', z);
    strcpy(out, e);
    tbx_free(e);
}

static int has(lio_authn_psk_server_priv_t *ap, const char *a) { return(apr_hash_get(ap->ctx->accounts, a, APR_HASH_KEY_STRING) != NULL); }

static void reload_checks()
{
    char ka[100], ka2[100], kb[100], kc[100], body[4096], msg[2400], *kt;
    unsigned char kab[PSK_KEY_BYTES];
    void *args[2];
    lio_creds_t *cb;
    lio_authn_t *an;
    lio_authn_psk_server_priv_t *ap;
    psk_context_t *old;
    psk_account_t *a;

    random_key(ka); random_key(ka2); random_key(kb); random_key(kc);

    tbx_type_malloc_clear(an, lio_authn_t, 1);
    tbx_type_malloc_clear(ap, lio_authn_psk_server_priv_t, 1);
    an->priv = ap;
    ap->fname = fname;
    tbx_inip_file_t *ifd;
    char line[1024];
    FILE *fd;
    int ndestroy;

    snprintf(nfname, sizeof(nfname), "%s.notify", fname);
    unlink(nfname);
    snprintf(body, sizeof(body), "[notify]\nfname=%s\ndate_append=0\n", nfname);
    ifd = tbx_inip_string_read(body, 1);
    ap->notify = tbx_notify_create(ifd, NULL, "notify");
    tbx_inip_destroy(ifd);
    assert_result(tbx_apr_pool_create(&(ap->mpool), NULL), APR_SUCCESS);
    apr_thread_mutex_create(&(ap->lock), APR_THREAD_MUTEX_DEFAULT, ap->mpool);

    //** Missing file: an empty table, not NULL
    unlink(fname);
    _psk_load(an);
    check((ap->ctx != NULL) && (apr_hash_count(ap->ctx->accounts) == 0), "reload: a missing file should give an empty table");
    if (ap->ctx == NULL) goto done;

    //** A, a second A, B, C and D with a bad key
    snprintf(body, sizeof(body), "[account-A]\nkey=%s\n[account-A]\nkey=%s\n[account-B]\nkey=%s\n[account-C]\nkey=%s\n[account-D]\nkey=abc\n", ka, ka2, kb, kc);
    write_psk(body);
    _psk_load(an);
    a = apr_hash_get(ap->ctx->accounts, "A", APR_HASH_KEY_STRING);
    kt = tbx_stk_unescape_text('\\', ka);
    zmq_z85_decode(kab, kt);
    tbx_free(kt);
    check((a != NULL) && (memcmp(a->key, kab, PSK_KEY_BYTES) == 0), "reload: a second section for A should keep the first key");
    check(has(ap, "B") && has(ap, "C"), "reload: B and C should be loaded");
    check(!has(ap, "D"), "reload: D has a bad key and shouldn't be loaded");

    //** Give B a login then drop B and C from the file
    args[0] = "B";
    args[1] = NULL;
    cb = apsk_cred_init(an, AUTHN_INIT_DEFAULT, args);
    check(cb != NULL, "reload: no login for B");
    old = ap->ctx;
    snprintf(body, sizeof(body), "[account-A]\nkey=%s\n", ka);
    write_psk(body);
    _psk_load(an);
    check(has(ap, "A") && !has(ap, "B") && !has(ap, "C"), "reload: only A should be left after B and C are dropped");
    snprintf(msg, sizeof(msg), "reload: the old table should only hold B, which has a login, but has %u accounts", apr_hash_count(old->accounts));
    check(apr_hash_count(old->accounts) == ((cb) ? 1 : 0), msg);

    //** B's last login ends so the old table goes away (ASan reports a leak if not)
    if (cb) an_cred_destroy(cb);

    //** Reloading the same file keeps A
    _psk_load(an);
    check(has(ap, "A"), "reload: A should still be there after reloading the same file");

done:
    _psk_destroy(an);
    tbx_notify_destroy(ap->notify);

    //** B's login ending is logged once.  A default login like this one doesn't log CREDS_LOGIN
    ndestroy = 0;
    fd = fopen(nfname, "r");
    if (fd) {
        while (fgets(line, sizeof(line), fd)) {
            if (strstr(line, "CREDS_DESTROY: creds=B")) ndestroy++;
        }
        fclose(fd);
    }
    snprintf(msg, sizeof(msg), "reload: the notify log %s should have B's CREDS_DESTROY once, has it %d times", nfname, ndestroy);
    check(ndestroy == 1, msg);
    unlink(nfname);
    apr_thread_mutex_destroy(ap->lock);
    tbx_apr_pool_destroy(ap->mpool);
    tbx_free(ap);
    tbx_free(an);
    unlink(fname);
}

//*************************************************************************

int main(int argc, char **argv)
{
    char def[256];

    setvbuf(stdout, NULL, _IOLBF, 0);
    tbx_construct_fn_static();
    if (argc > 1) {
        fname = argv[1];
    } else {
        snprintf(def, sizeof(def), "/tmp/psk_test.%d.psk", getpid());
        fname = def;
    }

    key_checks();
    reload_checks();
    tbx_random_shutdown();   //** random_key() started it.  Left running its pool shows up as a leak

    if (nwrong == 0) {
        printf("RESULT: PASS (0 wrong of %d)\n", nchecks);
    } else {
        printf("RESULT: FAIL (%d wrong of %d)\n", nwrong, nchecks);
    }
    return((nwrong == 0) ? 0 : 1);
}
