//** Renames directories on a local object service while the files in them are used     usage: osl -c cfg mode secs threads
#define _log_module_index 1
#include <stdio.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <stdarg.h>
#include <unistd.h>
#include <pthread.h>
#include "skiplist.h"
#include <tbx/list.h>
#include <apr_time.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include <lio/os.h>
#include <tbx/type_malloc.h>
void _tm_free(void *ptr);
#undef tbx_free
#define tbx_free _tm_free
#include "lio.h"
#include "os.h"
#include "os/file.h"
typedef struct { pthread_mutex_t *dummy; apr_pool_t *mpool; apr_thread_mutex_t *fobj_lock; tbx_list_t *fobj_table; tbx_pc_t *a; tbx_pc_t *b; } fol_guess_t;
static lio_config_t *lc; static lio_object_service_fn_t *os; static lio_creds_t *cr;
static volatile int stop = 0; static int nthreads = 16, nwrong = 0, nchk = 0, nopen = 0, nfail = 0, nstale = 0, nren = 0, nrenfail = 0, nops = 0, nnolock = 0;
static int npre = 2, two = 0, files = 0, lister = 0, sib = 0; static char *open_pre[4], *ren[2]; static int nlist = 0, nimm = 0; static int omode, flockit, nshare, maxwait = 5, exclusive, riters, rdelay = 1500;
static void wrong(const char *fmt, ...) { va_list ap; char b[512]; if (__sync_add_and_fetch(&nwrong, 1) > 15) return; va_start(ap, fmt); vsnprintf(b, sizeof(b), fmt, ap); va_end(ap); printf("  WRONG  %s\n", b); fflush(stdout); }
static void hung(int sig) { (void)sig; printf("RESULT: FAIL (hung) opens=%d ops=%d renames=%d\n", nopen, nops, nren); fflush(stdout); abort(); }
static char *base = "";
static char *PX(const char *p) { char b[1024]; snprintf(b, sizeof(b), "%s%s", base, p); return(strdup(b)); }
#define OKST(e) ((e) == OP_STATE_SUCCESS)
#define INC(x) __sync_fetch_and_add(&(x), 1)
static void mk(const char *p, int type) { if (!OKST(base[0] ? gop_sync_exec(lio_create_gop(lc, cr, (char *)p, type, NULL, NULL, NULL, NULL, NULL, 0)) : gop_sync_exec(os_create_object(os, cr, (char *)p, type, "me")))) printf("can't make %s\n", p); }
static void ln(const char *target, const char *p) { if (!OKST(base[0] ? gop_sync_exec(lio_link_gop(lc, cr, 1, (char *)target, (char *)p, NULL)) : gop_sync_exec(os_symlink_object(os, cr, (char *)target, (char *)p, "me")))) printf("can't link %s\n", p); }

static void *worker(void *arg)
{
    long me = (long)arg; unsigned int seed = 1234 + me; char path[512], v[64]; os_fd_t *fd; int i, k, n, sz[4], good; os_attr_iter_t *it; char *key[4], *ik; void *val[4], *iv; int isz;
    lio_os_regex_table_t *rx = lio_os_path_glob2regex("user.*");
    while (!stop) {
        snprintf(path, sizeof(path), "%s/%c%ld", open_pre[rand_r(&seed) % npre], (files && (rand_r(&seed) & 1)) ? 'g' : 'f', nshare ? (long)(rand_r(&seed) % nshare) : me);
        fd = NULL;
        if (!OKST(gop_sync_exec(os_open_object(os, cr, path, omode, "me", &fd, maxwait))) || !fd) { INC(nfail); continue; }
        INC(nopen);
        if (flockit) { if (!OKST(gop_sync_exec(os_lock_user_object(os, fd, OS_MODE_WRITE_BLOCKING, maxwait)))) { INC(nnolock); gop_sync_exec(os_close_object(os, fd)); continue; } }
        n = 1 + rand_r(&seed) % 12; good = 1;
        for (k=0; k<n; k++) {
            snprintf(v, sizeof(v), "%ld.%u", me, rand_r(&seed));
            key[0] = "user.a"; key[1] = "user.b"; val[0] = val[1] = v; sz[0] = sz[1] = strlen(v);
            INC(nops);
            if (!OKST(gop_sync_exec(os_set_multiple_attrs(os, cr, fd, key, val, sz, 2)))) { if (k == 0) { INC(nstale); good = 0; break; } INC(nchk); wrong("set %s k=%d", path, k); good = 0; break; }
            key[0] = "user.a"; key[1] = "os.realpath"; key[2] = "user.b"; key[3] = "os.lock"; for (i=0; i<4; i++) { val[i] = NULL; sz[i] = -10000; }
            if (!OKST(gop_sync_exec(os_get_multiple_attrs(os, cr, fd, key, val, sz, 4)))) { INC(nchk); wrong("get %s k=%d", path, k); good = 0; }
            else if (exclusive) { INC(nchk); if (!val[0] || !val[2] || strcmp(val[0], v) || strcmp(val[2], v)) { wrong("value %s k=%d got=%s,%s instead of %s rp=%s", path, k, (char *)val[0], (char *)val[2], v, (char *)val[1]); } }
            for (i=0; i<4; i++) if (val[i]) tbx_free(val[i]);
            if (!good) break;
            if ((rand_r(&seed) % 4) == 0) {
                it = os_create_attr_iter(os, cr, fd, rx, -1000); i = 0;
                while (it && (os_next_attr(os, it, &ik, &iv, &isz) == 0)) { i++; tbx_free(ik); if (iv) tbx_free(iv); iv = NULL; }
                if (it) os_destroy_attr_iter(os, it);
                if (exclusive) { INC(nchk); if (i < 2) wrong("iter %s found %d", path, i); }
            }
        }
        gop_sync_exec(os_close_object(os, fd));
    }
    lio_os_regex_table_destroy(rx);
    return(NULL);
}

static void *renamer(void *arg)
{
    int i = 0; unsigned int seed = 99;
    while (!stop) {
        if (OKST(gop_sync_exec(os_move_object(os, cr, ren[i], ren[1-i])))) { INC(nren); i = 1 - i; } else { INC(nrenfail); usleep(1000); }
        if (rdelay < 0) { while (!stop) usleep(10000); break; } if (rdelay) usleep(rand_r(&seed) % rdelay);
    }
    riters = i;
    return(NULL);
}

//** The other renamer uses the higher directory or the files
static void *renamer2(void *arg)
{
    unsigned int seed = 77; char a[512], b[512]; int k;
    while (!stop) {
        if (files) { k = rand_r(&seed) % nthreads; snprintf(a, sizeof(a), "%s/t/%c/f%d", base, (seed & 64) ? 'a' : 'b', k); snprintf(b, sizeof(b), "%s/t/%c/g%d", base, (rand_r(&seed) & 1) ? 'a' : 'b', k); }
        else { strcpy(a, PX("/t")); strcpy(b, PX("/w/t")); }
        if (OKST(gop_sync_exec(os_move_object(os, cr, a, b)))) INC(nren); else INC(nrenfail);
        usleep(rand_r(&seed) % 3000);
        if (OKST(gop_sync_exec(os_move_object(os, cr, b, a)))) INC(nren); else INC(nrenfail);
        usleep(rand_r(&seed) % 3000);
    }
    return(NULL);
}

//** Lists everything and uses the path based attribute calls
static void *listing(void *arg)
{
    long me = (long)arg; unsigned int seed = 55 + me; char *key[2] = { "user.a", "os.realpath" }, *fname, p[512], v[64]; void *val[2]; int sz[2], plen, i; os_object_iter_t *it; lio_os_regex_table_t *rp = lio_os_path_glob2regex(PX("/t/*/*")), *rpl = lio_os_path_glob2regex(PX("/lt/*/*"));
    while (!stop) {
        val[0] = val[1] = NULL; sz[0] = sz[1] = -1000;
        it = os_create_object_iter_alist(os, cr, (rand_r(&seed) & 1) ? rp : rpl, NULL, OS_OBJECT_ANY_FLAG, 0, key, val, sz, 2);
        if (it) { while (os_next_object(os, it, &fname, &plen) > 0) { INC(nlist); tbx_free(fname); for (i=0; i<2; i++) { if (val[i]) tbx_free(val[i]); val[i] = NULL; sz[i] = -1000; } } os_destroy_object_iter(os, it); }
        for (i=0; i<20; i++) {
            snprintf(p, sizeof(p), "%s/f%d", open_pre[rand_r(&seed) % npre], rand_r(&seed) % nthreads); val[0] = val[1] = NULL; sz[0] = sz[1] = -1000;
            if (OKST(gop_sync_exec(os_get_multiple_attrs_immediate(os, cr, p, key, val, sz, 2)))) INC(nimm);
            if (val[0]) tbx_free(val[0]); if (val[1]) tbx_free(val[1]);
            char *k2[1] = { "user.imm" }; void *v2[1] = { v }; int s2[1]; s2[0] = snprintf(v, sizeof(v), "%d", i);
            if (OKST(gop_sync_exec(os_set_multiple_attrs_immediate(os, cr, p, k2, v2, s2, 1)))) INC(nimm);
        }
    }
    lio_os_regex_table_destroy(rp); lio_os_regex_table_destroy(rpl);
    return(NULL);
}

int main(int argc, char **argv)
{
    pthread_t *t, r; long i; int secs; char *mode, p[512]; lio_osfile_priv_t *osf; int nobj, nrp, nl, nlu;
    lio_init(&argc, &argv); lc = lio_gc; os = lc->os; cr = lc->creds; osf = os->priv;
    if (getenv("OSL_BASE")) base = getenv("OSL_BASE");
    if (!strcmp(argv[1], "clean")) { lio_os_regex_table_t *rx; signal(SIGALRM, hung); alarm(100); rx = lio_os_path_glob2regex(base); gop_sync_exec(lio_remove_regex_gop(lc, cr, rx, NULL, OS_OBJECT_ANY_FLAG, 1000, 10)); printf("left=%d\n", lio_exists(lc, cr, base)); fflush(stdout); _exit(0); }
    if (base[0]) mk(base, OS_OBJECT_DIR_FLAG);
    mode = argv[1]; secs = atoi(argv[2]); nthreads = atoi(argv[3]); if (argc > 4) rdelay = atoi(argv[4]);
    signal(SIGALRM, hung); alarm(secs + 60); setvbuf(stdout, NULL, _IOLBF, 0);
    mk(PX("/t"), OS_OBJECT_DIR_FLAG); mk(PX("/t/a"), OS_OBJECT_DIR_FLAG); for (i=0; i<nthreads; i++) { snprintf(p, sizeof(p), "%s/t/a/f%ld", base, i); mk(p, OS_OBJECT_FILE_FLAG); } mk(PX("/t/a/a-x"), OS_OBJECT_FILE_FLAG);
    ln(PX("/t"), PX("/lt")); ln(PX("/t/a"), PX("/t/s")); mk(PX("/w"), OS_OBJECT_DIR_FLAG);
    open_pre[0] = PX("/t/a"); open_pre[1] = PX("/t/b"); ren[0] = PX("/t/a"); ren[1] = PX("/t/b"); omode = OS_MODE_WRITE_BLOCKING; exclusive = 1;
    if (!strcmp(mode, "imm")) { omode = OS_MODE_WRITE_IMMEDIATE; }                         //** Plain opens, own files
    else if (!strcmp(mode, "own")) { }                                                      //** Locked, own files
    else if (!strcmp(mode, "share")) { nshare = (nthreads+3)/4; }                           //** Locked and waiting for each other
    else if (!strcmp(mode, "sharet")) { nshare = 1; maxwait = 0; }                          //** Everybody wants the same file and gives up
    else if (!strcmp(mode, "flock")) { omode = OS_MODE_READ_IMMEDIATE; flockit = 1; nshare = (nthreads+3)/4; maxwait = 5; }
    else if (!strcmp(mode, "viareal")) { ren[0] = PX("/lt/a"); ren[1] = PX("/lt/b"); }               //** Renamed through a linked parent. Opened with the real name
    else if (!strcmp(mode, "vialink")) { open_pre[0] = PX("/lt/a"); open_pre[1] = PX("/lt/b"); ren[0] = PX("/lt/a"); ren[1] = PX("/lt/b"); }  //** Both through the link
    else if (!strcmp(mode, "mixed")) { open_pre[0] = PX("/lt/a"); open_pre[1] = PX("/t/b"); ren[0] = PX("/lt/a"); ren[1] = PX("/lt/b"); exclusive = 0; nshare = nthreads; omode = OS_MODE_WRITE_IMMEDIATE; }
    else if (!strcmp(mode, "link")) { open_pre[0] = PX("/t/s"); open_pre[1] = PX("/t/s2"); ren[0] = PX("/t/s"); ren[1] = PX("/t/s2"); }  //** Renames the link itself
    else if (!strcmp(mode, "dirs")) { ren[0] = PX("/t"); ren[1] = PX("/w/t"); open_pre[0] = PX("/t/a"); open_pre[1] = PX("/w/t/a"); }   //** A higher directory
    else if (!strcmp(mode, "two")) { two = 1; npre = 4; open_pre[2] = PX("/w/t/a"); open_pre[3] = PX("/w/t/b"); }                  //** 2 directory renames at once
    else if (!strcmp(mode, "files")) { two = files = 1; }                                                                //** Files and directories renamed
    else if (!strcmp(mode, "list")) { lister = 4; }                                                                      //** Listings and the path based calls
    else if (!strcmp(mode, "listfl")) { lister = 4; two = files = 1; omode = OS_MODE_READ_IMMEDIATE; flockit = 1; nshare = (nthreads+3)/4; }
    else if (!strcmp(mode, "sib")) { sib = 1; }                                                                          //** Other files open with similar names
    else { printf("bad mode\n"); return(1); }
    os_fd_t *sfd[4] = {NULL, NULL, NULL, NULL}; char *sn[4] = { PX("/t/a-x"), PX("/t/a.txt"), PX("/t/b-x"), PX("/t/b.txt") }; pthread_t r2, li[8];
    if (sib) for (i=0; i<4; i++) { mk(sn[i], OS_OBJECT_FILE_FLAG); if (!OKST(gop_sync_exec(os_open_object(os, cr, sn[i], OS_MODE_WRITE_BLOCKING, "me", &sfd[i], 5)))) printf("can't open %s\n", sn[i]); }
    for (i=0; i<lister; i++) pthread_create(&li[i], NULL, listing, (void *)i);
    if (two) pthread_create(&r2, NULL, renamer2, NULL);
    t = calloc(nthreads, sizeof(pthread_t));
    for (i=0; i<nthreads; i++) pthread_create(&t[i], NULL, worker, (void *)i);
    pthread_create(&r, NULL, renamer, NULL);
    sleep(secs); stop = 1; pthread_join(r, NULL); for (i=0; i<nthreads; i++) pthread_join(t[i], NULL);
    if (two) pthread_join(r2, NULL); for (i=0; i<lister; i++) pthread_join(li[i], NULL); if (sib) for (i=0; i<4; i++) gop_sync_exec(os_close_object(os, sfd[i]));
    if (!base[0]) { nobj = osf->open_fd_obj->n_keys; nrp = osf->open_fd_rp->n_keys; nl = osf->os_lock->fobj_table->n_keys; nlu = osf->os_lock_user->fobj_table->n_keys;
    nchk++; if (nobj || nrp || nl || nlu) wrong("leftovers: open by name=%d by real name=%d locks=%d user locks=%d", nobj, nrp, nl, nlu); }
    printf("RESULT %s: %s (%d wrong of %d) opens=%d failed=%d stale=%d nolock=%d ops=%d renames=%d failed=%d listed=%d quick=%d\n", mode, (nwrong ? "FAIL" : "PASS"), nwrong, nchk, nopen, nfail, nstale, nnolock, nops, nren, nrenfail, nlist, nimm);
    fflush(stdout); _exit(nwrong ? 1 : 0);
}
