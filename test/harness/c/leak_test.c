//** Writes files bigger than the cache so dirty pages have to be evicted, reads each back to check it, and (before
//** the fix, built with -DCOUNT_TABLES) prints how many page-table slots amp is holding after each file.
//** usage: leak_test LIO_COMMON_OPTIONS nfiles path_prefix

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include "lio.h"
#include "cache.h"
#include "cache/amp.h"
#ifdef COUNT_TABLES
#include "pigeon_coop.h"   //** Internal: struct tbx_pc_t and its nused count
#endif

#define FSIZE (40*1024*1024)  //** Twice dev2's 20 MiB cache
#define CHUNK (1024*1024)

int main(int argc, char **argv)
{
    lio_path_tuple_t t;
    lio_fd_t *fd;
    char path[4096], *data, *buf;
    int nfiles, i, bad = 0;
    ex_off_t off, j;

    lio_init(&argc, &argv);
    if (argc < 3) { fprintf(stderr, "usage: leak_test LIO_COMMON_OPTIONS nfiles path_prefix\n"); return(1); }
    nfiles = atoi(argv[argc-2]);
    data = malloc(FSIZE); buf = malloc(FSIZE);

    for (i=0; i<nfiles; i++) {
        snprintf(path, sizeof(path), "%s%d.tmp", argv[argc-1], i);
        t = lio_path_resolve(lio_gc->auto_translate, path);
        srand(1000+i);
        for (j=0; j<FSIZE; j++) data[j] = (rand() % 255) + 1;

        fd = NULL;
        gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags("w+"), NULL, &fd, 60));
        if (fd == NULL) { printf("open %s FAILED\n", path); return(2); }
        for (off=0; off<FSIZE; off+=CHUNK) {
            if (lio_write(fd, data+off, CHUNK, off, NULL) != CHUNK) { printf("  write FAILED off=%" PRId64 "\n", off); bad++; break; }
        }
        if (gop_sync_exec(lio_close_gop(fd)) != OP_STATE_SUCCESS) { printf("  close FAILED\n"); bad++; }

        fd = NULL;
        gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags("r"), NULL, &fd, 60));
        memset(buf, 0, FSIZE);
        if ((fd == NULL) || (lio_read(fd, buf, FSIZE, 0, NULL) != FSIZE) || (memcmp(buf, data, FSIZE) != 0)) { printf("  read back FAILED\n"); bad++; }
        if (fd) gop_sync_exec(lio_close_gop(fd));

#ifdef COUNT_TABLES
        lio_cache_amp_t *cp = (lio_cache_amp_t *)lio_gc->cache->fn.priv;
        printf("  file %d: page-table slots held=%d  pending tables held=%d\n", i, cp->free_page_tables->nused, cp->free_pending_tables->nused);
#else
        printf("  file %d: written and read back %s\n", i, (bad == 0) ? "ok" : "BAD");
#endif
        fflush(stdout);
        lio_path_release(&t);
    }

    printf("RESULT: %s\n", (bad == 0) ? "PASS" : "FAIL");
    free(data); free(buf);
    lio_shutdown();
    return((bad == 0) ? 0 : 1);
}
