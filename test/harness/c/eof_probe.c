//** Writes one small block well past EOF of a new file through lio_write() and reports what the cache was asked to write.
//** usage: eof_probe LIO_COMMON_OPTIONS path offset len [offset len ...]
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <gop/gop.h>
#include <lio/lio.h>
#include "lio.h"
#include "cache.h"

int main(int argc, char **argv)
{
    lio_fd_t *fd = NULL;
    lio_path_tuple_t t;
    lio_cache_stats_get_t a, b;
    ex_off_t off, len;
    char *buf;

    lio_init(&argc, &argv);
    int i, first;
    for (first=1; first<argc; first++) if (argv[first][0] == '@') break;  //** The path is the 1st arg starting with @
    if (first >= argc-2) { fprintf(stderr, "usage: eof_probe LIO_COMMON_OPTIONS path offset len [offset len ...]\n"); return(1); }
    t = lio_path_resolve(lio_gc->auto_translate, argv[first]);
    buf = malloc(16*1024*1024); memset(buf, 'x', 16*1024*1024);
    printf("stream_buffer_max_size=%" PRId64 " small_files_in_metadata_max_size=%" PRId64 "\n", (int64_t)lio_gc->stream_buffer_max_size, (int64_t)lio_gc->small_files_in_metadata_max_size);

    lio_cache_stats_get(lio_gc->cache, &a);
    gop_sync_exec(lio_open_gop(t.lc, t.creds, t.path, lio_fopen_flags("w+"), NULL, &fd, 60));
    if (fd == NULL) { printf("open failed\n"); return(1); }
    for (i=first+1; i+1<argc; i+=2) {
        off = atoll(argv[i]); len = atoll(argv[i+1]);
        printf("write %" PRId64 " bytes at %" PRId64 " -> %d\n", len, off, lio_write(fd, buf, len, off, NULL));
    }
    gop_sync_exec(lio_close_gop(fd));
    lio_cache_stats_get(lio_gc->cache, &b);
    printf("cache user write bytes=%" PRId64 " ops=%" PRId64 "\n", b.user.write_bytes - a.user.write_bytes, b.user.write_count - a.user.write_count);
    lio_path_release(&t);
    free(buf);
    lio_shutdown();
    return(0);
}
