//** Prints the live amp cache settings for the given LIO config
#include <stdio.h>
#include <lio/lio.h>
#include "lio.h"
#include "cache.h"
#include "cache/amp.h"

int main(int argc, char **argv)
{
    lio_init(&argc, &argv);
    lio_cache_amp_t *cp = (lio_cache_amp_t *)lio_gc->cache->fn.priv;
    printf("section=%s max_bytes=%ld dirty_fraction=%g dirty_bytes_trigger=%ld dirty_unmute_fraction=%g dirty_bytes_unmute=%ld evict_fraction=%g evict_bytes=%ld\n",
        cp->section, (long)cp->max_bytes, cp->dirty_fraction, (long)cp->dirty_bytes_trigger, cp->dirty_unmute_fraction, (long)cp->dirty_bytes_unmute,
        cp->evict_fraction, (long)cp->evict_bytes);
    lio_shutdown();
    return(0);
}
