#!/bin/bash
#** The POSIX symlink test (psym_test) on a local disk, and then through the LD_PRELOAD wrapper in both areas,
#** with and without the stream buffer.
#** usage: psym.sh
. "$(dirname "$0")/env.sh"

P=$(ht_prog psym_test) || exit 1
L=$HT_WORK/psym; rm -rf "${L:?}"; mkdir -p "$L"; touch "$L/a"; ln -s "$L/a" "$L/l"
echo "local disk: $("$P" "$L/a" "$L/l" | tr '\n' '|')"; rm -rf "${L:?}"
for d in normal encrypted; do
    A=$(ht_area $d); F=psym_$HT_TAG
    for h in "" "--ini-hint-replace lio/stream_buffer_max_size=1048576"; do
        ht_lio lio_touch "@:$A/$F.a"; ht_lio lio_ln -s "@:$A/$F.a" "@:$A/$F.l"
        echo "wrapper $d $h: $(WRAP_HINT="$h" "$HT_HOME/wrap.sh" "$P" "$HT_WRAP_PREFIX$A/$F.a" "$HT_WRAP_PREFIX$A/$F.l" 2>&1 | grep -aE 'WRONG|RESULT|Sanit|rror' | head -5 | tr '\n' '|')"
        ht_lio lio_rm "@:$A/$F.l" "@:$A/$F.a" > /dev/null 2>&1
    done
done
