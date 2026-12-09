#!/bin/bash
#** Files opened through symlinked directories, using the LD_PRELOAD wrapper.  Makes <area>/sdw_<tag> with
#** p/d, pl -> p, dl -> p/d and ll -> dl, runs sdw_test on it through the wrapper, and removes it.
#** usage: sdw.sh normal|encrypted      WRAP_HINT is passed to the wrapper.  LINES_MAX=n limits the lines shown
#** The rename cases fail with the default wrapper prefix (bug 8: the wrapper's rename() doesn't strip it).  Add a
#** mount entry for the top directory to avoid it, as run_links.sh does:  WRAP_HINT="--fs /lio/lfs/alan:/alan"
. "$(dirname "$0")/env.sh"

[ $# -ge 1 ] || { echo "usage: sdw.sh normal|encrypted"; exit 1; }
P=$(ht_prog sdw_test) || exit 1
A=$(ht_area "$1"); R=@:$A/sdw_$HT_TAG; o=$HT_OUT/sdw.out
for d in "" /p /p/d; do ht_lio lio_mkdir "$R$d" > /dev/null 2>&1; done
ht_lio lio_ln -s "$R/p" "$R/pl"; ht_lio lio_ln -s "$R/p/d" "$R/dl"; ht_lio lio_ln -s "$R/dl" "$R/ll"
"$HT_HOME/wrap.sh" "$P" "$HT_WRAP_PREFIX$A/sdw_$HT_TAG" > "$o" 2>&1
grep -aE 'WRONG|RESULT|ERROR: Addr|SUMM' "$o" | cut -c1-150 > "$HT_OUT/sdw.txt"; tail -1 "$HT_OUT/sdw.txt"; head -${LINES_MAX:-5} "$HT_OUT/sdw.txt" | grep -v RESULT
ht_lio lio_rm "$R/ll" "$R/dl" "$R/pl" "$R/p/d/f" "$R/p/d/g" "$R/p/e/f" > /dev/null 2>&1
for d in /p/d /p/e /q/d /q /p ""; do ht_lio lio_rmdir "$R$d" > /dev/null 2>&1; done
ht_lio lio_ls "@:$A/sdw_$HT_TAG*" 2>/dev/null | grep -q sdw_ && echo "  left behind in $R: run clean.sh"
exit 0
