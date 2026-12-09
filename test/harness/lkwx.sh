#!/bin/bash
#** The lock wait and timeout tests (lkwx) against a real server, in <area>/lkw_<tag>, which is removed afterwards.
#** usage: lkwx.sh normal|encrypted MODE SECS THREADS      MODE is case, caseflock, stress, stressmove, stressflock or stressmoveflock
#** PROBE=1 shows who holds a lock that's still held at the end.  LINES_MAX=n limits the WRONG lines shown.
#** The output is in $HT_OUT/lkwx.out
. "$(dirname "$0")/env.sh"

[ $# -ge 4 ] || { echo "usage: lkwx.sh normal|encrypted MODE SECS THREADS"; exit 1; }
P=$(ht_prog lkwx) || exit 1
export LKW_BASE=$(ht_area "$1")/lkw_$HT_TAG; shift; o=$HT_OUT/lkwx.out
timeout $(($2 + 200)) "$P" -c "$HT_CFG" -log "$HT_OUT/lkwx.log" "$@" > "$o" 2>&1; rc=$?
echo "[$LKW_BASE] $* rc=$rc $(grep -aE 'RESULT' "$o" | cut -c1-200) $(ht_asan "$o")"; grep -aE 'WRONG|lock:|free after' "$o" | grep -av RESULT | head -${LINES_MAX:-4} | cut -c1-200
timeout 110 "$P" -c "$HT_CFG" -log "$HT_OUT/lkwx.log" clean 2>&1 | grep -a left | grep -v "left=0"
exit 0
