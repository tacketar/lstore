#!/bin/bash
#** The osl rename test against a real server, in <area>/oslx_<tag>, which is removed before and after.
#** usage: oslx.sh normal|encrypted MODE SECS THREADS [rename delay in us]
#** NOCLEAN=1 leaves it behind.  LINES_MAX=n limits the WRONG lines shown.  The output is in $HT_OUT/oslx.out
. "$(dirname "$0")/env.sh"

[ $# -ge 4 ] || { echo "usage: oslx.sh normal|encrypted MODE SECS THREADS [rename delay]"; exit 1; }
P=$(ht_prog oslx) || exit 1
export OSL_BASE=$(ht_area "$1")/oslx_$HT_TAG; shift; o=$HT_OUT/oslx.out
timeout 110 "$P" -c "$HT_CFG" -log "$HT_OUT/oslx.log" clean > "$HT_OUT/oslx_clean.out" 2>&1
timeout $(($2 + 120)) "$P" -c "$HT_CFG" -log "$HT_OUT/oslx.log" "$@" > "$o" 2>&1; rc=$?
echo "[$OSL_BASE] $* rc=$rc $(grep -aE 'RESULT|^can' "$o" | cut -c1-220 | head -3) $(ht_asan "$o")"; grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-200
[ -n "$NOCLEAN" ] || timeout 110 "$P" -c "$HT_CFG" -log "$HT_OUT/oslx.log" clean 2>&1 | grep -a left
