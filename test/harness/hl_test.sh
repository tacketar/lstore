#!/bin/bash
#** Runs one hl_test mode in its own LStore directory, <area>/hl_test_<tag>, which is removed afterwards.
#** usage: hl_test.sh normal|encrypted MODE [LIO options]
#** MODE sx runs sx1 (switches what a link points to) and sx0 (opens through it) at the same time, as two processes.
#** They're two halves of one test, so running either alone tests nothing.  MODE sxl is the same with sx2, which opens
#** through the LIO API instead of the FS layer.
#** LINES_MAX=n limits the WRONG lines shown (default 40).  HL_CACHE=1 and SDNOLL=1 skip what the attribute cache can't pass
#** (see README.md).  The full output is in $HT_OUT/hl_test.out
. "$(dirname "$0")/env.sh"

[ $# -ge 2 ] || { echo "usage: hl_test.sh normal|encrypted MODE [LIO options]"; exit 1; }
P=$(ht_prog hl_test) || exit 1
d=@:$(ht_area "$1")/hl_test_$HT_TAG; m=$2; shift 2; o=$HT_OUT/hl_test.out
#** Names in the directory, if there are any
left() { ht_lio lio_ls "$d/*" 2>/dev/null | awk -v d="${d#@:}/" 'index($0, d) { s = substr($0, index($0, d) + length(d)); sub(/ -> .*/, "", s); printf "%s ", s }'; }
l=$(left); [ -n "$l" ] && { echo "  removing what an earlier run left in $d: $l"; ht_lio lio_rm -rd 20 "$d" > /dev/null 2>&1; }
ht_lio lio_mkdir "$d" > /dev/null 2>&1
if [ "$m" = sx ] || [ "$m" = sxl ]; then
    w=sx0; [ "$m" = sxl ] && w=sx2
    timeout ${TMO:-580} "$P" -c "$HT_CFG" -log "$HT_OUT/hl_test.log" "$@" "$d/t" sx1 > "$o.sx1" 2>&1 & s=$!
    timeout ${TMO:-580} "$P" -c "$HT_CFG" -log "$HT_OUT/hl_test_sx0.log" "$@" "$d/t" $w > "$o" 2>&1; rc=$?
    wait $s; r1=$?; [ $rc -eq 0 ] && rc=$r1
    cat "$o.sx1" >> "$o"; rm -f "$o.sx1"
else
    timeout ${TMO:-580} "$P" -c "$HT_CFG" -log "$HT_OUT/hl_test.log" "$@" "$d/t" "$m" > "$o" 2>&1; rc=$?
fi
echo "rc=$rc [$d $m $*]"; grep -aE 'WRONG|RESULT|opens=|renames|ERROR: Addr|SUMMARY|Assert' "$o" | cut -c1-210 | head -${LINES_MAX:-40}
l=$(left); [ -n "$l" ] && echo "  left behind in $d: $l"
ht_lio lio_rmdir "$d" > /dev/null 2>&1
exit 0
