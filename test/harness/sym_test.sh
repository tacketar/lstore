#!/bin/bash
#** Runs one sym_test mode in its own LStore directory, <area>/sym_test_<tag>, which is removed afterwards.
#** usage: sym_test.sh normal|encrypted MODE N [LIO options]     MODE is share, fs, stress, lock or rel.  N is the stress run's seconds
#** LINES_MAX=n limits the lines shown.  The full output is in $HT_OUT/sym_test.out
. "$(dirname "$0")/env.sh"

[ $# -ge 3 ] || { echo "usage: sym_test.sh normal|encrypted MODE N [LIO options]"; exit 1; }
P=$(ht_prog sym_test) || exit 1
d=@:$(ht_area "$1")/sym_test_$HT_TAG; m=$2; n=$3; shift 3; o=$HT_OUT/sym_test.out
ht_lio lio_mkdir "$d" > /dev/null 2>&1
timeout ${TMO:-290} "$P" -c "$HT_CFG" -log "$HT_OUT/sym_test.log" "$@" "$d/t" "$m" "$n" > "$o" 2>&1
echo "rc=$? [$d $m $*]"; grep -aE 'DBG|WRONG|RESULT|opens$|fd=|fname=|took|cleaning|ERROR: Addr|SUMMARY' "$o" | cut -c1-210 | head -${LINES_MAX:-40}
ht_lio lio_rm "$d/t.l" "$d/t.c" "$d/t.d" "$d/t.b" "$d/t.a" "$d/t.a2" > /dev/null 2>&1
ht_lio lio_rmdir "$d" > /dev/null 2>&1
ht_lio lio_ls "$d*" 2>/dev/null | grep -q sym_test && echo "  left behind in $d: run clean.sh"
exit 0
