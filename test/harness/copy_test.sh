#!/bin/bash
#** Runs every copy_test case (copying a range of one LStore file into another) and summarizes them.
#** usage: copy_test.sh [normal|encrypted] [LIO options]      Each case's output and log are in $HT_OUT/copy_<case>.*
. "$(dirname "$0")/env.sh"

P=$(ht_prog copy_test) || exit 1
A=$(ht_area "${1:-normal}"); shift
F="@:$A/copy_bsrc_$HT_TAG @:$A/copy_ssrc_$HT_TAG @:$A/copy_dst_$HT_TAG"
timeout 300 "$P" -c "$HT_CFG" "$@" setup $F 2>&1 | tail -1 | sed 's/^/setup /'
for c in full fullbig prefix middle rest destoff big_mid_into_big big_all_into_bigger big_small_into_big small_into_big big_small_into_new small_into_new small_into_small small_past_small big_mid_into_small; do
    o=$HT_OUT/copy_$c
    timeout 300 "$P" -c "$HT_CFG" -d 1 -log "$o.log" "$@" $c $F > "$o.out" 2>&1
    line=$(grep -E '^  [a-z]' "$o.out" | grep -v FAILED)
    fails=$(grep -E 'FAILED' "$o.out" | tr -d '\n')
    [ -z "$line" ] && line="  $c: $(grep -vE '^\[' "$o.out" | tail -2 | tr '\n' ' ')"
    echo "$line | slow=$(grep -c 'reserving space=' "$o.log") ${fails}"
done
ht_lio lio_rm $F > /dev/null 2>&1
