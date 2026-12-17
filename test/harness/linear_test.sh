#!/bin/bash
#** The linear segment (src/lio/segment/linear.c) on the depots, with linear_test.  Nothing is made in LStore.
#** linear_test runs every check on segments made from a plain template, an encrypted one, and segment_linear_create().
#** Then mk_linear makes a linear segment of 4 blocks of 64K, and linear_test -use writes all of it in 2 ranges, reads
#** it back and removes its allocations.  Every segment's allocations are removed at the end.  Any left by a run that
#** died expire with the depots' default duration.
#** usage: linear_test.sh [LIO options]
#**   LINEAR_QUERY=query   The resource query (default: query_default in the exnode of $HT_NORMAL)
#**   LINEAR_TMO=seconds   Each run's time limit (default 300)
#** The outputs are in $HT_OUT/linear_test_<setup>.out, with the log in $HT_OUT/linear_test.log
. "$(dirname "$0")/env.sh"

P=$(ht_prog linear_test) || exit 1
W=$HT_WORK/linear_test; T=${LINEAR_TMO:-300}
rm -rf "${W:?}"; mkdir -p "$W"
bad=0; n=0
wrong() { bad=$((bad+1)); echo "  WRONG  $*"; }

#** The query, with its escapes taken out the way the segment loaders do.  Only that line of the exnode is used
Q=$LINEAR_QUERY
if [ -z "$Q" ]; then
    Q=$(timeout $T "$HT_LIO_BIN/lio_getattr" -c "$HT_CFG" -log "$HT_OUT/lio_tools.log" -t 2 -new_obj '%.0s' -end_obj '' -attr_fmt '%.0s%s' -al system.exnode "@:$HT_NORMAL" 2>/dev/null |
        sed -n 's/^query_default *= *//p' | head -1 | sed 's/\\\(.\)/\1/g')
    [ -n "$Q" ] || { echo "No query_default in the exnode of $HT_NORMAL.  Set LINEAR_QUERY"; echo "RESULT linear: FAIL (1 wrong of 1)"; exit 1; }
fi
echo "query $Q"

#** Linear segments with no blocks.  The encrypted one's keys are made when it's loaded, and never saved
for c in 0 1; do
    printf '[exnode]\nid=1\n\n[view]\ndefault=2\nsegment=2\n\n[segment-2]\ntype=linear\nquery_default=%s\nn_rid_default=1\nmax_block_size=65536\nmax_size=0\nused_size=0\ncrypt_enabled=%d\n' \
        "$(echo "$Q" | sed 's/\\/\\\\/g')" $c > "$W/template$c.ex3"
done

#** run name args - One linear_test run: its result, and its WRONG lines and sanitizer error if any
run() {
    local name=$1 o=$HT_OUT/linear_test_$1.out e; shift
    n=$((n+1))
    timeout $T "$P" -c "$HT_CFG" -log "$HT_OUT/linear_test.log" "$@" > "$o" 2>&1; e=$?
    echo "$name: rc=$e $(grep -a 'RESULT' "$o" | tail -1)$(a=$(ht_asan "$o"); [ -n "$a" ] && echo " Sanitizer: $a")"
    grep -a '  WRONG  ' "$o" | head -${LINES_MAX:-5}
    { [ $e -eq 0 ] && grep -aq 'RESULT: PASS' "$o"; } || bad=$((bad+1))
}
run plain "$@" "$Q" "$W/template0.ex3"
run encrypted "$@" "$Q" "$W/template1.ex3"
run new "$@" "$Q" -new

#** mk_linear's exnode holds caps, and on success it prints it too, so both stay in $W, mode 600, and are never shown
n=$((n+1))
( umask 077; timeout $T "$HT_LIO_BIN/mk_linear" -c "$HT_CFG" -log "$HT_OUT/lio_tools.log" "$@" -q "$Q" 1 65536 262144 "$W/mk.ex3" > "$W/mk.out" 2>&1 ); e=$?
if [ $e -ne 0 ] || [ ! -s "$W/mk.ex3" ]; then
    wrong "mk_linear: rc=$e, $([ -s "$W/mk.ex3" ] && echo "an exnode written" || echo "no exnode") $(grep -aviE 'cap' "$W/mk.out" | grep -aE 'ERROR|Error|Missing|Sanitizer' | head -2 | tr '\n' ' ')"
fi
if [ -s "$W/mk.ex3" ]; then
    run mk_linear "$@" -use "$W/mk.ex3" 262144
fi

rm -rf "${W:?}"
echo "RESULT linear: $([ $bad -eq 0 ] && echo PASS || echo FAIL) ($bad wrong of $n)"
[ $bad -eq 0 ]
