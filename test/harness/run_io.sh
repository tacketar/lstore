#!/bin/bash
#** Regression run for reads, writes, truncates, appends, copies, the cache and its counters, and the wrapper.
#** Needs a server.
#** usage: run_io.sh [section ...]      Default: all of them, in this order
#**   symlinks  sym_test in both areas with five setups, sym_test lock with lock modes 1 and 2, psym.sh
#**   race      race_test: closes racing the write queue, truncate hangs, reads past the end, failed writes and appends,
#**             the stream buffer on and off, flushes, the write queue with read only handles, seeking from the end
#**   append    append_test: appends, readv, writev, appends racing truncates, reopening
#**   open      open_test: opening with truncate while it's open, failed I/O; cpself.sh in both areas; the LIO tools with
#**             no paths
#**   wrapper   posix_test and wrap_test through the LD_PRELOAD wrapper
#**   fuse      posix_test on both FUSE APIs
#**   cache     size_test, trunc_test, sysstats_test, clone_test, fscopy_test, fsrange_test, conc_test, leak_test,
#**             stats_test, every range_test case, copy_test.sh
#**   counters  hit_test, ppage_test, user_test
#**   rw        lio_rw_test with the write queue and with aio, if $HT_RW_PARAMS exists (default $HT_BUILD/rw_params.cfg)
. "$(dirname "$0")/env.sh"
H=$HT_HOME

TC="--ini-hint-replace lio/os=os_timecache --ini-hint-add os_timecache/type=os_timecache --ini-hint-add os_timecache/os_child=os_remote_client --ini-hint-add os_timecache/entry_timeout=60 --ini-hint-add os_timecache/cleanup_interval=120"
ON="--ini-hint-replace lio/stream_buffer_max_size=1048576"     #** Turns the stream buffer on
DIRECT="--ini-hint-replace lio/cache=cache-direct"
F=@:$HT_NORMAL/race_test_$HT_TAG.dat; E=@:$HT_ENCRYPTED/race_test_$HT_TAG.dat
HT_RW_PARAMS=${HT_RW_PARAMS:-$HT_BUILD/rw_params.cfg}

#** race_test: r shows the results, h shows a one line summary of the hang checks
r() { timeout 290 "$HT_BIN/race_test" -c "$HT_CFG" -log "$HT_OUT/race_test.log" "$@" 2>&1 | grep -aE 'WRONG|RESULT|LOST|stress|runs|truncates|Sanitizer' | cut -c1-170; }
h() { timeout 150 "$HT_BIN/race_test" -c "$HT_CFG" -log "$HT_OUT/race_test.log" "$@" > "$HT_OUT/race_h.out" 2>&1; e=$?; echo "rc=$e $(grep -aE 'stuck|longest truncate|threads (reading|writing)|copy stress|finished without|RESULT|racing|Sanitizer: ' "$HT_OUT/race_h.out" | cut -c1-165 | tr '\n' '|')"; }
a() { timeout 290 "$HT_BIN/append_test" -c "$HT_CFG" -log "$HT_OUT/append_test.log" "$@" > "$HT_OUT/append_test.out" 2>&1; e=$?; echo "rc=$e $(grep -aE 'WRONG|RESULT|failed=|Sanitizer: ' "$HT_OUT/append_test.out" | cut -c1-230 | tr '\n' '|')"; }

#** Each tool should say what's missing, never crash: no paths, an option given last without its value, an empty exnode.  lio_warm_bake and lio_warm_prep_delta aren't here: they take no
#** paths, so with no options they go ahead with the real warmer DBs in /lio/log
tools_nopaths() {
    local t a rc e n=0 bad=""
    while read -r t a; do
        if [ "$t" = zadler32 ]; then
            timeout 60 "$HT_LIO_BIN/$t" $a < /dev/null > "$HT_OUT/nopaths.out" 2>&1; rc=$?
        else
            timeout 60 "$HT_LIO_BIN/$t" -c "$HT_CFG" -log "$HT_OUT/lio_tools.log" $a < /dev/null > "$HT_OUT/nopaths.out" 2>&1; rc=$?
        fi
        n=$((n+1)); e=$(ht_asan "$HT_OUT/nopaths.out")
        if [ -n "$e" ] || [ $rc -ge 124 ]; then bad="$bad  $t $a: rc=$rc $e\n"; fi
    done <<'TOOLS'
lio_rm
lio_rm -rd 2
lio_du
lio_find
lio_getattr
lio_setattr
lio_inspect
lio_segtool
lio_mkdir
lio_mkdir -ex /dev/null
lio_touch
lio_realpath
lio_realpath -2
lio_put
lio_get
lio_signature
lio_mv
lio_ln -s x
os_fsck -n
lio_warm
lio_warm_v1
lio_warm_prep_walk
lio_inode_mgmt
ex_clone
ex_get
ex_inspect
ex_inspect -force
ex_put
ex_put -b
ex_put -b 4
mk_linear
mk_linear -q x 1 2
zadler32 -b 10
lio_rm -rd
mk_linear -q
lio_fsck -o user
lio_inspect -select k eq
lio_ls -i
lio_ls --ini-hint-add
ex_put -i
ex_put --timing
ex_get /dev/null out
ex_inspect inspect_quick_check /dev/null
ex_load /dev/null
TOOLS
    [ -n "$bad" ] && printf "$bad"
    echo "RESULT tools with no paths: $([ -z "$bad" ] && echo "PASS ($n cases)" || echo "FAIL ($(printf "$bad" | wc -l) of $n crashed)")"
}

symlinks() {
    echo "=== symlinks"
    declare -A S=([default]="" [stream]="$ON" [nocache]="$DIRECT" [timecache]="$TC" [wq]="--ini-hint-add lfs/n_merge=64")
    for d in normal encrypted; do for s in default stream nocache timecache wq; do for m in "share 0" "fs 0" "stress 8"; do
        echo "$d $s ${m% *}: $("$H/sym_test.sh" $d $m ${S[$s]} | grep -aE 'WRONG|RESULT|SUMM|Failed|rc=1|sym_test_' | grep -v 'rc=0' | head -4 | tr '\n' '|')"
    done; done; done
    echo "=== symlinks with internal locks"
    for d in normal encrypted; do for k in 1 2; do for x in "" "$TC"; do
        LK="--ini-hint-add lfs/enable_internal_lock_mode=$k --ini-hint-add lfs/internal_locks_max_wait=15"
        echo "lock mode $k, $d, attribute cache $([ -n "$x" ] && echo on || echo off): $("$H/sym_test.sh" $d lock 0 $x $LK | grep -aE 'WRONG|RESULT|SUMM|Failed' | head -3 | tr '\n' '|')"
    done; done; done
    echo "=== psym"; "$H/psym.sh"
}
race() {
    echo "=== closes racing the write queue"; for d in 0 100 1000 5000 20000; do h $F wqclose $d; h $ON $F wqclose $d; done
    echo "=== truncate hangs"; for i in 1 2 3 4; do h $F trunc 8; done; h $ON $F trunc 8; h $E trunc 8
    for n in 16 64; do h $F starve $n; h $ON $F starve $n; done; h $F copystress 20; h $ON $F copystress 20
    echo "=== reads past the end"; h $F pastend; h $E pastend; h $F truncz 8; h $F copyfail; h $ON $F fail
    echo "=== appends that fail"; h $F appfail; h $ON $F appfail; h $ON $E appfail; for n in 4 8; do h $F apptrunc $n; done
    echo "=== failed writes: encrypted, cache-direct"; r $ON $E fail; r $ON $DIRECT $F fail
    echo "=== stream buffer on"; r $ON $F paths; r $ON $F stress 30; r $ON $F stream 10; r $ON $F truncread 15
    echo "=== stream buffer on, encrypted"; r $ON $E paths; r $ON $E stress 15
    echo "=== stream buffer off"; r $F paths; r $F stress 10
    echo "=== flush"; r $F flush 60; r $F flushempty 20
    echo "=== the write queue and handles opened read only"; r $F wqmode; r $E wqmode; r $ON $F wqmode
    echo "=== seeking from the end"; r $F seekend; r $E seekend; r $ON $F seekend
    ht_lio lio_rm $F $F.2 $E $E.2 > /dev/null 2>&1
}
append() {
    A=@:$HT_NORMAL/append_test_$HT_TAG.dat; AE=@:$HT_ENCRYPTED/append_test_$HT_TAG.dat
    echo "=== appends, readv, writev"
    for f in $A $AE; do for x in "" "$ON" "$DIRECT"; do
        echo "[$f $x]"; for m in "readv" "writev" "appends 2" "truncs 4" "reopen 2"; do a $x $f $m; done
    done; done
    for i in 1 2 3 4; do a $A reopen 6; done
    ht_lio lio_rm $A $AE > /dev/null 2>&1
}
open() {
    echo "=== open with truncate, failed I/O"
    OT=@:$HT_NORMAL/open_test_$HT_TAG.dat; OE=@:$HT_ENCRYPTED/open_test_$HT_TAG.dat
    for x in "$OT" "$OE" "$ON $OT" "$ON $OE" "$DIRECT $OT"; do for m in "otrunc" "race 5" "ioerr" "failtrunc"; do
        "$H/open_test.sh" $x $m | grep -aE 'rc=|WRONG|RESULT|Sanitizer' | tr '\n' '|'; echo
    done; done
    ht_lio lio_rm $OT $OE > /dev/null 2>&1
    echo "=== lio_cp onto itself"; "$H/cpself.sh" normal; "$H/cpself.sh" encrypted
    echo "=== the LIO tools with no paths, only options, or an option missing its value"; tools_nopaths
}
wrapper() {
    echo "=== wrapper"
    for x in "" "$ON"; do for d in normal encrypted; do for m in trunc append readonly seekend; do
        WRAP_HINT="$x" "$H/wrap.sh" "$HT_BIN/posix_test" "$HT_WRAP_PREFIX$(ht_area $d)/posix_test_$HT_TAG.dat" $m 2>&1 | grep -aE 'WRONG|RESULT|Sanitizer:' | tr '\n' '|'; echo
    done; done; done
    for z in 5000 3000000; do "$H/wrap.sh" "$HT_BIN/wrap_test" "$HT_WRAP_PREFIX$HT_NORMAL/wrap_test_$HT_TAG.dat" $z 2>&1 | tail -1; done
    ht_lio lio_rm @:$HT_NORMAL/posix_test_$HT_TAG.dat @:$HT_ENCRYPTED/posix_test_$HT_TAG.dat @:$HT_NORMAL/wrap_test_$HT_TAG.dat > /dev/null 2>&1
}
fuse() {
    echo "=== FUSE"
    for api in low high; do
        "$H/fuse.sh" start $api io > /dev/null || { echo "$api: mount failed"; continue; }
        for m in trunc append readonly seekend; do timeout 120 "$HT_BIN/posix_test" "$(ht_mnt io)$HT_NORMAL/posix_test_$HT_TAG.dat" $m 2>&1 | grep -aE 'WRONG|RESULT' | tr '\n' '|'; echo; done
        rm -f "$(ht_mnt io)$HT_NORMAL/posix_test_$HT_TAG.dat"; "$H/fuse.sh" stop io | grep -v unmounted
    done
}
cache() {
    echo "=== sizes, truncates, copies, cache space and stats"
    local n=@:$HT_NORMAL t=$HT_TAG
    x() { local p=$1; shift; echo "$p: $(timeout 600 "$HT_BIN/$p" -c "$HT_CFG" -log "$HT_OUT/$p.log" "$@" > "$HT_OUT/$p.out" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: ' "$HT_OUT/$p.out" | head -2 | tr '\n' ' ')")"; grep -a WRONG "$HT_OUT/$p.out" | head -${LINES_MAX:-3} | cut -c1-160; }
    x size_test $n/size_test_$t; x trunc_test $n/trunc_test_$t; x sysstats_test $n/sysstats_test_$t
    x clone_test $n/clone_test_$t.src $n/clone_test_$t.dst $n/clone_test_$t.part
    x fscopy_test $n/fscopy_test_$t.src $n/fscopy_test_$t.dst
    x fsrange_test "$HT_WORK/fsrange.tmp" $n/fsrange_test_$t.big $n/fsrange_test_$t.small $n/fsrange_test_$t.dst
    x conc_test 4 $n/conc_test_$t.; x leak_test 4 $n/leak_test_$t.; x stats_test 4 20 $n/stats_test_$t.
    ht_lio lio_rm "$n/*_$t*" > /dev/null 2>&1; rm -f "$HT_WORK/fsrange.tmp"
    echo "=== range copies"
    timeout 300 "$HT_BIN/range_test" -c "$HT_CFG" setup $n/range_test_$t.src $n/range_test_$t.dst 2>&1 | tail -1 | sed 's/^/setup: /'
    for c in $(sed -n 's/^ *{ "\([a-z_]*\)",.*/\1/p' "$HT_HOME/c/range_test.c"); do
        echo "$c: $(timeout 300 "$HT_BIN/range_test" -c "$HT_CFG" -log "$HT_OUT/range_test.log" $c $n/range_test_$t.src $n/range_test_$t.dst 2>&1 | grep -aE 'RESULT|WRONG|Sanitizer: ' | head -2 | tr '\n' ' ')"
    done
    ht_lio lio_rm $n/range_test_$t.src $n/range_test_$t.dst > /dev/null 2>&1
    echo "=== copy cases"; "$H/copy_test.sh" normal
}
counters() {
    echo "=== cache counters"
    echo "hit_test: $(timeout 300 "$HT_BIN/hit_test" -c "$HT_CFG" @:$HT_NORMAL/hit_test_$HT_TAG.tmp 2>&1 | grep RESULT)"
    echo "ppage_test: $(timeout 300 "$HT_BIN/ppage_test" -c "$HT_CFG" --ini-hint-replace cache-amp-cluster/ppages=16 @:$HT_NORMAL/ppage_test_$HT_TAG.tmp 2>&1 | grep RESULT)"
    for x in "" "--ini-hint-replace cache-amp-cluster/ppages=16" "$DIRECT"; do
        echo "user_test ${x:-default}: $(timeout 300 "$HT_BIN/user_test" -c "$HT_CFG" $x @:$HT_NORMAL/user_test_$HT_TAG.tmp 2>&1 | grep RESULT)"
    done
    ht_lio lio_rm @:$HT_NORMAL/user_test_$HT_TAG.tmp @:$HT_NORMAL/hit_test_$HT_TAG.tmp @:$HT_NORMAL/ppage_test_$HT_TAG.tmp > /dev/null 2>&1
}
rw() {
    echo "=== lio_rw_test"
    [ -f "$HT_RW_PARAMS" ] || { echo "skipped: no $HT_RW_PARAMS"; return; }
    t() { local l=$HT_OUT/rw_$1.log; shift; local s=$SECONDS
          (cd "$(dirname "$HT_RW_PARAMS")" && timeout 500 "$HT_LIO_BIN/lio_rw_test" -d 1 -log "$l" -c "$HT_CFG" "$@" -params "$HT_RW_PARAMS" > "${l%.log}.out" 2>&1); local e=$?
          echo "lio_rw_test $*: exit=$e PASSED=$(grep -c PASSED "$l") FAILED=$(grep -c FAILED "$l") DIFFER=$(grep -c DIFFER "$l") ERR=$(grep -cE 'beyond EOF|WRITE_ERROR|Unable to move' "$l") ASAN=$(grep -c AddressSanitizer "${l%.log}.out") took $((SECONDS-s))s"; }
    t wq_stream $ON -wq; t aio_stream $ON -aio; t aio -aio; t wq -wq
}

for p in race_test append_test open_test posix_test wrap_test hit_test ppage_test user_test sym_test psym_test; do ht_prog $p > /dev/null || exit 1; done
sections=("$@"); [ ${#sections[@]} -eq 0 ] && sections=(symlinks race append open wrapper fuse cache counters rw)
t0=$SECONDS
for s in "${sections[@]}"; do
    declare -F "$s" > /dev/null || { echo "No section $s"; exit 1; }
    $s
done
[ -n "$HT_SERVER_LOG" ] && echo "server sanitizer errors: $(grep -c 'ERROR: AddressSanitizer' "$HT_SERVER_LOG")"
echo "run_io.sh done in $(( (SECONDS-t0)/60 )) minutes"
