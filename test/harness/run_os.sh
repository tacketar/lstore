#!/bin/bash
#** Regression run for the object service test suites in src/lio/os/test.c and the inode DB tool.  Needs a server.
#** usage: run_os.sh [section ...]      Default: all of them, in this order
#**   suites    os_test: the create/remove, attribute, locking and user locking suites, with leak checking
#**   faults    os_test with one failure injected in the client, at every listing end, lock state read, open and close
#**             each suite makes in turn.  Each run has to finish without a hang, a leak, a sanitizer error, or
#**             leaving anything behind.  About 7 minutes
#**   inode     lio_inode_mgmt: builds an inode DB of a small tree in $HT_WORK, looks every object up, deletes one, and
#**             checks a missing start directory and a missing DB exit 1
. "$(dirname "$0")/env.sh"

P=$(ht_prog os_test) || exit 1
D=$HT_NORMAL/os_test_$HT_TAG
LEAKS="$ASAN_OPTIONS:detect_leaks=1"

#** An empty directory for the next run.  If it can't be made, the last run left something the rm couldn't remove
fresh() { ht_lio lio_rm -rd 5 "@:$D" > /dev/null 2>&1; ht_lio lio_mkdir "@:$D" > /dev/null 2>&1; }
#** Runs os_test in $D with leak checking: ost out_file suite [fault K]
ost() { local o=$1; shift; ASAN_OPTIONS=$LEAKS timeout 200 "$P" -c "$HT_CFG" -log "$HT_OUT/os_test.log" "@:$D" "$@" > "$o" 2>&1; }
#** Leaks and sanitizer errors in an os_test output
problems() {
    local e l; e=$(ht_asan "$1"); l=$(grep -a "SUMMARY: AddressSanitizer: .*leaked" "$1" | sed 's/SUMMARY: AddressSanitizer: //')
    echo "${e:+Sanitizer: $e }${l:+LeakSanitizer: $l}"
}

suites() {
    echo "=== the os/test.c suites"
    local s o=$HT_OUT/os_test.out st
    for s in cr attr lock ulock; do
        fresh || { echo "$s: couldn't make @:$D"; continue; }
        st=$SECONDS; ost "$o" $s; rc=$?
        echo "$s: rc=$rc $(grep -aE '^COUNTS|RESULT' "$o" | tr '\n' ' ')$(problems "$o") took $((SECONDS-st))s"
        grep -a WRONG "$o" | head -${LINES_MAX:-3}
    done
    ht_lio lio_rm -rd 5 "@:$D" > /dev/null 2>&1
}

faults() {
    echo "=== the os/test.c suites with a failure injected at each call in turn"
    local s f k n c o=$HT_OUT/os_test_fault.out rc p st slow bad noticed nruns
    declare -A col=([listend]=listings [lockread]=lockreads [open]=opens [close]=closes)
    for s in cr attr lock ulock; do
        fresh || { echo "$s: couldn't make @:$D"; continue; }
        ost "$o" $s; c=$(grep -a '^COUNTS' "$o")
        [ -z "$c" ] && { echo "$s: the run without a fault didn't finish: $(tail -1 "$o")"; continue; }
        for f in listend lockread open close; do
            n=$(echo "$c" | sed -n "s/.* ${col[$f]}=\([0-9]*\).*/\1/p"); [ "${n:-0}" -eq 0 ] && continue
            bad=0; noticed=0; slow=0; nruns=0
            for k in $(seq "$n"); do
                if ! fresh; then echo "  WRONG  $s $f $((k-1)): left @:$D behind"; bad=$((bad+1)); continue; fi
                st=$SECONDS; ost "$o" $s $f $k; rc=$?; nruns=$((nruns+1))
                [ $((SECONDS-st)) -gt $slow ] && slow=$((SECONDS-st))
                grep -aq "(noticed)" "$o" && noticed=$((noticed+1))
                p=$(problems "$o")
                if [ $rc -ne 0 ] || [ -n "$p" ] || ! grep -aq "^RESULT: PASS" "$o"; then
                    bad=$((bad+1)); cp "$o" "$HT_OUT/os_test_${s}_${f}_$k.out"
                    echo "  WRONG  $s $f $k: rc=$rc $([ $rc -eq 124 ] && echo 'hung ')$p (output in os_test_${s}_${f}_$k.out)"
                fi
            done
            echo "$s $f 1..$n: $nruns runs, the suite noticed $noticed, $bad wrong, slowest ${slow}s"
        done
    done
    ht_lio lio_rm -rd 5 "@:$D" > /dev/null 2>&1
}

inode() {
    echo "=== lio_inode_mgmt"
    local T=$HT_NORMAL/inode_test_$HT_TAG DB=$HT_WORK/inode_test_db o=$HT_OUT/inode_test.out
    local n=0 bad="" rc x ino p objs ok
    ino_of() { ht_lio lio_getattr -rd 0 -t 3 -al system.inode "@:$1" 2>/dev/null | sed -n 's/^\s*system.inode=//p'; }
    check() { n=$((n+1)); [ "$1" = ok ] || bad="$bad  WRONG  $2\n"; }
    #** Runs lio_inode_mgmt with its output in $o, and counts a sanitizer error as wrong
    im() { ht_lio lio_inode_mgmt "$@" > "$o" 2>&1; rc=$?; local e; e=$(ht_asan "$o"); [ -n "$e" ] && bad="$bad  WRONG  lio_inode_mgmt $*: Sanitizer: $e\n"; return $rc; }

    ht_lio lio_rm -rd 5 "@:$T" > /dev/null 2>&1; rm -rf "${DB:?}"
    for x in "" /sub /sub/s2; do ht_lio lio_mkdir "@:$T$x" > /dev/null 2>&1; done
    ht_lio lio_touch "@:$T/f1" "@:$T/sub/f2" "@:$T/sub/s2/f3" > /dev/null 2>&1
    objs="$T $T/f1 $T/sub $T/sub/f2 $T/sub/s2 $T/sub/s2/f3"

    im --generate 2 "$DB" 5 "$T"
    check "$([ $rc -eq 0 ] && ! grep -aq 'ERROR\|NO-INODE' "$o" && echo ok)" "generate: rc=$rc $(grep -a 'ERROR\|NO-INODE' "$o" | head -2 | tr '\n' ' ')"
    for x in $objs; do
        ino=$(ino_of "$x")
        if [ -z "$ino" ]; then check no "no system.inode for $x"; continue; fi
        im --dest "$DB" --lookup-check "$ino"
        p=$(sed -n 's/^0: PATH //p' "$o"); ok=$(grep -aq "^0: CHECK 0$" "$o" && [ "$p" = "$x" ] && echo ok)
        check "$ok" "lookup of $x (inode $ino) gave \"$p\" $(grep -a '^0: CHECK' "$o")"
    done

    #** An inode that isn't in the DB, then one deleted from it
    im --dest "$DB" --lookup 12345
    check "$(grep -aq '^0: ERROR' "$o" && echo ok)" "lookup of an inode not in the DB didn't say so: $(grep -a '^0:' "$o" | head -1)"
    ino=$(ino_of "$T/f1")
    im --dest "$DB" --delete "$ino"
    check "$([ $rc -eq 0 ] && echo ok)" "delete of $T/f1: rc=$rc"
    im --dest "$DB" --lookup "$ino"
    check "$(grep -aq '^0: ERROR' "$o" && echo ok)" "lookup of the deleted $T/f1 still found it: $(grep -a '^0:' "$o" | head -1)"

    #** Failures have to exit 1
    rm -rf "${DB:?}.missing"
    im --generate 2 "$DB.missing" 5 "$T/no_such"
    check "$([ $rc -eq 1 ] && echo ok)" "generate with a missing start directory: rc=$rc, should be 1"
    im --dest "$HT_WORK/no_such_inode_db" --lookup 12345
    check "$([ $rc -eq 1 ] && echo ok)" "lookup in a DB that doesn't exist: rc=$rc, should be 1"

    rm -rf "${DB:?}" "${DB:?}.missing"; ht_lio lio_rm -rd 5 "@:$T" > /dev/null 2>&1
    [ -n "$bad" ] && printf "$bad" | head -${LINES_MAX:-10}
    echo "RESULT inode DB: $([ -z "$bad" ] && echo "PASS ($n checks)" || echo "FAIL ($(printf "$bad" | wc -l) of $n wrong)")"
}

sections=("$@"); [ ${#sections[@]} -eq 0 ] && sections=(suites faults inode)
t0=$SECONDS
for s in "${sections[@]}"; do
    declare -F "$s" > /dev/null || { echo "No section $s"; exit 1; }
    $s
done
[ -n "$HT_SERVER_LOG" ] && echo "server sanitizer errors: $(grep -c 'ERROR: AddressSanitizer' "$HT_SERVER_LOG")"
echo "run_os.sh done in $(( (SECONDS-t0)/60 )) minutes"
