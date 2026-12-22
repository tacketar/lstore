#!/bin/bash
#** Regression run for the object service test suites in src/lio/os/test.c and the inode DB tool.  Needs a server.
#** usage: run_os.sh [section ...]      Default: all of them, in this order
#**   suites    os_test: the create/remove, attribute, locking and user locking suites, with leak checking
#**   faults    os_test with one failure injected in the client, at every listing end, lock state read, open and close
#**             each suite makes in turn.  Each run has to finish without a hang, a leak, a sanitizer error, or
#**             leaving anything behind.  About 7 minutes
#**   core      core_os_test: creates, removes, moves, links and lio_fsck repairs of objects with missing or bad
#**             attributes, with leak checking, lio_rmdir exit codes, regex paths and invalid regexes
#**   inode     lio_inode_mgmt: builds an inode DB of a small tree in $HT_WORK, looks every object up, deletes one, and
#**             checks a missing start directory and a missing DB exit 1.  Then merges changelog entries for objects
#**             that moved, were renamed or removed, looks up through the in-memory LUT, and checks 0 shards is refused.
#**             Merging entries again, ones the DB already has and ones with paths from before a move, can't change the DB
#**   inode_race  inode_race: a merge racing the server's own DB updates, made deterministic.  A rename is made at the
#**             racy moment, with the DB update the server makes for it landing before the merge writes and after.  The
#**             merge used to remove the renamed directory's entries, store an object with parent 0, or store an
#**             object's old name over the server's new one.  Then another thread renames or removes an object right
#**             after a DB read: a LUT refill used to put the old entry back in the LUT, and an exec-modify's ftype
#**             update used to put back the old name.  Last, every lookup under a directory fails as on a timeout
#**             while the merge checks an object below it.  The merge used to take that as gone and remove the entry.
#**             And a merge entry for a removed directory used to leave it in the dir DB.  Then a merge through a
#**             directory without a system.inode used to store OS_INODE_MISSING as its inode, which the server then gave
#**             new objects as their record.  FUSE's LUT kept the old parent after another client's same-name move.  A
#**             failed DB read used to be taken as missing, so the merge removed the entry.  And a DB parent loop used to
#**             look up as success with 32k entries.  The LUT's epochs, a short record, a failed delete, a too long
#**             changelog entry
#**   create    create_test: lio_mkpath_gop() with an id, one level and several, and a create with an exnode given.  Then
#**             lio_touch -ex and lio_mkdir -ex.  The exnode used to be freed twice, or before it was used
#**   inode_live  The live server's inode DB.  First system.inode is set to shorter values than it had, which used to
#**             put the entry under the wrong inode or parent.  Then the live DB under load.  4 processes make file and directory changes through FUSE while
#**             the server merges changelogs made the normal way (lio_inode_mgmt --generate, then --missing against the
#**             live DB), plus an entry for every object and stale ones.  Then the live DB has to match the tree, removed
#**             objects have to be gone from it, and the files have to hold what was written.  Needs your own lio_server
#**             on this host with inode_path set, and skips otherwise.  INODE_LIVE_SECS sets how long the load runs
#**             (180).  The merge reads the changelog_name and writes the mergelog_name in the server's config, so start
#**             it with those in $HT_WORK (see the README).  About 4 minutes
#**   attrs     An attribute that can't be stored keeps its old value, os.append, how many names a remove reports, and files
#**             linked and removed at once.  osl.sh osattr runs the server's object service code in-process
#**   escapes   Paths, attribute names and attribute links that lead out of where they should.  osl.sh osesc runs the
#**             object service in-process, plain and through the attribute cache: paths above the root or through a
#**             symlink that leads out, attribute names with a / or that are . or .., in every call that takes one,
#**             attribute links that lead out of the namespace or resolve differently in the cache, chains of links
#**             past the depth limit, and the path ACLs of what a link leads to.  plain runs again with parallel
#**             listings (piter_enable), which the warmer uses.  Then esc.sh checks the paths through the server, with and without the cache
#**   pacl      pacl_test: the path ACL rules with no server.  Which rule a path gets, parsing, printing, the override
#**             attributes, the read only exnode filter, and reloading the rules while they're in use
#**   cache     tc_test: the attribute cache (os_timecache) over the local object service in-process, with no server and
#**             leak checking on, one case at a time through tc.sh.  Its settings, updates through attribute links,
#**             regex sets and removes, lock, open and remove aborts, iterators, a read racing a write keeping old
#**             values out, attribute link loops, copies onto links, multi-key sets that partly fail, long timeouts,
#**             blocking opens of uncached files, and stats of deep paths racing purges.  About a minute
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
    for x in "" /sub /sub/s2 /ma /mb /ma/md; do ht_lio lio_mkdir "@:$T$x" > /dev/null 2>&1; done
    ht_lio lio_touch "@:$T/f1" "@:$T/sub/f2" "@:$T/sub/s2/f3" "@:$T/ma/mf" "@:$T/ma/md/mg" > /dev/null 2>&1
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

    #** Merging changelog entries, which the server's merge thread does too.  Something that moved has to end up at its
    #** new path.  The repair used to add the new entries and then remove the old ones by inode, which took it out again.
    #** An entry for a directory whose path is gone used to crash
    local CL=$HT_WORK/inode_test_changelog mf md mg ma mb r list
    rm -f "${CL:?}.all"
    mf=$(ino_of "$T/ma/mf"); md=$(ino_of "$T/ma/md"); mg=$(ino_of "$T/ma/md/mg"); ma=$(ino_of "$T/ma"); mb=$(ino_of "$T/mb")
    #** Each entry merged is also kept in $CL.all so they can all be merged again below
    merge() { printf "MISSING-INODE %s %s %s\n" "$1" "$2" "$3" | tee -a "$CL.all" > "$CL"; im --merge "$CL" --dest "$DB"; check "$([ $rc -eq 0 ] && echo ok)" "merge for $4: rc=$rc"; }
    path_is() {   #** path_is inode expected_path what
        im --dest "$DB" --lookup "$1"; p=$(sed -n 's/^0: PATH //p' "$o"); [ -z "$p" ] && grep -aq '^0: ERROR' "$o" && p=ERROR
        check "$([ "$p" = "$2" ] && echo ok)" "$3: the DB has \"$p\" instead of $2"
    }
    merge "$mb" 2 "$T/gone" "a directory with a path that's gone"
    path_is "$mb" "$T/mb" "a directory with a path that's gone"
    ht_lio lio_mv "@:$T/ma/mf" "@:$T/mb/mf" > /dev/null 2>&1
    merge "$mf" 1 "$T/mb/mf" "a file moved to another directory"
    path_is "$mf" "$T/mb/mf" "a file moved to another directory"
    ht_lio lio_mv "@:$T/ma/md" "@:$T/mb/md" > /dev/null 2>&1
    merge "$md" 2 "$T/mb/md" "a directory moved"
    path_is "$md" "$T/mb/md" "a directory moved"
    path_is "$mg" "$T/mb/md/mg" "the file in a moved directory"
    ht_lio lio_mv "@:$T/ma" "@:$T/ma2" > /dev/null 2>&1
    merge "$ma" 2 "$T/ma2" "a directory renamed"
    path_is "$ma" "$T/ma2" "a directory renamed"
    ht_lio lio_rm "@:$T/mb/mf" > /dev/null 2>&1
    merge "$mf" 1 "$T/mb/mf" "a removed file"
    path_is "$mf" ERROR "a removed file"

    #** Merging entries the DB already has must leave it alone.  --fsck compares 2 DBs both ways, inode and dir DBs, and
    #** lists every difference, so it has to find none
    same_db() {   #** same_db reference_db db what
        im --fsck --src "$1" --dest "$2"
        local d; d=$(grep -aE '^(MISSING|MISMATCH|ORPHAN|ERROR)' "$o")
        check "$([ $rc -eq 0 ] && [ -z "$d" ] && echo ok)" "$3 changed the DB: rc=$rc $(echo "$d" | head -2 | tr '\n' ' ')"
    }
    #** It's compared after every merge.  A merge that breaks an entry that matched, also sees it doesn't match the next
    #** time and repairs it, so 2 merges in a row can hide it
    #** All the entries merged above, again, twice.  The 2nd time is through the in-memory LUT, which the server can use
    rm -rf "${DB:?}.snap"; cp -a "$DB" "$DB.snap"
    im --merge "$CL.all" --dest "$DB"; check "$([ $rc -eq 0 ] && echo ok)" "merging all the entries above again: rc=$rc"
    same_db "$DB.snap" "$DB" "merging the entries above again"
    im --lut 1000 0.5 100 100 --merge "$CL.all" --dest "$DB"; check "$([ $rc -eq 0 ] && echo ok)" "merging them a 3rd time through the LUT: rc=$rc"
    same_db "$DB.snap" "$DB" "merging the entries above a 3rd time through the LUT"

    #** An entry for every object as it is now, merged twice into a copy of a DB just made of the tree
    rm -rf "${DB:?}.ref" "${DB:?}.re"
    im --generate 2 "$DB.ref" 5 "$T"; check "$([ $rc -eq 0 ] && echo ok)" "generating a DB of the tree as it is now: rc=$rc"
    cp -a "$DB.ref" "$DB.re"
    #** The listing includes $T itself
    ht_lio lio_getattr -rd 10 -t 3 -al system.inode,os.type "@:$T" 2>/dev/null | \
        awk '/^object=/ {p=substr($0, 8)} /^\tsystem.inode=/ {i=substr($0, 15)} /^\tos.type=/ {printf "MISSING-INODE %s %s %s\n", i, substr($0, 10), p}' > "$CL"
    x=$(wc -l < "$CL")
    check "$([ "$x" -eq 10 ] && echo ok)" "listing the tree for its entries found $x objects instead of 10"
    im --merge "$CL" --dest "$DB.re"; check "$([ $rc -eq 0 ] && echo ok)" "merging an entry for every object: rc=$rc"
    same_db "$DB.ref" "$DB.re" "merging an entry for every object as it is now"
    im --merge "$CL" --dest "$DB.re"; check "$([ $rc -eq 0 ] && echo ok)" "merging an entry for every object again: rc=$rc"
    same_db "$DB.ref" "$DB.re" "merging an entry for every object a 2nd time"

    #** Entries from an older changelog, with the paths things had before the moves and renames above.  Those paths are
    #** gone now, so nothing may be moved back or removed
    printf "MISSING-INODE %s 2 %s\nMISSING-INODE %s 1 %s\nMISSING-INODE %s 2 %s\n" "$md" "$T/ma/md" "$mg" "$T/ma/md/mg" "$ma" "$T/ma" > "$CL"
    im --merge "$CL" --dest "$DB.re"; check "$([ $rc -eq 0 ] && echo ok)" "merging entries with paths from before the moves: rc=$rc"
    same_db "$DB.ref" "$DB.re" "merging entries with paths from before the moves"

    #** Lookups through the in-memory LUT have to give what the DB does: an object, the root, an inode that isn't there,
    #** and the root again.  The root after another lookup used to reuse that lookup's freed names
    im --dest "$DB" --lookup "$(ino_of "$T")"; r=$(sed -n 's/^0: INODE \([0-9]*\).*/\1/p' "$o")
    list="$(ino_of "$T/sub/f2") $r 12345 $r"
    im --dest "$DB" --lookup $list; grep -a '^[0-9]*: ' "$o" > "$o.db"
    im --lut 1000 0.5 100 100 --dest "$DB" --lookup $list; grep -a '^[0-9]*: ' "$o" > "$o.lut"
    check "$([ $rc -eq 0 ] && grep -aq '^1: PATH /$' "$o.lut" && cmp -s "$o.lut" "$o.db" && echo ok)" "lookups through the LUT (rc=$rc) don't match the DB's: $(diff "$o.db" "$o.lut" | grep -a '^[<>]' | head -2 | tr '\n' ' ')"

    #** The shard count has to be > 0.  0 used to divide by zero, and left the 0 behind for the next open
    rm -rf "${DB:?}.zero" "${DB:?}.bad"
    im --generate 0 "$DB.zero" 5 "$T"
    check "$([ $rc -eq 1 ] && [ ! -e "$DB.zero" ] && echo ok)" "generate with 0 shards: rc=$rc, should be 1 and make nothing"
    cp -a "$DB" "$DB.bad"; echo 0 > "$DB.bad/inode/n_shards"
    im --dest "$DB.bad" --lookup 12345
    check "$([ $rc -eq 1 ] && grep -aq 'Bad shard count' "$o" && echo ok)" "lookup in a DB whose n_shards is 0: rc=$rc, should be 1 with an error"

    rm -rf "${DB:?}" "${DB:?}.missing" "${DB:?}.zero" "${DB:?}.bad" "${DB:?}.snap" "${DB:?}.ref" "${DB:?}.re"
    rm -f "${CL:?}" "${CL:?}.all" "${o:?}.db" "${o:?}.lut"
    ht_lio lio_rm -rd 5 "@:$T" > /dev/null 2>&1
    [ -n "$bad" ] && printf "$bad" | head -${LINES_MAX:-10}
    echo "RESULT inode DB: $([ -z "$bad" ] && echo "PASS ($n checks)" || echo "FAIL ($(printf "$bad" | wc -l) of $n wrong)")"
}

inode_race() {
    echo "=== inode DB merge racing the server's own updates"
    local C D=$HT_NORMAL/inode_race_$HT_TAG DB=$HT_WORK/inode_race_db o=$HT_OUT/inode_race.out e x rc
    C=$(ht_prog inode_race) || return 1
    ht_lio lio_rm -rd 10 "@:$D" > /dev/null 2>&1; rm -rf "${DB:?}"; mkdir -p "$DB"
    "$C" -c "$HT_CFG" -log "$HT_OUT/inode_race.log" "@:$D" "$DB" > "$o" 2>&1; rc=$?
    e=$(ht_asan "$o"); x=$(grep -a '^RESULT: ' "$o" | sed 's/^RESULT: [A-Z]* //')
    grep -a '  WRONG ' "$o" | head -${LINES_MAX:-10}
    [ -n "$e" ] && echo "  WRONG  Sanitizer: $e"
    echo "RESULT inode race: $([ $rc -eq 0 ] && [ -z "$e" ] && grep -aq '^RESULT: PASS' "$o" && echo PASS || echo FAIL) ${x:-"(inode_race did not finish)"}"
    ht_lio lio_rm -rd 10 "@:$D" > /dev/null 2>&1; rm -rf "${DB:?}"
}

create() {
    echo "=== creates: lio_mkpath_gop(), and with an exnode given"
    local C D=$HT_NORMAL/create_test_$HT_TAG o=$HT_OUT/create_test.out e x t rc n=0 bad=""
    check() { n=$((n+1)); [ "$1" = ok ] || bad="$bad  WRONG  $2\n"; }
    attr() { ht_lio lio_getattr -rd 0 -t 3 -new_obj "" -end_obj "" -attr_fmt "%.0s%s" -al "$1" "@:$2" 2>/dev/null; }   #** Files or directories
    C=$(ht_prog create_test) || return 1
    ht_lio lio_rm -rd 5 "@:$D" > /dev/null 2>&1

    #** create_test: both parts
    "$C" -c "$HT_CFG" -log "$HT_OUT/create_test.log" "@:$D" > "$o" 2>&1; rc=$?
    e=$(ht_asan "$o"); x=$(grep -a '^RESULT: ' "$o" | sed 's/^RESULT: [A-Z]* //')
    check "$([ $rc -eq 0 ] && [ -z "$e" ] && grep -aq '^RESULT: PASS' "$o" && echo ok)" "create_test: rc=$rc ${x:-it did not finish} ${e:+Sanitizer: $e}"
    bad="$bad$(grep -a '  WRONG ' "$o" | sed 's/$/\\n/' | tr -d '\n')"
    grep -a "^NOTE" "$o"

    #** lio_touch -ex and lio_mkdir -ex freed the exnode before the creates used it.  Two paths each, so two creates use it
    attr system.exnode "$D/f0" > "$o.fex"; attr system.exnode "$D" > "$o.dex"
    ht_lio lio_touch -ex "$o.fex" "@:$D/tx1" "@:$D/tx2" > "$o.tool" 2>&1; rc=$?; e=$(ht_asan "$o.tool")
    check "$([ $rc -eq 0 ] && [ -z "$e" ] && echo ok)" "lio_touch -ex: rc=$rc ${e:+Sanitizer: $e}"
    for t in tx1 tx2; do
        x=$(attr system.inode "$D/$t")
        check "$([ "$(attr os.type "$D/$t")" = 1 ] && [[ "$x" =~ ^[0-9]+$ ]] && echo ok)" "lio_touch -ex: $D/$t isn't a file with an inode: os.type=$(attr os.type "$D/$t") system.inode=\"$x\""
    done
    ht_lio lio_mkdir -ex "$o.dex" "@:$D/mx1" "@:$D/mx2" > "$o.tool" 2>&1; rc=$?; e=$(ht_asan "$o.tool")
    check "$([ $rc -eq 0 ] && [ -z "$e" ] && echo ok)" "lio_mkdir -ex: rc=$rc ${e:+Sanitizer: $e}"
    for t in mx1 mx2; do
        check "$([ "$(attr os.type "$D/$t")" = 2 ] && [ "$(attr system.exnode "$D/$t")" = "$(cat "$o.dex")" ] && echo ok)" "lio_mkdir -ex: $D/$t isn't a directory with the exnode given: os.type=$(attr os.type "$D/$t")"
    done

    rm -f "$o.fex" "$o.dex" "$o.tool"; ht_lio lio_rm -rd 5 "@:$D" > /dev/null 2>&1
    [ -n "$bad" ] && printf "$bad" | head -${LINES_MAX:-10}
    echo "RESULT create: $([ -z "$bad" ] && echo "PASS ($n checks, create_test $(sed -n 's/^RESULT: PASS //p' "$o"))" || echo "FAIL ($(printf "$bad" | wc -l) wrong)")"
}

inode_live() {
    echo "=== live inode DB under load"
    local T=$HT_NORMAL/inode_live_$HT_TAG W=$HT_WORK/inode_live o=$HT_OUT/inode_live.out secs=${INODE_LIVE_SECS:-180}
    local n=0 bad="" rc x k e d SP LIVE CL ML ns M pids="" round=0 lists="" t0
    check() { n=$((n+1)); [ "$1" = ok ] || bad="$bad  WRONG  $2\n"; }
    im() { ht_lio lio_inode_mgmt "$@" > "$o" 2>&1; rc=$?; local e; e=$(ht_asan "$o"); [ -n "$e" ] && bad="$bad  WRONG  lio_inode_mgmt $*: Sanitizer: $e\n"; return $rc; }
    skip() { echo "RESULT inode live: SKIP ($1)"; }

    #** It has to be our own server on this host, since the merge is started by a file next to the mergelog and a state dump
    SP=$(pgrep -u "$(id -u)" -x lio_server)
    if [ -z "$SP" ] || [ "$(echo $SP | wc -w)" -ne 1 ] || ! ss -ltnp 2>/dev/null | grep ":$HT_SERVER_PORT " | grep -q "pid=$SP,"; then
        skip "needs your own lio_server on this host listening on $HT_SERVER_PORT"; return 0
    fi
    mkdir -p "$W"; touch "$W/ref"; kill -USR1 $SP
    for x in $(seq 30); do [ "$HT_SERVER_INFO" -nt "$W/ref" ] && break; sleep 1; done
    sleep 1
    [ "$HT_SERVER_INFO" -nt "$W/ref" ] || { skip "kill -USR1 didn't update $HT_SERVER_INFO.  Set HT_SERVER_INFO to its info_fname"; return 0; }
    LIVE=$(sed -n 's/^inode_path = \([^ ]*\)$/\1/p' "$HT_SERVER_INFO" | head -1)
    CL=$(sed -n 's/^changelog_name = \([^ ]*\) .*/\1/p' "$HT_SERVER_INFO" | head -1)
    ML=$(sed -n 's/^mergelog_name = \([^ ]*\) .*/\1/p' "$HT_SERVER_INFO" | head -1)
    x=$(sed -n 's/^#running_merge = \([-0-9]*\) .*/\1/p' "$HT_SERVER_INFO" | head -1)
    [ -n "$LIVE" ] && [ -n "$CL" ] && [ -n "$ML" ] || { skip "the server doesn't have inode tracking on"; return 0; }
    [ "$x" = 0 ] || [ "$x" = -2 ] || { skip "the server is already running a merge: running_merge=$x"; return 0; }
    ns=$(cat "$LIVE/inode/n_shards" 2>/dev/null)
    [ -n "$ns" ] || { skip "can't read $LIVE/inode/n_shards"; return 0; }
    ( : >> "$CL" ) 2>/dev/null && ( : >> "$ML" ) 2>/dev/null || { skip "can't write the server's changelog $CL or mergelog $ML"; return 0; }
    echo "    inode DB $LIVE ($ns shards$(grep -q '^ilut_section = [^(]' "$HT_SERVER_INFO" && echo ", with the LUT")), changelog $CL"

    #** Has the server merge a changelog, the normal way: the changelog in place, then touch <mergelog>.enable and dump
    #** the state.  A dump right after a merge finishes only cleans it up, so it keeps dumping until the merge starts
    live_merge() {   #** live_merge changelog what
        local i e l; l=$(wc -l < "$1")
        cp "$1" "$CL.tmp" && mv "$CL.tmp" "$CL"; rm -f "$ML"; touch "$ML.enable"
        for i in $(seq 30); do kill -USR1 $SP; sleep 1; grep -aq "START" "$ML" 2>/dev/null && break; done
        for i in $(seq 900); do grep -aq "FINISHED\|ABORT" "$ML" 2>/dev/null && break; sleep 1; done
        e=$(sed -n 's/.*FINISHED. Processed \([0-9]*\) records.*/\1/p' "$ML" 2>/dev/null)
        check "$([ "$e" = "$l" ] && echo ok)" "$2: the server's merge processed ${e:-no} records of $l: $(tail -1 "$ML" 2>/dev/null)"
        rm -f "$ML.enable"; cat "$ML" >> "$W/mergelogs" 2>/dev/null
    }
    #** A changelog entry for every object in the tree as it is now
    listing() {
        ht_lio lio_getattr -rd 20 -t 3 -al system.inode,os.type "@:$T" 2>/dev/null | \
            awk '/^object=/ {p=substr($0, 8)} /^\tsystem.inode=/ {i=substr($0, 15)} /^\tos.type=/ {printf "MISSING-INODE %s %s %s\n", i, substr($0, 10), p}'
    }
    #** The live DB has to match the tree, and the inodes of everything removed have to be gone from it.  A fresh DB of
    #** the tree is compared with the live one, and the removed inodes are looked up in the live one.  It's only read,
    #** which RocksDB allows while the server has it open.  Then every object is looked up through the server, the
    #** way clients see it, which goes through its LUT if it has one
    verify() {   #** verify what
        local x d c
        rm -rf "${W:?}/fresh"; im --generate "$ns" "$W/fresh" 20 "$T"
        check "$([ $rc -eq 0 ] && ! grep -aq 'ERROR\|NO-INODE' "$o" && echo ok)" "$1: generating a DB of the tree: rc=$rc $(grep -a 'ERROR\|NO-INODE' "$o" | head -2 | tr '\n' ' ')"
        im --missing --src "$W/fresh" --dest "$LIVE"; d=$(grep -aE '^(MISSING|MISMATCH|ORPHAN|ERROR)' "$o")
        check "$([ $rc -eq 0 ] && [ -z "$d" ] && echo ok)" "$1: the live DB doesn't match the tree: rc=$rc $(echo "$d" | grep -c .) entries, $(echo "$d" | head -3 | tr '\n' ' ')"
        cat "$W"/inodes.* | sort -u > "$W/all"; listing | awk '{print $2}' | sort -u > "$W/now"; comm -23 "$W/all" "$W/now" > "$W/gone"
        rm -f "$W"/gone.[a-z][a-z]; split -l 500 "$W/gone" "$W/gone."; c=0; d=""
        for x in "$W"/gone.[a-z][a-z]; do
            [ -f "$x" ] || continue
            im --dest "$LIVE" --lookup $(cat "$x"); c=$((c + $(grep -ac ': PATH' "$o"))); d="$d$(grep -a ': PATH' "$o" | head -2)"
        done
        check "$([ $c -eq 0 ] && echo ok)" "$1: $c of the $(wc -l < "$W/gone") removed objects are still in the live DB: $(echo "$d" | head -2 | tr '\n' ' ')"
        ht_lio lio_getattr -rd 20 -t 3 -al os.inode.lookup "@:$T" > "$W/lookup" 2>&1
        d=$(awk '/^object=/ {p=substr($0, 8); n++} /^PATH: / {m++; if (substr($0, 7) != p) print p " -> " substr($0, 7)} END {if (m != n) print n - m " objects with no PATH"}' "$W/lookup")
        check "$([ -z "$d" ] && [ "$(grep -c '^object=' "$W/lookup")" -gt 4 ] && echo ok)" "$1: the server's os.inode.lookup gives the wrong path: $(echo "$d" | head -3 | tr '\n' ' ')"
    }

    ht_lio lio_rm -rd 20 "@:$T" > /dev/null 2>&1; ht_lio lio_mkdir "@:$T" > /dev/null 2>&1
    rm -f "$W"/inodes.* "$W"/load.* "$W"/list.* "$W"/cl.* "$W/mergelogs" "$W/stop"

    #** Setting system.inode, which every create does.  The value isn't NULL terminated, and the server's buffer still had
    #** the object's current inode and what earlier sets on that thread left in it.  So a shorter value picked up their
    #** digits, and the entry went under the wrong inode or got a parent that doesn't exist.  A FUSE create came out like
    #** that.  Each set is checked through the server's os.inode.lookup.<inode>, the way clients see the DB
    local P v ino old
    iof() { ht_lio lio_getattr -rd 0 -al system.inode "@:$T/$1" 2>/dev/null | sed -n 's/^\s*system.inode=//p'; }
    srv_path() { ht_lio lio_getattr -rd 0 -t 2 -al "os.inode.lookup.$1" "@:$T" 2>/dev/null | sed -n 's/^PATH: //p'; }
    set_is() {   #** set_is object inode what [inode_it_went_under]: the DB has to have the object's path for the inode
        local p; p=$(srv_path "$2")
        check "$([ "$p" = "$T/$1" ] && echo ok)" "$3: the server's inode DB has \"$p\" for $2 instead of $T/$1"
        #** If it went under another inode, point the object at that one so removing it takes the entry with it
        if [ "$p" != "$T/$1" ] && [ -n "$4" ]; then
            ht_lio lio_setattr -as "system.inode=$4" "@:$T/$1" > /dev/null 2>&1
            [ "$(srv_path "$4")" = "$T/$1" ] || bad="$bad  WRONG  $3: couldn't point $T/$1 at the entry under $4, so it stays in the DB\n"
        fi
    }
    P=$(ht_lio lio_getattr -rd 0 -t 2 -al system.inode "@:$T" 2>/dev/null | sed -n 's/^\s*system.inode=//p')
    ht_lio lio_touch "@:$T/s1" "@:$T/s2" "@:$T/s3" > /dev/null 2>&1
    v=$(date +%s%N)
    old=$(iof s1); ino=5${v:0:11}; ht_lio lio_setattr -as "system.inode=$ino" "@:$T/s1" > /dev/null 2>&1
    set_is s1 "$ino" "setting a shorter inode with no parent" "$ino${old:${#ino}}"
    ino=6${v:3:15}; ht_lio lio_setattr -as "system.inode=7${v:1:18} $P" -as "system.inode=$ino $P" "@:$T/s2" > /dev/null 2>&1
    set_is s2 "$ino" "setting a long then a short inode with the parent, in one request"
    x=9${v:1:18}; ino=8${v:5:10}; ht_lio lio_setattr -as "system.inode=$x" -as "system.inode=$ino" "@:$T/s3" > /dev/null 2>&1
    set_is s3 "$ino" "setting a long then a short inode with no parent, in one request" "$ino${x:${#ino}}"
    ht_lio lio_rm "@:$T/s1" "@:$T/s2" "@:$T/s3" > /dev/null 2>&1
    #** An inode another object already has is replaced with a new one, or both would share one DB record and the
    #** set took it over.  Setting an object's own inode again keeps it
    ht_lio lio_touch "@:$T/s4" "@:$T/s5" > /dev/null 2>&1
    x=$(iof s4); ht_lio lio_setattr -as "system.inode=$x" "@:$T/s4" > /dev/null 2>&1
    check "$([ -n "$x" ] && [ "$(iof s4)" = "$x" ] && echo ok)" "setting s4's own inode $x again changed it to $(iof s4)"
    old=$(iof s5); ht_lio lio_setattr -as "system.inode=$x" "@:$T/s5" > /dev/null 2>&1; ino=$(iof s5)
    check "$([ -n "$ino" ] && [ "$ino" != "$x" ] && [ "$ino" != "$old" ] && echo ok)" "setting s5 to s4's inode $x gave it $ino, and it should be a new one"
    set_is s4 "$x" "after s5 was set to s4's inode"
    set_is s5 "$ino" "s5's new inode, after it was set to s4's"
    ht_lio lio_rm "@:$T/s4" "@:$T/s5" > /dev/null 2>&1
    "$(dirname "$0")/fuse.sh" start low inode_live > "$W/fuse.out" 2>&1 < /dev/null
    M=$(ht_mnt inode_live)
    mountpoint -q "$M" || { check no "the FUSE mount: $(tail -1 "$W/fuse.out")"; printf "$bad"; echo "RESULT inode live: FAIL"; return; }
    for k in 1 2 3 4; do
        mkdir "$M$T/w$k"
        timeout $((secs + 900)) python3 "$(dirname "$0")/posix/inode_load.py" "$M$T/w$k" $k "$W/stop" "$W/inodes.$k" > "$W/load.$k" 2>&1 &
        pids="$pids $!"
    done

    #** Merge rounds while the load runs.  Each changelog is what --missing finds, then the last round's entries, which
    #** are stale by now, then an entry for every object as it is now
    t0=$SECONDS
    while [ $((SECONDS - t0)) -lt "$secs" ]; do
        round=$((round + 1))
        rm -rf "${W:?}/fresh"; im --generate "$ns" "$W/fresh" 20 "$T"
        im --missing --src "$W/fresh" --dest "$LIVE"; grep -aE '^(MISSING|MISMATCH)-[A-Z]+ [0-9]+ [0-9]+ /' "$o" > "$W/cl.$round"
        x=$(wc -l < "$W/cl.$round")
        [ -n "$lists" ] && cat "${lists##* }" >> "$W/cl.$round"
        listing > "$W/list.$round"; cat "$W/list.$round" >> "$W/cl.$round"; lists="$lists $W/list.$round"
        live_merge "$W/cl.$round" "merge $round under load"
        echo "    merge $round: $(wc -l < "$W/cl.$round") entries, $x from --missing, $(grep -ac 'REPAIRING\|REMOVING\|ADDING' "$ML") repairs"
        sleep 5
    done
    touch "$W/stop"; wait $pids
    for k in 1 2 3 4; do
        check "$(grep -aq '^RESULT: PASS' "$W/load.$k" && echo ok)" "load $k: $(grep -a 'WRONG\|RESULT' "$W/load.$k" | head -3 | tr '\n' ' ')"
        echo "    load $k: $(grep -a '^RESULT' "$W/load.$k" | sed 's/^RESULT: //')"
    done

    #** Nothing has merged since the load stopped, so whatever the merges did under load is still there to find
    verify "after the load"
    #** Then everything again with the load stopped: every changelog's entries, stale ones included, and an entry for
    #** every object.  The DB has to stay the same, and nothing removed may come back
    cat $lists > "$W/cl.all"; listing >> "$W/cl.all"
    live_merge "$W/cl.all" "merging every entry again"
    echo "    merge of every entry again: $(wc -l < "$W/cl.all") entries, $(grep -ac 'REPAIRING\|REMOVING\|ADDING' "$ML") repairs"
    verify "after merging every entry again"
    check "$(kill -0 $SP 2>/dev/null && echo ok)" "the server isn't running any more"

    "$(dirname "$0")/fuse.sh" stop inode_live > "$W/fuse_stop.out" 2>&1 < /dev/null
    check "$(grep -q "^unmounted" "$W/fuse_stop.out" && ! grep -q "AddressSanitizer" "$W/fuse_stop.out" && echo ok)" "lio_fuse: $(head -2 "$W/fuse_stop.out" | tr '\n' ' ')"
    ht_lio lio_rm -rd 20 "@:$T" > /dev/null 2>&1
    [ -n "$bad" ] && printf "$bad" | head -${LINES_MAX:-10}
    if [ -z "$bad" ]; then
        rm -rf "${W:?}"; echo "RESULT inode live: PASS ($n checks)"
    else
        echo "RESULT inode live: FAIL ($(printf "$bad" | wc -l) of $n wrong).  The changelogs, mergelogs and load output are in $W"
    fi
}

escapes() {
    echo "=== paths, attribute names and attribute links that lead out"
    local m
    for m in plain tc; do "$HT_HOME/osl.sh" osesc $m 0 1; done
    PITER=1 NAME=osesc_piter "$HT_HOME/osl.sh" osesc plain 0 1
    "$HT_HOME/esc.sh" normal
}

attrs() {
    echo "=== storing attributes, and the names a remove reports"
    local m
    for m in plain tc; do NAME=osattr_$m "$HT_HOME/osl.sh" osattr $m 0 1 > "$HT_OUT/osattr_$m.out" 2>&1 & done
    SHARD=1 NAME=osattr_shard "$HT_HOME/osl.sh" osattr plain 0 1 > "$HT_OUT/osattr_shard.out" 2>&1 &
    wait
    cat "$HT_OUT/osattr_plain.out" "$HT_OUT/osattr_tc.out" "$HT_OUT/osattr_shard.out"
}

core() {
    echo "=== core object calls"
    local p o=$HT_OUT/core_os_test.out rc
    p=$(ht_prog core_os_test) || return
    fresh || { echo "core_os_test: couldn't make @:$D"; return; }
    ASAN_OPTIONS=$LEAKS timeout 300 "$p" -c "$HT_CFG" -log "$HT_OUT/core_os_test.log" "@:$D" > "$o" 2>&1; rc=$?
    echo "core_os_test: rc=$rc $(grep -a '^RESULT' "$o") $(problems "$o")"
    grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-200
    #** A glob that isn't valid should be an error and not a crash, and the next path still gets checked
    o=$HT_OUT/fsck_glob.out
    ht_lio lio_fsck -n "$D/x[" "$D" > "$o" 2>&1; rc=$?
    if [ $rc -eq 22 ] && grep -aq "ERROR: processing path" "$o" && grep -aq "Processed: 1" "$o"; then
        echo "lio_fsck with a bad glob: PASS"
    else
        echo "lio_fsck with a bad glob: FAIL rc=$rc $(ht_asan "$o")"
    fi
    #** lio_rmdir exit codes, like rmdir: removed 0, missing ENOENT, a file ENOTDIR, not empty EIO.  The regex mode
    #** reports success when its remove works
    local bad="" want got
    ht_lio lio_mkdir "@:$D/rd" > /dev/null 2>&1; ht_lio lio_mkdir "@:$D/rf" > /dev/null 2>&1; ht_lio lio_touch "@:$D/rf/g" "@:$D/rg" > /dev/null 2>&1
    for want in "rd 0" "rd 2" "rg 20" "rf 5"; do
        o=$HT_OUT/rmdir.out; ht_lio lio_rmdir "@:$D/${want% *}" < /dev/null > "$o" 2>&1; got=$?
        [ "$got" = "${want#* }" ] || bad="$bad ${want% *}: rc=$got wanted ${want#* };"
        [ -n "$(ht_asan "$o")" ] && bad="$bad ${want% *}: $(ht_asan "$o");"
    done
    ht_lio lio_rmdir -rp "@:/no_such_top_level_dir" < /dev/null > "$o" 2>&1; got=$?
    [ "$got" = 0 ] || bad="$bad regex mode: rc=$got;"
    grep -aq "Failed\|Missing" "$o" && bad="$bad regex mode: $(grep -a "Failed\|Missing" "$o" | head -1);"
    #** A regex path is matched a level at a time: rx[0-9] picks rx1 and rx2 but not ry or rx10.  A parent level can
    #** be a regex too, and one that ends in $ doesn't get another
    local names
    names() { ht_lio lio_ls "$1" "$2" < /dev/null 2>/dev/null | grep -o "/r[xy][^ /]*" | tr -d / | sort | tr '\n' ' '; }
    for want in rx1 rx2 ry rx10; do ht_lio lio_mkdir "@:$D/$want" > /dev/null 2>&1; done
    got=$(names -rp "@:$D/rx[0-9]")
    [ "$got" = "rx1 rx2 " ] || bad="$bad lio_ls -rp lists '$got';"
    got=$(names -rp "@:$(dirname "$D")/(os)_test_$HT_TAG\$/r.1.?")
    [ "$got" = "rx1 rx10 " ] || bad="$bad lio_ls -rp with a regex parent lists '$got';"
    ht_lio lio_rmdir -rp "@:$D/rx[0-9]" < /dev/null > "$o" 2>&1; got=$?
    [ "$got" = 0 ] && [ "$(names "@:$D/*")" = "rx10 ry " ] || bad="$bad lio_rmdir -rp: rc=$got left '$(names "@:$D/*")';"
    [ -n "$(ht_asan "$o")" ] && bad="$bad lio_rmdir -rp: $(ht_asan "$o");"
    #** A path or object regex or glob that isn't valid stops the tool with EINVAL.  Going on without it would pick
    #** everything, so lio_rm would remove every object
    for want in "lio_rm -gp @:$D -ro x[ -rd 1" "lio_rm -gp @:$D -go x[ -rd 1" "lio_rm -rp @:$D/r(x -rd 1" "lio_ls -rp @:$D/x["; do
        # shellcheck disable=SC2086
        ht_lio $want < /dev/null > "$o" 2>&1; got=$?
        [ "$got" = 22 ] || bad="$bad $want: rc=$got;"
        [ -n "$(ht_asan "$o")" ] && bad="$bad $want: $(ht_asan "$o");"
    done
    [ "$(names "@:$D/*")" = "rx10 ry " ] || bad="$bad a bad regex removed some: left '$(names "@:$D/*")';"
    echo "lio_rmdir exit codes: $([ -z "$bad" ] && echo PASS || echo "FAIL$bad")"
    ht_lio lio_rm -rd 5 "@:$D" > /dev/null 2>&1
}

pacl() {
    echo "=== path ACL rules"
    local p o=$HT_OUT/pacl_test.out
    p=$(ht_prog pacl_test) || return
    echo "pacl_test: $(timeout 600 "$p" > "$o" 2>&1; echo "rc=$? $(grep -a RESULT "$o") $(ht_asan "$o")")"
    grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-200
}

cache() {
    echo "=== attribute cache"
    local c
    for c in config update regex lock iter getleak mvattr longto openabort rmabort racelist alcycle cplink partial lcbig blockopen prefix; do
        "$HT_HOME/tc.sh" $c
    done
    "$HT_HOME/tc.sh" config ps0
    "$HT_HOME/tc.sh" config ps7
}

sections=("$@"); [ ${#sections[@]} -eq 0 ] && sections=(suites faults core inode inode_race create escapes attrs pacl cache inode_live)
t0=$SECONDS
for s in "${sections[@]}"; do
    declare -F "$s" > /dev/null || { echo "No section $s"; exit 1; }
    $s
done
[ -n "$HT_SERVER_LOG" ] && echo "server sanitizer errors: $(grep -c 'ERROR: AddressSanitizer' "$HT_SERVER_LOG")"
echo "run_os.sh done in $(( (SECONDS-t0)/60 )) minutes"
