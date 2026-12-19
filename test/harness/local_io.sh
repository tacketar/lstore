#!/bin/bash
#** Copies local files with lio_get --local and lio_put --local, with direct I/O, with it turned off by both spellings
#** of the option, and to a FIFO whose reader reads a little at a time.  The copies have to match, and one that fails has
#** to exit with an error.  run_io.sh's open section runs it.
#** usage: local_io.sh [dir]      The files go in a directory it makes in dir (default ${TMPDIR:-/tmp}) and removes.  Use
#**   one that fails misaligned direct I/O, like ext4.  ZFS allows it, so it can't show a copy that needed the option.
. "$(dirname "$0")/env.sh"

W=$(mktemp -d "${1:-${TMPDIR:-/tmp}}/local_io_$HT_TAG.XXXXXX") || exit 1
trap 'rm -rf "${W:?}"' EXIT
cd "$W" || exit 1     #** An option lio_put doesn't know is taken as the destination's name
L=$HT_OUT/local_io.out; : > "$L"
n=0; bad=0
get() { timeout 60 "$HT_LIO_BIN/lio_get" -c "$HT_CFG" --local "$@" 2>> "$L" < /dev/null; }
put() { timeout 60 "$HT_LIO_BIN/lio_put" -c "$HT_CFG" --local "$@" >> "$L" 2>&1; }
wrong() { bad=$((bad+1)); echo "  WRONG  $*"; }

#** same what rc file expected - The copy has to have worked and match
same() { n=$((n+1)); { [ "$2" = 0 ] && cmp -s "$3" "$4"; } || wrong "$1: rc=$2 size=$(stat -c %s "$3" 2>/dev/null) of $(stat -c %s "$4")"; }
#** fails what rc - The copy has to have failed on its own
fails() { n=$((n+1)); { [ "$2" != 0 ] && [ "$2" -lt 124 ]; } || wrong "$1: rc=$2, it should've failed"; }

head -c 1000003 /dev/urandom > "$W/src"; head -c 5000 "$W/src" | tail -c +102 | head -c 3000 > "$W/part"
for o in "" --no-direct-io --no-direct_io; do
    get $o "$W/src" > "$W/out"; same "lio_get $o" $? "$W/out" "$W/src"
    get $o -o 101 3000 "$W/src" > "$W/out"; same "lio_get $o -o 101 3000" $? "$W/out" "$W/part"
    rm -f "$W/dst"; put $o "$W/dst" < "$W/src"; same "lio_put $o" $? "$W/dst" "$W/src"

    get $o "$W" > "$W/out"; fails "lio_get $o of a directory" $?
    get $o "$W" "$W/src" > "$W/out"; fails "lio_get $o of a directory then a file" $?
    put $o /dev/full < "$W/src"; fails "lio_put $o to /dev/full" $?
done

#** Both ends have a time limit so one that fails can't leave the other waiting
mkfifo "$W/fifo"
timeout 60 dd if="$W/fifo" of="$W/out" bs=1000 2>> "$L" & r=$!
put "$W/fifo" < "$W/src"; rc=$?
wait $r; same "lio_put to a FIFO with 1000 byte reads" $rc "$W/out" "$W/src"

e=$(ht_asan "$L"); [ -n "$e" ] && wrong "$e"
echo "RESULT lio_get and lio_put of local files: $([ $bad = 0 ] && echo PASS || echo FAIL) ($bad wrong of $n)"
[ $bad = 0 ]
