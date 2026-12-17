#!/bin/bash
#** End to end checks of LUN segments with and without encryption at rest.  crypt_unit tests the encryption code on its
#** own.  In each area this puts a file big enough to go to the segment, with a part stripe at the end, reads it back
#** and runs lio_inspect's check modes on it.  The quick check has to pass, and the scan, which reads 4 bytes of each
#** chunk, and the full check, which reads whole stripes, have to find no bad stripes.
#** In the encrypted area 2 more files are made with lio_touch -ex from the directory's exnode: one with the devices
#** rotating 1 place each stripe (n_shift=1), and one with no n_shift line, which has to be saved as n_shift=0.  Each
#** is put, read back and checked the same way.  Only lio_inspect's check modes are used, never the repair modes.
#** usage: crypt_test.sh        CRYPT_SIZE sets the file size (default 3158029) and CRYPT_TMO each tool's timeout
#**   (default 120).  The output is in $HT_OUT/crypt_test.out
. "$(dirname "$0")/env.sh"

W=$HT_WORK/crypt_test; O=$HT_OUT/crypt_test.out
SIZE=${CRYPT_SIZE:-3158029}; T=${CRYPT_TMO:-120}
rm -rf "${W:?}"; mkdir -p "$W"; : > "$O"
bad=0; n=0

wrong() { bad=$((bad+1)); echo "  WRONG  $*"; }
t() { local x=$1; shift; timeout $T "$HT_LIO_BIN/$x" -c "$HT_CFG" -log "$HT_OUT/lio_tools.log" "$@"; }

#** nshift file - The n_shift in the file's exnode, or "none".  The exnode holds the file's keys, so it's only grepped
nshift() { local v=$(t lio_getattr -al system.exnode "$1" 2>> "$O" | sed -n 's/^n_shift *= *//p' | head -1); echo "${v:-none}"; }

#** check file - Puts the source in the file, reads it back and runs the check modes
check() {
    local f=$1 e s m
    n=$((n+1)); t lio_put "$f" < "$W/src" >> "$O" 2>&1; e=$?
    [ $e -eq 0 ] || { wrong "$f: lio_put rc=$e"; return; }
    n=$((n+1)); s=$( { t lio_get "$f" 2>> "$O"; echo $? > "$W/get.rc"; } | md5sum | cut -d' ' -f1); e=$(cat "$W/get.rc")
    [ "$e" = 0 ] && [ "$s" = "$SUM" ] || wrong "$f: lio_get rc=$e, $([ "$s" = "$SUM" ] && echo "the data's right" || echo "it didn't read back what was put")"
    for m in inspect_quick_check inspect_scan_check inspect_full_check; do
        n=$((n+1)); t lio_inspect -i 1 -o $m "$f" > "$W/insp.out" 2>&1; e=$?; cat "$W/insp.out" >> "$O"
        s=$(grep -ao 'bad stripe count: [0-9]*' "$W/insp.out" | tail -1 | sed 's/.*: //')
        if [ $e -ne 0 ]; then
            wrong "$f: $m rc=$e${s:+, $s bad stripes}"
        elif [ $m != inspect_quick_check ] && [ "$s" != 0 ]; then
            wrong "$f: $m found ${s:-no count of} bad stripes"
        fi
    done
}

#** from_dir file how - Makes the file from the encrypted directory's exnode with n_shift set to how (or removed for none)
from_dir() {
    local f=$1 how=$2 e
    if [ "$how" = none ]; then sed '/^n_shift *=/d' "$W/dir.ex3" > "$W/file.ex3"; else sed "s/^n_shift *=.*/n_shift=$how/" "$W/dir.ex3" > "$W/file.ex3"; fi
    n=$((n+1)); t lio_touch -ex "$W/file.ex3" "$f" >> "$O" 2>&1; e=$?; rm -f "${W:?}/file.ex3"
    [ $e -eq 0 ] || { wrong "$f: lio_touch -ex rc=$e"; return 1; }
}

head -c $SIZE /dev/urandom > "$W/src"; SUM=$(md5sum < "$W/src" | cut -d' ' -f1)
E=@:$HT_ENCRYPTED/crypt_test_$HT_TAG
FILES="@:$HT_NORMAL/crypt_test_$HT_TAG.normal $E.encrypted $E.nshift1 $E.nonshift"
t lio_rm $FILES > /dev/null 2>&1

echo "normal and encrypted areas, $SIZE bytes"
check @:$HT_NORMAL/crypt_test_$HT_TAG.normal
check $E.encrypted

echo "encrypted files made from the directory's exnode"
t lio_getattr -t 2 -new_obj '%.0s' -end_obj '' -attr_fmt '%.0s%s' -al system.exnode "@:$HT_ENCRYPTED" > "$W/dir.ex3" 2>> "$O"
n=$((n+1))
if ! grep -qE '^type *= *lun' "$W/dir.ex3" || ! grep -qE '^crypt_enabled *= *1' "$W/dir.ex3" || ! grep -qE '^n_shift *=' "$W/dir.ex3"; then
    wrong "the exnode of $HT_ENCRYPTED isn't an encrypted LUN with an n_shift line, so these were skipped"
else
    if from_dir $E.nshift1 1; then
        n=$((n+1)); v=$(nshift $E.nshift1); [ "$v" = 1 ] || wrong "$E.nshift1 was made with n_shift=$v, not 1"
        check $E.nshift1
        n=$((n+1)); v=$(nshift $E.nshift1); [ "$v" = 1 ] || wrong "$E.nshift1 has n_shift=$v after it was written, not 1"
    fi
    if from_dir $E.nonshift none; then
        n=$((n+1)); v=$(nshift $E.nonshift); [ "$v" = 0 ] || wrong "$E.nonshift, from an exnode with no n_shift, was saved with n_shift=$v, not 0"
        check $E.nonshift
    fi
fi

t lio_rm $FILES > /dev/null 2>&1
rm -rf "${W:?}"
echo "RESULT crypt: $([ $bad -eq 0 ] && echo PASS || echo FAIL) ($bad wrong of $n)"
[ $bad -eq 0 ]
