#!/bin/bash
#** End to end checks of LUN segments with and without encryption at rest.  crypt_unit tests the encryption code on its
#** own.  In each area this puts a file big enough to go to the segment, with a part stripe at the end, reads it back
#** and runs lio_inspect's check modes on it.  The quick check has to pass, and the scan, which reads 4 bytes of each
#** chunk, and the full check, which reads whole stripes, have to find no bad stripes.
#** In the encrypted area 2 more files are made with lio_touch -ex from the directory's exnode: one with the devices
#** rotating 1 place each stripe (n_shift=1), and one with no n_shift line, which has to be saved as n_shift=0.  Each
#** is put, read back and checked the same way.  Only lio_inspect's check modes are used, never the repair modes.
#** Last, in each area, a sparse file is read with one device's reads failing: its read cap is mangled in the file's
#** exnode.  The ranges of the hole each read covers have to come back as 0's.
#** usage: crypt_test.sh        CRYPT_SIZE sets the file size (default 3158029), CRYPT_TMO each tool's timeout
#**   (default 120) and CRYPT_BADDEV the device whose reads fail (default 2).  The output is in $HT_OUT/crypt_test.out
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

#** failing_dev file - Puts data after a hole of HOLE_OFF bytes that's never written, then mangles device BADDEV's read
#** cap in the file's exnode so that device's reads fail.  With a device down, a failed read's part of the caller's
#** buffer has to be blanked, so the stripes never written are 0's for jerasure and its parity check.  A library that
#** blanks only its own copy of an encrypted device's data fails the reads of the start of the hole.  Each read here
#** covers the start of the hole, where each device's last chunk is in a stripe that was never written, or all of the
#** file.  Each has to give back 0's, then the data, and its log has to show a device read that failed and was
#** retried (at -d 1), so the mangled cap was used.  The exnodes hold the file's caps and keys, and the logs may, so the exnodes
#** are made mode 600, and none of them is printed.  They're removed after.
failing_dev() {
    local f=$1 e s want len what nf
    n=$((n+1)); t lio_put -o $HOLE_OFF $HOLE_LEN "$f" < "$W/hole_data" >> "$O" 2>&1; e=$?
    [ $e -eq 0 ] || { wrong "$f: lio_put -o $HOLE_OFF rc=$e"; return; }
    n=$((n+1))
    if ! ( umask 077; t lio_getattr -new_obj '%.0s' -end_obj '' -attr_fmt '%.0s%s' -al system.exnode "$f" > "$W/hole.ex3" 2>> "$O" &&
           python3 - "$W/hole.ex3" "$W/hole_bad.ex3" "$BADDEV" 2>> "$O" <<'PY'
import re, sys
src, dst, dev = sys.argv[1], sys.argv[2], int(sys.argv[3])
t = open(src).read()
m = re.search(r'^row *= *(.*)$', t, re.M)
if not m: sys.exit("no LUN row in the exnode")
row = m.group(1).split(':')                 #** off:end:size, then a block ID and offset for each device
if len(row) < 5 + 2*dev: sys.exit("the LUN row has no device %d" % dev)
sec = re.search(r'^\[block-%s\]\n(.*?)(?=^\[|\Z)' % re.escape(row[3 + 2*dev]), t, re.M | re.S)
if not sec: sys.exit("no block section for device %d" % dev)
body = sec.group(1)
c = re.search(r'^(read_cap *= *.*/)([0-9])([0-9]+/READ) *$', body, re.M)
if not c: sys.exit("device %d's read cap doesn't end in a key of digits and /READ" % dev)
body = body[:c.start()] + c.group(1) + ('1' if c.group(2) != '1' else '2') + c.group(3) + body[c.end():]
open(dst, 'w').write(t[:sec.start(1)] + body + t[sec.end(1):])
PY
         ); then
        wrong "$f: couldn't mangle device $BADDEV's read cap, so the reads with it failing were skipped"
        rm -f "${W:?}/hole.ex3" "${W:?}/hole_bad.ex3"; return
    fi
    n=$((n+1)); t lio_setattr -af system.exnode="$W/hole_bad.ex3" "$f" >> "$O" 2>&1; e=$?
    if [ $e -ne 0 ]; then
        wrong "$f: setting the exnode with device $BADDEV's read cap mangled rc=$e"
    else
        for len in 98304 1048576 4194304 all; do
            if [ $len = all ]; then what="all of it"; want=$HOLE_SUM; else what="the 1st $len bytes"; want=$(head -c $len /dev/zero | md5sum | cut -d' ' -f1); fi
            rm -f "$W/hole.log"
            n=$((n+1)); s=$( { t lio_get -d 1 -log "$W/hole.log" $([ $len = all ] || echo "-o 0 $len") "$f" 2>> "$O"; echo $? > "$W/get.rc"; } | md5sum | cut -d' ' -f1); e=$(cat "$W/get.rc")
            [ "$e" = 0 ] && [ "$s" = "$want" ] || wrong "$f with device $BADDEV's reads failing: lio_get of $what rc=$e, $([ "$s" = "$want" ] && echo "the data's right" || echo "it isn't 0's then the data")"
            n=$((n+1)); nf=$(grep -ac 'RETRY sid=' "$W/hole.log" 2> /dev/null); nf=${nf:-0}
            [ "$nf" -gt 0 ] || wrong "$f: the log of the read of $what shows no device read that failed, so device $BADDEV's mangled read cap wasn't used"
        done
        rm -f "$W/hole.log"
    fi
    t lio_setattr -af system.exnode="$W/hole.ex3" "$f" >> "$O" 2>&1  #** The file's own exnode back
    rm -f "${W:?}/hole.ex3" "${W:?}/hole_bad.ex3"
}

head -c $SIZE /dev/urandom > "$W/src"; SUM=$(md5sum < "$W/src" | cut -d' ' -f1)
E=@:$HT_ENCRYPTED/crypt_test_$HT_TAG
FILES="@:$HT_NORMAL/crypt_test_$HT_TAG.normal $E.encrypted $E.nshift1 $E.nonshift @:$HT_NORMAL/crypt_test_$HT_TAG.hole $E.hole"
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

BADDEV=${CRYPT_BADDEV:-2}; HOLE_OFF=8388608; HOLE_LEN=102400
head -c $HOLE_LEN /dev/urandom > "$W/hole_data"; HOLE_SUM=$( { head -c $HOLE_OFF /dev/zero; cat "$W/hole_data"; } | md5sum | cut -d' ' -f1)
echo "a sparse file read with device $BADDEV's reads failing, in both areas"
failing_dev @:$HT_NORMAL/crypt_test_$HT_TAG.hole
failing_dev $E.hole

t lio_rm $FILES > /dev/null 2>&1
rm -rf "${W:?}"
echo "RESULT crypt: $([ $bad -eq 0 ] && echo PASS || echo FAIL) ($bad wrong of $n)"
[ $bad -eq 0 ]
