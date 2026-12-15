#!/bin/bash
#** Puts part of a local file into an LStore file with lio_put, which uses lio_cp_local2lio, and checks what the file
#** ends up holding.  Each case fills the destination, puts a range of the local file into it, read from the file or a
#** pipe, with or without truncating, and compares the result with what's expected.  The cases cover a range whose
#** length is smaller than its offset, truncating a destination whose data is in the metadata or in the segment, a pipe
#** put at the metadata limit, a stdin positioned past its end, and puts with no data at an offset past the metadata
#** limit, with and without truncating.
#** usage: put_test.sh [normal|encrypted] [LIO options]      The metadata limit is set to PUT_MD_MAX (1 MiB) for every case
#**   but the ones that turn it off.  The output is in $HT_OUT/put_test.out
. "$(dirname "$0")/env.sh"

A=$(ht_area "${1:-normal}"); shift
D=@:$A/put_test_$HT_TAG.dat; W=$HT_WORK/put_test; M=${PUT_MD_MAX:-1048576}
rm -rf "${W:?}"; mkdir -p "$W"
O=$HT_OUT/put_test.out; : > "$O"

#** pat file size seed - Makes a file of bytes that don't repeat on any short cycle, so data in the wrong place shows up
pat() { python3 -c "import sys; n=int(sys.argv[2]); s=int(sys.argv[3]); open(sys.argv[1],'wb').write(bytes((i*s+i//251+s) % 256 for i in range(n)))" "$@"; }
pat "$W/src_tiny" 100 5; : > "$W/src_empty"; pat "$W/src_small" 3000 7; pat "$W/src_big" 3000000 11; pat "$W/fill_small" 2000 13; pat "$W/fill_big" 3000000 17

#** expect fill src offset len truncate past out - What the destination should hold after the put
expect() {
    python3 - "$@" <<'EOF'
import sys
fill, src, off, ln, trunc, past, out = sys.argv[1:]
buf = bytearray(open(fill,'rb').read()) if fill != "-" else bytearray()
data = b"" if past == "1" else open(src,'rb').read()
off = int(off); ln = int(ln)
if ln != -1: data = data[:ln]
end = off + len(data)
if len(buf) < end: buf.extend(bytes(end - len(buf)))
buf[off:end] = data
if trunc == "1": buf = buf[:end]
open(out,'wb').write(buf)
EOF
}

#** put how dest_args... - Runs lio_put with stdin from the file, a pipe, or the file positioned past its end
put() {
    local how=$1 src=$2; shift 2
    case $how in
        file) timeout 120 "$HT_LIO_BIN/lio_put" "$@" < "$src";;
        pipe) cat "$src" | timeout 120 "$HT_LIO_BIN/lio_put" "$@";;
        past) python3 -c "import os,sys; fd=os.open(sys.argv[1], os.O_RDONLY); os.lseek(fd, os.path.getsize(sys.argv[1])+1000, 0); os.dup2(fd, 0); os.execv(sys.argv[2], sys.argv[2:])" "$src" "$HT_LIO_BIN/lio_put" "$@";;
    esac
}

n=0; bad=0
while read -r name fill src how off len trunc md; do
    [ -z "$name" ] || [ "${name:0:1}" = "#" ] && continue
    n=$((n+1))
    [ "$md" = "-" ] && md=$M; [ "$off" = MAX ] && off=$M
    C=$W/case.out; : > "$C"
    lopt=(-c "$HT_CFG" -log "$HT_OUT/put_test.log" --ini-hint-replace "lio/small_files_in_metadata_max_size=$md" "$@")
    ht_lio lio_rm "$D" > /dev/null 2>&1
    if [ "$fill" = "-" ]; then
        "$HT_LIO_BIN/lio_touch" "${lopt[@]}" "$D" >> "$C" 2>&1
    else
        "$HT_LIO_BIN/lio_put" "${lopt[@]}" "$D" < "$W/$fill" >> "$C" 2>&1
    fi
    tflag=(); [ "$trunc" = 0 ] && tflag=(--no-truncate)
    oflag=(); [ "$off" != 0 ] || [ "$len" != -1 ] && oflag=(-o "$off" "$len")
    echo "== $name: lio_put ${oflag[*]} ${tflag[*]} md_max=$md from $how $src into $fill" >> "$C"
    put "$how" "$W/$src" "${lopt[@]}" "${oflag[@]}" "${tflag[@]}" "$D" >> "$C" 2>&1; rc=$?
    [ "$fill" = "-" ] && f=- || f=$W/$fill
    p=0; [ "$how" = past ] && p=1
    expect "$f" "$W/$src" "$off" "$len" "$((trunc == 1))" "$p" "$W/want"
    rm -f "$W/got"; "$HT_LIO_BIN/lio_get" "${lopt[@]}" "$D" > "$W/got" 2>> "$C"
    gsize=$(stat -c %s "$W/got"); wsize=$(stat -c %s "$W/want")
    [ "$gsize" = 0 ] && tier=- || tier=$("$HT_LIO_BIN/lio_getattr" "${lopt[@]}" -al system.exnode.data -vmax 4 "$D" 2>/dev/null | grep -q 'data=(null)' && echo seg || echo md)
    msg=ok
    if [ $rc -ne 0 ]; then msg="WRONG lio_put rc=$rc"
    elif [ "$gsize" != "$wsize" ]; then msg="WRONG size"
    elif ! cmp -s "$W/got" "$W/want"; then msg="WRONG data, first difference at $(cmp "$W/got" "$W/want" 2>&1 | sed -n 's/.*byte \([0-9]*\).*/\1/p')"
    fi
    [ "$msg" = ok ] || bad=$((bad+1))
    a=$(ht_asan "$C"); [ -n "$a" ] && { msg="$msg ASAN: $a"; [ "${msg:0:2}" = ok ] && bad=$((bad+1)); }
    cat "$C" >> "$O"
    printf "  %-17s %-5s off=%-8s len=%-7s trunc=%s fill=%-11s src=%-9s | size=%-8s want=%-8s tier=%-3s %s\n" "$name" "$how" "$off" "$len" "$trunc" "$fill" "$src" "$gsize" "$wsize" "$tier" "$msg"
done <<'CASES'
#name            fill        src       how   off      len     trunc md_max
len_below_offset fill_small  src_big   file  1500     100     0     -
len_above_offset fill_small  src_big   file  500      1000    0     -
range_into_new   -           src_small file  100      2000    0     -
trunc_md         fill_small  src_tiny  file  0        -1      1     -
trunc_md_len     fill_small  src_small file  0        100     1     -
trunc_md_offset  fill_small  src_tiny  file  50       -1      1     -
trunc_md_range   fill_small  src_big   file  100      300     1     -
no_trunc_md      fill_small  src_small file  0        100     0     -
trunc_seg_to_md  fill_big    src_small file  0        -1      1     -
no_trunc_seg     fill_big    src_small file  1000     -1      0     -
trunc_big        fill_big    src_big   file  0        2000000 1     -
pipe_trunc_md    fill_small  src_tiny  pipe  0        -1      1     -
pipe_no_trunc_md fill_small  src_small pipe  500     -1      0     -
pipe_at_md_max   -           src_small pipe  MAX      -1      1     -
pipe_trunc_big   fill_big    src_big   pipe  0        -1      1     -
pipe_trunc_no_md fill_big    src_small pipe  0        -1      1     0
pipe_empty_trunc fill_small  src_empty pipe  0        -1      1     -
past_end_trunc   fill_small  src_small past  100      -1      1     -
empty_past_md    fill_big    src_empty file  2000000  -1      1     -
empty_past_md_nt fill_big    src_empty file  2000000  -1      0     -
zero_len_past_md fill_big    src_big   file  1572864  0       1     -
zero_len_nt      fill_big    src_big   file  1572864  0       0     -
pipe_empty_past  fill_big    src_empty pipe  2000000  -1      1     -
past_end_past_md fill_big    src_small past  2000000  -1      1     -
empty_into_new   -           src_empty pipe  2000000  -1      1     -
CASES
ht_lio lio_rm "$D" > /dev/null 2>&1
rm -rf "${W:?}"
echo "RESULT put: $([ $bad -eq 0 ] && echo PASS || echo FAIL) ($bad wrong of $n)"
