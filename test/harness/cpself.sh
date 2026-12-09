#!/bin/bash
#** Copies a file onto itself with lio_cp: by the same name, through a hard link, through a symlink, and to another
#** name as a control.  The file has to survive.
#** usage: cpself.sh [normal|encrypted]      Default: normal
. "$(dirname "$0")/env.sh"

D=@:$(ht_area "${1:-normal}")/cpself_$HT_TAG; L=$HT_WORK/cpself; mkdir -p "$L"
for sz in 5000 3000000; do
    head -c $sz /dev/urandom > "$L/src"
    for how in name hardlink symlink "other name"; do
        ht_lio lio_rm "$D.a" "$D.b" > /dev/null 2>&1; ht_lio lio_cp "$L/src" "$D.a" > /dev/null 2>&1; d=$D.b
        case "$how" in
            name) d=$D.a;;
            hardlink) ht_lio lio_ln "$D.a" "$D.b" > /dev/null 2>&1;;
            symlink) ht_lio lio_ln -s "$D.a" "$D.b" > /dev/null 2>&1;;
        esac
        m=$(timeout 60 "$HT_LIO_BIN/lio_cp" -c "$HT_CFG" -log "$HT_OUT/lio_tools.log" "$D.a" "$d" 2>&1 | grep -aE "ERROR|Sanitizer" | cut -c1-70 | head -1)
        rm -f "$L/out" "$L/out2"; ht_lio lio_cp "$D.a" "$L/out" > /dev/null 2>&1; ht_lio lio_cp "$d" "$L/out2" > /dev/null 2>&1
        cmp -s "$L/src" "$L/out" && cmp -s "$L/src" "$L/out2" && r=ok || r="DESTROYED ($(stat -c %s "$L/out" 2>/dev/null || echo 0) bytes left)"
        echo "lio_cp $sz bytes onto itself by $how: $r   [$m]"
    done
done
ht_lio lio_rm "$D.a" "$D.b" > /dev/null 2>&1; rm -rf "${L:?}"
