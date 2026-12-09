#!/bin/bash
#** The rename, hard link and symlinked directory tests on FUSE, on the high-level and then the low-level API.
#** prn, pdir, phl and wcr from posix/, and sdw_test through symlinked directories, all in <normal area>/fusetests_<tag>
#** usage: fuse_tests.sh [high|low ...]      FUSE_HINTS applies to the mounts
. "$(dirname "$0")/env.sh"

P=$(ht_prog sdw_test) || exit 1
apis=("$@"); [ ${#apis[@]} -eq 0 ] && apis=(high low)
for api in "${apis[@]}"; do
    "$HT_HOME/fuse.sh" start "$api" tests > /dev/null || { echo "$api: mount failed"; exit 1; }
    export HT_MNT=$(ht_mnt tests); T=$HT_MNT$HT_NORMAL/fusetests_$HT_TAG; rm -rf "${T:?}"; mkdir -p "$T/p"
    for x in prn pdir phl wcr; do
        mkdir -p "$T/p/$x"; echo "$api $x: $(timeout 900 python3 -I "$HT_HOME/posix/$x.py" "$T/p/$x" 20 2>&1 | tee "$HT_OUT/fusetests_${api}_$x.out" | tail -1 | cut -c1-120)"
    done
    W=$T/sdw; mkdir -p "$W/p/d"; ln -s p "$W/pl"; ln -s p/d "$W/dl"; ln -s dl "$W/ll"
    echo "$api symlinked directories: $(timeout 600 "$P" "$W" 2>&1 | tee "$HT_OUT/fusetests_${api}_sdw.out" | tail -1 | cut -c1-120)"
    grep WRONG "$HT_OUT/fusetests_${api}_sdw.out" | sed -E 's/size.*: /: /' | sort | uniq -c | sort -rn | head -4
    rm -rf "${T:?}"; [ -e "$T" ] && echo "  couldn't remove $T"
    "$HT_HOME/fuse.sh" stop tests | grep -v unmounted
done
exit 0
