#!/bin/bash
#** Copying attributes between two open files (oscopy).
#** usage: oscopy.sh local                 In-process against a fresh local object service in $HT_WORK/osl, so the
#**                                        server's object service code runs in this process.  No server is needed.
#**        oscopy.sh normal|encrypted      Through the server, in that test area
#** LIB=name tests a saved liblio.  A copy that doesn't come back within 60s prints HUNG and exits with 3.
. "$(dirname "$0")/env.sh"

P=$(ht_prog oscopy) || exit 1
export ASAN_OPTIONS=detect_leaks=0
if [ "$1" = local ]; then
    W=$HT_WORK/osl; B=$W/base_oscopy; o=$W/oscopy.out; mkdir -p "$W"
    rm -rf "${B:?}"; mkdir -p "$B/file" "$B/hardlink"
    sed -e "s#@RID@#$HT_HOME/osl/rid.cfg#" -e "s#@BASE@#$B#" -e "s#@PACL@#$HT_HOME/osl/pacl.cfg#" -e "s#@AUTHZ@#osaz_pacl#" "$HT_HOME/osl/src.cfg" > "$W/oscopy.cfg"
    timeout 300 "$P" -c "$W/oscopy.cfg" -log "$W/oscopy.log" /oscopy > "$o" 2>&1; rc=$?
    rm -rf "${B:?}"
else
    d=$(ht_area "$1") || exit 1; o=$HT_OUT/oscopy.out
    timeout 300 "$P" -c "$HT_CFG" -log "$HT_OUT/oscopy.log" "$d/oscopy_$HT_TAG" > "$o" 2>&1; rc=$?
fi
echo "[${LIB:-build}] oscopy $1 rc=$rc $(grep -aE 'RESULT' "$o") $(ht_asan "$o")"
grep -aE 'WRONG|HUNG|can.t' "$o" | head -${LINES_MAX:-8} | cut -c1-200
