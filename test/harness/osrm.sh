#!/bin/bash
#** Removing symlinks under path ACLs (osrm), against a fresh local object service in $HT_WORK/osl, so the server's
#** object service code runs in this process.  No LStore server is needed.  The objects are made with osl/pacl.cfg,
#** which lets you write everywhere, and the removes are tried with osl/pacl_rw.cfg, where /r is read only.
#** usage: osrm.sh      LIB=name tests a saved liblio.  The output is in $HT_WORK/osl/osrm.out
. "$(dirname "$0")/env.sh"

P=$(ht_prog osrm) || exit 1
W=$HT_WORK/osl; B=$W/base_osrm; o=$W/osrm.out; mkdir -p "$W"
rm -rf "${B:?}"; mkdir -p "$B/file" "$B/hardlink"
cfg() { sed -e "s#@RID@#$HT_HOME/osl/rid.cfg#" -e "s#@BASE@#$B#" -e "s#@PACL@#$HT_HOME/osl/$1#" -e "s#@AUTHZ@#osaz_pacl#" "$HT_HOME/osl/src.cfg" > "$W/$2"; }
cfg pacl.cfg osrm_setup.cfg; cfg pacl_rw.cfg osrm.cfg
export ASAN_OPTIONS=detect_leaks=0
if timeout 60 "$P" -c "$W/osrm_setup.cfg" -log "$W/osrm.log" setup > "$o" 2>&1; then
    timeout 60 "$P" -c "$W/osrm.cfg" -log "$W/osrm.log" check >> "$o" 2>&1; rc=$?
else
    rc=$?; echo "setup failed"
fi
echo "[${LIB:-build}] osrm rc=$rc $(grep -aE 'RESULT' "$o") $(ht_asan "$o")"
grep -aE 'WRONG|can.t' "$o" | head -${LINES_MAX:-8} | cut -c1-200
rm -rf "${B:?}"
