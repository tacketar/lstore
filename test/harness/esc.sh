#!/bin/bash
#** Paths that lead out of the server's namespace, through the server, with and without the attribute cache (see README).
#** usage: esc.sh [normal|encrypted]   (default normal)
#**   Makes <area>/esc_<tag>, a symlink with one more .. than the area is deep, so it leads to the server's base_path.
#**   Looking up paths through it or above the root has to fail every way, and ones that come back in have to work.
#**   The link can't be listed or removed by name, so clean.sh can't find it.  esc.sh removes it before it starts, so
#**   rerun it if a run was interrupted.  It only looks things up, so it's safe against any server.
. "$(dirname "$0")/env.sh"

P=$(ht_prog esc) || exit 1
A=$(ht_area "${1:-normal}"); O=$HT_OUT/esc_${1:-normal}
TC="--ini-hint-replace lio/os=os_timecache --ini-hint-add os_timecache/type=os_timecache --ini-hint-add os_timecache/os_child=os_remote_client --ini-hint-add os_timecache/entry_timeout=60 --ini-hint-add os_timecache/cleanup_interval=120"
esc() { local o=$1; shift; timeout 300 "$P" -c "$HT_CFG" -log "$HT_OUT/esc.log" "$@" > "$o" 2>&1 < /dev/null; }
line() { echo "[${LIB:-build}] esc ${1:-normal} $2 rc=$3 $(grep -aE 'RESULT' "$4" | cut -c1-100) $(ht_asan "$4")"; grep -a WRONG "$4" | head -${LINES_MAX:-2} | cut -c1-200; }

esc "$O.rm0" rm "$A" "$HT_TAG"     #** What an interrupted run left
esc "$O.mk" mk "$A" "$HT_TAG"
esc "$O.out" chk "$A" "$HT_TAG"; line "$1" chk $? "$O.out"
# shellcheck disable=SC2086
esc "$O.tc" $TC chk "$A" "$HT_TAG"; line "$1" "chk with the attribute cache" $? "$O.tc"
grep -q '^object service os_timecache$' "$O.tc" || echo "  WRONG: the attribute cache wasn't in use: $(grep -a '^object service' "$O.tc")"
esc "$O.rm" rm "$A" "$HT_TAG"; line "$1" rm $? "$O.rm"
