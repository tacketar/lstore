#!/bin/bash
#** Runs osl or lkw against a fresh local object service in $HT_WORK/osl, so the server's object service code runs in
#** this process.  No LStore server is needed.  Everything is remade each time and removed afterwards.
#** usage: osl.sh osl MODE SECS THREADS [rename delay in us, -1 for no renames]
#**        osl.sh lkw MODE SECS THREADS
#**        osl.sh osacl visible 0 1          Path ACLs for an account that can only read or see an object (see README)
#**        osl.sh osesc plain|tc 0 1         Paths, attribute names and links that lead out, and the path ACLs of what
#**                                          links lead to, plain or through the attribute cache (see README)
#**        osl.sh osattr plain|tc 0 1        Storing attributes, os.append, and the names a remove reports (see README)
#** SHARD=1 keeps the directories' attributes on shards.  PITER=1 turns on the parallel listings (piter_enable).
#** AZ=pacl|fake picks the authorization (default pacl).  NAME=x lets several run at once.  LIB=name tests a saved liblio.
#** LINES_MAX=n limits the WRONG lines shown.  The output is in $HT_WORK/osl/<name>.out
. "$(dirname "$0")/env.sh"

[ $# -ge 4 ] || { echo "usage: osl.sh osl|lkw|osacl|osesc|osattr MODE SECS THREADS [rename delay]"; exit 1; }
P=$(ht_prog "$1") || exit 1; shift
N=${NAME:-osl}; W=$HT_WORK/osl; B=$W/base_$N; mkdir -p "$W"
rm -rf "${B:?}"; mkdir -p "$B/file" "$B/hardlink"
sed -e "s#@RID@#$HT_HOME/osl/rid.cfg#" -e "s#@BASE@#$B#" -e "s#@PACL@#$HT_HOME/osl/pacl.cfg#" -e "s#@AUTHZ@#osaz_${AZ:-pacl}#" "$HT_HOME/osl/src.cfg" > "$W/$N.cfg"
if [ "$PITER" = 1 ]; then
    sed -i "s#^base_path *=.*#&\npiter_enable = 1#" "$W/$N.cfg"
    grep -q "^piter_enable = 1" "$W/$N.cfg" || { echo "couldn't turn on the parallel listings in $W/$N.cfg"; exit 1; }
fi
if [ "$SHARD" = 1 ]; then
    mkdir -p "$B/shard"
    sed -i "s#^base_path *=.*#&\nshard_enable = 1\nshard_splits = 4\nshard_prefix = $B/shard#" "$W/$N.cfg"
    grep -q "^shard_enable" "$W/$N.cfg" || { echo "couldn't turn on the shards in $W/$N.cfg"; exit 1; }
fi
#** Without use_sigaltstack=0 ASan aborts falsely when the parallel listing threads exit (apr_thread_exit)
AO=detect_leaks=0:abort_on_error=0; [ "$PITER" = 1 ] && AO=$AO:use_sigaltstack=0
ASAN_OPTIONS=$AO timeout $(($2 + 120)) "$P" -c "$W/$N.cfg" -log "$W/$N.log" "$@" > "$W/$N.out" 2>&1; rc=$?
echo "[${LIB:-build}] $(basename "$P")$([ "$SHARD" = 1 ] && echo " shards")$([ "$PITER" = 1 ] && echo " parallel listings") $* rc=$rc $(grep -aE 'RESULT' "$W/$N.out" | cut -c1-200) $(ht_asan "$W/$N.out") $(grep -aE '^ +#[0-9]+ .*src/lio' "$W/$N.out" | head -1 | sed "s/.* in //; s#$HT_ROOT/src/##")"
grep -a WRONG "$W/$N.out" | head -${LINES_MAX:-2} | cut -c1-200
rm -rf "${B:?}"
