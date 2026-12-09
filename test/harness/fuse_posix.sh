#!/bin/bash
#** Runs one of the POSIX tests in posix/ on its own FUSE mount, in <area>/<test>_<tag>, which is removed afterwards.
#** usage: fuse_posix.sh TEST low|high normal|encrypted [args]      e.g. fuse_posix.sh fdops low normal
#**   TEST is the name of a script in posix/.  rnl also gets a local directory to compare against.
#** TMO=seconds limits the run (default 900).  LINES_MAX=n limits the WRONG lines shown.  The mount's FUSE_HINTS apply.
#** The full output is in $HT_OUT/posix_<test>_<api>_<area>.out
. "$(dirname "$0")/env.sh"

[ $# -ge 3 ] || { echo "usage: fuse_posix.sh TEST low|high normal|encrypted [args]"; exit 1; }
t=$1; api=$2; area=$3; shift 3
[ -f "$HT_HOME/posix/$t.py" ] || { echo "No posix/$t.py"; exit 1; }
"$HT_HOME/fuse.sh" start "$api" posix > /dev/null || { echo "[$t $api $area] mount failed"; exit 1; }
export HT_MNT=$(ht_mnt posix)
P=$HT_MNT$(ht_area "$area")/${t}_$HT_TAG; D=$P/d; o=$HT_OUT/posix_${t}_${api}_${area}.out
rm -rf "${P:?}"; mkdir -p "$P"; [ "$t" == "rnl" ] || mkdir -p "$D"
t0=$SECONDS
if [ "$t" == "rnl" ]; then
    L=$HT_WORK/rnl_local; rm -rf "${L:?}"; mkdir -p "$L"
    timeout ${TMO:-900} python3 -I "$HT_HOME/posix/rnl.py" "$L/x" "$D" "$@" > "$o" 2>&1; rm -rf "${L:?}"
else
    timeout ${TMO:-900} python3 -I "$HT_HOME/posix/$t.py" "$D" "$@" > "$o" 2>&1
fi
echo "[$t $api $area $*] $(tail -1 "$o" | cut -c1-150) $((SECONDS-t0))s"; grep -a WRONG "$o" | head -${LINES_MAX:-5} | cut -c1-200
rm -rf "${P:?}"; [ -e "$P" ] && echo "  couldn't remove $P"
"$HT_HOME/fuse.sh" stop posix | grep -v unmounted
exit 0
