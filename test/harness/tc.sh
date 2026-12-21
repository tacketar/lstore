#!/bin/bash
#** Runs one tc_test case: the attribute cache (os_timecache) over a fresh local object service in $HT_WORK/osl, in this
#** process like osl.sh.  No LStore server is needed.  Everything is remade each time and removed afterwards.
#** usage: tc.sh case [variant]
#**   cases: config update regex lock iter getleak mvattr longto openabort rmabort racelist alcycle cplink partial lcbig
#**          blockopen prefix, and setlink, which shows a known limitation and fails
#**   config's variants: ps0 (path_seq_slots=0 is replaced with 1024) and ps7 (path_seq_slots=7 is kept)
#** Each case gets the settings it needs.  Leak checking is on.  LIB=name tests a saved liblio.  LINES_MAX=n limits the
#** WRONG lines shown.  The output is in $HT_WORK/osl/tc_<case>.out
. "$(dirname "$0")/env.sh"

[ $# -ge 1 ] || { echo "usage: tc.sh case [ps0|ps7]"; exit 1; }
P=$(ht_prog tc_test) || exit 1
C=$1; V=$2
N=tc_$C${V:+_$V}; W=$HT_WORK/osl; B=$W/base_$N; mkdir -p "$W"

#** The cache's settings.  The default limit_cache rules keep user.nc* out of the cache and user.* for 30 us (the
#** timeouts are in microseconds), so cases that need a value to stay cached go without them
TC_ET=60; TC_CI=120; LC="limit_cache = 0:glob:user.nc*
limit_cache = 30:glob:user.*"
unset TC_PS TC_PS_WANT
case "$C" in
    config)    TC_CI=0      #** 0 has to be replaced with 120
               case "$V" in ps0) export TC_PS=0 TC_PS_WANT=1024 ;; ps7) export TC_PS=7 TC_PS_WANT=7 ;; esac ;;
    longto)    TC_ET=3000; TC_CI=1; LC="" ;;
    blockopen) TC_ET=1; TC_CI=1; LC="" ;;
    alcycle|cplink|partial|setlink) LC="" ;;
    lcbig)     TC_CI=1; LC="limit_cache = -5:glob:user.neg*
limit_cache = 3g:glob:user.lbig*" ;;
esac
export TC_ET TC_CI

rm -rf "${B:?}"; mkdir -p "$B/file" "$B/hardlink"
sed -e "s#@RID@#$HT_HOME/osl/rid.cfg#" -e "s#@BASE@#$B#" -e "s#@PACL@#$HT_HOME/osl/pacl.cfg#" -e "s#@AUTHZ@#osaz_pacl#" "$HT_HOME/osl/src.cfg" > "$W/$N.cfg"
[ -n "$LC" ] && printf '\n[os_timecache]\n%s\n' "$LC" >> "$W/$N.cfg"

ASAN_OPTIONS=$ASAN_OPTIONS:detect_leaks=1:abort_on_error=0:fast_unwind_on_malloc=0 timeout 120 "$P" -c "$W/$N.cfg" -log "$W/$N.log" "$C" > "$W/$N.out" 2>&1; rc=$?
leaks=$(grep -a "SUMMARY: AddressSanitizer: .*leaked" "$W/$N.out" | sed 's/SUMMARY: AddressSanitizer: //')
progress=$(grep -ac "Unable to make progress" "$W/$N.log" 2>/dev/null)
echo "[${LIB:-build}] tc_test $C${V:+ $V} rc=$rc $(grep -a RESULT "$W/$N.out") $(ht_asan "$W/$N.out")${leaks:+ LeakSanitizer: $leaks}$([ "${progress:-0}" != 0 ] && echo " 'Unable to make progress' in the log: $progress")"
grep -a WRONG "$W/$N.out" | head -${LINES_MAX:-2} | cut -c1-200
rm -rf "${B:?}"
[ "$rc" = 0 ] && [ "${progress:-0}" = 0 ] && rm -f "$W/$N.log"
exit $rc
