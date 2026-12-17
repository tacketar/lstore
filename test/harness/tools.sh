#!/bin/bash
#** Runs the LIO tools with no paths, only options, an option given last without its value, or bad input: an unknown
#** option value, a file that can't be opened or is empty, an exnode with no default segment.  Each one should say
#** what's wrong and exit, never crash, hang or abort.  run_io.sh's open section runs it.
#** usage: tools.sh
#**   CHECK_LOGOUTS=1 also checks that every run that logged in logged out, using the server's notify log
#**   (HT_SERVER_NOTIFY).  logins.sh sets it.  Only use it with your own server: the check matches each tool's logins
#**   by name, so anyone else's runs of the same tool at the same time would get mixed in.
#** lio_warm_bake and lio_warm_prep_delta aren't here: they take no paths, so with no options they go ahead with the
#** real warmer DBs in /lio/log.
. "$(dirname "$0")/env.sh"

W=$HT_WORK/tools_input; X=$HT_NORMAL/nopaths_$HT_TAG
rm -rf "${W:?}"; mkdir -p "$W"
printf "[exnode]\nid=1\n" > "$W/noseg.ex3"     #** Loads, but has no default segment
: > "$W/empty"; echo hello > "$W/src"

if [ "$CHECK_LOGOUTS" = 1 ]; then
    N=$(ht_notify_log) || { echo "CHECK_LOGOUTS needs the server's notify log.  Set HT_SERVER_NOTIFY (now \"$HT_SERVER_NOTIFY\")"; exit 1; }
fi

n=0; bad=""; nl=0; nlo=0
while read -r t a; do
    #** {W} is the local input directory and {X} an LStore path that must not exist
    a=${a//\{W\}/$W}; a=${a//\{X\}/@:$X}
    [ "$CHECK_LOGOUTS" = 1 ] && before=$(wc -l < "$N")
    if [ "$t" = zadler32 ]; then
        timeout 60 "$HT_LIO_BIN/$t" $a < /dev/null > "$HT_OUT/nopaths.out" 2>&1; rc=$?
    else
        timeout 60 "$HT_LIO_BIN/$t" -c "$HT_CFG" -log "$HT_OUT/lio_tools.log" $a < /dev/null > "$HT_OUT/nopaths.out" 2>&1; rc=$?
    fi
    n=$((n+1)); e=$(ht_asan "$HT_OUT/nopaths.out")
    if [ -n "$e" ] || [ $rc -ge 124 ]; then bad="$bad  $t $a: rc=$rc $e\n"; fi
    if [ "$CHECK_LOGOUTS" = 1 ]; then
        sleep 0.2
        for id in $(tail -n +$((before+1)) "$N" | sed -n "s/.*CREDS_LOGIN: creds=\([^ ]*:[0-9]*:[^ ]*:$t\)$/\1/p"); do
            nl=$((nl+1))
            if ht_logged_out "$N" "$before" "$id"; then nlo=$((nlo+1)); else bad="$bad  $t $a: didn't log out ($id)\n"; fi
        done
    fi
done <<'TOOLS'
lio_rm
lio_rm -rd 2
lio_du
lio_find
lio_getattr
lio_setattr
lio_inspect
lio_segtool
lio_mkdir
lio_mkdir -ex /dev/null
lio_touch
lio_realpath
lio_realpath -2
lio_put
lio_get
lio_signature
lio_mv
lio_ln -s x
os_fsck -n
lio_warm
lio_warm_v1
lio_warm_prep_walk
lio_inode_mgmt
ex_clone
ex_get
ex_inspect
ex_inspect -force
ex_put
ex_put -b
ex_put -b 4
mk_linear
mk_linear -q x 1 2
zadler32 -b 10
lio_rm -rd
mk_linear -q
lio_fsck -o user
lio_inspect -select k eq
lio_ls -i
lio_ls --ini-hint-add
ex_put -i
ex_put --timing
ex_get /dev/null out
ex_inspect inspect_quick_check /dev/null
ex_load /dev/null
lio_inspect -o bogus {X}
ex_inspect bogus_option {W}/noseg.ex3
ex_inspect -bufsize 0 inspect_quick_check {W}/noseg.ex3
ex_inspect inspect_quick_check {W}/noseg.ex3
ex_get {W}/noseg.ex3 {W}/no_such_dir/out
ex_get {W}/noseg.ex3 {W}/out
ex_put {W}/no_such_src {W}/noseg.ex3
ex_put {W}/src {W}/noseg.ex3
ex_load {W}/no_such.ex3
lio_mkdir -ex {W}/no_such {X}
lio_mkdir -ex {W}/empty {X}
lio_touch -ex {W}/no_such {X}
lio_touch -ex {W}/empty {X}
lio_mv -
lio_rw_test -aio -params {W}/no_such
lio_rw_test -aio -params {W}/empty
lio_rw_test -wq -params {W}
lio_rw_test -aio -params
TOOLS

#** None of them should have made it, but if one did, don't leave it behind
ht_lio lio_ls "@:$X" 2>/dev/null | grep -q "$X" && { bad="$bad  @:$X was made\n"; ht_lio lio_rm -rd 2 "@:$X" > /dev/null 2>&1; }
rm -rf "${W:?}"

[ -n "$bad" ] && printf "$bad"
r="PASS ($n cases"; [ "$CHECK_LOGOUTS" = 1 ] && r="$r, $nlo of $nl logins logged out"
echo "RESULT tools with no paths or bad input: $([ -z "$bad" ] && echo "$r)" || echo "FAIL ($(printf "$bad" | wc -l) of $n wrong)")"
[ -z "$bad" ]
