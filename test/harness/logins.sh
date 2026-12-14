#!/bin/bash
#** How the server handles logins.  Every LIO tool has to log out when it exits early, and the server has to destroy a
#** client's credentials exactly once, and keep running, when the client logs out or is killed while its lock requests
#** are still waiting.  The server used to drop the login twice in that case, free the credentials while a waiting open
#** still used them, and crash when that open timed out.
#** usage: logins.sh [case ...]      Default: all of them, in this order
#**   tools    tools.sh with CHECK_LOGOUTS=1: every run of a tool that logged in has to log out
#**   logout   login_test logout: logs out with 6 opens waiting up to 15s
#**   kill     login_test hold, killed with kill -9 while 6 opens wait up to 200s.  The server only finds out when the
#**            client's heartbeat times out, so this takes about 4 minutes
#** It reads the server's output and its notify log (HT_SERVER_NOTIFY), so it needs YOUR server: it uses yours if it's
#** running, starts one if $HT_SERVER_PORT is free and stops it at the end, and refuses if someone else's server has the
#** port.  LIB=name starts the server under test with a saved liblio, but only if HT_SERVER_CMD runs lio_server itself
#** (see server.sh).
. "$(dirname "$0")/env.sh"
H=$HT_HOME
P=$(ht_prog login_test) || exit 1
D=$HT_NORMAL/login_test_$HT_TAG
mine() { pgrep -u "$(id -u)" -x lio_server; }

started=""
if [ -z "$(mine)" ]; then
    ss -ltn | grep -q ":$HT_SERVER_PORT " && { echo "Port $HT_SERVER_PORT is in use by someone else's server"; exit 1; }
    "$H/server.sh" start logins > /dev/null || { echo "server didn't start"; exit 1; }
    started=1
fi
SO=$(cat "$HT_WORK/server_out" 2>/dev/null)
[ -f "$SO" ] || { echo "Can't find your server's output: start it with server.sh, which records it in $HT_WORK/server_out"; exit 1; }
p=$(mine); echo "server under test: pid $p, output in $SO, $(grep -o '/[^ ]*liblio.so[^ ]*' /proc/$p/maps 2>/dev/null | sort -u | sed "s#$HT_BUILD/##")"
san0=$(grep -ac 'ERROR: AddressSanitizer' "$SO")

#** Lines in the notify log so far.  It may not exist yet on a new day
nlines() { local f; f=$(ht_notify_log) && wc -l < "$f" || echo 0; }

#** Waits up to secs for the server to destroy the credentials of client pid, then checks what it logged after line b
#** of the notify log.  usage: creds_check name pid b secs
creds_check() {
    local name=$1 pid=$2 b=$3 secs=$4 N i nd lo st=$SECONDS bad=""
    for i in $(seq "$secs"); do
        N=$(ht_notify_log) && tail -n +$((b+1)) "$N" | grep -q "CREDS_DESTROY: creds=[^ ]*:$pid:" && break
        mine > /dev/null || break
        sleep 1
    done
    N=$(ht_notify_log)
    nd=$(tail -n +$((b+1)) "$N" | grep -c "CREDS_DESTROY: creds=[^ ]*:$pid:")
    lo=$(tail -n +$((b+1)) "$N" | grep -E "CREDS_LOGOUT: .*creds=[^ ]*:$pid:" | sed 's/.*CREDS_LOGOUT: //; s/ONGOING_FAIL.*/the ongoing close/; s/count=.*/its logout/; s/^creds=.*/its logout/' | paste -sd, -)
    [ "$nd" -eq 1 ] || bad="$bad  WRONG  $name: the credentials were destroyed $nd times, not once\n"
    mine > /dev/null || bad="$bad  WRONG  $name: the server is gone\n"
    i=$(grep -ac 'ERROR: AddressSanitizer' "$SO")
    [ "$i" -gt "$san0" ] && { bad="$bad  WRONG  $name: $((i-san0)) new sanitizer errors in $SO: $(ht_asan "$SO")\n"; san0=$i; }
    echo "$name: the credentials were destroyed $nd time(s), found $((SECONDS-st))s after the client exited; the login was ended by ${lo:-nothing}"
    [ -n "$bad" ] && { printf "$bad"; nfail=$((nfail+1)); }
    echo "RESULT $name: $([ -z "$bad" ] && echo PASS || echo FAIL)"
}

case_tools() {
    echo "=== the LIO tools log out"
    CHECK_LOGOUTS=1 "$H/tools.sh" | tee "$HT_OUT/logins_tools.out"; grep -q "^RESULT.*PASS" "$HT_OUT/logins_tools.out" || nfail=$((nfail+1))
}

case_logout() {
    echo "=== logging out with lock requests waiting"
    local o=$HT_OUT/login_test.out b rc pid
    ht_lio lio_rm -rd 2 "@:$D" > /dev/null 2>&1; b=$(nlines)
    timeout 300 "$P" -c "$HT_CFG" -log "$HT_OUT/login_test.log" "@:$D" logout 6 15 > "$o" 2>&1; rc=$?
    pid=$(sed -n 's/^PID //p' "$o")
    if ! grep -q "^WAITING" "$o"; then echo "logout: login_test didn't get to waiting: rc=$rc $(tail -1 "$o")"; echo "RESULT logout: FAIL"; nfail=$((nfail+1))
    else creds_check logout "$pid" "$b" 120; fi
    ht_lio lio_rm -rd 2 "@:$D" > /dev/null 2>&1
}

case_kill() {
    echo "=== killed with lock requests waiting"
    local o=$HT_OUT/login_test.out b i pid
    ht_lio lio_rm -rd 2 "@:$D" > /dev/null 2>&1; b=$(nlines)
    "$P" -c "$HT_CFG" -log "$HT_OUT/login_test.log" "@:$D" hold 6 200 > "$o" 2>&1 &
    for i in $(seq 60); do grep -q "^WAITING" "$o" && break; sleep 1; done
    pid=$(sed -n 's/^PID //p' "$o")
    kill -9 $! 2> /dev/null; wait $! 2> /dev/null
    if ! grep -q "^WAITING" "$o"; then echo "kill: login_test didn't get to waiting: $(tail -1 "$o")"; echo "RESULT kill: FAIL"; nfail=$((nfail+1))
    else creds_check kill "$pid" "$b" 420; fi
    ht_lio lio_rm -rd 2 "@:$D" > /dev/null 2>&1
}

nfail=0
cases=("$@"); [ ${#cases[@]} -eq 0 ] && cases=(tools logout kill)
for c in "${cases[@]}"; do
    declare -F "case_$c" > /dev/null || { echo "No case $c"; exit 1; }
    case_$c
done
[ -n "$started" ] && "$H/server.sh" stop | sed 's/^/server: /'
[ $nfail -eq 0 ]
