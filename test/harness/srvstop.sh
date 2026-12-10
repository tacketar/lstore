#!/bin/bash
#** Stopping the server while a client still has files open (srvstop).  The server used to destroy its object service
#** before closing what the clients had open, and then crash closing it.
#** usage: srvstop.sh normal|encrypted
#**   This stops and starts YOUR server (server.sh), never anyone else's, so it needs $HT_SERVER_PORT free or your own
#**   server on it.  If yours was running it's started again at the end, without LIB.  LIB=name runs the server under
#**   test with a saved liblio, but only if HT_SERVER_CMD runs lio_server itself (see server.sh).
. "$(dirname "$0")/env.sh"
H=$HT_HOME

d=$(ht_area "$1") || exit 1; D=$d/srvstop_$HT_TAG; o=$HT_OUT/srvstop.out
P=$(ht_prog holdopen) || exit 1
export ASAN_OPTIONS=detect_leaks=0

was=$("$H/server.sh" status | grep -q "your lio_server: [0-9]" && echo 1)
if [ -z "$was" ] && ss -ltn | grep -q ":$HT_SERVER_PORT "; then echo "Port $HT_SERVER_PORT is in use by someone else's server"; exit 1; fi
[ -n "$was" ] && "$H/server.sh" stop > /dev/null
"$H/server.sh" start srvstop > /dev/null || { echo "server didn't start"; exit 1; }
p=$(pgrep -u "$(id -u)" -x lio_server); echo "server under test: $(grep -o '/[^ ]*liblio.so[^ ]*' /proc/$p/maps | sort -u | sed "s#$HT_BUILD/##")"

timeout 200 "$P" -c "$HT_CFG" -log "$HT_OUT/holdopen.log" "$D" 150 > "$o" 2>&1 & c=$!
for i in $(seq 60); do grep -q HOLDING "$o" && break; sleep 1; done
grep -a "HOLDING\|can't" "$o" | head -2
r=$("$H/server.sh" stop); echo "$r" | sed 's/^/  /'
kill $c 2> /dev/null; wait $c 2> /dev/null

#** Put things back, and remove what holdopen made with a server
env -u LD_LIBRARY_PATH LIB= "$H/server.sh" start > /dev/null || { echo "couldn't restart a server to clean up"; exit 1; }
ht_lio lio_rm -rd 2 "@:$D" > /dev/null 2>&1
[ -z "$was" ] && "$H/server.sh" stop > /dev/null
n=$(echo "$r" | grep -o "[0-9]* sanitizer errors" | grep -o "^[0-9]*")
echo "RESULT srvstop: $([ -z "$n" ] && echo "PASS (no sanitizer errors)" || echo "FAIL ($n sanitizer errors)")   your server is $([ -n "$was" ] && echo "running again" || echo "stopped")"
