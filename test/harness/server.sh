#!/bin/bash
#** Starts or stops your own LIO server for testing server changes end to end.
#** usage: server.sh start [name]    Runs $HT_SERVER_CMD in the background with its output in $HT_OUT/<name>.out (default: lio_server)
#**        server.sh stop             Stops the lio_server you own with SIGQUIT, so it shuts down cleanly, and shows any
#**                                   sanitizer errors in the output of the one server.sh started
#**        server.sh status
#** It won't start if something already has $HT_SERVER_PORT, and it only ever stops a server owned by you.
#** LIB=name runs the server with a saved liblio, but only if HT_SERVER_CMD runs lio_server itself (see above).
. "$(dirname "$0")/env.sh"

port_busy() { ss -ltn | grep -q ":$HT_SERVER_PORT "; }
mine() { pgrep -u "$(id -u)" -x lio_server; }

case "$1" in
start)
    #** lio_server_wrapper.sh runs the server under newgrp, which is setuid, so LD_LIBRARY_PATH never gets to it
    if [ -n "$LIB" ] && [[ "$HT_SERVER_CMD" == *lio_server_wrapper.sh* ]]; then
        echo "LIB=$LIB wouldn't reach the server: lio_server_wrapper.sh starts it with newgrp, which drops LD_LIBRARY_PATH."
        echo "Set HT_SERVER_CMD to run lio_server itself, e.g. \"./src/lio/lio_server -c /etc/lio/dev-server.cfg -d 1 -log server.log -f\""; exit 1
    fi
    port_busy && { echo "Port $HT_SERVER_PORT is in use: $(ss -ltnp 2>/dev/null | grep ":$HT_SERVER_PORT " | head -1)"; exit 1; }
    o=$HT_OUT/${2:-lio_server}.out
    (cd "$HT_BUILD" && nohup $HT_SERVER_CMD > "$o" 2>&1 &)
    echo "$o" > "$HT_WORK/server_out"
    for i in $(seq 120); do port_busy && { echo "started, output in $o"; echo "Use HT_SERVER_LOG=$o so the regression runs check it"; exit 0; }; sleep 1; done
    echo "didn't start"; tail -5 "$o"; exit 1
    ;;
stop)
    p=$(mine); [ -z "$p" ] && { echo "You don't have a lio_server running"; exit 0; }
    kill -QUIT $p
    for i in $(seq 90); do
        if ! mine > /dev/null; then
            echo "stopped"; o=$(cat "$HT_WORK/server_out" 2>/dev/null)
            if [ -f "$o" ]; then
                n=$(grep -ac "ERROR: AddressSanitizer" "$o"); [ "$n" -gt 0 ] && { echo "  $n sanitizer errors in $o:"; grep -a "ERROR: AddressSanitizer\|^    #[0-2] " "$o" | head -4; }
            fi
            exit 0
        fi
        sleep 1
    done
    echo "lio_server $p is still running"; exit 1
    ;;
status)
    echo "port $HT_SERVER_PORT: $(port_busy && echo in use || echo free)   your lio_server: $(mine || echo none)"
    ;;
*) echo "usage: server.sh start [name] | stop | status"; exit 1;;
esac
