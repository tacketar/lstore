#!/bin/bash
#** Starts or stops a private FUSE mount of LStore for the tests.
#** usage: fuse.sh start [low|high] [name]    Mounts on $HT_WORK/mnt/<name> (default: main) and waits until LStore answers
#**        fuse.sh stop [name]                 Unmounts it and shows any sanitizer errors lio_fuse printed
#** FUSE_HINTS adds LIO options, e.g. "--ini-hint-add lfs/enable_internal_lock_mode=2".  FUSE_OPTS adds mount options, e.g. ",allow_other"
#** "kill -USR1" on lio_fuse dumps its settings and counters to $HT_OUT/fuse_<name>.info
. "$(dirname "$0")/env.sh"

if [ "$1" == "start" ]; then api=${2:-low}; name=${3:-main}; else name=${2:-main}; fi
M=$(ht_mnt "$name"); I=$HT_WORK/inst/$name; L=$HT_OUT/fuse_$name

case "$1" in
start)
    mountpoint -q "$M" && { echo "$M is already mounted"; exit 1; }
    mkdir -p "$M" "$I"
    INSTANCE_DIR=$I nohup "$HT_LIO_BIN/lio_fuse" -f -o fsname=lfs:harness-$HT_TAG,max_threads=200$FUSE_OPTS "$M" --lio -c "$HT_CFG" \
        --ini-hint-replace ilut/enable_dentry=1 --ini-hint-replace lio/info_fname="$L.info" -d 0 --api-$api -log "$L.log" -u lfs $FUSE_HINTS > "$L.out" 2>&1 &
    for i in $(seq 60); do
        mountpoint -q "$M" && ls "$M$HT_NORMAL" > /dev/null 2>&1 && { echo "mounted $M ($api)"; exit 0; }
        sleep 0.5
    done
    echo "mount failed"; tail -5 "$L.out"; exit 1
    ;;
stop)
    [ -n "$HT_FUSERMOUNT" ] || { echo "No setuid fusermount3 found.  Set HT_FUSERMOUNT"; exit 1; }
    "$HT_FUSERMOUNT" -u "$M"
    for i in $(seq 60); do
        if ! pgrep -u "$(id -u)" -f "lio_fuse .*$M " > /dev/null; then
            echo "unmounted $M"
            if grep -aq "ERROR: AddressSanitizer" "$L.out"; then     #** Keep it, since the next mount with this name overwrites it
                k="$L.asan.$(date +%m%d-%H%M%S).out"; cp "$L.out" "$k"
                grep -a "ERROR: AddressSanitizer\|^SUMMARY" "$L.out" | head -2; echo "  saved in $k"
            fi
            exit 0
        fi
        sleep 0.5
    done
    echo "lio_fuse for $M is still running"; exit 1
    ;;
*) echo "usage: fuse.sh start [low|high] [name] | stop [name]"; exit 1;;
esac
