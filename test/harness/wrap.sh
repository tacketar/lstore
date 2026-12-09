#!/bin/bash
#** Runs a program with the LD_PRELOAD stdio wrapper, so LStore shows up under $HT_WRAP_PREFIX.
#** usage: wrap.sh program args...      WRAP_HINT adds options for the wrapper, e.g. "--ini-hint-replace lio/stream_buffer_max_size=1048576"
. "$(dirname "$0")/env.sh"

W=$HT_BUILD/src/lio_stdio_wrapper/liblio_stdio_wrapper.so
[ -f "$W" ] || { echo "No $W"; exit 1; }
#** The wrapper has to come after the sanitizer's runtime if it was built with one
PRE=$(ldd "$W" | awk '/libasan/ {print $3}')
export LIO_OPTIONS_STDIO_WRAPPER="-c $HT_CFG -d 0 -log $HT_OUT/wrap.log $WRAP_HINT"
LD_PRELOAD="$PRE $W" timeout ${TMO:-280} "$@"
