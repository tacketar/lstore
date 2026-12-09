#!/bin/bash
#** Saves the liblio in $HT_BUILD so tests can be run against it later with LIB=name, e.g. before and after a change.
#** usage: savelib.sh name      It goes in $HT_WORK/libs/name
. "$(dirname "$0")/env.sh"

[ -n "$1" ] || { echo "usage: savelib.sh name"; exit 1; }
D=$HT_WORK/libs/$1; mkdir -p "$D"
cp -a "$HT_LIO_BIN"/liblio.so* "$D"/ && echo "saved $(readlink -f "$D/liblio.so") from $(cd "$HT_ROOT" && git log -1 --format='%h %s' 2>/dev/null | cut -c1-60)$(cd "$HT_ROOT" && git diff --quiet 2>/dev/null || echo ' plus uncommitted changes')"
