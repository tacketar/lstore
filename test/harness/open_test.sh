#!/bin/bash
#** Runs one open_test mode: opening with truncate while the file's open, and what failed I/O returns.
#** usage: open_test.sh [LIO options] @:lstore_path MODE [n]      MODE is otrunc, otier, race, ioerr or failtrunc
#** LINES_MAX=n limits the lines shown.  The full output is in $HT_OUT/open_test.out
. "$(dirname "$0")/env.sh"

P=$(ht_prog open_test) || exit 1
timeout ${TMO:-290} "$P" -c "$HT_CFG" -log "$HT_OUT/open_test.log" "$@" > "$HT_OUT/open_test.out" 2>&1
echo "rc=$? [$*]"; grep -aE 'WRONG|RESULT|last trunc|returned|race|truncate:|Sanitizer: |open\(' "$HT_OUT/open_test.out" | cut -c1-200 | head -${LINES_MAX:-30}
