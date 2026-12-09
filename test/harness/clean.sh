#!/bin/bash
#** Removes what crashed or interrupted harness runs left behind: the harness's FUSE mounts, and anything in the two
#** test areas named <name>_<tag> or <name>_<tag>.* for a name in HT_NAMES (env.sh).  Don't run it while tests are running.
#** usage: clean.sh [--lfs]
#**   --lfs also removes the pending deletes in /.lfs that hl_test and sym_test leave when they crash.  Their names
#**   have the program's name and pid but not the user, so only use it when nobody else is running those programs.
#**   Pending deletes left by lio_fuse can't be told apart from anyone else's; they're only counted.
. "$(dirname "$0")/env.sh"

pgrep -u "$(id -u)" -f "$HT_BIN/" > /dev/null && { echo "Harness programs are still running:"; pgrep -a -u "$(id -u)" -f "$HT_BIN/" | cut -c1-150; exit 1; }

for m in "$HT_WORK"/mnt/*; do
    [ -d "$m" ] && mountpoint -q "$m" && "$HT_HOME/fuse.sh" stop "$(basename "$m")"
done

names=$(echo $HT_NAMES | tr ' ' '|')
for a in "$HT_NORMAL" "$HT_ENCRYPTED"; do
    #** lio_ls shows symlinks as "path -> target" and directories with a trailing /
    for x in $(ht_lio lio_ls "@:$a/*" 2>/dev/null | sed 's/ -> .*//' | awk '{print $NF}' | sed 's#/$##' | grep -E "^$a/($names)_$HT_TAG(\.[^/]*)?$" | sort -u); do
        echo "removing @:$x"; ht_lio lio_rm -rd 20 "@:$x" > /dev/null 2>&1
        ht_lio lio_ls "@:$x" 2>/dev/null | grep -q "$x" && echo "  couldn't remove all of @:$x"
    done
done

L=$(ht_lio lio_ls '@:/.lfs/*' 2>/dev/null | sed 's/ -> .*//' | awk '{print $NF}' | grep '^/\.lfs/')
P=$(echo "$L" | grep -E ':(hl_test|sym_test)-[0-9]+:[0-9]+$')
if [ -n "$P" ]; then
    if [ "$1" == "--lfs" ]; then
        echo "$P" | sed 's/^/@:/' | xargs -r -n 40 "$HT_LIO_BIN/lio_rm" -c "$HT_CFG" -log "$HT_OUT/lio_tools.log"
        echo "removed $(echo "$P" | wc -l) hl_test/sym_test pending deletes from /.lfs"
    else
        echo "$(echo "$P" | wc -l) pending deletes in /.lfs from hl_test or sym_test.  clean.sh --lfs removes them"
    fi
fi
O=$(echo "$L" | grep -cE 'lio_fuse-[0-9]+:|^/\.lfs/[0-9]+\.[0-9]+\.[^:]+$')
[ "$O" -gt 0 ] && echo "$O pending deletes in /.lfs from FUSE mounts, yours or anyone's: $HT_LIO_BIN/lio_ls -c $HT_CFG '@:/.lfs/*'"
exit 0
