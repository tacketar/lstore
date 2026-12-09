#!/bin/bash
#** Shows the owner and permissions of what you make on FUSE, and whether you can use it: read, run, follow a link,
#** write, rename, chmod, touch, umask.  It doesn't pass or fail; it's for comparing setups.
#** usage: own.sh label low|high      FUSE_HINTS and FUSE_OPTS (e.g. ",allow_other,default_permissions") set up the mount
. "$(dirname "$0")/env.sh"

echo "== $1 $2 FUSE_HINTS=$FUSE_HINTS FUSE_OPTS=$FUSE_OPTS"
"$HT_HOME/fuse.sh" start "${2:-low}" own | head -1
M=$(ht_mnt own); D=$M$HT_NORMAL/own_$HT_TAG
stat -c 'mount root: %u:%g %a %F' "$M"; mkdir "$D" 2>&1 | sed "s#$M##"
if [ -d "$D" ]; then
    echo hi > "$D/f"; printf '#!/bin/sh\necho ran\n' > "$D/x"; chmod +x "$D/x"; mkdir "$D/d"; ln -s f "$D/l"
    for x in f x d l; do stat -c "  $x: %u:%g %a %F" "$D/$x"; done
    echo "  read: $(cat "$D/f") | run: $("$D/x" 2>&1) | link: $(cat "$D/l") | write: $(echo more >> "$D/f" && wc -c < "$D/f") | in dir: $(touch "$D/d/q" && ls "$D/d") | rename: $(mv "$D/d/q" "$D/d/r" && ls "$D/d") | chmod -x: $(chmod -x "$D/x" && stat -c %a "$D/x") | touch: $(touch "$D/f" && echo ok) | umask file: $(umask 077; touch "$D/u"; stat -c %a "$D/u")"
    rm -rf "${D:?}"
fi
"$HT_HOME/fuse.sh" stop own | grep -v unmounted
