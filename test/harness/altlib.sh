#!/bin/bash
#** Builds a liblio with some of its source files swapped, without touching $HT_BUILD, so a change can be tested
#** while something else is using the main build.  Use it with LIB=name.
#** usage: altlib.sh name file ...     Each file is relative to src/lio, e.g. os/file.c, and is compiled from the tree.
#**                                    file=path compiles that file from path instead, e.g. os/remote_client.c=$HT_WORK/remote_client.c
#** Everything else comes from the objects already built in $HT_BUILD, so build that first.
. "$(dirname "$0")/env.sh"

[ $# -ge 2 ] || { echo "usage: altlib.sh name file ..."; exit 1; }
D=$HT_WORK/libs/$1; shift; mkdir -p "$D"
C=$HT_LIO_BIN/CMakeFiles/lio.dir
[ -f "$C/flags.make" ] && [ -f "$C/link.txt" ] || { echo "No CMake files in $C"; exit 1; }
flag() { sed -n "s/^$1 = //p" "$C/flags.make"; }
CFLAGS="$(flag C_DEFINES) $(flag C_INCLUDES) $(flag C_FLAGS)"
LINK=$(head -1 "$C/link.txt")
V=$(echo "$LINK" | grep -oE -- '-o liblio\.so[^ ]*' | sed 's/^-o //')

for f in "$@"; do
    obj=${f%%=*}; src=$HT_ROOT/src/lio/$obj; [ "$obj" != "$f" ] && src=${f#*=}
    o=$D/$(echo "$obj" | tr / _).o
    [ -f "$C/$obj.o" ] || { echo "$obj isn't part of liblio"; exit 1; }
    extra=$(sed -n "s#^\# Custom flags: src/lio/CMakeFiles/lio.dir/$obj.o_FLAGS = ##p" "$C/flags.make")
    (cd "$HT_LIO_BIN" && gcc $CFLAGS $extra -I"$(dirname "$HT_ROOT/src/lio/$obj")" -c "$src" -o "$o") || { echo "compile of $src failed"; exit 1; }
    LINK=${LINK//CMakeFiles\/lio.dir\/$obj.o/$o}
done
LINK=${LINK/-o $V/-o $D/$V}
(cd "$HT_LIO_BIN" && eval "$LINK") || { echo "link failed"; exit 1; }
SONAME=$(echo "$LINK" | grep -oE -- "-soname,[^ ]*" | cut -d, -f2)
ln -sf "$V" "$D/$SONAME"; ln -sf "$SONAME" "$D/liblio.so"
echo "built $D/$V"
