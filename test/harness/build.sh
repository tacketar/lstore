#!/bin/bash
#** Builds the test programs in c/ against the libraries in $HT_BUILD and puts them in $HT_BIN.
#** usage: build.sh [name ...]      With no names it builds all of them.   EXTRA=flags adds compiler flags
. "$(dirname "$0")/env.sh"

LIBS="$HT_LIO_BIN/liblio.so $HT_BUILD/src/ibp/libibp.so $HT_BUILD/src/gop/libgop.so $HT_BUILD/src/toolbox/libtoolbox.so"
for l in $LIBS; do [ -e "$l" ] || { echo "Missing $l.  Build LStore in $HT_BUILD first"; exit 1; }; done

#** Match the sanitizer the libraries were built with
SAN=""; ldd "$HT_LIO_BIN/liblio.so" | grep -q libasan && SAN="-fsanitize=address"

INC="-I$HT_BUILD/src/lio -I$HT_ROOT/src/lio -I$HT_ROOT/src/toolbox -I$HT_ROOT/src/gop -I$HT_ROOT/src/ibp -isystem $HT_BUILD/include"
INC="$INC $(pkg-config --cflags-only-I apr-1 apr-util-1 2>/dev/null || echo -isystem /usr/include/apr-1.0)"
[ -d "$HT_ROOT/local/include" ] && INC="$INC -isystem $HT_ROOT/local/include"
RPATH="$HT_LIO_BIN:$HT_BUILD/src/ibp:$HT_BUILD/src/gop:$HT_BUILD/src/toolbox"
[ -d "$HT_ROOT/local/lib/x86_64-linux-gnu" ] && RPATH="$RPATH:$HT_ROOT/local/lib/x86_64-linux-gnu"
CFLAGS="-O0 -g -std=c11 -D_REENTRANT -D_GNU_SOURCE -Wall -Wno-unused-parameter -Wno-misleading-indentation -Wno-unused-variable -Wno-unused-but-set-variable $SAN"

#** Programs for the LD_PRELOAD wrapper that are built without -D_FILE_OFFSET_BITS=64, as they always have been.  With
#** it they call lseek64(), preadv64() and pwritev64(), which the wrapper doesn't have yet, so those calls skip it and
#** the tests fail.  To test those calls:  EXTRA=-D_FILE_OFFSET_BITS=64 ./build.sh posix_test wrap_test rdt
PLAIN=" posix_test wrap_test rdt "

names=("$@"); [ ${#names[@]} -eq 0 ] && names=($(cd "$HT_HOME/c" && ls *.c | sed 's/\.c$//'))
nbad=0
for n in "${names[@]}"; do
    n=${n%.c}; src=$HT_HOME/c/$n.c
    [ -f "$src" ] || { echo "No $src"; nbad=$((nbad+1)); continue; }
    lfs="-D_FILE_OFFSET_BITS=64"; [[ "$PLAIN" == *" $n "* ]] && lfs=""
    if gcc $CFLAGS $lfs $EXTRA $INC -c "$src" -o "$HT_BIN/$n.o" > "$HT_OUT/build_$n.out" 2>&1 && \
       gcc $SAN -g -rdynamic "$HT_BIN/$n.o" -o "$HT_BIN/$n" -Wl,-rpath,$RPATH $LIBS -lapr-1 -laprutil-1 -lpthread -lm >> "$HT_OUT/build_$n.out" 2>&1; then
        rm -f "$HT_BIN/$n.o"; echo "built $n"
    else
        nbad=$((nbad+1)); echo "FAILED $n:"; grep -E "error|undefined" "$HT_OUT/build_$n.out" | head -5
    fi
done
[ $nbad -eq 0 ] || { echo "$nbad failed"; exit 1; }
