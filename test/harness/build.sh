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
#** it they call lseek64(), preadv64() and pwritev64() instead, which the wrapper also handles.  To test those calls:
#** EXTRA=-D_FILE_OFFSET_BITS=64 ./build.sh posix_test wrap_test rdt
PLAIN=" posix_test wrap_test rdt "

#** crypt_unit tests the encryption at rest code in src/lio/segment.c, which liblio doesn't export.  That part of
#** segment.c, from its "encryption at rest helpers" banner up to the next banner, is copied to $HT_BIN/crypt_code.c
#** for crypt_unit.c to include.  It calls libsodium and ZeroMQ itself, so it links them too.  It frees strings the
#** toolbox made, so it's built with liblio's memory tracking define, if liblio has it.
crypt_code() {
    local s=$HT_ROOT/src/lio/segment.c d=$HT_BIN/crypt_code.c f
    sed -n '/^\/\/ *Below are all the encryption at rest helpers/,/^\/\/ *Below are helper routines for data placement/p' "$s" | sed '$d' > "$d"
    for f in crypt_loadkeys crypt_read_op_next_block crypt_write_op_next_block; do
        grep -q "^int $f(" "$d" || { echo "Can't find $f() between the banners in $s" > "$HT_OUT/build_crypt_unit.out"; return 1; }
    done
}

#** ns_test runs the 2 loops that call tbx_ns_readline_raw(): gop_readline_with_timeout()'s in src/ibp/op_cmd.c (the
#** IBP client reading a reply) and read_command()'s in src/ibp-server/server_lib.c (the depot reading a command).
#** Each is copied to $HT_BIN, as ibp_loop.inc and depot_loop.inc, for ns_test.c to include.
readline_loops() {
    local o=$HT_ROOT/src/ibp/op_cmd.c s=$HT_ROOT/src/ibp-server/server_lib.c
    sed -n '/^    while ((err == 0) && (apr_time_now() <= end_time)/,/^    }$/p' "$o" > "$HT_BIN/ibp_loop.inc"
    awk '$0 == "    do {" {blk = $0 "\n"; inb = 1; next}
         inb {blk = blk $0 "\n"
              if (index($0, "close_request == 0));")) {
                  if (index(blk, "server_ns_readline_raw(ns, &(buffer[offset])")) printf "%s", blk
                  inb = 0
              }}' "$s" > "$HT_BIN/depot_loop.inc"
    grep -qF 'tbx_ns_readline_raw(ns, &tbuf, pos, nleft' "$HT_BIN/ibp_loop.inc" || { echo "Can't find gop_readline_with_timeout()'s loop in $o" > "$HT_OUT/build_ns_test.out"; return 1; }
    grep -qF 'server_ns_readline_raw(ns, &(buffer[offset])' "$HT_BIN/depot_loop.inc" || { echo "Can't find read_command()'s loop in $s" > "$HT_OUT/build_ns_test.out"; return 1; }
}

#** depot_unit tests the depot's range checks on their own.  _bad_range() and _bad_total() from
#** src/ibp-server/parse_commands.c and _alias_shift() from handle_commands.c are copied to $HT_BIN/depot_ranges.inc
#** for depot_unit.c to include
depot_ranges() {
    local p=$HT_ROOT/src/ibp-server/parse_commands.c h=$HT_ROOT/src/ibp-server/handle_commands.c d=$HT_BIN/depot_ranges.inc f
    : > "$d"
    for f in "$p:_bad_range" "$p:_bad_total" "$h:_alias_shift"; do
        awk -v fn="${f#*:}" '$0 ~ "^static int " fn "\\(" {p = 1} p {print} p && /^}$/ {exit}' "${f%%:*}" >> "$d"
        grep -q "^static int ${f#*:}(" "$d" || { echo "Can't find ${f#*:}() in ${f%%:*}" > "$HT_OUT/build_depot_unit.out"; return 1; }
    done
}

names=("$@"); [ ${#names[@]} -eq 0 ] && names=($(cd "$HT_HOME/c" && ls *.c | sed 's/\.c$//'))
nbad=0
for n in "${names[@]}"; do
    n=${n%.c}; src=$HT_HOME/c/$n.c
    [ -f "$src" ] || { echo "No $src"; nbad=$((nbad+1)); continue; }
    lfs="-D_FILE_OFFSET_BITS=64"; [[ "$PLAIN" == *" $n "* ]] && lfs=""
    xinc=""; xlib=""; xsrc=""; xfirst=""
    if [ "$n" = crypt_unit ]; then
        crypt_code || { nbad=$((nbad+1)); echo "FAILED $n:"; cat "$HT_OUT/build_$n.out"; continue; }
        xinc="-I$HT_BIN $(grep -o -- '-DENABLE_TBX_TYPE_MALLOC_PROFILE' "$HT_BUILD/src/lio/CMakeFiles/lio.dir/flags.make" 2>/dev/null | head -1)"
        xlib="-lsodium -lzmq"
    fi
    #** ns_test plays the other end of an encrypted connection, so it makes packets with libsodium.  It includes the
    #** toolbox's private network.h, found through -I$HT_ROOT/src/toolbox, and the readline loops
    if [ "$n" = ns_test ]; then
        readline_loops || { nbad=$((nbad+1)); echo "FAILED $n:"; cat "$HT_OUT/build_$n.out"; continue; }
        xinc="-I$HT_BIN"
        xlib="-lsodium"
    fi
    #** pacl_test includes src/lio/path_acl.c and src/lio/osaz/path_acl.c.  They free strings the toolbox made, so it needs
    #** liblio's memory tracking define, if it has it
    if [ "$n" = pacl_test ]; then
        xinc="$(grep -o -- '-DENABLE_TBX_TYPE_MALLOC_PROFILE' "$HT_BUILD/src/lio/CMakeFiles/lio.dir/flags.make" 2>/dev/null | head -1)"
        xlib="-lacl"
    fi
    #** gop_test makes a callback that libgop frees, so it needs the memory tracking define, if libgop has it
    if [ "$n" = gop_test ]; then
        xinc="$(grep -o -- '-DENABLE_TBX_TYPE_MALLOC_PROFILE' "$HT_BUILD/src/gop/CMakeFiles/gop.dir/flags.make" 2>/dev/null | head -1)"
    fi
    #** psk_test includes src/lio/authn/psk_server.c and links src/lio/notify.c and src/lio/cred_default.c, which liblio
    #** doesn't export.  They free strings the toolbox made, so they need liblio's memory tracking define, if it has it
    if [ "$n" = psk_test ]; then
        xinc="-I$HT_ROOT/src/lio/authn -I$HT_ROOT/src/ibp -I$HT_BUILD/src/ibp $(grep -o -- '-DENABLE_TBX_TYPE_MALLOC_PROFILE' "$HT_BUILD/src/lio/CMakeFiles/lio.dir/flags.make" 2>/dev/null | head -1)"
        xsrc="$HT_ROOT/src/lio/notify.c $HT_ROOT/src/lio/cred_default.c"
        xlib="-lsodium -lzmq"
    fi
    #** rc_unit and rs_unit include src/lio/os/remote_client.c and remote_server.c, which free strings the toolbox made, so it needs liblio's memory
    #** tracking define, if it has it.  It finds remote_client.c's own headers through -I$HT_ROOT/src/lio/os
    if [ "$n" = rc_unit ] || [ "$n" = rs_unit ]; then
        xinc="-I$HT_ROOT/src/lio/os -I$HT_ROOT/src/ibp -I$HT_BUILD/src/ibp $(grep -o -- '-DENABLE_TBX_TYPE_MALLOC_PROFILE' "$HT_BUILD/src/lio/CMakeFiles/lio.dir/flags.make" 2>/dev/null | head -1)"
    fi
    #** ibp_unit includes src/ibp/op.c, op_cmd.c and misc.c, and the rest of libibp (but constructor.c) is compiled next to
    #** it from source, since libibp.so hides its internal symbols.  It needs libibp's LSTORE_HACK_EXPORT and memory
    #** tracking defines, if it has them
    if [ "$n" = ibp_unit ]; then
        xinc="-I$HT_ROOT/src/ibp -I$HT_BUILD/src/ibp $(grep -oE -- '-D(ENABLE_TBX_TYPE_MALLOC_PROFILE|LSTORE_HACK_EXPORT)' "$HT_BUILD/src/ibp/CMakeFiles/ibp.dir/flags.make" 2>/dev/null | sort -u | tr '\n' ' ')"
        xsrc="$HT_ROOT/src/ibp/config.c $HT_ROOT/src/ibp/types.c $HT_ROOT/src/ibp/io_wrapper.c $HT_ROOT/src/ibp/iovec_sync.c $HT_ROOT/src/ibp/ibp_version.c"
    fi
    #** depot_unit includes src/ibp-server/activity_log.c and the range helpers, and links the depot library.  The
    #** envelope routines activity_log.c calls aren't exported, so they're compiled next to it.  It needs the depot
    #** library's export and memory tracking defines, if it has them.  The depot library is linked first.  Its RID
    #** routines are named ibps_*() so they don't clash with libibp's ibp_*() ones.  server_ns_read_block() and
    #** server_ns_write_block() are renamed to depot_unit's stubs so the envelope checks can make reads fail and the
    #** stats checks can capture send_stats()'s reply.  transfer_stats.c is compiled next to it so its send_stats()
    #** uses the stub.
    if [ "$n" = depot_unit ]; then
        depot_ranges || { nbad=$((nbad+1)); echo "FAILED $n:"; cat "$HT_OUT/build_$n.out"; continue; }
        xinc="-I$HT_BIN -I$HT_ROOT/src/ibp-server -I$HT_BUILD/src/ibp-server -Dserver_ns_read_block=du_ns_read_block -Dserver_ns_write_block=du_ns_write_block $(grep -oE -- '-D(ENABLE_TBX_TYPE_MALLOC_PROFILE|LSTORE_HACK_EXPORT)' "$HT_BUILD/src/ibp-server/CMakeFiles/ibpserver.dir/flags.make" 2>/dev/null | sort -u | tr '\n' ' ')"
        xsrc="$HT_ROOT/src/ibp-server/envelope.c $HT_ROOT/src/ibp-server/envelope_net.c $HT_ROOT/src/ibp-server/transfer_stats.c"
        xfirst="$HT_BUILD/src/ibp-server/libibpserver.so -Wl,-rpath,$HT_BUILD/src/ibp-server"
    fi
    #** core_os_test frees strings liblio made, so it needs the memory tracking define, if liblio has it
    if [ "$n" = core_os_test ]; then
        xinc="$(grep -o -- '-DENABLE_TBX_TYPE_MALLOC_PROFILE' "$HT_BUILD/src/lio/CMakeFiles/lio.dir/flags.make" 2>/dev/null | head -1)"
    fi
    #** Any LStore sources it needs (xsrc) are compiled next to it, as $n.<source>.o
    objs="$HT_BIN/$n.o"; ok=1
    gcc $CFLAGS $lfs $EXTRA $INC $xinc -c "$src" -o "$HT_BIN/$n.o" > "$HT_OUT/build_$n.out" 2>&1 || ok=0
    for x in $xsrc; do
        o="$HT_BIN/$n.$(basename "${x%.c}").o"; objs="$objs $o"
        [ $ok -eq 1 ] && { gcc $CFLAGS $lfs $EXTRA $INC $xinc -c "$x" -o "$o" >> "$HT_OUT/build_$n.out" 2>&1 || ok=0; }
    done
    if [ $ok -eq 1 ] && \
       gcc $SAN -g -rdynamic $objs -o "$HT_BIN/$n" -Wl,-rpath,$RPATH $xfirst $LIBS $xlib -lapr-1 -laprutil-1 -lpthread -lm -ldl >> "$HT_OUT/build_$n.out" 2>&1; then
        rm -f $objs; echo "built $n"
    else
        nbad=$((nbad+1)); echo "FAILED $n:"; grep -E "error|undefined" "$HT_OUT/build_$n.out" | head -5
    fi
done
[ $nbad -eq 0 ] || { echo "$nbad failed"; exit 1; }
