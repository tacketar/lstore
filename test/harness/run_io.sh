#!/bin/bash
#** Regression run for reads, writes, truncates, appends, copies, the cache and its counters, and the wrapper.
#** Needs a server.
#** usage: run_io.sh [section ...]      Default: all of them, in this order
#**   symlinks  sym_test in both areas with five setups (rel is relative links in the middle of a path), sym_test lock
#**             with lock modes 1 and 2, psym.sh
#**   race      race_test: closes racing the write queue, truncate hangs, reads past the end (lio_read_ex() stops there
#**             like pread(), and reads that lost a race with a truncate), failed writes and appends,
#**             the stream buffer on and off, flushes, the write queue with read only handles, after the handle that
#**             started it closes, with I/O from the middle of longer buffers and how many files it works on at once
#**             (wq_n), copies of small files racing tier changes, segment copies with nothing to copy, seeking from the
#**             end, SEEK_CUR from many threads and the position after a truncate, the position with reads and writes
#**             at an offset and threads sharing a handle, negative sizes, bad iovec lists for lio_readv() and
#**             lio_writev(), reads and writes at a negative offset or ending past the biggest offset, the biggest a file
#**             can be (max_file_size) with writes, truncates and copies past it, file copies whose source can't be
#**             opened, local copies that fail, copy ranges with a negative offset or length, copies without a buffer, the exec bits a copy to a local file gets,
#**             files made with the exec flag, segment tool changes, truncates that can't empty the segment, the size and
#**             data attrs while a small file's data moves to the segment, writes, truncates and copies moving a small
#**             file's data between the tiers at once, negative truncates, 0 byte writes, opening a
#**             file that isn't there without the create flag, lio_open_flags() with O_RDONLY, threads opening the same
#**             missing file with O_CREAT at once, I/O over 2G in one call,
#**             transfer buffers past 2G and the bytes their copies skip, tbx_tbuf_memset(), the edges of a transfer
#**             buffer's pieces, the position of a FIFO, FIFO reads, writes and
#**             opens that fail, a FIFO's 2 ends opened by 2 threads, aborting a flock, FIFOs opened with O_NONBLOCK, a
#**             FIFO renamed or removed through lio_fs while its reader waits, FIFO reads, writes and seeks with an offset
#**             through lio_fs, O_CREAT on a file that's there checking its own ACL and links checking where they lead,
#**             opening broken symlinks, a file's exnode loaded while it's open so the cache has 2 segments with its ID,
#**             a path ACL file that doesn't load, lio_shutdown() with writes still queued or dirty data in a file left
#**             open
#**   append    append_test: appends, readv, writev, appends racing truncates, reopening
#**   open      open_test: opening with truncate while it's open or not, failed I/O; cpself.sh in both areas (also through FUSE, failed copies, and directories that can't be made); tools.sh
#**             (the LIO tools with no paths or bad input); local_io.sh (lio_get and lio_put of local files)
#**   wrapper   posix_test, wrap_test and wfifo_test through the LD_PRELOAD wrapper, posix_test position and wfifo_test
#**             also with the work queue
#**   fuse      posix_test on both FUSE APIs
#**   cache     size_test, trunc_test, sysstats_test, clone_test, fscopy_test, fsrange_test, conc_test, leak_test,
#**             stats_test, every range_test case, copy_test.sh, put_test.sh in both areas, dio_test (reads with ranges
#**             past the buffer's end) in both areas with the config as it is, min_direct and cache-direct,
#**             blacklist_test (blacklisted and failing RIDs, on 6+3 JErasure files) in both areas
#**   crypt     crypt_unit (the encryption at rest code on its own, with known answers), crypt_test.sh (lio_inspect's
#**             check modes on files in both areas and on encrypted files with n_shift=1 and with no n_shift)
#**   linear    linear_test.sh (the linear segment on the depots: plain, encrypted, from segment_linear_create(), and one
#**             mk_linear makes)
#**   net       ns_test (encrypted connections when the other end stalls reading or writing, the handshake with its
#**             messages in pieces, plain clients, a failed key send and a reconnect; then line reads, including the
#**             IBP client's and the depot's loops, a failed client handshake, sock_config on a connected stream and
#**             a negative timeout; on a local port with no server), chk_test (stream checksums, plain and encrypted,
#**             with writes in pieces, a stalled reader and a byte corrupted on the wire)
#**   mq        psk_test (PSK key text checks and reloads of a scratch PSK file, with leak checking on), mq_sig_test
#**             (ZMQ contexts leave the program's SIGINT and SIGTERM handlers alone), mq_iter_test (listings through
#**             the remote object service client that leave attributes unread or ask for 2000, attribute list
#**             listings into the caller's own buffer with an attribute missing), rc_unit (the remote object service client's requests and replies with no server:
#**             fsck's request outliving its stack, -ENOKEY replies to attribute sets and user locks, the regex
#**             aborts' IDs, negative sizes), rs_unit (the remote object service server's handlers with no network: regex
#**             removes and sets aborted by a lost heartbeat or the client's abort, an unknown handle, aborts as an
#**             open or lock finishes, positive attribute listing sizes, an abort of the wrong kind, config minimums),
#**             40 lio_ls at once
#**             against the server (each client's ROUTER socket needs its own identity and ZMQ_ROUTER_MANDATORY)
#**   gop       gop_test (gop ops and ques on their own with no server: failures of every kind reaching the que, ops
#**             only running once, ques with 1 task, auto destroy, timed waits, a full portal and threads sharing a que)
#**   ibp       ibp_unit (the IBP client with no depot: copy labels and the checksum command codes picked when a copy is
#**             sent, checksum get's buffer, depot modify's hostport, modify count with bad arguments, merge's
#**             connection settings, a 3 GiB op's workload, appends never coalesced with writes, bad hosts flagged in
#**             hostports, parse_cap() with 1 slash after ibp:, no port, RID and round robin suffixes with the counter
#**             wrapping, rr_size from the config and no keys in the log); if $HT_IBP_DEPOT is set ("host port rid" of a
#**             scratch depot), ibp_perf (plain, -proxy, -network_chksum), ibp_copyperf, and ibp_tool's version,
#**             allocate, probe and remove with ibp_rid_bulk_warm on the allocation, all exiting cleanly
#**   toolbox   from the LStore build (BUILD_TESTS=ON): range_stack_test (the range lists lio_inspect keeps its bad
#**             ranges in, merged and overlap only, bad input and an empty list), que_test (the que's order, bulk calls,
#**             finished ques, TBX_QUE_BLOCK waits, how closedir stops its readdir thread, timed waits), pigeon_test
#**             (pigeon holes and coops against a model, rejected releases, an iterator on a shelf that's made again),
#**             sl_test (skiplist removals through an iterator, rounding down, replacing a key's data, lists against
#**             a model), isl_test (interval skiplists: a query ending on a point, removes of data that isn't there,
#**             shared and inverted end points, overlapping, disjoint and freed intervals against a brute force scan),
#**             dnsc_test (the DNS cache with its own getaddrinfo and clock: expired entries while DNS fails, the retry
#**             interval, slow lookups, long names, a full table, threads), lru_model_test (the depot's LRUs:
#**             rejected routines, updates, evictions, deletes, order, against a model and with threads) and test_que
#**             (producers and consumers through a small que) in 2 setups
#**   counters  hit_test, ppage_test, user_test
#**   rw        lio_rw_test with the write queue and with aio, if $HT_RW_PARAMS exists (default $HT_BUILD/rw_params.cfg)
. "$(dirname "$0")/env.sh"
H=$HT_HOME

TC="--ini-hint-replace lio/os=os_timecache --ini-hint-add os_timecache/type=os_timecache --ini-hint-add os_timecache/os_child=os_remote_client --ini-hint-add os_timecache/entry_timeout=60 --ini-hint-add os_timecache/cleanup_interval=120"
ON="--ini-hint-replace lio/stream_buffer_max_size=1048576"     #** Turns the stream buffer on
WQ1="--ini-hint-replace lio/wq_n=1"                            #** The write queue works on one file at a time
SP="--ini-hint-add lio/special_file_prefix=$HT_WORK/lfs_special."   #** Where the local ends of FIFOs go
DIRECT="--ini-hint-replace lio/cache=cache-direct"
F=@:$HT_NORMAL/race_test_$HT_TAG.dat; E=@:$HT_ENCRYPTED/race_test_$HT_TAG.dat
HT_RW_PARAMS=${HT_RW_PARAMS:-$HT_BUILD/rw_params.cfg}

#** race_test: r shows the results, h shows a one line summary of the hang checks
r() { timeout 290 "$HT_BIN/race_test" -c "$HT_CFG" -log "$HT_OUT/race_test.log" "$@" 2>&1 | grep -aE 'WRONG|RESULT|LOST|stress|runs|truncates|Sanitizer' | cut -c1-170; }
h() { timeout 150 "$HT_BIN/race_test" -c "$HT_CFG" -log "$HT_OUT/race_test.log" "$@" > "$HT_OUT/race_h.out" 2>&1; e=$?; echo "rc=$e $(grep -aE 'stuck|longest truncate|threads (reading|writing)|copy stress|finished without|RESULT|racing|Sanitizer: ' "$HT_OUT/race_h.out" | cut -c1-165 | tr '\n' '|')"; }
a() { timeout 290 "$HT_BIN/append_test" -c "$HT_CFG" -log "$HT_OUT/append_test.log" "$@" > "$HT_OUT/append_test.out" 2>&1; e=$?; echo "rc=$e $(grep -aE 'WRONG|RESULT|failed=|Sanitizer: ' "$HT_OUT/append_test.out" | cut -c1-230 | tr '\n' '|')"; }

symlinks() {
    echo "=== symlinks"
    declare -A S=([default]="" [stream]="$ON" [nocache]="$DIRECT" [timecache]="$TC" [wq]="--ini-hint-add lfs/n_merge=64")
    for d in normal encrypted; do for s in default stream nocache timecache wq; do for m in "share 0" "fs 0" "stress 8" "rel 0"; do
        echo "$d $s ${m% *}: $("$H/sym_test.sh" $d $m ${S[$s]} | grep -aE 'WRONG|RESULT|SUMM|Failed|rc=1|sym_test_' | grep -v 'rc=0' | head -4 | tr '\n' '|')"
    done; done; done
    echo "=== symlinks with internal locks"
    for d in normal encrypted; do for k in 1 2; do for x in "" "$TC"; do
        LK="--ini-hint-add lfs/enable_internal_lock_mode=$k --ini-hint-add lfs/internal_locks_max_wait=15"
        echo "lock mode $k, $d, attribute cache $([ -n "$x" ] && echo on || echo off): $("$H/sym_test.sh" $d lock 0 $x $LK | grep -aE 'WRONG|RESULT|SUMM|Failed' | head -3 | tr '\n' '|')"
    done; done; done
    echo "=== psym"; "$H/psym.sh"
}
race() {
    echo "=== closes racing the write queue"; for d in 0 100 1000 5000 20000; do h $F wqclose $d; h $ON $F wqclose $d; done
    echo "=== truncate hangs"; for i in 1 2 3 4; do h $F trunc 8; done; h $ON $F trunc 8; h $E trunc 8
    for n in 16 64; do h $F starve $n; h $ON $F starve $n; done; h $F copystress 20; h $ON $F copystress 20
    echo "=== reads past the end, lio_read_ex() stopping there like pread(), reads that lost a race with a truncate"; h $F pastend; h $E pastend; r $F rexeof; r $E rexeof; r $ON $F rexeof
    r $F pastseg; r $ON $F pastseg; r $E pastseg; r $ON $E pastseg; h $F truncz 8; h $F copyfail; h $ON $F fail
    echo "=== appends that fail"; h $F appfail; h $ON $F appfail; h $ON $E appfail; for n in 4 8; do h $F apptrunc $n; done
    echo "=== failed writes: encrypted, cache-direct"; r $ON $E fail; r $ON $DIRECT $F fail
    echo "=== stream buffer on"; r $ON $F paths; r $ON $F stress 30; r $ON $F stream 10; r $ON $F truncread 15
    echo "=== stream buffer on, encrypted"; r $ON $E paths; r $ON $E stress 15
    echo "=== stream buffer off"; r $F paths; r $F stress 10
    echo "=== flush"; r $F flush 60; r $F flushempty 20
    echo "=== the write queue and handles opened read only"; r $F wqmode; r $E wqmode; r $ON $F wqmode
    echo "=== the write queue after the handle that started it closes"; r $F wqofd; r $E wqofd; r $WQ1 $F wqofd
    echo "=== the write queue with I/O from the middle of longer buffers, tasks merged"; r $F wqboff; r $E wqboff; r $ON $F wqboff; r $WQ1 $F wqboff
    echo "=== how many files the write queue works on at once (wq_n)"; r $F wqlimit; r $WQ1 $F wqlimit
    echo "=== copies of small files racing tier changes"; r $F copymd 20; r $ON $F copymd 15; r $E copymd 15
    echo "=== segment copies with nothing to copy"; r $F copyempty; r $E copyempty
    echo "=== seeking from the end"; r $F seekend; r $E seekend; r $ON $F seekend
    echo "=== SEEK_CUR from many threads, the position after a truncate"; r $F seekcur; r $E seekcur; r $ON $F seekcur
    echo "=== the position with reads and writes at an offset, threads sharing a handle, negative sizes, bad iovec lists and offsets"; r $F fdpos; r $E fdpos; r $ON $F fdpos; r $F iovbad; r $E iovbad
    echo "=== the biggest a file can be (max_file_size): the default, a bad value, the cap, then writes, truncates and copies past it"
    MX="--ini-hint-add lio/max_file_size=100000"   #** Small enough that the file's data stays in the metadata
    r $F maxsize; r --ini-hint-add lio/max_file_size=-5 $F maxsize; r --ini-hint-add lio/max_file_size=9000000000000000000 $F maxsize -1
    r $MX $F maxsize 100000; r $MX $E maxsize 100000; r $MX $ON $F maxsize 100000
    echo "=== file copies whose source can't be opened, local copies that fail, copy ranges with a negative offset or length"
    r $F cpsrc; r $E cpsrc; r $F l2lerr; r $F cpbad; r $E cpbad
    echo "=== copies without a buffer, the exec bits a copy to a local file gets, files made with the exec flag"
    r $F cpleak; r $E cpleak; r $F cpexec; r $E cpexec; r $F mkexec; r $E mkexec
    echo "=== truncates that can't empty the segment"; r $F tiertrunc; r $E tiertrunc; r $ON $F tiertrunc
    echo "=== the size and data attrs while a small file's data moves to the segment"; r $F tierattrs; r $E tierattrs
    echo "=== writes, truncates and copies moving a small file's data between the tiers at once"; r $F tierflip 20; r $E tierflip 15
    echo "=== negative truncates, 0 byte writes, opening a file that isn't there without the create flag, lio_open_flags() with O_RDONLY"
    r $F negtrunc; r $E negtrunc; r $F zerowrite; r $E zerowrite; r $ON $F zerowrite; r $F openflags; r $E openflags
    echo "=== threads opening the same missing file with O_CREAT at once"; r $F creatrace; r $E creatrace
    echo "=== I/O over 2G in one call, transfer buffers past 2G, the bytes their copies skip, tbx_tbuf_memset() and the edges of a transfer buffer's pieces, segment tool changes"
    r $F bigio; r $E bigio; r $F tbufbig; r $F tbufskip; r $F tbufset; r $F tbufnext; r $F segtool
    echo "=== the position of a FIFO, FIFO reads, writes and opens that fail"; r $SP $F fifopos; r $SP $F fifoerr; r $SP $F fifoopen; r $SP $F fifobad
    echo "=== a FIFO's 2 ends opened by 2 threads, also with 1 open/close lock for every file, and aborting a flock"
    r $SP $F fifothread; r $SP --ini-hint-replace lio/open_close_lock_size=1 $F fifothread; r $F flockabort
    echo "=== FIFOs opened with O_NONBLOCK, a FIFO renamed or removed through lio_fs while its reader waits"; r $SP $F fifononblock; r $SP $F fifofs
    echo "=== FIFO reads, writes and seeks with an offset through lio_fs, O_CREAT on a file that's there with path ACLs"; r $SP $F fifoespipe; r $F openacl
    echo "=== opening broken symlinks, 2 segments with the same ID in the cache, a path ACL file that doesn't load, attributes that override the ACLs, the tape attribute, chmod and chown"
    r $F brokenlink; r $F dupseg; r $F aclbad; r $F aclattr; r $F fsxattr; r $F owner
    echo "=== lio_shutdown() with writes still queued or dirty data in a file left open"; r $F wqshut; r $WQ1 $F wqshut; r $F shutdirty; r $E shutdirty
    ht_lio lio_rm $F $F.2 $F.nosrc $F.nodst $F.fifo $F.fifo2 $E $E.2 $E.nosrc $E.nodst > /dev/null 2>&1
    ht_lio lio_rm -rd 5 $F.acl $F.aclr $F.bl $F.aclbad $F.aclattr $F.fsxattr $F.owner > /dev/null 2>&1
    ht_lio lio_rm $F.dupseg > /dev/null 2>&1
    rm -f "$HT_WORK"/cpsrc_*.dat "$HT_WORK"/cpbad_*.dat "$HT_WORK"/maxsize_*.dat "$HT_WORK"/tierflip_*.dat "$HT_WORK"/l2l_*.dat "$HT_WORK"/cpleak_*.dat "$HT_WORK"/cpexec_*.dat "$HT_WORK"/lfs_special.* "$HT_WORK"/openacl_*.acl "$HT_WORK"/openacl_*.ini "$HT_WORK"/aclbad_*.acl "$HT_WORK"/aclbad_*.ini "$HT_WORK"/aclattr_*.acl "$HT_WORK"/aclattr_*.ini "$HT_WORK"/fsxattr_* "$HT_WORK"/owner_*
}
append() {
    A=@:$HT_NORMAL/append_test_$HT_TAG.dat; AE=@:$HT_ENCRYPTED/append_test_$HT_TAG.dat
    echo "=== appends, readv, writev"
    for f in $A $AE; do for x in "" "$ON" "$DIRECT"; do
        echo "[$f $x]"; for m in "readv" "writev" "appends 2" "truncs 4" "reopen 2"; do a $x $f $m; done
    done; done
    for i in 1 2 3 4; do a $A reopen 6; done
    ht_lio lio_rm $A $AE > /dev/null 2>&1
}
open() {
    echo "=== open with truncate, failed I/O"
    OT=@:$HT_NORMAL/open_test_$HT_TAG.dat; OE=@:$HT_ENCRYPTED/open_test_$HT_TAG.dat
    for x in "$OT" "$OE" "$ON $OT" "$ON $OE" "$DIRECT $OT"; do for m in "otrunc" "otier" "race 5" "ioerr" "failtrunc"; do
        "$H/open_test.sh" $x $m | grep -aE 'rc=|WRONG|RESULT|Sanitizer' | tr '\n' '|'; echo
    done; done
    ht_lio lio_rm $OT $OE > /dev/null 2>&1
    echo "=== lio_cp onto itself, also through FUSE, copies that fail part way, and directories that can't be made"; "$H/cpself.sh" normal; "$H/cpself.sh" encrypted
    echo "=== the LIO tools with no paths, only options, an option missing its value, or bad input"; "$H/tools.sh"
    echo "=== lio_get and lio_put of local files"; "$H/local_io.sh"
}
wrapper() {
    echo "=== wrapper"
    for x in "" "$ON"; do for d in normal encrypted; do for m in trunc append readonly seekend edges creatrace position xattr links; do
        WRAP_HINT="$x" "$H/wrap.sh" "$HT_BIN/posix_test" "$HT_WRAP_PREFIX$(ht_area $d)/posix_test_$HT_TAG.dat" $m 2>&1 | grep -aE 'WRONG|RESULT|Sanitizer:' | tr '\n' '|'; echo
    done; done; done
    #** The work queue takes threads sharing a descriptor through another path
    for d in normal encrypted; do
        echo "position with the work queue, $d: $(WRAP_HINT="--ini-hint-add lfs/n_merge=128" "$H/wrap.sh" "$HT_BIN/posix_test" "$HT_WRAP_PREFIX$(ht_area $d)/posix_test_$HT_TAG.dat" position 2>&1 | grep -aE 'WRONG|RESULT|Sanitizer:' | tr '\n' '|')"
    done
    for z in 5000 3000000; do "$H/wrap.sh" "$HT_BIN/wrap_test" "$HT_WRAP_PREFIX$HT_NORMAL/wrap_test_$HT_TAG.dat" $z 2>&1 | tail -1; done
    #** The owner and mode of what it makes, with perms_override on for a directory
    local pd=$HT_NORMAL/wrap_perms_$HT_TAG pa=$HT_WORK/wrap_perms_$HT_TAG.acl
    printf '[path_acl_default]\nother = rw\naccount = wrap_nobody\n\n[path_acl]\nprefix = %s\nother = rw\naccount = wrap_nobody\nperms_override = 1\n' "$pd" > "$pa"
    ht_lio lio_mkdir @:$pd > /dev/null 2>&1
    echo "owner and mode of new files: $(WRAP_HINT="--ini-hint-replace lfs/authz=wrap_az --ini-hint-add wrap_az/type=path_acl --ini-hint-add wrap_az/file=$pa --ini-hint-add wrap_az/acl_namespace=user.wt" "$H/wrap.sh" "$HT_BIN/wrap_test" perms "$HT_WRAP_PREFIX$pd" "$HT_WORK/wrap_perms_$HT_TAG.local" 2>&1 | grep -aE 'WRONG|RESULT|Sanitizer:' | tr '\n' '|')"
    ht_lio lio_rmdir @:$pd > /dev/null 2>&1; rm -f "$pa"
    #** Again with the work queue on, which doesn't queue a FIFO's I/O
    for x in "" "--ini-hint-add lfs/n_merge=128"; do
        echo "FIFOs${x:+ with the work queue}: $(WRAP_HINT="$SP $x" "$H/wrap.sh" "$HT_BIN/wfifo_test" "$HT_WRAP_PREFIX$HT_NORMAL/wfifo_test_$HT_TAG.fifo" "$HT_WORK/wfifo_local_$HT_TAG" 2>&1 | grep -aE 'WRONG|RESULT|Sanitizer:' | tr '\n' '|')"
        ht_lio lio_rm @:$HT_NORMAL/wfifo_test_$HT_TAG.fifo @:$HT_NORMAL/wfifo_test_$HT_TAG.fifo2 > /dev/null 2>&1  #** Left if it hung
    done
    ht_lio lio_rm @:$HT_NORMAL/posix_test_$HT_TAG.dat @:$HT_ENCRYPTED/posix_test_$HT_TAG.dat @:$HT_NORMAL/wrap_test_$HT_TAG.dat > /dev/null 2>&1
    rm -f "$HT_WORK"/lfs_special.* "$HT_WORK"/wfifo_local_*
}
fuse() {
    echo "=== FUSE"
    for api in low high; do
        "$H/fuse.sh" start $api io > /dev/null || { echo "$api: mount failed"; continue; }
        for m in trunc append readonly seekend edges creatrace position xattr links; do timeout 120 "$HT_BIN/posix_test" "$(ht_mnt io)$HT_NORMAL/posix_test_$HT_TAG.dat" $m $([ $m$api = linkshigh ] && echo hl) 2>&1 | grep -aE 'WRONG|RESULT' | tr '\n' '|'; echo; done
        rm -f "$(ht_mnt io)$HT_NORMAL/posix_test_$HT_TAG.dat"; "$H/fuse.sh" stop io | grep -v unmounted
    done
}
cache() {
    echo "=== sizes, truncates, copies, cache space and stats"
    local n=@:$HT_NORMAL t=$HT_TAG
    x() { local p=$1; shift; echo "$p: $(timeout 600 "$HT_BIN/$p" -c "$HT_CFG" -log "$HT_OUT/$p.log" "$@" > "$HT_OUT/$p.out" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: ' "$HT_OUT/$p.out" | head -2 | tr '\n' ' ')")"; grep -a WRONG "$HT_OUT/$p.out" | head -${LINES_MAX:-3} | cut -c1-160; }
    x size_test $n/size_test_$t; x trunc_test $n/trunc_test_$t; x sysstats_test $n/sysstats_test_$t
    x clone_test $n/clone_test_$t.src $n/clone_test_$t.dst $n/clone_test_$t.part
    x fscopy_test $n/fscopy_test_$t.src $n/fscopy_test_$t.dst
    x fsrange_test "$HT_WORK/fsrange.tmp" $n/fsrange_test_$t.big $n/fsrange_test_$t.small $n/fsrange_test_$t.dst
    x conc_test 4 $n/conc_test_$t.; x leak_test 4 $n/leak_test_$t.; x stats_test 4 20 $n/stats_test_$t.
    ht_lio lio_rm "$n/*_$t*" > /dev/null 2>&1; rm -f "$HT_WORK/fsrange.tmp"
    echo "=== range copies"
    timeout 300 "$HT_BIN/range_test" -c "$HT_CFG" setup $n/range_test_$t.src $n/range_test_$t.dst 2>&1 | tail -1 | sed 's/^/setup: /'
    for c in $(sed -n 's/^ *{ "\([a-z_]*\)",.*/\1/p' "$HT_HOME/c/range_test.c"); do
        echo "$c: $(timeout 300 "$HT_BIN/range_test" -c "$HT_CFG" -log "$HT_OUT/range_test.log" $c $n/range_test_$t.src $n/range_test_$t.dst 2>&1 | grep -aE 'RESULT|WRONG|Sanitizer: ' | head -2 | tr '\n' ' ')"
    done
    ht_lio lio_rm $n/range_test_$t.src $n/range_test_$t.dst > /dev/null 2>&1
    echo "=== copy cases"; "$H/copy_test.sh" normal
    echo "=== puts of local data"; "$H/put_test.sh" normal | grep -vw ok; "$H/put_test.sh" encrypted | grep -vw ok
    echo "=== reads with ranges past the buffer's end, through the cache pages and direct"
    local a m o f
    for a in normal encrypted; do for m in default min_direct cache-direct; do
        case $m in default) o="";; min_direct) o="--ini-hint-replace cache-amp-cluster/min_direct=512ki";; cache-direct) o=$DIRECT;; esac
        f=@:$(ht_area $a)/dio_test_$t.dat
        echo "dio_test $a $m: $(timeout 300 "$HT_BIN/dio_test" -c "$HT_CFG" -log "$HT_OUT/dio_test.log" $o "$f" > "$HT_OUT/dio_test.out" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: ' "$HT_OUT/dio_test.out" | head -2 | tr '\n' ' ')")"
        grep -a ' WRONG: ' "$HT_OUT/dio_test.out" | head -${LINES_MAX:-3} | cut -c1-160
        ht_lio lio_rm "$f" > /dev/null 2>&1
    done; done
    echo "=== blacklisted and failing RIDs, assuming 6+3 JErasure files"
    for a in normal encrypted; do
        f=@:$(ht_area $a)/blacklist_test_$t.dat
        echo "blacklist_test $a: $(timeout 600 "$HT_BIN/blacklist_test" -c "$HT_CFG" -log "$HT_OUT/blacklist_test.log" --ini-hint-add lio/blacklist=blacklist "$f" > "$HT_OUT/blacklist_test.out" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: ' "$HT_OUT/blacklist_test.out" | head -2 | tr '\n' ' ')")"
        grep -a ' WRONG ' "$HT_OUT/blacklist_test.out" | head -${LINES_MAX:-3} | cut -c1-160
        ht_lio lio_rm "$f" > /dev/null 2>&1
    done
}

crypt() {
    echo "=== encryption at rest"
    local p o=$HT_OUT/crypt_unit.out
    if p=$(ht_prog crypt_unit); then
        echo "crypt_unit: $(timeout 300 "$p" > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: ' "$o" | head -2 | tr '\n' ' ')")"
        grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
    fi
    "$H/crypt_test.sh"
}
linear() {
    echo "=== the linear segment"; "$H/linear_test.sh"
}
net() {
    echo "=== network streams: encrypted stalls, the handshake, reconnects, line reads and checksums"
    local p o t
    for t in ns_test chk_test; do
        o=$HT_OUT/$t.out
        if p=$(ht_prog $t); then
            echo "$t: $(timeout 120 "$p" > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: ' "$o" | head -2 | tr '\n' ' ')")"
            grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
        fi
    done
}
mq() {
    echo "=== MQ and PSK logins"
    local p o t n nbad l0 nl
    o=$HT_OUT/psk_test.out
    if p=$(ht_prog psk_test); then   #** Leak checking on: an old PSK table that's never freed only shows up as a leak
        echo "psk_test: $(ASAN_OPTIONS=$ASAN_OPTIONS:detect_leaks=1 timeout 60 "$p" "$HT_OUT/psk_test.psk" > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: |SUMMARY: ' "$o" | head -2 | tr '\n' ' ')")"
        grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
    fi
    o=$HT_OUT/mq_sig_test.out
    if p=$(ht_prog mq_sig_test); then
        echo "mq_sig_test: $(timeout 30 "$p" > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: ' "$o" | head -2 | tr '\n' ' ')")"
        grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
    fi

    #** Listings through the remote object service client: attributes left unread, and a long attribute list
    o=$HT_OUT/mq_iter_test.out
    if p=$(ht_prog mq_iter_test); then
        local d=$HT_NORMAL/mq_iter_$HT_TAG f ok=1
        ht_lio lio_rm -rd 5 "@:$d" > /dev/null 2>&1
        ht_lio lio_mkdir "@:$d" > /dev/null 2>&1 || ok=0
        for f in a b c; do
            ht_lio lio_touch "@:$d/$f" > /dev/null 2>&1 && ht_lio lio_setattr -as "user.rc1=v1_$f" -as "user.rc2=v2_$f" "@:$d/$f" > /dev/null 2>&1 || ok=0
        done
        if [ $ok = 1 ]; then
            echo "mq_iter_test: $(ASAN_OPTIONS=$ASAN_OPTIONS:detect_leaks=1 timeout 120 "$p" -c "$HT_CFG" -log "$HT_OUT/mq_iter_test.log" "$d" > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: |SUMMARY: ' "$o" | head -2 | tr '\n' ' ')")"
            grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
        else
            echo "WRONG: mq_iter_test: couldn't make $d with the files a, b and c"
        fi
        ht_lio lio_rm -rd 5 "@:$d" > /dev/null 2>&1
    fi

    #** rc_unit runs the client code with no server.  Stack use after return detection catches a request that still
    #** points at a function's locals when it's sent
    o=$HT_OUT/rc_unit.out
    if p=$(ht_prog rc_unit); then
        echo "rc_unit: $(ASAN_OPTIONS=$ASAN_OPTIONS:detect_leaks=1:detect_stack_use_after_return=1 timeout 60 "$p" > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: |SUMMARY: ' "$o" | head -2 | tr '\n' ' ')")"
        grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
    fi

    #** rs_unit runs the server code with no network.  The messages it captures aren't freed, so no leak checking
    o=$HT_OUT/rs_unit.out
    if p=$(ht_prog rs_unit); then
        echo "rs_unit: $(ASAN_OPTIONS=$ASAN_OPTIONS:detect_leaks=0 timeout 60 "$p" > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: |SUMMARY: ' "$o" | head -2 | tr '\n' ' ')")"
        grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
    fi

    #** 40 clients logging in at once.  Each lists the normal area, which has to work and list something
    n=40; nbad=0
    l0=0; nl=$(ht_notify_log) && l0=$(wc -l < "$nl")
    for t in $(seq $n); do
        timeout 120 "$HT_LIO_BIN/lio_ls" -c "$HT_CFG" -log "$HT_OUT/mq_ls.$t.log" "@:$HT_NORMAL" > "$HT_OUT/mq_ls.$t.out" 2>&1; echo $? > "$HT_OUT/mq_ls.$t.rc" &
    done
    wait
    for t in $(seq $n); do
        if [ "$(cat "$HT_OUT/mq_ls.$t.rc")" != 0 ] || [ ! -s "$HT_OUT/mq_ls.$t.out" ] || grep -qa 'Sanitizer' "$HT_OUT/mq_ls.$t.out"; then
            nbad=$((nbad+1))
            [ $nbad -le ${LINES_MAX:-3} ] && echo "WRONG: lio_ls #$t rc=$(cat "$HT_OUT/mq_ls.$t.rc"): $(grep -av '^ *$' "$HT_OUT/mq_ls.$t.out" | grep -aiE 'error|fail|Sanitizer' | head -1 | cut -c1-120)"
        else
            rm -f "$HT_OUT/mq_ls.$t.out" "$HT_OUT/mq_ls.$t.log" "$HT_OUT/mq_ls.$t.rc"
        fi
    done
    echo "parallel clients: $((n-nbad)) of $n lio_ls worked$( [ -n "$nl" ] && echo ", $(tail -n +$((l0+1)) "$nl" | grep -c 'CREDS_LOGIN: ERROR') failed logins in the server's notify log")"
}
gop() {
    echo "=== gop ops and ques"
    local p o=$HT_OUT/gop_test.out
    if p=$(ht_prog gop_test); then
        echo "gop_test: $(timeout 300 "$p" > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: ' "$o" | head -2 | tr '\n' ' ')")"
        grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
    fi
}
ibp() {
    echo "=== IBP client"
    local p o h port rid a x opt bin=$HT_BUILD/src/ibp rc nsan mcap rcap
    o=$HT_OUT/ibp_unit.out
    if p=$(ht_prog ibp_unit); then
        echo "ibp_unit: $(timeout 60 "$p" "$HT_OUT" > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: ' "$o" | head -2 | tr '\n' ' ')")"
        grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
    fi

    #** The IBP tools against a scratch depot.  They make and remove their own allocations
    [ -n "$HT_IBP_DEPOT" ] || { echo "IBP tools: SKIP (set HT_IBP_DEPOT=\"host port rid\" to a scratch depot to run them)"; return; }
    read -r h port rid <<< "$HT_IBP_DEPOT"
    #** Each run's line: its exit code, error lines and sanitizer reports
    t() { local n=$1 o=$HT_OUT/ibp_$1.out; shift
          timeout 300 "$@" > "$o" 2>&1; rc=$?
          echo "$n: rc=$rc errors=$(grep -acE 'occured|Error|ERROR' "$o") sanitizer=$(grep -ac 'ERROR: AddressSanitizer' "$o")"; }
    a="1 $h $port $rid 4 30 10 10 4 1024 64 0.5 20 1 64 0.5"
    for x in plain proxy chksum; do
        case $x in plain) opt="";; proxy) opt="-proxy";; chksum) opt="-network_chksum MD5 64";; esac
        t ibp_perf_$x "$bin/ibp_perf" -duration 600 $opt $a
    done
    t ibp_copyperf "$bin/ibp_copyperf" -duration 600 1 $h $port $rid 1 $h $port $rid 2 30 4 64
    grep -aq "Depot-depot copy" "$HT_OUT/ibp_ibp_copyperf.out" || echo "  WRONG: ibp_copyperf didn't copy"
    t ibp_tool_version "$bin/ibp_tool" -c IBP_STATUS IBP_ST_VERSION $h $port 30
    t ibp_tool_ridlist "$bin/ibp_tool" -c IBP_STATUS IBP_ST_RES $h $port 30
    grep -aqx "$rid" "$HT_OUT/ibp_ibp_tool_ridlist.out" || echo "  WRONG: the RID list doesn't have RID $rid"

    #** An allocation of its own for the probe, the warm and the remove
    t ibp_tool_alloc "$bin/ibp_tool" -c IBP_ALLOCATE $h $port $rid IBP_SOFT IBP_BYTEARRAY 600 4096 30
    mcap=$(awk '/^Manage cap:/ {print $3}' "$HT_OUT/ibp_ibp_tool_alloc.out"); rcap=$(awk '/^Read cap:/ {print $3}' "$HT_OUT/ibp_ibp_tool_alloc.out")
    [ -n "$mcap" ] || { echo "  WRONG: ibp_tool didn't make an allocation"; return; }
    t ibp_tool_probe "$bin/ibp_tool" -c IBP_MANAGE IBP_PROBE "$mcap" 30
    grep -aq "^Read ref count" "$HT_OUT/ibp_ibp_tool_probe.out" || echo "  WRONG: the probe didn't find the allocation"
    t ibp_rid_bulk_warm "$bin/ibp_rid_bulk_warm" --depot $h $port $rid "$mcap"
    grep -aq "FINISHED: good=1 failed=0" "$HT_OUT/ibp_ibp_rid_bulk_warm.out" || echo "  WRONG: the warm didn't succeed: $(tail -1 "$HT_OUT/ibp_ibp_rid_bulk_warm.out")"
    t ibp_tool_remove "$bin/ibp_tool" -c IBP_MANAGE IBP_DECR "$mcap" IBP_READCAP 30
    "$bin/ibp_tool" -c IBP_MANAGE IBP_PROBE "$mcap" 30 > "$HT_OUT/ibp_ibp_tool_probe2.out" 2>&1
    grep -aq "IBP_E_CAP_NOT_FOUND" "$HT_OUT/ibp_ibp_tool_probe2.out" && echo "ibp_tool remove: the allocation is gone" || echo "  WRONG: the allocation is still there after the remove: $(head -1 "$HT_OUT/ibp_ibp_tool_probe2.out")"
}
toolbox() {
    echo "=== toolbox code on its own"
    local t p o x
    for t in range_stack_test que_test pigeon_test sl_test isl_test dnsc_test lru_model_test inip_test varint_test direct_io_test; do
        p=$HT_BUILD/$t; o=$HT_OUT/$t.out
        if [ -x "$p" ]; then
            echo "$t: $(timeout 60 "$p" > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: ' "$o" | head -2 | tr '\n' ' ')")"
            grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
        else
            echo "$t: SKIP (not built: configure LStore with -DBUILD_TESTS=ON)"
        fi
    done

    #** notify_test makes its logs in a directory of its own under $HT_OUT
    o=$HT_OUT/notify_test.out
    if p=$(ht_prog notify_test); then
        x=$HT_OUT/notify_test.d; rm -rf "${x:?}"; mkdir -p "$x"
        echo "notify_test: $(ASAN_OPTIONS=$ASAN_OPTIONS:detect_leaks=1 timeout 60 "$p" "$x" > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: |SUMMARY: ' "$o" | head -2 | tr '\n' ' ')")"
        grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
        rm -rf "${x:?}"
    fi

    o=$HT_OUT/thread_pool_test.out
    if p=$(ht_prog thread_pool_test); then
        echo "thread_pool_test: $(timeout 120 "$p" > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: ' "$o" | head -2 | tr '\n' ' ')")"
        grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
    fi

    #** test_que: 4 producers and 4 consumers with dt 0, then 8 and 2 with bulk calls and TBX_QUE_BLOCK (123456789)
    p=$HT_BUILD/test_que; o=$HT_OUT/test_que.out
    for x in "--que 16 --dt 0 --np 4 --nc 4 --ntasks 200000" "--que 3 --dt 123456789 --np 8 --nc 2 --np_bulk 2 --nc_bulk 3 --ntasks 100000"; do
        if [ -x "$p" ]; then
            echo "test_que $x: $(timeout 120 "$p" $x > "$o" 2>&1; echo "rc=$? $(grep -aE 'SUCCESS|ERROR|Sanitizer: ' "$o" | head -2 | tr '\n' ' ')")"
        else
            echo "test_que: SKIP (not built: configure LStore with -DBUILD_TESTS=ON)"
            break
        fi
    done
}
counters() {
    echo "=== cache counters"
    echo "hit_test: $(timeout 300 "$HT_BIN/hit_test" -c "$HT_CFG" @:$HT_NORMAL/hit_test_$HT_TAG.tmp 2>&1 | grep RESULT)"
    echo "ppage_test: $(timeout 300 "$HT_BIN/ppage_test" -c "$HT_CFG" --ini-hint-replace cache-amp-cluster/ppages=16 @:$HT_NORMAL/ppage_test_$HT_TAG.tmp 2>&1 | grep RESULT)"
    for x in "" "--ini-hint-replace cache-amp-cluster/ppages=16" "$DIRECT"; do
        echo "user_test ${x:-default}: $(timeout 300 "$HT_BIN/user_test" -c "$HT_CFG" $x @:$HT_NORMAL/user_test_$HT_TAG.tmp 2>&1 | grep RESULT)"
    done
    ht_lio lio_rm @:$HT_NORMAL/user_test_$HT_TAG.tmp @:$HT_NORMAL/hit_test_$HT_TAG.tmp @:$HT_NORMAL/ppage_test_$HT_TAG.tmp > /dev/null 2>&1
}
rw() {
    echo "=== lio_rw_test"
    [ -f "$HT_RW_PARAMS" ] || { echo "skipped: no $HT_RW_PARAMS"; return; }
    t() { local l=$HT_OUT/rw_$1.log; shift; local s=$SECONDS
          (cd "$(dirname "$HT_RW_PARAMS")" && timeout 500 "$HT_LIO_BIN/lio_rw_test" -d 1 -log "$l" -c "$HT_CFG" "$@" -params "$HT_RW_PARAMS" > "${l%.log}.out" 2>&1); local e=$?
          echo "lio_rw_test $*: exit=$e PASSED=$(grep -c PASSED "$l") FAILED=$(grep -c FAILED "$l") DIFFER=$(grep -c DIFFER "$l") ERR=$(grep -cE 'beyond EOF|WRITE_ERROR|Unable to move' "$l") ASAN=$(grep -c AddressSanitizer "${l%.log}.out") took $((SECONDS-s))s"; }
    t wq_stream $ON -wq; t aio_stream $ON -aio; t aio -aio; t wq -wq
}

for p in race_test append_test open_test posix_test wrap_test wfifo_test hit_test ppage_test user_test sym_test psym_test; do ht_prog $p > /dev/null || exit 1; done
sections=("$@"); [ ${#sections[@]} -eq 0 ] && sections=(symlinks race append open wrapper fuse cache crypt linear net mq gop ibp toolbox counters rw)
t0=$SECONDS
for s in "${sections[@]}"; do
    declare -F "$s" > /dev/null || { echo "No section $s"; exit 1; }
    $s
done
[ -n "$HT_SERVER_LOG" ] && echo "server sanitizer errors: $(grep -c 'ERROR: AddressSanitizer' "$HT_SERVER_LOG")"
echo "run_io.sh done in $(( (SECONDS-t0)/60 )) minutes"
