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
#**             wrapping, rr_size from the config and no keys in the log); depot_unit (depot code with no depot: offset
#**             and length overflows and alias offsets refused, activity log locks balanced when writes fail, only the
#**             RID part of a key in copy records, print_alog's readers on a RID list with a gap and codes past its
#**             tables, RID picks never read-only, pending attaches refused twice or during a detach, references held
#**             by lookups and iterators, [access_control] lists: exact prefix masks, a bare address is /32, bad
#**             entries stop the depot, send_stats on a 4-entry history (also with a 0.0.0.0 1st interface named as
#**             the host): empty, wrapped and filtered replies stay in
#**             the table and list the newest first); depot_iface (a throwaway depot on 2 of this host's addresses accepts
#**             internal commands through both and exits cleanly, alloc_locks = 7 works and shows in get_config,
#**             eject_timeout is spelled right in get_config, 70 aborted encryption handshakes don't use up its threads; no
#**             interfaces or alloc_locks < 1 stops it); depot_alog (activity log
#**             transfers: sent files removed only when the fake log server acks them); depot_alog_restart (a depot
#**             killed with 3 threads and restarted with 200 sizes its activity log for 200); depot_eject (a RID that
#**             fails its health check is unmounted and given to the eject script, the depot still exits 0 on
#**             SIGQUIT, and a depot that can't bind its port exits 1); lio_depot_health against
#**             fake depots (hung and missing RIDs and a hung
#**             depot are reported, in a bounded time); if $HT_IBP_DEPOT is set ("host port rid" of a
#**             scratch depot), ibp_perf (plain, -proxy, -network_chksum), ibp_copyperf, and ibp_tool's version,
#**             allocate, probe and remove with ibp_rid_bulk_warm on the allocation, all exiting cleanly, depot_req
#**             (alias reads stay in the alias, bad alias ranges, huge reads, a -5 duration, set_mode 8, set_mode on an
#**             unmounted RID, force_rebuild -1 and a bad undelete duration refused, a huge timeout answered, the
#**             version's References count and the hidden password in get_config), depot_stats (the stats status
#**             command lists finished transfers, a future start time gives none, a 0 start time is refused, the
#**             depot keeps answering), depot_hist (get_alloc shows an IBP_INCR record's ref counts and an alias
#**             manage probe's alias offset and size), depot_acl (set_mode, get_corrupt
#**             and get_config refused from another of this host's addresses, set_mode and get_corrupt accepted from
#**             the depot's own), depot_copy (with 2 fake remote depots: same depot copies stay inside aliases,
#**             an alias past the data probes empty, no alias of an alias, append pulls can't start outside an
#**             alias, a remote's -63 after a push is passed on, a pull that pauses 4 s keeps its data in order,
#**             merge/rename/alias allocate refused with manage off, get_chksum/validate refused with reads off and
#**             validate+correct and copies into the RID with writes off, a missing ID doesn't hold its lock slot,
#**             1 block get_chksum sends the MD5, a remote that splits its reply lines still gives -63 for a push
#**             and in order data for a pull, get_version puts split reply lines back together, and with $HT_IBP_DEPOT_DIR a failed copy from a corrupted source
#**             closes its files and a corrupted block isn't corrected with writes off) and lio_depot_health on the
#**             depot
#**             with no problems; if
#**             $HT_IBP_DEPOT_DIR is also set (the RID's data directory on this host), osd_chksum (disk checksummed
#**             allocations with a corrupted block are caught by a read right after the 1st block was verified, which
#**             raises the RID's corrupt count and fails, after which the allocation is refused, and by validate, also in a partial last block)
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
    o=$HT_OUT/depot_unit.out
    if p=$(ht_prog depot_unit); then
        x=$HT_OUT/depot_unit.d; rm -rf "${x:?}"; mkdir -p "$x"
        echo "depot_unit: $(timeout 60 "$p" "$x" > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: ' "$o" | head -2 | tr '\n' ' ')")"
        grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
        rm -rf "${x:?}"
    fi
    depot_health_fake
    depot_iface
    depot_alog
    depot_alog_restart
    depot_eject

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

    #** The depot's refusals of bad requests.  It makes and removes its own allocation
    o=$HT_OUT/depot_req.out
    if p=$(ht_prog depot_req); then
        echo "depot_req: $(timeout 120 "$p" $h $port $rid > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: ' "$o" | head -2 | tr '\n' ' ')")"
        grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
    fi

    depot_stats $h $port $rid
    depot_hist $h $port $rid
    depot_acl $h $port $rid
    depot_copy $h $port $rid

    #** lio_depot_health's I/O test on the depot, with small sizes so it takes a few seconds
    o=$HT_OUT/depot_health.out
    timeout 120 "$HT_LIO_BIN/lio_depot_health" --depot $h $port --quick --rounds 2 --size 64Ki --min-rid-size 1 --timeout 30 --time 60 --show-rids > "$o" 2>&1; rc=$?
    nsan=$(grep -ac 'ERROR: AddressSanitizer' "$o")
    x=$(grep -aoE "Finished all 2 rounds: [0-9]+" "$o" | awk '{print $NF}')
    echo "lio_depot_health: rc=$rc sanitizer=$nsan $(grep -aE '^Problems:' "$o")"
    grep -aqE "^Depots: 1 +Up: 1 " "$o" || echo "  WRONG: the depot isn't reported up: $(grep -aE '^Depots:' "$o")"
    [ "${x:-0}" -ge 1 ] || echo "  WRONG: no RID finished its rounds: $(grep -aE '^RIDs tested:' "$o")"
    grep -aE "^[^ ]+ +$rid +[0-9]" "$o" > /dev/null || echo "  WRONG: RID $rid has no times"

    #** Disk checksums.  It corrupts its own allocations' files in the RID's data directory, so the depot has to be local
    [ -n "$HT_IBP_DEPOT_DIR" ] || { echo "osd_chksum: SKIP (set HT_IBP_DEPOT_DIR to the RID's data directory on this host to run it)"; return; }
    o=$HT_OUT/osd_chksum.out
    if p=$(ht_prog osd_chksum); then
        echo "osd_chksum: $(timeout 120 "$p" $h $port $rid "$HT_IBP_DEPOT_DIR" > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: ' "$o" | head -2 | tr '\n' ' ')")"
        grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
    fi
}
#** Internal commands are local only.  set_mode, get_corrupt and get_config are sent from another of this host's
#** addresses, which the depot doesn't count as its own, and have to be refused, while the version still answers and
#** the depot's own address is accepted.  A refused command gets just the one -43: the ACL is checked before the
#** arguments are parsed, so a set_mode with a bad mode and an attach naming a 600 byte snap get no parse error and
#** allocate nothing.  It assumes the depot's config doesn't name internal_rid_set_mode or internal_get_corrupt in
#** [access_control].  The attach is for RID 0, which the attach parser always refuses, so even a depot that let
#** other hosts attach couldn't act on it.  Detach isn't sent
depot_acl() {
    local h=$1 port=$2 rid=$3 o=$HT_OUT/depot_acl.out
    python3 - "$h" "$port" "$rid" > "$o" 2>&1 <<'PYEOF'
import socket, subprocess, sys
h, port, rid = sys.argv[1], int(sys.argv[2]), sys.argv[3]
depot = socket.getaddrinfo(h, port, socket.AF_INET, socket.SOCK_STREAM)[0][4][0]
addrs = [l.split()[3].split("/")[0] for l in subprocess.run(["ip", "-4", "-o", "addr", "show"], capture_output=True, text=True).stdout.splitlines()]
other = [a for a in addrs if (a != depot) and not a.startswith("127.")]
if not other:
    print("SKIP: no address on this host other than the depot's %s to send from" % depot); sys.exit(0)
def cmd(src, c):
    try:
        s = socket.socket(); s.settimeout(10); s.bind((src, 0)); s.connect((depot, port)); s.sendall(c.encode())
        r = s.recv(4096).decode(errors="replace"); s.close()
        return r.split("\n")[0].split()[0] if r.strip() else "(closed)"
    except Exception as e:
        return "ERR(%s)" % e
def replies(src, c):
    #** Every status line until the depot closes the connection or goes quiet, without its -66 backoff notices
    try:
        s = socket.socket(); s.settimeout(1.5); s.bind((src, 0)); s.connect((depot, port)); s.sendall(c.encode())
        buf = ""
        try:
            while True:
                d = s.recv(4096)
                if not d: break
                buf += d.decode(errors="replace")
        except socket.timeout:
            pass
        s.close()
        return " ".join(l.split()[0] for l in buf.split("\n") if l.strip() and not l.startswith("-66")) or "(closed)"
    except Exception as e:
        return "ERR(%s)" % e
nwrong = 0
def want(what, got, ok):
    global nwrong
    print("%s %s: %s" % ("ok   " if got == ok else "WRONG", what, got if got == ok else "%s, wanted %s" % (got, ok)))
    if got != ok: nwrong += 1
src = other[0]
print("depot %s, other address %s" % (depot, src))
want("version from %s answers" % src, cmd(src, "1 4 5 10\n"), "1")
want("set_mode from %s refused" % src, cmd(src, "1 90 %s 7 10\n" % rid), "-43")
want("get_corrupt from %s refused" % src, cmd(src, "1 93 %s 10\n" % rid), "-43")
want("get_config from %s refused" % src, cmd(src, "1 94 10\n"), "-43")
want("set_mode with a bad mode from %s gets only -43" % src, replies(src, "1 90 %s 8 10\n" % rid), "-43")
want("attach naming a 600 byte snap from %s gets only -43" % src, replies(src, "1 91 0 0 %s 10 0\n" % ("S" * 600)), "-43")
want("set_mode from the depot's address accepted", cmd(depot, "1 90 %s 7 10\n" % rid), "1")
want("get_corrupt from the depot's address accepted", cmd(depot, "1 93 %s 10\n" % rid), "1")
print("RESULT: %s (%d wrong of 8)" % ("PASS" if nwrong == 0 else "FAIL", nwrong))
PYEOF
    echo "depot_acl: rc=$? $(grep -aE '^(RESULT|SKIP)' "$o")"
    grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
}
#** The stats status command (1 4 RID 4 start_time timeout), sent after depot_req so the depot has finished transfers.
#** Since time 1 the reply has to be the depot's time, at least one transfer line (src dst start end nbytes id 1,
#** start <= end <= now) and a blank line.  Asking for transfers newer than a time in the future gives just the time
#** and the blank line, a start time of 0 is refused with -21, and the depot still answers a version request after
#** Manage history records read back with get_alloc (internal_get_alloc, so the depot has to take local commands
#** from here): an allocation with its read count raised by IBP_INCR has to show "read refs=2 write refs=0" (a new
#** allocation has no write references), and a
#** probe through the manage cap of an alias at 512-767 has to record the alias offset and size (512, 256)
depot_hist() {
    local h=$1 port=$2 rid=$3 o=$HT_OUT/depot_hist.out t=$HT_BUILD/src/ibp/ibp_tool g=$HT_BUILD/src/ibp-server/get_alloc mc mid aid r nw=0
    : > "$o"
    want() { echo "$([ "$2" = 1 ] && echo "ok   " || echo WRONG) $1: $3" >> "$o"; [ "$2" = 1 ] || nw=$((nw+1)); }
    "$t" -c IBP_ALLOCATE $h $port $rid IBP_SOFT IBP_BYTEARRAY 600 4096 30 > "$o.alloc" 2>&1
    mc=$(awk '/^Manage cap:/ {print $3}' "$o.alloc"); rm -f "$o.alloc"
    if [ -z "$mc" ]; then
        echo "depot_hist: RESULT: FAIL (the allocation failed)"; return
    fi
    mid=$(echo "$mc" | awk -F/ '{print $(NF-1)}')
    "$t" -c IBP_MANAGE IBP_INCR "$mc" IBP_READCAP 30 > /dev/null 2>&1
    r=$("$g" $h $port $rid $mid 2>&1 | grep -a "IBP_INCR" | head -1)
    want "an IBP_INCR record shows the ref counts" $(echo "$r" | grep -q "\* read refs=2 write refs=0 \* 4096 \* - \* -" && echo 1 || echo 0) "$(echo "${r:-no IBP_INCR line}" | sed 's/.*IBP_MANAGE/IBP_MANAGE/' | tr -s ' ' | cut -c1-90)"
    aid=$(python3 - "$h" "$port" "$mc" <<'PYEOF'
import socket, sys
h, port, cap = sys.argv[1], int(sys.argv[2]), sys.argv[3]
def cmd(c):
    s = socket.create_connection((h, port), timeout=10); s.sendall(c.encode()); r = s.recv(4096).decode(errors="replace"); s.close(); return r
path = cap.split("://", 1)[1].split("/", 1)[1]
r = cmd("1 14 %s %s 512 256 0 30\n" % (path.split("/")[0], path.split("/")[1]))     #** IBP_ALIAS_ALLOCATE at 512-767
caps = [w for w in r.split() if w.endswith("/MANAGE")]
if caps:
    ap = caps[0].split("://", 1)[1].split("/", 1)[1]
    cmd("1 15 %s %s 40 30\n" % (ap.split("/")[0], ap.split("/")[1]))              #** IBP_ALIAS_MANAGE IBP_PROBE
    print(ap.split("/")[1])
PYEOF
)
    if [ -n "$aid" ]; then
        r=$("$g" $h $port $rid $aid 2>&1 | grep -a "IBP_ALIAS_MANAGE" | head -1)
        want "an alias manage probe records the alias offset and size" $(echo "$r" | grep -q "IBP_PROBE *\* 512 \* 256 \*" && echo 1 || echo 0) "$(echo "${r:-no IBP_ALIAS_MANAGE line}" | sed 's/.*IBP_ALIAS_MANAGE/IBP_ALIAS_MANAGE/' | tr -s ' ' | cut -c1-90)"
    else
        want "an alias manage probe records the alias offset and size" 0 "the alias wasn't made"
    fi
    "$t" -c IBP_MANAGE IBP_DECR "$mc" IBP_READCAP 30 > /dev/null 2>&1
    "$t" -c IBP_MANAGE IBP_DECR "$mc" IBP_READCAP 30 > /dev/null 2>&1
    echo "depot_hist: RESULT: $([ $nw = 0 ] && echo PASS || echo FAIL) ($nw wrong of 2)"
    grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
}
depot_stats() {
    local h=$1 port=$2 rid=$3 o=$HT_OUT/depot_stats.out
    python3 - "$h" "$port" "$rid" > "$o" 2>&1 <<'PYEOF'
import socket, sys, time
h, port, rid = sys.argv[1], int(sys.argv[2]), sys.argv[3]
def ask(c):
    #** The whole reply: up to its ending blank line, or until the depot closes or goes quiet for 10 s
    s = socket.create_connection((h, port), timeout=10); s.sendall(c.encode())
    buf = b""
    try:
        while not buf.endswith(b"\n\n"):
            d = s.recv(65536)
            if not d: break
            buf += d
    except socket.timeout:
        pass
    s.close()
    return buf.decode(errors="replace")
def parse(r):
    #** Returns (time, transfer lines, problem)
    if not r.endswith("\n\n"): return (None, [], "no blank line at the end: %r" % r[-60:])
    lines = r[:-2].split("\n")
    try:
        t = int(lines[0])
    except ValueError:
        return (None, [], "1st line isn't a time: %r" % lines[0][:60])
    if abs(t - time.time()) > 300: return (t, [], "time %d is off by %d s" % (t, t - time.time()))
    rows = []
    for l in lines[1:]:
        f = l.split()
        if (len(f) != 7) or (f[6] != "1") or not all(x.lstrip("-").isdigit() for x in f[2:6]):
            return (t, rows, "bad transfer line: %r" % l[:80])
        if not (int(f[2]) <= int(f[3]) <= t + 5): return (t, rows, "bad times in %r" % l[:80])
        rows.append(f)
    return (t, rows, None)
nwrong = 0
def want(what, ok, got):
    global nwrong
    print("%s %s: %s" % ("ok   " if ok else "WRONG", what, got))
    if not ok: nwrong += 1
t, rows, bad = parse(ask("1 4 %s 4 1 30\n" % rid))
want("stats since time 1 lists the finished transfers", (bad is None) and (len(rows) > 0), bad or "%d transfer lines" % len(rows))
t, rows, bad = parse(ask("1 4 %s 4 %d 30\n" % (rid, int(time.time()) + 100000)))
want("stats newer than a future time is just the time", (bad is None) and (len(rows) == 0), bad or "%d transfer lines" % len(rows))
r = ask("1 4 %s 4 0 30\n" % rid).split("\n")[0].strip()
want("stats with a start time of 0 is refused with -21", r == "-21", r or "(closed)")
r = ask("1 4 5 10\n").split("\n")[0].split()
want("the depot still answers a version request", (len(r) > 0) and (r[0] == "1"), " ".join(r[:2]) or "(closed)")
print("RESULT: %s (%d wrong of 4)" % ("PASS" if nwrong == 0 else "FAIL", nwrong))
PYEOF
    echo "depot_stats: rc=$? $(grep -aE '^RESULT' "$o")"
    grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
}
#** Copies, aliases, RID modes and allocation locks, with 3 fake remote depots (one pauses 4 s mid-transfer, one sends
#** each reply line in 2 pieces 0.3 s apart).  With $HT_IBP_DEPOT_DIR set the depot is on this host: its PID is found
#** from its port for the open file checks.  get_version is also run against the splitting fake: the depot admin
#** tools have to put the reply lines back together, print the version line and exit 0
depot_copy() {
    local h=$1 port=$2 rid=$3 o=$HT_OUT/depot_copy.out f0=$HT_OUT/fake_remote0.out f4=$HT_OUT/fake_remote4.out
    local fs=$HT_OUT/fake_remote_split.out gv=$HT_OUT/get_version_split.out
    local p fp0 fp4 fps p0 p4 ps i rc dpid="" extra=""
    p=$(ht_prog depot_copy) || return
    python3 "$HT_HOME/fake_remote.py" 0 > "$f0" 2>&1 < /dev/null & fp0=$!
    python3 "$HT_HOME/fake_remote.py" 4 > "$f4" 2>&1 < /dev/null & fp4=$!
    python3 "$HT_HOME/fake_remote.py" 0 0.3 > "$fs" 2>&1 < /dev/null & fps=$!
    for i in $(seq 1 50); do grep -q PORT "$f0" && grep -q PORT "$f4" && grep -q PORT "$fs" && break; sleep 0.1; done
    p0=$(awk '/^PORT/{print $2}' "$f0"); p4=$(awk '/^PORT/{print $2}' "$f4"); ps=$(awk '/^PORT/{print $2}' "$fs")
    if [ -n "$HT_IBP_DEPOT_DIR" ]; then
        dpid=$(ss -ltnpH "sport = :$port" 2>/dev/null | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2)
        [ -n "$dpid" ] && extra="$HT_IBP_DEPOT_DIR $dpid"
    fi
    if [ -z "$p0" ] || [ -z "$p4" ] || [ -z "$ps" ]; then
        echo "depot_copy: WRONG: the fake remote depots didn't start"
    else
        echo "depot_copy: $(timeout 180 "$p" $h $port $rid $p0 $p4 $ps $extra > "$o" 2>&1; echo "rc=$? $(grep -aE 'RESULT|Sanitizer: ' "$o" | head -2 | tr '\n' ' ')")"
        grep -aE "WRONG|SKIP" "$o" | head -${LINES_MAX:-3} | cut -c1-160
        timeout 30 "$HT_BUILD/src/ibp-server/get_version" localhost $ps 5 > "$gv" 2>&1 < /dev/null; rc=$?
        if [ $rc = 0 ] && grep -qx "fake_remote version" "$gv" && ! grep -qa "Sanitizer: " "$gv"; then
            echo "get_version with split reply lines: rc=0 RESULT: PASS"
        else
            echo "get_version with split reply lines: rc=$rc RESULT: FAIL WRONG: $(tr '\n' '|' < "$gv" | cut -c1-120)"
        fi
    fi
    kill $fp0 $fp4 $fps 2> /dev/null; wait $fp0 $fp4 $fps 2> /dev/null
}
#** A throwaway depot of its own (a 10 MB RID in $HT_OUT, a free port, a random password that's never printed) on 2
#** interfaces: this host's address and another of its addresses.  Every interface is the depot's own, so get_config
#** and set_mode sent from each address through its interface have to be accepted, and the depot has to exit 0 with
#** no sanitizer report on SIGQUIT.  Its [access_control] sets ibp_load and ibp_write, which several commands share:
#** get_config has to list each of them once.  The same RID on 0.0.0.0 has to accept get_config from each of this
#** host's 2 addresses and 127.0.0.1 and exit 0 with no sanitizer report.  5 configs have to stop at startup with
#** their messages: an interfaces list with no entries (";;"), an interface hostname that can't be resolved
#** (nosuchhost.invalid), an [access_control] key that isn't a command name (ibp_read), a 2nd [access_control] group,
#** and a key given twice (ibp_allocate).  Skipped when the host has only 1 address
depot_iface() {
    local x=$HT_OUT/depot_iface.d o=$HT_OUT/depot_iface.out a b port pw i up dp rc w="" srv=$HT_BUILD/src/ibp-server
    a=$(getent ahostsv4 "$(hostname)" | awk 'NR==1 {print $1}')
    b=$(ip -4 -o addr show | awk '{split($4, s, "/"); print s[1]}' | grep -v "^127\." | grep -vx "$a" | head -1)
    [ -n "$a" ] && [ -n "$b" ] || { echo "depot_iface: SKIP (no 2nd address on this host)"; return; }
    rm -rf "${x:?}"; mkdir -p "$x/dev" "$x/db"
    "$srv/mkfs_resource" 9990 dir "$x/dev" "$x/db" 1 10 > "$x/mkfs.out" 2>&1 || { echo "depot_iface: WRONG: mkfs_resource failed: $(tail -1 "$x/mkfs.out")"; return; }
    port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("", 0)); print(s.getsockname()[1])')
    pw=$(python3 -c 'import secrets; print(secrets.token_hex(16))')
    mkconf() {   #** mkconf file interfaces [extra access_control lines] [extra server lines].  The RID is in $rd (default $x)
        ( umask 077; cat > "$1" <<CONFEOF
[server]
soft_fail = 1
threads = 64
port = $port
interfaces = $2
password = $pw
log_file = $x/ibp.log
activity_file = $x/act.log
rid_log = $x/rid.log
monitor_fname = $x/mon
monitor_enable = 0
db_env_loc = local
rid_eject_script = /bin/true
rid_eject_tmp_path = $x
${4:-}

[access_control]
default = open
ibp_load = $a/32
ibp_write = open
${3:-}

[resource 9990]
rid = 9990
max_duration = 2592000
resource_type = dir
device = ${rd:-$x}/dev
n_partitions = 1
mode = read,write,manage
max_size = 10
soft_size = 10
hard_size = 10
minfree_size = 10240
preallocate = 0

[db 9990]
loc = ${rd:-$x}/db
n_partitions = 1
CONFEOF
        ) }
    mkconf "$x/ibp.conf" "$a:$port;$b:$port" "" "alloc_locks = 7"
    (cd "$x" && exec "$srv/ibp_server" "$x/ibp.conf" > "$x/depot.out" 2>&1 < /dev/null) & dp=$!
    up=no
    for i in $(seq 1 240); do
        ss -ltnH "sport = :$port" | grep -q "$a:$port" && ss -ltnH "sport = :$port" | grep -q "$b:$port" && { up=yes; break; }
        kill -0 $dp 2> /dev/null || break; sleep 0.25
    done
    if [ $up = yes ]; then
        python3 - "$a" "$b" "$port" > "$o" 2>&1 <<'PYEOF'
import socket, sys
a, b, port = sys.argv[1], sys.argv[2], int(sys.argv[3])
def full(src, c):
    s = socket.socket(); s.settimeout(3); s.bind((src, 0)); s.connect((src, port)); s.sendall(c.encode()); buf = b""
    try:
        while True:
            d = s.recv(65536)
            if not d: break
            buf += d
            if b"\nEND" in buf: break
    except socket.timeout:
        pass
    s.close()
    return buf.decode(errors="replace")
def cmd(src, dst, c):
    try:
        s = socket.socket(); s.settimeout(10); s.bind((src, 0)); s.connect((dst, port)); s.sendall(c.encode())
        r = s.recv(4096).decode(errors="replace"); s.close()
        return r.split()[0] if r.strip() else "(closed)"
    except Exception as e:
        return "ERR(%s)" % e
nwrong = 0
for what, src, c in (("get_config", a, "1 94 10\n"), ("get_config", b, "1 94 10\n"), ("set_mode", a, "1 90 9990 7 10\n"), ("set_mode", b, "1 90 9990 7 10\n")):
    got = cmd(src, src, c)
    ok = (got == "1")
    if not ok: nwrong += 1
    print("%s %s from %s through %s:%d accepted: %s" % ("ok   " if ok else "WRONG", what, src, src, port, got if ok else got + ", wanted 1"))
cfg = full(a, "1 94 10\n").split("\n")
for key, val in (("ibp_load", a + "/32"), ("ibp_write", "open"), ("alloc_locks", "7"), ("eject_timeout", "35")):
    n = sum(1 for l in cfg if l.replace(" ", "") == key + "=" + val)
    if n != 1: nwrong += 1
    print("%s get_config lists %s = %s once: %d time(s)" % ("ok   " if n == 1 else "WRONG", key, val, n))
print("RESULT: %s (%d wrong of 8)" % ("PASS" if nwrong == 0 else "FAIL", nwrong))
PYEOF
        #** With alloc_locks = 7 an allocation has to be made, found by a probe and gone after its remove
        local t=$HT_BUILD/src/ibp/ibp_tool mc np ng
        "$t" -c IBP_ALLOCATE "$a" "$port" 9990 IBP_SOFT IBP_BYTEARRAY 600 4096 30 > "$x/alloc.out" 2>&1
        mc=$(awk '/^Manage cap:/ {print $3}' "$x/alloc.out")
        if [ -n "$mc" ]; then
            "$t" -c IBP_MANAGE IBP_PROBE "$mc" 30 > "$x/probe.out" 2>&1; np=$(grep -ac "^Read ref count" "$x/probe.out")
            "$t" -c IBP_MANAGE IBP_DECR "$mc" IBP_READCAP 30 > /dev/null 2>&1
            "$t" -c IBP_MANAGE IBP_PROBE "$mc" 30 > "$x/probe.out" 2>&1; ng=$(grep -ac "IBP_E_CAP_NOT_FOUND" "$x/probe.out")
        fi
        if [ -n "$mc" ] && [ "$np" = 1 ] && [ "$ng" = 1 ]; then
            echo "ok    allocate, probe and remove with alloc_locks = 7" >> "$o"
        else
            echo "WRONG allocate, probe and remove with alloc_locks = 7: cap ${mc:+made} probe found ${np:-0} gone ${ng:-0}" >> "$o"
            w="$w allocate/probe/remove failed with alloc_locks = 7;"
        fi
        rm -f "$x/alloc.out" "$x/probe.out"

        #** 70 clients that start the encryption handshake, take the depot's key and hang up, more than its 64
        #** threads: each has to give its thread back, so a version request still has to be answered after
        i=$(python3 - "$a" "$port" <<'PYEOF'
import socket, sys, os
a, port = sys.argv[1], int(sys.argv[2])
nkey = 0
for i in range(70):
    try:
        s = socket.socket(); s.settimeout(10); s.connect((a, port)); s.sendall(b"ENCYRPT:" + os.urandom(32))
        if len(s.recv(64)) > 0: nkey += 1
        s.close()
    except Exception:
        pass
try:
    s = socket.socket(); s.settimeout(10); s.connect((a, port)); s.sendall(b"1 4 5 10\n")
    r = s.recv(256).decode(errors="replace"); s.close(); r = r.split()[0] if r.strip() else "(closed)"
except Exception as e:
    r = "ERR(%s)" % e
print("%s %d" % (r, nkey))
PYEOF
)
        if [ "${i%% *}" = 1 ]; then
            echo "ok    a version request is answered after 70 aborted encryption handshakes (${i#* } got a key)" >> "$o"
        else
            echo "WRONG a version request after 70 aborted encryption handshakes got ${i%% *} (${i#* } got a key)" >> "$o"
            w="$w after 70 aborted encryption handshakes a version request got ${i%% *};"
        fi
    else
        echo "WRONG: the depot didn't listen on $a:$port and $b:$port" > "$o"
    fi
    kill -QUIT $dp 2> /dev/null; for i in $(seq 1 240); do kill -0 $dp 2> /dev/null || break; sleep 0.25; done
    kill -0 $dp 2> /dev/null && { kill -KILL $dp; w="$w the depot didn't exit on SIGQUIT;"; }
    wait $dp; rc=$?
    [ $rc = 0 ] || w="$w exit $rc on SIGQUIT;"
    grep -aq "ERROR: AddressSanitizer\|ERROR: LeakSanitizer" "$x/depot.out" && w="$w sanitizer: $(grep -a 'SUMMARY' "$x/depot.out" | head -1 | cut -c1-100);"

    #** Configs that have to stop it at startup, all started at once: no interfaces, an interface hostname that
    #** can't be resolved, an [access_control] key that isn't a command name, a 2nd [access_control] group and a key
    #** given twice, and alloc_locks of 0 and -3.  Each has to exit with an error before the 60 s timeout, with its message in its output.  Each
    #** has its own copy of the RID since the RIDs are mounted before the commands' ACLs are checked, and they use
    #** another port so the 0.0.0.0 depot below can run at the same time
    local bad="nointerfaces nohost badkey twogroups dupkey zerolocks neglocks" pids="" bpid m rd p2
    p2=$(python3 -c 'import socket; s=socket.socket(); s.bind(("", 0)); print(s.getsockname()[1])')
    for i in $bad; do mkdir -p "$x/$i"; cp -a "$x/dev" "$x/db" "$x/$i/"; done
    rd=$x/nointerfaces; mkconf "$x/nointerfaces.conf" ";;"
    rd=$x/nohost; mkconf "$x/nohost.conf" "nosuchhost.invalid:$p2"
    rd=$x/badkey; mkconf "$x/badkey.conf" "$a:$p2" "ibp_read = local"
    rd=$x/twogroups; mkconf "$x/twogroups.conf" "$a:$p2" "ibp_allocate = local"; printf '\n[access_control]\ndefault = open\n' >> "$x/twogroups.conf"
    rd=$x/dupkey; mkconf "$x/dupkey.conf" "$a:$p2" $'ibp_allocate = local\nibp_allocate = open'
    rd=$x/zerolocks; mkconf "$x/zerolocks.conf" "$a:$p2" "" "alloc_locks = 0"
    rd=$x/neglocks; mkconf "$x/neglocks.conf" "$a:$p2" "" "alloc_locks = -3"
    rd=""
    for i in $bad; do
        ( (timeout 60 "$srv/ibp_server" "$x/$i.conf" > "$x/depot_$i.out" 2>&1 < /dev/null; echo $? > "$x/depot_$i.rc") 2> /dev/null ) & pids="$pids $!"
    done

    #** On 0.0.0.0 it listens on every address, so each of this host's addresses and 127.0.0.1 are its own:
    #** get_config sent from each through itself has to be accepted, caps it makes have to name this host, and it
    #** has to exit 0 with no sanitizer report
    mkconf "$x/any.conf" "0.0.0.0:$port"
    (cd "$x" && exec "$srv/ibp_server" "$x/any.conf" > "$x/depot_any.out" 2>&1 < /dev/null) & dp=$!
    up=no
    for i in $(seq 1 240); do
        ss -ltnH "sport = :$port" | grep -q "0.0.0.0:$port" && { up=yes; break; }
        kill -0 $dp 2> /dev/null || break; sleep 0.25
    done
    if [ $up = yes ]; then
        for m in "$a" "$b" 127.0.0.1; do
            i=$(python3 - "$m" "$port" <<'PYEOF'
import socket, sys
try:
    s = socket.socket(); s.settimeout(10); s.bind((sys.argv[1], 0)); s.connect((sys.argv[1], int(sys.argv[2]))); s.sendall(b"1 94 10\n")
    r = s.recv(64).decode(errors="replace"); s.close(); print(r.split()[0] if r.strip() else "(closed)")
except Exception as e:
    print("ERR(%s)" % e)
PYEOF
)
            echo "$([ "$i" = 1 ] && echo "ok   " || echo WRONG) get_config from $m through 0.0.0.0:$port accepted: $i" >> "$o"
            [ "$i" = 1 ] || w="$w the 0.0.0.0 depot refused get_config from $m ($i);"
        done

        #** Caps from it have to name this host, not 0.0.0.0, through either address
        for m in "$a" 127.0.0.1; do
            "$HT_BUILD/src/ibp/ibp_tool" -c IBP_ALLOCATE "$m" "$port" 9990 IBP_SOFT IBP_BYTEARRAY 600 4096 30 > "$x/alloc.out" 2>&1
            i=$(awk '/^Manage cap:/ {print $3}' "$x/alloc.out")
            [ -n "$i" ] && "$HT_BUILD/src/ibp/ibp_tool" -c IBP_MANAGE IBP_DECR "$i" IBP_READCAP 30 > /dev/null 2>&1
            i=$(echo "$i" | sed -E 's|^ibp://([^/]*)/.*|\1|')
            echo "$([ "$i" = "$(hostname):$port" ] && echo "ok   " || echo WRONG) caps from the 0.0.0.0 depot through $m name $(hostname):$port: ${i:-no cap}" >> "$o"
            [ "$i" = "$(hostname):$port" ] || w="$w caps from the 0.0.0.0 depot through $m name ${i:-no cap}, not $(hostname):$port;"
        done
        rm -f "$x/alloc.out"
    else
        w="$w the 0.0.0.0 depot didn't listen;"
    fi
    kill -QUIT $dp 2> /dev/null; for i in $(seq 1 240); do kill -0 $dp 2> /dev/null || break; sleep 0.25; done
    kill -0 $dp 2> /dev/null && { kill -KILL $dp; w="$w the 0.0.0.0 depot didn't exit on SIGQUIT;"; }
    wait $dp; i=$?
    [ $i = 0 ] || w="$w the 0.0.0.0 depot exited $i on SIGQUIT;"
    grep -aq "ERROR: AddressSanitizer\|ERROR: LeakSanitizer" "$x/depot_any.out" && w="$w the 0.0.0.0 depot had a sanitizer report;"
    rm -f "$x/any.conf"

    for bpid in $pids; do wait $bpid; done
    for i in $bad; do
        case $i in
            nointerfaces) m="No interfaces";;
            nohost) m="Can't resolve the interface hostname nosuchhost.invalid";;
            badkey) m="key ibp_read isn't a command name";;
            twogroups) m="The config has 2 \[access_control\] groups";;
            dupkey) m="key ibp_allocate is given 2 times";;
            zerolocks) m="alloc_locks=0.  It must be at least 1.";;
            neglocks) m="alloc_locks=-3.  It must be at least 1.";;
        esac
        bpid=$(cat "$x/depot_$i.rc" 2> /dev/null)
        if [ "$bpid" = 0 ] || [ "$bpid" = 124 ] || [ -z "$bpid" ] || ! grep -aq "$m" "$x/depot_$i.out"; then
            w="$w the $i config didn't stop the depot at startup with \"$m\" (exit ${bpid:-none});"
        fi
        rm -f "$x/$i.conf"
    done
    echo "depot_iface: depot exit=$rc $(grep -aE '^(RESULT|WRONG)' "$o" | head -1)"
    grep -a WRONG "$o" | head -${LINES_MAX:-3} | cut -c1-160
    [ -n "$w" ] && echo "  WRONG:$w"
    rm -f "$x/ibp.conf" "$x/ibp0.conf"
}
#** Activity log reopened after a crash: a throwaway depot (own 10 MB RID, free port, random password that's never
#** printed, own activity log) runs with threads = 3 and is killed with SIGKILL, so its log is left marked bad with
#** room for 6 threads.  Restarted with threads = 200 it has to size the log for its own 400 threads: 40 connections
#** held open at once all have to be answered, it has to exit 0 on SIGQUIT with no sanitizer report, and print_alog
#** has to read open records with max_id 6 and then 400 with no errors
depot_alog_restart() {
    local x=$HT_OUT/depot_alog_restart.d srv=$HT_BUILD/src/ibp-server a port pw t dp i r w="" nw=0
    a=$(getent ahostsv4 "$(hostname)" | awk 'NR==1 {print $1}')
    [ -n "$a" ] || { echo "depot_alog_restart: SKIP (can't find this host's address)"; return; }
    rm -rf "${x:?}"; mkdir -p "$x/dev" "$x/db"
    "$srv/mkfs_resource" 9992 dir "$x/dev" "$x/db" 1 10 > "$x/mkfs.out" 2>&1 || { echo "depot_alog_restart: WRONG: mkfs_resource failed: $(tail -1 "$x/mkfs.out")"; return; }
    port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("", 0)); print(s.getsockname()[1])')
    pw=$(python3 -c 'import secrets; print(secrets.token_hex(16))')
    for t in 3 200; do
        ( umask 077; cat > "$x/ibp$t.conf" <<CONFEOF
[server]
soft_fail = 1
threads = $t
port = $port
interfaces = $a:$port
password = $pw
log_file = $x/ibp.log
activity_file = $x/act.log
rid_log = $x/rid.log
monitor_enable = 0
db_env_loc = local
rid_eject_script = /bin/true
rid_eject_tmp_path = $x

[access_control]
default = open

[resource 9992]
rid = 9992
max_duration = 2592000
resource_type = dir
device = $x/dev
n_partitions = 1
mode = read,write,manage
max_size = 10
soft_size = 10
hard_size = 10
minfree_size = 10240
preallocate = 0

[db 9992]
loc = $x/db
n_partitions = 1
CONFEOF
        )
    done
    want() { echo "$([ "$2" = 1 ] && echo "ok   " || echo WRONG) $1: $3" >> "$x/result.out"; [ "$2" = 1 ] || nw=$((nw+1)); }
    up() { for i in $(seq 1 240); do ss -ltnH "sport = :$port" | grep -q ":$port" && return 0; kill -0 $1 2> /dev/null || return 1; sleep 0.25; done; return 1; }
    : > "$x/result.out"

    #** 1st run with 3 threads, killed so the log is left marked bad
    (cd "$x" && exec "$srv/ibp_server" "$x/ibp3.conf" > "$x/depot3.out" 2>&1 < /dev/null) & dp=$!
    up $dp
    r=$(python3 -c 'import socket,sys; s=socket.create_connection((sys.argv[1], int(sys.argv[2])), timeout=10); s.sendall(b"1 4 5 10\n"); print(s.recv(64).split()[0].decode()); s.close()' "$a" "$port" 2>&1 | tail -1)
    want "the threads = 3 depot answers a version request" $([ "$r" = 1 ] && echo 1 || echo 0) "$r"
    kill -KILL $dp 2> /dev/null; wait $dp 2> /dev/null
    for i in $(seq 1 40); do ss -ltnH "sport = :$port" | grep -q ":$port" || break; sleep 0.25; done

    #** Restarted with 200 threads, 40 connections held open at once
    (cd "$x" && exec "$srv/ibp_server" "$x/ibp200.conf" > "$x/depot200.out" 2>&1 < /dev/null) & dp=$!
    up $dp
    r=$(python3 - "$a" "$port" 2>&1 <<'PYEOF'
import socket, sys
socks, ok = [], 0
for i in range(40):
    try:
        s = socket.create_connection((sys.argv[1], int(sys.argv[2])), timeout=10); s.sendall(b"1 4 5 10\n")
        if s.recv(64).split()[0] == b"1": ok += 1
        socks.append(s)                      #** Kept open so each holds its own thread slot
    except Exception:
        pass
for s in socks: s.close()
print(ok)
PYEOF
)
    r=$(echo "$r" | tail -1)
    want "after the restart with 200 threads 40 open connections are answered" $([ "$r" = 40 ] && echo 1 || echo 0) "$r of 40"
    kill -0 $dp 2> /dev/null || w="$w the threads = 200 depot died;"
    kill -QUIT $dp 2> /dev/null; for i in $(seq 1 240); do kill -0 $dp 2> /dev/null || break; sleep 0.25; done
    kill -0 $dp 2> /dev/null && { kill -KILL $dp; w="$w the threads = 200 depot didn't exit on SIGQUIT;"; }
    wait $dp; i=$?
    [ $i = 0 ] || w="$w the threads = 200 depot exited $i;"
    grep -aq "ERROR: AddressSanitizer" "$x/depot200.out" && w="$w the threads = 200 depot had a sanitizer report: $(grep -a 'SUMMARY' "$x/depot200.out" | head -1 | cut -c1-100);"

    #** The log has to read back: the 1st run's open record, then the restart's with its own size
    "$srv/print_alog" "$x/act.log" > "$x/print.out" 2>&1; i=$?
    r=$(grep -a "CMD:OPEN" "$x/print.out" | sed 's/.*max_id=\([0-9]*\).*/\1/' | tr '\n' ' ' | sed 's/ $//')
    want "print_alog reads open records with max_id 6 then 400" $([ "$r" = "6 400" ] && [ $i = 0 ] && echo 1 || echo 0) "max_id ${r:-none}, rc=$i"
    r=$(grep -aciE "error|invalid" "$x/print.out")
    want "print_alog reports no errors" $([ "$r" = 0 ] && echo 1 || echo 0) "$r error lines"
    [ $nw = 0 ] || w="$w $nw wrong;"
    echo "depot_alog_restart: $([ -z "$w" ] && echo "RESULT: PASS (0 wrong of 4)" || echo "RESULT: FAIL WRONG:$w")"
    grep -a WRONG "$x/result.out" | head -${LINES_MAX:-3} | cut -c1-160
    rm -f "$x/ibp3.conf" "$x/ibp200.conf"
}

#** depot_eject: a throwaway depot (own RID 9993, free port, random password never printed, own activity log) checks
#** its RID every second.  Its data directory is made read-only so the check fails, and the RID has to be ejected:
#** unmounted, the eject script run with the RID listed as bad, and the depot has to exit 0 on SIGQUIT.  Meanwhile a
#** 2nd depot (own RID 9994) on the same port can't bind and has to exit 1.
depot_eject() {
    local x=$HT_OUT/depot_eject.d srv=$HT_BUILD/src/ibp-server a port pw dp bp i r w="" nw=0 n
    a=$(getent ahostsv4 "$(hostname)" | awk 'NR==1 {print $1}')
    [ -n "$a" ] || { echo "depot_eject: SKIP (can't find this host's address)"; return; }
    [ "$(id -u)" != 0 ] || { echo "depot_eject: SKIP (as root a read-only directory doesn't make the check fail)"; return; }
    chmod -R u+w "$x" 2> /dev/null; rm -rf "${x:?}"
    for n in 9993 9994; do
        mkdir -p "$x/dev$n" "$x/db$n"
        "$srv/mkfs_resource" $n dir "$x/dev$n" "$x/db$n" 1 10 > "$x/mkfs$n.out" 2>&1 || { echo "depot_eject: WRONG: mkfs_resource failed: $(tail -1 "$x/mkfs$n.out")"; return; }
    done
    port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("", 0)); print(s.getsockname()[1])')
    pw=$(python3 -c 'import secrets; print(secrets.token_hex(16))')
    printf '#!/bin/sh\ncp "$1" %s/eject_list\n' "$x" > "$x/eject.sh"; chmod 700 "$x/eject.sh"
    for n in 9993 9994; do
        ( umask 077; cat > "$x/ibp$n.conf" <<CONFEOF
[server]
soft_fail = 1
threads = 16
port = $port
interfaces = $a:$port
password = $pw
log_file = $x/ibp$n.log
log_level = 5
activity_file = $x/act$n.log
rid_log = $x/rid$n.log
monitor_enable = 0
db_env_loc = local
rid_check_interval = 1
eject_timeout = 1
rid_eject_script = $x/eject.sh
rid_eject_tmp_path = $x

[access_control]
default = open

[resource $n]
rid = $n
max_duration = 2592000
resource_type = dir
device = $x/dev$n
n_partitions = 1
mode = read,write,manage
max_size = 10
soft_size = 10
hard_size = 10
minfree_size = 10240
preallocate = 0

[db $n]
loc = $x/db$n
n_partitions = 1
CONFEOF
        )
    done
    want() { echo "$([ "$2" = 1 ] && echo "ok   " || echo WRONG) $1: $3" >> "$x/result.out"; [ "$2" = 1 ] || nw=$((nw+1)); }
    : > "$x/result.out"

    (cd "$x" && exec "$srv/ibp_server" "$x/ibp9993.conf" > "$x/depot9993.out" 2>&1 < /dev/null) & dp=$!
    for i in $(seq 1 240); do ss -ltnH "sport = :$port" | grep -q ":$port" && break; kill -0 $dp 2> /dev/null || break; sleep 0.25; done
    kill -0 $dp 2> /dev/null || { echo "depot_eject: WRONG: the depot didn't start: $(tail -1 "$x/depot9993.out")"; return; }

    #** The 2nd depot runs while the 1st ejects its RID
    (cd "$x" && exec timeout 60 "$srv/ibp_server" "$x/ibp9994.conf" > "$x/depot9994.out" 2>&1 < /dev/null) & bp=$!
    find "$x/dev9993" -type d -exec chmod a-w {} +   #** The health check can't make its test file any more
    for i in $(seq 1 240); do [ -s "$x/eject_list" ] && break; kill -0 $dp 2> /dev/null || break; sleep 0.25; done
    chmod -R u+w "$x/dev9993"
    wait $bp; i=$?
    r=$(grep -ac "ERROR binding" "$x/depot9994.out")
    want "a 2nd depot on the same port exits 1 with the bind error" $([ $i = 1 ] && [ "$r" -ge 1 ] && echo 1 || echo 0) "exit $i, $r bind error lines"

    r=$(grep -a "|9993|DETACH|" "$x/rid9993.log" 2> /dev/null | head -1 | cut -d'|' -f4)
    want "the failed RID is unmounted" $([ "$r" = SUCCESS ] && echo 1 || echo 0) "DETACH ${r:-not in the rid log}"
    r=$([ -f "$x/eject_list" ] && tr '\n' ' ' < "$x/eject_list")
    want "the eject script gets the RID listed as bad" $(echo "$r" | grep -q "^1|0|1 9993|$x/dev9993|.*|1 "'$' && echo 1 || echo 0) "${r:-the script never ran}"

    kill -QUIT $dp 2> /dev/null; for i in $(seq 1 120); do kill -0 $dp 2> /dev/null || break; sleep 0.25; done
    if kill -0 $dp 2> /dev/null; then kill -KILL $dp; r="still running 30 s after SIGQUIT"; else r=""; fi
    wait $dp; i=$?
    grep -aq "ERROR: AddressSanitizer" "$x/depot9993.out" "$x/depot9994.out" && w="$w a depot had a sanitizer report: $(grep -ah 'SUMMARY' "$x"/depot999*.out | head -1 | cut -c1-100);"
    want "the depot exits 0 on SIGQUIT after the eject" $([ -z "$r" ] && [ $i = 0 ] && echo 1 || echo 0) "${r:-exit $i}"
    [ $nw = 0 ] || w="$w $nw wrong;"
    echo "depot_eject: $([ -z "$w" ] && echo "RESULT: PASS (0 wrong of 4)" || echo "RESULT: FAIL WRONG:$w")"
    grep -a WRONG "$x/result.out" | head -${LINES_MAX:-3} | cut -c1-160
    rm -f "$x/ibp9993.conf" "$x/ibp9994.conf"
}
#** Activity log transfers to a fake log server (fake_alog.py).  3 throwaway depots run at once, each with its own
#** 10 MB RID in $HT_OUT, a free port, a random password that's never printed, a 1 MB activity log limit and its
#** own fake log server: one that acks the header and the data (ok, on 0.0.0.0, so the header has to name this
#** host), one that reads the data and closes without an ack (noack), and one that closes right after the header
#** (closehdr).  Pings fill each depot's log until it
#** rotates and sends it.  The ok depot has to report success and remove the sent file, the other 2 have to report
#** the failure and keep it, and each depot has to exit 0 on SIGQUIT with no sanitizer report
depot_alog() {
    local x=$HT_OUT/depot_alog.d srv=$HT_BUILD/src/ibp-server a m d i n pw w="" fps="" ok
    local -A port fport dpid
    a=$(getent ahostsv4 "$(hostname)" | awk 'NR==1 {print $1}')
    [ -n "$a" ] || { echo "depot_alog: SKIP (can't find this host's address)"; return; }
    rm -rf "${x:?}"; mkdir -p "$x"
    pw=$(python3 -c 'import secrets; print(secrets.token_hex(16))')
    for m in ok noack closehdr; do
        d=$x/$m; mkdir -p "$d/dev" "$d/db"
        "$srv/mkfs_resource" 9991 dir "$d/dev" "$d/db" 1 10 > "$d/mkfs.out" 2>&1 || { echo "depot_alog: WRONG: mkfs_resource failed: $(tail -1 "$d/mkfs.out")"; return; }
        python3 "$HT_HOME/fake_alog.py" $m "$a" > "$d/fake.out" 2>&1 < /dev/null & fps="$fps $!"
        port[$m]=$(python3 -c 'import socket; s=socket.socket(); s.bind(("", 0)); print(s.getsockname()[1])')
    done
    for m in ok noack closehdr; do
        d=$x/$m
        for i in $(seq 1 50); do grep -q '^PORT' "$d/fake.out" && break; sleep 0.1; done
        fport[$m]=$(awk '/^PORT/ {print $2}' "$d/fake.out")
        [ -n "${fport[$m]}" ] || { echo "depot_alog: WRONG: the $m fake log server didn't start"; kill $fps 2> /dev/null; wait $fps 2> /dev/null; return; }
        ( umask 077; cat > "$d/ibp.conf" <<CONFEOF
[server]
soft_fail = 1
threads = 64
port = ${port[$m]}
interfaces = $([ $m = ok ] && echo 0.0.0.0 || echo $a):${port[$m]}
password = $pw
log_file = $d/ibp.log
log_level = 10
activity_file = $d/act.log
activity_maxsize = 1
activity_host = $a
activity_port = ${fport[$m]}
activity_max_history = 4
rid_log = $d/rid.log
monitor_enable = 0
db_env_loc = local
rid_eject_script = /bin/true
rid_eject_tmp_path = $d

[access_control]
default = open

[resource 9991]
rid = 9991
max_duration = 2592000
resource_type = dir
device = $d/dev
n_partitions = 1
mode = read,write,manage
max_size = 10
soft_size = 10
hard_size = 10
minfree_size = 10240
preallocate = 0

[db 9991]
loc = $d/db
n_partitions = 1
CONFEOF
        )
        (cd "$d" && exec "$srv/ibp_server" "$d/ibp.conf" > "$d/depot.out" 2>&1 < /dev/null) & dpid[$m]=$!
    done
    for m in ok noack closehdr; do
        for i in $(seq 1 240); do ss -ltnH "sport = :${port[$m]}" | grep -q ":${port[$m]}" && break; kill -0 ${dpid[$m]} 2> /dev/null || break; sleep 0.25; done
    done

    #** Ping each depot until its fake server reports the transfer (DONE), at most 180 s
    python3 - "$a" "$x" "${port[ok]}" "${port[noack]}" "${port[closehdr]}" > "$x/pings.out" 2>&1 <<'PYEOF'
import socket, sys, time, threading
a, x, ports = sys.argv[1], sys.argv[2], dict(zip(("ok", "noack", "closehdr"), map(int, sys.argv[3:6])))
end = time.time() + 180; count = {m: 0 for m in ports}
def done(m):
    try: return "DONE" in open("%s/%s/fake.out" % (x, m)).read()
    except OSError: return False
def flood(m):
    while (time.time() < end) and not done(m):
        try:
            s = socket.socket(); s.settimeout(5); s.connect((a, ports[m])); s.sendall(b"1 38 10\n"); s.recv(64); s.close(); count[m] += 1
        except Exception:
            time.sleep(0.05)
ts = [threading.Thread(target=flood, args=(m,)) for m in ports for i in range(3)]
[t.start() for t in ts]; [t.join() for t in ts]
print(" ".join("%s=%d" % (m, count[m]) for m in ports))
PYEOF
    for m in ok noack closehdr; do
        d=$x/$m
        for i in $(seq 1 120); do grep -aq "_send_alog_thread: err=" "$d/ibp.log" 2> /dev/null && break; sleep 0.25; done
        i=$(grep -a "_send_alog_thread: err=" "$d/ibp.log" | head -1 | sed 's/.*err=\([-0-9]*\).*/\1/')
        n=$(ls "$d" | grep -c '^act\.log\.')
        if [ "$m" = ok ]; then
            ok=$([ "$i" = 0 ] && [ "$n" = 0 ] && echo yes)
            echo "$([ -n "$ok" ] && echo "ok   " || echo WRONG) $m: transfer acked, depot err=${i:-none}, sent files left $n (wanted err=0, 0 left)" >> "$x/result.out"
            #** It's on 0.0.0.0, so the log's header has to name this host
            if grep -aq "header='$(hostname) " "$d/fake.out"; then
                echo "ok    $m: the 0.0.0.0 depot's log header names $(hostname)" >> "$x/result.out"
            else
                echo "WRONG $m: the 0.0.0.0 depot's log header: $(grep -a 'header=' "$d/fake.out" | head -1 | cut -c1-80)" >> "$x/result.out"; ok=""
            fi
        else
            ok=$([ -n "$i" ] && [ "$i" != 0 ] && [ "$n" = 1 ] && echo yes)
            echo "$([ -n "$ok" ] && echo "ok   " || echo WRONG) $m: $(grep -a DONE "$d/fake.out" | head -1 | cut -c6-60), depot err=${i:-none}, files left $n (wanted an error, 1 left)" >> "$x/result.out"
        fi
        [ -n "$ok" ] || w="$w $m;"
        kill -QUIT ${dpid[$m]} 2> /dev/null; for i in $(seq 1 240); do kill -0 ${dpid[$m]} 2> /dev/null || break; sleep 0.25; done
        kill -0 ${dpid[$m]} 2> /dev/null && { kill -KILL ${dpid[$m]}; w="$w the $m depot didn't exit on SIGQUIT;"; }
        wait ${dpid[$m]}; i=$?
        [ $i = 0 ] || w="$w the $m depot exited $i;"
        grep -aq "ERROR: AddressSanitizer" "$d/depot.out" && w="$w the $m depot had a sanitizer report;"
        rm -f "$d/ibp.conf"
    done
    kill $fps 2> /dev/null; wait $fps 2> /dev/null
    echo "depot_alog: $([ -z "$w" ] && echo "RESULT: PASS" || echo "RESULT: FAIL WRONG:$w") (pings $(cat "$x/pings.out"))"
    grep -a WRONG "$x/result.out" | head -${LINES_MAX:-3} | cut -c1-160
}
#** lio_depot_health against 2 fake depots, with no real depot needed: one with good, hung and missing RIDs and one
#** that never answers.  The tool has to report each problem and finish within its timeouts
depot_health_fake() {
    local o=$HT_OUT/depot_health_fake.out f1=$HT_OUT/fake_depot1.out f2=$HT_OUT/fake_depot2.out fp1 fp2 p1 p2 i s rc w=""
    python3 "$HT_HOME/fake_depot.py" 0 1001,1002,1003,1004,1005 1002,1004 1003 > "$f1" 2>&1 < /dev/null & fp1=$!
    python3 "$HT_HOME/fake_depot.py" 0 2001 "" "" hangall > "$f2" 2>&1 < /dev/null & fp2=$!
    for i in $(seq 1 100); do grep -q '^PORT' "$f1" && grep -q '^PORT' "$f2" && break; sleep 0.1; done
    p1=$(awk '/^PORT/ {print $2}' "$f1"); p2=$(awk '/^PORT/ {print $2}' "$f2")
    if [ -z "$p1" ] || [ -z "$p2" ]; then
        echo "lio_depot_health fake depots: WRONG: the fake depots didn't start: $(head -1 "$f1") $(head -1 "$f2")"
        kill $fp1 $fp2 2> /dev/null; wait $fp1 $fp2 2> /dev/null; return
    fi
    s=$SECONDS
    timeout 120 "$HT_LIO_BIN/lio_depot_health" --depot localhost $p1 --depot localhost $p2 --quick --timeout 5 > "$o" 2>&1; rc=$?
    s=$((SECONDS - s))
    kill $fp1 $fp2 2> /dev/null; wait $fp1 $fp2 2> /dev/null
    grep -aqE "^Depots: 2 +Up: 1 +Not responding: 1" "$o" || w="$w  WRONG: the depot counts: $(grep -aE '^Depots:' "$o")\n"
    grep -aqE "^ +DOWN +localhost:$p2 is not responding" "$o" || w="$w  WRONG: the depot that never answers isn't DOWN\n"
    for i in 1002 1004; do
        grep -aA1 -E "FAILED +localhost:$p1 RID $i\$" "$o" | grep -aq "space inquiry failed" || w="$w  WRONG: the hung RID $i isn't reported\n"
    done
    grep -aA1 -E "FAILED +localhost:$p1 RID 1003\$" "$o" | grep -aq "doesn't have this RID" || w="$w  WRONG: the missing RID 1003 isn't reported\n"
    grep -aqE "RID (1001|1005)\$" "$o" && w="$w  WRONG: a good RID is reported\n"
    [ $s -le 30 ] || w="$w  WRONG: it took ${s}s with a 5 s timeout\n"
    echo "lio_depot_health fake depots: rc=$rc sanitizer=$(grep -ac 'ERROR: AddressSanitizer' "$o") $(grep -aE '^Problems:' "$o" | awk '{print $1, $2}') in ${s}s"
    printf "%b" "$w" | head -${LINES_MAX:-3}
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
