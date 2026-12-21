#!/bin/bash
#** Regression run for links, symlinks, renames, open files and locks, about 2 hours.  Needs a server.
#** usage: run_links.sh [section ...]      Default: all of them, in this order
#**   fuse      symlinks (plink) and renames over every kind of object (rnl) on both FUSE APIs, then fuse_tests.sh
#**   cache     hl_test rx and rl with the attribute cache
#**   wrapper   symlinked directories through the LD_PRELOAD wrapper, with an extra --fs mount entry
#**   symdirs   hl_test's symlinked directory modes, plain, with the attribute cache, and with lock mode 2
#**   hl        every other hl_test mode in both areas (fifo with FIFOs and sockets turned on), then with the attribute
#**             cache, then with lock mode 2
#**   symlinks  sym_test share and fs in both areas, psym.sh, cpself.sh, osrm.sh, and osacl (osl.sh) for what an account
#**             that can only read an object, or only see its name, can do with it under path ACLs
#**   open      open files after they're renamed or removed (fdops on both APIs, fdrace on low-level), open files renamed
#**             or replaced by another client (other on low-level), and files removed while they're being written
#**             (rmwrite on both APIs, and low-level in the encrypted area)
#**   locks     lock waits and timeouts against the server (lkwx), and copying attributes between open files (oscopy.sh)
#** Set HT_SERVER_LOG to the server's output to have it checked for sanitizer errors at the end.  See README.md for the
#** failures that are known.
. "$(dirname "$0")/env.sh"
H=$HT_HOME

TC="--ini-hint-replace lio/os=os_timecache --ini-hint-add os_timecache/type=os_timecache --ini-hint-add os_timecache/os_child=os_remote_client --ini-hint-add os_timecache/entry_timeout=60 --ini-hint-add os_timecache/cleanup_interval=120"
L2="--ini-hint-add lfs/enable_internal_lock_mode=2 --ini-hint-add lfs/internal_locks_max_wait=15"
FIFO="--ini-hint-add lfs/enable_fifo=1 --ini-hint-add lfs/enable_socket=1"   #** FIFOs and sockets are off by default in the FS layer
TOP=/$(echo "$HT_NORMAL" | cut -d/ -f2)
export LINES_MAX=6

fuse() {
    echo "=== FUSE"
    for a in high low; do
        for d in normal encrypted; do LINES_MAX=12 "$H/fuse_posix.sh" plink $a $d; done
        "$H/fuse_posix.sh" rnl $a encrypted
    done
    "$H/fuse_tests.sh"
}
cache() {
    echo "=== links, attribute cache"
    for m in rx rl; do HL_CACHE=1 LINES_MAX=8 "$H/hl_test.sh" normal $m $TC | cut -c1-150; done
}
wrapper() {
    echo "=== wrapper"
    for d in normal encrypted; do echo "sdw $d: $(WRAP_HINT="--fs $HT_WRAP_PREFIX$TOP:$TOP" LINES_MAX=1 "$H/sdw.sh" $d | tail -1)"; done
}
symdirs() {
    echo "=== symlinked directories"; for m in sl sd0 sd1 so sv; do "$H/hl_test.sh" encrypted $m | cut -c1-150; done
    echo "=== symlinked directories, attribute cache"; for m in sl sd0 sd1 so; do SDNOLL=1 HL_CACHE=1 "$H/hl_test.sh" normal $m $TC | cut -c1-150; done
    echo "=== symlinked directories, lock mode 2"; for m in sl sd0 sd1; do "$H/hl_test.sh" normal $m $L2 | cut -c1-150; done
}
hl() {
    echo "=== hard links, renames and removes"
    for d in normal encrypted; do for m in busy hot rd dd cr hc dstress rf ro rename ostress rone nstress names alias open2 open stat rm free sxl; do "$H/hl_test.sh" $d $m | cut -c1-150; done; done
    for d in normal encrypted; do "$H/hl_test.sh" $d fifo $FIFO | cut -c1-150; done
    echo "=== attribute cache"
    for d in normal encrypted; do for m in busy hot rd dd cr hc dstress rf ro names open2; do HL_CACHE=1 "$H/hl_test.sh" $d $m $TC | cut -c1-150; done; done
    echo "=== lock mode 2"
    for m in hot rd dd cr hc dstress rf ro ostress names; do "$H/hl_test.sh" normal $m $L2 | cut -c1-150; done
}
symlinks() {
    echo "=== symlinks"
    for d in normal encrypted; do for m in "share 0" "fs 0"; do echo "$d $m: $("$H/sym_test.sh" $d $m 2>&1 | grep -aE 'WRONG|RESULT|SUMM' | head -3 | tr '\n' '|')"; done; done
    echo "=== psym"; "$H/psym.sh" 2>&1 | cut -c1-160
    echo "=== cpself"; "$H/cpself.sh" 2>&1 | cut -c1-120
    echo "=== removing symlinks under path ACLs (in-process)"; "$H/osrm.sh"
    echo "=== objects you can only read or see under path ACLs (in-process)"; "$H/osl.sh" osacl visible 0 1
}
open() {
    echo "=== open files after renames and removes"
    for a in low high; do TMO=900 "$H/fuse_posix.sh" fdops $a normal; done
    TMO=200 "$H/fuse_posix.sh" fdrace low encrypted 60
    echo "=== open files renamed or replaced by another client"
    #** The high-level API keeps an open file's name, so it can't follow another client's rename and isn't run
    TMO=300 "$H/fuse_posix.sh" other low normal
    echo "=== files removed by another process while they're being written"
    for c in "low normal" "high normal" "low encrypted"; do TMO=300 "$H/fuse_posix.sh" rmwrite $c; done
}
locks() {
    echo "=== lock timeouts"
    for m in case stress stressflock; do "$H/lkwx.sh" normal $m 20 16; done
    echo "=== copying attributes between open files"; "$H/oscopy.sh" local; "$H/oscopy.sh" normal; "$H/oscopy.sh" encrypted
}

sections=("$@"); [ ${#sections[@]} -eq 0 ] && sections=(fuse cache wrapper symdirs hl symlinks open locks)
t0=$SECONDS
for s in "${sections[@]}"; do
    declare -F "$s" > /dev/null || { echo "No section $s"; exit 1; }
    $s
done
[ -n "$HT_SERVER_LOG" ] && echo "server sanitizer errors: $(grep -c 'ERROR: AddressSanitizer' "$HT_SERVER_LOG")"
echo "run_links.sh done in $(( (SECONDS-t0)/60 )) minutes"
