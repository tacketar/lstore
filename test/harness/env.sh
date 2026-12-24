#!/bin/bash
#** Settings for the test harness.  Every harness script sources this.
#** Each setting can be overridden from the environment, or put in test/harness/local.sh, which is read first
#** and isn't tracked by git.  See README.md for what each one is for.

HT_HOME=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
[ -f "$HT_HOME/local.sh" ] && . "$HT_HOME/local.sh"

#** Where things are
HT_ROOT=${HT_ROOT:-$(cd "$HT_HOME/../.." && pwd)}       #** Top of the source tree
HT_BUILD=${HT_BUILD:-$HT_ROOT/build}                    #** The CMake build directory being tested
HT_LIO_BIN=${HT_LIO_BIN:-$HT_BUILD/src/lio}             #** lio_* tools, lio_fuse, and liblio
HT_WORK=${HT_WORK:-$HT_BUILD/harness}                   #** Test programs, outputs, logs, mounts.  Never in the source tree
HT_BIN=$HT_WORK/bin                                     #** Where build.sh puts the test programs
HT_OUT=$HT_WORK/out                                     #** Outputs and logs

#** The LStore system the tests use
HT_CFG=${HT_CFG:-@@dev2}                                #** LIO config (-c)
HT_NORMAL=${HT_NORMAL:-/alan/normal}                    #** LStore directory for tests in the normal area
HT_ENCRYPTED=${HT_ENCRYPTED:-/alan/encrypted}           #** LStore directory for tests in the encrypted area
HT_TAG=${HT_TAG:-$USER}                                 #** Added to the names of everything the tests make, so users don't collide
HT_WRAP_PREFIX=${HT_WRAP_PREFIX:-/lio/lfs}              #** Where the LD_PRELOAD wrapper shows LStore

#** fusermount3 has to be the setuid one to unmount.  An earlier one in PATH might not be
if [ -z "$HT_FUSERMOUNT" ]; then
    for f in /bin/fusermount3 /usr/bin/fusermount3 $(type -ap fusermount3); do [ -u "$f" ] && { HT_FUSERMOUNT=$f; break; }; done
fi

#** The server, for server.sh and for the sanitizer check at the end of the regression runs
HT_SERVER_CMD=${HT_SERVER_CMD:-$HT_BUILD/lio_server_wrapper.sh -n}
HT_SERVER_PORT=${HT_SERVER_PORT:-7711}
HT_SERVER_LOG=${HT_SERVER_LOG:-}                        #** Output of the server being tested, if you have it
HT_SERVER_NOTIFY=${HT_SERVER_NOTIFY:-/lio/log/dev-server.log}  #** Its notify log: fname in its config's notify section
HT_SERVER_INFO=${HT_SERVER_INFO:-/tmp/lio_info.txt}       #** Where its state goes on kill -USR1: info_fname in its [lio] section
HT_IBP_DEPOT=${HT_IBP_DEPOT:-}                           #** "host port rid" of a scratch depot for run_io.sh ibp's tool runs.  Unset skips them
HT_IBP_DEPOT_DIR=${HT_IBP_DEPOT_DIR:-}                   #** That RID's data directory, if it's local, for osd_chksum, which corrupts its files.  Unset skips it

export HT_HOME HT_ROOT HT_BUILD HT_LIO_BIN HT_WORK HT_BIN HT_OUT HT_CFG HT_NORMAL HT_ENCRYPTED HT_TAG HT_WRAP_PREFIX HT_FUSERMOUNT HT_SERVER_CMD HT_SERVER_PORT HT_SERVER_LOG HT_SERVER_NOTIFY HT_SERVER_INFO HT_IBP_DEPOT HT_IBP_DEPOT_DIR
export ASAN_OPTIONS=${ASAN_OPTIONS:-detect_leaks=0}
mkdir -p "$HT_BIN" "$HT_OUT"

#** The LStore directory for an area name: normal, encrypted, or a path
ht_area() { case "$1" in normal) echo "$HT_NORMAL";; encrypted) echo "$HT_ENCRYPTED";; *) echo "$1";; esac; }

#** Runs an lio_* tool with the harness config and a log in $HT_OUT
ht_lio() { local t=$1; shift; "$HT_LIO_BIN/$t" -c "$HT_CFG" -log "$HT_OUT/lio_tools.log" "$@"; }

#** Everything the harness makes in the test areas is named <name>_<tag> or <name>_<tag>.<something>, with a name from
#** this list.  clean.sh removes only these.  Add to it when you add a test.
HT_NAMES="hl_test sym_test sdw oslx lkw cpself psym copy_bsrc copy_ssrc copy_dst fusetests own race_test append_test open_test
 posix_test wrap_test hit_test ppage_test user_test fdops fdrace other pdir phl plink prn rnl swap szl wcr size_test trunc_test
 sysstats_test clone_test fscopy_test fsrange_test conc_test leak_test stats_test range_test eof_probe amp_pattern oscopy srvstop
 nopaths os_test inode_test login_test inode_live create_test inode_race crypt_test dio_test blacklist_test esc
 mq_iter"

#** Where fuse.sh mounts LStore for a mount name
ht_mnt() { echo "$HT_WORK/mnt/${1:-main}"; }

#** A test program built by build.sh
ht_prog() { [ -x "$HT_BIN/$1" ] || { echo "$HT_BIN/$1 isn't built.  Run build.sh" >&2; return 1; }; echo "$HT_BIN/$1"; }

#** Uses another liblio for the rest of the script: LIB=name (saved with savelib.sh or altlib.sh) or LIB=dir
ht_use_lib() {
    [ -z "$LIB" ] && return 0
    local d=$LIB; [ -d "$d" ] || d=$HT_WORK/libs/$LIB
    [ -d "$d" ] || { echo "No library $LIB in $HT_WORK/libs" >&2; return 1; }
    export LD_LIBRARY_PATH=$d
}

#** The server's notify log, which has a line for each login (CREDS_LOGIN), logout (CREDS_LOGOUT) and destroyed
#** credential (CREDS_DESTROY).  The date is added to the name if its config has date_append
ht_notify_log() {
    [ -n "$HT_SERVER_NOTIFY" ] || return 1
    local f; for f in "$HT_SERVER_NOTIFY.$(date +%F)" "$HT_SERVER_NOTIFY"; do [ -f "$f" ] && { echo "$f"; return 0; }; done
    return 1
}
#** Whether the login id logged out itself, in the notify log after line n: not when its heartbeat timed out (ONGOING_FAIL)
ht_logged_out() { tail -n +$(($2+1)) "$1" | grep -qE "CREDS_LOGOUT: (count=[0-9-]+ logged_out=[0-9]+ )?creds=$3\$"; }
#** Sanitizer errors in a program's output
ht_asan() { grep -a 'ERROR: AddressSanitizer' "$@" 2>/dev/null | sed 's/.*AddressSanitizer: //' | cut -c1-60 | head -1; }

#** LIB=name runs everything in this script with that saved liblio
ht_use_lib || exit 1
