# LStore test harness

These are the tests used while fixing bugs in LIO, the FUSE mounts, the LD_PRELOAD stdio wrapper and the server's
object service. There are C programs that use the LIO API, Python programs that do plain POSIX calls on a FUSE mount,
and scripts that set up, run and clean up after them. There are also two long regression runs and a short one.

Unlike the unit tests in `test/`, almost all of these need a working LStore system: a LIO config, a server and two
directories to work in. The exceptions are `osl`, `lkw`, `osacl`, `osesc` and `osattr` (through `osl.sh`), and `tc_test` (through `tc.sh`), which run the
server's object service code inside the test process against a local directory.

**The harness is NOT part of any package.** The CMake build doesn't build or install anything here, so none of it is
in the RPM, DEB or TGZ packages. A source tarball (`make package_source`) still has these files, but nothing in it
builds them. Build the harness by hand: build LStore with CMake first, then run `./build.sh` in this directory (see
"Quick start" and "Building" below). Run `./build.sh` again after changing any program in `c/`.

Every test prints `RESULT: PASS (0 wrong of N)` or `RESULT: FAIL (...)` at the end, with a `WRONG` line for each
failed check. The scripts print one summary line per run, plus the first few `WRONG` lines. They also show any
AddressSanitizer error, since LStore is normally built with `ENABLE_ASAN` for testing.

## Quick start

```
cd test/harness
./build.sh                  # Builds the C programs into build/harness/bin
./server.sh start           # Only if you're testing server changes and the port is free.  See "The server"
HT_SERVER_LOG=$PWD/../../build/harness/out/lio_server.out ./run_links.sh    # About 1 hour 45 minutes
./run_io.sh                 # About 1 hour
./run_os.sh                 # About 13 minutes.  inode_live needs your own server, and skips otherwise
./logins.sh                 # About 6 minutes.  Needs your own server, so it isn't a regression run.  See "The server"
./clean.sh                  # Only needed if something crashed or was interrupted
./server.sh stop
```

Single tests are quicker, for example:

```
./hl_test.sh normal rename                 # One hl_test mode in the normal area
./fuse_posix.sh fdops low encrypted        # One POSIX test on a low-level FUSE mount
./osl.sh osl sharet 15 16                  # Object service lock timeouts, in-process, no server needed
```

## Settings

Everything that depends on where you run comes from `env.sh`, which every script sources. Override any setting in the
environment, or put the settings in `test/harness/local.sh`, which `env.sh` reads first and git ignores.

| Setting | Default | What it is |
|---|---|---|
| `HT_BUILD` | `<tree>/build` | The CMake build being tested. The tests use its libraries, `lio_*` tools and `lio_fuse` |
| `HT_LIO_BIN` | `$HT_BUILD/src/lio` | Where the `lio_*` tools, `lio_fuse` and `liblio` are |
| `HT_WORK` | `$HT_BUILD/harness` | Test programs, outputs, logs, mounts and saved libraries. Never in the source tree |
| `HT_CFG` | `@@dev2` | The LIO config every test uses (`-c`) |
| `HT_NORMAL` | `/alan/normal` | LStore directory the tests work in |
| `HT_ENCRYPTED` | `/alan/encrypted` | A second LStore directory, set up with encryption, for the tests that run in both |
| `HT_TAG` | `$USER` | Added to the name of everything the tests make, so people don't collide |
| `HT_WRAP_PREFIX` | `/lio/lfs` | Where the LD_PRELOAD wrapper shows LStore |
| `HT_FUSERMOUNT` | the setuid `fusermount3` | Needed to unmount. An unprivileged one earlier in `PATH` won't work |
| `HT_SERVER_CMD` | `$HT_BUILD/lio_server_wrapper.sh -n` | How `server.sh` starts a server. It's run from `$HT_BUILD` |
| `HT_SERVER_PORT` | `7711` | The port that server listens on |
| `HT_SERVER_LOG` | empty | The server's output. If set, the regression runs count its sanitizer errors at the end |
| `HT_SERVER_NOTIFY` | `/lio/log/dev-server.log` | The server's notify log: `fname` in its config's notify section. The date is added to the name when the config has `date_append`. `logins.sh` and `tools.sh` with `CHECK_LOGOUTS=1` read the logins, logouts and destroyed credentials it records |
| `HT_SERVER_INFO` | `/tmp/lio_info.txt` | Where the server writes its state on `kill -USR1`: `info_fname` in its config's `[lio]` section. `run_os.sh inode_live` reads the inode settings from it |

Other variables some scripts take are listed in each script's header: `LINES_MAX` (how many `WRONG` lines to show),
`TMO` (time limit), `LIB` (see "Comparing libraries"), `FUSE_HINTS` and `FUSE_OPTS` (for `fuse.sh`), `WRAP_HINT`
(for `wrap.sh`).

The C and Python programs read `HT_LIO_BIN`, `HT_CFG`, `HT_WORK` and `HT_MNT` from the environment when they need
to run another client or write a local file. The scripts set these, so run the programs through the scripts, or source
`env.sh` first.

## Layout

```
test/harness/
  env.sh, build.sh       Settings and the build
  *.sh                   Runners and helpers (each one's header says how to use it)
  c/                     The test programs.  build.sh builds every .c file here
  posix/                 POSIX tests in Python, run on a FUSE mount
  osl/                   Config for the in-process object service (osl.sh, tc.sh)

$HT_WORK/
  bin/                   The built test programs
  out/                   Every output and log.  Each run of a script overwrites its own files
  mnt/<name>, inst/      FUSE mounts made by fuse.sh and their instance directories
  libs/<name>            Libraries saved by savelib.sh and altlib.sh
  osl/                   The in-process object service's files
```

Everything a test makes in LStore is named `<name>_<tag>` or `<name>_<tag>.<something>`, with a name from `HT_NAMES` in
`env.sh`, in `HT_NORMAL` or `HT_ENCRYPTED`. Tests that make directories remove them when they're done.

## Building

`build.sh` builds every program in `c/`, or only the ones named (`./build.sh hl_test race_test`). It compiles against
the headers in the tree and links against the libraries in `HT_BUILD`. It adds `-fsanitize=address` if `liblio` was
built with it. `EXTRA=flags` adds compiler flags. Build LStore first. Rebuild the test programs after changing them;
you don't need to after rebuilding LStore, since they use the build's shared libraries.

`posix_test`, `wrap_test` and `rdt` are built without `-D_FILE_OFFSET_BITS=64`, the way they were when their
results were first recorded. With it they call `lseek64()`, `preadv64()` and `pwritev64()` instead, which the wrapper
also handles, and they pass both ways. To test those calls, rebuild them with `EXTRA=-D_FILE_OFFSET_BITS=64`.

Some programs include LIO's internal headers (`lio.h`, `os/file.h`, `cache.h`) to look at internal state, so they
may need updating when those structures change.

`crypt_unit` tests code that `liblio` doesn't export. `build.sh` copies the encryption at rest part of
`src/lio/segment.c`, from its "encryption at rest helpers" banner to the next banner, to `$HT_BIN/crypt_code.c`, which
`crypt_unit.c` includes. It's built with `liblio`'s memory tracking define and linked with libsodium and ZeroMQ.
Rebuild it after changing that part of `segment.c`, or `crypt_rw_t` in `segment.h`. If the banners change,
`build.sh` says it can't find the crypt routines.

`pacl_test` includes `src/lio/path_acl.c` and `src/lio/osaz/path_acl.c`, since `liblio` doesn't export all of them, and
links libacl. Rebuild it after changing either one.

`range_stack_test`, `que_test`, `pigeon_test`, `sl_test`, `isl_test`, `dnsc_test`, `lru_model_test`, `inip_test`,
`varint_test`, `direct_io_test` and `test_que` aren't built by `build.sh`. They're `test/range_stack_test.c`, `test/que_test.c`, `test/pigeon_test.c`,
`test/sl_test.c`, `test/isl_test.c`, `test/dnsc_test.c`, `test/lru_model_test.c`, `test/inip_test.c`,
`test/varint_test.c`, `test/direct_io_test.c` and `test/test_que.c`, which the LStore build makes in `$HT_BUILD` when it's
configured with `BUILD_TESTS=ON`, with the memory tracking define the toolbox was built with. `pigeon_test` and
`isl_test` also include the toolbox's private headers. `dnsc_test` defines its own `getaddrinfo()`, `freeaddrinfo()` and
`apr_time_now()` with default visibility and is linked with its symbols exported, so the toolbox uses them instead of
the system's. Rebuild LStore after changing them.

`ns_test` plays the other end of an encrypted connection itself, sending packets in pieces, so it includes the
toolbox's private `network.h` and links libsodium. Rebuild it after changing `tbx_ns_encrypt_t` there. It also
swaps the toolbox's `tbx_io_writev` for one that can fail the server's key send. It runs the 2 loops that call
`tbx_ns_readline_raw()`, which no library exports: `build.sh` copies the `while` loop in `gop_readline_with_timeout()`
(`src/ibp/op_cmd.c`) to `$HT_BIN/ibp_loop.inc`, and the `do` loop in `read_command()` (`src/ibp-server/server_lib.c`)
to `$HT_BIN/depot_loop.inc`. Rebuild it after changing either loop. If one changes so it can't be found, `build.sh`
says so.

`chk_test` also includes the private `network.h`, to see when a write comes back with an encrypted packet partly
sent, so rebuild it too after changing `tbx_ns_encrypt_t`. It swaps `tbx_io_writev` for one that flips a byte on the
wire.

`psk_test` includes `src/lio/authn/psk_server.c` itself, to call its static routines, and links `src/lio/notify.c` and
`src/lio/cred_default.c`, which liblio doesn't export. `build.sh` compiles all three with liblio's memory tracking
define, if it has it, and links libsodium and ZeroMQ. Rebuild it after changing any of them or `psk.h`.

## The server

Most tests talk to whatever server `HT_CFG` points at. To test a server change end to end you need your own server
running the build: `server.sh start` runs `HT_SERVER_CMD`, and `server.sh stop` stops it.

- `server.sh start` refuses to start if anything already has `HT_SERVER_PORT`. If someone else's server is using it,
  test client-only changes against that server, and don't stop it.
- `server.sh stop` only ever stops a `lio_server` you own. It uses SIGQUIT so the server shuts down cleanly, then
  shows any sanitizer errors in the output of the server `server.sh start` started.
- Set `HT_SERVER_LOG` to the output file `server.sh start` names, so the regression runs report the server's
  sanitizer errors.
- `srvstop.sh normal|encrypted` checks that the server shuts down cleanly while a client still has files open and a
  lock waiting (`holdopen` holds them). It stops and starts your server, so it isn't in the regression runs. It refuses
  to run if someone else's server has the port, and if yours was running it's started again at the end.
- `logins.sh` checks how the server handles logins. `tools` runs `tools.sh` with `CHECK_LOGOUTS=1`, so every LIO tool
  that exits early has to have logged out. `logout` and `kill` leave lock requests waiting on the server (`login_test`),
  then log out, or get killed with `kill -9`. The server has to destroy the client's credentials exactly once and keep
  running, with no new sanitizer errors. It used to drop the login twice and crash when a waiting open timed out.
  `kill` waits for the client's heartbeat to time out, so it takes about 4 minutes. `logins.sh` reads the server's
  output and `HT_SERVER_NOTIFY`, so it uses your server, or starts one if the port is free and stops it at the end. It
  refuses to run if someone else's server has the port.
- `run_os.sh inode_live` needs your own server with `inode_path` set, and skips otherwise. It has the server merge
  changelogs, which go through the server's `changelog_name` and `mergelog_name`, and it reads those from the state
  `kill -USR1` writes to `HT_SERVER_INFO`. Their defaults are in `/tmp`, which other servers on the host share, so
  start yours with all three in `$HT_WORK` (the section is `osfile-dev` in `/etc/lio/dev-server.cfg`):

  ```
  W=$PWD/../../build/harness
  HT_SERVER_CMD="./src/lio/lio_server -c /etc/lio/dev-server.cfg --ini-hint-add lio/info_fname=$W/server_info.txt \
      --ini-hint-add osfile-dev/changelog_name=$W/inode_changelog --ini-hint-add osfile-dev/mergelog_name=$W/inode_mergelog \
      -d 1 -log server.log -f" ./server.sh start
  HT_SERVER_INFO=$W/server_info.txt ./run_os.sh inode_live
  ```

  Add `--ini-hint-add osfile-dev/ilut_section=ilut` to test it with the server's in-memory LUT too.

## FUSE and the wrapper

`fuse.sh start low|high [name]` mounts LStore with `HT_LIO_BIN/lio_fuse` on `$HT_WORK/mnt/<name>`. It waits until
`HT_NORMAL` can be listed through the mount. `fuse.sh stop [name]` unmounts it and shows any sanitizer errors
`lio_fuse` printed. `FUSE_HINTS` adds LIO options, for example
`--ini-hint-add lfs/enable_internal_lock_mode=2`. `FUSE_OPTS` adds mount options. The scripts that need a mount
make their own, with their own name, so they don't get in each other's way. If `lio_fuse` printed a sanitizer error,
`fuse.sh stop` saves its output as `$HT_OUT/fuse_<name>.asan.<time>.out`, since the next mount with that name
overwrites `fuse_<name>.out`. Each mount's `lio_fuse` writes its settings and counters to `$HT_OUT/fuse_<name>.info`
when it gets `SIGUSR1`.

`wrap.sh program args` runs a program with `liblio_stdio_wrapper.so` preloaded, so `HT_WRAP_PREFIX` is LStore.
`WRAP_HINT` adds options for the wrapper.

## The regression runs

All three take sections as arguments (`./run_links.sh hl locks`) and run all of them by default. Each section prints a
`===` heading and then one line per test. Look for `FAIL`, `WRONG`, a non-zero `rc=`, `Sanitizer` and `left behind`.

**`run_links.sh`**: links, symlinks, renames, open files and locks, about 1 hour 45 minutes.

| Section | What runs |
|---|---|
| `fuse` | `plink` (symlinks) on both FUSE APIs in both areas, `rnl` (every kind of object renamed over every other kind, compared with a local disk) on both APIs, then `fuse_tests.sh` |
| `cache` | `hl_test` `rx` and `rl` with the attribute cache (`os_timecache`) |
| `wrapper` | `sdw.sh` in both areas, with an extra wrapper mount entry (`--fs <prefix>/<top>:/<top>`) |
| `symdirs` | `hl_test`'s symlinked directory modes: plain, with the attribute cache, with lock mode 2 |
| `hl` | 22 `hl_test` modes in both areas (`fifo` with FIFOs and sockets turned on), 11 with the attribute cache, 10 with lock mode 2 |
| `symlinks` | `sym_test` `share` and `fs` in both areas, `psym.sh`, `cpself.sh`, `osrm.sh`, `osl.sh osacl` |
| `open` | `fdops` (every operation on an open file after a rename, remove or replace) on both APIs, `fdrace` on low-level, `other` (open files renamed, replaced, and hard linked then unlinked by another client, the `lio_*` tools) on low-level, `rmwrite` (a file removed by another process while it's being written) on both APIs, and on low-level in the encrypted area |
| `locks` | `lkwx.sh` `case`, `stress` and `stressflock` against the server, `oscopy.sh` in-process and in both areas |

**`run_io.sh`**: reads, writes, truncates, appends, copies, the cache and the wrapper, about 1 hour, 11
minutes of it `lio_rw_test`.

| Section | What runs |
|---|---|
| `symlinks` | `sym_test` in both areas with five setups (default, stream buffer, `cache-direct`, attribute cache, write merging), including `rel`, `sym_test lock` with lock modes 1 and 2, `psym.sh` |
| `race` | `race_test`: closes racing the write queue, truncate hangs, reads past the end, both a read that lost the race with a truncate (`pastend`) and `lio_read_ex()` stopping at the end like `pread()`, also with the stream buffer, and its count leaving out what didn't fit past `boff` (`rexeof`), a read of data in the segment that lost the race with a truncate, with and without the stream buffer, which reads 0's past the new end and stores only what fits in its buffer, where it failed with `EIO`, or with the stream buffer left the end of the buffer as it was or hung (`pastseg`), failed writes and appends, the stream buffer on and off, flushes, the write queue with read only handles (`wqmode`), after the handle that started it closes (`wqofd`), with I/O from the middle of longer buffers (`wqboff`) and how many files it works on at once (`wqlimit`, with the default `wq_n` and 1), copies of small files racing tier changes (`copymd`), segment copies with nothing to copy (`copyempty`), seeking from the end (`seekend`), `SEEK_CUR` from many threads and the position after a truncate (`seekcur`), the position with reads and writes at an offset, including `lio_read_ex()`/`lio_write_ex()`, and with threads sharing a handle, negative sizes, reads from a write only handle, which are `EBADF`, `lio_write_ex()` ranges longer than their buffer, which are `EINVAL` and store nothing, and `lio_read_ex()` ones, which read what fits, the same with the work queue as without (`fdpos`), `lio_readv()`/`lio_writev()` with a negative count or a size bigger than their iovecs hold, which are `EINVAL`, or `EBADF` first for a write on a read only handle, and `lio_write_ex()` with a negative number of ranges, which is `EINVAL` like `lio_read_ex()` where it returned 0, and reads and writes at a negative offset or ending past the biggest offset, which are `EINVAL` like `pread()` and `pwrite()`, where a write said it was done and wasn't, a read said it read what was left in its buffer and the position went negative, and seeks past it, which are `ERANGE` (`iovbad`), the biggest a file can be, the `lio` section's `max_file_size`: 1 PiB by default, a bad value, and the cap of `EX_OFF_MAX/2`, then writes starting at or past it, which are `EFBIG`, and ones crossing it, which are cut short there, `lio_write_ex()`, appends, truncates that grow a file past it, also through `lio_fs_ftruncate()` where it was `EIO`, while a file that's already bigger can still be cut down, and copies past it, including lio2lio, and local2lio from a normal file, copying all of the source, where only the start was checked, which are `EFBIG`, and `lio_fs_copy_file_range()`, which is cut short there or `EFBIG` like `copy_file_range()` (`maxsize`), file copies whose source can't be opened, or whose local destination fails to close, like NFS reporting a write error then, which was ignored so the copy worked and a destination it made was kept (`cpsrc`), local copies that fail (`l2lerr`), copies to and from a small file with a negative offset, a negative length other than -1 or a range past the biggest offset, which fail and leave the files alone, where the copy read or wrote the memory in front of the file's data like `lio_get` and `lio_put` with `-o`, and `lio_fs_copy_file_range()` with a negative offset, which is `EINVAL` even with nothing to copy, like `copy_file_range()`, where it was `EIO` or 0, and `EBADF` before that for a source that isn't open for reading or a destination that's read only or opened for appending, where the copy was done anyway, and the same for local2lio, lio2lio and lio2local, except for appending, which didn't look either (`cpbad`), copies without a buffer, and given one with a size of 0 or less, which was used as if it held 20M, or a size of 1, where local2local copied nothing and said it worked (`cpleak`), the exec bits a copy to a local file gets (`cpexec`), files made with the exec flag (`mkexec`), truncates that can't empty the segment (`tiertrunc`), the size and data attributes while a small file's data moves to the segment (`tierattrs`), writes moving a small file's data to the segment while truncates and `local2lio` copies with truncate move it back, where a copy that waited for another move into the metadata failed if a write moved the data back first (`tierflip`), negative truncates (`negtrunc`), 0 byte writes (`zerowrite`), opening a file that isn't there without the create flag `lio_open_flags()` with `O_RDONLY`, and `O_RDONLY` with `O_CREAT` opening a file that's there read only (`openflags`), threads opening the same missing file with `O_CREAT` at once, which all get it without `O_EXCL` (`creatrace`), I/O over 2G in one call (`bigio`), transfer buffers past 2G (`tbufbig`), the bytes their copies skip (`tbufskip`), `tbx_tbuf_memset()` with a range past the buffer, which sets nothing, one starting past it, which looped forever, and pieces that hold more than the buffer's size (`tbufset`), what `tbx_tbuf_next()` hands back at the edges of a buffer made of pieces, which holds exactly what it says, never more than was asked for or past the buffer's size, where a request running past the end was told it got more than its pieces held so a copy walked off the end of the piece list, a huge length wrapped, past pieces that hold less than the size it handed back the wrong memory and `tbx_tbuf_memset()` said it worked, with no pieces it read the 1st anyway, and pieces that hold more were all handed back for `readv()` to fill, and `tbx_tbuf_copy()` with a next_block routine that hands back nothing, which looped forever, or no pieces, or less than it says (`tbufnext`), segment tool changes (`segtool`), the position of a FIFO (`fifopos`), FIFO reads and writes that fail, and a FIFO's truncate and flush, which are `EINVAL` (`fifoerr`), FIFO opens that fail (`fifoopen`, `fifobad`), a FIFO's 2 ends opened by 2 threads, also with 1 open/close lock for every file (`fifothread`), aborting a flock (`flockabort`), FIFOs opened with `O_NONBLOCK` (`fifononblock`), a FIFO renamed or removed through `lio_fs` while its reader waits (`fifofs`), FIFO reads, writes and seeks with an offset through `lio_fs`, which are `ESPIPE` (`fifoespipe`), `O_CREAT` on a file that's there checking the file's own path ACL, also while another uid removes and remakes it, broken links with path ACLs, and links to files and directories the path ACLs keep it from writing, which can't be opened, changed or removed through the link while `lstat()` and `readlink()` on the link work, and the path ACL's cached answer over several opens with one `lio_fs` (`openacl`), opening a broken symlink with `lio_open()` and `lio_fs_open()`, where `O_CREAT` makes what it points to, `O_EXCL` is `EEXIST`, it's `ENOENT` otherwise and a loop is `ELOOP` (`brokenlink`), a file's exnode loaded again while it's open, so the cache has 2 segments with the same ID, and the file closed before the copy's dropped (`dupseg`), a path ACL file that doesn't load, where nothing's allowed until it's fixed and reloaded (`aclbad`), `lio_shutdown()` with writes still queued (`wqshut`) or dirty data in a file left open (`shutdirty`) |
| `append` | `append_test`: appends, `readv`, `writev`, appends racing truncates, reopening |
| `open` | `open_test` in five setups, `cpself.sh` in both areas, then `tools.sh`: 62 runs of the LIO tools with no paths, only options, an option missing its value, or bad input (an unknown option value, a file that can't be opened or is empty, an exnode with no default segment, a directory as `lio_rw_test`'s params). Each should say what's wrong, never crash, hang or abort. Last, `local_io.sh`: `lio_get` and `lio_put` of local files |
| `wrapper` | `posix_test` (`trunc`, `append`, `readonly`, `seekend`, `edges`, `creatrace`, `position`, `xattr`, `links`), `wrap_test`, with the owner and mode of new files, and `wfifo_test` through the wrapper, and `posix_test position` and `wfifo_test` again with the work queue on (`lfs/n_merge=128`) |
| `fuse` | `posix_test` (the same 9 modes) on both FUSE APIs |
| `cache` | `size_test`, `trunc_test`, `sysstats_test`, `clone_test`, `fscopy_test`, `fsrange_test`, `conc_test`, `leak_test`, `stats_test`, every `range_test` case, `copy_test.sh`, `put_test.sh` in both areas, `dio_test` in both areas with the config as it is, `min_direct=512ki` and `cache-direct`, `blacklist_test` in both areas |
| `crypt` | `crypt_unit`, then `crypt_test.sh`, about a minute |
| `linear` | `linear_test.sh`: the linear segment on the depots in 3 setups, and a segment `mk_linear` makes, about 25 seconds |
| `net` | `ns_test`: encrypted connections when the other end stalls, the handshake, plain clients and reconnects, then line reads (including the IBP client's and the depot's loops), a failed client handshake, `tbx_ns_sock_config()` on a connected stream and a negative timeout, on a local port with no server, about 25 seconds; `chk_test`: stream checksums the way the depot and the IBP client use them, plain and encrypted, with writes in pieces, a stalled reader and a byte corrupted on the wire, about 5 seconds |
| `mq` | `psk_test`: PSK key text and reloads of a scratch PSK file, with leak checking on, under a second; `mq_sig_test`: ZMQ contexts leave the program's signal handlers alone, under a second; `mq_iter_test`: listings through the remote object service client in a directory it makes, `mq_iter_<tag>`, one with an attribute glob whose attributes are never read, which the client has to drop from the stream before the next object, one asking for 2000 attributes, and attribute list listings into the caller's own buffer with an attribute missing, a few seconds; `rc_unit`: the remote object service client with no server, under a second; `rs_unit`: the remote object service server's handlers with no network, a few seconds; 40 `lio_ls` at once against the server, which all have to work, plus the failed logins in the server's notify log if it can be read, about 15 seconds |
| `gop` | `gop_test`: gop ops and ques on their own with no server, about 37 seconds |
| `toolbox` | `notify_test`, `thread_pool_test`, and `range_stack_test`, `que_test`, `pigeon_test`, `sl_test`, `isl_test`, `dnsc_test`, `lru_model_test`, `inip_test`, `varint_test`, `direct_io_test` and `test_que` in 2 setups from the LStore build, about 32 seconds. They're skipped if LStore wasn't built with `BUILD_TESTS` |
| `counters` | `hit_test`, `ppage_test`, `user_test` |
| `rw` | `lio_rw_test` with the write queue and with aio, if `HT_RW_PARAMS` (default `$HT_BUILD/rw_params.cfg`) exists |

**`run_os.sh`**: the object service test suites in `src/lio/os/test.c`, the inode DB tool, and the live server's inode DB under load, about 13 minutes.

| Section | What runs |
|---|---|
| `suites` | `os_test` runs the create/remove, attribute, locking and user locking suites, with leak checking |
| `faults` | `os_test` again with one failure injected in the client at each listing end, lock state read, open and close each suite makes in turn, about 120 runs. Each run has to finish without a hang, a leak, a sanitizer error, or leaving anything behind. It prints a line per suite and kind of failure, with how many of the failures the suite noticed. That number is only for information: a failure can land on a call that's expected to fail |
| `core` | `core_os_test`: `lio_fsck` repairs and removes of objects with a missing owner or exnode, or an exnode that doesn't parse, stopping a scan early, opening and removing such a file, moving a directory over ones holding each kind of object, moving over the last name of a hard linked file, a symlink's error counts, a remove whose exnode fetch fails, removing both names of hard linked files at once, moving over directories with glob characters in the name and files with the longest names, a symlink that can't be finished, the local end of a FIFO whose remove fails, a file with data in both the exnode and the metadata, and `lio_fsck` when it can't fetch the attributes or store a repair, and with a bad glob, a file linked or losing its other name while it's removed, and moves with names that end in a slash, `lio_fs_dir_is_empty()`, a name that becomes another file or a symlink while it's removed, moving something onto itself, not repeating a failed append, files that change while `lio_fsck` repairs them, the error a failed link gives, things made through a symlinked directory, removing `dir/.`, something showing up at the destination of a move, the error a failed remove gives, `lio_fsck` on a symlink without its links to the target's attributes, and the attributes `lio_mkpath_gop()` puts on the directories it makes, with leak checking.  Also `lio_rmdir` exit codes: 0 when removed, ENOENT for a missing name, ENOTDIR for a file, EIO when not empty, and success in regex mode when the remove works.  `-rp` regex paths in `lio_ls` and `lio_rmdir`, matched a path level at a time, and a path or object regex or glob that isn't valid stopping `lio_rm` and `lio_ls` with EINVAL before anything is removed |
| `inode` | `lio_inode_mgmt` builds an inode DB of a small tree in `$HT_WORK`, looks every object up and checks the path it gives, deletes one and checks it's gone. A missing start directory and a missing DB have to exit 1. Then it merges changelog entries the way the server's merge thread does, for a directory whose path is gone, a file and a directory moved to another directory, a directory renamed, and a file removed, and checks where each one ends up. Lookups through the in-memory LUT (`--lut`) have to match the DB's, the root included, and a shard count of 0 has to be refused, both for a new DB and in an existing DB's `n_shards`. Merging entries the DB already has can't change it: all the entries above are merged again, once directly and once through the LUT, then an entry for every object in the tree is merged twice into a DB just generated from it, then entries with the paths things had before the moves. `--fsck` compares the DB with what it should be after every merge, since a merge that breaks an entry repairs it on the next one |
| `inode_race` | `inode_race`: a merge racing the server's own DB updates, made deterministic. It merges changelog entries into a DB of its own with the same code as the server's merge thread and `lio_inode_mgmt --merge`, and a hook in the walk renames something at the racy moment, along with the DB update the server makes for it. The server makes that update after the rename, so each case runs with it landing before the merge writes and after. A directory renamed while the merge checks a path through it used to lose its entry and the ones below it. A parent directory renamed while the merge walks up the path used to leave the object with parent 0, as if it were in the root, plus an entry for inode 0. An object renamed after the merge read it used to get its old name back. Each case also checks the rename happened during the merge, or the race wasn't tested. Then `rocksdb_get()` is replaced so another thread renames or removes an object right after a DB read, the way another server thread can. A LUT miss refilled from the DB used to put the old entry back in the LUT, and an exec-modify's ftype update used to write back the old name. The other thread gets 1s, so where the reader holds the lock its update lands after the read instead. Last, a merge checks an object while every lookup under a directory above it fails with `ETIMEDOUT`, failed in the test process itself. A failed lookup used to be taken as the object being gone, so the merge removed the directory's entry. And a merge entry for a directory that's been removed: the lookup of the missing directory set the entry's ftype to 0, so the merge skipped the dir DB and left the directory there. Then a merge entry through a directory without a `system.inode`, for which the server returns `OS_INODE_MISSING`: the merge stored that as the directory's inode, and the server then took it as the current record of every new object and gave the ones set with just an inode its parent. It also checks such a record left by older code is ignored. The LUT's dentry table, as FUSE uses it, after another client moves a file to another directory keeping its name: the new name was added as a hardlink's, keeping the old parent and name. A merge entry while the DB reads of a directory fail, failed in the test process by the `rocksdb_get()` wrapper: a failed read was taken as missing, so the merge removed the entry. And a merge entry when the DB has a parent loop: the lookup returned success with 32k entries, which can overrun the server's buffer for `os.inode.lookup.binary`, and the merge has to repair the loop. The LUT's oldest epoch after its oldest records are removed: it only moved when a record of the current epoch was removed, and could then go past the current one. Records read back that are too short for their header or name are ignored instead of read past, and a put replaces them. A lookup with no dentry wanted, with and without the LUT. An ftype changed from a directory leaves the dir DB. A LUT name lookup and a merge entry too long for their buffers. And deletes that fail, failed in the test process by a `rocksdb_delete()` wrapper: they were reported as done, so the merge said it removed an entry that was still there. The test's output is line buffered, so with the old code the lines before a sanitizer abort are kept |
| `create` | `create_test`, then `lio_touch -ex` and `lio_mkdir -ex`. `create_test mkpath` runs `lio_mkpath_gop()` with an id and no exnode, the way `lio_fs_mkpath()` calls it: one level under a directory that's there, 3 new levels, and a file 2 levels down. It passed the id where the exnode goes, and its loop only made directories that were already there and never made the last one. Everything has to be there with the right type and the id, and each directory has to have its parent's exnode. `create_test exnode` creates a file with an exnode given, the way `-ex` does. That skipped fetching the parent's inode and sent uninitialized memory after the inode, which the server kept in `system.inode`. It has to be just the inode, and the server's inode DB has to give the file's path. Each tool gets two paths, so two creates use the exnode. The create used to free a given exnode twice, and the tools freed it before the creates ran |
| `escapes` | `osl.sh osesc` plain and through the attribute cache, then `esc.sh normal`: paths, attribute names and attribute links that lead out of where they should, and the path ACLs of what an attribute link leads to. About 15 seconds. See "Paths, attribute names and attribute links that lead out" |
| `attrs` | `osl.sh osattr` plain and through the attribute cache: attributes that can't be stored, negative sizes removing them, `os.append`, how many names a remove reports, removing a file only if it has the given inode, moving a file onto itself, files linked and removed at once, directories removed or replaced while things are made in them, files looked up while they get their first hard link, and moves that aren't allowed, also with shards |
| `pacl` | `pacl_test`: the path ACL rules, with no server, a few seconds. See "Object service locks and renames" for it, and for `osacl` and `osrm`, which also use path ACLs |
| `cache` | `tc.sh` for each `tc_test` case: the attribute cache (`os_timecache`) over the local object service in-process, no server, with leak checking. Its settings (`cleanup_interval`, `path_seq_slots`, `limit_cache` order), updates through attribute links, regex sets and removes, lock, open and remove aborts, iterators, reads racing writes keeping old values out of the cache, attribute link loops, copies onto links, multi-key sets that partly fail, timeouts too big for an int, blocking opens of uncached files, and stats of deep paths racing purges. About 30 seconds. `tc.sh setlink` shows a known limitation (a set through an attribute link the cache hasn't seen leaves the target's cached value until it expires) and fails |
| `inode_live` | The live server's inode DB. First `system.inode` is set to values shorter than the one before: alone, and after a longer one in the same request, with the parent and without. The server didn't terminate the value, so it used to pick up digits left in its buffer and file the entry under the wrong inode or with a parent that doesn't exist; a FUSE create came out like that. Each one has to resolve through `os.inode.lookup`. Setting an inode another object already has gives the object a new one instead, and setting an object's own inode again keeps it. Then the DB under load: 4 processes make file and directory changes through a FUSE mount (`posix/inode_load.py`): files created, appended to, renamed, moved and removed, a few kept open and written while they're moved, some past 1 MiB, and directories created, renamed, moved and removed with what's in them. Meanwhile the server merges a changelog every few seconds, made the normal way: `lio_inode_mgmt --generate` of the tree, then `--missing` against the live DB. Each changelog also has an entry for every object, and the last round's entries, which are stale by then. When the load stops, with no merge since, the live DB has to match a fresh DB of the tree, the inodes of everything removed have to be gone from it, and `os.inode.lookup` through the server has to give each object's path. Then every entry from every round is merged again and it's all checked again. Each load process checks its directory holds exactly what it made, contents included. Needs your own server: see "The server". `INODE_LIVE_SECS` sets how long the load runs (180) |

## Known failures

As of commit `0a9d8b7f`, with full `run_io.sh` and `run_links.sh` runs, on the dev2 test setup. Neither the server
nor any client printed a sanitizer error.

| Where | What | Why |
|---|---|---|
| `run_links.sh open`: `fdops` on high-level FUSE | 28 wrong, all `unlink, rmdir` with `Stale file handle`: `fstat`, `fchmod`, times, xattrs and reopening through `/proc/self/fd` (14 for each size) | Stock libfuse: once the removed file's directory is removed too, the high-level API can't make a path for it, so a call the kernel sends without the file handle gets `ESTALE` before `lio_fuse` sees it. Reads, writes and `ftruncate` carry the handle and pass. Low-level FUSE passes |
| `run_io.sh append`: `appends 2` with `cache-direct` | `rc=124`, timed out, in both areas | Only slow: about 20 appends a second, since each one rereads and rewrites data on the depots. It passes with a longer limit |
| `run_io.sh cache`: `trunc_test` | Old data reads back after a shrink and regrow | The deferred LUN regrow issue |
| `lkwx.sh caseflock` (not in the regression runs) | 4 or 5 wrong, all in case 8: `readers behind the one that's closed` | By design over the network: the server's close waits for requests still in progress on the same handle (`os/remote_server.c:1428`), so the closed file's lock request runs to its timeout and the readers behind it time out. In-process (`osl.sh lkw caseflock`) it passes |
| `run_links.sh open`: `other` on low-level | 2 wrong: `link, unlink` gives `ENOENT` | Bug 23: the server's inode lookup fails for a hard-linked file once its first name is removed. The os/file driver tracks only 1 entry per inode, so it can't follow hard links |
| `fuse_posix.sh other` on high-level (not in the regression runs) | All 14 wrong: after another client renames or replaces an open file, the handle still uses the old name | The high-level API works by name |

## Comparing libraries

To see whether a change fixed something, or broke it, run the same test against two `liblio`s:

- `savelib.sh name` copies the current build's `liblio` to `$HT_WORK/libs/name`. Save one before making a change.
- `altlib.sh name file ...` builds a `liblio` with some source files recompiled, without touching the main build. It
  uses CMake's recorded flags and link command, and the objects already in `HT_BUILD`. `file` is relative to `src/lio`,
  like `os/file.c`, or `file=path` to compile it from somewhere else. This is useful when something else is using the
  main build.
- `LIB=name` (or a directory) in front of any script runs everything in it with that library, for example
  `LIB=before ./osl.sh osl sharet 15 16`. The `lio_*` tools and `lio_fuse` use it too.

The test programs and tools find their libraries through a run path, so `LD_LIBRARY_PATH` overrides them. Only
`liblio` is swapped; the other libraries still come from the build. `server.sh` can't pass `LIB` through `lio_server_wrapper.sh`: the
wrapper starts the server with `newgrp`, which is setuid, so `LD_LIBRARY_PATH` is dropped. `server.sh` refuses `LIB` in
that case. To run a server with a saved library, set `HT_SERVER_CMD` to run `lio_server` directly, with the
wrapper's arguments.

## Cleaning up

Tests remove what they make, but a crash or an interrupted run leaves things behind. `clean.sh` unmounts the harness's
FUSE mounts and removes everything named `<name>_<tag>` in the two test areas (names from `HT_NAMES` only). It refuses
to run while harness programs are running.

`clean.sh` finds what to remove by listing the test areas, so it can't find `esc_<tag>`, the symlink `esc.sh` makes
that leads out of the namespace. The server hides it from listings and won't remove it by name. `esc.sh` removes it
before it starts, so if a run was interrupted, run `esc.sh` again.

Files deleted while open go to `/.lfs` until they're closed. When a process crashes they stay there. `clean.sh`
counts them. `clean.sh --lfs` removes the ones `hl_test` and `sym_test` left. Their names have the program's name
and pid but not the user, so only use it when nobody else is running those programs. The ones `lio_fuse` leaves
can't be told apart from anyone else's, so they're only counted.

## The tests

Each script's header has its usage. These are the programs.

### Links, symlinks and renames through the LIO API

**`hl_test`** (`hl_test.sh normal|encrypted MODE [LIO options]`) has many modes, each a separate test:

| Mode | What it tests |
|---|---|
| `rm` | Every way to remove a link, with the file linked in different ways |
| `free` | The data is freed with the last name and not before |
| `open`, `open2` | Hard linked while it's open, then removed |
| `stat` | Linked or unlinked by another process right after we looked at it |
| `names` | Both names open; one is closed and its name changed, then the file's changed through the other |
| `alias` | The same file through a symlinked directory |
| `fifo` | A FIFO made through the FS layer, opened, then kept, removed, renamed, or renamed and removed while open. Then a FIFO and a socket, each renamed to an unused name: the attributes go with it and a new file can use the old name. Then `os_fsck` and `lio_fsck` over a directory with a FIFO, a socket and a file, which should find nothing. FIFOs and sockets are off by default, so it needs `--ini-hint-add lfs/enable_fifo=1 --ini-hint-add lfs/enable_socket=1`; without them the creates fail with EOPNOTSUPP |
| `rename` | Renames with the files open |
| `ro` | Renaming a file over one that's open |
| `rf` | Failed renames of open files |
| `rd` | Files inside a directory that's renamed |
| `dd` | Files open inside a directory that's renamed: twice, back again, over an empty directory, unlinked before or after, and so on |
| `cr` | Renaming or removing a file while it's being closed |
| `busy` | Renaming and removing a directory while 16 threads keep opening and closing files in it |
| `hc` | Two files being closed while their directory is renamed |
| `hot` | 16 threads opening and reading a file while it's renamed |
| `sl` | Files reached through a symlink to a directory that's renamed |
| `dstress` | Threads using files while the directories they're in get renamed |
| `rstress`, `rone` | Threads each replacing the same file with their own, with it open, removing it at times |
| `ostress` | Threads replacing, removing and failing to rename their own open files |
| `nstress` | Lots of threads using a file with lots of names |
| `sd`, `sd0`, `sd1` | Files opened through symlinked directories (all, even, odd cases) |
| `so` | Opening, writing and closing through a link while the directory it points to is renamed back and forth |
| `sv` | Switching what a link points to while other threads use it. An open should never fail |
| `sx` | One process switches what a link points to while another opens it. `hl_test.sh` runs the two halves, `sx1` (the switcher) and `sx0` (the opener), at the same time; either alone tests nothing. Every open has to work: the server replaces the link in one step, so its name never goes missing |
| `sxl` | `sx` with an opener that uses the LIO API (`sx2`) instead of the FS layer. The API follows the link itself, so this is the one that can end up opening the link instead of what it points to, which shares the segment with the real file's handle and crashes. Both openers check for that. Every open has to work, as in `sx` |
| `rl` | Links moved, replaced and removed while the file they lead to is open |
| `rx` | Every kind of object renamed over every other kind |
| `tm` | How long things take (no pass or fail) |

The attribute cache can't see what another process does until it times out, so with it on: `HL_CACHE=1` skips the
`open`/`open2` case where another process removes the first name, and `SDNOLL=1` skips the `sd` cases that go through
`LL` (a link to a link) and a few others like them. `HL_ALL=1` prints every `WRONG` line instead of the first 30.

**`sym_test`** (`sym_test.sh normal|encrypted MODE N`): opening a file by its name and through symlinks, including
broken links. Modes are `share` (the same file open by its name and through links at once), `broken` (links that go
nowhere), `stress` (N seconds of threads doing the same), `fs` (the same through the `lio_fs` calls) and `lock`
(`fs` with internal locks; pass the lock mode options) and `rel` (relative links in the middle of a path, `..` after a
symlinked directory, and relative attribute links, each set up so that following it from the wrong directory gets a
different file or value; the attribute cache has to follow them from where they really are, like the server). `rp`
only prints what the path lookups return.

**`sdw_test`** (`sdw.sh`, or directly on a FUSE mount): plain POSIX calls on a file opened by its name and through
symlinked directories, after its directory is renamed (directly or through a link), the file is renamed, its parent
is renamed, or it's unlinked through a link. Written data has to survive, at 5000 bytes and 3 MB, with `open` and
`fopen`.

**`cpself.sh`**: `lio_cp` of a file onto itself by name, through a hard link and through a symlink. The file has to
survive. The `ERROR with copy` in brackets is `lio_cp` refusing, which is right. The same for a local file with
`--local`, onto its own hard link and a symlink to it. Then through a private FUSE mount with
`-no-auto-lfs`, so `lio_cp` sees a local file: to the mount, from it, from it to another name as the control, and to
it after the mount cached that the name wasn't there. Here the bracket has `ERROR: Source and destination are the
same!`. Then copies that fail part way, into new and existing LStore and local files. Only a destination the copy
made is removed. The local reads fail with `strace` fault injection, skipped without `strace`, and the local writes
with `ulimit -f`. Last, `lio_cp -rd` where a directory can't be made: an empty directory whose name is a file, locally
and in LStore, and a new destination in a read only directory. Each has to fail and say which directory. The control
copies a tree with an empty directory, which has to work and make it.

### POSIX tests on FUSE (`posix/`)

Run with `fuse_posix.sh TEST low|high normal|encrypted [args]`. Each runs in its own directory on its own mount.

| Test | What it tests |
|---|---|
| `fdops` | Every operation on an open file (read, write, `fstat`, `ftruncate`, `fchmod`, times, xattrs) after the file is renamed, removed, replaced, or its directory renamed or removed. Takes an optional delay in seconds |
| `fdrace` | Open files used while other threads rename, remove and replace them. Takes the number of seconds |
| `rmwrite` | A file being written is removed by another process while the writes keep going: by `rm` through the same mount, then by another client with `lio_rm`. Under 1 MiB, well past it, and growing past it after the remove. With `rm` everything has to work as POSIX says, and the pending delete in `/.lfs` has to be gone after the close. `lio_rm` frees the data at once, so `lio_fuse` can't store the file at the close and has to report it. The program never sees that: the kernel doesn't wait for the release, and the high-level API's libfuse throws its answer away. So it's checked in `lio_fuse`'s own counters (`kill -USR1` dumps them to `$HT_OUT/fuse_<name>.info`): one close error per file. What the program got back is printed on `NOTE` lines. Nothing may hang or crash, the name has to stay gone, nothing may be left behind, and the mount has to keep working |
| `other` | Open files renamed, replaced, linked and unlinked by another client (the `lio_*` tools) |
| `pdir` | Renaming a directory with open files in it |
| `phl` | A file with two hard-linked names, both open at once |
| `prn` | Renaming over an open file, and failed renames of open files |
| `swap` | An open file is renamed and something else takes its old name |
| `wcr` | Write, close and rename straight away. Nothing can be lost. Takes a count |
| `plink` | Symlinks: making, reading, following, sizes, `cp -a` and `tar` of a tree of them |
| `rnl` | Every kind of object renamed over every other kind, on a local disk and then on LStore, and the results compared |
| `szl` | Whether symlink sizes are right (`szl.py make|list|stat DIR`, run by hand) |

`fuse_tests.sh` runs `prn`, `pdir`, `phl` and `wcr`, plus `sdw_test` through symlinked directories, on both APIs.
`own.sh` shows the owner and permissions of what you make on FUSE and whether you can use it. It doesn't pass or fail;
it's for comparing mount options.

### Object service locks and renames

These test the server's object service (`src/lio/os/file.c`).

**`osl`** (`osl.sh osl MODE SECS THREADS [rename delay in us]`) runs the object service in-process. Threads open, lock
and use files while another thread renames their directory, checking every value they read back and that no locks are
left at the end. `AZ=fake` uses the fake authorization instead of path ACLs.

| Mode | What it does |
|---|---|
| `imm` | Plain opens, each thread its own file |
| `own` | Locked opens, each thread its own file |
| `share` | Locked, and waiting for each other |
| `sharet` | Everyone wants the same file and gives up right away (timeouts behind other waiters) |
| `flock` | User locks (`flock`) instead of open locks |
| `viareal`, `vialink` | Renamed through a symlinked parent; opened by the real name, or through the link |
| `mixed` | A mix of the two, unlocked |
| `link` | The symlink itself is renamed |
| `dirs` | A higher directory is renamed |
| `two` | Two directory renames at once |
| `files` | Files and directories renamed |
| `list`, `listfl` | Listings and the path-based calls at the same time (`listfl` with user locks) |
| `sib` | Other files open with similar names |

**`oslx`** (`oslx.sh normal|encrypted MODE SECS THREADS`) is the same against a real server.

**`osrm`** (`osrm.sh`) removes symlinks under path ACLs, in-process. The objects are made with `osl/pacl.cfg`, then the
removes are tried with `osl/pacl_rw.cfg`, where `/w` is writable and `/r` is read only. Whether a symlink can be
removed has to be decided by where the link is, not by what it points to: a link in `/w` to a file in `/r` can be
removed, and a link in `/r` to a file in `/w` can't. Neither remove may touch what the link points to. Renames out of
`/r`, into it, and over a file in it have to fail with `EACCES` and leave both names as they were.

**`osacl`** (`osl.sh osacl visible 0 1`) checks what an account can do, in-process, with an object it can only read
(`/osacl_ro`) or only see the name of (`/osacl_none`). Each is its own path ACL prefix in `osl/pacl.cfg`, and the other
account, `acl_reader`, is a copy of the test's creds with its ids changed. It mustn't be able to open either for
writing or with a write lock, change their attributes, or set or clear their exec bits. Nor can it hardlink either to
`/osacl_hl`, where it can write, and change the exnode through that name. It can read everything on `/osacl_ro`, but
only the attributes other than the exnode and the data in the metadata on `/osacl_none`, by opening it or by listing
it. It can set the exec bit on its own file and hardlink it. It can copy an attribute from `/osacl_ro` to its own file,
but not the other way.

**`pacl_test`** checks the path ACL rules with no server, in a few seconds. Each case runs in its own process
(`pacl_test [case]`), so a crash only fails that one. `lookup` compares the rule each path gets with the longest matching
prefix, for 300 random sets of prefixes with names like `a`, `a-b` and `a.b`, and with every hint. `bad` has files that
have to be refused, like one with no `[path_acl_default]` or with `other=none`. `defonly`, `many` and `slash` are a file with
just the default, 300 users and groups in a section, and prefixes ending in `/`. `print` loads what's printed and prints
it again. `override` checks the attributes that replace the owner, mode and ACLs, and perms that aren't valid. `filter`
is the read-only exnode filter, and `cmd` an NFSv4 command that fails. `held1`, `held3`, `race` and `reload` reload the
rules while hints are held, while 6 threads use them, and through the check thread, also with a bad file. `ids` has uids
and gids that aren't numbers and a prefix with two sections, which have to be refused. `names` looks up two users from 4
threads. `type` checks that a file that's a prefix isn't shown as a directory, and that perms without a file type keep the
object's. `nfs4` is the default's NFSv4 text filling in for what a rule leaves out. `window` uses a hint with the old
rules just before switching to the new ones. `retry` makes the temp directory after the 1st load fails without it. `nofd`
loads the rules with no file descriptors left. `fetch` uses `liblio`'s `lio_fetch_config()` on a file changed twice in a
second. `stack` makes the ACLs on a thread with a 1 MiB stack. `numbers` checks the ACLs made for users and groups given by
name. `nss` fails the name lookups like a name service that's down, then lets them work. `prefix` has prefixes that can't
match anything, and `flags` the values that turn an override on. `repeat` lists a user or group more than once, and `acctmix` an account. `posix` compares the POSIX ACLs made from random rules with the access checks, and `clock` moves the clock back under the cached user information. `mapping` splits an account's GIDs over several sections.
`nfs4real` makes real NFSv4 ACLs and checks that nothing's left mounted. It's skipped without `min_fuse`, the `nfs4_*facl` tools, or FUSE.
`sigchld` does the same with `SIGCHLD` ignored, when the rules can't load. `tree` checks what `pacl_check`
prints for `--print-tree` and `--path-tree`. The errors and warnings these print are expected. The temp files
for the POSIX ACLs go in `$TMPDIR` or `/tmp`, which has to support them.

**`oscopy`** (`oscopy.sh local|normal|encrypted`) copies an attribute between two open files
(`os_copy_multiple_attrs`) for every ordered pair of 10 files, a file and itself, and a file opened through a symlink.
The copy has to lock both files. `local` runs the object service in-process like `osrm`; `normal` and `encrypted` go
through the server. A copy that doesn't come back in 60 seconds prints `HUNG` and exits with 3.

**`lkw`** (`osl.sh lkw MODE SECS THREADS`) checks lock waits and timeouts exactly, in-process. `case` runs 7
scenarios and checks who gets the lock, and when, to within a fraction of a second: timeouts at the head, the middle
and the end of the line, readers behind a writer that gives up, and so on. Then it aborts an open that's waiting,
one made through a symlink, and one whose file is renamed while it waits. `caseflock` runs the 7 with user locks,
then closes a file while its lock request waits, then unlocks and locks again on the same handle, and upgrades a
read lock, each time checking that another handle can't get a write lock too. `stress` runs threads taking read and write locks with short
timeouts and checks they never overlap, nobody gives up early and nothing is left locked. `stressmove` adds renames.
`stressflock` and `stressmoveflock` use user locks.

**`lkwx`** (`lkwx.sh normal|encrypted MODE SECS THREADS`) is the same against a real server. `PROBE=1` shows who holds
a lock that's still held at the end.

**`os_test`** (`run_os.sh suites|faults`) runs one of the suites in `src/lio/os/test.c` (`os_test -c cfg dir
cr|attr|lock|ulock [fault K]`) in an empty LStore directory. With a fault it wraps the client's object service calls
and fails the K-th one: `listend` (a listing returns all its objects and then fails), `lockread` (a read of a lock
state attribute, so a locking suite fails with requests still waiting), `open`, or `close` (the object is closed but
the close reports a failure). It prints `COUNTS` with how many of each call the suite made, which `faults` uses to try
every K. The server isn't touched.

**`login_test`** (`logins.sh logout|kill`) makes a file, write locks it, and starts more write locked opens of it that
wait. Then it logs out with them still waiting, or sleeps to be killed.

### Paths, attribute names and attribute links that lead out

These test that the server's object service (`src/lio/os/file.c`) keeps clients inside its namespace, its
`base_path`'s `file` directory, and that the attribute cache (`os_timecache`) resolves the same way.

**`osesc`** (`osl.sh osesc plain|tc 0 1`) runs the object service in-process, so it can make what the API can't on
disk: `BASE/outside`, a directory next to `file` with an attribute `user.v=outside`, and attribute links. `tc` puts
the attribute cache over the object service; the test adds the options for that, and checks the reads really come
from the cache. Before these fixes, 90 checks failed in `plain`, and `tc` crashed.
- Paths above the root (`/..`, `/../hardlink`, `/d1/../..`) or through `/d1/d2/esc -> ../../..` have to be
  refused by `stat`, `lstat`, `exists` and `realpath`. Ones that go out and come back in (`/../file/d1`) resolve to
  where they land. A symlink that leads out can't be removed by name, but it can be removed as a symlink.
- Attribute names with a `/`, or that are `.` or `..`, have to be refused by every call that takes one: getting and
  setting (`_^FA^_c/user.v` through a directory reaches its file's attributes), `os.attr_link.*`, `os.attr_type.*`,
  listings, making attribute links, moving and removing (`v_size` -2). They used to read and write files anywhere the
  server could, including another object's attributes. Nothing outside the namespace may change, and no file may be
  added there.
- Attribute links that lead out of the namespace (relative, or absolute with `..`) can't be followed. Ones that go
  out and come back in can. The cache has to resolve `/user.v` (the root's), `user.v` (no `/`: the holder's directory)
  and a link that names no attribute like the server, and can't store a value where a wrong resolution would.
- In `plain` only, links are checked against the path ACLs in `osl/pacl.cfg` for `acl_reader`, `osacl`'s other
  account. It can only read `/osesc_ro` and can't use anything in `/osesc_none`. Through attribute links it holds, it
  has to get `/osesc_ro`'s exnode without the write and manage caps and nothing from `/osesc_none/f`, in a listing
  too, and writes through them have to fail. It used to get both exnodes with every cap, and could overwrite them.
  The attribute cache doesn't keep values apart by account, so `tc` leaves these out.
- Chains of attribute links made with the API: 21 links to `c`'s `user.v` resolve, and 22 are refused. 22 whose last
  link's raw target is the host path of `BASE/outside`'s `user.v` can't read or write it. At the depth limit the
  last link used to be opened unchecked, so the host followed it: both modes read `outside` and wrote over it.
- Listings of files only, with no symlinks, like the warmer's: al's own `user.v`, `i` resolves, `o` and `h` (a link
  whose raw target is the host path of `outside`'s `user.v`) and `chout`'s 22 links get nothing, and in `plain`
  `acl_reader` gets `/osesc_ro`'s exnode read-only, directly and through `x`, and nothing through `y`. `run_os.sh
  escapes` also runs `plain` with `PITER=1`, which turns on the parallel listings (`piter_enable`) the warmer uses.
  Those used to read the attributes with a bare `fopen`: `h` read the host file, `i` and `x` got nothing and
  `acl_reader` got every cap.
- In `plain`, `acl_reader` and the paths in `/osesc_ro`'s attribute directory `/_^FA^_/_^FA^_osesc_ro`, which is
  under the default rule: removing `user.v`, creating an attribute and moving the exnode out by their paths fail, and
  a symlink to the exnode can be made but not resolved or opened. Removing `user.v` and making a usable link used to
  work, so an account that could only read an object could delete its attributes.
- In `plain`, `fsck` on `/osesc_ro` with its attribute directory moved aside: `acl_reader` can have it reported but
  can't repair or remove it, and `tester` can repair it. Fixes used to need only read access, so `acl_reader` could
  remake the attribute directory and remove the object.
- Last, the bare `os.attr_type` and `os.attr_link`, which used to read past the end of the key.

**`osattr`** (`osl.sh osattr plain|tc 0 1`) also runs the object service in-process. A file size limit fakes a full disk:
an attribute that doesn't fit has to fail and keep its old value. Every negative size has to remove an attribute, not just -1 and -2 (unfixed, -3 and below stored
an empty value and reported success). It also checks `os.append.<attribute>` and `os.timestamp.<attribute>`, that a
remove reports how many names the file had, and 400 files that are linked and removed at once. The link used to lose
its attributes, and an attribute that was cut short was reported as stored.

**`esc`** (`esc.sh [normal|encrypted]`) makes `<area>/esc_<tag>`, a symlink with one more `..` than the area is deep,
so it leads to the server's `base_path`. Then it checks paths above the root and through the link the way `osesc`
does, through the server, with and without the attribute cache, and removes the link. It only looks things up, so it's
safe against any server. See "Cleaning up" if a run is interrupted.

### Reads, writes, truncates and the cache

| Program | What it tests |
|---|---|
| `race_test` | Races in `lio_base_rw.c`, `lio_core_io.c` and the stream buffer. Modes: `paths`, `stress`, `stream`, `truncread`, `flush`, `flushempty`, `wqclose`, `wqmode`, `wqofd`, `wqboff`, `wqlimit`, `seekend`, `seekcur`, `fdpos`, `trunc`, `truncz`, `starve`, `copystress`, `copymd`, `copyempty`, `copyfail`, `pastend`, `rexeof`, `pastseg`, `iovbad`, `fail`, `tierfail`, `deleted`, `append`, `appfail`, `apptrunc`, `cpsrc`, `l2lerr`, `cpbad`, `maxsize`, `cpleak`, `cpexec`, `mkexec`, `tiertrunc`, `tierattrs`, `tierflip`, `negtrunc`, `zerowrite`, `openflags`, `creatrace`, `bigio`, `tbufbig`, `tbufskip`, `tbufset`, `tbufnext`, `segtool`, `fifopos`, `fifoerr`, `fifoopen`, `fifobad`, `fifothread`, `flockabort`, `fifononblock`, `fifofs`, `fifoespipe`, `openacl`, `brokenlink`, `dupseg`, `aclbad`, `aclattr`, `fsxattr`, `owner`, `wqshut`, `shutdirty`. Hung runs exit with code 3, and `trunc` saves a backtrace in `$HT_WORK/trunc_bt.txt`. `bigio 1` skips its read of 2G from a small file, which loops forever on a library without the fix. `pastend` and `pastseg` send their reads straight to the handle's read op, since `lio_read_ex()` stops at the end now. Each `pastseg` read uses a new handle so the stream buffer's empty. `pastseg` with the work queue aborts on a library without the work queue's fix for ranges longer than the buffer, and `iovbad` is stopped by ASAN on one without its fix. `tbufset` fails its hung check after 60 seconds on a toolbox library without the fix. `tbufnext` is stopped by ASAN on a toolbox library without the fix. `cpbad` is stopped by ASAN on a library without the fix. `iovbad` tries its offsets on a small file only, so a library without the fix keeps them in the metadata. `maxsize n` checks that `max_file_size` is n and tries it out, so it's run with `--ini-hint-add lio/max_file_size=n`, with n at most 500K so the file stays in the metadata. With no n it checks the default is used, and with -1 that it's capped at `EX_OFF_MAX/2`. Those are also what a value that isn't positive, or is too big, gets. It writes `$HT_WORK/maxsize_src.dat`, which it removes. It only tries ranges past the biggest offset on a copy to a local file, so one without the fix can't send them to the depots. `tierflip n` runs for n seconds (default 20) and writes `$HT_WORK/tierflip_PID.dat`, which it removes. The interleaving it catches is rare, but in 60 seconds a library without the fix failed about 1 copy in 6. `rexeof` aborts on a library without the fix. On a library without the fix `fdpos` stops at its write of -5 bytes, which reads past the end of its buffer (ASAN aborts it) and copies that into the small file. It's before the 3M file so no negative length goes to the depots. `fifopos`, `fifoerr`, `fifoopen`, `fifobad`, `fifothread`, `fifononblock`, `fifofs` and `fifoespipe` need `--ini-hint-add lio/special_file_prefix=...` to keep the FIFO's local end out of `/tmp`. `fifobad` only catches a library without the fix when the client's notify log is on, as it is in the dev2 setup. `mkexec` checks the server's object service, so it needs a server with the fix. `cpleak` measures the heap with ASAN's count of the bytes in use, or `mallinfo2()` without ASAN. `wqshut` and `shutdirty` leave their file open at `lio_shutdown()`, so `run_io.sh` removes it. `shutdirty` wraps `gop_tp_context_destroy()` and `fifoopen` replaces the FIFO's `system.exnode` for a while and puts it back. `openacl` writes a path ACL file and an `lfs` section using it to `$HT_WORK`, merges them into the config and makes `PATH.acl` and `PATH.aclr` directories, which it removes. `brokenlink` makes `PATH.bl` and `dupseg` makes `PATH.dupseg`, which they remove. `dupseg` looks at the cache's list of segments so it's built against the library's internal headers. `owner` checks `chmod` and `chown` with `perms_override`, which follow the Linux rules, and who owns a new file or copy, using made up users, and makes `PATH.owner`. `fsxattr` checks who can get and set the `system.tape` attribute, that bad values are refused, and that setting an attribute doesn't keep the lock `rw_lock_attrs` takes. It also makes its own path ACL file, and `PATH.fsxattr`. `aclattr` checks the attributes that override a path's POSIX and NFSv4 ACLs (`posix_override` and `nfs4_override`), with an ACL made from the rules and without. Like `aclbad` it makes its own path ACL file in `$HT_WORK`. It makes `PATH.aclattr` in LStore and removes it. `aclbad` writes a path ACL file with a rule missing its account, and an `lfs` section using it, to `$HT_WORK`, then fixes the file and waits up to 15 seconds for it to be reloaded. It makes `PATH.aclbad`, which it removes |
| `append_test` | Appends from many threads, `readv`, `writev`, appends racing truncates, reopening. Modes: `appends`, `readv`, `writev`, `vec`, `truncs`, `reopen` |
| `open_test` | Opening with truncate while the file's open (`otrunc`, `race`) or not, where the emptied file's data should be in the metadata (`otier`), what failed I/O returns (`ioerr`), and a truncate on open that can't be done, with the file already open or not (`failtrunc`) |
| `posix_test` | Plain POSIX: attributes and lists of them that don't fit in the buffer (`xattr`), `stat()` and `lstat()` of symlinks, broken ones included, and renaming a file onto itself or a hard link over another name of the same file (`links`, with `hl` for high-level FUSE, where libfuse hides the other name first if it's open, so the 1st name is lost and that case is skipped), `O_TRUNC` on an open file, `O_APPEND` through `fcntl`, failed writes, `lseek` from the end and writing there, and edge cases: negative sizes and offsets, 0 byte writes, opening a file that isn't there without `O_CREAT`, `O_RDONLY` with `O_CREAT` and `O_EXCL`, reading or writing a descriptor that isn't open for it, including 0 bytes, and `ftruncate()` on an `O_RDONLY` one (`EINVAL`). `creatrace` has 8 threads open the same missing file with `O_CREAT` at once: without `O_EXCL` every open works, with it exactly one does. `position` checks the file position like Linux: `pread()`, `pwrite()` and the vector calls with an offset leave it alone, even on an `O_APPEND` descriptor where `pwrite()` still appends, a failed write leaves it alone, counts too big for a `ssize_t` fail (`EFAULT`, or `EINVAL` for one `iov_len`), a negative iovec count is `EINVAL`, where the wrapper returned 0, a read or write ending past `INT64_MAX` is `EINVAL`, where the wrapper said a write was done when nothing was and the position went negative (only on the small file, so a wrapper without the fix keeps it in the metadata), and 2 threads writing then reading through one descriptor see each record once. Modes `trunc`, `append`, `readonly`, `seekend`, `edges`, `creatrace` (optional rounds, default 20), `position`. For FUSE, the wrapper or a local disk. `edges` only does negative truncates to a small file. On a library without the fix a big one would send a negative truncate to the depots |
| `wrap_test` | Through the wrapper (`wrap_test FILE SIZE`): writes a file, `fsync()`, `fdatasync()` and `syncfs()` on it and `fsync()` on its directory, which used to fail with `EBADF` since the wrapper didn't wrap them, appends with `writev` and `O_APPEND`, and reads it back with `readv` and `preadv` |
| `wfifo_test` | FIFOs through the wrapper (`wfifo_test PATH [LOCAL_FILE]`): with `LOCAL_FILE`, a write through a 2nd handle after the 1st is closed and a local file opened, which has to go through the FIFO and leave the local file empty. With the work queue on (`lfs/n_merge`) a FIFO's I/O used to go through the 1st handle's local end, whose number the local file could get once it was closed. Then `O_NONBLOCK` opens, `fcntl(F_SETFL)` with `O_NONBLOCK`, `pread()`, `pwrite()`, `preadv()`, `lseek()` and `ftell()` failing with `ESPIPE`, `ftruncate()`, `fsync()` and `fdatasync()` failing with `EINVAL` while `syncfs()` and opening with `O_TRUNC` work, and a rename while a reader waits for a writer in the same process. The wrapper doesn't wrap `mkfifo()`, so it makes the FIFO with `open(O_CREAT)` and `S_IFIFO` in the mode. Needs `WRAP_HINT` with `lio/special_file_prefix` to keep the local end out of `/tmp` |
| `psym_test` | Plain POSIX symlink checks (`psym.sh` runs it on a local disk and through the wrapper) |
| `rdt` | The types `readdir`, `readdir64` and `readdir_r` return (`rdt DIR make|check|clean`), for FUSE or the wrapper |
| `size_test` | Growing a file with appends of a byte and of many pages, checking the size and data each time and after reopening |
| `trunc_test` | Shrinking a file to the middle of a page and growing it again. The grown part has to read back as zeros |
| `clone_test` | Copying a file whose newest data is still dirty in this process's cache |
| `copy_test` | Copying a range of one LStore file into another (`lio_cp_lio2lio_gop`) with `copy_file_range` semantics. `copy_test.sh` runs every case |
| `put_test.sh` | `lio_put` (`lio_cp_local2lio`) of part of a local file into an LStore file, read from the file, a pipe, or a stdin positioned past its end, with and without truncating, into files whose data is in the metadata or the segment, and puts with no data at an offset past the metadata limit. Checks the size and data. `run_io.sh` shows only the cases that fail and the summary |
| `local_io.sh` | `lio_get --local` and `lio_put --local` of a file that doesn't end on a block, with direct I/O and with it turned off by `--no-direct-io` and `--no-direct_io`, and a put to a FIFO read 1000 bytes at a time. The copies have to match. Reading a directory, also before a good file, and writing to `/dev/full` have to exit with an error. `local_io.sh [dir]` puts its files in `dir` (default `$TMPDIR` or `/tmp`), which should fail misaligned direct I/O, like ext4 |
| `range_test` | Copying a range into a new file |
| `dio_test` | `lio_read_ex()` with ranges that run past the end of the buffer, which read only what fits (`dio_test [LIO options] @:path`, which makes a 10 MiB file there and leaves it). Each 8 byte word of the file holds its offset, so a wrong word says where it came from. A 2 MiB range into a 1 MiB buffer; 1 MiB then 1.5 MiB into 2 MiB; 1.5 MiB into a 1.5 MiB buffer from 512 KiB in; a 2nd range with no room; then 1.25 MiB that fits, and a 1 MiB write read back with the bytes around it. All but the 1st have their start cached first, so with direct I/O the 1st part comes from the cache and the rest from further on in the buffer. `run_io.sh` runs it with the config as it is, where these go through the cache pages, with `--ini-hint-replace cache-amp-cluster/min_direct=512ki`, and with `cache-direct`. On a library without the fixes, with `min_direct` a range that started in the buffer and ran past its end went direct, failed, and was read again through the cache pages at the wrong place in the buffer: the reads said they worked but held data from further on in the file. With `cache-direct` every read past the buffer failed with `-EIO` |
| `blacklist_test` | Erasure coded files with blacklisted and failing RIDs (`blacklist_test [LIO options] --ini-hint-add lio/blacklist=blacklist @:path`, which makes a 4 MiB file there and leaves it). **It assumes a 6+3 JErasure file**, and fails if the file isn't on 9 RIDs. Writes with 0, 1, 2, 3, 5 and all RIDs blacklisted and 0 to 3 others failing have to work and read back right. With 2 or more blacklisted and none failing, the last retry uses the blacklisted RIDs, so the new data has to be on every RID. The same on reads, where 4 failing RIDs has to fail, and last a write with 4 failing, which also has to fail. The blacklisting and the failures are made in the test's own process. Libraries without the fixes fail a write that's missing exactly 3 |
| `fscopy_test` | `lio_fs_copy_lio2lio`: into a new file, and into a bigger file at an offset |
| `fsrange_test` | `lio_fs_copy_file_range`, which FUSE uses, and `lio_fs_copy_local2lio` |
| `conc_test` | Threads writing files that together are bigger than the cache, so they wait on each other for space |
| `leak_test` | Files bigger than the cache, so dirty pages are evicted. Each is read back and checked |
| `stats_test` | The cache-wide totals never go down while files are written and closed |
| `sysstats_test` | The cache's "system" counters count each page flushed and loaded once |
| `hit_test` | The cache hit and miss counters |
| `ppage_test` | The partial page counters (run with `--ini-hint-replace cache-amp-cluster/ppages=16`) |
| `user_test` | The user read and write counters |
| `eof_probe` | Writes a small block well past the end of a new file and reports what the cache was asked to write. A probe, not a test |
| `amp_pattern` | How the amp cache handles different read patterns (`create`, `seq`, `rand`, `multi`, `interleave`). It measures; it doesn't pass or fail |
| `ampcfg` | Prints the live amp cache settings for the config |
| `crypt_unit` | The encryption at rest code in `segment.c` on its own, with no server (`crypt_unit [iterations [seed]]`, default 300 ops per layout). Known answers: a key and nonce stored the way an exnode stores them, the scale for 9 devices of 16388 byte chunks (257), and the hash of the ciphertext of fixed data for whole chunks, 3 ranges like a repair's write, and devices rotating by 1 each stripe (`n_shift=1`). A round trip can't catch a change to where a chunk's keystream starts, since the same code writes and reads, and data already on the depots needs the same answers. The hashes were checked with a separate Python model. Then 300 random ops in each of 12 layouts, 6 with rotating devices: lists of one device's ranges of any size, alignment and order at an offset in the buffer, through a "transport" that asks for random amounts and sometimes starts over like a retry. Writes have to give each chunk's keystream and reads the data, or 0's for chunks never written. The seed is printed so a failure can be run again. Then a buffer shorter than the ranges: a write has to fail at the piece that doesn't fit, and a read once it can't copy a piece, at the next piece or in the final call, after copying what fits. A library with the scale off by one is caught by the known answers only, one without the `n_shift` fix by the rotating layouts, and one whose crypt routines don't check the buffer by the short buffers: they wrote whatever was in `crypt_buffer` and said the read worked |
| `crypt_test.sh` | Puts a 3 MB file in each area, with a part stripe at the end, reads it back and runs `lio_inspect`'s check modes on it: the quick check has to pass, and the scan, which reads 4 bytes of each chunk, and the full check have to find no bad stripes. Then makes 2 encrypted files with `lio_touch -ex` from the encrypted directory's exnode, one with `n_shift=1` and one with no `n_shift` line, which has to be saved as `n_shift=0`, and checks them the same way. Only check modes are used. A library from before the crypt range fix fails the scan in the encrypted area (32 bad stripes). One without the `n_shift` fix fails the scan of the `n_shift=1` file, though its `lio_get` and full check pass since it writes and reads whole stripes the same wrong way, and saves the file with no `n_shift` as `n_shift=1`. Last, in each area, it puts 100 KiB after an 8 MiB hole, mangles one device's read cap in the file's exnode so that device's reads fail, and reads the first 96 KiB, 1 MiB and 4 MiB, and all of the file. Each read has to give 0's for the hole, then the data, and its log (at `-d 1`) has to show a device read that was retried, so the mangled cap was used. The exnodes hold caps and keys, so they're mode 600, never printed, and removed after. A library that blanks only its own copy of a failed encrypted read fails 3 of the reads in the encrypted area with `rc=5` (1 with device 7). `CRYPT_SIZE` and `CRYPT_TMO` change the size and each tool's timeout, and `CRYPT_BADDEV` the device whose reads fail (default 2) |
| `linear_test` | The linear segment on the depots (`linear_test QUERY template.ex3`, `linear_test QUERY -new`, or `linear_test -use file.ex3 SIZE`). It makes nothing in LStore: each segment is made in memory, grown on the depots with `QUERY`, and its allocations are removed at the end. On 4 blocks of 64K written with 0's: growing it with `lio_segment_linear_make_gop()`; 3 ranges crossing blocks in one write and one read, and the read again with a 4th range past the end; 2 ranges in one write or read, each in one block or the 1st crossing a block; reads of a range running past the end while another thread grows the segment a block at a time; a read of a range well past the allocated end and then one inside it, whose data has to land after all of the 1st range in the buffer; writes that need a grow when the query matches no depot, which have to fail without writing anything or changing the size, while a write that fits still works; grows where chosen calls to the data service fail inside the test, so the last block can't be grown (a new one starts at its end), some or all allocations on a resource fail or a new block can't be written (only the failed blocks are tried again, on another resource), or none work after the 1st few (the grow gives up without trying every resource, removes those and leaves the segment as it was), each with the data checked after; and, on a 2nd segment whose allocations were removed, a write the depots fail, which can't change the size and counts as 1 write error. Then: a segment of 400 blocks saved with all of them, each line right; clones onto a segment that has data, also with failed allocations, and of one with no blocks; a full inspect, which has to read every byte, one of a segment with no blocks, and one with no buffer, which has to fail without reading; a block missing from the exnode, which an inspect has to find and any read or write of that part has to fail on, writing nothing; a read past the end, which can't count as a read error; a check and a repair of 32 blocks on 1 and 4 resources, which have to pass and move nothing; a full repair with a query that rules out a resource, which has to move just the blocks on it and check the moved ones; a repair that rebalances space, which has to move at least what's asked and pass if there's no room elsewhere; 32 blocks moved at once with some allocations failing; blocks past the exnode's size, and 2 for the same range; reads and writes of 0 bytes, which have to work and do nothing; a name with escaped characters, kept over 3 saves; allocations that can't be removed, which fail a shrink but not emptying the segment; a block that starts inside its allocation, grown and shrunk; reads while the segment shrinks and grows; a shrink that has to wait for a read of the block it removes; and exnodes with a bad block line or a count or size of 0, which can't be loaded, and a negative used size, which is taken as 0. `-use` writes all of a segment `mk_linear` made in 2 ranges, reads it back and removes its allocations. On a library without the fixes: the 1st of 2 ranges in one block was dropped, so a write said it was done and a read left it alone; the range after one past the end landed short in the buffer; the writes needing a grow stored what fit and said they were done, or changed the size, as did the failed write; one failed call failed the whole grow, and the allocations that worked were left on the depots; about 200 of the 400 blocks were saved; a read or write of a missing block said it was done if any other block was in it, and an inspect didn't notice; a read past the end counted as a read error; a repair checked the old blocks; a check failed, and a repair moved blocks, if any shared a resource; rebalancing failed if it couldn't move a block; blocks past the exnode's size got new ones on top of them; a 0 byte read or write failed and was counted as an error; a name with `=` or `\` grew with each save; an encrypted clone onto a segment with data couldn't be read; an inspect with no buffer never finished; emptying a segment failed if an allocation couldn't be removed; a clone or inspect of a segment with no blocks, or a count or size of 0 in the exnode, crashed; encrypted, ASAN stops the grow race, since the read counted the blocks before taking the segment's lock and a grow holds it while it allocates; and a segment from `segment_linear_create()` dies of `SIGFPE` in its 1st grow. Write and read errors stay until a scan or full inspect, a check or a repair, reads all the data and finds nothing wrong, which clears them, also in the saved exnode; a write error used to stay until the segment was emptied. A truncate has to set the size, also when it grows the segment or just matches the space it already has, while a reservation or a grow that fails leaves it. `QUERY` has no escapes |
| `linear_test.sh` | Runs `linear_test` on a plain template, an encrypted one and `-new`, then makes a segment with `mk_linear` and runs `linear_test -use` on it. The query is `query_default` in the exnode of `HT_NORMAL`, with its escapes taken out, or `LINEAR_QUERY`. `mk_linear`'s exnode holds caps, and it prints it too, so both are mode 600 in `$HT_WORK/linear_test`, never shown, and removed after. Allocations left by a run that died expire with the depots' default duration. A `mk_linear` without its fixes writes no exnode. `LINEAR_TMO` sets each run's time limit (default 300) |
| `ns_test` | Encrypted connections (`tbx_ns_encrypt_enable()`, what `encrypt_conn = 1` turns on for the depots) when the other end stalls, with no server (`ns_test [port]`, default the 1st free port from 47000 + (pid % 1000)*2). A thread plays the other end on 127.0.0.1 and the test reads and writes with 1 s timeouts, the way the IBP client does. Each read or write has to come back within 1.6 s, so the caller's own timeout can run, and the data has to come through whole. The other end waits 3 s before a packet, inside its 3 byte size and inside its ciphertext, and doesn't read for 3 s while 8 MB is written through a 64 KiB socket buffer (at least one write has to come back empty, or the socket never filled). Controls: 1 MB each way, and 2 packets read 50 bytes at a time. On a toolbox without the fix a read or write waited until the other end went on, so 3 s each time, and if it never did, forever. Then the handshake, with one end made by hand: the toolbox's server side with the client's packet and header each sent in 2 pieces 300 ms apart, and its client side with the server's key and header sent that way, each followed by a packet each way (unfixed, a message in pieces failed the handshake). The server side with plain clients: one that sends a command first mustn't be held up and its command has to arrive whole; for one that sends nothing the handshake has to give up within 0.2 s (its wait is 100 ms; unfixed 0.31 s), and then a server read with a 1 s timeout has to take at most 1.15 s (unfixed 1.21 s: the accepted socket's 100 ms receive timeout was waited before and after the poll). A failed server key send has to end the handshake at once with an error (unfixed it waited 5 s for the header). One stream closed and connected again, encrypted both times, has to have no encryption state left after each close (unfixed, the next connect dropped it, leaking about 1 MiB). Then lines on a plain connection, read into a 16 byte buffer followed by a canary that has to be untouched, and the string has to end with a NUL inside the buffer, so a line has at most 15 characters: `tbx_ns_readline_raw()` with a line that just fits, one too long, one that follows another line in the same read, and one whose newline comes 300 ms after the rest (which goes in the byte left for the NUL); the IBP client's loop with the line in 2 and 3 pieces 1.5 s apart and too long (it has to stop at once); the depot's loop in 2 pieces and too long. Unfixed, every case but the depot's 2 pieces wrote a NUL past the buffer, a line after another in the same read made an overlapping `memcpy` (ASAN stops the test there), and the IBP loop put later pieces at the wrong offset ("12345" for "1234567890"). Then an encrypted connect to a server that closes at once has to fail with the connection closed and encryption still enabled (unfixed it stayed connected, unencrypted), `tbx_ns_sock_config()` on a connected stream has to close its socket (unfixed it leaked it), and a read with a -1 s timeout has to come back at once (unfixed it waited forever; an alarm ends the test after 5 s). The control with HEAD's `network.c`, `net_sock.c` and IBP loop fails 11 of the 12 new checks |
| `chk_test` | Stream checksums the way the depot and the IBP client use them (`tbx_ns_chksum_write_set()` and `tbx_ns_chksum_read_set()`), with no server (`chk_test [seed [port]]`, default seed 1 and the 1st free port from 46000 + (pid % 1000)*2). A thread writes on 127.0.0.1 with 1 s timeouts, injecting a digest every block, and the main thread reads and checks each one; both flush the last partial block at the end. The write and read sizes are random, up to 300 KiB so some are past a 256 KiB encrypted packet, and both sockets have 4 KiB buffers, so writes go in pieces. The seed picks the sizes and the data, so a run can be repeated. Round trips, plain and encrypted, MD5 and SHA256, with blocks of 100 bytes, 4093 bytes, 64 KiB, 256 KiB and 300007 bytes: all the data has to arrive intact, no read or write can fail, and both final flushes have to work. Stalls, encrypted, with 64 KiB and 300007 byte blocks: the reader stops partway until a write times out with a packet partly sent (at most 5 s), so the next write finishes it before anything else; the data and digests have to come through the same, and the write has to have timed out that way, or the case says that wasn't tested. Corrupt, plain: one byte flipped on the wire, not in the writer's buffer or digest, has to give the reader `NS_CHKSUM`. There's no control, since the checksum code hasn't changed; the corrupt case shows a bad digest is caught |
| `psk_test` | The PSK authentication code in `src/lio/authn/psk_server.c` and `psk.h`, with no server (`psk_test [scratch_psk_file]`; `run_io.sh` uses `$HT_OUT/psk_test.psk`). `keys`: `psk_key_decode()` with 40 valid Z85 characters, 39, 45, a character Z85 doesn't use, empty text and NULL; bad text has to fail and leave an all zero key (unfixed, bad text decoded to an all zero key that was used). `reload`: `_psk_load()` with random keys, escaped like a real PSK file. A missing file has to give an empty table, not NULL. A second section for an account has to keep the first key, and an account with a bad key mustn't be loaded. An account dropped from the file while it has a login has to stay in the old table, alone, until the login ends, and the old table then has to be freed: `run_io.sh` runs it with `detect_leaks=1`, so a table that isn't freed fails it as an AddressSanitizer leak. The login's end has to be in the notify log (`<scratch_psk_file>.notify`) once. Controls: with the old table's free taken out it leaks 240 bytes; with the duplicate section check taken out the first key check fails |
| `mq_sig_test` | `gop_mq_socket_context_new()` and `gop_mq_socket_context_destroy()` have to leave the program's own SIGINT and SIGTERM handlers in place, with no server (unfixed, making a context reset both to the default, undoing handlers a FUSE mount or tool had set) |
| `mq_iter_test` | Listings through the remote object service client (`src/lio/os/remote_client.c`) against the server (`mq_iter_test -c cfg dir`; `run_io.sh` makes `$HT_NORMAL/mq_iter_<tag>` with the files `a`, `b` and `c`, each with `user.rc1` and `user.rc2`). `unread`: a listing with an attribute glob that never reads the attributes; moving to the next object has to drop them from the stream. `alist`: 2000 two letter attribute names, which the request has to have room for. `remove`: one set on `a` removing `user.rc2` and adding `user.rc3`, for `cbuf`. `cbuf`: attribute list listings of `user.rc2` and `user.rc3` into the caller's own 64 byte buffer, not reset between objects; an object without the attribute mustn't cost the next one its buffer (unfixed, the next object's value was written through NULL). Whatever order the objects come in, one of the two listings has a missing attribute before one that's there |
| `rc_unit` | The remote object service client with no server. It includes `src/lio/os/remote_client.c` itself and captures the messages it makes instead of sending them (`rc_unit [check ...]`; `run_io.sh` runs it with `detect_stack_use_after_return=1` and `detect_leaks=1`). `fsck`: `osrc_fsck_object()`'s ftype, resolution and timeout frame is sent after it returns, so it can't be on its stack. `badcreds`: a -ENOKEY reply to an attribute set, copy, symlink or move, and to a user lock, has to fail with -ENOKEY and log once to the service's notify handle (unfixed, their reply handlers used the op as the object service). `abort`: the regex remove and regex set aborts have to send the op's own ID, not stack memory. `negsize`: attribute sets and creates with sizes of -1, -14, -100 and -2000000000 send the key and size with no value. Controls: the code before these fixes fails `fsck` and `abort` with stack use after return, `badcreds` 4 of 5, and `negsize` with a heap buffer overflow |
| `rs_unit` | The remote object service server with no network. It includes `src/lio/os/remote_server.c` itself, builds requests the way the client sends them, captures the replies and stream writes, and uses a stub object service whose regex ops run until they're aborted (`rs_unit [check ...]`). `rmhb`: a regex remove whose client stops heartbeating is aborted (unfixed, the server crashed logging its gop). `rmabort` and `setabort`: the client's abort, which sends the spin ID after its length, finds the op and aborts it, and the reply goes back to the abort's ID (unfixed, neither was ever found and the reply carried the host ID). `attriter`: an attribute listing on a handle the server doesn't know fails without calling the object service (unfixed, it was called with no file and the local service crashed). `openabort` and `lockabort`: an abort arriving just as the open or lock finishes (unfixed, ASan reported the freed gop). `lockparse`: a lock whose mode doesn't parse still releases the open file. `attrpos`: an attribute listing sent with a positive size still has the values allocated (unfixed, the size went to the object service, which read the values into the server's NULL buffer). `abortkind`: an open abort naming a pending lock, or a lock abort naming a pending open, leaves it alone. `config`: the server create with `ongoing_interval` and `active_size` below 1 falls back to the defaults (30 and 1024) with a warning, and keeps values of 1 or more (unfixed, `ongoing_interval` wasn't read and both took whatever was set). Controls: the code before these fixes fails every check |
| `notify_test` | `tbx_notify_create()` in `src/toolbox/notify.c`, with no server (`notify_test dir`; the logs are made in `dir`). The notify section comes from INI text and then from a parsed INI file, and each has to log to its own `fname` (unfixed, INI text was read through the NULL parsed file). With neither, the log has to be off instead of crashing |
| `gop_test` | The ops and ques in `src/gop/gop.c` and `src/gop/opque.c` that every depot, server and segment operation goes through, with no server, about 37 seconds (`gop_test [seed [case]]`, default seed 1 and all the cases). It uses dummy ops and thread pool tasks that count how many times they ran and were freed: each has to run and be freed exactly once. `status`: a task that times out, or ends in any way but success, has to fail its que, and the ques that one is in. `once`: waiting on an op twice, starting it and waiting, 8 threads waiting on it, and adding it to a que when it's already running or finished. `times`: `gop_time_exec()`, `gop_time_start()` and `gop_time_end()` are 0 for dummy ops and ques. `single`: ques with 1 task, which a wait runs directly, with tasks added during the wait, 4 waiters, ques 3 deep, and using the que again. `destroy`: `gop_set_auto_destroy()` and `gop_auto_destroy_exec()` on ops and ques (ASan reports any that leak). `timed`: `gop_waitany_timed()` waits the full time when something else finishes. `empty`: 256 setups of ques without tasks inside other ques, and waiting on a que that never had any, which is a success. `late`: callbacks added after something finished, and `gop_get_next_finished()` on an op. `coalesce`: ops coalesced with another get its times and byte count, which the LUN segment uses to blacklist slow RIDs. `reset`: an op used again after `gop_reset()`. `race`: 3000 ques with a thread adding tasks while 3 others start it and wait on it. `random`: 1500 random trees of ques and tasks, some added during the wait, already running, or empty. A case that hangs for 60 s fails the test. `started`: 20000 ques that are running or finished when they're added to another que, some as the parent starts. `small`: 4 threads queue 400 trees of tasks at a time on 6 thread pools of 1 to 20 threads. The tasks start others, down to the most the pool allows, and wait on them one by one, in ques, by running them directly, or not at all, and some were made ahead of time by another thread. They can't deadlock, use more threads than the pool has, or lose their overflow slot. `depth`: tasks nested past the pool's max depth. `shutdown`: tasks that start others, with and without waiting on them, as their pool is destroyed, and a pool destroyed with 200 tasks waiting. All of them have to run. `fifo`: 400 tasks waiting on a full pool run in the order they were started. `reuse`: tasks started, reset, and run again directly don't change the pool's count of running tasks. `cycle`: the only pool is created and destroyed 1100 times. `together`: 4 threads create and destroy the first pools at the same time. `nothread`: it has its own `apr_thread_create()`, which can fail. Starting a task then doesn't wait, and a pool with all its threads waiting on queued tasks gets more once it works again. `freed`: 4000 running ques added to a started que while another thread frees what finishes, ops that finish before the que they're in is started, and `gop_auto_destroy_exec()` on 4000 ops and ques that are running, where ASan reports anything used after it's freed. `full`: ques with 100 tasks on a portal that only has room for 4 and 1 thread completing them, started 6 ways: submitting them while holding the que's lock hangs. `claim`: 40000 tasks that one thread starts or waits on as another starts their que, which have to run once. `sub`: 40000 ques with 3 sub ques without tasks, one of them started or waited on by another thread as the que starts, which has to finish. `restart`: `gop_shutdown()` while a dummy op completes, then starting up again. `build.sh` adds the memory tracking define if `libgop` was built with it, since the test makes a callback that `libgop` frees |
| `thread_pool_test` | The thread pool in `src/toolbox/thread_pool.c`, which runs every thread pool op, with no server, about 18 seconds (`thread_pool_test [case]`). It has its own `apr_thread_create()`, `apr_thread_join()`, `apr_thread_detach()` and `apr_thread_exit()`, which count the calls and can make a thread slow to exit. `stop`: pools destroyed while tasks run and threads start and exit, where every thread has to be joined and ASan reports anything used after it's freed. `reuse`: 400 bursts of 8 tasks can't keep making new threads. `shrink`: after 64 threads were needed a steady light load only keeps a few, and the others release their memory. `limit`: with threads that keep exiting and being replaced, the process never has many more than the pool's limit. `sched`: scheduled tasks run on time, and tasks pushed after one get a thread each. `order`: 2000 tasks with random priorities run by priority, then in the order they were pushed. `nothread`: tasks pushed when a thread can't be started get them from `tbx_thread_pool_retry()` once they can be again, and the failed ones release their memory |
| `range_stack_test` | The range lists in `src/toolbox/range_stack.c`, which `lio_inspect` keeps the bad ranges it finds in, with no server. Ranges merged (sorted, none overlapping or touching) and overlap only (a range is dropped only if one already there covers all of it), input that has to be rejected as a whole (a piece that isn't two integers, lo > hi, a missing hi), and an empty list printing as "". It's in `test/`, not `c/`: see "Building" |
| `que_test` | The que in `src/toolbox/que.c` that readdir's prefetch, the write queue, `hportal`, the parallel iterator and the warm tools pass objects through, with no server, about 5 seconds. Objects come out in the order they went in, also across the wrap; a bulk put puts what fits and a bulk get gets what's there; a put into a full que or a get from an empty one with dt 0 comes back at once with `TBX_QUE_TIMEOUT`; with objects NULL a get counts without taking anything and a put adds nothing. A finished que refuses puts even with objects left, and its gets return those and then `TBX_QUE_FINISHED`. With `TBX_QUE_BLOCK` a waiting get gets the object that comes and a waiting put gets the slot that frees up, and both are told when the que is marked finished (the put is refused). `lio_fs_closedir()`'s pattern, a thread waiting to put into a full que while it's marked finished and emptied, 200 times: nothing can be left in it after. Timed waits of 0.3 s give up between 0.3 and 0.5 s, and ones of 0.5 s that another thread wakes at 0.3 s without leaving them anything have to give up by 0.7 s. A wait has to last past 123 s to tell `TBX_QUE_BLOCK` from a timed one, and a que over 2 GiB needs that much memory, so neither is checked. The control with HEAD's `que.c` fails 10 of the 32 checks: the finished put and the get after it, the put waiting when the que is marked finished (it's freed by taking an object out), every close, and the woken waits, which took 0.8 s. It's in `test/`, not `c/`: see "Building" |
| `pigeon_test` | The pigeon holes in `src/toolbox/pigeon_hole.c` and the pigeon coops in `src/toolbox/pigeon_coop.c` built on them, which hold every op's control, the cache's conditions, the IBP client's coalescing stacks, the file locks in `os/file.c` and the IBP server's objects, fds and ranges, with no server, under a second. Random operations checked against a plain model: 100,000 on 1, 2, 3, 7 and 64 holes (a reserve gives a free hole, or -1 only when they're all used, a release that's out of range or of a hole not in use is ignored, the counts match, an iteration returns each used hole once), and 300,000 on a coop with 4 item shelves, so shelves are added and freed all the time (every live item keeps its tag, the count matches, a 2nd release of each item through a copy of its handle is rejected without changing the count, an iteration returns each live item once, and some iterations release and reserve in the middle so shelves are freed and made again; they only have to return items in use, and ASAN catches any use of a freed shelf). It has to have reached at least 5 shelves, and be back to 1 when everything's released. Then 8 rejected releases have to leave a coop's count alone so the next reserve works, and an iterator on a shelf that's freed and made again has to go on with the new one. The control with HEAD's `pigeon_coop.c` fails 4 of the 10 checks (rejected releases lowered the count, and with it at -4 a reserve would look for shelf -1, so it isn't tried) and then ASAN stops it with a use after free in the remade shelf's iterator. It's in `test/`, not `c/`: see "Building" |
| `sl_test` | The skiplists in `src/toolbox/skiplist.c`, which hold the cache's pages, the RID table, the open file tables and many other indexes, and which the linear, log and LUN segments' interval skiplists are built on, with no server, about 3 seconds. Removing through an iterator: a key after the iterator has moved past the 1st one, the last key (the next call then ends the iteration), 2 elements of one key in a row, and a key's 1st element (just its data is freed and the next element comes next), then its only one. Rounding down from below every key gives nothing; from between keys, on a key (round_mode -1 and below -1) and past them all it gives the right key, and removing from a rounded down iterator works. `tbx_sl_new()` makes a list. Replacing a key's data in a list without dups: keys owned by the data like the RID table's (the list has to be keyed on the new data's key), copied keys, keys the list frees that are also the data like `lio_inspect`'s segment index, the same pointer again (nothing is freed), and a copied key that lives in the data it replaces. Then random operations checked against a plain model: 100,000 on a list with dups (inserts, removes of one element or a whole key, searches, iterations, the counts and the 1st and last keys), 100,000 on one without (inserts that replace, sometimes with the same data, removes by data or by key, searches, iterations and the counts), and 1,000 rounds of removals while iterating from a random key, rounding up or down (each element from where it starts comes once, each removal frees just its own data, and what's left matches). Every data free is counted, ASAN catches any use of freed memory and LeakSanitizer a lost key. Give part names to run only those. Run a part at a time, the control with f140d287's `skiplist.c`, from before its fixes, fails 10 of the 13 parts: `new` gets NULL, and the rest stop with ASAN (a use after free or a NULL dereference) or a leak. The one from 59df2ce2, before the key was copied first, fails just `replace_olddata`, with a use after free. It's in `test/`, not `c/`: see "Building" |
| `isl_test` | The interval skiplists in `src/toolbox/interval_skiplist.c`, which index the linear, log and LUN segments' byte ranges, with no server, about 3 seconds. A query ending on a node with a point and an interval starting there has to give both. Removing an interval with data that isn't in the list has to return 1 and change nothing. The 1st and last keys and the key count with a key dup. 2 intervals sharing an end point with the one the node is keyed on removed and freed: the node has to stay, keyed on the other. An inverted interval is rejected. Then random inserts, removes and range queries checked against a brute force scan: overlapping intervals with the removed ones kept, inserts only, disjoint intervals like the segments keep, overlapping intervals freed by their removes, and a key dup with the bounds passed as temporary copies. Every query has to give each overlapping interval once and nothing else, the counts have to match, and at the end every end point has to have a node and there can't be any others. ASAN catches any use of freed memory and LeakSanitizer a lost key copy. Give part names to run only those. Run a part at a time, the control with dd590809's `interval_skiplist.c`, from before its fixes, fails all 10 parts: `hiend` misses the interval starting at the query's end, `counts` gets no 1st or last key and a negative key count, `model_disjoint` a negative key count, `model_overlap` and `model_inserts` miss intervals or give one twice, and the other 5 stop with ASAN on a use after free (`wrongdata` after its remove freed data that isn't in the list, and `inverted` after the interval was inserted). It's in `test/`, not `c/`: see "Building" |
| `dnsc_test` | The DNS cache in `src/toolbox/dns_cache.c`, which the IBP client and the depot look up every host through, with no DNS, about 2 seconds. It has its own `getaddrinfo()`, `freeaddrinfo()` and `apr_time_now()`, which the toolbox uses instead of the system's, so lookups can be slow or fail, every address can change and the clock can jump past an entry's expiry. A lookup before startup or after shutdown fails, and a 2nd shutdown is harmless. NULL and empty names give 1, and a hit gives the address and its text form without a lookup. With 2 entries expired and DNS failing after 300 ms, 8 threads' lookups make just 2 lookups and only 2 of them wait: the rest get the old address right away. After a failed refresh the old address is used for 60 seconds before it's tried again, and once DNS is back the new address replaces it. A hit doesn't wait while another name is looked up. Names up to 255 characters are cached, longer ones are looked up every time, and a name that starts a longer one gets its own address. 350 names in a table of 100 keep the right addresses as it's wiped, and 8 threads looking up 300 names while the clock jumps, DNS fails and the addresses change only ever get an address the name had. Give part names to run only those. Run a part at a time, the control with eee60b4e's `dns_cache.c`, from before its fixes, fails 7 of the 9 parts: `notstarted` and `names` stop with a NULL dereference, every expired lookup waits for its own failed lookup one at a time, there's no retry interval, a hit waits behind another name's lookup, and a name that starts a longer one gets the longer one's address. `recover`, `wipe` and `stress` pass with it: they check the lookups done without the lock. It's in `test/`, not `c/`: see "Building" |
| `lru_model_test` | The LRUs in `src/toolbox/lru.c`, which the depot keeps its allocations, allocation histories and object encodings in, with no server, under a second. `tbx_lru_create()` has to reject a size that isn't positive and a missing key, clone, copy or free routine. A hit copies the object out and a miss leaves the buffer alone, a put of a stored key updates it and makes it the most recently used, a full LRU drops the least recently used one (a get counts as a use), a delete frees its slot for the next put and a delete of a key that isn't there does nothing, and iteration goes from the most recently used. Then 50,000 random puts, gets and deletes against a plain model for each of 5 sizes, from 1 object to more than the keys used, checking every get, the count after each one and the order at the end, and 8 threads on one LRU of 16, where every object a get returns has to be whole and have the key asked for and the count can't pass 16. ASAN catches any use of freed memory. Give part names to run only those. The control with a849213c's `lru.c`, from before its fixes, fails just `create`'s 4 missing routine checks: a missing copy routine was accepted and then broke gets and updates, which nothing does. The rest guards the LRU itself: copies of the fixed `lru.c` where a get doesn't make the object the most recently used, the most recently used one is dropped, a delete leaves the key in the hash, a full LRU takes one more, or a put doesn't take the lock each fail it. It's in `test/`, not `c/`: see "Building" |
| `inip_test` | The INI parser in `src/toolbox/iniparse.c`, which reads every LStore config, the remote configs and the `--ini-hint-*` options, with no server, under a second. Parameters: values and names past 1 KB, empty values, escapes, defaults and `${RANDOM}`, which mustn't change the process's `random()` sequence. Names that aren't parameters are looked up in the environment, also in `lio_init()`'s order. An undefined name is kept as is, even next to a defined one, and fails a resolved load, and so does a `${` without a `}`. `tbx_inip_get_string_full()` always sets its error. Lines: the longest that fit (8191 bytes with the newline) load from text and from files, and a byte more fails the load, also in an include and in `tbx_inip_text2string()` and `tbx_inip_file2string()`. Only a `[` that's the first non-blank character starts a section, so `host = [::1]:6711` is a value. A `\` ending a line joins it to the next the same way in text and files unless it's escaped, and the joined line has the same limit. A key followed by an `=` is kept with an empty value, even as the last line with no newline, while a key by itself is dropped whatever follows it, so it doesn't clear an earlier value. Tabs separate like spaces, around the `=`, a key, a section name and an include's file name or path, while a tab inside a value is kept. `\r\n` line endings read like `\n`, also for continuations, includes and an include path. Includes in the jail by absolute and relative path and through a symlink inside it load, and a relative include is looked for in the config's directory before the CWD, while a symlink or `..` out of it, or a sibling whose name starts with the jail's, fail the load, and so do an `%include` without a file name and an `%include_path` without a path. Include loops fail the load quickly, and 1024 nested includes load while 1025 fail. Without a jail an include fails the load without the file being opened, which inotify checks, and 50000 includes of an empty file in a row load without using up the stack. `%include` and `%include_path` can be indented, without an argument they fail the load, and a blank or `#` in their argument is escaped with a `\`, which is dropped. That check needs 1200 open files, so the test raises its soft limit, and skips the check if the hard limit is lower. Hints: add, remove, replace, default and merge with every section and key rank, values with `=` in them, merge files with a `:` in their names, bad hints skipped without stopping the rest, and the group count after each. Without a rank, remove, replace and default use the last matching section and key, the ones lookups return, while add uses the first. Parameter loops fail the load quickly, chains 15 deep resolve in either order, substituted values are capped at 1 MB and a `$` without a `{` is kept. Every `[_parameters]` section is used, the last definition winning, including one from an include. Parameters in hints are substituted, with the hints matching the substituted section names, also in `lio_init()`'s order (read without resolving, apply the hints, then `tbx_inip_apply_params()`), also with a merged file that has its own `[_parameters]` or uses the original's. Hints after a merge in a resolved load see the merged sections' substituted names. Reading a directory fails, and a jail given through a symlink works with or without a trailing `/`. Also `tbx_inip_dup()` and destroy, integers, serialize, also of 1000 sections and of a 32 KB value, which grow the buffer of `tbx_alloc_append_printf()` in `src/toolbox/append_printf.c`, and reading `-` (stdin) without closing it. Its files go in a directory it makes in `$HT_WORK` and removes. The parser's own error messages go to the output too. Give part names to run only those. The control with 4bc81ec0's `iniparse.c`, from before its fixes, run one part at a time: ASAN stops `subst` (a substituted value past 1 KB overflowed a stack buffer), `convert` (text past 8 KB overflowed a heap buffer), `hints` (a SEGV adding a key with rank 1), `params` (the first parameter loop overflowed the stack buffer), `misc` (the 32 KB value overflowed the same buffer) and `include` (the 50000 includes in a row overflowed the stack, after 3 ways out of the jail loaded and includes with tabs or `\r\n` endings failed), `lines` fails 34 of 63 (including keys without a value, tabs and `\r\n` endings), `hintparams` 16 of 34 and `readerr` 8 of 11. With 4bc81ec0's `append_printf.c`, the 1000 sections serialize with a garbled line and the 32 KB value aborts in `realloc()`. It was run with a 1200 open file limit: with no limit on the depth, an include loop opened files until it reached the limit, and at this machine's limit of 1048576 that took 13.7 GB. It's in `test/`, not `c/`: see "Building" |
| `varint_test` | The integer encoding in `src/toolbox/varint.c`, used for messages, inode lookups and the warmer DBs, with no server, under a second. Values up to the 64 bit limits of both signs have to come back the same, using the expected number of bytes. A number cut off anywhere, one longer than 10 bytes and one with more than 64 bits have to fail and set the value to 0. The test is `tbx_varint_test()` in `varint.c` itself and aborts at the first failure. It's in `test/`, not `c/`: see "Building" |
| `direct_io_test` | The direct I/O routines in `src/toolbox/direct_io.c`, with no server, under a second (`direct_io_test [dir]`). Turning direct I/O on and off leaves the other flags alone. Reads and writes at any alignment move the right data and leave direct I/O on. Only a misaligned request is retried without it, which is checked by failing the I/O with several errors and counting the flag changes. Data written to a pipe gets to a reader that reads 1000 bytes at a time, and errors keep their `errno`. The file goes in the first of the directory given, `$TMPDIR`, `/tmp`, `/var/tmp` and `$HT_WORK` that fails misaligned direct I/O. ZFS doesn't, and if none do the file checks are skipped and it says so. 8 threads sharing a file, each doing aligned and misaligned I/O in its own part of it, can't make each other's requests fail or leave direct I/O off. It's in `test/`, not `c/`: see "Building" |
| `test_que` | Producers and consumers passing tasks through a small que (`test_que --que n_slots --dt dt --np n --nc n [--np_bulk n] [--nc_bulk n] --ntasks n`), checking each task is consumed exactly once. The harness runs it with 4 producers and 4 consumers, a que of 16 and dt 0, then 8 producers and 2 consumers, a que of 3, bulk calls of 2 and 3 and `TBX_QUE_BLOCK` (`--dt 123456789`). It prints `SUCCESS!` or `ERROR: err=n`. It's in `test/`, not `c/`: see "Building" |

On dev2, files under 1 MiB are kept in the metadata, not in the cache, so tests of the cache use files bigger than
that or the segment calls.

## Adding a test

- Put a C program in `c/` (`build.sh` picks it up), or a Python one in `posix/`.
- End with `RESULT: PASS (0 wrong of N)` or `RESULT: FAIL (n wrong of N)`, and print `  WRONG  ...` for each failed
  check, so the scripts and the regression runs can summarize it.
- Take LStore paths as arguments. Name everything `<name>_<tag>...` and add the name to `HT_NAMES` in `env.sh` so
  `clean.sh` can remove it. Remove what you make.
- Don't write in fixed local paths. Use `$HT_WORK`, and get the other settings from the environment (`HT_LIO_BIN`,
  `HT_CFG`, `HT_MNT`).
- Give it a runner script if it needs setting up, starting from one like `hl_test.sh`. Add it to a regression run
  once it passes, or to the known failures if it doesn't yet.
