# A file being written through FUSE is removed by another process while the writes keep going.   usage: rmwrite.py dir
# dir has to be on the FUSE mount in $HT_MNT.  Two removers:
#   rm      another process removes it through the same mount.  It's POSIX: the writes, reading it back through the
#           open descriptor, fsync and close all work, and the data is freed at the close.
#   lio_rm  another client (lio_rm, using $HT_LIO_BIN and $HT_CFG) removes it.  That frees the data at once, so
#           lio_fuse can't store the file when it's closed and has to report that.  The program doesn't get to see it:
#           the kernel doesn't wait for the release, and the high-level API's libfuse throws its answer away.  So it's
#           checked in lio_fuse's own counters (kill -USR1 dumps them to the info file fuse.sh gives it): one close
#           error.  What the writer gets back is printed on a NOTE line.  Nothing may hang or crash, the name has to
#           stay gone after the close, and the mount has to keep working.
# Three sizes: small stays under 1 MiB (in the metadata on some setups), large is well past it before the remove, and
# grow is removed while small and goes past 1 MiB afterwards.  The writer keeps going for a second after the remover
# finishes, so writes land before, during and after the remove.
import os, sys, subprocess, time, threading, errno, signal, re
top = os.path.abspath(sys.argv[1]); mnt = os.path.abspath(os.environ['HT_MNT']); lio = '@:' + top[len(mnt):]; B = os.environ['HT_LIO_BIN'] + '/'
env = {'ASAN_OPTIONS': 'detect_leaks=0', 'PATH': os.environ['PATH'], 'HOME': os.environ['HOME'], 'USER': os.environ.get('USER', '')}
bad = 0; n = 0; HANG = 120
def chk(ok, m):
    global n, bad
    n += 1
    if not ok: bad += 1; print("  WRONG ", m, flush=True)
def tool(*a):
    r = subprocess.run([B+a[0], '-c', os.environ['HT_CFG'], '-log', '/dev/null'] + list(a[1:]), env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=HANG)
    return r.returncode, r.stdout.decode(errors='replace')
def en(e): return errno.errorcode.get(e.errno, str(e.errno))
def finish(): print("RESULT: %s (%d wrong of %d)" % ("FAIL" if bad else "PASS", bad, n), flush=True); os._exit(1 if bad else 0)

#** Our lio_fuse's pending deletes in /.lfs are named ...:lio_fuse-<pid>:...
fpid = None; info = None
for p in os.listdir('/proc'):
    try:
        a = open('/proc/%s/cmdline' % p, 'rb').read().split(b'\0')
        if a[0].endswith(b'lio_fuse') and mnt.encode() in a:
            fpid = p
            for x in a:
                if x.startswith(b'lio/info_fname='): info = x.decode()[15:]
    except OSError: pass
def counts():   #** lio_fuse's FS counters: {'FCLOSE': (submitted, finished, pending, errors), ...}
    try: os.unlink(info)
    except OSError: pass
    os.kill(int(fpid), signal.SIGUSR1)
    for i in range(300):
        try: s = open(info).read()
        except OSError: s = ''
        if 'R/W TIME[' in s: return {m[0]: tuple(int(x) for x in m[1:]) for m in re.findall(r'(\w+)\[\d+\]:  submitted=(\d+) finished=(\d+) pending=(\d+) errors=(\d+)', s)}
        time.sleep(0.1)
    return None
def closed(c0):   #** Waits for our close to finish in lio_fuse, since the kernel doesn't wait for it.  Returns the counts
    for i in range(60):
        c = counts()
        if c and c['FCLOSE'][1] > c0['FCLOSE'][1] and c['FCLOSE'][2] == 0: return c
        time.sleep(1)
    return None
def ours():
    if fpid is None: return set()
    rc, out = tool('lio_ls', '@:/.lfs/*')
    return set(x.split()[-1] for x in out.splitlines() if (':lio_fuse-%s:' % fpid) in x)
chk(fpid is not None, "can't find lio_fuse for %s" % mnt)
chk(info is not None, "lio_fuse wasn't given an info file (lio/info_fname).  Mount it with fuse.sh")
if fpid is None or info is None: finish()
lfs0 = ours()

def case(rmer, size, chunk, rm_at, cap):
    global bad
    d = "%s %s" % (rmer, size); p = top + '/' + size; lp = lio + '/' + size
    st = {'n': 0, 'errs': {}, 'stop': 0.0, 'after': 0}; want = bytearray()
    c0 = counts()
    if c0 is None: chk(False, "%s: lio_fuse didn't dump its counters to %s" % (d, info)); return
    fd = os.open(p, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
    def writer():
        k = 0; off = 0
        while st['stop'] == 0.0 or time.time() < st['stop']:
            b = bytes([65 + k % 26]) * chunk; k += 1
            try:
                os.pwrite(fd, b, off)
                if len(want) < off + chunk: want.extend(b'\0' * (off + chunk - len(want)))
                want[off:off+chunk] = b; st['n'] += chunk
                if st['stop']: st['after'] += 1
            except OSError as e: st['errs'][en(e)] = st['errs'].get(en(e), 0) + 1
            off += chunk
            if cap and off >= cap: off = 0       #** small: write over it again instead of growing
            time.sleep(0.01)
    th = threading.Thread(target=writer, daemon=True); th.start()
    t0 = time.time()
    while st['n'] < rm_at and th.is_alive() and time.time() - t0 < HANG: time.sleep(0.005)
    try:
        if rmer == 'rm': r = subprocess.run(['rm', p], stderr=subprocess.PIPE, timeout=HANG); rc, out = r.returncode, r.stderr.decode(errors='replace')
        else: rc, out = tool('lio_rm', lp)
    except subprocess.TimeoutExpired: rc, out = -1, "timed out"
    chk(rc == 0, "%s: the remove failed rc=%d %s" % (d, rc, out.strip()[-200:]))
    st['stop'] = time.time() + 1
    th.join(HANG)
    if th.is_alive(): chk(False, "%s: the writer hung" % d); finish()
    chk(st['after'] > 0, "%s: no writes after the remove" % d)
    seen = []
    try:
        g = b''
        while len(g) < len(want) + 1:
            x = os.pread(fd, (len(want) + 1) - len(g), len(g))
            if not x: break
            g += x
        seen.append("read back %s" % ("all" if g == want else "%d of %d bytes, %s" % (len(g), len(want), "matching" if want.startswith(g) else "different")))
        if rmer == 'rm': chk(g == want, "%s: read back %d bytes of %d%s" % (d, len(g), len(want), "" if want.startswith(g) else ", different"))
    except OSError as e:
        seen.append("read back " + en(e))
        if rmer == 'rm': chk(False, "%s: read back %s" % (d, e))
    for what, fn in (('fsync', lambda: os.fsync(fd)), ('close', lambda: os.close(fd))):
        try: fn(); seen.append(what + " ok")
        except OSError as e:
            seen.append(what + " " + en(e))
            if rmer == 'rm': chk(False, "%s: %s %s" % (d, what, e))
    if rmer == 'rm': chk(not st['errs'], "%s: write errors %s" % (d, st['errs']))
    c = closed(c0)
    if c is None: chk(False, "%s: lio_fuse never finished the close" % d); ce = fe = -1
    else:
        ce = c['FCLOSE'][3] - c0['FCLOSE'][3]; fe = c['FLUSH'][3] - c0['FLUSH'][3]
        if rmer == 'rm': chk((ce == 0) and (fe == 0), "%s: lio_fuse counted %d close and %d flush errors" % (d, ce, fe))
        else: chk(ce == 1, "%s: lio_fuse counted %d close errors instead of 1.  It has to report that it couldn't store the file" % (d, ce))
    if rmer != 'rm': print("  NOTE %s: %d bytes written, %d writes after the remove, write errors %s, the program saw: %s.  lio_fuse: %d flush/fsync errors, %d close errors" % (
        d, len(want), st['after'], st['errs'] or 'none', ', '.join(seen), fe, ce), flush=True)
    time.sleep(6)   # The kernel has to ask us for the attributes again
    chk(not os.path.lexists(p), "%s: it's back on the mount after the close" % d)
    rc, out = tool('lio_ls', lp); chk(lp[2:] not in out, "%s: lio_ls still lists it: %s" % (d, out.strip()[-120:]))
    left = [x for x in os.listdir(top) if x != 'keep']; chk(not left, "%s: left in the directory: %s" % (d, left))
    for i in range(30):
        new = ours() - lfs0
        if not new: break
        time.sleep(1)
    chk(not new, "%s: still pending delete in /.lfs: %s" % (d, sorted(new)))
    for x in left: subprocess.run(['rm', '-f', top + '/' + x])

for rmer in ('rm', 'lio_rm'):
    case(rmer, 'small', 4 << 10, 64 << 10, 512 << 10)
    case(rmer, 'large', 256 << 10, 4 << 20, 0)
    case(rmer, 'grow', 64 << 10, 256 << 10, 0)

#** The mount still works
try:
    t = top + '/keep'
    with open(t, 'wb') as g: g.write(b'z' * 100000)
    with open(t, 'rb') as g: chk(g.read() == b'z' * 100000, "the mount doesn't work afterwards: read back wrong")
    os.unlink(t)
except OSError as e: chk(False, "the mount doesn't work afterwards: %s" % e)
finish()
