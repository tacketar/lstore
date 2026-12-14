# Load for run_os.sh inode_live: one worker making file and directory changes in its own directory on a FUSE mount
# until a stop file shows up.   usage: inode_load.py dir seed stop_file inode_file
# It keeps a model of everything in dir: the directories, and every file's contents.  Files are created, appended to,
# renamed, moved to other directories and removed.  Directories are created, renamed, moved, and removed with
# everything in them.  A few files stay open for a while and keep being written while they're renamed or moved, and
# some of those grow past 1 MiB.  Every inode it makes goes in inode_file, so the test can check the removed ones are
# gone from the inode DB.  When it's stopped it closes everything and checks dir against the model: the same
# directories, the same files and the same contents.  Any error from an operation is wrong too, since nothing else
# touches dir.
import os, sys, random, time, shutil, errno
top, seed, stop, ifile = os.path.abspath(sys.argv[1]), int(sys.argv[2]), sys.argv[3], sys.argv[4]
MAX_OBJ = 250; MAX_DEPTH = 6; MAX_OPEN = 3; SMALL = 16*1024; BIG = 1536*1024; MAX_SECS = 1800
rnd = random.Random(seed)
dirs = {''}       #** Relative paths.  '' is dir itself
files = {}        #** Relative path -> its contents
opened = {}       #** Relative path -> file object, for the ones kept open
ops = {}; bad = 0; nid = 0
fi = open(ifile, 'w')

def P(r): return os.path.join(top, r) if r else top
def depth(r): return r.count('/') + 1 if r else 0
def wrong(m):
    global bad
    bad += 1
    if bad <= 20: print("  WRONG ", m, flush=True)
def data(n): return rnd.getrandbits(8*n).to_bytes(n, 'little') if n > 0 else b''
def name(c):
    global nid
    nid += 1
    return "%s%d" % (c, nid)
def ino(r):
    try: fi.write("%d\n" % os.stat(P(r)).st_ino); fi.flush()
    except OSError as e: wrong("stat of new %s: %s" % (r, errno.errorcode.get(e.errno, e.errno)))
def under(r, d): return d == '' or r == d or r.startswith(d + '/')
def rebase(old, new):   #** Renames everything at or under old in the model
    global dirs, files, opened
    f = lambda r: new + r[len(old):] if under(r, old) else r
    dirs = {f(r) for r in dirs}; files = {f(r): v for r, v in files.items()}; opened = {f(r): v for r, v in opened.items()}
def height(d): return max(depth(r) for r in dirs if under(r, d)) - depth(d)

def op_mkdir():
    p = rnd.choice([d for d in dirs if depth(d) < MAX_DEPTH]); r = os.path.join(p, name('d')) if p else name('d')
    os.mkdir(P(r)); dirs.add(r); ino(r)
def op_create():
    p = rnd.choice(sorted(dirs)); r = os.path.join(p, name('f')) if p else name('f'); b = data(rnd.randint(0, SMALL))
    with open(P(r), 'wb') as f: f.write(b)
    files[r] = bytearray(b); ino(r)
def op_append():
    c = [r for r in files if r not in opened and len(files[r]) < SMALL*4]
    if not c: return
    r = rnd.choice(c); b = data(rnd.randint(1, SMALL))
    with open(P(r), 'ab') as f: f.write(b)
    files[r] += b
def op_open():
    c = [r for r in files if r not in opened]
    if len(opened) >= MAX_OPEN or not c: return
    r = rnd.choice(c); f = open(P(r), 'r+b'); f.seek(0, 2); opened[r] = f
def op_write():
    if not opened: return
    r = rnd.choice(sorted(opened)); n = rnd.randint(1, 64*1024) if len(files[r]) < BIG else rnd.randint(1, 4096)
    b = data(n); opened[r].write(b); opened[r].flush(); files[r] += b
def op_close():
    if not opened: return
    r = rnd.choice(sorted(opened)); opened.pop(r).close()
def op_mvfile():
    if not files: return
    r = rnd.choice(sorted(files)); p = rnd.choice(sorted(dirs)); n = os.path.join(p, name('f')) if p else name('f')
    os.rename(P(r), P(n)); rebase(r, n)
def op_mvdir():
    c = [d for d in dirs if d]
    if not c: return
    d = rnd.choice(sorted(c)); h = height(d)
    t = [p for p in dirs if not under(p, d) and depth(p) + 1 + h <= MAX_DEPTH]
    if not t: return
    p = rnd.choice(sorted(t)); n = os.path.join(p, name('d')) if p else name('d')
    os.rename(P(d), P(n)); rebase(d, n)
def op_rmfile():
    c = [r for r in files if r not in opened]
    if not c: return
    r = rnd.choice(c); os.unlink(P(r)); del files[r]
def op_rmdir():
    c = [d for d in dirs if d and not any(under(r, d) for r in opened)]
    if not c: return
    d = rnd.choice(sorted(c)); shutil.rmtree(P(d))
    for r in [r for r in dirs if under(r, d)]: dirs.discard(r)
    for r in [r for r in files if under(r, d)]: del files[r]

OPS = [(op_mkdir, 6), (op_create, 20), (op_append, 8), (op_open, 3), (op_write, 25), (op_close, 2), (op_mvfile, 10),
       (op_mvdir, 5), (op_rmfile, 8), (op_rmdir, 2)]
t0 = time.time()
while not os.path.exists(stop) and time.time() - t0 < MAX_SECS:
    full = len(dirs) + len(files) > MAX_OBJ
    w = [x[1] * (4 if full and x[0] in (op_rmfile, op_rmdir) else 1) for x in OPS]
    fn = rnd.choices([x[0] for x in OPS], w)[0]
    try:
        fn(); ops[fn.__name__[3:]] = ops.get(fn.__name__[3:], 0) + 1
    except OSError as e:
        wrong("%s: %s %s" % (fn.__name__[3:], errno.errorcode.get(e.errno, e.errno), e.filename))

for r in sorted(opened):
    try: opened[r].close()
    except OSError as e: wrong("close of %s: %s" % (r, errno.errorcode.get(e.errno, e.errno)))
opened = {}
fi.close()

#** Check dir against the model
seen_d = set(); seen_f = set()
for root, ds, fs in os.walk(top):
    rel = os.path.relpath(root, top); rel = '' if rel == '.' else rel
    seen_d.add(rel)
    for f in fs: seen_f.add(os.path.join(rel, f) if rel else f)
for r in sorted(dirs - seen_d): wrong("directory %s is missing" % r)
for r in sorted(seen_d - dirs): wrong("directory %s shouldn't be there" % r)
for r in sorted(set(files) - seen_f): wrong("file %s is missing" % r)
for r in sorted(seen_f - set(files)): wrong("file %s shouldn't be there" % r)
for r in sorted(set(files) & seen_f):
    try: b = open(P(r), 'rb').read()
    except OSError as e: wrong("reading %s: %s" % (r, errno.errorcode.get(e.errno, e.errno))); continue
    if b != files[r]:
        i = next((i for i in range(min(len(b), len(files[r]))) if b[i] != files[r][i]), min(len(b), len(files[r])))
        wrong("contents of %s: %d bytes, should be %d, first difference at %d" % (r, len(b), len(files[r]), i))
big = sum(1 for v in files.values() if len(v) > 1024*1024)
print("OPS %s" % " ".join("%s=%d" % (k, ops[k]) for k in sorted(ops)))
print("RESULT: %s (%d wrong, %d directories, %d files, %d over 1 MiB, %d operations in %d s)" %
      ("FAIL" if bad else "PASS", bad, len(dirs), len(files), big, sum(ops.values()), time.time() - t0), flush=True)
sys.exit(1 if bad else 0)
