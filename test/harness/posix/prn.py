# POSIX test: renaming over an open file and failed renames of open files
import os, sys, itertools
top = sys.argv[1]; bad = 0; n = 0
def chk(ok, msg):
    global bad, n
    n += 1
    if not ok:
        bad += 1
        if bad <= 8: print("  WRONG ", msg)
A, X, D = (os.path.join(top, x) for x in ('a', 'x', 'd'))
def rd(p):
    with open(p, 'rb') as f: return f.read()
def wr(p, c, sz):
    with open(p, 'wb') as f: f.write(c*sz)
def clean():
    for p in (A, X):
        try: os.unlink(p)
        except OSError: pass
for sz, w, both, again in itertools.product((5000, 3<<20), (0,1,2,3), (0,1), (0,1)):
    d = "replace: size=%d written=%d both open=%d new opened=%d" % (sz, w, both, again); g = h = None
    try:
        clean(); wr(A, b'a', sz); wr(X, b'n', sz+1234); f = os.open(A, os.O_RDWR); h = os.open(X, os.O_RDWR) if both else None
        if w & 1: os.pwrite(f, b'b'*sz, 0)
        os.rename(X, A); chk(os.pread(f, sz+5000, 0) == (b'b' if w & 1 else b'a')*sz, d + ": old data")
        if w & 2: chk(os.pwrite(f, b'c'*sz, 0) == sz, d + ": write old")
        if again: g = os.open(A, os.O_RDWR); chk(os.pread(g, sz+5000, 0) == b'n'*(sz+1234), d + ": new data")
        for q in (f, g, h):
            if q is not None: os.close(q)
        chk(rd(A) == b'n'*(sz+1234), d + ": NEW FILE DAMAGED"); chk(not os.path.lexists(X), d + ": old name")
    except OSError as e: chk(False, d + ": " + str(e))
try: os.mkdir(D)
except FileExistsError: pass
for sz, w, k in itertools.product((5000, 3<<20), (0,1,2,3), (0,1,2)):
    d = "failed rename: size=%d written=%d kind=%d" % (sz, w, k)
    try:
        clean(); wr(A, b'a', sz); f = os.open(A, os.O_RDWR)
        if w & 1: os.pwrite(f, b'b'*sz, 0)
        try: os.rename(X if k == 2 else A, D if k == 0 else top + '/nodir/q' if k == 1 else A); chk(False, d + ": worked")
        except OSError: pass
        if w & 2: os.pwrite(f, b'c'*sz, 0)
        chk(os.pread(f, sz+5000, 0) == (b'c' if w & 2 else b'b' if w & 1 else b'a')*sz, d + ": data"); os.close(f)
        chk(rd(A) == (b'c' if w & 2 else b'b' if w & 1 else b'a')*sz, d + ": FILE DAMAGED"); chk(os.path.isdir(D) and os.listdir(D) == [], d + ": DIRECTORY DAMAGED")
    except OSError as e: chk(False, d + ": " + str(e))
clean(); os.rmdir(D)
print("RESULT: %s (%d wrong of %d)" % ("FAIL" if bad else "PASS", bad, n))
