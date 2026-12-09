# POSIX test: a file with 2 hard linked names, both open at once
import os, sys, itertools, shutil, time
top = sys.argv[1]; bad = 0; n = 0
def chk(ok, msg):
    global bad, n
    n += 1
    if not ok:
        bad += 1
        if bad <= 25: print("  WRONG ", msg)
def content(p):
    try:
        with open(p, 'rb') as f: return f.read()
    except OSError as e: return 'ERR %s' % e
def pat(c, sz): return c*sz
A, B, N = (os.path.join(top, x) for x in ('a', 'b', 'n'))
def clean():
    for p in (A, B, N):
        try: os.unlink(p)
        except FileNotFoundError: pass
for sz, order, first, act, when, newf in itertools.product((5000, 3<<20), 'AB', 'AB', ('none','unlink','rename','both'), ('before','after'), (0,1)):
    if newf and act == 'none': continue
    d = "size=%d open order=%s closed first=%s %s %s close%s" % (sz, order, first, act, when, " +new file" if newf else "")
    try:
        clean()
        with open(A, 'wb') as f: f.write(pat(b'a', sz))
        os.link(A, B)
        fds = {}
        for k in (order, 'B' if order == 'A' else 'A'): fds[k] = os.open(A if k == 'A' else B, os.O_RDWR)
        name = A if first == 'A' else B; oname = B if first == 'A' else A; second = 'B' if first == 'A' else 'A'
        os.pwrite(fds[first], pat(b'b', sz), 0)
        def doit():
            if act in ('unlink', 'both'): os.unlink(name)
            if act == 'both': os.unlink(oname)
            if act == 'rename': os.rename(name, N)
            if newf:
                with open(name, 'wb') as f: f.write(pat(b'N', 777))
        if when == 'before': doit()
        os.close(fds[first])
        if when == 'after': doit()
        chk(os.pread(fds[second], sz, 0) == pat(b'b', sz), d + ": data wrong while open")
        os.pwrite(fds[second], pat(b'c', sz//2), 0)
        os.close(fds[second])
        want = pat(b'c', sz//2) + pat(b'b', sz - sz//2)
        if act != 'both': chk(content(oname) == want, d + ": WRITES LOST")
        else: chk(not os.path.lexists(oname), d + ": still there")
        if act == 'none': chk(content(name) == want, d + ": other name's data")
        if act == 'rename': chk(content(N) == want, d + ": renamed name's data")
        if act in ('unlink', 'rename', 'both'): chk(content(name) == pat(b'N', 777) if newf else not os.path.lexists(name), d + ": old name")
    except OSError as e: chk(False, d + ": " + str(e))
clean()
print("RESULT: %s (%d wrong of %d)" % ("FAIL" if bad else "PASS", bad, n))
