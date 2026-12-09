# POSIX test: renaming a directory with open files in it
import os, sys, itertools
top = sys.argv[1]; bad = 0; n = 0
def chk(ok, msg):
    global bad, n
    n += 1
    if not ok:
        bad += 1
        if bad <= 200: print("  WRONG ", msg)
D, E = top + '/d', top + '/e'
def clean():
    for r in (D, E):
        for p in (r+'/s/f', r+'/f', r+'/g'):
            try: os.unlink(p)
            except OSError: pass
        for p in (r+'/s', r):
            try: os.rmdir(p)
            except OSError: pass
def rd(p):
    with open(p, 'rb') as f: return f.read()
for sz, w, sub, k in itertools.product((5000, 3<<20), (0,1,2,3), ('/f', '/s/f'), ('rename', 'rename, new file', 'back', 'unlink after', 'fails')):
    d = "size=%d written=%d %s %s" % (sz, w, sub, k)
    try:
        clean(); os.mkdir(D); os.mkdir(D+'/s'); f = os.open(D+sub, os.O_RDWR|os.O_CREAT, 0o644); os.write(f, b'a'*sz); os.close(f); f = os.open(D+sub, os.O_RDWR); cur = b'a'
        if w & 1: cur = b'b'; os.pwrite(f, cur*sz, 0)
        if k == 'fails':
            os.mkdir(E); g = open(E+'/g', 'wb'); g.close()
            try: os.rename(D, E); chk(False, d + ": worked")
            except OSError: pass
            end = D
        else: os.rename(D, E); end = E
        if k == 'back': os.rename(E, D); end = D
        if k == 'rename, new file':
            os.mkdir(D); os.mkdir(D+'/s'); g = open(D+sub, 'wb'); g.write(b'n'*777); g.close()
        if k == 'unlink after': os.unlink(E+sub)
        chk(os.pread(f, sz+10, 0) == cur*sz, d + ": read")
        if w & 2: cur = b'c'; os.pwrite(f, cur*sz, 0)
        os.close(f)
        if k == 'unlink after': chk(not os.path.lexists(E+sub), d + ": still there")
        else: chk(rd(end+sub) == cur*sz, d + ": WRITES LOST")
        if k == 'rename, new file': chk(rd(D+sub) == b'n'*777, d + ": NEW FILE DAMAGED")
    except OSError as e: chk(False, d + ": " + str(e))
clean(); print("RESULT: %s (%d wrong of %d)" % ("FAIL" if bad else "PASS", bad, n))
