# POSIX test: using an open file after it's been renamed, removed, or replaced.   usage: fdops.py dir [delay]
import os, sys, itertools, time, stat
top = sys.argv[1]; delay = float(sys.argv[2]) if len(sys.argv) > 2 else 0; bad = 0; n = 0
def chk(ok, msg):
    global bad, n
    n += 1
    if not ok:
        bad += 1
        if bad <= 300: print("  WRONG ", msg)
A, B, N = top+'/d/a', top+'/d/b', top+'/d/n'; O = top+'/o/x'
def clean():
    for d in (top+'/d', top+'/e', top+'/o'):
        for f in ('a', 'b', 'n', 'x'):
            try: os.unlink(d+'/'+f)
            except OSError: pass
        try: os.rmdir(d)
        except OSError: pass
def rd(p):
    with open(p, 'rb') as f: return f.read()
acts = ('rename', 'rename+new', 'rename dir', 'rename dir+new', 'unlink', 'unlink+new', 'replace', 'other dir', 'other dir+new', 'link, unlink', 'link, unlink+new', 'link in other dir, unlink', 'link in other dir, unlink+new', 'link, rename', 'link in other dir, rename', 'rename back', 'unlink, rmdir')
ops = ('fstat', 'read', 'past eof', 'extend', 'shrink', 'grow', 'reopen', 'chmod', 'utime', 'xattr', 'append')
for sz, act, op, opened, who in itertools.product((5000, 2<<20), acts, ops, ('rw', 'ro'), ('a', 'b')):
    if opened == 'ro' and op in ('extend', 'shrink', 'grow', 'append'): continue
    if who == 'b' and not act.startswith('link'): continue        # opened using the other name
    d = "size=%d %s: %s %s%s" % (sz, act, op, opened, ' opened by other name' if who == 'b' else ''); f = -1
    try:
        clean(); os.mkdir(top+'/d'); os.mkdir(top+'/o')
        with open(A, 'wb') as g: g.write(b'a'*sz)
        b = O if 'link in other' in act else B
        if act.startswith('link'): os.link(A, b)
        src = b if who == 'b' else A
        f = os.open(src, (os.O_RDWR if opened == 'rw' else os.O_RDONLY) | (os.O_APPEND if op == 'append' else 0)); st0 = os.fstat(f); end = None; new = None
        a2 = act.split('+')[0]
        if a2 in ('rename', 'rename back', 'link, rename', 'link in other dir, rename'): os.rename(A, N); end = N
        if a2 == 'rename back': os.rename(N, A); end = A
        if a2 == 'rename dir': os.rename(top+'/d', top+'/e'); end = top+'/e/a'
        if a2 == 'other dir': os.rename(A, O); end = O
        if a2 in ('unlink', 'link, unlink', 'link in other dir, unlink', 'unlink, rmdir'): os.unlink(A)
        if a2 == 'unlink, rmdir': os.rmdir(top+'/d')
        if a2 in ('link, unlink', 'link in other dir, unlink'): end = b
        if a2 == 'replace':
            with open(B, 'wb') as g: g.write(b'n'*777)
            os.rename(B, A); new = A
        if '+new' in act:
            if a2 == 'rename dir': os.mkdir(top+'/d')
            with open(A, 'wb') as g: g.write(b'n'*777)
            new = A
        if delay: time.sleep(delay)
        want = b'a'*sz
        if op == 'extend': os.pwrite(f, b'x'*1000, sz); want += b'x'*1000
        if op == 'append': os.write(f, b'x'*1000); want += b'x'*1000
        if op == 'shrink': os.ftruncate(f, 1234); want = want[:1234]
        if op == 'grow': os.ftruncate(f, sz+2000); want += b'\0'*2000
        if op == 'chmod': os.fchmod(f, 0o600)
        if op == 'utime': os.utime(f)
        if op == 'xattr':
            os.setxattr(f, 'user.foo', b'bar'); chk(os.getxattr(f, 'user.foo') == b'bar', d + ": xattr")
        if op != 'read':
            st = os.fstat(f); chk(st.st_size == len(want), d + ": size %d instead of %d" % (st.st_size, len(want))); chk(st.st_ino == st0.st_ino, d + ": inode"); chk(stat.S_ISREG(st.st_mode), d + ": type")
        got = os.pread(f, len(want) + (5000 if op == 'past eof' else 10), 0); chk(got == want, d + ": read %d instead of %d" % (len(got), len(want)))
        if op == 'reopen':
            g = os.open('/proc/self/fd/%d' % f, os.O_RDONLY); chk(os.pread(g, len(want)+10, 0) == want, d + ": reopened read"); chk(os.fstat(g).st_size == len(want), d + ": reopened size"); os.close(g)
        os.close(f); f = -1
        if end: chk(rd(end) == want, d + ": final data"); chk(os.stat(end).st_size == len(want), d + ": final size")
        if act.startswith('link') and 'rename' in act: chk(rd(b) == want, d + ": other name's data")
        if new: chk(rd(new) == b'n'*777, d + ": NEW FILE DAMAGED"); chk(os.stat(new).st_size == 777, d + ": NEW FILE SIZE")
        elif 'unlink' in act and act != 'unlink, rmdir': chk(not os.path.lexists(A), d + ": still there")
    except OSError as e: chk(False, d + ": " + str(e))
    if f != -1:
        try: os.close(f)
        except OSError as e: chk(False, d + ": close " + str(e))
clean(); print("RESULT: %s (%d wrong of %d)" % ("FAIL" if bad else "PASS", bad, n))
