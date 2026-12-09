# An open file's renamed and something else takes its old name
import os, sys, time, stat
t = sys.argv[1]; os.makedirs(t, exist_ok=True)
for kind in ('nothing', 'file', 'dir', 'symlink to it', 'symlink elsewhere'):
    for sz in (5000, 1500000):
        a, b = t+'/a', t+'/b'; r = []
        f = os.open(a, os.O_RDWR|os.O_CREAT|os.O_TRUNC, 0o644); os.write(f, b'a'*sz); os.rename(a, b)
        if kind == 'file': open(a, 'w').close()
        elif kind == 'dir': os.mkdir(a)
        elif kind == 'symlink to it': os.symlink('b', a)
        elif kind == 'symlink elsewhere': os.symlink('missing', a)
        time.sleep(1.5)
        for n, fn in (('fstat', lambda: (stat.S_ISREG(os.fstat(f).st_mode), os.fstat(f).st_size == sz)), ('write', lambda: os.pwrite(f, b'b'*sz, 0)), ('close', lambda: os.close(f)), ('read', lambda: open(b, 'rb').read() == b'b'*sz)):
            try: x = fn(); ok = x in (True, None, sz, (True, True)); r.append("%s %s" % (n, 'ok' if ok else x))
            except OSError as e: r.append("%s %s" % (n, e.strerror))
        print("   %-18s %8d: %s" % (kind, sz, ', '.join(r)))
        for x in (a, b):
            try: os.rmdir(x) if os.path.isdir(x) and not os.path.islink(x) else os.unlink(x)
            except OSError: pass
os.rmdir(t)
