# write, close, rename straight away.  Nothing is allowed to be lost
import os, sys, time
top = sys.argv[1]; N = int(sys.argv[2]); bad = 0; first = []
for kind in ("rename file", "replace file", "rename dir"):
    b = 0
    for i in range(N):
        sz = (5000, 1500000)[i % 2]; c = bytes([97 + i % 26]); d = top + '/d'; e = top + '/e'
        try:
            if kind == "rename dir": os.mkdir(d); src = d + '/f'; dst = e + '/f'
            else: src = top + '/s'; dst = top + '/t'
            if kind == "replace file":
                with open(dst, 'wb') as f: f.write(b'old')
            f = os.open(src, os.O_RDWR|os.O_CREAT, 0o644); os.write(f, c*sz); os.close(f)
            os.rename(d if kind == "rename dir" else src, e if kind == "rename dir" else dst)
            time.sleep(0.15)
            with open(dst, 'rb') as f: g = f.read()
            if g != c*sz: b += 1; first.append("%s size=%d got %d bytes" % (kind, sz, len(g)))
            os.unlink(dst)
            if kind == "rename dir": os.rmdir(e)
        except OSError as x:
            b += 1; first.append("%s size=%d %s" % (kind, sz, x))
            for p in (top+'/s', top+'/t', d+'/f', e+'/f'):
                try: os.unlink(p)
                except OSError: pass
            for p in (d, e):
                try: os.rmdir(p)
                except OSError: pass
    print("  %-14s %d wrong of %d" % (kind, b, N)); bad += b
for x in first[:5]: print("    ", x)
