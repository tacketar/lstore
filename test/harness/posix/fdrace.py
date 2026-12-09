# Uses open files while they're being renamed, removed, and replaced     usage: fdrace.py dir secs
import os, sys, threading, time, random, stat
top, secs = sys.argv[1], float(sys.argv[2]); stop = time.time() + secs; bad = 0; lk = threading.Lock(); cnt = {}
def inc(k):
    with lk: cnt[k] = cnt.get(k, 0) + 1
def wrong(m):
    global bad
    with lk:
        bad += 1
        if bad <= 15: print("  WRONG ", m)
def user(i, mode):
    r = random.Random(i); d0, d1 = top+'/d%d' % i, top+'/e%d' % i; sz = (5000, 1500000)[i % 2]; c = bytes([97 + i % 26])
    while time.time() < stop:
        f = -1
        try:
            for d in (d0, d1):
                if os.path.lexists(d):
                    for x in os.listdir(d): os.unlink(d+'/'+x)
                    os.rmdir(d)
            os.mkdir(d0); p = d0+'/f'
            with open(p, 'wb') as g: g.write(c*sz)
            f = os.open(p, os.O_RDWR); ino = os.fstat(f).st_ino; done = []; e0 = time.time() + 1.5
            def mover():
                cur = d0; name = 'f'; k = 0
                try:
                    while time.time() < e0 and time.time() < stop:
                        k += 1
                        if mode == 'file': n = 'n%d' % k; os.rename(cur+'/'+name, cur+'/'+n); name = n
                        elif mode == 'dir': o = d1 if cur == d0 else d0; os.rename(cur, o); cur = o
                        elif mode == 'newfile':
                            n = 'n%d' % k; os.rename(cur+'/'+name, cur+'/'+n); old = cur+'/'+name; name = n
                            with open(old, 'wb') as g: g.write(b'!'*99)
                            os.unlink(old)
                        elif mode == 'link':
                            n = 'n%d' % k; os.link(cur+'/'+name, cur+'/'+n); os.unlink(cur+'/'+name); name = n
                        elif mode == 'gone':
                            if k == 1: os.unlink(cur+'/'+name)
                            with open(cur+'/f', 'wb') as g: g.write(b'!'*99)
                            os.unlink(cur+'/f')
                        elif mode == 'replace':
                            with open(cur+'/z', 'wb') as g: g.write(b'!'*99)
                            os.rename(cur+'/z', cur+'/f')
                        inc('moves')
                except OSError as e: wrong("%s mover: %s" % (mode, e))
                done.append(1)
            t = threading.Thread(target=mover); t.start()
            while not done:
                w = r.randrange(5)
                try:
                    if w == 0:
                        st = os.fstat(f)
                        if st.st_size != sz or st.st_ino != ino or not stat.S_ISREG(st.st_mode): wrong("%s fstat size=%d instead of %d ino=%d %d" % (mode, st.st_size, sz, st.st_ino, ino))
                    elif w == 1:
                        b = os.pread(f, 200, sz - 100)
                        if b != c*100: wrong("%s read at the end got %d" % (mode, len(b)))
                    elif w == 2:
                        o = r.randrange(sz - 4000); b = os.pread(f, 4000, o)
                        if b != c*4000: wrong("%s read got %d %s" % (mode, len(b), b[:10]))
                    elif w == 3: os.pwrite(f, c*500, r.randrange(sz - 500))
                    else:
                        os.ftruncate(f, sz-50); os.ftruncate(f, sz); os.pwrite(f, c*50, sz-50)
                    inc(('fstat','end','read','write','trunc')[w])
                except OSError as e: wrong("%s %s: %s" % (mode, ('fstat','end','read','write','trunc')[w], e))
            t.join(); os.close(f); f = -1
        except OSError as e: wrong("%s: %s" % (mode, e))
        if f != -1:
            try: os.close(f)
            except OSError: pass
M = ['file', 'dir', 'newfile', 'link', 'gone', 'replace']
ts = [threading.Thread(target=user, args=(i, M[i % len(M)])) for i in range(12)]
for t in ts: t.start()
for t in ts: t.join()
for d in os.listdir(top):
    for x in os.listdir(top+'/'+d): os.unlink(top+'/'+d+'/'+x)
    os.rmdir(top+'/'+d)
print("RESULT: %s (%d wrong) %s" % ("FAIL" if bad else "PASS", bad, cnt))
