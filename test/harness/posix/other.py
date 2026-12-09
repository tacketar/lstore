# Files renamed, replaced by another client while we have them open     usage: other.py dir
# dir has to be on the FUSE mount in $HT_MNT.  The other client is the lio_* tools in $HT_LIO_BIN using $HT_CFG (see env.sh)
import os, sys, subprocess, time
top = os.path.abspath(sys.argv[1]); mnt = os.path.abspath(os.environ['HT_MNT']); lio = '@:' + top[len(mnt):]; bad = 0; n = 0; B = os.environ['HT_LIO_BIN'] + '/'
env = {'ASAN_OPTIONS': 'detect_leaks=0', 'PATH': os.environ['PATH'], 'HOME': os.environ['HOME'], 'USER': os.environ.get('USER', '')}
def run(*a):
    r = subprocess.run([B+a[0], '-c', os.environ['HT_CFG'], '-log', '/dev/null'] + list(a[1:]), env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    if r.returncode: print("  ", a, r.stderr[-200:])
def chk(ok, m):
    global n, bad
    n += 1
    if not ok: bad += 1; print("  WRONG ", m)
for sz in (5000, 2<<20):
    for act in ('rename', 'rename+new', 'rename dir', 'link, unlink'):
        d = "size=%d %s" % (sz, act)
        for x in ('d', 'e'):
            if os.path.isdir(top+'/'+x): run('lio_rm', '-rd', '5', lio+'/'+x)
        t = top + '/d%d%d' % (sz, n); l = lio + '/d%d%d' % (sz, n); os.mkdir(t)
        with open(t+'/a', 'wb') as g: g.write(b'a'*sz)
        with open(t+'/z', 'wb') as g: g.write(b'n'*777)
        f = os.open(t+'/a', os.O_RDWR)
        if act.startswith('rename d'): run('lio_mv', l, l+'e')
        elif act.startswith('link'): run('lio_ln', l+'/a', l+'/b'); run('lio_rm', l+'/a')
        else: run('lio_mv', l+'/a', l+'/n')
        if '+new' in act: run('lio_mv', l+'/z', l+'/a')
        time.sleep(6)   # The kernel has to ask us for the attributes again
        try:
            g = os.pread(f, sz+100, 0); chk(g == b'a'*sz, d + ": read %d" % len(g))
            chk(os.fstat(f).st_size == sz, d + ": size %d" % os.fstat(f).st_size)
            time.sleep(6); chk(os.fstat(f).st_size == sz, d + ": fstat size"); g = os.pread(f, sz+100, 0); chk(g == b'a'*sz, d + ": read 2 %d" % len(g))
        except OSError as e: chk(False, d + ": " + str(e))
        try: os.close(f)
        except OSError as e: chk(False, d + ": close " + str(e))
        run('lio_rm', '-rd', '5', l+'*')
print("RESULT: %s (%d wrong of %d)" % ("FAIL" if bad else "PASS", bad, n))
