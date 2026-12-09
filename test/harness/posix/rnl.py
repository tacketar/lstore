# Renames every kind of object over every other kind on a local disk and then in DIR and compares them.  usage: rnl.py LOCALDIR DIR
import os, sys, stat, shutil, errno, time, itertools
KINDS = ['none', 'file', 'big', 'hard', 'l_file', 'l_empty', 'l_full', 'l_broken', 'l_link', 'labs_file', 'labs_full', 'labs_empty', 'empty', 'full']
def make(top, name, kind):
    p = os.path.join(top, name); t = 't_' + name
    if kind == 'none': return
    if kind == 'file': open(p, 'w').write('file ' + name)
    elif kind == 'big': open(p, 'w').write(name * 1500000)
    elif kind == 'hard': open(os.path.join(top, t + '_h'), 'w').write('hard ' + name); os.link(os.path.join(top, t + '_h'), p)
    elif kind == 'empty': os.mkdir(p)
    elif kind == 'full': os.mkdir(p); open(p + '/in', 'w').write('in ' + name)
    else:
        ab = top + '/' if kind.startswith('labs') else ''; k = kind.split('_')[1]
        if k == 'file': open(os.path.join(top, t), 'w').write('target ' + name)
        elif k == 'empty': os.mkdir(os.path.join(top, t))
        elif k == 'full': os.mkdir(os.path.join(top, t)); open(os.path.join(top, t, 'in'), 'w').write('tin ' + name)
        elif k == 'link': os.mkdir(os.path.join(top, t)); open(os.path.join(top, t, 'in'), 'w').write('lin ' + name); os.symlink(t, os.path.join(top, t + '2')); t = t + '2'
        os.symlink(ab + t, p)
def snap(top):  # Everything that's there
    r = {}
    for d, ds, fs in os.walk(top):
        for x in sorted(ds + fs):
            p = os.path.join(d, x); n = os.path.relpath(p, top); st = os.lstat(p)
            if stat.S_ISLNK(st.st_mode):
                l = os.readlink(p); r[n] = ('link', l.replace(top, 'TOP'), st.st_size == len(l), os.path.isdir(p), os.path.exists(p), os.path.exists(p) and not os.path.isdir(p) and open(p).read()[:40])
            elif stat.S_ISDIR(st.st_mode): r[n] = ('dir', sorted(os.listdir(p)))
            else: s = open(p).read(); r[n] = ('file', len(s), s[:40], st.st_size, st.st_nlink)
    return r
def run(top, a, b, wait):
    shutil.rmtree(top, ignore_errors=True); os.makedirs(top); make(top, 'a', a); make(top, 'b', b)
    if wait: snap(top)     # Gets everything in the kernel's cache
    try: os.rename(top + '/a', top + '/b'); e = 0
    except OSError as x: e = x.errno
    return (e, snap(top))
loc, top = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]); bad = n = 0; same = {errno.EEXIST: errno.ENOTEMPTY}
for a, b in itertools.product(KINDS[1:], KINDS):
    for wait in (0, 1):
        x = run(loc, a, b, wait); y = run(top, a, b, wait); n += 1
        if (same.get(x[0], x[0]), x[1]) != (same.get(y[0], y[0]), y[1]):
            bad += 1
            if bad <= 40:
                d = ["%s: %s not %s" % (k, y[1].get(k), x[1].get(k)) for k in sorted(set(x[1]) | set(y[1])) if x[1].get(k) != y[1].get(k)]
                print("  WRONG  %s over %s cached=%d: %s instead of %s %s" % (a, b, wait, errno.errorcode.get(y[0], y[0]), errno.errorcode.get(x[0], x[0]), ('| ' + d[0]) if d else ''))
shutil.rmtree(loc, ignore_errors=True); shutil.rmtree(top, ignore_errors=True)
print("RESULT rnl: %s (%d wrong of %d)" % ("FAIL" if bad else "PASS", bad, n))
