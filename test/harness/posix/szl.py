# usage: szl.py make|list|stat DIR    Are the link sizes right?
import os, sys
c, t = sys.argv[1:3]
if c == 'make':
    os.makedirs(t + '/d'); open(t + '/d/f', 'w').write('x')
    for n, l in (('rel', 'd/f'), ('abs', t + '/d/f'), ('absd', t + '/d'), ('out', '/usr/bin'), ('broken', t + '/nope'), ('outb', '/nope/nope')): os.symlink(l, t + '/' + n)
else:
    ns = [e.name for e in os.scandir(t) if e.is_symlink()] if c == 'list' else ['rel', 'abs', 'absd', 'out', 'broken', 'outb']; b = []
    for n in sorted(ns):
        s = os.lstat(t + '/' + n).st_size; l = os.readlink(t + '/' + n)
        if s != len(l): b.append("%s %d not %d" % (n, s, len(l)))
    r = 'ok' if not b else 'WRONG ' + ', '.join(b)
    if c == 'stat':  # chmod returns the attributes too, and O_NOFOLLOW lookups
        for n in ns:
            try: os.utime(t + '/' + n, follow_symlinks=False)
            except OSError: pass
            s = os.lstat(t + '/' + n).st_size; l = os.readlink(t + '/' + n)
            if s != len(l): r += ' after utime %s' % n
    print("%s: %d links %s" % (c, len(ns), r))
