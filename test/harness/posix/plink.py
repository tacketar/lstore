# POSIX test: symlinks.  usage: plink.py DIR
import os, sys, stat, shutil, subprocess, time
top = os.path.abspath(sys.argv[1]); bad = 0; n = 0
def chk(ok, msg):
    global bad, n
    n += 1
    if not ok:
        bad += 1
        if bad <= 60: print("  WRONG ", msg)
def tr(msg, fn, want=None, err=None):  # Runs it.  It should return want or fail with err
    try:
        r = fn()
    except OSError as e:
        chk(err is not None and e.errno == err, "%s: %s" % (msg, e.strerror)); return None
    if err is not None: chk(False, "%s: should've failed but got %r" % (msg, r))
    elif want is not None: chk(r == want, "%s: got %r instead of %r" % (msg, r, want))
    else: chk(True, msg)
    return r
import errno as E
def rd(p):
    with open(p, 'rb') as f: return f.read()
def wr(p, d, m='wb'):
    with open(p, m) as f: f.write(d)
def ftype(p): return stat.S_IFMT(os.lstat(p).st_mode)
P = lambda *a: os.path.join(top, *a)
shutil.rmtree(top, ignore_errors=True); os.makedirs(P('d/sub'))
wr(P('d/f'), b'file'); wr(P('x'), b'#!/bin/sh\necho ran\n'); os.chmod(P('x'), 0o755); wr(P('big'), b'z' * 1500000)
out = sys.argv[2] if len(sys.argv) > 2 else '/usr/bin'; outf = os.path.join(out, 'env') if out == '/usr/bin' else os.path.join(out, 'of')
T = { # name: (what it points to, the target's type, name of the same thing)
  'rel_f': ('d/f', 'f', 'd/f'), 'rel_d': ('d', 'd', 'd'), 'abs_f': (P('d/f'), 'f', 'd/f'), 'abs_d': (P('d'), 'd', 'd'), 'dot_f': ('./d/../d/f', 'f', 'd/f'),
  'll_f': ('rel_f', 'f', 'd/f'), 'll_d': ('rel_d', 'd', 'd'), 'thru': ('rel_d/f', 'f', 'd/f'), 'lx': ('x', 'f', 'x'), 'lbig': ('big', 'f', 'big'),
  'broken': ('missing', None, None), 'babs': (P('missing'), None, None), 'loop': ('loop', 'loop', None), 'out_d': (out, 'd', None), 'out_f': (outf, 'f', None), 'd/up': ('../x', 'f', 'x'),
  'd/self': ('.', 'd', 'd'), 'long': ('./' * 200 + 'd/f', 'f', 'd/f') }
for k, (t, ty, same) in T.items():
    tr("ln %s" % k, lambda: os.symlink(t, P(k)))
for ps in range(2):  # The 2nd time through everything's cached.  After this we wait and do it again
    for k, (t, ty, same) in T.items():
        w = "%s pass %d" % (k, ps); q = P(k)
        if not os.path.lexists(q): chk(False, w + ": missing"); continue
        st = os.lstat(q)
        chk(stat.S_ISLNK(st.st_mode), "%s: lstat type is %o" % (w, st.st_mode)); chk(os.path.islink(q), w + ": islink")
        tr(w + ": readlink", lambda: os.readlink(q), t)
        chk(st.st_size == len(t), "%s: lstat size %d instead of %d" % (w, st.st_size, len(t)))
        chk(st.st_nlink == 1, "%s: nlink %d" % (w, st.st_nlink))
        if ty is None: tr(w + ": stat", lambda: os.stat(q), err=E.ENOENT); chk(not os.path.exists(q), w + ": exists")
        elif ty == 'loop': tr(w + ": stat", lambda: os.stat(q), err=E.ELOOP); tr(w + ": open", lambda: rd(q), err=E.ELOOP)
        else:
            s2 = tr(w + ": stat", lambda: os.stat(q))
            if s2 is None: continue
            chk(stat.S_ISDIR(s2.st_mode) if ty == 'd' else stat.S_ISREG(s2.st_mode), "%s: stat type %o" % (w, s2.st_mode))
            if same: s3 = os.stat(P(same)); chk((s2.st_ino, s2.st_size, s2.st_mode) == (s3.st_ino, s3.st_size, s3.st_mode), w + ": stat differs from the target")
            if same: tr(w + ": realpath", lambda: os.path.realpath(q), os.path.realpath(P(same))); chk(st.st_ino != s2.st_ino, w + ": same inode as the target")
            if ty == 'f' and same: tr(w + ": read", lambda: rd(q), rd(P(same)))
            if ty == 'd' and same: tr(w + ": listdir", lambda: sorted(os.listdir(q)), sorted(os.listdir(P(same)))); tr(w + ": read thru", lambda: rd(os.path.join(q, 'f')), b'file')
            tr(w + ": O_NOFOLLOW", lambda: os.open(q, os.O_RDONLY | os.O_NOFOLLOW), err=E.ELOOP)
    time.sleep(1.5)
# readdir types
for d in ('.', 'd'):
    for e in os.scandir(P(d)):
        nm = os.path.normpath(os.path.join(d, e.name)); link = nm in T
        chk(e.is_symlink() == link, "scandir %s: is_symlink=%d" % (nm, e.is_symlink()))
        if link and T[nm][1] in ('f', 'd'): chk(e.is_dir() == (T[nm][1] == 'd'), "scandir %s: is_dir=%d" % (nm, e.is_dir()))
        if not link: chk(e.is_dir(follow_symlinks=False) == os.path.isdir(P(nm)), "scandir %s: wrong type" % nm)
def sh(c): r = subprocess.run(c, shell=True, capture_output=True, text=True, cwd=top); return (r.returncode, r.stdout.strip(), r.stderr.strip())
links = sorted(k for k in T)
chk(sorted(x[2:] for x in sh("find . -type l")[1].split('\n')) == links, "find -type l: %s" % (sh("find . -type l"),))
chk(sorted(sh("find . -type d")[1].split('\n')) == ['.', './d', './d/sub'], "find -type d")
chk(len(sh("ls -lR . | grep '^l'")[1].split('\n')) == len(T), "ls -lR")
chk(sh("./lx") == (0, 'ran', ''), "running a program with a link: %s" % (sh("./lx"),))
chk(sh("test -L broken && ! test -e broken")[0] == 0, "test -L"); chk(sh("cd ll_d/sub && pwd -P")[1].endswith('/d/sub'), "cd: %s" % (sh("cd ll_d/sub && pwd -P"),))
# writing using links
for k in ('rel_f', 'abs_f', 'll_f', 'thru', 'd/up', 'long', 'rel_d/f', 'll_d/f', 'abs_d/f', 'd/self/self/f'):
    tgt = 'x' if k == 'd/up' else 'd/f'; o = rd(P(tgt)); dt = ('w' + k).encode() * 10
    tr("write %s" % k, lambda: wr(P(k), dt)); chk(rd(P(tgt)) == dt, "write %s: target is different" % k); tr("append %s" % k, lambda: wr(P(k), b'END', 'ab')); chk(rd(P(tgt)) == dt + b'END', "append %s" % k)
    tr("truncate %s" % k, lambda: os.truncate(P(k), 4)); chk(rd(P(tgt)) == dt[:4] and os.stat(P(k)).st_size == 4, "truncate %s" % k); wr(P(tgt), o); chk(os.path.islink(P(k)) or '/' in k, "still a link %s" % k)
tr("large write", lambda: wr(P('lbig'), b'y' * 2500000)); chk(rd(P('big')) == b'y' * 2500000, "large write: target"); chk(os.stat(P('lbig')).st_size == 2500000, "large size")
tr("create using a broken link", lambda: wr(P('broken'), b'made')); tr("made", lambda: rd(P('missing')), b'made'); chk(os.path.islink(P('broken')), "broken: still a link"); tr("babs now", lambda: rd(P('babs')), b'made'); os.unlink(P('missing')); chk(os.path.islink(P('broken')) and not os.path.exists(P('broken')), "broken again")
tr("O_EXCL on a link", lambda: os.open(P('broken'), os.O_CREAT | os.O_EXCL | os.O_WRONLY), err=E.EEXIST); tr("ln over a file", lambda: os.symlink('x', P('x')), err=E.EEXIST); tr("ln over a link", lambda: os.symlink('x', P('rel_f')), err=E.EEXIST); tr("mkdir over a link", lambda: os.mkdir(P('rel_d')), err=E.EEXIST); tr("readlink of a file", lambda: os.readlink(P('x')), err=E.EINVAL); tr("rmdir of a link", lambda: os.rmdir(P('rel_d')), err=E.ENOTDIR)
# directories using links
for k in ('rel_d', 'abs_d', 'll_d', 'd/self'):
    tr("mkdir in %s" % k, lambda: os.mkdir(P(k, 'n'))); chk(os.path.isdir(P('d/n')), "mkdir in %s: target" % k); tr("create in %s" % k, lambda: wr(P(k, 'n/a'), b'a')); tr("read", lambda: rd(P('d/n/a')), b'a'); tr("ln in %s" % k, lambda: os.symlink('a', P(k, 'n/l'))); tr("read ln", lambda: rd(P(k, 'n/l')), b'a'); tr("rename in", lambda: os.rename(P(k, 'n/a'), P('d/n/b'))); tr("rename back", lambda: os.rename(P('d/n/b'), P(k, 'n/c'))); tr("unlink ln", lambda: os.unlink(P('d/n/l'))); tr("read c", lambda: rd(P('d/n/c')), b'a'); tr("unlink c", lambda: os.unlink(P(k, 'n/c'))); tr("rmdir", lambda: os.rmdir(P(k, 'n'))); chk(not os.path.exists(P('d/n')), "rmdir in %s" % k)
# renaming and removing links leaves the target alone
def mk(nm, t): os.symlink(t, P(nm))
for t, ty in (('d/f', 'f'), ('d/sub', 'd'), ('missing', None), (P('d/f'), 'f'), (P('d/sub'), 'd')):
    w = "link to %s" % t; tr(w, lambda: mk('r1', t)); tr(w + " rename", lambda: os.rename(P('r1'), P('r2'))); chk(not os.path.lexists(P('r1')), w + " old name still there")
    tr(w + " readlink", lambda: os.readlink(P('r2')), t); chk(os.path.islink(P('r2')), w + " still a link"); tr(w + " hard", lambda: os.unlink(P('r2'))); chk(not os.path.lexists(P('r2')), w + " unlink"); chk(os.path.isdir(P('d/sub')) and rd(P('d/f')) == b'file', w + " target")
    tr(w + " again", lambda: mk('r1', t)); wr(P('r3'), b'old'); tr(w + " rename over a file", lambda: os.rename(P('r1'), P('r3'))); chk(os.path.islink(P('r3')), w + " replaced"); wr(P('r4'), b'new'); tr(w + " file over it", lambda: os.rename(P('r4'), P('r3'))); chk(not os.path.islink(P('r3')) and rd(P('r3')) == b'new', w + " file over it: wrong"); chk(os.path.isdir(P('d/sub')) and rd(P('d/f')) == b'file', w + " target 2"); os.unlink(P('r3'))
# replacing a link with something else and the kernel noticing
for a, b in (('d/f', 'x'), ('x', 'd'), ('d', 'missing'), ('missing', 'd/f')):
    mk('sw', a); tr("sw %s" % a, lambda: os.readlink(P('sw')), a); os.unlink(P('sw')); mk('sw', b); tr("sw %s -> %s" % (a, b), lambda: os.readlink(P('sw')), b); os.unlink(P('sw')); wr(P('sw'), b'f'); chk(ftype(P('sw')) == stat.S_IFREG, "link replaced with a file"); os.unlink(P('sw')); os.mkdir(P('sw')); chk(ftype(P('sw')) == stat.S_IFDIR, "link replaced with a dir"); os.rmdir(P('sw'))
# open files and links
fd = tr("open link", lambda: os.open(P('rel_f'), os.O_RDWR))
if fd is not None:
    os.unlink(P('rel_f')); tr("write after removing the link", lambda: os.write(fd, b'FILE')); tr("close", lambda: os.close(fd)); tr("read", lambda: rd(P('d/f')), b'FILE'); os.symlink('d/f', P('rel_f')); tr("read new link", lambda: rd(P('rel_f')), b'FILE')
# tools
tr("rm -rf of a link to a dir", lambda: sh("ln -s d rr && rm -rf rr && test -f d/f && echo ok")[1], 'ok')
r = sh("rm -rf ../plink_cp; cp -a --no-preserve=ownership . ../plink_cp && diff -r --no-dereference . ../plink_cp && echo same"); chk(r[1] == 'same', "cp -a: %s" % (str(r)[:300],)); sh("rm -rf ../plink_cp")
r = sh("tar cf - . | (rm -rf ../plink_tar; mkdir ../plink_tar; cd ../plink_tar; tar xf -) && diff -r --no-dereference . ../plink_tar && echo same"); chk(r[1] == 'same', "tar: %s" % (str(r)[:300],)); sh("rm -rf ../plink_tar")
tr("rm -rf", lambda: shutil.rmtree(top)); chk(not os.path.lexists(top), "everything's gone")
shutil.rmtree(top, ignore_errors=True)
print("RESULT: %s (%d wrong of %d)" % ("FAIL" if bad else "PASS", bad, n))
