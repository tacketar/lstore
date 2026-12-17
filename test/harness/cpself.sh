#!/bin/bash
#** Copies a file onto itself with lio_cp: by the same name, through a hard link, through a symlink, and to another
#** name as a control.  The file has to survive.  The same for local files with --local, through a hard link and a
#** symlink.  Then through a private FUSE mount both ways, with the path translation
#** off so lio_cp sees a local file.  Then copies that fail part way: only a destination the copy made is removed.  An
#** existing one is kept, like cp.  The local reads fail with strace and the local writes with a file size limit.
#** Last, recursive copies where a directory can't be made, which have to fail even when it's empty.
#** usage: cpself.sh [normal|encrypted]      Default: normal
. "$(dirname "$0")/env.sh"

D=@:$(ht_area "${1:-normal}")/cpself_$HT_TAG; L=$HT_WORK/cpself; mkdir -p "$L"
for sz in 5000 3000000; do
    head -c $sz /dev/urandom > "$L/src"
    for how in name hardlink symlink "other name"; do
        ht_lio lio_rm "$D.a" "$D.b" > /dev/null 2>&1; ht_lio lio_cp "$L/src" "$D.a" > /dev/null 2>&1; d=$D.b
        case "$how" in
            name) d=$D.a;;
            hardlink) ht_lio lio_ln "$D.a" "$D.b" > /dev/null 2>&1;;
            symlink) ht_lio lio_ln -s "$D.a" "$D.b" > /dev/null 2>&1;;
        esac
        m=$(timeout 60 "$HT_LIO_BIN/lio_cp" -c "$HT_CFG" -log "$HT_OUT/lio_tools.log" "$D.a" "$d" 2>&1 | grep -aE "ERROR|Sanitizer" | cut -c1-70 | head -1)
        rm -f "$L/out" "$L/out2"; ht_lio lio_cp "$D.a" "$L/out" > /dev/null 2>&1; ht_lio lio_cp "$d" "$L/out2" > /dev/null 2>&1
        cmp -s "$L/src" "$L/out" && cmp -s "$L/src" "$L/out2" && r=ok || r="DESTROYED ($(stat -c %s "$L/out" 2>/dev/null || echo 0) bytes left)"
        echo "lio_cp $sz bytes onto itself by $how: $r   [$m]"
    done
done

#** Local to local with --local.  The hard link has another name and no link to follow
head -c 100000 /dev/urandom > "$L/src"; cp "$L/src" "$L/keep"
for how in hardlink symlink; do
    rm -f "$L/other"; if [ "$how" == "hardlink" ]; then ln "$L/src" "$L/other"; else ln -s "$L/src" "$L/other"; fi
    m=$(timeout 60 "$HT_LIO_BIN/lio_cp" -c "$HT_CFG" -log "$HT_OUT/lio_tools.log" --local "$L/src" "$L/other" 2>&1 | grep -aE "ERROR:|Sanitizer" | cut -c1-70 | head -1)
    cmp -s "$L/keep" "$L/src" && r=ok || r="DESTROYED ($(stat -c %s "$L/src" 2>/dev/null || echo 0) bytes left)"
    echo "lio_cp --local of a local file onto itself by $how: $r   [$m]"
    cp "$L/keep" "$L/src"
done
rm -f "$L/other" "$L/keep"

#** Through FUSE.  The other name is the control.  Each case uses new names since the mount caches what it's seen and
#** the files are made without it.  The last one has the mount cache that the name isn't there before it's made, so
#** lio_cp doesn't see the destination until making it fails.
M=$(ht_mnt cpself); P=${D#@:}; made=()
if "$(dirname "$0")/fuse.sh" start low cpself > "$L/fuse.out" 2>&1 < /dev/null; then
    k=0
    for sz in 5000 3000000; do
        head -c $sz /dev/urandom > "$L/src"
        for how in "to the mount" "from the mount" "from the mount to another name" "to the mount after it cached that the name wasn't there"; do
            k=$((k+1)); a=$D.f$k; b=$D.g$k; made+=("$a" "$b")
            [ "$how" == "to the mount after it cached that the name wasn't there" ] && stat "$M$P.f$k" > /dev/null 2>&1
            ht_lio lio_cp "$L/src" "$a" > /dev/null 2>&1
            case "$how" in
                "from the mount") s=$M$P.f$k; d=$a;;
                "from the mount to another name") s=$M$P.f$k; d=$b;;
                *) s=$a; d=$M$P.f$k;;
            esac
            m=$(timeout 60 "$HT_LIO_BIN/lio_cp" -c "$HT_CFG" -log "$HT_OUT/lio_tools.log" -no-auto-lfs "$s" "$d" 2>&1 | grep -aE "ERROR:|Sanitizer" | cut -c1-70 | head -1)
            rm -f "$L/out" "$L/out2"; ht_lio lio_cp "$a" "$L/out" > /dev/null 2>&1
            cmp -s "$L/src" "$L/out" && r=ok || r="DESTROYED ($(stat -c %s "$L/out" 2>/dev/null || echo 0) bytes left)"
            if [ "$how" == "from the mount to another name" ]; then ht_lio lio_cp "$b" "$L/out2" > /dev/null 2>&1; cmp -s "$L/src" "$L/out2" || r="NOT COPIED"; fi
            echo "lio_cp $sz bytes onto itself through FUSE, $how: $r   [$m]"
        done
    done
    "$(dirname "$0")/fuse.sh" stop cpself > "$L/fuse.out" 2>&1 < /dev/null; grep -a 'Sanitizer' "$L/fuse.out" | head -3
    for f in "${made[@]}"; do ht_lio lio_rm "$f" > /dev/null 2>&1; done
else
    echo "lio_cp onto itself through FUSE: SKIPPED, the mount failed: $(tail -1 "$L/fuse.out")"
fi

#** Copies that fail part way
head -c 3000000 /dev/urandom > "$L/src"; S=$(readlink -f "$L/src")
fail_read() { timeout 120 strace -f -qq -o /dev/null -P "$S" -e trace=read -e inject=read:error=EIO:when=2+ "$HT_LIO_BIN/lio_cp" -c "$HT_CFG" -log "$HT_OUT/lio_tools.log" -b 512k "$S" "$1" > /dev/null 2>&1 < /dev/null; }
fail_write() { (trap '' XFSZ; ulimit -f 1000; exec "$HT_LIO_BIN/lio_cp" -c "$HT_CFG" -log "$HT_OUT/lio_tools.log" "$D.a" "$1" > /dev/null 2>&1 < /dev/null); }
there() { if [ "${1:0:1}" == "@" ]; then [ "$(ht_lio lio_ls "$1" 2>/dev/null | tail -n +3 | wc -l)" -gt 0 ]; else [ -e "$1" ]; fi; }
failed() {   #** failed how dest made|kept
    if [ "${2:0:1}" == "@" ]; then
        if [ "$3" == "made" ]; then ht_lio lio_rm "$2" > /dev/null 2>&1; else ht_lio lio_cp "$L/src" "$2" > /dev/null 2>&1; fi
    else
        if [ "$3" == "made" ]; then rm -f "$2"; else echo old > "$2"; fi
    fi
    "fail_$1" "$2"; e=$?
    if [ $e -eq 0 ]; then r="WRONG, it didn't fail"
    elif [ "$3" == "made" ]; then there "$2" && r="WRONG, it's still there" || r="ok, removed"
    else there "$2" && r="ok, kept" || r="WRONG, it was removed"; fi
    echo "lio_cp failing part way into $( [ "$3" == "made" ] && echo a new || echo an existing ) $( [ "${2:0:1}" == "@" ] && echo LStore || echo local ) file: $r   [exit=$e]"
}
if command -v strace > /dev/null; then
    failed read "$D.b" made; failed read "$D.b" kept
else
    echo "lio_cp failing part way into an LStore file: SKIPPED, no strace"
fi
ht_lio lio_rm "$D.a" > /dev/null 2>&1; ht_lio lio_cp "$L/src" "$D.a" > /dev/null 2>&1
failed write "$L/new" made; failed write "$L/new" kept

#** Recursive copies where a directory can't be made.  An empty one has no files to fail, so it has to be an error by
#** itself, like cp.  The control has to work and make the empty directory.
cpr() { timeout 120 "$HT_LIO_BIN/lio_cp" -c "$HT_CFG" -log "$HT_OUT/lio_tools.log" -rd 10 "$@" > "$L/cpr.out" 2>&1 < /dev/null; }
dirfail() {  #** dirfail what src dest
    local what=$1; shift; cpr "$@"; e=$?
    if [ $e -eq 0 ]; then r="WRONG, it didn't fail"; elif grep -aq "Failed creating the directory" "$L/cpr.out"; then r=ok; else r="WRONG, no message"; fi
    echo "lio_cp -rd with $what: $r   [exit=$e]"
}
rm -rf "${L:?}/tree"; mkdir -p "$L/tree/empty"; echo one > "$L/tree/f1"
ht_lio lio_rm -rd 5 "$D.dir" "$D.dir2" > /dev/null 2>&1; ht_lio lio_mkdir "$D.dir" "$D.dir2" > /dev/null 2>&1
ht_lio lio_cp -rd 10 "$L/tree/*" "$D.dir" > /dev/null 2>&1; ht_lio lio_mkdir "$D.dir/empty" > /dev/null 2>&1
rm -rf "${L:?}/dirs"; mkdir -p "$L/dirs/a" "$L/dirs/ro"; echo x > "$L/dirs/a/empty"
dirfail "a local file where its empty directory goes" "$D.dir/*" "$L/dirs/a"
echo x > "$L/x"; ht_lio lio_cp "$L/x" "$D.dir2/empty" > /dev/null 2>&1
dirfail "an LStore file where its empty directory goes" "$L/tree/*" "$D.dir2"
chmod 555 "$L/dirs/ro"
if [ -w "$L/dirs/ro" ]; then echo "lio_cp -rd into a read only directory: SKIPPED, it's still writable"; else dirfail "a new destination in a read only directory" "$D.dir/empty" "$L/dirs/ro/new"; fi
chmod 755 "$L/dirs/ro"
cpr "$D.dir" "$L/dirs/new"; e=$?
[ $e -eq 0 ] && [ -d "$L/dirs/new/empty" ] && [ -f "$L/dirs/new/f1" ] && r=ok || r="WRONG, $(grep -av '^copy' "$L/cpr.out" | head -1)"
echo "lio_cp -rd of a tree with an empty directory, the control: $r   [exit=$e]"

ht_lio lio_rm "$D.a" "$D.b" > /dev/null 2>&1; ht_lio lio_rm -rd 5 "$D.dir" "$D.dir2" > /dev/null 2>&1; rm -rf "${L:?}"
