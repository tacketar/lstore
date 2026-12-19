//** Checks the path ACL code in src/lio/path_acl.c and src/lio/osaz/path_acl.c with no server: which rule a path gets,
//** parsing, printing, the attributes that override the ACLs, the read only exnode filter, and reloading the rules while
//** they're in use.  liblio doesn't export all of it, so both files are included here, and build.sh links libacl.  The
//** config comes from a string instead of a file, through the lio_fetch_config() and lio_lookup_service() below.
//** usage: pacl_test [case]    With no case it runs each of them in its own process, so a crash only fails that one
#include <dlfcn.h>
#include <pthread.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <apr_time.h>
static apr_time_t clock_off = 0;    //** Moves the clock the path ACL code sees
static apr_time_t test_time_now(void) { return(apr_time_now() + clock_off); }
#define apr_time_now() test_time_now()
#include "path_acl.c"
#undef _log_module_index    //** Both files set it
#include "osaz/path_acl.c"

static int nchk = 0, nwrong = 0;
static void check(int ok, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static void check(int ok, const char *fmt, ...)
{
    va_list ap;
    nchk++; if (ok) return;
    nwrong++; if (nwrong > 5) return;
    printf("  WRONG  "); va_start(ap, fmt); vprintf(fmt, ap); va_end(ap); printf("\n");
}

//** What osaz_path_acl_create() and the check thread use.  cfg_new says there's a new config to load
static const char *cfg_text = NULL; static int cfg_new = 0, n_fetch = 0;
tbx_inip_file_t *lio_fetch_config(gop_mq_context_t *mqc, lio_creds_t *creds, const char *name, char **obj_name, time_t *ts)
{
    __atomic_add_fetch(&n_fetch, 1, __ATOMIC_SEQ_CST);
    if ((__atomic_exchange_n(&cfg_new, 0, __ATOMIC_SEQ_CST) == 0) && (*ts != 0)) return(NULL);  //** 0 always loads it
    *ts = 1;
    return(tbx_inip_string_read(cfg_text, 1));
}
void *lio_lookup_service(lio_service_manager_t *sm, char *section, char *name) { return((void *)&cfg_new); }

//** Fails the name lookups like a name service that's down
static int nss_fail = 0;
int getpwnam_r(const char *name, struct passwd *pwd, char *buf, size_t n, struct passwd **result)
{
    static int (*real)(const char *, struct passwd *, char *, size_t, struct passwd **);
    if (!real) real = dlsym(RTLD_NEXT, "getpwnam_r");
    if (__atomic_load_n(&nss_fail, __ATOMIC_SEQ_CST)) { *result = NULL; return(EIO); }
    return(real(name, pwd, buf, n, result));
}

static char tmp[256];    //** Prefix for the temp files the POSIX ACLs are made with
static path_acl_context_t *load(const char *text, int acls)
{
    tbx_inip_file_t *fd = tbx_inip_string_read(text, 1);
    path_acl_context_t *pa = pacl_create(fd, (acls) ? tmp : NULL, 0);
    tbx_inip_destroy(fd);
    return(pa);
}

static lio_os_authz_t *az_create(const char *text, int interval)
{
    char ini[1024]; tbx_inip_file_t *fd; lio_os_authz_t *az;
    snprintf(ini, sizeof(ini), "[az]\nfile=x\nlfs_temp=%s\nacl_namespace=user.ns\ncheck_interval=%d\n", tmp, interval);
    fd = tbx_inip_string_read(ini, 1);
    cfg_text = text; cfg_new = 1;
    az = osaz_path_acl_create(NULL, fd, "az", NULL);
    tbx_inip_destroy(fd);
    return(az);
}

static void fill(lio_os_authz_local_t *ug, int uid) { memset(ug, 0, sizeof(*ug)); ug->valid_guids = 1; ug->uid = uid; ug->n_gid = 1; ug->gid[0] = uid; }
static int can(lio_os_authz_t *az, int uid, const char *path, int mode)
{
    lio_os_authz_local_t ug; int acl, ok;
    fill(&ug, uid);
    if (osaz_ug_hint_get(az, NULL, &ug) != 0) osaz_ug_hint_set(az, NULL, &ug);
    ok = osaz_pacl_can_access(az, NULL, &ug, path, mode, &acl);
    osaz_ug_hint_release(az, NULL, &ug);
    return(ok);
}

#define DEF "[path_acl_default]\naccount=t\n\n"
#define RULE(p) "[path_acl]\nprefix=" p "\naccount=t\n"

//** The rule is the longest prefix that's the path or a directory above it.  Names that differ by a character that sorts
//** before a / are the hard ones.  The answer can't depend on the hint, which is the rule the last lookup used
static void t_lookup()
{
    const char *name[] = { "a", "a-b", "a.b", "a b", "b", "ab", "a!", "a~" };
    char pre[40][128], path[160], text[8192], *want; int n, i, j, k, l, iter, seed, exact, def; path_acl_context_t *pa; path_acl_t *acl;
    srandom(7);
    for (iter=0; iter<300; iter++) {
        n = 1 + random() % 12; j = sprintf(text, DEF);
        for (i=0; i<n; i++) {
            for (k=1+random()%3, l=0; k>0; k--) l += sprintf(pre[i]+l, "/%s", name[random() % 8]);
            for (k=0; k<i; k++) if (strcmp(pre[k], pre[i]) == 0) break;
            if (k < i) { i--; n--; continue; }
            j += sprintf(text+j, "[path_acl]\nprefix=%s\naccount=t\n", pre[i]);
        }
        pa = load(text, 0);
        check(pa != NULL, "config %d didn't load", iter);
        if (!pa) continue;
        for (i=0; i<60; i++) {
            for (k=random()%5, l=sprintf(path, (k) ? "" : "/"); k>0; k--) l += sprintf(path+l, "/%s", name[random() % 8]);
            want = NULL;
            for (k=0; k<n; k++) {
                l = strlen(pre[k]);
                if ((strncmp(pre[k], path, l) == 0) && ((path[l] == '/') || (path[l] == '\0')) && ((!want) || (l > (int)strlen(want)))) want = pre[k];
            }
            for (seed=-2; seed<=n; seed++) {
                k = seed; acl = pacl_search(pa, path, &exact, &def, &k);
                check((acl) && (strcmp(acl->prefix, (want) ? want : "DEFAULT") == 0), "config %d path=%s hint=%d got %s not %s", iter, path, seed, (acl) ? acl->prefix : "nothing", (want) ? want : "DEFAULT");
            }
        }
        pacl_destroy(pa);
    }
}

static void t_defonly()    //** Just the default
{
    path_acl_context_t *pa = load("[path_acl_default]\naccount=t\nother=r\n", 1); int acl;
    check(pacl_can_access_account(pa, "/x", "u", PACL_MODE_READ, &acl) == 2, "can't read with other=r in the default");
    check(pacl_can_access_account(pa, "/x", "u", PACL_MODE_WRITE, &acl) != 2, "can write with other=r in the default");
    check(pacl_can_access_account(pa, "/x", "t", PACL_MODE_WRITE, &acl) == 2, "the default's account can't write");
    pacl_destroy(pa);
}

static void t_bad()    //** Files that have to be refused
{
    const char *bad[] = { RULE("/a"), DEF "[path_acl]\nprefix=/a\naccount=t\nother=none\n", DEF "[path_acl]\nprefix=/a\naccount=t\nother=R\n",
        DEF "[path_acl]\nprefix=/a\nuid=5\n", DEF "[path_acl]\naccount=t\nuid=5\ngid=6\n", DEF RULE("/a") "other=r\n" RULE("/a/b") "other=rw\n",
        "[path_acl_mapping]\naccount=t\ngid=5\n" };
    int i; path_acl_context_t *pa;
    for (i=0; i<(int)(sizeof(bad)/sizeof(bad[0])); i++) {
        pa = load(bad[i], 0); check(pa == NULL, "bad config %d loaded", i);
        pacl_destroy(pa);
    }
}

static void t_many()    //** Lots of IDs in a section, and from the accounts' mappings
{
    static char text[65536]; int i, j, n = 0, acl; path_acl_context_t *pa; lio_os_authz_local_t ug;
    n += sprintf(text+n, DEF "[path_acl]\nprefix=/a\n");
    for (i=0; i<4; i++) n += sprintf(text+n, "account=t%d\n", i);
    for (i=0; i<300; i++) n += sprintf(text+n, "uid=%d\ngid=%d\n", 100000+i, 200000+i);
    for (j=0; j<4; j++) {
        n += sprintf(text+n, "[path_acl_mapping]\naccount=t%d\n", j);
        for (i=0; i<150; i++) n += sprintf(text+n, "gid=%d\n", 300000+1000*j+i);
    }
    pa = load(text, 0); check(pa != NULL, "didn't load"); if (!pa) return;
    int id[][3] = { {100299, 1, 2}, {100300, 1, 0}, {1, 200299, 2}, {1, 200300, 0}, {1, 303149, 2}, {1, 303150, 0} };
    for (i=0; i<6; i++) {
        fill(&ug, id[i][0]); ug.gid[0] = id[i][1]; pacl_ug_hint_set(pa, &ug);
        j = pacl_can_access_hint(pa, "/a/f", PACL_MODE_WRITE, &ug, &acl); pacl_ug_hint_release(pa, &ug);
        check(j == id[i][2], "uid=%d gid=%d access=%d not %d", id[i][0], id[i][1], j, id[i][2]);
    }
    pacl_destroy(pa);
}

static void t_slash()    //** A prefix ending in a / is the same without it.  "/" is just the root directory
{
    path_acl_context_t *pa = load(DEF RULE("/a/") RULE("/b//") RULE("/"), 0); int e, d, i;
    const char *q[][2] = { {"/a/x", "/a"}, {"/a", "/a"}, {"/b/x", "/b"}, {"/", "/"}, {"/c", "DEFAULT"} };
    for (i=0; i<5; i++) check(strcmp(pacl_search(pa, q[i][0], &e, &d, NULL)->prefix, q[i][1]) == 0, "%s got %s not %s", q[i][0], pacl_search(pa, q[i][0], &e, &d, NULL)->prefix, q[i][1]);
    pacl_destroy(pa);
}

static char *printed(path_acl_context_t *pa)
{
    char *b = NULL; size_t n; FILE *fd = open_memstream(&b, &n);
    pacl_print_running_config(pa, fd); fclose(fd);
    return(b);
}
static void unmark(char *s)    //** Removes what says a gid came from a mapping
{
    const char *m = "# - from account mapping"; char *p;
    while ((p = strstr(s, m)) != NULL) memmove(p, p+strlen(m), strlen(p+strlen(m))+1);
}
static void t_print()    //** What's printed has to load and print the same.  Then IDs without names in the tree
{
    const char *cfg = "[path_acl_default]\naccount=t\nother=r\nperms_override=1\nuid=12345678\nlfs_uid=12345678\nlfs_gid=12345678\n\n"
        "[path_acl]\nprefix=/a\naccount(r)=u\naccount=t\nlfs_account=t\nuid(r)=0\ngid=0\ngid(r)=12345679\nother=rw\nnoposix_override=1\n[path_acl_mapping]\naccount=t\ngid=12345680\n";
    path_acl_context_t *pa = load(cfg, 1), *pb; char *a, *b, *x, *y; FILE *fd;
    a = printed(pa);
    check(strstr(a, "uid(rw) = 12345678") != NULL, "the default's uid wasn't printed");
    check(strstr(a, "gid(r) = 12345679 \n") != NULL, "the gid(r) from the section is missing or marked as from the mapping");
    check(strstr(a, "gid(rw) = 12345680 # - from account mapping") != NULL, "the mapping's gid is missing or isn't marked");
    pb = load(a, 1); check(pb != NULL, "the printed config didn't load");
    if (pb) {
        b = printed(pb); pacl_destroy(pb); pb = load(b, 1); free(b); b = printed(pb);  //** Loading reverses the accounts, so do it twice
        x = strstr(a, "[path_acl_default]"); y = strstr(b, "[path_acl_default]");
        unmark(x); unmark(y);   //** The mapping's GIDs are in the section now
        check(strcmp(x, y) == 0, "it printed differently after loading what was printed");
        free(b); pacl_destroy(pb);
    }
    free(a);
    fd = fopen("/dev/null", "w"); check(pacl_print_tree(pa, NULL, fd) == 0, "the tree didn't print"); fclose(fd);
    pacl_destroy(pa);
}

static void t_override()    //** The attributes that replace the owner, mode and ACLs.  /a's flags, then the default's
{
    const char *cfg = "[path_acl_default]\naccount=t\nnfs4_override=1\n[path_acl]\nprefix=/a\naccount=t\nlfs_uid=77\nperms_override=1\nposix_override=1\n";
    lio_os_authz_t *az = az_create(cfg, 600); char *attr[8], *val[8], buf[4096]; int size[8], n, i, r, posix = -1; uid_t uid; gid_t gid; mode_t mode;
    n = 0; osaz_ns_acl_add(az, 0, &n, NULL); check(n == 3, "%d attributes, not 3", n); if (n != 3) return;
    n += 2; osaz_ns_acl_add(az, 2, &n, attr);
    for (i=2; i<5; i++) {
        val[i] = (strcmp(attr[i], "user.ns.perms") == 0) ? "5:6:o100750" : ((strcmp(attr[i], "user.ns.posix_acl_access") == 0) ? "POSIX" : "NFS4");
        size[i] = strlen(val[i]); if (val[i][0] == 'P') posix = i;
    }
    check((osaz_perms_attr(az, "/a/f")) && (strcmp(osaz_perms_attr(az, "/a/f"), "user.ns.perms") == 0), "perms_attr is wrong");
    check(osaz_perms_attr(az, "/b") == NULL, "perms_attr for a path without the override");
    memset(buf, 0, sizeof(buf)); mode = S_IFREG;
    r = osaz_get_acl(az, NULL, val, size, "/a/f", OS_OBJECT_FILE_FLAG, buf, sizeof(buf), &uid, &gid, &mode, 0, NULL);
    check((r == 5) && (strcmp(buf, "POSIX") == 0), "the POSIX ACL is \"%s\" n=%d", buf, r);
    check((uid == 5) && (gid == 6) && (mode == 0100750), "perms are %u:%u:%o", uid, gid, mode);
    memset(buf, 0, sizeof(buf)); r = osaz_get_acl(az, NULL, val, size, "/b", OS_OBJECT_FILE_FLAG, buf, sizeof(buf), &uid, &gid, &mode, 1, NULL);
    check(posix >= 0, "no POSIX attribute");
    size[posix] = -1; memset(buf, 0, sizeof(buf));   //** Without the attribute it's the path ACL's
    r = osaz_get_acl(az, NULL, val, size, "/a/f", OS_OBJECT_FILE_FLAG, buf, sizeof(buf), &uid, &gid, &mode, 0, NULL);
    check((r > 5) && (strcmp(buf, "POSIX") != 0), "the POSIX ACL without the attribute n=%d", r);
    //** Perms that aren't valid are ignored
    const char *bad[] = { "junk", "5:6", "", "5:6:750", "99999999999999999999999999999999999999999999999999999999999999999999999999999999:x" };
    for (i=0; i<5; i++) {
        uid = gid = 1234; mode = S_IFREG;
        r = osaz_perms_decode(az, "/a/f", OS_OBJECT_FILE_FLAG, (char *)bad[i], strlen(bad[i]), &uid, &gid, &mode);
        check((r == 0) && (uid == 77) && (gid == getgid()) && (S_ISREG(mode)), "perms \"%s\" gave rc=%d %u:%u:%o", bad[i], r, uid, gid, mode);
    }
    osaz_destroy(az);
}

static void t_filter()    //** The write and manage caps' lines are dropped, with or without a newline on the last one
{
    const char *q[][2] = { {"[a]\nread_cap=r\nwrite_cap=w", "[a]\nread_cap=r\n"}, {"[a]\nread_cap=r\nmanage_cap=w\n", "[a]\nread_cap=r\n"},
        {"write_cap=1\nmanage_cap=2\nread_cap=3\nx=y", "read_cap=3\nx=y"}, {"manage_cap=1", ""}, {"_cap", "_cap"}, {"rite_cap\nanage_cap\n", "rite_cap\nanage_cap\n"}, {"\n\nwrite_cap=\n\n", "\n\n\n"}, {"x", "x"} };
    int i, n, len; char *in; void *out;
    for (i=0; i<(int)(sizeof(q)/sizeof(q[0])); i++) {
        n = strlen(q[i][0]); in = malloc(n); memcpy(in, q[i][0], n);   //** No NULL at the end
        osaz_pacl_exnode_ro_filter(NULL, "system.exnode", OS_MODE_READ_IMMEDIATE, in, n, &out, &len);
        check((len == (int)strlen(q[i][1])) && (memcmp(out, q[i][1], len+1) == 0), "filter %d gave %d bytes", i, len);
        tbx_free(out); free(in);
    }
    osaz_pacl_exnode_ro_filter(NULL, "system.exnode", OS_MODE_READ_IMMEDIATE, "", 0, &out, &len); check((len == 0) && (out == NULL), "filter of nothing");
}

static int ran(const char *out, const char *want)    //** Compares what the stand in program was given
{
    char b[1000]; int n; FILE *fd = fopen(out, "r"); if (!fd) return(0); n = fread(b, 1, sizeof(b)-1, fd); b[n] = 0; fclose(fd); unlink(out);
    if (strcmp(b, want)) printf("  got  %s\n  want %s\n", b, want);
    return(strcmp(b, want) == 0);
}

static void t_cmd()    //** An NFSv4 command that fails has to be an error, also one that's too long to run.  The arguments aren't seen by a shell
{
    static char big[200*1024]; char dir[300], prog[400], out[400], bad[400], text[2400], want[3000], *old; FILE *fd;
    _nfs4_setfacl = "/bin/false"; errno = 0; check(_set_nfs4_acl("/no_such", "a") != 0, "a failed command returned 0");
    _nfs4_setfacl = "/bin/true"; check(_set_nfs4_acl("/no_such", "a") == 0, "a command that worked returned an error");
    memset(big, 'a', sizeof(big)-1); check(_set_nfs4_acl("/no_such", big) != 0, "a command that's too long returned 0");
    big[20000] = 0; check(_set_nfs4_acl("/no_such", big) == 0, "a long command that fits returned an error");
    _nfs4_setfacl = "/no_such_program"; check(_set_nfs4_acl("/no_such", "a") == ENOENT, "a missing program didn't return ENOENT");

    snprintf(dir, sizeof(dir), "%s_cmd", tmp); mkdir(dir, 0700); snprintf(prog, sizeof(prog), "%s/min_fuse", dir); snprintf(out, sizeof(out), "%s/out", dir); snprintf(bad, sizeof(bad), "%s/bad", dir);
    fd = fopen(prog, "w"); fprintf(fd, "#!/bin/sh\nprintf '%%s|' \"$@\" \"$MIN_IGNORE_XATTR_REPLACE\" \"${HOME:+home}\" \"$MIN_LOG\" > %s\n", out); fclose(fd); chmod(prog, 0700);
    _nfs4_setfacl = prog; unsetenv("MIN_IGNORE_XATTR_REPLACE"); unsetenv("MIN_LOG"); setenv("HOME", "/", 1);
    snprintf(text, sizeof(text), "A::user(1)@dom:r;touch %s;$(touch %s)`touch %s`'\" * a&b|c>%s", bad, bad, bad, bad);
    snprintf(want, sizeof(want), "-s|%s|/a file||home||", text); check(_set_nfs4_acl("/a file", text) == 0, "the stand in failed"); check(ran(out, want), "it didn't get the text as is"); check(access(bad, F_OK) != 0, "part of the text was run"); unlink(bad);
    old = getenv("LIO_NFS4_PATH"); if (old) old = strdup(old); setenv("LIO_NFS4_PATH", dir, 1);
    snprintf(text, sizeof(text), "/a dir;touch %s", bad); snprintf(want, sizeof(want), "-o|fsname=min|%s|1|home|/dev/null|", text);
    check(_mount_nfs4(text) == 0, "the mount stand in failed"); check(ran(out, want), "the mount didn't get its arguments and setting"); check(access(bad, F_OK) != 0, "part of the mount's path was run"); unlink(bad);
    setenv("MIN_LOG", "/mine", 1); check(_mount_nfs4("/d") == 0, "the mount stand in failed"); check(ran(out, "-o|fsname=min|/d|1|home|/mine|"), "MIN_LOG was changed"); unsetenv("MIN_LOG");
    if (old) { setenv("LIO_NFS4_PATH", old, 1); free(old); } else { unsetenv("LIO_NFS4_PATH"); }
    _nfs4_setfacl = NULL; unlink(prog); rmdir(dir);
}

static void held(int n)    //** The rules are freed with n hints in use
{
    path_acl_context_t *pa = load(DEF RULE("/a") "uid=1000\n", 0), *pb; lio_os_authz_local_t ug[3]; int i, acl;
    for (i=0; i<n; i++) { fill(&ug[i], 1000+i); pacl_ug_hint_set(pa, &ug[i]); pacl_can_access_hint(pa, "/a/f", PACL_MODE_READ, &ug[i], &acl); }
    pb = load(DEF RULE("/a") "uid=1001\n", 0); pacl_destroy(pa);
    for (i=0; i<n; i++) check(pacl_can_access_hint(pb, "/a/f", PACL_MODE_READ, &ug[i], &acl) == ((i == 1) ? 2 : 0), "uid %d's access isn't from the new rules", 1000+i);
    for (i=0; i<n; i++) pacl_ug_hint_release(pb, &ug[i]);
    pacl_destroy(pb);
}
static void t_held1() { held(1); }
static void t_held3() { held(3); }

static lio_os_authz_t *race_az; static int race_done = 0, race_bad = 0;
static void *race_thread(void *arg)
{
    char buf[4096]; uid_t uid; gid_t gid; mode_t mode; int id = *(int *)arg, n = 0;
    while (!__atomic_load_n(&race_done, __ATOMIC_SEQ_CST)) {
        mode = S_IFREG; uid = gid = 0;
        if (osaz_get_acl(race_az, NULL, NULL, NULL, "/a/f", OS_OBJECT_FILE_FLAG, buf, sizeof(buf), &uid, &gid, &mode, 0, NULL) <= 0) __atomic_add_fetch(&race_bad, 1, __ATOMIC_SEQ_CST);
        if ((uid != 77) || (osaz_perms_attr(race_az, "/a/f") == NULL)) __atomic_add_fetch(&race_bad, 1, __ATOMIC_SEQ_CST);
        uid = 0; osaz_perms_decode(race_az, "/a/f", OS_OBJECT_FILE_FLAG, NULL, 0, &uid, &gid, &mode);
        if ((uid != 77) || (can(race_az, 1000+id, "/a/f", OS_MODE_READ_IMMEDIATE) != 2)) __atomic_add_fetch(&race_bad, 1, __ATOMIC_SEQ_CST);
        if (++n % 50 == 0) usleep(100);
    }
    return(NULL);
}
static void t_race()    //** Everything that uses the rules while they're reloaded
{
    pthread_t th[6]; int id[6], i; const char *cfg = DEF RULE("/a") "lfs_uid=77\nother=r\nperms_override=1\n" RULE("/a-b");
    race_az = az_create(cfg, 600);
    for (i=0; i<6; i++) { id[i] = i / 2; pthread_create(&th[i], NULL, race_thread, &id[i]); }
    for (i=0; i<200; i++) { __atomic_store_n(&cfg_new, 1, __ATOMIC_SEQ_CST); _pacl_load(race_az); }
    __atomic_store_n(&race_done, 1, __ATOMIC_SEQ_CST);
    for (i=0; i<6; i++) pthread_join(th[i], NULL);
    check(race_bad == 0, "%d calls got the wrong answer during the reloads", race_bad);
    osaz_destroy(race_az);
}

static void poke(lio_os_authz_t *az, const char *text)    //** Has the check thread load this, and waits for it to finish
{
    osaz_pacl_t *p = az->priv; int i, n = __atomic_load_n(&n_fetch, __ATOMIC_SEQ_CST);
    cfg_text = text; __atomic_store_n(&cfg_new, 1, __ATOMIC_SEQ_CST);
    for (i=0; (i<5000) && (__atomic_load_n(&n_fetch, __ATOMIC_SEQ_CST) < n+2); i++) {  //** The 2nd check starts after the load's done
        apr_thread_mutex_lock(p->lock); apr_thread_cond_broadcast(p->cond); apr_thread_mutex_unlock(p->lock); usleep(2000);
    }
    check(i < 5000, "the check thread didn't load the config");
}
static void t_reload()    //** The check thread switches to new rules, and keeps the ones it has if the file's bad
{
    lio_os_authz_t *az = az_create(DEF RULE("/a") "uid=1000\n", 600); lio_os_authz_t *a2;
    check((can(az, 1000, "/a/f", OS_MODE_WRITE_IMMEDIATE) == 2) && (can(az, 1001, "/a/f", OS_MODE_WRITE_IMMEDIATE) == 0), "the 1st rules are wrong");
    poke(az, DEF RULE("/a") "uid=1001\nperms_override=1\n");
    check((can(az, 1000, "/a/f", OS_MODE_WRITE_IMMEDIATE) == 0) && (can(az, 1001, "/a/f", OS_MODE_WRITE_IMMEDIATE) == 2), "the new rules aren't used");
    check(osaz_perms_attr(az, "/a/f") == NULL, "an override added by a reload is used without its attribute");
    poke(az, RULE("/a") "uid=1000\n");
    check((can(az, 1000, "/a/f", OS_MODE_WRITE_IMMEDIATE) == 0) && (can(az, 1001, "/a/f", OS_MODE_WRITE_IMMEDIATE) == 2), "a file that isn't valid replaced the rules");
    osaz_destroy(az);
    a2 = az_create(RULE("/a") "uid=1000\n", 600);   //** Nothing's allowed until there's a good one
    check(can(a2, 1000, "/a/f", OS_MODE_READ_IMMEDIATE) == 0, "access without any rules");
    poke(a2, DEF RULE("/a") "uid=1000\n"); check(can(a2, 1000, "/a/f", OS_MODE_READ_IMMEDIATE) == 2, "the file was fixed but isn't used");
    osaz_destroy(a2);
}

static void t_ids()    //** IDs have to be numbers, or they'd be root's.  A prefix can only have 1 section
{
    const char *bad[] = { "bob", "", "1x", "5 6", "-1", "4294967295", "99999999999999999999", "1k" }, *key[] = { "uid", "uid(r)", "gid", "gid(r)", "lfs_uid", "lfs_gid" };
    char text[1024]; int i, j; path_acl_context_t *pa;
    for (i=0; i<8; i++) {
        for (j=0; j<6; j++) { sprintf(text, DEF RULE("/a") "%s=%s\n", key[j], bad[i]); pa = load(text, 0); check(pa == NULL, "%s=\"%s\" loaded", key[j], bad[i]); pacl_destroy(pa); }
        for (j=0; j<2; j++) { sprintf(text, DEF "[path_acl_mapping]\naccount=t\ngid=5\n%s=%s\n", (j) ? "lfs_gid" : "gid", bad[i]); pa = load(text, 0); check(pa == NULL, "a mapping's gid=\"%s\" loaded", bad[i]); pacl_destroy(pa); }
    }
    pa = load(DEF RULE("/a") "uid = 4294967294  # last one\ngid=0\n", 0); check((pa) && (pa->path_acl[0]->uid_map->id[0].uid == 4294967294U), "the largest uid didn't load"); pacl_destroy(pa);
    pa = load(DEF RULE("/a") "uid=5\n" RULE("/b") RULE("/a/") "uid(r)=6\n", 0); check(pa == NULL, "2 sections for a prefix loaded"); pacl_destroy(pa);
}

static int names_done = 0, names_bad = 0;
static void *names_thread(void *arg)
{
    const char *name = arg; uid_t want = (strcmp(name, "root") == 0) ? 0 : 1, u; gid_t g; char *s;
    while (!__atomic_load_n(&names_done, __ATOMIC_SEQ_CST)) {
        s = _uid2name(want);
        if ((_user2uid(name, &u) != 0) || (u != want) || (_group2gid(name, &g) != 0) || (g != want) || (!s) || (strcmp(s, name) != 0)) __atomic_add_fetch(&names_bad, 1, __ATOMIC_SEQ_CST);
        if (s) tbx_free(s);
    }
    return(NULL);
}
static void t_names()    //** Threads looking up different users get their own.  root and daemon are 0 and 1 everywhere
{
    pthread_t th[4]; int i; uid_t u;
    for (i=0; i<4; i++) pthread_create(&th[i], NULL, names_thread, (i % 2) ? "daemon" : "root");
    sleep(2); __atomic_store_n(&names_done, 1, __ATOMIC_SEQ_CST);
    for (i=0; i<4; i++) pthread_join(th[i], NULL);
    check(names_bad == 0, "%d lookups got another user", names_bad);
    check(_user2uid("no_such_user_pacl", &u) == -1, "found a user that doesn't exist");
    check(_uid2name(12345678) == NULL, "found a name for a uid without one");
}

static void t_type()    //** A file that's a prefix isn't a directory, and the perms attribute doesn't change what it is
{
    lio_os_authz_t *az = az_create(DEF RULE("/f") "other=r\nperms_override=1\n", 600); path_acl_context_t *pa = ((osaz_pacl_t *)az->priv)->pa; int i; uid_t u; gid_t g; mode_t mode;
    struct { const char *path; int ftype; mode_t type, want; } q[] = { {"/f", OS_OBJECT_FILE_FLAG, S_IFREG, 0100444}, {"/f/x", OS_OBJECT_FILE_FLAG, S_IFREG, 0100444},
        {"/f", OS_OBJECT_FILE_FLAG|OS_OBJECT_EXEC_FLAG, S_IFREG, 0100555}, {"/f", OS_OBJECT_DIR_FLAG, S_IFDIR, 0040555}, {"/f/x", OS_OBJECT_DIR_FLAG, S_IFDIR, 0040555}, {"/f", 0, 0, 0555} };
    for (i=0; i<6; i++) { mode = q[i].type; pacl_lfs_get_acl(pa, (char *)q[i].path, q[i].ftype, NULL, NULL, &u, &g, &mode, 0, NULL); check(mode == q[i].want, "%s ftype=%d mode=%o not %o", q[i].path, q[i].ftype, mode, q[i].want); }
    mode = S_IFREG; osaz_perms_decode(az, "/f", OS_OBJECT_FILE_FLAG, "5:6:o640", 8, &u, &g, &mode); check(mode == 0100640, "perms without a type gave %o", mode);
    mode = S_IFDIR; osaz_perms_decode(az, "/f", OS_OBJECT_DIR_FLAG, "5:6:o100640", 11, &u, &g, &mode); check(mode == 0040640, "a file's perms on a directory gave %o", mode);
    mode = 0; osaz_perms_decode(az, "/f", OS_OBJECT_FILE_FLAG, "5:6:o100640", 11, &u, &g, &mode); check(mode == 0100640, "perms with nothing passed in gave %o", mode);
    osaz_destroy(az);
}

static void t_nfs4()    //** A rule gets the default's text for just the NFSv4 ACLs it doesn't have.  The leak check covers freeing it
{
    tbx_inip_file_t *fd = tbx_inip_string_read("[path_acl_default]\naccount=t\nnfs4_dir=D\nnfs4_file=F\nnfs4_exec=E\n" RULE("/a") "nfs4_file=mine\n" RULE("/b") "nfs4_dir=1\nnfs4_dir=mine\n" RULE("/c"), 1);
    const char *want[3][3] = { {"D", "mine", "E"}, {"mine", "F", "E"}, {"D", "F", "E"} }; char *s; int i, j; path_acl_context_t *pa = pacl_create(fd, NULL, 1);
    tbx_inip_destroy(fd); check(pa != NULL, "didn't load"); if (!pa) return;
    for (i=0; i<3; i++) for (j=0; j<3; j++) { s = pa->path_acl[i]->acl_text[ACL_NFS4_START+j]; check((s) && (strcmp(s, want[i][j]) == 0), "%s %s=%s not %s", pa->path_acl[i]->prefix, _acl_name[ACL_NFS4_START+j], (s) ? s : "nothing", want[i][j]); }
    pacl_destroy(pa);
}

static void t_window()    //** A hint used with the old rules after the new ones are made, but before they're switched to
{
    path_acl_context_t *pa = load(DEF RULE("/b") "uid=5\n", 0), *pb = load(DEF RULE("/a") RULE("/b") "uid=5\n", 0); lio_os_authz_local_t ug; int acl;
    usleep(10); fill(&ug, 5); pacl_ug_hint_set(pa, &ug);
    check(pacl_can_access_hint(pa, "/b/x", PACL_MODE_WRITE, &ug, &acl) == 2, "the old rules don't work");
    check(pacl_can_access_hint(pb, "/a/x", PACL_MODE_WRITE, &ug, &acl) == 0, "/a used the old rules' access");
    check(pacl_can_access_hint(pb, "/b/x", PACL_MODE_WRITE, &ug, &acl) == 2, "/b didn't use the new rules");
    pacl_ug_hint_release(pa, &ug); pacl_destroy(pa); pacl_destroy(pb);
}

static void t_mapping()    //** An account's [path_acl_mapping] sections are combined.  The first lfs_gid is used, or the first GID if there isn't one
{
    #define MAP(acct) "[path_acl_mapping]\naccount=" acct "\n"
    #define MA DEF "[path_acl]\nprefix=/a\naccount=m1\nlfs_account=m1\n"
    struct { const char *text; int lfs_gid, n_map, n_gid, can[4]; } q[] = {    //** can is for GIDs 10, 20, 30, and 40
        { MA MAP("m1") "gid=10\ngid=20\ngid=30\n", 10, 1, 3, {1, 1, 1, 0} },
        { MA MAP("m1") "gid=10\n" MAP("m2") "gid=40\n" MAP("m1") "gid=20\ngid=10\n" MAP("m1") "gid=30\n", 10, 2, 3, {1, 1, 1, 0} },
        { MA MAP("m1") "gid=10\n" MAP("m1") "lfs_gid=20\n" MAP("m1") "lfs_gid=30\n", 20, 1, 3, {1, 1, 1, 0} },
        { MA MAP("m1") "lfs_gid=10\n" MAP("m1") "gid=20\nlfs_gid=30\n", 10, 1, 3, {1, 1, 1, 0} },
        { MA "[path_acl_mapping]\ngid=10\n" MAP("m1") MAP("m1") "gid=20\n", 20, 1, 1, {0, 1, 0, 0} } };
    path_acl_context_t *pa, *pb; lio_os_authz_local_t ug; account2gid_t *a2g; gid_t g; char *o; int i, j, k, acl, can;
    for (i=0; i<(int)(sizeof(q)/sizeof(q[0])); i++) {
        pa = load(q[i].text, 0); check(pa != NULL, "%d didn't load", i); if (!pa) continue;
        o = printed(pa); pb = load(o, 0); free(o); check(pb != NULL, "%d's printed config didn't load", i);
        for (k=0; k<2; k++, pa=pb) {    //** Also from what it prints
            if (!pa) continue;
            check((int)pa->path_acl[0]->lfs_gid == q[i].lfs_gid, "%d,%d lfs_gid=%d not %d", i, k, (int)pa->path_acl[0]->lfs_gid, q[i].lfs_gid); check(pa->n_a2gid == q[i].n_map, "%d,%d has %d mappings not %d", i, k, pa->n_a2gid, q[i].n_map);
            for (j=0; j<pa->n_a2gid; j++) if (strcmp(pa->a2gid[j]->account, "m1") == 0) check(pa->a2gid[j]->n_gid == q[i].n_gid, "%d,%d has %d GIDs not %d", i, k, pa->a2gid[j]->n_gid, q[i].n_gid);
            for (j=0; j<4; j++) {
                fill(&ug, 900001); ug.gid[0] = 10*(j+1); ug.n_gid = 1; pacl_ug_hint_set(pa, &ug); can = (pacl_can_access_hint(pa, "/a/x", PACL_MODE_WRITE, &ug, &acl) == 2); pacl_ug_hint_release(pa, &ug);
                check(can == q[i].can[j], "%d,%d GID %d can write=%d not %d", i, k, 10*(j+1), can, q[i].can[j]);
                g = 10*(j+1); a2g = apr_hash_get(pa->gid2acct_hash, &g, sizeof(g)); if (q[i].can[j]) check((a2g) && (strcmp(a2g->account, "m1") == 0), "%d,%d GID %d's account is %s", i, k, (int)g, (a2g) ? a2g->account : "nothing");
            }
            pacl_destroy(pa);
        }
    }
}

static void t_tree()    //** What pacl_check prints.  It's just from what's loaded, so it doesn't need anywhere for temp files
{
    char save[256], dir[400], *o; size_t len; FILE *mf; path_acl_context_t *pa; int i;
    const char *tree[] = { "\n   0: /a  nested_primary=0 nested_end=2 nested_parent=-1 rlut=0\n", "\n   1: /a/b  nested_primary=0 nested_end=2 nested_parent=0 rlut=0\n", "\n   2: /a/b/c  nested_primary=0 nested_end=-1 nested_parent=1 rlut=0\n" };
    strcpy(save, tmp); snprintf(dir, sizeof(dir), "%s.dir", save); snprintf(tmp, sizeof(tmp), "%.240s/x", dir); mkdir(dir, 0700);
    pa = load(DEF RULE("/a") RULE("/a/b") RULE("/a/b/c"), 1); check(rmdir(dir) == 0, "loading left something"); strcpy(tmp, save); check(pa != NULL, "didn't load"); if (!pa) return;
    mf = open_memstream(&o, &len); i = pacl_print_tree(pa, NULL, mf); fclose(mf); check(i == 0, "printing the tree returned %d", i);
    for (i=0; i<3; i++) check(strstr(o, tree[i]) != NULL, "the tree doesn't have %s", tree[i]);
    free(o);
    mf = open_memstream(&o, &len); i = pacl_path_probe(pa, "/a/b/c/x", 1, mf, -1); fclose(mf); check(i == 2, "/a/b/c/x is %d", i);
    check(strcmp(o, "   0: /a  nested_parent=-1 nested_end=2\n   1: /a/b  nested_parent=0 nested_end=2\n   2: /a/b/c  nested_parent=1 nested_end=-1\nUSER: /a/b/c/x\n") == 0, "the path's tree is\n%s", o);
    free(o); pacl_destroy(pa);
}

static int nfs4_left(const char *prefix, int cleanup)    //** Returns how many mounts and min_fuse processes there are for the prefix
{
    char b[8192], at[4096], cmd[9000]; int n = 0, k; FILE *fd; DIR *dir; struct dirent *de;
    fd = fopen("/proc/mounts", "r");
    while (fgets(b, sizeof(b), fd)) if ((sscanf(b, "%*s %4095s", at) == 1) && (strncmp(at, prefix, strlen(prefix)) == 0)) { n++; if (cleanup) { snprintf(cmd, sizeof(cmd), "/bin/fusermount3 -u '%s'; rmdir '%s'", at, at); if (system(cmd) != 0) printf("couldn't clean up %s\n", at); } }
    fclose(fd);
    dir = opendir("/proc");
    while ((de = readdir(dir)) != NULL) {
        if ((de->d_name[0] < '1') || (de->d_name[0] > '9')) continue;
        snprintf(b, sizeof(b), "/proc/%s/cmdline", de->d_name); fd = fopen(b, "r"); if (!fd) continue;
        k = fread(b, 1, sizeof(b)-1, fd); fclose(fd); b[(k > 0) ? k : 0] = 0; if ((k > 0) && (strstr(b, "min_fuse")) && (memmem(b, k, prefix, strlen(prefix)))) n++;
    }
    closedir(dir);
    return(n);
}

static int nfs4_have(const char *name)    //** Returns 1 if there's everything needed to make real NFSv4 ACLs
{
    char *b[3] = { _find_binary("min_fuse", 0), _find_binary("nfs4_setfacl", 1), _find_binary("nfs4_getfacl", 1) }; int i, have = (access("/dev/fuse", W_OK) == 0);
    for (i=0; i<3; i++) { if (b[i]) { tbx_free(b[i]); } else { have = 0; } }
    if (!have) printf("SKIPPED %s: it needs min_fuse, nfs4_setfacl, nfs4_getfacl, and /dev/fuse\n", name);
    return(have);
}

static void t_sigchld()    //** With SIGCHLD ignored there's no way to tell if a command worked, so it can't load but it has to clean up
{
    char name[400]; int i; tbx_inip_file_t *fd; path_acl_context_t *pa;
    signal(SIGCHLD, SIG_IGN); _nfs4_setfacl = "/bin/true"; check(_set_nfs4_acl("/no_such", "a") == ECHILD, "it isn't ECHILD"); _nfs4_setfacl = NULL;
    if (!nfs4_have("sigchld's load")) return;
    snprintf(name, sizeof(name), "%s_sc", tmp); mkdir(name, 0700); strcat(name, "/acl");
    fd = tbx_inip_string_read("[path_acl_default]\naccount=t\nnfs4_dir=A::OWNER@:rwaDx\nnfs4_file=A::OWNER@:rwa\nnfs4_exec=A::OWNER@:rwax\n", 1); pa = pacl_create(fd, name, 1); tbx_inip_destroy(fd);
    check(pa == NULL, "it loaded"); pacl_destroy(pa); signal(SIGCHLD, SIG_DFL);
    for (i=0; (i<500) && (nfs4_left(name, 0) != 0); i++) usleep(10000);
    check(i < 500, "something was left mounted or running"); if (i == 500) nfs4_left(name, 1);
    *strrchr(name, '/') = 0; check(rmdir(name) == 0, "couldn't remove %s", name);
}

static void t_nfs4real()    //** Makes real NFSv4 ACLs, with min_fuse and nfs4_setfacl.  Nothing can be left mounted, also if it fails
{
    #define N4(dir) "[path_acl_default]\naccount=t\nnfs4_dir=" dir "\nnfs4_file=A::OWNER@:rwatTnNcCoy,A::GROUP@:rtncy,A::EVERYONE@:rtncy\nnfs4_exec=A::OWNER@:rwaxtTnNcCoy,A::EVERYONE@:rxtncy\n"
    const char *text[2] = { N4("A::OWNER@:rwaDxtTnNcCoy,A::GROUP@:rxtncy,A::EVERYONE@:rxtncy") "[path_acl]\nprefix=/a\naccount=t\nnfs4_file=A::1000:rwatTnNcCoy,A:g:2000:rtncy,A::OWNER@:rwatTnNcCoy,A::GROUP@:tncy,A::EVERYONE@:tncy\n", N4("not an ACE") };
    struct { char *path; int ftype, naces; } q[] = { {"/z", OS_OBJECT_DIR_FLAG, 3}, {"/z", OS_OBJECT_FILE_FLAG, 3}, {"/z", OS_OBJECT_FILE_FLAG|OS_OBJECT_EXEC_FLAG, 2}, {"/a/x", OS_OBJECT_DIR_FLAG, 3}, {"/a/x", OS_OBJECT_FILE_FLAG, 5}, {"/a/x", OS_OBJECT_FILE_FLAG|OS_OBJECT_EXEC_FLAG, 2} };
    char name[400]; int i, j, n; void *acl; uint32_t na; uid_t u; gid_t g; mode_t m; tbx_inip_file_t *fd; path_acl_context_t *pa; DIR *dir; struct dirent *de;
    if (!nfs4_have("nfs4real")) return;

    snprintf(name, sizeof(name), "%s_n4", tmp); mkdir(name, 0700); strcat(name, "/acl");
    for (i=0; i<3; i++) {    //** The last one has a bad ACE
        fd = tbx_inip_string_read(text[i/2], 1); pa = pacl_create(fd, name, 1); tbx_inip_destroy(fd);
        check((pa != NULL) == (i < 2), "load %d %s", i, (pa) ? "worked" : "failed");
        for (j=0; (pa) && (j<(int)(sizeof(q)/sizeof(q[0]))); j++) {
            acl = NULL; n = 0; m = 0; na = 0; pacl_lfs_get_acl(pa, q[j].path, q[j].ftype, &acl, &n, &u, &g, &m, 1, NULL); if (n >= 4) { memcpy(&na, acl, 4); na = __builtin_bswap32(na); }
            check((int)na == q[j].naces, "%s type=%d has %d ACEs not %d", q[j].path, q[j].ftype, (int)na, q[j].naces);
        }
        pacl_destroy(pa);
        for (j=0; (j<500) && (nfs4_left(name, 0) != 0); j++) usleep(10000);   //** min_fuse exits after it's unmounted
        check(j < 500, "load %d left something mounted or running", i); if (j == 500) nfs4_left(name, 1);
    }
    *strrchr(name, '/') = 0; n = 0; dir = opendir(name); while ((de = readdir(dir)) != NULL) if (de->d_name[0] != '.') n++;
    closedir(dir); check(n == 0, "%d files or directories were left", n); check(rmdir(name) == 0, "couldn't remove %s", name);
}

static int hint_hit(path_acl_context_t *pa, int uid)    //** Returns 1 if there's a hint to use
{
    lio_os_authz_local_t ug; int hit; fill(&ug, uid); hit = (pacl_ug_hint_get(pa, &ug) == 0); if (hit) pacl_ug_hint_release(pa, &ug);
    return(hit);
}

static void t_clock()    //** Hints last 60 seconds, and don't outlive that or the rules they're from if the clock's moved back
{
    path_acl_context_t *pa = load(DEF RULE("/a") "uid=5\n", 0), *pb; lio_os_authz_local_t ug; int acl; apr_time_t sec = apr_time_from_sec(1);
    clock_off = 0; fill(&ug, 5); pacl_ug_hint_set(pa, &ug); pacl_ug_hint_release(pa, &ug);
    check(hint_hit(pa, 5), "a new hint isn't used"); clock_off = 50*sec; check(hint_hit(pa, 5), "a 50 second old hint isn't used"); clock_off = 70*sec; check(!hint_hit(pa, 5), "a 70 second old hint is used");
    clock_off = 0; fill(&ug, 5); pacl_ug_hint_set(pa, &ug); pacl_ug_hint_release(pa, &ug);
    clock_off = -3600*sec; check(!hint_hit(pa, 5), "a hint from the future is used");

    clock_off = 0; fill(&ug, 5); pacl_ug_hint_set(pa, &ug); check(pacl_can_access_hint(pa, "/a/x", PACL_MODE_WRITE, &ug, &acl) == 2, "the old rules don't work");
    clock_off = -3600*sec; pb = load(DEF RULE("/a"), 0); pacl_destroy(pa);
    check(pacl_can_access_hint(pb, "/a/x", PACL_MODE_WRITE, &ug, &acl) == 0, "the access from the old rules was used after a reload");
    check(pacl_can_access_hint(pb, "/a/x", PACL_MODE_WRITE, &ug, &acl) == 0, "and the next time");
    pacl_ug_hint_release(pb, &ug); pacl_destroy(pb); clock_off = 0;
}

static void t_retry()    //** A load that fails for something other than the file is tried again.  Then check_interval=0
{
    char dir[300], save[256]; lio_os_authz_t *az; osaz_pacl_t *p; int i;
    strcpy(save, tmp); snprintf(dir, sizeof(dir), "%s.dir", save); snprintf(tmp, sizeof(tmp), "%.240s/x", dir);
    az = az_create(DEF RULE("/a") "uid=5\n", 0); p = az->priv;   //** The directory isn't there
    check(p->check_interval == 1, "check_interval=%d", p->check_interval);
    check(can(az, 5, "/a/x", OS_MODE_READ_IMMEDIATE) == 0, "it loaded without the directory");
    mkdir(dir, 0700);
    for (i=0; (i<1000) && (can(az, 5, "/a/x", OS_MODE_READ_IMMEDIATE) != 2); i++) usleep(10000);
    check(i < 1000, "it wasn't tried again");
    osaz_destroy(az); rmdir(dir); strcpy(tmp, save);
}

static void t_nofd()    //** Out of file descriptors at each step of making the ACLs.  It has to fail and not crash
{
    struct rlimit r, old; int i, n, got = 0; path_acl_context_t *pa; tbx_inip_file_t *fd = tbx_inip_string_read(DEF RULE("/a"), 1);
    getrlimit(RLIMIT_NOFILE, &old); n = dup(0); close(n);
    for (i=0; i<3; i++) {
        r = old; r.rlim_cur = n + i; setrlimit(RLIMIT_NOFILE, &r);
        pa = pacl_create(fd, tmp, 0); setrlimit(RLIMIT_NOFILE, &old);
        check((pa != NULL) == (i == 2), "%d descriptors left, loaded=%d", i, pa != NULL);
        pacl_destroy(pa);
    }
    tbx_inip_destroy(fd);
}

static void t_fetch()    //** liblio's lio_fetch_config().  A file changed twice in a second is read twice, and one that hasn't changed isn't
{
    tbx_inip_file_t *(*fetch)(gop_mq_context_t *, lio_creds_t *, const char *, char **, time_t *) = dlsym(RTLD_NEXT, "lio_fetch_config");
    char name[300]; FILE *fd; tbx_inip_file_t *ifd; time_t ts = 0; char *obj = NULL, *s; int i; struct stat st;
    check(fetch != NULL, "no lio_fetch_config() in liblio"); if (!fetch) return;
    snprintf(name, sizeof(name), "%s.cfg", tmp);
    while (apr_time_now() % 1000000 > 500000) usleep(1000);    //** So both are in the same second
    for (i=0; i<2; i++) {
        fd = fopen(name, "w"); fprintf(fd, "[a]\nx=%d\n", i); fclose(fd);
        ifd = fetch(NULL, NULL, name, &obj, &ts); check(ifd != NULL, "change %d wasn't read", i); if (!ifd) continue;
        s = tbx_inip_get_string(ifd, "a", "x", "none"); check(atoi(s) == i, "change %d got %s", i, s); tbx_free(s); tbx_inip_destroy(ifd);
    }
    stat(name, &st); while (time(NULL) < st.st_mtime+2) usleep(10000);
    ifd = fetch(NULL, NULL, name, &obj, &ts); if (ifd) tbx_inip_destroy(ifd);   //** It may be read once more
    ifd = fetch(NULL, NULL, name, &obj, &ts); check(ifd == NULL, "a file that hasn't changed was read again"); if (ifd) tbx_inip_destroy(ifd);
    unlink(name);
}

static void *stack_thread(void *arg) { return(load(DEF RULE("/a") "uid=5\n", 1)); }
static void t_stack()    //** The ACLs are made on a thread, which can have a small stack
{
    pthread_t th; pthread_attr_t attr; void *pa = NULL;
    pthread_attr_init(&attr); pthread_attr_setstacksize(&attr, 1024*1024);
    pthread_create(&th, &attr, stack_thread, NULL); pthread_join(th, &pa); check(pa != NULL, "didn't load");
    pacl_destroy(pa); pthread_attr_destroy(&attr);
}

static void t_numbers()    //** The ACLs are made from numbers, also for names, since libacl's lookups aren't thread safe
{
    path_acl_context_t *pa = load(DEF RULE("/a") "lfs_uid=77\nlfs_gid=77\nuser=root\nuser(r)=daemon\ngroup(r)=root\ngroup=daemon\n", 1); int i; char *s; void *acl; struct { int tag, id, perm; } want[] = { {2, 0, 7}, {2, 1, 5}, {8, 0, 5}, {8, 1, 7} };
    struct __attribute__((packed)) { uint16_t tag, perm; uint32_t id; } *e; int n, j, k, found; uid_t u; gid_t g;
    check(pa != NULL, "didn't load"); if (!pa) return;
    for (i=ACL_POSIX_DIR; i<=ACL_POSIX_EXEC; i++) { s = pa->path_acl[0]->acl_text[i]; check((!strstr(s, "root")) && (!strstr(s, "daemon")), "%s has names: %s", _acl_name[i], s); }
    pacl_lfs_get_acl(pa, "/a", OS_OBJECT_DIR_FLAG, &acl, &n, &u, &g, NULL, 0, NULL); e = (void *)((char *)acl + 4);   //** The kernel's format is a 4 byte version then these
    for (j=0; j<4; j++) { for (k=found=0; k<(n-4)/8; k++) if ((e[k].tag == want[j].tag) && ((int)e[k].id == want[j].id) && (e[k].perm == want[j].perm)) found = 1; check(found, "no entry with tag=%d id=%d perm=%d", want[j].tag, want[j].id, want[j].perm); }
    pacl_destroy(pa);
}

static void t_nss()    //** A name that can't be looked up isn't one that doesn't exist.  The load fails and it's tried again
{
    lio_os_authz_t *az; path_acl_context_t *pa; const char *cfg = DEF RULE("/a") "uid=5\nuser=daemon\n"; int i;
    nss_fail = 1; az = az_create(cfg, 1); check(can(az, 5, "/a/x", OS_MODE_READ_IMMEDIATE) == 0, "it loaded when the names couldn't be looked up");
    pa = load(DEF RULE("/a") "lfs_user=daemon\n", 0); check(pa == NULL, "lfs_user loaded when it couldn't be looked up"); pacl_destroy(pa);
    __atomic_store_n(&nss_fail, 0, __ATOMIC_SEQ_CST);
    for (i=0; (i<1000) && (can(az, 1, "/a/x", OS_MODE_READ_IMMEDIATE) != 2); i++) usleep(10000);
    check(i < 1000, "the user doesn't have access after the lookups work again");
    poke(az, DEF RULE("/a") "user=no_such_user_pacl\ngroup=no_such_group_pacl\nuid=6\n"); check(can(az, 6, "/a/x", OS_MODE_READ_IMMEDIATE) == 2, "a user that doesn't exist kept the file from loading");
    osaz_destroy(az);
}

static void t_prefix()    //** Prefixes that can't match anything are refused
{
    const char *bad[] = { "a", "", "//a", "/x//y", "/a/.", "/./a", "/b/../a", "/a/..", "/..", "@:/a" }, *good[] = { "/", "//", "/a", "/a/", "/a//", "/.a", "/..a/b", "/a../...", "/a b" };
    char text[512]; int i; path_acl_context_t *pa;
    for (i=0; i<10; i++) { sprintf(text, DEF RULE("%s"), bad[i]); pa = load(text, 0); check(pa == NULL, "prefix=\"%s\" loaded", bad[i]); pacl_destroy(pa); }
    for (i=0; i<9; i++) { sprintf(text, DEF RULE("%s"), good[i]); pa = load(text, 0); check(pa != NULL, "prefix=\"%s\" was refused", good[i]); pacl_destroy(pa); }
}

static void t_flags()    //** What turns an override on and off.  Anything else leaves it off.  Options that don't exist are ignored
{
    const char *on[] = { "1", "2", "yes", "Yes", "true", "TRUE", "on", "1  # c" }, *off[] = { "0", "-1", "no", "false", "Off", "1x", "maybe", "" }; char text[512]; int i, j; path_acl_context_t *pa;
    const char *key[] = { "perms", "posix", "noposix", "nfs4", "nonfs4" }; int bit[] = { PACL_MODE_PERMS, PACL_MODE_POSIX, PACL_MODE_NOPOSIX, PACL_MODE_NFS4, PACL_MODE_NONFS4 };
    for (i=0; i<16; i++) for (j=0; j<5; j++) {
        sprintf(text, DEF RULE("/a") "%s_override=%s\nothr=r\nuid(ro)=5\n", key[j], (i < 8) ? on[i] : off[i-8]); pa = load(text, 0);
        check((pa) && (pa->path_acl[0]->override_mode == ((i < 8) ? bit[j] : 0)), "%s_override=%s gave %d", key[j], (i < 8) ? on[i] : off[i-8], (pa) ? pa->path_acl[0]->override_mode : -1); pacl_destroy(pa);
    }
}

static void t_repeat()    //** One listed more than once gets the most access, in any order.  Then what's printed for a mapping
{
    const char *q[] = { "account(r)=t\naccount=u\n", "account=u\naccount(r)=t\n", "account=x\nuid(r)=5\nuid=5\n", "account=x\nuid=5\nuid(r)=5\n", "account=x\nuid(r)=1\nuser=daemon\n", "account=x\nuser=daemon\nuser(r)=daemon\n",
        "account=x\ngid(r)=7\ngid=7\n", "account=x\ngid=7\ngid(r)=7\n", "account=u\ngid(r)=7\n", "account(r)=u\ngid(r)=7\nuid(r)=5\n" };
    char text[1024], *s; int i, acl, n; path_acl_context_t *pa; lio_os_authz_local_t ug; lio_os_authz_t *az; FILE *fd; size_t len;
    for (i=0; i<10; i++) {
        sprintf(text, DEF "[path_acl]\nprefix=/a\n%s[path_acl_mapping]\naccount=t\ngid=7\n[path_acl_mapping]\naccount=u\ngid=7\n", q[i]); pa = load(text, 0); check(pa != NULL, "%d didn't load", i); if (!pa) continue;
        fill(&ug, ((i == 4) || (i == 5)) ? 1 : 5); ug.gid[0] = 7; pacl_ug_hint_set(pa, &ug); n = pacl_can_access_hint(pa, "/a/x", PACL_MODE_WRITE, &ug, &acl); pacl_ug_hint_release(pa, &ug);
        check(n == ((i < 9) ? 2 : 0), "%d write access=%d", i, n); pacl_destroy(pa);
    }
    pa = load(DEF RULE("/a") "[path_acl_mapping]\naccount=t\ngid=7\nlfs_gid=0\n", 0); s = printed(pa); pacl_destroy(pa); pa = load(s, 0); free(s);
    check((pa) && (pa->a2gid[0]->lfs_gid == 0), "the mapping's lfs_gid=0 wasn't printed"); pacl_destroy(pa);
    az = az_create(DEF, 600); s = NULL; fd = open_memstream(&s, &len); osaz_print_running_config(az, fd, 1); fclose(fd); check(strstr(s, "enable_nfs4=0\n") != NULL, "enable_nfs4 wasn't printed"); free(s); osaz_destroy(az);
}

static void t_acctmix()    //** An account gets the most any of its entries or other allows, and a read reports all of it.  It's what picks if the exnode has the write caps
{
    const char *q[] = { "account=t\n", "account(r)=t\naccount=t\n", "account=t\naccount(r)=t\n", "account(r)=t\nother=rw\n", "account=t\nother=r\n", "account(r)=t\n", "account(r)=t\naccount(r)=t\nother=r\n", "account(r)=t\naccount=u\n", "account=u\nother=r\n" };
    char text[1024]; int i, w, acl, n; path_acl_context_t *pa;
    for (i=0; i<9; i++) {
        sprintf(text, DEF "[path_acl]\nprefix=/a\n%s", q[i]); pa = load(text, 0); check(pa != NULL, "%d didn't load", i); if (!pa) continue;
        w = (i < 5); n = pacl_can_access_account(pa, "/a/x", "t", PACL_MODE_READ, &acl); check((n == 2) && (acl == ((w) ? PACL_MODE_RW : PACL_MODE_READ)), "%d read=%d access=%d", i, n, acl);
        n = pacl_can_access_account(pa, "/a/x", "t", PACL_MODE_WRITE, &acl); check(n == ((w) ? 2 : 0), "%d write=%d", i, n);
        n = pacl_can_access_account(pa, "/a/x", "v", PACL_MODE_WRITE, &acl); check(n == ((i == 3) ? 2 : 0), "%d write by another account=%d", i, n); pacl_destroy(pa);
    }
    for (i=1; i<3; i++) { sprintf(text, DEF "[path_acl]\nprefix=/a\n%s" RULE("/a/b"), q[i]); pa = load(text, 0); check((pa) && (pa->path_acl[0]->n_account == 1), "%d the nested rule was refused or the account's there twice", i); pacl_destroy(pa); }
    pa = load(DEF "[path_acl]\nprefix=/a\naccount(r)=t\naccount(r)=t\n" RULE("/a/b"), 0); check(pa == NULL, "a nested rule got more than its parent"); pacl_destroy(pa);
}

//** The POSIX ACLs made from the rules have to allow what our own checks do.  This works out what an ACL's text allows like Linux does.
//** why is 0 if the owner's entry was used, 1 for the user's, 2 for the groups', and 3 for other
static unsigned int rseed; static int rnd(int n) { rseed = rseed*1103515245u + 12345u; return((rseed >> 16) % n); }
static int rwx(const char *p) { return(((p[0] == 'r') ? 4 : 0) | ((p[1] == 'w') ? 2 : 0) | ((p[2] == 'x') ? 1 : 0)); }
static int acl_eval(const char *text, int owner, int group, int u, int *g, int ng, int *why, int *mode)
{
    char b[4000], *s, *t, *a, *p; int id, i, uo = -1, un = -1, o = -1, go = -1, gr = 0, gm = 0; strcpy(b, text);
    for (s = strtok_r(b, ",", &t); s; s = strtok_r(NULL, ",", &t)) {
        a = strchr(s, ':')+1; p = strchr(a, ':')+1; id = (*a == ':') ? -1 : atoi(a);
        if (*s == 'u') { if (id == -1) uo = rwx(p); else if (id == u) un = rwx(p); } else if (*s == 'o') o = rwx(p);
        else if (*s == 'g') { if (id == -1) go = rwx(p); for (i=0; i<ng; i++) if (g[i] == ((id == -1) ? group : id)) { gm = 1; gr |= rwx(p); } }
    }
    *mode = (uo << 6) | (go << 3) | o; *why = (u == owner) ? 0 : (un != -1) ? 1 : (gm) ? 2 : 3;
    return((*why == 0) ? uo : (*why == 1) ? un : (*why == 2) ? gr : o);
}
static void t_posix()
{
    char text[4000], b[100]; int s, i, j, k, n, u, g[2], want, got, why, acl, mode, other, um[4]; path_acl_context_t *pa; path_acl_t *a; lio_os_authz_local_t ug;
    for (s=0; s<400; s++) {
        rseed = s*7919+1; strcpy(text, DEF "[path_acl]\nprefix=/a\naccount=t\n"); memset(um, 0, sizeof(um)); other = (int []){ 0, PACL_MODE_READ, PACL_MODE_RW }[rnd(3)]; if (other) strcat(text, (other == PACL_MODE_READ) ? "other=r\n" : "other=rw\n");
        n = rnd(4); for (i=0; i<n; i++) { j = rnd(3); k = rnd(2); um[j] |= (k) ? PACL_MODE_READ : PACL_MODE_RW; sprintf(b, "uid%s=%d\n", k ? "(r)" : "", 900001+j); strcat(text, b); }
        n = rnd(4); for (i=0; i<n; i++) { sprintf(b, "gid%s=%d\n", rnd(2) ? "(r)" : "", 910000+rnd(3)); strcat(text, b); }
        if (rnd(2)) { sprintf(b, "lfs_uid=%d\n", 900001+rnd(3)); strcat(text, b); } if (rnd(2)) { sprintf(b, "lfs_gid=%d\n", 910000+rnd(3)); strcat(text, b); }
        pa = load(text, 1); check(pa != NULL, "%d didn't load", s); if (!pa) continue;
        a = pa->path_acl[0];
        for (i=0; i<24; i++) {
            j = rnd(5); u = (j == 4) ? (int)getuid() : 900001+j; g[0] = (rnd(6) == 0) ? (int)getgid() : 910000+rnd(4); g[1] = 910000+rnd(4);
            fill(&ug, u); ug.gid[0] = g[0]; ug.gid[1] = g[1]; ug.n_gid = 2; pacl_ug_hint_set(pa, &ug); pacl_can_access_hint(pa, "/a/x", PACL_MODE_READ, &ug, &acl); pacl_ug_hint_release(pa, &ug);
            for (k=0; k<3; k++) {
                got = acl_eval(a->acl_text[k], a->lfs_uid, a->lfs_gid, u, g, 2, &why, &mode);
                if (why < 2) acl = other | ((j < 4) ? um[j] : 0);   //** An ACL doesn't add the groups to the user's own entry
                want = (acl & PACL_MODE_WRITE) ? 6 : (acl & PACL_MODE_READ) ? 4 : 0; if ((want) && (k != ACL_POSIX_FILE)) want |= 1;
                check(got == want, "%d %s uid=%d gids=%d,%d got=%d want=%d owner=%d:%d %s", s, _acl_name[k], u, g[0], g[1], got, want, (int)a->lfs_uid, (int)a->lfs_gid, a->acl_text[k]);
                if (i == 0) check((int)a->lfs_acl->mode[k] == mode, "%d %s mode=%o want=%o", s, _acl_name[k], (int)a->lfs_acl->mode[k], mode);
            }
        }
        pacl_destroy(pa);
    }
}

static struct { const char *name; void (*fn)(void); } cases[] = { {"lookup", t_lookup}, {"defonly", t_defonly}, {"bad", t_bad}, {"many", t_many}, {"slash", t_slash},
    {"print", t_print}, {"override", t_override}, {"filter", t_filter}, {"cmd", t_cmd}, {"held1", t_held1}, {"held3", t_held3}, {"race", t_race}, {"reload", t_reload},
    {"ids", t_ids}, {"names", t_names}, {"type", t_type}, {"nfs4", t_nfs4}, {"window", t_window}, {"retry", t_retry}, {"nofd", t_nofd}, {"fetch", t_fetch},
    {"stack", t_stack}, {"numbers", t_numbers}, {"nss", t_nss}, {"prefix", t_prefix}, {"flags", t_flags}, {"repeat", t_repeat}, {"acctmix", t_acctmix}, {"posix", t_posix}, {"clock", t_clock}, {"mapping", t_mapping}, {"nfs4real", t_nfs4real}, {"sigchld", t_sigchld}, {"tree", t_tree} };

int main(int argc, char **argv)
{
    int i, rc, n = sizeof(cases)/sizeof(cases[0]), nbad = 0; char cmd[4096];
    setvbuf(stdout, NULL, _IOLBF, 0);
    snprintf(tmp, sizeof(tmp), "%s/pacl_test_%d", (getenv("TMPDIR")) ? getenv("TMPDIR") : "/tmp", getpid());
    tbx_set_log_level(-2);
    if (argc > 1) {
        for (i=0; i<n; i++) {
            if (strcmp(argv[1], cases[i].name) != 0) continue;
            cases[i].fn(); printf("%s: %d wrong of %d\n", cases[i].name, nwrong, nchk);
            return((nwrong) ? 1 : 0);
        }
        printf("No case %s\n", argv[1]); return(2);
    }
    for (i=0; i<n; i++) {
        snprintf(cmd, sizeof(cmd), "timeout 60 '%s' %s", argv[0], cases[i].name);
        rc = system(cmd);
        if (rc != 0) { nbad++; printf("  WRONG  %s: exit=%d%s\n", cases[i].name, WEXITSTATUS(rc), (WEXITSTATUS(rc) == 124) ? " hung" : ""); }
    }
    printf("RESULT: %s (%d wrong of %d cases)\n", (nbad) ? "FAIL" : "PASS", nbad, n);
    return((nbad) ? 1 : 0);
}
