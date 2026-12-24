//** osd_chksum - Disk checksums on a depot's allocations, end to end.  It needs a local test depot since it
//** changes the allocations' files in the depot's data directory to make them corrupt.
//**
//**   cache       the depot skips checking blocks it verified in the last cache_expire seconds.  After a read of just
//**               the 1st block, a corrupted 3rd block is still caught by a read of all of them: the RID's corrupt
//**               count in the depot's version reply goes up and the read fails.  From then on the depot refuses
//**               all reads of the allocation
//**   validate    a clean allocation has no bad blocks; a corrupt block is counted, also when it's a partial last block
//**
//** usage: osd_chksum host port rid data_dir
//**   data_dir is the RID's data directory, the "device" in its [resource] section of the depot's config

#include <dirent.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <gop/gop.h>
#include <gop/opque.h>
#include <ibp/ibp.h>
#include <tbx/chksum.h>
#include <tbx/random.h>
#include <tbx/transfer_buffer.h>

#define BS 1024   //** Checksum block size

static ibp_context_t *ic;
static ibp_depot_t depot;
static int nwrong = 0, nchk = 0;
static char tag[32];

static void check(const char *what, int ok, const char *got)
{
    nchk++;
    if (!ok) nwrong++;
    printf("  %-66s %s  %s\n", what, ok ? "OK   " : "WRONG", got);
}

static int alloc(ibp_capset_t *caps, int size)
{
    ibp_attributes_t attr;

    memset(caps, 0, sizeof(*caps));
    ibp_attributes_set(&attr, time(NULL) + 600, IBP_HARD, IBP_BYTEARRAY);
    return(gop_sync_exec(ibp_alloc_gop(ic, caps, size, &depot, &attr, CHKSUM_MD5, BS, 30)));
}

static int wr(ibp_capset_t *caps, char *buf, int len)
{
    tbx_tbuf_t tb;

    tbx_tbuf_single(&tb, len, buf);
    return(gop_sync_exec(ibp_write_gop(ic, ibp_cap_get(caps, IBP_WRITECAP), 0, &tb, 0, len, 30)));
}

static int rd(ibp_capset_t *caps, char *buf, int len)
{
    tbx_tbuf_t tb;

    tbx_tbuf_single(&tb, len, buf);
    return(gop_sync_exec(ibp_read_gop(ic, ibp_cap_get(caps, IBP_READCAP), 0, &tb, 0, len, 30)));
}

static int validate(ibp_capset_t *caps, int *nbad)
{
    *nbad = -1;
    return(gop_sync_exec(ibp_validate_chksum_gop(ic, ibp_cap_get(caps, IBP_MANAGECAP), 0, nbad, 30)));
}

//** The RID's corrupt allocation count from the depot's version reply, or -1.  It's tried a few times since the
//** depot closes the connection after a read that hit a bad block, which fails the next command sent on it
static long corrupt_count(const char *rid)
{
    char buffer[65536], *line, *p;
    char want[128];
    long count = -1;
    int i, err;

    err = OP_STATE_FAILURE;
    for (i=0; (i<3) && (err != OP_STATE_SUCCESS); i++) {
        memset(buffer, 0, sizeof(buffer));
        err = gop_sync_exec(ibp_version_gop(ic, &depot, buffer, sizeof(buffer)-1, 30));
    }
    if (err != OP_STATE_SUCCESS) return(-1);
    snprintf(want, sizeof(want), "RID: %s ", rid);
    for (line = strtok(buffer, "\n"); line != NULL; line = strtok(NULL, "\n")) {
        if (strncmp(line, want, strlen(want)) != 0) continue;
        p = strstr(line, " Corrupt count: ");
        if (p) sscanf(p, " Corrupt count: %ld", &count);
    }
    return(count);
}

//** Each block is filled with its own letter and starts with the tag, so a block can be found in the depot's files
static void fill(char *buf, int nblocks, char first)
{
    int k;

    for (k=0; k<nblocks; k++) {
        memset(buf + k*BS, first+k, BS);
        memcpy(buf + k*BS, tag, strlen(tag));
    }
}

//** Flips a byte in the block filled with c.  Returns 1 if the block was found
static int corrupt(const char *ddir, char c)
{
    char path[4096], want[64];
    DIR *d, *sd;
    struct dirent *e, *f;
    FILE *fd;
    char *data;
    long n, i;
    int done = 0;

    memset(want, c, sizeof(want));
    memcpy(want, tag, strlen(tag));
    d = opendir(ddir);
    while (d && !done && (e = readdir(d))) {
        if (e->d_name[0] == '.') continue;
        snprintf(path, sizeof(path), "%s/%s", ddir, e->d_name);
        sd = opendir(path);
        while (sd && !done && (f = readdir(sd))) {
            if (f->d_name[0] == '.') continue;
            snprintf(path, sizeof(path), "%s/%s/%s", ddir, e->d_name, f->d_name);
            fd = fopen(path, "r+");
            if (!fd) continue;
            fseek(fd, 0, SEEK_END);
            n = ftell(fd);
            if ((n <= 0) || (n > (1<<22))) { fclose(fd); continue; }
            data = malloc(n);
            fseek(fd, 0, SEEK_SET);
            n = fread(data, 1, n, fd);
            for (i=0; i+(long)sizeof(want)<=n; i++) {
                if (memcmp(data+i, want, sizeof(want)) == 0) {
                    fseek(fd, i + sizeof(want) + 10, SEEK_SET);
                    fputc(c ^ 0x55, fd);
                    done = 1;
                    break;
                }
            }
            free(data);
            fclose(fd);
        }
        if (sd) closedir(sd);
    }
    if (d) closedir(d);
    return(done);
}

int main(int argc, char **argv)
{
    ibp_capset_t c1, c2;
    char buf[4*BS], got[4*BS], msg[256];
    int err, err2, nbad, found;
    long nc1, nc2;

    if (argc < 5) {
        printf("usage: osd_chksum host port rid data_dir\n");
        return(1);
    }

    gop_init_opque_system();
    tbx_random_startup();
    ic = ibp_context_create();
    ibp_depot_set(&depot, argv[1], atoi(argv[2]), ibp_str2rid(argv[3]));
    snprintf(tag, sizeof(tag), "OSDCHK%d_", getpid());

    printf("== cache\n");
    err = alloc(&c1, 4*BS);
    fill(buf, 4, 'A');
    err2 = wr(&c1, buf, 4*BS);
    snprintf(msg, sizeof(msg), "alloc=%d write=%d", err, err2);
    check("a 4 block checksummed allocation is written", (err == OP_STATE_SUCCESS) && (err2 == OP_STATE_SUCCESS), msg);
    err = validate(&c1, &nbad);
    snprintf(msg, sizeof(msg), "status=%d n_bad_blocks=%d", err, nbad);
    check("with no bad blocks", (err == OP_STATE_SUCCESS) && (nbad == 0), msg);
    memset(got, 0, sizeof(got));
    err = rd(&c1, got, BS);
    snprintf(msg, sizeof(msg), "status=%d data_right=%d", err, memcmp(got, buf, BS) == 0);
    check("its 1st block reads back", (err == OP_STATE_SUCCESS) && (memcmp(got, buf, BS) == 0), msg);
    found = corrupt(argv[4], 'C');
    check("block 3 is corrupted in the depot's file", found, found ? "found" : "not found (is data_dir right?)");
    nc1 = corrupt_count(argv[3]);
    err = rd(&c1, got, 4*BS);
    nc2 = corrupt_count(argv[3]);
    snprintf(msg, sizeof(msg), "read status=%d corrupt count %ld -> %ld", err, nc1, nc2);
    check("reading all 4 blocks right after, the depot finds it", (nc1 >= 0) && (nc2 == nc1 + 1), msg);
    snprintf(msg, sizeof(msg), "status=%d", err);
    check("and the read fails", err != OP_STATE_SUCCESS, msg);
    err = rd(&c1, got, BS);
    snprintf(msg, sizeof(msg), "status=%d", err);
    check("then the allocation is refused, even its good 1st block", err != OP_STATE_SUCCESS, msg);
    err = validate(&c1, &nbad);
    snprintf(msg, sizeof(msg), "status=%d n_bad_blocks=%d", err, nbad);
    check("and validating counts the bad block", nbad == 1, msg);

    printf("== validate\n");
    err = alloc(&c2, 3*BS);
    fill(buf, 3, 'E');
    err2 = wr(&c2, buf, 2*BS + BS/2);
    snprintf(msg, sizeof(msg), "alloc=%d write=%d", err, err2);
    check("2.5 blocks are written", (err == OP_STATE_SUCCESS) && (err2 == OP_STATE_SUCCESS), msg);
    memset(got, 0, sizeof(got));
    err = rd(&c2, got, 2*BS + BS/2);
    snprintf(msg, sizeof(msg), "status=%d data_right=%d", err, memcmp(got, buf, 2*BS + BS/2) == 0);
    check("and read back", (err == OP_STATE_SUCCESS) && (memcmp(got, buf, 2*BS + BS/2) == 0), msg);
    err = validate(&c2, &nbad);
    snprintf(msg, sizeof(msg), "status=%d n_bad_blocks=%d", err, nbad);
    check("with no bad blocks", (err == OP_STATE_SUCCESS) && (nbad == 0), msg);
    found = corrupt(argv[4], 'G');
    check("the partial last block is corrupted in the depot's file", found, found ? "found" : "not found");
    err = validate(&c2, &nbad);
    snprintf(msg, sizeof(msg), "status=%d n_bad_blocks=%d", err, nbad);
    check("validating counts the partial last block", nbad == 1, msg);

    gop_sync_exec(ibp_remove_gop(ic, ibp_cap_get(&c1, IBP_MANAGECAP), 30));
    gop_sync_exec(ibp_remove_gop(ic, ibp_cap_get(&c2, IBP_MANAGECAP), 30));
    ibp_capset_clear(&c1);
    ibp_capset_clear(&c2);
    ibp_context_destroy(ic);

    printf("RESULT: %s (%d wrong of %d)\n", (nwrong == 0) ? "PASS" : "FAIL", nwrong, nchk);
    return((nwrong == 0) ? 0 : 1);
}
