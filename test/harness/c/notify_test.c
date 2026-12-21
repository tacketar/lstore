//** tbx_notify_create() from INI text, from a parsed INI file, and with neither, with no server.
//** usage: notify_test dir      The logs are made in dir and removed afterwards
//**   text    the notify section comes from INI text, so the log has to go to its fname
//**   ifd     the same from a parsed INI file
//**   neither no config at all, which leaves the log off instead of crashing
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <apr_general.h>
#include <tbx/iniparse.h>
#include <tbx/notify.h>
#include <tbx/log.h>

static int has(const char *fname, const char *s)
{
    char b[4096]; FILE *f = fopen(fname, "r"); int n, ok;
    if (!f) return(0);
    n = fread(b, 1, sizeof(b)-1, f); b[(n > 0) ? n : 0] = 0; fclose(f);
    ok = (strstr(b, s) != NULL);
    return(ok);
}

int main(int argc, char **argv)
{
    char text[1024], f1[600], f2[600];
    tbx_notify_t *n;
    tbx_inip_file_t *ifd;
    int wrong = 0;

    if (argc < 2) { printf("usage: notify_test dir\n"); return(1); }
    apr_initialize();
    snprintf(f1, sizeof(f1), "%s/nt_text.log", argv[1]); snprintf(f2, sizeof(f2), "%s/nt_ifd.log", argv[1]);
    unlink(f1); unlink(f2);

    snprintf(text, sizeof(text), "[n]\nfname=%s\ndate_append=0\n", f1);
    n = tbx_notify_create(NULL, text, "n");
    tbx_notify_printf(n, 1, NULL, "from text\n");
    tbx_notify_destroy(n);
    if (!has(f1, "from text")) { wrong++; printf("WRONG: text: %s doesn't have the line\n", f1); }

    snprintf(text, sizeof(text), "[n]\nfname=%s\ndate_append=0\n", f2);
    ifd = tbx_inip_string_read(text, 1);
    n = tbx_notify_create(ifd, NULL, "n");
    tbx_notify_printf(n, 1, NULL, "from ifd\n");
    tbx_notify_destroy(n);
    tbx_inip_destroy(ifd);
    if (!has(f2, "from ifd")) { wrong++; printf("WRONG: ifd: %s doesn't have the line\n", f2); }

    n = tbx_notify_create(NULL, NULL, "n");   //** Neither: no crash and nothing logged
    tbx_notify_printf(n, 1, NULL, "nowhere\n");
    tbx_notify_destroy(n);

    unlink(f1); unlink(f2);
    printf("RESULT: %s (%d wrong of 2)\n", wrong ? "FAIL" : "PASS", wrong);
    return(wrong);
}
