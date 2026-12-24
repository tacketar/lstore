/*
   Copyright 2016 Vanderbilt University

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/uio.h>
#include <fcntl.h>
#include <errno.h>
#include <assert.h>
#include <unistd.h>
#include <tbx/network.h>
#include <tbx/net_sock.h>
#include <tbx/log.h>
#include <tbx/dns_cache.h>
#include <tbx/string_token.h>
#include <tbx/fmttypes.h>
#include "ibp_server.h"
#include "cmd_send.h"

//** This is a hack to not have to have the ibp source
#define IBP_OK 1
#define IBP_E_OUT_OF_SOCKETS -66

//** Shortest and longest waits before retrying when the depot is busy
#define BUSY_WAIT_MIN 0.1
#define BUSY_WAIT_MAX 3600.0

//*************************************************************************
// cmd_send - Connects to the depot, sends the command and reads the 1st line of the reply.  If the depot
//    replies that it's busy the command is sent again after the wait it asks for (from BUSY_WAIT_MIN to
//    BUSY_WAIT_MAX seconds).  Returns the connection with the rest of the reply line in res_buffer, which the caller frees.
//    Returns NULL with res_buffer NULL if it can't connect, the command can't be sent, no reply line arrives
//    in timeout seconds (at least 1) or the depot replies with an error.  The command isn't sent again in those cases.
//*************************************************************************

tbx_ns_t *cmd_send(char *host, int port, char *cmd, char **res_buffer, int timeout)
{
    int bufsize = 10 * 1024;
    char buffer[bufsize];
    char *bstate;
    int err, failed;
    int n, retry;
    double swait;
    tbx_ns_timeout_t dt;
    tbx_ns_t *ns;
    apr_time_t await, sec, usec;

    *res_buffer = NULL;
    do {
        failed = 0;
        //** Make the host connection
        retry = 3;
        do {
            ns = tbx_ns_new();
            tbx_ns_sock_config(ns, -1);
            tbx_ns_timeout_set(&dt, 60, 0);
            err = tbx_ns_connect(ns, host, port, dt);
            if (err != 0) {
                tbx_ns_destroy(ns);
                printf("Can't connect to host!  host=%s port=%d  err=%d\n", host,
                       port, err);
                if (retry <= 0) {
                    printf("cmd_send: Aborting!\n");
                    return (NULL);
                } else {
                    printf("cmd_send: Sleeping for 1 second and retrying(%d).\n", retry);
                    sleep(1);
                    retry--;
                }
            }
        } while ((err != 0) && (retry > -1));

        //** Send the command
        dt = apr_time_now() + apr_time_make(timeout, 0);
        n = server_ns_write_block(ns, dt, cmd, strlen(cmd));
        if (n != NS_OK) {
            printf("cmd_send: Can't send the command!  host=%s port=%d  err=%d\n", host, port, n);
            tbx_ns_destroy(ns);
            return (NULL);
        }

        //** Get the result line
        tbx_ns_timeout_set(&dt, (timeout < 1) ? 1 : timeout, 0);
        n = server_ns_readline(ns, buffer, bufsize, dt);

        if (n == NS_OK) {
            n = atoi(tbx_stk_string_token(buffer, " ", &bstate, &err));
            if (n != IBP_OK) {
                if (n == IBP_E_OUT_OF_SOCKETS) {
                    swait = atof(tbx_stk_string_token(NULL, " ", &bstate, &err));
                    if (!(swait >= BUSY_WAIT_MIN)) swait = BUSY_WAIT_MIN;   //** Also catches NaN
                    if (swait > BUSY_WAIT_MAX) swait = BUSY_WAIT_MAX;
                    printf("Depot is busy. Sleeping for %lf sec and retrying.\n", swait);
                    tbx_ns_destroy(ns);
                    failed = 1;
                    sec = swait;
                    usec = (swait - sec) * 1000000;
                    await = apr_time_make(sec, usec);
//              printf("sec=" TT " usec=" TT "  await=" TT "\n", sec, usec,await);
                    apr_sleep(await);
                } else {
                    printf("Error %d returned!\n", n);
                    tbx_ns_destroy(ns);
                    return (NULL);
                }
            }
        } else {
            printf("cmd_send: No reply from the depot!  host=%s port=%d  err=%d\n", host, port, n);
            tbx_ns_destroy(ns);
            return (NULL);
        }
    } while (failed == 1);

    *res_buffer = tbx_stk_strdup(bstate);

    return (ns);
}
