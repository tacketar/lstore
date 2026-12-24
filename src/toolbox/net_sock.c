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

//*********************************************************************
//*********************************************************************

#define _log_module_index 120

#include <apr.h>
#include <apr_errno.h>
#include <apr_network_io.h>
#include <apr_poll.h>
#include <apr_portable.h>
#include <apr_time.h>
#include <arpa/inet.h>
#include <limits.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <string.h>
#include <stdlib.h>
#include <sys/errno.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <unistd.h>

#include "net_sock.h"
#include "network.h"
#include "tbx/assert_result.h"
#include <tbx/dns_cache.h>
#include "tbx/fmttypes.h"
#include "tbx/log.h"
#include "transfer_buffer.h"
#include <tbx/type_malloc.h>
#include <tbx/io.h>

//#define SOCK_DEFAULT_TIMEOUT 1000*1000
#define SOCK_DEFAULT_TIMEOUT (100*1000)
#define SOCK_ACCEPT_TIMEOUT 1000   //** 1ms.  See sock_accept()
#define SOCK_ACCEPT_BACKOFF (100*1000)  //** 100ms.  See sock_accept()
#define SOCK_WAIT_READ  POLLIN
#define SOCK_WAIT_WRITE POLLOUT

//*********************************************************************
// sock_set_peer - Gets the remote sockets hostname
//*********************************************************************

void sock_set_peer(net_sock_t *nsock, char *address, int add_size)
{
    tbx_net_sock_t *sock = (tbx_net_sock_t *)nsock;
    socklen_t alen;
    struct sockaddr_in sa;

    address[0] = '\0';
    if (sock == NULL) return;
    if (sock->fd == -1) return;

    alen = sizeof(sa);
    if (getpeername(sock->fd, (struct sockaddr *)&sa, &alen) != 0) return;
    inet_ntop(AF_INET, &sa.sin_addr, address, add_size);

    return;
}

//*********************************************************************
//  sock_status - Returns 1 if the socket is connected and 0 otherwise
//*********************************************************************

int sock_status(net_sock_t *nsock)
{
    tbx_net_sock_t *sock = (tbx_net_sock_t *)nsock;
    if (sock == NULL) return(0);

    return(1);
}

//*********************************************************************
//  sock_close - Base socket close call
//*********************************************************************

int sock_close(net_sock_t *nsock)
{
    tbx_net_sock_t *sock = (tbx_net_sock_t *)nsock;

    if (sock == NULL) return(0);

    if (sock->fd != -1) tbx_io_close(sock->fd);

    tbx_free(sock);

    return(0);
}

//*********************************************************************
// sock_io_wait - Waits up to tm for the socket to be ready.  poll() takes ms, so the wait is at least 1ms and at
//     most INT_MAX ms.  A negative one waits 1ms.
//*********************************************************************

int sock_io_wait(tbx_net_sock_t *sock, tbx_ns_timeout_t tm, int mode)
{
    struct pollfd pfd;
    int state, dt, err;
    apr_time_t ms;

    apr_time_t start = apr_time_now();
    double ddt;

    ms = tm / 1000;
    if (ms < 1) {          //** poll() would wait forever on a negative one
        dt = 1;
    } else if (ms > INT_MAX) {
        dt = INT_MAX;
    } else {
        dt = ms;
    }
    pfd.fd = sock->fd;
    pfd.events = mode;

    do {
        state = tbx_io_poll(&pfd, 1, dt);
    } while ((state == -1) && (errno == EINTR));
    err = (state < 0) ? errno : 0;  //** Before the log call can change it

    ddt = apr_time_now() - start;
    ddt /= (1.0*APR_USEC_PER_SEC);
    log_printf(10, "sock_io_wait: fd=%d tm=" TT " mode=%d state=%d errno=%d dt=%lf\n", pfd.fd, tm, mode, state, err, ddt);

    if (state > 0) {
        return(1);
    } else if (state == 0) {
        return(0);
    }

    return(err);
}

//*********************************************************************
// my_read - One readv() into buf at pos.  count gets how many came.  Returns APR_SUCCESS, APR_TIMEUP if nothing
//     came, APR_EINVAL if buf has nothing at pos to read into, or readv()'s errno.
//*********************************************************************

apr_status_t my_read(tbx_net_sock_t *sock, tbx_tbuf_t *buf, apr_size_t pos, apr_size_t len, apr_size_t *count)
{
    ssize_t n;
    tbx_tbuf_var_t tbv;

    int leni, ni, nbi;

    tbx_tbuf_var_init(&tbv);

    do {
        tbv.nbytes = len;
        if (tbx_tbuf_next(buf, pos, &tbv) != TBUFFER_OK) {  //** The buffer has nothing there to read into
            log_printf(0, "ERROR: s->fd=%d the buffer has nothing at pos=%zu len=%zu\n", sock->fd, (size_t)pos, (size_t)len);
            *count = 0;
            return(APR_EINVAL);
        }
        if (tbv.n_iov > IOV_MAX) tbv.n_iov = IOV_MAX;  //** Make sure we don't have to many entries
        n = tbx_io_readv(sock->fd, tbv.buffer, tbv.n_iov);
        leni=tbv.buffer[0].iov_len;
        ni = n;
        nbi = tbv.nbytes;
        log_printf(10, "my_read: s->fd=%d  readv()=%d errno=%d nio=%d iov[0].len=%d nbytes=%d\n", sock->fd, ni, errno, tbv.n_iov, leni, nbi);
    } while ((n==-1) && (errno==EINTR));

    if (n==-1) {
        *count = 0;
        if (errno == EAGAIN) {
            return(APR_TIMEUP);
        } else {
            return(errno);
        }
    }

    *count = n;
    if (n == 0) return(APR_TIMEUP);

    return(APR_SUCCESS);
}

//*********************************************************************
// my_write - One writev() from buf at bpos.  count gets how many went.  Returns APR_SUCCESS, APR_TIMEUP if nothing
//     went, APR_EINVAL if buf has nothing at bpos to write, or writev()'s errno.
//*********************************************************************

apr_status_t my_write(tbx_net_sock_t *sock, tbx_tbuf_t *buf, apr_size_t bpos, apr_size_t len, apr_size_t *count)
{
    ssize_t n;
    tbx_tbuf_var_t tbv;

    int leni, ni;
    apr_time_t start = apr_time_now();
    double dt;

    tbx_tbuf_var_init(&tbv);

    do {
        tbv.nbytes = len;
        if (tbx_tbuf_next(buf, bpos, &tbv) != TBUFFER_OK) {  //** The buffer has nothing there to write
            log_printf(0, "ERROR: s->fd=%d the buffer has nothing at bpos=%zu len=%zu\n", sock->fd, (size_t)bpos, (size_t)len);
            *count = 0;
            return(APR_EINVAL);
        }
        if (tbv.n_iov > IOV_MAX) tbv.n_iov = IOV_MAX;  //** Make sure we don't have to many entries
        n = tbx_io_writev(sock->fd, tbv.buffer, tbv.n_iov);
        leni=tbv.buffer->iov_len;
        ni = n;
        log_printf(10, "s->fd=%d  writev()=%d errno=%d nio=%d iov[0].len=%d\n", sock->fd, ni, errno, tbv.n_iov, leni);
    } while ((n==-1) && (errno==EINTR));

    dt = apr_time_now() - start;
    dt /= (1.0*APR_USEC_PER_SEC);
    log_printf(10, "dt=%lf\n", dt);

    if (n==-1) {
        *count = 0;
        if (errno == EAGAIN) {
            return(APR_TIMEUP);
        } else {
            return(errno);
        }
    }

    *count = n;
    if (n == 0) return(APR_TIMEUP);

    return(APR_SUCCESS);
}


//*********************************************************************
//  sock_write
//*********************************************************************

long int sock_write(net_sock_t *nsock, tbx_tbuf_t *buf, size_t bpos, size_t len, tbx_ns_timeout_t tm)
{
    int err, ewait; // eno;
    apr_size_t nbytes;
    tbx_net_sock_t *sock = (tbx_net_sock_t *)nsock;

    if (sock == NULL) return(-1);   //** If closed return
    if (sock->fd == -1) return(-1);

    err = my_write(sock, buf, bpos, len, &nbytes);
    if (err == APR_EINVAL) return(-1);  //** The buffer can't supply it, or writev() said the pieces are bad.  Waiting won't help
    if (err != APR_SUCCESS) {
        ewait = sock_io_wait(sock, tm, SOCK_WAIT_WRITE);
        my_write(sock, buf, bpos, len, &nbytes);
        if ((ewait == 1) && (nbytes < 1)) nbytes = -1;
    }

    return(nbytes);
}

//*********************************************************************
//  sock_read
//*********************************************************************

long int sock_read(net_sock_t *nsock, tbx_tbuf_t *buf, size_t bpos, size_t len, tbx_ns_timeout_t tm)
{
    int err, ewait; // eno;
    apr_size_t nbytes;
    tbx_net_sock_t *sock = (tbx_net_sock_t *)nsock;

    if (sock == NULL) return(-1);   //** If closed return
    if (sock->fd == -1) return(-1);

    err = my_read(sock, buf, bpos, len, &nbytes);
    if (err == APR_EINVAL) return(-1);  //** The buffer can't hold it, or readv() said the pieces are bad.  Waiting won't help
    if (err != APR_SUCCESS) {
        ewait = sock_io_wait(sock, tm, SOCK_WAIT_READ);
        my_read(sock, buf, bpos, len, &nbytes);
        if ((ewait == 1) && (nbytes < 1)) nbytes = -1;
    }

    return(nbytes);
}

//*********************************************************************
// sock_timeout_set -Sets the socket timeout
//*********************************************************************

int sock_timeout_set(tbx_net_sock_t *sock, tbx_ns_timeout_t timeout)
{
    struct timeval tm;
    tm.tv_sec = apr_time_sec(timeout);
    tm.tv_usec = apr_time_usec(timeout);

    if (setsockopt(sock->fd, SOL_SOCKET, SO_RCVTIMEO, (char *)&tm, sizeof(tm)) < 0) return(-1);
    if (setsockopt(sock->fd, SOL_SOCKET, SO_SNDTIMEO, (char *)&tm, sizeof(tm)) < 0) return(-1);

    return(0);
}

//*********************************************************************
// sock_nodelay - Turns off Nagle's algorithm.  Replies and commands are often sent in several writes and
//     Nagle holds back the last one until the first is ACKed, which the other side delays by up to 40ms.
//     A failure only costs speed so it's just logged.
//*********************************************************************

static void sock_nodelay(int fd)
{
    int one = 1;

    if (setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)) != 0) {
        log_printf(1, "WARNING: Unable to set TCP_NODELAY fd=%d errno=%d\n", fd, errno);
    }
}

//*********************************************************************
// sock_connect - Creates a connection to a remote host.  The socket is close-on-exec, so a program this one runs
//     doesn't hold the connection open, and has TCP_NODELAY set.
//*********************************************************************

int sock_connect(net_sock_t *nsock, const char *hostname, int port, tbx_ns_timeout_t timeout)
{
    tbx_net_sock_t *sock = (tbx_net_sock_t *)nsock;
    tbx_ns_timeout_t tm;
    struct sockaddr_in sa;
    int flags;

    if (sock == NULL) return(-1);   //** If NULL exit

    if (sock->fd != -1) tbx_io_close(sock->fd);

    sock->fd = -1;

    log_printf(20, "hostname=%s:%d to=" TT "\n", hostname, port, timeout);

    if ((sock->fd = socket(AF_INET, SOCK_STREAM|SOCK_CLOEXEC, 0)) < 0) return(-1);

    log_printf(20, "hostname=%s:%d sock->fd=%d\n", hostname, port, sock->fd);

    memset(&sa, 0, sizeof(sa));
    sa.sin_family = AF_INET;
    sa.sin_port = htons(port);
    if (tbx_dnsc_lookup(hostname, (char *)&sa.sin_addr, NULL) != 0) goto fail;

    sock_timeout_set(sock, timeout);

    if (sock->tcpsize > 0) {
        if (setsockopt(sock->fd, SOL_SOCKET, SO_SNDBUF, (char *)&sock->tcpsize, sizeof(sock->tcpsize)) < 0) goto fail;
        if (setsockopt(sock->fd, SOL_SOCKET, SO_RCVBUF, (char *)&sock->tcpsize, sizeof(sock->tcpsize)) < 0) goto fail;
    }

    if (connect(sock->fd, &sa, sizeof(sa)) == -1) goto fail;
    sock_nodelay(sock->fd);

    flags = tbx_io_fcntl(sock->fd, F_GETFL, 0);
    if (flags < 0) goto fail;
    flags = flags|O_NONBLOCK;
    if (tbx_io_fcntl(sock->fd, F_SETFL, flags) == -1) goto fail;

    tbx_ns_timeout_set(&tm, 0, SOCK_DEFAULT_TIMEOUT);
    sock_timeout_set(sock, tm);  //** Technically this is overkill since we have non-blocking I/O with timed waits before ops.

    log_printf(20, "SUCCESS host=%s\n", hostname);
    return(0);

fail:
    log_printf(20, "FAIL host=%s errno=%d\n", hostname, errno);
    tbx_io_close(sock->fd);
    sock->fd = -1;
    return(-1);
}

//*********************************************************************
// sock_connection_request - Waits for a connection request or times out
//     If a request is made then 1 is returned otherwise 0 for timeout.
//     -1 signifies an error.
//     timeout is in seconds
//*********************************************************************

int sock_connection_request(net_sock_t *nsock, int timeout)
{
    tbx_net_sock_t *sock = (tbx_net_sock_t *)nsock;
    struct pollfd pfd;

    if (sock == NULL) return(-1);

    pfd.fd = sock->fd;
    pfd.events = POLLIN;
    pfd.revents = 0;

    return(tbx_io_poll(&pfd, 1, timeout*1000));

}

//*********************************************************************
//  sock_accept - Accepts a socket request.  The new socket is close-on-exec, so a program this one runs doesn't hold
//     the connection open, and has TCP_NODELAY set.  Returns NULL if the accept fails.  If that's because there are no fds or memory free,
//     the connection is still waiting, and the monitor thread would report it again at once, so it waits
//     SOCK_ACCEPT_BACKOFF first.
//*********************************************************************

net_sock_t *sock_accept(net_sock_t *nsock)
{
    tbx_ns_timeout_t tm;
    tbx_net_sock_t *psock = (tbx_net_sock_t *)nsock;
    tbx_net_sock_t *sock;
    int err;

    tbx_type_malloc_clear(sock, tbx_net_sock_t, 1);

    sock->tcpsize = psock->tcpsize;

    sock->fd = accept4(psock->fd, NULL, NULL, SOCK_CLOEXEC);
    if (sock->fd == -1) {
        err = errno;
        tbx_free(sock);
        log_printf(0, "ERROR with apr_socket_accept err=%d\n", err);
        if ((err == EMFILE) || (err == ENFILE) || (err == ENOBUFS) || (err == ENOMEM)) apr_sleep(SOCK_ACCEPT_BACKOFF);
        return(NULL);
    }
    sock_nodelay(sock->fd);

    //** The accepted socket blocks.  sock_timeout_set() sets SO_RCVTIMEO and SO_SNDTIMEO, so a read or write that
    //** can't go waits this long in readv() or writev(), before and after sock_io_wait() does the real waiting.
    //** So it's kept short.
    tbx_ns_timeout_set(&tm, 0, SOCK_ACCEPT_TIMEOUT);
    sock_timeout_set(sock, tm);

    return(sock);
}

//*********************************************************************
//  sock_bind - Binds a socket to the requested port.  The socket is close-on-exec, so a program this one runs
//     doesn't hold the port, which would keep a restarted server from binding it.
//*********************************************************************

int sock_bind(net_sock_t *nsock, char *address, int port)
{
    tbx_net_sock_t *sock = (tbx_net_sock_t *)nsock;
    int flags;
    struct sockaddr_in sa;

    if (sock == NULL) return(-1);   //** If NULL exit

    if (sock->fd != -1) tbx_io_close(sock->fd);

    sock->fd = -1;

    log_printf(10, "host=%s:%d\n", address, port);

    if ((sock->fd = socket(AF_INET, SOCK_STREAM|SOCK_CLOEXEC, 0)) < 0) return(-1);

    memset(&sa, 0, sizeof(sa));
    sa.sin_family = AF_INET;
    sa.sin_port = htons(port);

    if (tbx_dnsc_lookup(address, (char *)&sa.sin_addr, NULL) != 0) goto fail;

    flags = tbx_io_fcntl(sock->fd, F_GETFL, 0);
    if (flags < 0) goto fail;
    flags = flags|O_NONBLOCK;
    if (tbx_io_fcntl(sock->fd, F_SETFL, flags) == -1) goto fail;

    flags = 1;
    if (setsockopt(sock->fd, SOL_SOCKET, SO_REUSEADDR, &flags, sizeof(int)) < 0) goto fail;


    if (sock->tcpsize > 0) {
        if (setsockopt(sock->fd, SOL_SOCKET, SO_SNDBUF, (char *)&sock->tcpsize, sizeof(sock->tcpsize)) < 0) goto fail;
        if (setsockopt(sock->fd, SOL_SOCKET, SO_RCVBUF, (char *)&sock->tcpsize, sizeof(sock->tcpsize)) < 0) goto fail;
    }


    if (bind(sock->fd, &sa, sizeof(sa)) != 0) goto fail;

    return(0);

fail:
    tbx_io_close(sock->fd);
    sock->fd = -1;
    return(-1);
}

//*********************************************************************
//  sock_listen
//*********************************************************************

int sock_listen(net_sock_t *nsock, int max_pending)
{
    tbx_net_sock_t *sock = (tbx_net_sock_t *)nsock;

    if (sock == NULL) return(1);

    if (listen(sock->fd, max_pending) != 0) return(-1);

    return(0);
}

//*********************************************************************
// sock_native_fd - Returns the socket's fd, or -1 if there isn't one
//*********************************************************************

int sock_native_fd(net_sock_t *nsock)
{
    tbx_net_sock_t *sock = (tbx_net_sock_t *)nsock;

    if (sock == NULL) return(-1);

    return(sock->fd);
}


//*********************************************************************
// tbx_ns_sock_config - Configure the connection to use standard sockets.  A socket the stream already has is closed
//     first.
//*********************************************************************

void tbx_ns_sock_config(tbx_ns_t *ns, int tcpsize)
{
    tbx_net_sock_t *sock;

    log_printf(10, "ns_config_sock: ns=%d\n", ns->id);

    //** _ns_init() drops the socket and the encryption state so free them first
    if (ns->enc) tbx_free(ns->enc);
    if ((ns->sock != NULL) && (ns->close != NULL)) ns->close(ns->sock);

    _ns_init(ns, 0);

    ns->sock_type = NS_TYPE_SOCK;
    tbx_type_malloc_clear(sock, tbx_net_sock_t, 1);
    ns->sock = (tbx_net_sock_t *)sock;

    sock->fd = -1;
    sock->tcpsize = tcpsize;
    ns->native_fd = sock_native_fd;
    ns->connect = sock_connect;
    ns->sock_status = sock_status;
    ns->set_peer = sock_set_peer;
    ns->close = sock_close;
    ns->read = sock_read;
    ns->write = sock_write;
    ns->accept = sock_accept;
    ns->bind = sock_bind;
    ns->listen = sock_listen;
    ns->connection_request = sock_connection_request;
}

