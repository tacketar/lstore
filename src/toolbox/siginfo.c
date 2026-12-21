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

//*******************************************************************
//*******************************************************************

#define _log_module_index 110


#include <tbx/apr_pool_wrapper.h>
#include <apr_thread_mutex.h>
#include <apr_signal.h>
#include <apr_thread_proc.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#include "tbx/fmttypes.h"
#include "tbx/io.h"
#include "tbx/siginfo.h"
#include "tbx/stack.h"
#include "tbx/apr_wrapper.h"
#include "tbx/type_malloc.h"

#define MAX_SIG 65
char *_siginfo_name[MAX_SIG];
tbx_stack_t *_si_list[MAX_SIG];

apr_thread_mutex_t *_si_lock = NULL;
apr_pool_t *_si_pool = NULL;

//** The signal handler only writes the signal number to a pipe, so it takes no lock.  A handler waiting on a lock
//** deadlocked if a dump needed the thread it interrupted.  There are 2 pipes, each with a thread reading it:
//**    SI_DUMP  - The dumps from tbx_siginfo_install() and tbx_siginfo_handler_add()
//**    SI_CTL   - The callbacks from tbx_siginfo_signal_add(), like a shutdown request.  They have their own
//**               thread so a dump that's slow or stuck doesn't hold them up.
#define SI_DUMP 0
#define SI_CTL  1
int _si_pipe[2][2] = { { -1, -1 }, { -1, -1 } };   //** [SI_DUMP|SI_CTL][read end, write end]
apr_thread_t *_si_thread[2] = { NULL, NULL };  //** NULL if it isn't running
int _si_kind[MAX_SIG];  //** Which pipes the signal goes to: bits (1<<SI_DUMP) and (1<<SI_CTL).  Atomic
int _si_shutdown = 0;   //** Set once shutting down.  Atomic
int _si_active = 0;     //** Signal handlers running.  Atomic

tbx_stack_t *_si_ctl_list[MAX_SIG];       //** The tbx_siginfo_signal_add() callbacks
apr_thread_mutex_t *_si_ctl_lock = NULL;  //** Protects _si_ctl_list.  Held while the callbacks run

typedef struct {  //** A tbx_siginfo_signal_add() callback
    tbx_siginfo_signal_fn_t fn;
    void *arg;
} si_ctl_t;

static void siginfo_init();
void tbx_siginfo_handler(int sig);

typedef struct {  // ** info handler task
    tbx_siginfo_fn_t fn;
    void *arg;
} si_task_t;

// ***************************************************************
// tbx_siginfo_handler_add - Adds a routine to run when info is requested
// ***************************************************************

void tbx_siginfo_handler_add(int signal, tbx_siginfo_fn_t fn, void *arg)
{
    si_task_t *t;

    if (_si_pool == NULL) return;  //** Not installed or it's been shut down

    apr_thread_mutex_lock(_si_lock);

    tbx_type_malloc_clear(t, si_task_t, 1);
    t->fn = fn;
    t->arg = arg;
    tbx_stack_push(_si_list[signal], t);
    apr_thread_mutex_unlock(_si_lock);
}

// ***************************************************************
// tbx_siginfo_handler_remove - Removes a routine to run when info is requested
// ***************************************************************

void tbx_siginfo_handler_remove(int signal, tbx_siginfo_fn_t fn, void *arg)
{
    si_task_t *t;

    if (_si_pool == NULL) return;  //** Nothing hash been installed yet

    apr_thread_mutex_lock(_si_lock);
    tbx_stack_move_to_top(_si_list[signal]);
    while ((t = tbx_stack_get_current_data(_si_list[signal])) != NULL) {
        if ((t->fn == fn) && (t->arg == arg)) {
            tbx_stack_delete_current(_si_list[signal], 0, 1);
            break;
        }

        tbx_stack_move_down(_si_list[signal]);
    }
    apr_thread_mutex_unlock(_si_lock);

    return;
}

// ***************************************************************
// tbx_siginfo_trigger - Does a manual triggering of the signal.  The dump
//     file isn't opened through a symlink, and a new one is only readable
//     by its owner since the dump has the program's internal state.
// ***************************************************************

void tbx_siginfo_trigger(int signal, const char *fname)
{
    FILE *fd;
    si_task_t *t;
    int ofd;
    if ((signal < 1) || (signal > MAX_SIG)) return;
    if (_si_pool == NULL) return;  //** Not installed or it's been shut down

    apr_thread_mutex_lock(_si_lock);
    fd = NULL;
    ofd = tbx_io_open(fname, O_WRONLY|O_CREAT|O_TRUNC|O_NOFOLLOW|O_CLOEXEC, 0600);
    if (ofd != -1) {
        fd = fdopen(ofd, "w");
        if (fd == NULL) tbx_io_close(ofd);
    }
    if (fd == NULL) {
        log_printf(0, "Unable to dump info to %s for signal %d errno=%d\n", fname, signal, errno);
        goto failed;
    }

    tbx_stack_move_to_top(_si_list[signal]);
    while ((t = tbx_stack_get_current_data(_si_list[signal])) != NULL) {
        t->fn(t->arg, fd);
        tbx_stack_move_down(_si_list[signal]);
    }
    tbx_io_fclose(fd);

failed:
    apr_thread_mutex_unlock(_si_lock);
}

// ***************************************************************
// tbx_siginfo_signal_add - Runs fn(arg, signal) when the signal arrives.
//     It's run in a thread of ours, not in the signal handler, so it can
//     take locks and log.  No dump file is written.
// ***************************************************************

void tbx_siginfo_signal_add(int signal, tbx_siginfo_signal_fn_t fn, void *arg)
{
    si_ctl_t *t;

    if ((signal < 1) || (signal >= MAX_SIG)) return;
    if (!_si_pool) siginfo_init();

    apr_thread_mutex_lock(_si_ctl_lock);
    if (!_si_ctl_list[signal]) _si_ctl_list[signal] = tbx_stack_new();
    tbx_type_malloc_clear(t, si_ctl_t, 1);
    t->fn = fn;
    t->arg = arg;
    tbx_stack_push(_si_ctl_list[signal], t);

    //** Now send the signal our way
    __atomic_or_fetch(&(_si_kind[signal]), (1<<SI_CTL), __ATOMIC_SEQ_CST);
    apr_signal_unblock(signal);
    apr_signal(signal, tbx_siginfo_handler);
    apr_thread_mutex_unlock(_si_ctl_lock);
}

// ***************************************************************
// tbx_siginfo_signal_remove - Removes a tbx_siginfo_signal_add() callback.
//     If it's running this waits for it to finish.  The signal is still
//     caught afterwards.  It just does nothing if no callbacks are left.
// ***************************************************************

void tbx_siginfo_signal_remove(int signal, tbx_siginfo_signal_fn_t fn, void *arg)
{
    si_ctl_t *t;

    if ((signal < 1) || (signal >= MAX_SIG)) return;
    if (_si_pool == NULL) return;  //** Not installed or it's been shut down

    apr_thread_mutex_lock(_si_ctl_lock);
    if (_si_ctl_list[signal]) {
        tbx_stack_move_to_top(_si_ctl_list[signal]);
        while ((t = tbx_stack_get_current_data(_si_ctl_list[signal])) != NULL) {
            if ((t->fn == fn) && (t->arg == arg)) {
                tbx_stack_delete_current(_si_ctl_list[signal], 0, 1);
                break;
            }
            tbx_stack_move_down(_si_ctl_list[signal]);
        }
    }
    apr_thread_mutex_unlock(_si_ctl_lock);
}

// ***************************************************************
// siginfo_run_ctl - Runs the tbx_siginfo_signal_add() callbacks
// ***************************************************************

static void siginfo_run_ctl(int signal)
{
    si_ctl_t *t;

    apr_thread_mutex_lock(_si_ctl_lock);
    if (_si_ctl_list[signal]) {
        tbx_stack_move_to_top(_si_ctl_list[signal]);
        while ((t = tbx_stack_get_current_data(_si_ctl_list[signal])) != NULL) {
            t->fn(t->arg, signal);
            tbx_stack_move_down(_si_ctl_list[signal]);
        }
    }
    apr_thread_mutex_unlock(_si_ctl_lock);
}

// ***************************************************************
// siginfo_run_dump - Runs the dumps for the signal
// ***************************************************************

static void siginfo_run_dump(int signal)
{
    char fname[4096];

    //** Copy the name since tbx_siginfo_install() can replace it and free the old one
    apr_thread_mutex_lock(_si_lock);
    if (_siginfo_name[signal]) {
        snprintf(fname, sizeof(fname), "%s", _siginfo_name[signal]);
    } else {
        snprintf(fname, sizeof(fname), "/tmp/siginfo-%d.log", signal);
    }
    apr_thread_mutex_unlock(_si_lock);

    tbx_siginfo_trigger(signal, fname);
}

// ***************************************************************
// siginfo_thread - Reads the signals the handler queues on its pipe
//     and runs their dumps or callbacks.  Signals that arrive together
//     are handled once.  It quits when tbx_siginfo_shutdown() closes
//     the write end.
// ***************************************************************

static void *APR_THREAD_FUNC siginfo_thread(apr_thread_t *th, void *data)
{
    int kind = (int)(long)data;
    unsigned char buf[4096];
    int pending[MAX_SIG];
    ssize_t n;
    int i, sig;

    for (;;) {
        n = read(_si_pipe[kind][0], buf, sizeof(buf));
        if (__atomic_load_n(&_si_shutdown, __ATOMIC_SEQ_CST)) break;  //** Skip anything still queued
        if (n < 0) {
            if (errno == EINTR) continue;
            log_printf(0, "ERROR: siginfo pipe read failed! kind=%d errno=%d\n", kind, errno);
            break;
        }
        if (n == 0) break;

        memset(pending, 0, sizeof(pending));
        for (i=0; i<n; i++) {
            if ((buf[i] >= 1) && (buf[i] < MAX_SIG)) pending[buf[i]] = 1;
        }

        for (sig=1; sig<MAX_SIG; sig++) {
            if (!pending[sig]) continue;
            if (kind == SI_CTL) {
                siginfo_run_ctl(sig);
            } else {
                siginfo_run_dump(sig);
            }
        }

        //** Give anyone waiting for the lock, to add or remove a handler, a turn before we run them again.
        //** Otherwise a stream of signals keeps them waiting since we take the lock again as soon as we let it go.
        apr_sleep(apr_time_from_msec(10));
    }

    return(NULL);
}

// ***************************************************************
// tbx_siginfo_handler - Queues the signal for siginfo_thread.  It's
//     a signal handler so it only does async-signal-safe things.  No
//     locks, since the thread it interrupted might be one we need.
// ***************************************************************

void tbx_siginfo_handler(int sig)
{
    int err = errno;
    int kind, k;
    unsigned char c = sig;

    //** tbx_siginfo_shutdown() sets _si_shutdown and then checks _si_active.  We do the reverse so either we see
    //** it's shutting down and leave the pipes alone, or it sees us and waits before closing them.
    __atomic_add_fetch(&_si_active, 1, __ATOMIC_SEQ_CST);
    if ((__atomic_load_n(&_si_shutdown, __ATOMIC_SEQ_CST) == 0) && (sig >= 1) && (sig < MAX_SIG)) {
        kind = __atomic_load_n(&(_si_kind[sig]), __ATOMIC_SEQ_CST);
        for (k=0; k<2; k++) {
            if (kind & (1<<k)) {
                if (write(_si_pipe[k][1], &c, 1) != 1) {}  //** It doesn't block.  A full pipe means it's already queued
            }
        }
    }
    __atomic_sub_fetch(&_si_active, 1, __ATOMIC_SEQ_CST);
    errno = err;
}

// ***************************************************************
// siginfo_start - Makes the pipe and starts the thread for SI_DUMP or SI_CTL
// ***************************************************************

static void siginfo_start(int kind)
{
    int i;
    apr_status_t err;

    if (pipe(_si_pipe[kind]) != 0) {
        log_printf(0, "ERROR: Can't make the siginfo pipe! kind=%d errno=%d\n", kind, errno);
        _si_pipe[kind][0] = _si_pipe[kind][1] = -1;
        return;
    }
    for (i=0; i<2; i++) fcntl(_si_pipe[kind][i], F_SETFD, FD_CLOEXEC);
    fcntl(_si_pipe[kind][1], F_SETFL, fcntl(_si_pipe[kind][1], F_GETFL) | O_NONBLOCK);  //** So the handler never waits

    tbx_thread_create_warn(err, &(_si_thread[kind]), NULL, siginfo_thread, (void *)(long)kind, _si_pool);
    if (err != APR_SUCCESS) {  //** The signals are still trapped, but they're dropped since nothing reads the pipe
        log_printf(0, "ERROR: Can't start the siginfo thread! kind=%d\n", kind);
        _si_thread[kind] = NULL;
        close(_si_pipe[kind][0]); close(_si_pipe[kind][1]);
        _si_pipe[kind][0] = _si_pipe[kind][1] = -1;
        return;
    }
}

// ***************************************************************
// siginfo_init - Sets everything up.  Done by the first tbx_siginfo_install()
//     or tbx_siginfo_signal_add()
// ***************************************************************

static void siginfo_init()
{
    tbx_apr_pool_create(&_si_pool, NULL);
    apr_thread_mutex_create(&_si_lock, APR_THREAD_MUTEX_DEFAULT, _si_pool);
    apr_thread_mutex_create(&_si_ctl_lock, APR_THREAD_MUTEX_DEFAULT, _si_pool);
    __atomic_store_n(&_si_shutdown, 0, __ATOMIC_SEQ_CST);  //** In case it was shut down before
    siginfo_start(SI_DUMP);
    siginfo_start(SI_CTL);
}

// ***************************************************************
// tbx_siginfo_install - Installs the information signal handler
//    Can be called multiple times to change the signal and file name
// ***************************************************************

void tbx_siginfo_install(char *fname, int signal)
{
    if (!_si_pool) siginfo_init();

    if ((signal < 1) || (signal >= MAX_SIG)) return;

    apr_thread_mutex_lock(_si_lock);

    if (!_si_list[signal])  _si_list[signal] = tbx_stack_new();

    //** See if we just want to trap the signal and not overwrite any existing fname
    if ((fname == NULL) || (strcmp(fname, TBX_SIGINFO_ENABLE) != 0)) {
        if (_siginfo_name[signal]) tbx_free(_siginfo_name[signal]);
        _siginfo_name[signal] = fname;
    }
    __atomic_or_fetch(&(_si_kind[signal]), (1<<SI_DUMP), __ATOMIC_SEQ_CST);
    apr_signal_unblock(signal);
    apr_signal(signal, tbx_siginfo_handler);
    apr_thread_mutex_unlock(_si_lock);
}


// ***************************************************************
// tbx_siginfo_shutdown - Uninstalls and shuts down the siginfo
//     handler
// ***************************************************************

void tbx_siginfo_shutdown()
{
    int i, k;
    apr_status_t dummy;
    if (!_si_pool) return;

    //** Flag we're shutting down and ignore our signals from now on.  That covers every thread, unlike blocking
    //** them which only covers this one.  A handler that's already started sees the flag and does nothing, or
    //** we wait for it here.
    __atomic_store_n(&_si_shutdown, 1, __ATOMIC_SEQ_CST);
    for (i=1; i<MAX_SIG; i++) {
        if (__atomic_load_n(&(_si_kind[i]), __ATOMIC_SEQ_CST) != 0) apr_signal(i, SIG_IGN);
    }
    while (__atomic_load_n(&_si_active, __ATOMIC_SEQ_CST) > 0) apr_sleep(1000);

    //** Now nothing writes to the pipes.  Closing the write end wakes the thread, which quits after anything
    //** it's running.
    for (k=0; k<2; k++) {
        if (_si_pipe[k][1] != -1) close(_si_pipe[k][1]);
        if (_si_thread[k]) {
            apr_thread_join(&dummy, _si_thread[k]);
            _si_thread[k] = NULL;
        }
        if (_si_pipe[k][0] != -1) close(_si_pipe[k][0]);
        _si_pipe[k][0] = _si_pipe[k][1] = -1;
    }

    for (i=1; i<MAX_SIG; i++) {
        __atomic_store_n(&(_si_kind[i]), 0, __ATOMIC_SEQ_CST);
        if (_siginfo_name[i] != NULL) {
            tbx_free(_siginfo_name[i]);
            _siginfo_name[i] = NULL;
        }
        if (_si_ctl_list[i] != NULL) {  //** The callbacks are done with
            tbx_stack_free(_si_ctl_list[i], 1);
            _si_ctl_list[i] = NULL;
        }
    }

    tbx_apr_pool_destroy(_si_pool);
    _si_pool = NULL;  //** So a late tbx_siginfo_handler_remove() does nothing
    _si_lock = NULL;
    _si_ctl_lock = NULL;
}

// ***************************************************************
// siginfo_sample_fn - Sample info handler
// ***************************************************************

void siginfo_sample_fn(void *arg, FILE *fd)
{
    fprintf(fd, "This is a test\n");
}
