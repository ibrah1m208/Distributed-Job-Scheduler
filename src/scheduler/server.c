/*
 * server.c — see server.h
 */
#include "scheduler/server.h"
#include "common/log.h"
#include "common/net.h"
#include "scheduler/client_handler.h"
#include "scheduler/worker_handler.h"

#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#include <poll.h>
#include <arpa/inet.h>
#include <sys/time.h>
#include <stdint.h>

#define SERVER_BACKLOG 64
/* Max wait for the first message on a new connection. Generous because the
 * client connects FIRST and only then shows "Username:" (PDF order), so a
 * person is typing while we wait. Still bounded, so a silent peer can't hold
 * a thread + fd forever. */
#define HELLO_TIMEOUT_SEC  300

sched_config_t g_sched_cfg;

static int g_listen_fd = -1;
static volatile sig_atomic_t g_stop;

/* Set (secs > 0) or clear (secs == 0) the receive timeout on fd. */
static void set_recv_timeout(int fd, int secs)
{
    struct timeval tv = { .tv_sec = secs, .tv_usec = 0 };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
}

int server_init(const sched_config_t *cfg)
{
    g_listen_fd = net_listen_tcp(cfg->tcp_port, SERVER_BACKLOG);
    if (g_listen_fd<0) {
        log_line("SCHEDULER", "ERROR: cannot listen on port %u: %s", (unsigned)cfg->tcp_port, strerror(errno));
        return -1;
    }
    return 0;
}

/* Runs in its own detached thread so a slow/malicious peer that never sends
 * a hello cannot block the accept loop. */
static void *handshake_thread(void *arg)
{
    /* Keep SIGINT/SIGTERM on main only; this thread (and the handler it
     * becomes) must not have its blocking calls interrupted by them. */
    sigset_t stop_sigs;
    sigemptyset(&stop_sigs);
    sigaddset(&stop_sigs, SIGINT);
    sigaddset(&stop_sigs, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &stop_sigs, NULL);

    int fd = (int)(intptr_t)arg;
    char ip[INET_ADDRSTRLEN] = "?";
    net_peer_ip(fd, ip, sizeof ip);

    /* A silent peer would otherwise hold this thread + fd forever. */
    set_recv_timeout(fd, HELLO_TIMEOUT_SEC);

    msg_header_t h;
    union { msg_login_t login; msg_worker_register_t reg; } p;
    int r = net_recv_msg(fd, &h, &p, sizeof p);

    if (r == 0) {
        log_line("SCHEDULER", "%s closed before hello", ip);
    }
    else if (r < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            log_line("SCHEDULER", "%s sent no hello within %d s, dropping",
                     ip, HELLO_TIMEOUT_SEC);
        else
            log_line("SCHEDULER", "%s sent a bad message, dropping", ip);
    }
    else if (h.type == MSG_HELLO_CLIENT) {
        /* max_len only caught oversize; the hello must be exactly this size. */
        if (h.len != sizeof p.login) {
            log_line("SCHEDULER", "%s sent client hello with wrong size %u, dropping",
                     ip, (unsigned)h.len);
        } else {
            set_recv_timeout(fd, 0);   /* hello done: later reads may block */

            /* Network data: force NUL-termination before using it as a string. */
            p.login.username[USERNAME_MAX_LEN] = '\0';

            if (!proto_username_valid(p.login.username)) {
                /* The real client already checks this; anything else is refused. */
                log_line("SCHEDULER", "Rejected client from %s: invalid username", ip);
                msg_error_t e;
                memset(&e, 0, sizeof e);
                e.code = (int32_t)htonl((uint32_t)ERR_BAD_REQUEST);
                snprintf(e.msg, sizeof e.msg,
                         "Invalid username (1-%d chars: letters, digits, _ - .)", USERNAME_MAX_LEN);
                net_send_msg(fd, MSG_ERROR, &e, sizeof e);
            } else {
                /* This thread now IS the client's connection thread. */
                client_handler_run(fd, ip, p.login.username);
                return NULL;           /* handler owns fd and closed it */
            }
        }
    }
    else if (h.type == MSG_HELLO_WORKER) {
        if (h.len != sizeof p.reg) {
            log_line("SCHEDULER", "%s sent worker hello with wrong size %u, dropping",
                     ip, (unsigned)h.len);
        } else {
            set_recv_timeout(fd, 0);   /* hello done: later reads may block */

            /* Payload integers arrive in network byte order (see proto.h). */
            p.reg.cores  = ntohl(p.reg.cores);
            p.reg.ram_mb = ntohl(p.reg.ram_mb);
            p.reg.gpus   = ntohl(p.reg.gpus);

            /* This thread now IS the worker's connection thread. */
            worker_handler_run(fd, ip, &p.reg);
            return NULL;               /* handler owns fd and closed it */
        }
    }
    else {
        log_line("SCHEDULER", "%s sent unexpected first message type %u, dropping",
                 ip, (unsigned)h.type);
    }

    /* Every path that doesn't hand fd to a handler ends here. */
    close(fd);
    return NULL;
}

int server_run(void)
{
    log_line("SCHEDULER", "Listening for incoming connections...");
    int ret = 0;                                   /* function result: 0 = clean stop, -1 = fatal */

    while (!g_stop) {
        /* 1. Wait up to 1 s for a connection, so g_stop is checked regularly
         *    (portable: shutdown() doesn't reliably wake accept() on macOS). */
        struct pollfd p = { .fd = g_listen_fd, .events = POLLIN };
        int pr = poll(&p, 1, 1000);
        if (pr < 0) {
            if (errno == EINTR) continue;          /* signal arrived: re-check g_stop */
            log_line("SCHEDULER", "ERROR: poll failed: %s", strerror(errno));
            ret = -1;
            break;
        }
        if (pr == 0) continue;                     /* timeout, nothing to accept */

        /* 2. A connection is waiting: accept it. */
        int cfd = accept(g_listen_fd, NULL, NULL);
        if (cfd < 0) {
            if (g_stop) break;                     /* woken by server_stop() */
            if (errno == EINTR || errno == ECONNABORTED) continue;
            if (errno == EMFILE || errno == ENFILE) {
                /* Out of fds: only this accept thread pauses; existing
                 * handler threads keep running. */
                log_line("SCHEDULER", "accept: %s (retrying)", strerror(errno));
                sleep(1);
                continue;
            }
            log_line("SCHEDULER", "ERROR: accept failed: %s", strerror(errno));
            ret = -1;
            break;
        }

        /* 3. Hand the connection to its own detached thread. */
        pthread_t t;
        int err = pthread_create(&t, NULL, handshake_thread, (void *)(intptr_t)cfd);
        if (err != 0) {
            /* pthread_create returns the error code; it doesn't set errno. */
            log_line("SCHEDULER", "ERROR: cannot create connection thread: %s", strerror(err));
            close(cfd);
            continue;
        }
        pthread_detach(t);                         /* thread cleans up after itself */
    }

    int fd = g_listen_fd;
    g_listen_fd = -1;
    close(fd);
    return ret;
}

void server_stop(void)
{
    g_stop = 1;
    /* Wake poll()/accept() right away on Linux. On macOS this may do nothing,
     * but server_run's 1 s poll timeout catches g_stop anyway. */
    int fd = g_listen_fd;
    if (fd>=0)
        shutdown(fd, SHUT_RDWR);
}