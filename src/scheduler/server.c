/*
 * server.c — see server.h
 */
#include "scheduler/server.h"
#include "common/log.h"
#include "common/net.h"
/* TODO: #include "scheduler/client_handler.h"
 *       #include "scheduler/worker_handler.h"  once those exist. */

#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define SERVER_BACKLOG 64

sched_config_t g_sched_cfg;

static int                   g_listen_fd = -1;
static volatile sig_atomic_t g_stop;

int server_init(const sched_config_t *cfg)
{
    /* TODO:
     *  g_listen_fd = net_listen_tcp(cfg->tcp_port, SERVER_BACKLOG);
     *  if (g_listen_fd < 0) { log_line("SCHEDULER", "bind/listen on %u failed: %s", ...); return -1; }
     *  signal(SIGPIPE, SIG_IGN);   // a dead client/worker must not kill the scheduler
     */
    (void)cfg;
    return -1;
}

/* Runs in its own detached thread so a slow/malicious peer that never sends
 * a hello cannot block the accept loop. */
static void *handshake_thread(void *arg)
{
    int fd = (int)(intptr_t)arg;
    (void)fd;
    /* TODO:
     *  msg_header_t h; union { msg_login_t login; msg_worker_register_t reg; } p;
     *  int r = net_recv_msg(fd, &h, &p, sizeof p);
     *  if (r <= 0) { close(fd); return NULL; }
     *  switch (h.type) {
     *  case MSG_HELLO_CLIENT:  client_handler_run(fd, &p.login);   break;  // owns fd now
     *  case MSG_HELLO_WORKER:  worker_handler_run(fd, &p.reg);     break;  // owns fd now
     *  default:                close(fd);
     *  }
     *  (Simplest: run the handler loop right here in this thread — this thread
     *   then IS the per-connection thread.)
     */
    return NULL;
}

int server_run(void)
{
    log_line("SCHEDULER", "Listening for incoming connections...");

    /* TODO:
     *  while (!g_stop) {
     *      int cfd = accept(g_listen_fd, NULL, NULL);
     *      if (cfd < 0) { if (errno == EINTR) continue; log + break; }
     *      pthread_t t;
     *      if (pthread_create(&t, NULL, handshake_thread, (void *)(intptr_t)cfd) != 0) {
     *          close(cfd); continue;
     *      }
     *      pthread_detach(t);
     *  }
     *  close(g_listen_fd);
     */
    (void)handshake_thread;
    return 0;
}

void server_stop(void)
{
    g_stop = 1;
    /* TODO: shutdown(g_listen_fd, SHUT_RDWR) so the blocking accept() returns. */
    (void)g_listen_fd;
}