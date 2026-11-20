/*
 * discovery.c — see discovery.h
 */
#include "common/discovery.h"
#include "common/log.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

/* ================================================================== */
/* Requester                                                           */
/* ================================================================== */

int discovery_find_scheduler(uint16_t disc_port,
                             char *ip_out, size_t ip_len, uint16_t *port_out)
{
    /* TODO:
     *  fd = socket(AF_INET, SOCK_DGRAM, 0)
     *  setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &one, ...)
     *  struct timeval tv = { DISCOVERY_TIMEOUT_SEC, 0 };
     *  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv)
     *  dest = { AF_INET, htons(disc_port), INADDR_BROADCAST (255.255.255.255) }
     *
     *  for (attempt = 1; attempt <= DISCOVERY_RETRIES; attempt++) {
     *      sendto(fd, DISCOVERY_REQ_MAGIC, strlen(...), 0, &dest, ...)
     *      loop:
     *        n = recvfrom(fd, buf, sizeof buf - 1, 0, &from, &fromlen)
     *        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) -> timeout, next attempt
     *        buf[n] = '\0';
     *        if (sscanf(buf, DISCOVERY_REPLY_MAGIC " %hu", port_out) == 1) {
     *            inet_ntop(AF_INET, &from.sin_addr, ip_out, ip_len);
     *            close(fd); return 0;
     *        }
     *        (ignore junk / other replies and keep waiting)
     *  }
     *  close(fd); return -1;
     *
     *  Hint: broadcast to 255.255.255.255 sometimes doesn't loop back on macOS;
     *        you may also want to try 127.0.0.1 for local testing.
     */
    (void)disc_port; (void)ip_out; (void)ip_len; (void)port_out;
    return -1;
}

int discovery_resolve(uint16_t disc_port,
                      const char *fallback_ip, uint16_t fallback_port,
                      const char *tag,
                      char *ip_out, size_t ip_len, uint16_t *port_out)
{
    /* TODO:
     *  log_line(tag, "Looking for scheduler via UDP discovery (port %u)...", disc_port);
     *  if (discovery_find_scheduler(...) == 0) {
     *      log_line(tag, "Scheduler found at %s:%u.", ip_out, *port_out);
     *      return 0;
     *  }
     *  if (fallback_ip) {
     *      log_line(tag, "No discovery reply, using fallback %s:%u", fallback_ip, fallback_port);
     *      copy fallback into ip_out / port_out; return 0;
     *  }
     *  log_line(tag, "No discovery reply and no fallback address given.");
     *  return -1;
     */
    (void)disc_port; (void)fallback_ip; (void)fallback_port; (void)tag;
    (void)ip_out; (void)ip_len; (void)port_out;
    return -1;
}

/* ================================================================== */
/* Responder (scheduler)                                               */
/* ================================================================== */

static int          g_resp_fd = -1;
static uint16_t     g_resp_tcp_port;
static pthread_t    g_resp_thread;
static volatile int g_resp_running;

static void *responder_thread(void *arg)
{
    (void)arg;
    /* TODO:
     *  while (g_resp_running) {
     *      n = recvfrom(g_resp_fd, buf, sizeof buf - 1, 0, &from, &fromlen);
     *      if (n < 0) { if (errno == EINTR) continue; break; }
     *      buf[n] = '\0';
     *      if (strncmp(buf, DISCOVERY_REQ_MAGIC, strlen(DISCOVERY_REQ_MAGIC)) != 0) continue;
     *      reply_len = snprintf(reply, sizeof reply, DISCOVERY_REPLY_MAGIC " %u", g_resp_tcp_port);
     *      sendto(g_resp_fd, reply, reply_len, 0, &from, fromlen);
     *  }
     */
    return NULL;
}

int discovery_responder_start(uint16_t disc_port, uint16_t tcp_port)
{
    /* TODO:
     *  g_resp_fd = socket(AF_INET, SOCK_DGRAM, 0)
     *  setsockopt(SO_REUSEADDR); #ifdef SO_REUSEPORT setsockopt(SO_REUSEPORT) #endif
     *  bind to INADDR_ANY:disc_port
     *  g_resp_tcp_port = tcp_port; g_resp_running = 1;
     *  pthread_create(&g_resp_thread, NULL, responder_thread, NULL)
     *  return 0;
     */
    (void)disc_port; (void)tcp_port;
    (void)responder_thread; (void)g_resp_thread; (void)g_resp_tcp_port;
    return -1;
}

void discovery_responder_stop(void)
{
    /* TODO: g_resp_running = 0; shutdown()/close(g_resp_fd) to unblock recvfrom;
     *       pthread_join(g_resp_thread, NULL); */
    (void)g_resp_running; (void)g_resp_fd;
}