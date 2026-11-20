/*
 * discovery.c — see discovery.h
 */
#include "common/discovery.h"
#include "common/log.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#define RESP_POLL_SEC  1    /* responder wakes this often to check g_resp_running */

/* ================================================================== */
/* Helpers                                                             */
/* ================================================================== */

/* Set a receive timeout so a blocked recvfrom() returns EAGAIN after secs. */
static void set_recv_timeout(int fd, int secs)
{
    struct timeval tv = { .tv_sec = secs, .tv_usec = 0 };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
}

/* Milliseconds on a monotonic clock (unaffected by system time changes). */
static long long now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* Parse "DCC_SCHEDULER <port>" (optional trailing '\n').
 * Strict: exact prefix, exactly one space, digits only, port in 1..65535.
 * Returns 0 and fills *port, or -1. */
static int parse_reply(const char *buf, uint16_t *port)
{
    size_t m = strlen(DISCOVERY_REPLY_MAGIC);

    if (strncmp(buf, DISCOVERY_REPLY_MAGIC, m) != 0 || buf[m] != ' ')
        return -1;

    const char *num = buf + m + 1;
    if (!isdigit((unsigned char)*num))        /* strtol would accept " 80" or "+80" */
        return -1;

    char *end;
    errno = 0;
    long v = strtol(num, &end, 10);
    if (*end == '\n') end++;
    if (errno || *end != '\0' || v < 1 || v > 65535)
        return -1;

    *port = (uint16_t)v;
    return 0;
}

/* True if the datagram is exactly "DCC_DISCOVER" (or with one trailing '\n',
 * which nc adds). Rejects "DCC_DISCOVERjunk". */
static int is_request(const char *buf, size_t n)
{
    size_t m = strlen(DISCOVERY_REQ_MAGIC);

    if (n == m + 1 && buf[m] == '\n') n = m;
    return n == m && memcmp(buf, DISCOVERY_REQ_MAGIC, m) == 0;
}

/* ================================================================== */
/* Requester                                                           */
/* ================================================================== */

int discovery_find_scheduler(uint16_t disc_port,
                             char *ip_out, size_t ip_len, uint16_t *port_out)
{
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return -1;

    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &one, sizeof one);

    /* Broadcast for the LAN, plus loopback: broadcast often doesn't come back
     * to the same machine (macOS, no network), so local testing stays reliable. */
    struct sockaddr_in dests[2];
    memset(dests, 0, sizeof dests);
    dests[0].sin_family      = AF_INET;
    dests[0].sin_port        = htons(disc_port);
    dests[0].sin_addr.s_addr = htonl(INADDR_BROADCAST);
    dests[1].sin_family      = AF_INET;
    dests[1].sin_port        = htons(disc_port);
    dests[1].sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    const char *req = DISCOVERY_REQ_MAGIC;
    size_t req_len  = strlen(req);

    /* DISCOVERY_RETRIES = total attempts (3 x 2 s = ~6 s worst case). */
    for (int attempt = 1; attempt <= DISCOVERY_RETRIES; attempt++) {
        /* A failed sendto (e.g. ENETUNREACH with Wi-Fi off) only costs this
         * destination; the attempt still waits for a reply from the other. */
        for (int i = 0; i < 2; i++)
            sendto(fd, req, req_len, 0, (struct sockaddr *)&dests[i], sizeof dests[i]);

        /* Hard per-attempt deadline: junk packets must not extend the wait. */
        long long deadline = now_ms() + DISCOVERY_TIMEOUT_SEC * 1000LL;

        for (;;) {
            long long left = deadline - now_ms();
            if (left <= 0) break;                 /* attempt timed out */

            struct pollfd p = { .fd = fd, .events = POLLIN };
            int pr = poll(&p, 1, (int)left);
            if (pr < 0 && errno == EINTR) continue;
            if (pr <= 0) break;                   /* timeout or error: next attempt */

            char buf[64];
            struct sockaddr_in from;
            socklen_t fromlen = sizeof from;

            /* poll said a datagram is waiting, so this doesn't block. */
            ssize_t n = recvfrom(fd, buf, sizeof buf - 1, 0,
                                 (struct sockaddr *)&from, &fromlen);
            if (n < 0) {
                if (errno == EINTR) continue;
                break;
            }
            buf[n] = '\0';

            uint16_t port;
            if (parse_reply(buf, &port) == 0 &&
                inet_ntop(AF_INET, &from.sin_addr, ip_out, ip_len)) {
                *port_out = port;
                close(fd);
                return 0;
            }
        }
    }

    close(fd);
    return -1;
}

int discovery_resolve(uint16_t disc_port,
                      const char *fallback_ip, uint16_t fallback_port,
                      const char *tag,
                      char *ip_out, size_t ip_len, uint16_t *port_out)
{
    log_line(tag, "Looking for scheduler via UDP discovery (port %u)...", (unsigned)disc_port);

    if (discovery_find_scheduler(disc_port, ip_out, ip_len, port_out) == 0) {
        log_line(tag, "Scheduler found at %s:%u.", ip_out, (unsigned)*port_out);
        return 0;
    }

    if (fallback_ip) {
        log_line(tag, "No discovery reply, using fallback %s:%u.",
                 fallback_ip, (unsigned)fallback_port);
        snprintf(ip_out, ip_len, "%s", fallback_ip);   /* bounded copy */
        *port_out = fallback_port;
        return 0;
    }

    log_line(tag, "No discovery reply and no fallback address given.");
    return -1;
}

/* ================================================================== */
/* Responder (scheduler)                                               */
/* ================================================================== */

static int                   g_resp_fd = -1;
static uint16_t              g_resp_tcp_port;
static pthread_t             g_resp_thread;
static volatile sig_atomic_t g_resp_running;
static int                   g_resp_started;   /* thread exists: stop() may join it */

/* Answers each DCC_DISCOVER with "DCC_SCHEDULER <tcp_port>". Wakes every
 * RESP_POLL_SEC (recv timeout) to check g_resp_running, because closing or
 * shutting down a UDP socket doesn't reliably wake recvfrom(). */
static void *responder_thread(void *arg)
{
    (void)arg;

    while (g_resp_running) {
        char buf[64];
        struct sockaddr_in from;
        socklen_t fromlen = sizeof from;

        ssize_t n = recvfrom(g_resp_fd, buf, sizeof buf, 0,
                             (struct sockaddr *)&from, &fromlen);
        if (n < 0) {
            /* Timeout or signal: loop back and re-check g_resp_running. */
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
                continue;
            log_line(NULL, "ERROR: discovery recvfrom failed: %s", strerror(errno));
            break;
        }

        if (!is_request(buf, (size_t)n))
            continue;                          /* junk: no reply */

        char reply[32];
        int reply_len = snprintf(reply, sizeof reply, DISCOVERY_REPLY_MAGIC " %u",
                                 (unsigned)g_resp_tcp_port);
        sendto(g_resp_fd, reply, (size_t)reply_len, 0, (struct sockaddr *)&from, fromlen);
    }
    return NULL;
}

int discovery_responder_start(uint16_t disc_port, uint16_t tcp_port)
{
    g_resp_fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (g_resp_fd < 0) {
        log_line(NULL, "ERROR: discovery socket: %s", strerror(errno));
        return -1;
    }

    /* Allow an immediate rebind after a restart. */
    int one = 1;
    setsockopt(g_resp_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
#ifdef SO_REUSEPORT
    setsockopt(g_resp_fd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof one);
#endif
    set_recv_timeout(g_resp_fd, RESP_POLL_SEC);

    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family      = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    a.sin_port        = htons(disc_port);

    if (bind(g_resp_fd, (struct sockaddr *)&a, sizeof a) < 0) {
        log_line(NULL, "ERROR: cannot bind discovery UDP port %u: %s",
                 (unsigned)disc_port, strerror(errno));
        close(g_resp_fd);
        g_resp_fd = -1;
        return -1;
    }

    g_resp_tcp_port = tcp_port;
    g_resp_running  = 1;

    /* SIGINT/SIGTERM are already blocked by main, so this thread inherits that. */
    int err = pthread_create(&g_resp_thread, NULL, responder_thread, NULL);
    if (err != 0) {
        log_line(NULL, "ERROR: cannot start discovery thread: %s", strerror(err));
        g_resp_running = 0;
        close(g_resp_fd);
        g_resp_fd = -1;
        return -1;
    }

    g_resp_started = 1;
    return 0;
}

void discovery_responder_stop(void)
{
    if (!g_resp_started)            /* start failed or never called: nothing to join */
        return;

    g_resp_running = 0;
    pthread_join(g_resp_thread, NULL);   /* returns within ~RESP_POLL_SEC */

    /* Close only after the thread has exited, so it never uses a closed fd. */
    close(g_resp_fd);
    g_resp_fd = -1;
    g_resp_started = 0;
}