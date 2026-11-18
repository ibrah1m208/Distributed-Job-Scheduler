/*
 * net.c — see net.h
 */
#include "common/net.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#ifndef MSG_NOSIGNAL          /* macOS doesn't have it; use SO_NOSIGPIPE on the socket instead */
#define MSG_NOSIGNAL 0
#endif

int net_listen_tcp(uint16_t port, int backlog)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    /* Allow rebinding the port right after a restart (TIME_WAIT). */
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);

    struct sockaddr_in a = { .sin_family = AF_INET, .sin_addr.s_addr = htonl(INADDR_ANY), .sin_port = htons(port) };

    if (bind(fd, (struct sockaddr *)&a, sizeof a) < 0 ||
        listen(fd, backlog) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

int net_connect_tcp(const char *ip, uint16_t port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    struct sockaddr_in a = { .sin_family = AF_INET, .sin_port = htons(port) };

    if (inet_pton(AF_INET, ip, &a.sin_addr) != 1 ||
        connect(fd, (struct sockaddr *)&a, sizeof a) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

/* send() can write partially; loop until everything is sent. */
ssize_t send_all(int fd, const void *buf, size_t len)
{
#ifdef SO_NOSIGPIPE
    /* macOS: no MSG_NOSIGNAL, so disable SIGPIPE on the socket itself.
     * Done here so it also covers accept()ed sockets. */
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
    const char *p = buf;
    size_t sent = 0;

    while (sent < len) {
        ssize_t n = send(fd, p + sent, len - sent, MSG_NOSIGNAL);
        if (n < 0 && errno == EINTR) continue;   /* interrupted by a signal: retry */
        if (n <= 0) return -1;
        sent += n;
    }
    return sent;
}

/* recv() can read partially; loop until exactly len bytes arrive. */
ssize_t recv_exact(int fd, void *buf, size_t len)
{
    char *p = buf;
    size_t got = 0;

    while (got < len) {
        ssize_t n = recv(fd, p + got, len - got, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n == 0) return got == 0 ? 0 : -1;    /* peer closed: clean vs. truncated */
        if (n < 0) return -1;
        got += n;
    }
    return got;
}

int net_send_msg(int fd, uint16_t type, const void *payload, uint32_t len)
{
    msg_header_t h = { htonl(PROTO_MAGIC), htons(type), 0, htonl(len) };

    if (send_all(fd, &h, sizeof h) < 0) return -1;
    if (len > 0 && send_all(fd, payload, len) < 0) return -1;
    return 0;
}

int net_recv_msg(int fd, msg_header_t *hdr, void *payload, uint32_t max_len)
{
    ssize_t r = recv_exact(fd, hdr, sizeof *hdr);
    if (r <= 0) return r;                        /* 0 = closed, -1 = error */

    /* Header arrives in network byte order; convert to host order. */
    hdr->magic = ntohl(hdr->magic);
    hdr->type  = ntohs(hdr->type);
    hdr->len   = ntohl(hdr->len);

    if (hdr->magic != PROTO_MAGIC || hdr->len > max_len) return -1;

    if (hdr->len > 0 && recv_exact(fd, payload, hdr->len) <= 0)
        return -1;                               /* closed mid-message */
    return 1;
}

int net_set_nonblocking(int fd)
{
    int flags = fcntl(fd, F_GETFL);
    if (flags < 0) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0 ? -1 : 0;
}

int net_peer_ip(int fd, char *out, size_t out_len)
{
    struct sockaddr_in a;
    socklen_t alen = sizeof a;

    if (getpeername(fd, (struct sockaddr *)&a, &alen) < 0) return -1;
    return inet_ntop(AF_INET, &a.sin_addr, out, out_len) ? 0 : -1;
}