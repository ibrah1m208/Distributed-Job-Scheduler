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
    /* TODO:
     *  fd = socket(AF_INET, SOCK_STREAM, 0)
     *  setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one)
     *  struct sockaddr_in a = { .sin_family = AF_INET,
     *                           .sin_addr.s_addr = htonl(INADDR_ANY),
     *                           .sin_port = htons(port) };
     *  bind(...)  -> on failure close(fd), return -1
     *  listen(fd, backlog)
     *  return fd;
     */
    (void)port; (void)backlog;
    return -1;
}

int net_connect_tcp(const char *ip, uint16_t port)
{
    /* TODO: socket(), inet_pton(AF_INET, ip, &a.sin_addr), connect().
     *       On macOS, also setsockopt(SO_NOSIGPIPE) here. */
    (void)ip; (void)port;
    return -1;
}

ssize_t send_all(int fd, const void *buf, size_t len)
{
    /* TODO: while (sent < len) { n = send(fd, p + sent, len - sent, MSG_NOSIGNAL);
     *         if (n < 0 && errno == EINTR) continue; if (n <= 0) return -1; sent += n; } */
    (void)fd; (void)buf; (void)len;
    return -1;
}

ssize_t recv_exact(int fd, void *buf, size_t len)
{
    /* TODO: same loop with recv(); n == 0 -> peer closed:
     *         return 0 if nothing read yet, else -1 (truncated message). */
    (void)fd; (void)buf; (void)len;
    return -1;
}

int net_send_msg(int fd, uint16_t type, const void *payload, uint32_t len)
{
    /* TODO:
     *  msg_header_t h = { htonl(PROTO_MAGIC), htons(type), 0, htonl(len) };
     *  send_all(header) then send_all(payload) if len > 0.
     *  NOTE: if several threads can write to the same fd (e.g. client handler
     *        + event pusher), protect the pair of sends with a per-connection
     *        mutex so frames never interleave.
     */
    (void)fd; (void)type; (void)payload; (void)len;
    return -1;
}

int net_recv_msg(int fd, msg_header_t *hdr, void *payload, uint32_t max_len)
{
    /* TODO:
     *  r = recv_exact(fd, hdr, sizeof *hdr); if r <= 0 return r;
     *  convert fields with ntohl/ntohs;
     *  if magic != PROTO_MAGIC || len > max_len -> return -1;
     *  if len > 0 -> recv_exact(fd, payload, len) (closed mid-message = -1);
     *  return 1;
     */
    (void)fd; (void)hdr; (void)payload; (void)max_len;
    return -1;
}

int net_set_nonblocking(int fd)
{
    /* TODO: flags = fcntl(fd, F_GETFL); fcntl(fd, F_SETFL, flags | O_NONBLOCK) */
    (void)fd;
    return -1;
}

int net_peer_ip(int fd, char *out, size_t out_len)
{
    /* TODO: getpeername() into sockaddr_in, inet_ntop(AF_INET, ...) */
    (void)fd; (void)out; (void)out_len;
    return -1;
}