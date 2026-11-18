/*
 * net.h — TCP helpers + framed message send/recv shared by all programs.
 */
#ifndef COMMON_NET_H
#define COMMON_NET_H

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#include "common/proto.h"

/* Create a TCP socket bound to INADDR_ANY:port with SO_REUSEADDR, listening.
 * Returns fd or -1. */
int net_listen_tcp(uint16_t port, int backlog);

/* Connect to ip:port. Returns fd or -1. */
int net_connect_tcp(const char *ip, uint16_t port);

/* Loop until all `len` bytes are written (handles partial writes + EINTR).
 * Use MSG_NOSIGNAL (Linux) / SO_NOSIGPIPE (macOS) so a dead peer doesn't kill us.
 * Returns len on success, -1 on error. */
ssize_t send_all(int fd, const void *buf, size_t len);

/* Loop until exactly `len` bytes are read.
 * Returns len on success, 0 if the peer closed cleanly before any byte, -1 on error. */
ssize_t recv_exact(int fd, void *buf, size_t len);

/* Send header + payload as one framed message. Returns 0 / -1. */
int net_send_msg(int fd, uint16_t type, const void *payload, uint32_t len);

/* Receive one framed message. Validates magic and len <= max_len.
 * Header is returned in HOST byte order.
 * Returns 1 = got message, 0 = peer closed, -1 = error/protocol violation. */
int net_recv_msg(int fd, msg_header_t *hdr, void *payload, uint32_t max_len);

/* Put fd in O_NONBLOCK mode. Returns 0 / -1. */
int net_set_nonblocking(int fd);

/* Fill `out` with the dotted IP of the peer on `fd`. Returns 0 / -1. */
int net_peer_ip(int fd, char *out, size_t out_len);

#endif /* COMMON_NET_H */