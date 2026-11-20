/*
 * discovery.h — UDP scheduler discovery (Section 2C).
 *
 * Protocol (plain text over UDP, easy to debug with `nc -u`):
 *   worker/client  --broadcast-->  "DCC_DISCOVER"
 *   scheduler      --unicast--->   "DCC_SCHEDULER <tcp_port>"
 * The scheduler's IP is taken from the reply's source address (recvfrom),
 * so the scheduler never has to figure out "its own" IP.
 */
#ifndef COMMON_DISCOVERY_H
#define COMMON_DISCOVERY_H

#include <stddef.h>
#include <stdint.h>

#define DISCOVERY_REQ_MAGIC     "DCC_DISCOVER"
#define DISCOVERY_REPLY_MAGIC   "DCC_SCHEDULER"
#define DISCOVERY_TIMEOUT_SEC   2
#define DISCOVERY_RETRIES       3

/* ---------- Requester side (worker + client) ---------- */

/* Send DCC_DISCOVER to 255.255.255.255 and 127.0.0.1, up to DISCOVERY_RETRIES
 * times, waiting DISCOVERY_TIMEOUT_SEC each. On success fills ip_out/port_out
 * and returns 0; returns -1 if nobody replied (~6 s worst case). */
int discovery_find_scheduler(uint16_t disc_port,
                             char *ip_out, size_t ip_len, uint16_t *port_out);

/* Discovery first, then fall back to the CLI address.
 *   fallback_ip may be NULL (no fallback given).
 *   tag is used for log lines ("WORKER" / "Client").
 * Returns 0 with ip_out/port_out filled, or -1 if both failed
 * (caller prints an error and exits). */
int discovery_resolve(uint16_t disc_port,
                      const char *fallback_ip, uint16_t fallback_port,
                      const char *tag,
                      char *ip_out, size_t ip_len, uint16_t *port_out);

/* ---------- Responder side (scheduler) ---------- */

/* Bind UDP disc_port with SO_REUSEADDR + SO_REUSEPORT and start a background
 * thread that answers every DCC_DISCOVER with "DCC_SCHEDULER <tcp_port>".
 * Logs the reason on failure. Returns 0 / -1. */
int discovery_responder_start(uint16_t disc_port, uint16_t tcp_port);

/* Stop the responder thread (within ~1 s) and close its socket.
 * Safe to call even if discovery_responder_start() failed. */
void discovery_responder_stop(void);

#endif /* COMMON_DISCOVERY_H */