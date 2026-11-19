/*
 * server.h — Scheduler TCP front door (Section 4A, thread-per-connection model).
 *
 * The accept loop reads the FIRST framed message on each new connection:
 *   MSG_HELLO_CLIENT -> hand fd to client_handler (one thread per client)
 *   MSG_HELLO_WORKER -> hand fd to worker_handler (one thread per worker)
 *   anything else    -> close.
 */
#ifndef SCHEDULER_SERVER_H
#define SCHEDULER_SERVER_H

#include <stdint.h>

#include "common/proto.h"

typedef struct {
    uint16_t     tcp_port;
    sched_algo_t algo;
    uint16_t     discovery_port;   /* default DEFAULT_DISCOVERY_PORT */
} sched_config_t;

/* Global config, set once in main() before any thread starts (read-only after). */
extern sched_config_t g_sched_cfg;

/* Open the listening socket. Returns 0 / -1. */
int server_init(const sched_config_t *cfg);

/* Blocking accept loop. Returns only on shutdown (server_stop) or fatal error. */
int server_run(void);

/* Ask the accept loop to exit (e.g. from a SIGINT handler flag). */
void server_stop(void);

#endif /* SCHEDULER_SERVER_H */