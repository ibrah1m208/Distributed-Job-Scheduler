#ifndef WORKER_REGISTER_H
#define WORKER_REGISTER_H
/* Section 2B/2C (worker side): shared worker context, discovery, registration. */
#include <pthread.h>
#include <stdint.h>
#include "common/proto.h"      /* worker_state_t (WORKER_ALIVE / WORKER_DRAINING / ...) */

typedef struct {
    uint32_t id;                 /* 0 until the scheduler assigns one */
    uint32_t cores, ram_mb, gpus;/* clamped capacity advertised to the scheduler */
    char     fallback_ip[64];    /* CLI fallback; "" if none */
    uint16_t fallback_port;
    uint16_t discovery_port;
    char     sched_ip[64];       /* address actually used */
    uint16_t sched_port;

    int              sock;       /* -1 when disconnected */
    pthread_mutex_t  send_mtx;   /* serialises every sender thread */
    int              conn_up;    /* accessed with __atomic builtins */
    int              draining;   /* ditto */
    int              shutdown;   /* ditto: set when the process should exit */
    worker_state_t   state;
} worker_ctx_t;

extern worker_ctx_t g_worker;

/* Logs through log_line() as "WORKER <id>" (or "WORKER" before registration). */
void wlog(const char *fmt, ...) __attribute__((format(printf, 1, 2)));

/* Clamp cores/RAM to the machine, warning on each clamp. */
void register_clamp_resources(worker_ctx_t *w);
/* UDP discovery (TODO: net.h has no discovery helper yet), then CLI fallback. -1 if neither works (error already printed). */
int  register_find_scheduler(worker_ctx_t *w);
/* find + connect + REGISTER handshake; sets id, sock, conn_up. 0 / -1. */
int  register_with_scheduler(worker_ctx_t *w);
void register_disconnect(worker_ctx_t *w);       /* close socket, conn_up = 0 */
void register_shutdown_socket(worker_ctx_t *w);  /* shutdown(2) to unblock the recv loop */

/* Thread-safe send used by every module. -1 if not connected / send failed. */
int  worker_send(uint16_t type, const void *payload, uint32_t len);

#endif
