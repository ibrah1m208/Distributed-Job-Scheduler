#define _GNU_SOURCE
#include "worker/register.h"

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "common/log.h"
#include "common/net.h"
#include "common/util.h"

worker_ctx_t g_worker = { .sock = -1, .send_mtx = PTHREAD_MUTEX_INITIALIZER, .discovery_port = 9999 };

void wlog(const char *fmt, ...)
{
    char tag[32], msg[768];
    if (g_worker.id) snprintf(tag, sizeof tag, "WORKER %u", g_worker.id);
    else             snprintf(tag, sizeof tag, "WORKER");
    va_list ap; va_start(ap, fmt); vsnprintf(msg, sizeof msg, fmt, ap); va_end(ap);
    log_line(tag, "%s", msg);
}

void register_clamp_resources(worker_ctx_t *w)
{
    long cores = sysconf(_SC_NPROCESSORS_ONLN);
    long pages = sysconf(_SC_PHYS_PAGES), psz = sysconf(_SC_PAGESIZE);
    uint64_t ram_mb = (pages > 0 && psz > 0) ? ((uint64_t)pages * (uint64_t)psz) >> 20 : 0;

    if (cores > 0 && w->cores > (uint32_t)cores) {
        wlog("WARNING: requested %u cores but this machine has %ld; clamping to %ld.", w->cores, cores, cores);
        w->cores = (uint32_t)cores;
    }
    if (ram_mb > 0 && w->ram_mb > ram_mb) {
        wlog("WARNING: requested %u MB RAM but this machine has %llu MB; clamping to %llu MB.",
             w->ram_mb, (unsigned long long)ram_mb, (unsigned long long)ram_mb);
        w->ram_mb = (uint32_t)ram_mb;
    }
    /* gpus is just a counter: never clamped. */
}

int register_find_scheduler(worker_ctx_t *w)
{
    wlog("Looking for scheduler via UDP discovery (port %u)...", w->discovery_port);
    char ip[64]; uint16_t port;
    if (net_discover(w->discovery_port, ip, sizeof ip, &port) == 0) {
        util_strlcpy(w->sched_ip, ip, sizeof w->sched_ip);
        w->sched_port = port;
        wlog("Scheduler found at %s:%u.", w->sched_ip, w->sched_port);
        return 0;
    }
    if (w->fallback_ip[0] && w->fallback_port) {
        util_strlcpy(w->sched_ip, w->fallback_ip, sizeof w->sched_ip);
        w->sched_port = w->fallback_port;
        wlog("No discovery reply, using fallback %s:%u", w->sched_ip, w->sched_port);
        return 0;
    }
    fprintf(stderr, "[WORKER] ERROR: discovery failed and no <scheduler_ip> <scheduler_port> fallback was given.\n");
    return -1;
}

int register_with_scheduler(worker_ctx_t *w)
{
    if (register_find_scheduler(w) < 0) return -1;

    wlog("Connecting to scheduler at %s:%u...", w->sched_ip, w->sched_port);
    int fd = net_connect(w->sched_ip, w->sched_port);
    if (fd < 0) { wlog("ERROR: could not connect to %s:%u", w->sched_ip, w->sched_port); return -1; }

    reg_req_t rq = { w->cores, w->ram_mb, w->gpus };
    if (net_send_msg(fd, MSG_REGISTER, &rq, sizeof rq) < 0) { close(fd); return -1; }

    uint16_t type; void *pl = NULL; uint32_t len = 0;
    if (net_recv_msg(fd, &type, &pl, &len) < 0 || type != MSG_REGISTER_ACK || len < sizeof(reg_ack_t)) {
        wlog("ERROR: bad or missing registration response");
        free(pl); close(fd); return -1;
    }
    reg_ack_t ack; memcpy(&ack, pl, sizeof ack); free(pl);
    if (ack.status != 0) { wlog("ERROR: scheduler rejected registration (status %u)", ack.status); close(fd); return -1; }

    pthread_mutex_lock(&w->send_mtx);
    w->sock = fd;
    pthread_mutex_unlock(&w->send_mtx);
    w->id = ack.worker_id;
    w->state = WS_ALIVE;
    __atomic_store_n(&w->conn_up, 1, __ATOMIC_SEQ_CST);

    wlog("Registered successfully. ID: %u. Capacity: %u Cores, %uMB RAM, %u GPU.", w->id, w->cores, w->ram_mb, w->gpus);
    wlog("Heartbeat active. Waiting for jobs...");
    return 0;
}

void register_disconnect(worker_ctx_t *w)
{
    __atomic_store_n(&w->conn_up, 0, __ATOMIC_SEQ_CST);
    pthread_mutex_lock(&w->send_mtx);
    if (w->sock >= 0) close(w->sock);
    w->sock = -1;
    pthread_mutex_unlock(&w->send_mtx);
}

void register_shutdown_socket(worker_ctx_t *w)
{
    pthread_mutex_lock(&w->send_mtx);
    if (w->sock >= 0) shutdown(w->sock, SHUT_RDWR);
    pthread_mutex_unlock(&w->send_mtx);
}

int worker_send(uint16_t type, const void *payload, uint32_t len)
{
    pthread_mutex_lock(&g_worker.send_mtx);
    int rc = -1;
    if (__atomic_load_n(&g_worker.conn_up, __ATOMIC_SEQ_CST) && g_worker.sock >= 0)
        rc = net_send_msg(g_worker.sock, type, payload, len);
    pthread_mutex_unlock(&g_worker.send_mtx);
    return rc;
}
