#define _GNU_SOURCE
#include <arpa/inet.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "common/net.h"
#include "common/proto.h"
#include "common/proto_ext.h"
#include "common/util.h"
#include "worker/cache.h"
#include "worker/checkpoint.h"
#include "worker/drain.h"
#include "worker/heartbeat.h"
#include "worker/job_runner.h"
#include "worker/limits.h"
#include "worker/output.h"
#include "worker/register.h"

static void usage(const char *p)
{
    fprintf(stderr, "Usage: %s [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]\n", p);
    exit(1);
}

static unsigned long parse_num(const char *s, const char *what, unsigned long max)
{
    char *end;
    unsigned long v = strtoul(s, &end, 10);
    if (*s == '\0' || *end != '\0' || v > max) { fprintf(stderr, "Invalid value for %s: '%s'\n", what, s); exit(1); }
    return v;
}

static void parse_args(int argc, char **argv, worker_ctx_t *w)
{
    int i = 1, have_cores = 0, have_ram = 0;
    if (argc >= 3 && argv[1][0] != '-') {                      /* optional fallback: <ip> <port> */
        util_strlcpy(w->fallback_ip, argv[1], sizeof w->fallback_ip);
        w->fallback_port = (uint16_t)parse_num(argv[2], "scheduler_port", 65535);
        i = 3;
    }
    for (; i < argc; i++) {
        if (!strcmp(argv[i], "-cores") && i + 1 < argc)          { w->cores = (uint32_t)parse_num(argv[++i], "-cores", 1u << 20); have_cores = 1; }
        else if (!strcmp(argv[i], "-ram") && i + 1 < argc)       { w->ram_mb = (uint32_t)parse_num(argv[++i], "-ram", 1u << 30); have_ram = 1; }
        else if (!strcmp(argv[i], "-gpu") && i + 1 < argc)       w->gpus = (uint32_t)parse_num(argv[++i], "-gpu", 1u << 20);
        else if (!strcmp(argv[i], "-discovery-port") && i + 1 < argc) w->discovery_port = (uint16_t)parse_num(argv[++i], "-discovery-port", 65535);
        else usage(argv[0]);
    }
    if (!have_cores || !have_ram || w->cores == 0 || w->ram_mb == 0) usage(argv[0]);
}

/* Returns when the connection drops or we are shutting down. */
static void serve(void)
{
    uint8_t *buf = malloc(PROTO_MAX_PAYLOAD);                   /* one reusable receive buffer (<= 1 MB per message) */
    if (!buf) return;

    for (;;) {
        msg_header_t h;
        int r = net_recv_msg(g_worker.sock, &h, buf, PROTO_MAX_PAYLOAD);   /* 1 = msg, 0 = closed, -1 = error */
        if (r != 1) break;

        switch (h.type) {
        case MSG_JOB_ASSIGN:
            if (h.len >= sizeof(msg_job_assign_t)) {
                const msg_job_assign_t *a = (const msg_job_assign_t *)buf;
                if (drain_is_active())                          /* DRAINING: refuse new work, scheduler requeues it */
                    job_runner_reject((int)ntohl(a->job_id), "worker is draining");
                else
                    job_runner_on_assign(a);
            }
            break;
        case MSG_JOB_BINARY_CHUNK:
            job_runner_on_binary_chunk(buf, h.len);
            break;
        case MSG_JOB_BINARY_CACHED:
            if (h.len >= sizeof(msg_binary_ref_t)) job_runner_on_binary_cached((const msg_binary_ref_t *)buf);
            break;
        case MSG_CHECKPOINT_RESTORE:
            if (h.len >= sizeof(msg_checkpoint_t)) {
                const msg_checkpoint_t *c = (const msg_checkpoint_t *)buf;
                if (h.len - sizeof *c >= ntohl(c->len)) checkpoint_on_restore(c, buf + sizeof *c);
            }
            break;
        case MSG_JOB_KILL:
        case MSG_JOB_PREEMPT:
        case MSG_JOB_MIGRATE:
            if (h.len >= sizeof(msg_job_ref_t)) {
                int id = (int)ntohl(((const msg_job_ref_t *)buf)->job_id);
                job_runner_on_cancel(id, h.type == MSG_JOB_KILL ? CANCEL_USER :
                                         h.type == MSG_JOB_PREEMPT ? CANCEL_PREEMPT : CANCEL_MIGRATE);
            }
            break;
        case MSG_ERROR:
            if (h.len >= sizeof(msg_error_t)) {
                msg_error_t e; memcpy(&e, buf, sizeof e); e.msg[sizeof e.msg - 1] = '\0';
                wlog("Scheduler reported error %d: %s", (int)ntohl((uint32_t)e.code), e.msg);
            }
            break;
        default:
            wlog("Ignoring unknown message type %u", (unsigned)h.type);
        }
    }
    free(buf);
}

int main(int argc, char **argv)
{
    worker_ctx_t *w = &g_worker;
    parse_args(argc, argv, w);
    setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGPIPE, SIG_IGN);                                   /* a dead scheduler must not kill us */

    register_clamp_resources(w);

    /* Single-threaded setup first (limits_init does getpwnam), then the threads. */
    if (limits_init() < 0 || cache_init() < 0)                         return 1;
    if (job_runner_init() < 0 || output_start() < 0 || checkpoint_start() < 0 ||
        heartbeat_start() < 0 || drain_init() < 0) { wlog("ERROR: could not start worker threads"); return 1; }

    int first = 1;
    while (!__atomic_load_n(&w->shutdown, __ATOMIC_SEQ_CST)) {
        if (register_with_scheduler(w) < 0) {
            if (first) return 1;                                /* spec: no scheduler and no fallback => exit */
            util_sleep_ms(2000);                                /* reconnecting: keep trying */
            continue;
        }
        first = 0;
        cache_send_report();                                    /* tell the scheduler which hashes survive a restart */

        serve();

        if (__atomic_load_n(&w->shutdown, __ATOMIC_SEQ_CST)) break;   /* drain finished */
        wlog("Lost connection to scheduler: killing running jobs and re-registering.");
        register_disconnect(w);
        job_runner_kill_all();
        w->id = 0;                                              /* new connection => new worker ID */
        if (drain_is_active()) break;                           /* we were leaving anyway */
    }
    register_disconnect(w);
    w->state = WORKER_DEAD;
    return 0;
}
