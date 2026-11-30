/*
 * scheduler/main.c — Section 2A: startup & CLI.
 *
 *   ./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]
 *
 * Expected output:
 *   [SCHEDULER] Started on port 8080. Algorithm: PRIORITY
 *   [SCHEDULER] Discovery responder listening on UDP port 9999.
 *   [SCHEDULER] Listening for incoming connections...
 *
 * Keep main() thin: parse args, init subsystems, start threads, run server.
 */
#include "common/discovery.h"
#include "common/log.h"
#include "common/proto.h"
#include "scheduler/client_handler.h"
#include "scheduler/heartbeat.h"
#include "scheduler/sched_hooks.h"
#include "scheduler/sched_policy.h"
#include "scheduler/server.h"
#include "scheduler/worker_handler.h"
#include "scheduler/worker_table.h"
#include "scheduler/log_buffer.h"

#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void usage(const char *prog)
{
    fprintf(stderr, "Usage: %s <port> <FIFO|PRIORITY> [-discovery-port <port>]\n", prog);
}

/* Parse a port in 1..65535. Returns 0 on success, -1 on garbage.
 * strtol + endptr check, since atoi() silently accepts "80abc". */
static int parse_port(const char *s, uint16_t *out)
{
    char *end;
    errno = 0;
    long v = strtol(s, &end, 10);

    /* Reject overflow, empty input, trailing junk, and out-of-range values. */
    if (errno || end == s || *end || v < 1 || v > 65535)
        return -1;

    *out = (uint16_t)v;
    return 0;
}

static int parse_args(int argc, char **argv, sched_config_t *cfg)
{
    cfg->discovery_port = DEFAULT_DISCOVERY_PORT;

    if (argc < 3)
        return -1;

    if (parse_port(argv[1], &cfg->tcp_port) < 0)
        return -1;

    if (strcmp(argv[2], "FIFO") == 0)
        cfg->algo = ALGO_FIFO;
    else if (strcmp(argv[2], "PRIORITY") == 0)
        cfg->algo = ALGO_PRIORITY;
    else
        return -1;

    /* Optional flags. */
    for (int i = 3; i < argc; i++) {
        if (strcmp(argv[i], "-discovery-port") == 0 && i + 1 < argc) {
            if (parse_port(argv[++i], &cfg->discovery_port) < 0)
                return -1;
        } else {
            return -1;                  /* unknown flag or missing value */
        }
    }
    return 0;
}

/* SIGINT (Ctrl+C) and SIGTERM (kill <pid>) both trigger a clean shutdown. */
static void on_shutdown_signal(int sig)
{
    (void)sig;
    server_stop();   /* only touches a sig_atomic_t + shutdown(): async-signal-safe */
}

int main(int argc, char **argv)
{
    log_set_default_tag("SCHEDULER");

    sched_config_t cfg;
    memset(&cfg, 0, sizeof cfg);
    if (parse_args(argc, argv, &cfg) < 0) {
        usage(argv[0]);
        return EXIT_FAILURE;
    }
    g_sched_cfg = cfg;                  /* set once before any thread starts; read-only after */

    /* sigaction, not signal(): signal()'s semantics vary across platforms. */
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_shutdown_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    /* A dead client must not kill the scheduler on write. */
    signal(SIGPIPE, SIG_IGN);

    /* Block SIGINT/SIGTERM before creating any thread. New threads inherit
     * the mask, so only main (after unblocking) can receive them. */
    sigset_t stop_sigs;
    sigemptyset(&stop_sigs);
    sigaddset(&stop_sigs, SIGINT);
    sigaddset(&stop_sigs, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &stop_sigs, NULL);

    if (server_init(&cfg) < 0)          /* server_init logs the reason */
        return EXIT_FAILURE;
    log_line(NULL, "Started on port %u. Algorithm: %s",
             (unsigned)cfg.tcp_port, cfg.algo == ALGO_FIFO ? "FIFO" : "PRIORITY");

    /* Shared tables, before any thread that could use them starts. */
    
    if (worker_table_init() < 0 ||
        client_handler_init() < 0 ||
        log_buffer_init() < 0) {

        log_line(NULL,
                "ERROR: failed to initialize "
                "scheduler subsystems");
        return EXIT_FAILURE;
    }


    /* Hooks Member 3's core calls into (sched_hooks.h). static: it lives for the
     * whole program, so it stays valid even if sched_policy keeps the pointer
     * instead of copying. Members not named here are NULL, which Member 3 checks. */
    static sched_hooks_t hooks = {
        .snapshot_workers   = worker_table_snapshot_views,
        .reserve_resources  = worker_table_reserve,
        .release_resources  = worker_table_release,
        .dispatch           = worker_handler_dispatch,
        .kill_worker_job    = worker_handler_kill_job,
        .migrate_worker_job = worker_handler_migrate_job,
        .notify_event       = client_handler_notify_event,
    };

    /* Also inits job_table, job_queue, cron, cache_map, checkpoint_store. */
    if (sched_policy_init(cfg.algo, &hooks) < 0) {
        log_line(NULL, "ERROR: scheduler core failed to initialise.");
        return EXIT_FAILURE;
    }

    /* Non-fatal: clients can still connect via an explicit IP/port. */
    if (discovery_responder_start(cfg.discovery_port, cfg.tcp_port) < 0) {
        log_line(NULL, "WARNING: discovery responder failed on UDP port %u",
                 (unsigned)cfg.discovery_port);
    } else {
        log_line(NULL, "Discovery responder listening on UDP port %u.",
                 (unsigned)cfg.discovery_port);
    }

    /* Member 3's scheduling ticker (1 s, or sooner on sched_policy_kick). */
    if (sched_policy_start() < 0) {
        log_line(NULL, "ERROR: cannot start the scheduling thread.");
        discovery_responder_stop();
        return EXIT_FAILURE;
    }

    /* Worker failure detection: SUSPECTED / DEAD every HEARTBEAT_CHECK_MS. */
    if (heartbeat_monitor_start() < 0) {
        sched_policy_stop();
        discovery_responder_stop();
        return EXIT_FAILURE;
    }

    /* All threads started: let main receive SIGINT/SIGTERM from here on. */
    pthread_sigmask(SIG_UNBLOCK, &stop_sigs, NULL);

    int rc = server_run();              /* blocks until SIGINT/SIGTERM */

    /* BEFORE sched_policy_stop(): a DEAD found during shutdown still calls
     * into Member 3's job_table. */
    heartbeat_monitor_stop();
    sched_policy_stop();                /* join the ticker, shut subsystems down */
    discovery_responder_stop();
    
    log_buffer_shutdown();

    log_line(NULL, "Shutting down.");
    return rc == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}