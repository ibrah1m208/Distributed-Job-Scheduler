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
#include "scheduler/server.h"
/* TODO (later): #include "scheduler/heartbeat.h", "scheduler/job_queue.h", ... */

#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void usage(const char *prog)
{
    fprintf(stderr, "Usage: %s <port> <FIFO|PRIORITY> [-discovery-port <port>]\n", prog);
}

/* Parse a port in 1..65535. Returns 0 on success, -1 on garbage.
 * Use strtol + check endptr — atoi() silently accepts "80abc". */
static int parse_port(const char *s, uint16_t *out)
{
    /* TODO: char *end; errno = 0; long v = strtol(s, &end, 10);
     *       reject if errno || *end || end == s || v < 1 || v > 65535 */
    (void)s; (void)out;
    return -1;
}

static int parse_args(int argc, char **argv, sched_config_t *cfg)
{
    cfg->discovery_port = DEFAULT_DISCOVERY_PORT;

    if (argc < 3)
        return -1;

    /* TODO:
     *  1. parse_port(argv[1], &cfg->tcp_port)
     *  2. argv[2]: "FIFO" -> ALGO_FIFO, "PRIORITY" -> ALGO_PRIORITY, else error
     *  3. for (i = 3; i < argc; i++):
     *        if (!strcmp(argv[i], "-discovery-port") && i + 1 < argc)
     *            parse_port(argv[++i], &cfg->discovery_port)
     *        else -> unknown flag, return -1
     */
    (void)argv; (void)parse_port;
    return -1;
}

static void on_sigint(int sig)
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
    g_sched_cfg = cfg;

    /* Use sigaction, not signal(), for portable semantics. */
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sigint;
    sigaction(SIGINT, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    if (server_init(&cfg) < 0)
        return EXIT_FAILURE;
    log_line(NULL, "Started on port %u. Algorithm: %s",
             cfg.tcp_port, cfg.algo == ALGO_FIFO ? "FIFO" : "PRIORITY");

    if (discovery_responder_start(cfg.discovery_port, cfg.tcp_port) < 0) {
        /* Decide: fatal, or keep going (clients can still use the fallback)? */
        log_line(NULL, "WARNING: discovery responder failed on UDP port %u", cfg.discovery_port);
    } else {
        log_line(NULL, "Discovery responder listening on UDP port %u.", cfg.discovery_port);
    }

    /* TODO (Member 3 + you, later):
     *   worker_table_init();
     *   job_table_init(); job_queue_init(JOB_QUEUE_CAPACITY);
     *   heartbeat_monitor_start();      // 1 s ticker: SUSPECTED / DEAD
     *   scheduler_loop_start();         // Member 3: runs a pass at least once per second
     */

    int rc = server_run();              /* blocks until SIGINT */

    discovery_responder_stop();
    log_line(NULL, "Shutting down.");
    return rc == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}