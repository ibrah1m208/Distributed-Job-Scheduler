/*
 * worker_handler.h — One thread per connected worker (Sections 2B scheduler side,
 * 4A, 4C) + the worker-facing hooks for Member 3 (sched_hooks.h).
 * Owner: Member 2.
 *
 * server.c's handshake_thread calls worker_handler_run() after a valid
 * MSG_HELLO_WORKER; that thread then IS the worker's connection thread.
 *
 * Hooks provided for Member 3 (fill into sched_hooks_t in main.c):
 *     .dispatch           = worker_handler_dispatch,
 *     .kill_worker_job    = worker_handler_kill_job,
 *     .migrate_worker_job = worker_handler_migrate_job,
 * They may be called WITH job_table_lock held: they only use the worker table
 * and sockets, never job_table_* (sched_hooks.h rule).
 */
#ifndef SCHEDULER_WORKER_HANDLER_H
#define SCHEDULER_WORKER_HANDLER_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "common/proto.h"
#include "scheduler/job_table.h"

/* Largest message a worker may send us (checkpoint + header is the biggest
 * normal one; a cache report of ~1500 hashes also fits). Bigger -> protocol error. */
#define WORKER_RX_MAX   (PROTO_MAX_CKPT + 64 * 1024)

/* Size of each MSG_JOB_BINARY_CHUNK we send (must be <= PROTO_MAX_PAYLOAD). */
#define BINARY_CHUNK    (64 * 1024)

/* SO_SNDTIMEO on every worker socket. A worker that stops reading (hung,
 * suspended laptop) would otherwise block dispatch / kill / migrate sends, and
 * with them the whole scheduling pass, forever. Applies per send() call, so a
 * large binary transfer that keeps making progress is never cut off. */
#define WORKER_SEND_TIMEOUT_SEC  10

/* ---- connection thread (called from server.c) ---- */

/* Register the worker, send MSG_REGISTER_ACK, then loop on its messages until
 * the connection ends. Takes ownership of fd (closes it before returning).
 * reg is already in HOST byte order. */
void worker_handler_run(int fd, const char *ip, const msg_worker_register_t *reg);

/* ---- shared with heartbeat.c ---- */

/* Everything that must happen ONCE when a worker becomes DEAD (from a lost
 * connection here, or from missed heartbeats in heartbeat.c):
 *   log "Worker N -> DEAD (<why>)", warn the owners of its RUNNING jobs,
 *   job_table_rescue(N), cache_map_drop_worker(N), sched_policy_kick().
 * Caller must NOT hold any lock. Caller makes sure it runs once per worker
 * (worker_table_disconnect / _check_heartbeats tell you if the DEAD is new). */
void worker_handler_on_dead(uint32_t worker_id, const char *why);

/* Send "[Event] <text>" to every user with a RUNNING job on this worker
 * (Section 3 Events: "If the worker running a user's job changes state ...").
 * Caller must NOT hold any lock. */
void worker_handler_warn_users(uint32_t worker_id, const char *fmt, ...)
    __attribute__((format(printf, 2, 3)));

/* Wake this worker's handler thread out of recv() (shutdown() on its socket),
 * e.g. after heartbeat.c declared it DEAD, so the thread can clean up and exit. */
void worker_handler_drop_connection(uint32_t worker_id);

/* ---- hooks for Member 3 (exact sched_hooks_t signatures) ---- */

/* Send, in this order and without anyone else's frames in between:
 *   MSG_CHECKPOINT_RESTORE (if cp_len > 0; carries cp_seq, the checkpoint number)
 *   MSG_JOB_ASSIGN
 *   then: binary chunks (send_full_binary), or MSG_JOB_BINARY_CACHED,
 *         or nothing for a PATH command.
 * Returns 0 / -1. */
int worker_handler_dispatch(uint32_t worker_id, const job_t *job,
                            const void *cp_data, size_t cp_len, uint32_t cp_seq,
                            bool send_full_binary);

/* MSG_JOB_KILL or MSG_JOB_PREEMPT (see the .c for how they're told apart). 0 / -1. */
int worker_handler_kill_job(uint32_t worker_id, uint32_t job_id, const char *reason);

/* MSG_JOB_MIGRATE (worker: SIGTERM, SIGKILL after 2 s). 0 / -1. */
int worker_handler_migrate_job(uint32_t worker_id, uint32_t job_id);

#endif /* SCHEDULER_WORKER_HANDLER_H */