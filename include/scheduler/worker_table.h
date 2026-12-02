/*
 * worker_table.h — Shared table of connected workers (Sections 4A, 4C).
 * Owner: Member 2.
 *
 * Thread-per-connection model: every worker_handler thread, the heartbeat
 * monitor, client_handler (`nodes`) and Member 3's scheduling pass (through
 * sched_hooks_t) all use this table, so it is protected by ONE table mutex.
 * Each worker also has its own send mutex so two threads never interleave
 * frames on its socket.
 *
 * Hooks this file provides for Member 3 (filled into sched_hooks_t in main.c):
 *     .snapshot_workers  = worker_table_snapshot_views,
 *     .reserve_resources = worker_table_reserve,
 *     .release_resources = worker_table_release,
 * (dispatch / kill_worker_job / migrate_worker_job live in worker_handler.c,
 *  notify_event in client_handler.c; they send through worker_table_send*.)
 *
 * LOCKING RULES
 *   Global order (job_table.h):  job_table -> job_queue -> worker table -> per-worker send lock
 *   1. Every function below takes the table lock itself; callers hold nothing
 *      of ours. Hooks may be called WITH job_table_lock held: that matches the
 *      order above, so it is fine.
 *   2. The worker table NEVER calls job_table_* / job_queue_* / sched_* while
 *      holding its lock (that would invert the order). Functions that cause
 *      follow-up work RETURN what happened (previous state, list of state
 *      changes); the caller acts after they return.
 *   3. No network I/O while holding the TABLE lock. worker_table_send*() drop
 *      it and hold only that worker's send lock while writing.
 *
 * Worker IDs start at WORKER_FIRST_ID (1001, as in the PDF) and are never
 * reused: a worker that reconnects registers again with a NEW id (PDF 2B).
 */
#ifndef SCHEDULER_WORKER_TABLE_H
#define SCHEDULER_WORKER_TABLE_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <time.h>

#include "common/proto.h"
#include "scheduler/sched_hooks.h"   /* worker_view_t */

#define MAX_WORKERS       64
#define WORKER_FIRST_ID   1001u
#define WORKER_IP_LEN     46         /* INET6_ADDRSTRLEN; IPv4 only today */

/* Full read-only snapshot of one worker (includes DEAD ones and fields Member 3
 * doesn't need). Used for `nodes`, logs and heartbeat bookkeeping.
 * It is a copy: no fd, no mutexes, safe after the lock is released. */
typedef struct {
    uint32_t        id;
    char            ip[WORKER_IP_LEN];
    worker_state_t  state;           /* liveness: ALIVE / SUSPECTED / DEAD      */
    bool            draining;        /* Section 9: alive but takes no new jobs  */

    uint32_t        total_cores, total_ram_mb, total_gpus;   /* from registration */
    uint32_t        free_cores,  free_ram_mb,  free_gpus;    /* total - reserved  */

    uint32_t        running_jobs;    /* reserved jobs (scheduler's own count)   */
    uint32_t        cpu_load_pct;    /* last heartbeat, 0..100 (Section 4D)     */
    uint32_t        missed_heartbeats;
    struct timespec last_heartbeat;  /* CLOCK_MONOTONIC                         */
} worker_info_t;

/* One state change found by worker_table_check_heartbeats(). */
typedef struct {
    uint32_t       id;
    worker_state_t old_state;
    worker_state_t new_state;
    uint32_t       missed;           /* misses at the moment of the change */
} worker_transition_t;

/* ---- lifecycle ---- */
int  worker_table_init(void);
void worker_table_shutdown(void);

/* ---- registration / connection (worker_handler) ---- */

/* Add a newly registered worker (state ALIVE, last_heartbeat = now).
 * fd is the worker's socket; the table does NOT own it (worker_handler closes it).
 * Returns the new worker id, or 0 if the table is full. */
uint32_t worker_table_add(const char *ip, int fd,
                          uint32_t cores, uint32_t ram_mb, uint32_t gpus);

/* Connection closed / unrecoverable error: state -> DEAD, fd detached.
 * Call BEFORE close(fd). Returns the previous state (so the caller knows
 * whether this is a NEW DEAD that needs job rescue), or -1 if unknown id. */
int worker_table_disconnect(uint32_t id);

/* ---- heartbeats (worker_handler + heartbeat.c, Section 4C) ---- */

/* A heartbeat arrived: last_heartbeat = now, missed = 0, store cpu load.
 * SUSPECTED -> ALIVE. A DEAD worker stays DEAD (it already lost its jobs).
 * Returns the previous state, or -1 if unknown id.
 * WORKER_DEAD returned => the caller must drop the connection
 * (worker_table_disconnect + close), so the worker re-registers with a new id. */
int worker_table_on_heartbeat(uint32_t id, uint32_t cpu_load_pct, uint32_t running_jobs);

/* Called every ~0.5 s by heartbeat.c. For every non-DEAD worker, recompute
 * missed = floor((now - last_heartbeat - grace) / HEARTBEAT_INTERVAL_SEC), with
 * grace = half an interval so normal delivery jitter never counts as a miss
 * (SUSPECTED after ~2.5 s of silence, DEAD after ~6.5 s), and apply
 *   missed >= HEARTBEAT_DEAD_MISSES    -> DEAD
 *   missed >= HEARTBEAT_SUSPECT_MISSES -> SUSPECTED
 * Writes each change into out[0..max-1] and returns how many.
 * heartbeat.c then logs them, sends [Event]s and calls job_table_rescue()
 * for new DEADs, AFTER this returns (rule 2). */
size_t worker_table_check_heartbeats(worker_transition_t *out, size_t max);

/* Section 9: worker sent MSG_DRAIN. Returns 0 / -1 (unknown id). */
int worker_table_set_draining(uint32_t id);

/* ---- hooks for Member 3 (exact sched_hooks_t signatures) ---- */

/* hooks.snapshot_workers: copy up to max NON-DEAD workers.
 * A draining worker is reported with state = WORKER_DRAINING (worker_view_t has
 * no separate flag), so the pass can exclude it (PDF 4B step 2 / Section 9). */
size_t worker_table_snapshot_views(worker_view_t *out, size_t max);

/* hooks.reserve_resources: reserve for one job if the worker is ALIVE, not
 * draining and has enough free cores/RAM/GPUs (running_jobs++).
 * Returns 0 on success, -1 otherwise (re-checked under the lock, because the
 * snapshot the pass decided on may be stale by now). */
int  worker_table_reserve(uint32_t id, uint32_t cores, uint32_t ram_mb, uint32_t gpus);

/* hooks.release_resources: give them back (job ended / killed / rescued).
 * Never underflows. No-op for an unknown id. Valid for DEAD workers too. */
void worker_table_release(uint32_t id, uint32_t cores, uint32_t ram_mb, uint32_t gpus);

/* ---- queries (Member 2) ---- */
int    worker_table_get(uint32_t id, worker_info_t *out);          /* 0 / -1 */
size_t worker_table_snapshot(worker_info_t *out, size_t max);      /* ALL, incl. DEAD, id order */

/* Render the `nodes` table (Section 3) into buf. Returns bytes written. */
size_t worker_table_format_nodes(char *buf, size_t len);

/* ---- sending to a worker ---- */

/* One frame: net_send_msg() under the worker's send lock.
 * Returns 0, or -1 if unknown id, no socket (disconnected) or send failed. */
int worker_table_send(uint32_t id, uint16_t type, const void *payload, uint32_t len);

/* Several frames that must not be interleaved with anyone else's
 * (dispatch: CHECKPOINT_RESTORE -> JOB_ASSIGN -> binary chunks).
 * Calls fn(fd, arg) with the worker's send lock held; fn does the sends.
 * Returns fn's result, or -1 if unknown id / no socket. */
int worker_table_send_seq(uint32_t id, int (*fn)(int fd, void *arg), void *arg);

#endif /* SCHEDULER_WORKER_TABLE_H */