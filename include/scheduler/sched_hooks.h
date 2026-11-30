/*
 * sched_hooks.h - The boundary between Member 3's scheduler core and Member 2's
 * networking / worker table. Member 3 never touches sockets or the worker table
 * directly; Member 2 fills this struct once at startup:
 *
 *     sched_hooks_t h = { .snapshot_workers = ..., .reserve = ..., ... };
 *     sched_policy_init(g_sched_cfg.algo, &h);
 *
 * NOTE: hooks may be called while job_table_lock is held, so a hook implementation must
 * NOT call back into job_table_* (it should only touch sockets / the worker table).
 */
#ifndef SCHEDULER_SCHED_HOOKS_H
#define SCHEDULER_SCHED_HOOKS_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "common/proto.h"
#include "scheduler/job_table.h"

/* Read-only copy of one worker, taken under the worker-table lock. */
typedef struct {
    uint32_t       id;
    worker_state_t state;
    uint32_t       total_cores, free_cores;
    uint32_t       total_ram_mb, free_ram_mb;
    uint32_t       total_gpus, free_gpus;
    uint32_t       cpu_load_pct;       /* 0..100 from last heartbeat */
    uint32_t       running_jobs;
} worker_view_t;

typedef struct {
    /* Copy up to `max` non-DEAD workers into `out`; return how many. */
    size_t (*snapshot_workers)(worker_view_t *out, size_t max);

    /* Deduct / give back resources and bump running_jobs on that worker. */
    int  (*reserve_resources)(uint32_t worker_id, uint32_t cores, uint32_t ram_mb, uint32_t gpus);
    void (*release_resources)(uint32_t worker_id, uint32_t cores, uint32_t ram_mb, uint32_t gpus);

    /* Send to the worker, in this order: checkpoint (if cp_len > 0, MSG_CHECKPOINT_RESTORE
     * with cp_seq, the checkpoint number from checkpoint_store_get_copy()), then
     * MSG_JOB_ASSIGN, then either the binary chunks (send_full_binary) or
     * MSG_JOB_BINARY_CACHED / nothing for PATH commands. Returns 0 / -1.
     * cp_seq is passed in (not looked up by the hook) so the hook never takes the
     * checkpoint store's lock while job_table_lock is held. */
    int  (*dispatch)(uint32_t worker_id, const job_t *job,
                     const void *cp_data, size_t cp_len, uint32_t cp_seq,
                     bool send_full_binary);

    int  (*kill_worker_job)(uint32_t worker_id, uint32_t job_id, const char *reason); /* MSG_JOB_KILL / MSG_JOB_PREEMPT */
    int  (*migrate_worker_job)(uint32_t worker_id, uint32_t job_id);                  /* MSG_JOB_MIGRATE */

    /* Push "[Event] ..." text to every connected client logged in as `user`. */
    void (*notify_event)(const char *user, const char *text);

    /* A job reached a terminal state: end every `logs <id> -f` following it (Section 6). */
    void (*job_terminal)(uint32_t job_id);
} sched_hooks_t;

/* Implemented in sched_policy.c. */
void                 sched_set_hooks(const sched_hooks_t *h);
const sched_hooks_t *sched_hooks(void);   /* members may be NULL until Member 2 fills them: check! */

/* printf-style wrapper over hooks->notify_event (NULL-safe). */
void sched_notify(const char *user, const char *fmt, ...)
    __attribute__((format(printf, 2, 3)));

#endif /* SCHEDULER_SCHED_HOOKS_H */