/*
 * sched_policy.h - The scheduling pass: FIFO / PRIORITY + aging (Section 4B).
 * Owner: Member 3.
 *
 * What Member 2 calls from scheduler/main.c:
 *     sched_policy_init(cfg.algo, &hooks);   // also inits job_table, job_queue, cron,
 *                                            // cache_map, checkpoint_store
 *     sched_policy_start();                  // 1 s ticker thread
 *     ...server_run()...
 *     sched_policy_stop();
 * and sched_policy_kick() on: submit, job finished, worker registered, heartbeat.
 */
#ifndef SCHEDULER_SCHED_POLICY_H
#define SCHEDULER_SCHED_POLICY_H

#include <stdint.h>
#include <time.h>

#include "common/proto.h"
#include "scheduler/job_table.h"
#include "scheduler/sched_hooks.h"

int  sched_policy_init(sched_algo_t algo, const sched_hooks_t *hooks);
int  sched_policy_start(void);   /* spawn ticker thread */
void sched_policy_stop(void);    /* join it, shut subsystems down */
void sched_policy_kick(void);    /* wake the ticker now */

/* One full scheduling pass (Order of Scheduling Decisions). Safe to call from the ticker only. */
void sched_policy_tick(void);

/* max(1, base - floor((now - queued_since) / 10s)) under PRIORITY; base prio under FIFO. */
uint32_t sched_effective_prio(const job_t *job, const struct timespec *now);

#endif /* SCHEDULER_SCHED_POLICY_H */
