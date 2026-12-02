/*
 * load_balance.h - Choose one worker among qualifying candidates (Sections 4D + 13).
 * Owner: Member 3.
 *
 * Final tiebreaker order (step 3 of the pass, Sections 4D + 13):
 *   idle > binary cached > lowest CPU% > fewest running jobs > lowest worker id
 */
#ifndef SCHEDULER_LOAD_BALANCE_H
#define SCHEDULER_LOAD_BALANCE_H

#include <stdbool.h>
#include <stddef.h>

#include "scheduler/job_table.h"
#include "scheduler/sched_hooks.h"

/* true if `a` beats `b` for `job`. On a decision, writes a short reason
 * ("CPU 8% vs 61%", "idle vs busy", "binary cached vs not cached, both idle", ...). */
bool lb_better_worker(const worker_view_t *a, const worker_view_t *b, const job_t *job,
                      char *reason, size_t reason_len);

/* Pick the best of cands[0..n-1]. Returns its index or -1 if n == 0.
 * reason describes the win over the runner-up (empty if only one candidate). */
int lb_choose_worker(const worker_view_t *cands, size_t n, const job_t *job,
                     uint32_t *runner_up_id, char *reason, size_t reason_len);

#endif /* SCHEDULER_LOAD_BALANCE_H */
