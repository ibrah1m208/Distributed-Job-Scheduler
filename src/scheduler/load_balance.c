/*
 * load_balance.c - Worker tiebreaker.  (Member 3)
 *
 * TODO Step 5 : CPU% then running_jobs then worker id; reason strings.
 * TODO Step 11: prepend idle and cached tiers (see load_balance.h).
 */
#include "scheduler/load_balance.h"

#include <string.h>

bool lb_better_worker(const worker_view_t *a, const worker_view_t *b, const job_t *job,
                      char *reason, size_t reason_len)
{
    (void)job;
    if (reason && reason_len) reason[0] = '\0';
    return a->id < b->id;              /* TODO Step 5 */
}

int lb_choose_worker(const worker_view_t *cands, size_t n, const job_t *job,
                     uint32_t *runner_up_id, char *reason, size_t reason_len)
{
    (void)cands; (void)job;
    if (runner_up_id) *runner_up_id = 0;
    if (reason && reason_len) reason[0] = '\0';
    return n ? 0 : -1;                 /* TODO Step 5: real selection */
}
