/*
 * load_balance.c - Worker tiebreaker.  (Member 3)
 *
 * Tiers, in order: idle > binary cached > lowest CPU% > fewest running jobs > lowest id.
 * Each tier writes the reason string used in the "chosen over" log line.
 */
#include "scheduler/load_balance.h"

#include <stdio.h>
#include <string.h>

#include "scheduler/cache_map.h"

/* Each tier returns -1 if `a` wins, +1 if `b` wins, 0 if equal.
 * Never subtract unsigned values: compare them. */

static int tier_idle(const worker_view_t *a, const worker_view_t *b,
                     char *reason, size_t len)
{
    bool a_idle = (a->running_jobs == 0);
    bool b_idle = (b->running_jobs == 0);
    if (a_idle == b_idle)
        return 0;
    if (reason && len)
        snprintf(reason, len, "idle vs busy");
    return a_idle ? -1 : 1;
}

static int tier_cached(const worker_view_t *a, const worker_view_t *b, const job_t *job,
                       char *reason, size_t len)
{
    if (!job || job->is_path_cmd || job->binary_sha1[0] == '\0')
        return 0;
    bool a_cached = cache_map_has(a->id, job->binary_sha1);
    bool b_cached = cache_map_has(b->id, job->binary_sha1);
    if (a_cached == b_cached)
        return 0;
    if (reason && len) {
        const char *state_ctx = (a->running_jobs == 0 && b->running_jobs == 0)
                                ? "both idle" : "both busy";
        snprintf(reason, len, "binary cached vs not cached, %s", state_ctx);
    }
    return a_cached ? -1 : 1;
}

static int tier_cpu(const worker_view_t *a, const worker_view_t *b,
                    char *reason, size_t len)
{
    if (a->cpu_load_pct == b->cpu_load_pct)
        return 0;
    if (reason && len)
        snprintf(reason, len, "CPU %u%% vs %u%%",
                 (unsigned)a->cpu_load_pct, (unsigned)b->cpu_load_pct);
    return a->cpu_load_pct < b->cpu_load_pct ? -1 : 1;
}

static int tier_jobs(const worker_view_t *a, const worker_view_t *b,
                     char *reason, size_t len)
{
    if (a->running_jobs == b->running_jobs)
        return 0;
    if (reason && len)
        snprintf(reason, len, "CPU %u%% tie, %u job%s vs %u job%s",
                 (unsigned)a->cpu_load_pct,
                 (unsigned)a->running_jobs, a->running_jobs == 1 ? "" : "s",
                 (unsigned)b->running_jobs, b->running_jobs == 1 ? "" : "s");
    return a->running_jobs < b->running_jobs ? -1 : 1;
}

static int tier_id(const worker_view_t *a, const worker_view_t *b,
                   char *reason, size_t len)
{
    if (a->id == b->id)
        return 0;
    if (reason && len)
        snprintf(reason, len, "all equal, lower id");
    return a->id < b->id ? -1 : 1;
}

bool lb_better_worker(const worker_view_t *a, const worker_view_t *b, const job_t *job,
                      char *reason, size_t reason_len)
{
    if (reason && reason_len)
        reason[0] = '\0';

    int r;
    if ((r = tier_idle(a, b, reason, reason_len)) != 0)      return r < 0;
    if ((r = tier_cached(a, b, job, reason, reason_len)) != 0) return r < 0;
    if ((r = tier_cpu(a, b, reason, reason_len)) != 0)       return r < 0;
    if ((r = tier_jobs(a, b, reason, reason_len)) != 0)      return r < 0;
    return tier_id(a, b, reason, reason_len) < 0;
}

int lb_choose_worker(const worker_view_t *cands, size_t n, const job_t *job,
                     uint32_t *runner_up_id, char *reason, size_t reason_len)
{
    if (runner_up_id)
        *runner_up_id = 0;
    if (reason && reason_len)
        reason[0] = '\0';
    if (!cands || n == 0)
        return -1;

    int best = 0;
    int second = -1;

    for (size_t i = 1; i < n; i++) {
        if (lb_better_worker(&cands[i], &cands[best], job, NULL, 0)) {
            second = best;
            best = (int)i;
        } else if (second == -1 ||
                   lb_better_worker(&cands[i], &cands[second], job, NULL, 0)) {
            second = (int)i;
        }
    }

    if (second != -1) {
        if (runner_up_id)
            *runner_up_id = cands[second].id;
        lb_better_worker(&cands[best], &cands[second], job, reason, reason_len);
    }

    return best;
}
