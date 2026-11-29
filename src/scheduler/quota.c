/*
 * quota.c - Fair-share 50% rule (Section 11).  (Member 3)
 *
 * Step 8: per-user running cores, strict > 50% test (user_cores * 2 > total),
 *         and cross-pass (u1, u2) log deduplication (drops pairs only once they
 *         stop occurring, so heartbeat kicks do not spam the log).
 */
#include "scheduler/quota.h"

#include <stdio.h>
#include <string.h>

#include "common/log.h"

#define QUOTA_DEDUP_MAX 128

typedef struct {
    char u1[USERNAME_MAX_LEN + 1];
    char u2[USERNAME_MAX_LEN + 1];
    bool seen_this_pass;
} quota_pair_t;

static quota_pair_t g_dedup[QUOTA_DEDUP_MAX];
static size_t       g_dedup_n = 0;

void quota_begin_pass(void)
{
    /* Compact out pairs that did not occur in the previous pass, and reset flags. */
    size_t keep = 0;
    for (size_t i = 0; i < g_dedup_n; i++) {
        if (g_dedup[i].seen_this_pass) {
            g_dedup[i].seen_this_pass = false;
            g_dedup[keep++] = g_dedup[i];
        }
    }
    g_dedup_n = keep;
}

typedef struct {
    const char *user;
    uint32_t    cores;
} user_cores_ctx_t;

static void sum_user_cores_cb(job_t *j, void *arg)
{
    user_cores_ctx_t *ctx = (user_cores_ctx_t *)arg;
    if (j->state == JOB_RUNNING && strcmp(j->user, ctx->user) == 0)
        ctx->cores += j->spec.cores;
}

bool quota_user_over(const char *user, uint32_t total_cluster_cores)
{
    if (!user || !user[0] || total_cluster_cores == 0)
        return false;

    user_cores_ctx_t ctx = { .user = user, .cores = 0 };
    job_table_foreach(sum_user_cores_cb, &ctx);

    /* Strict > 50%: exactly 50% (e.g. 2/4) is NOT over quota. */
    return (uint64_t)ctx.cores * 2ULL > (uint64_t)total_cluster_cores;
}

static bool dedup_seen_or_add(const char *u1, const char *u2)
{
    for (size_t i = 0; i < g_dedup_n; i++) {
        if (strcmp(g_dedup[i].u1, u1) == 0 && strcmp(g_dedup[i].u2, u2) == 0) {
            g_dedup[i].seen_this_pass = true;
            return true;
        }
    }
    if (g_dedup_n < QUOTA_DEDUP_MAX) {
        snprintf(g_dedup[g_dedup_n].u1, sizeof g_dedup[g_dedup_n].u1, "%s", u1);
        snprintf(g_dedup[g_dedup_n].u2, sizeof g_dedup[g_dedup_n].u2, "%s", u2);
        g_dedup[g_dedup_n].seen_this_pass = true;
        g_dedup_n++;
    }
    return false;
}

bool quota_should_skip(const job_t *job, job_t *const *queued, size_t n,
                       uint32_t total_cluster_cores)
{
    if (!job || !queued || n == 0 || total_cluster_cores == 0)
        return false;

    if (!quota_user_over(job->user, total_cluster_cores))
        return false;

    const job_t *other = NULL;
    for (size_t i = 0; i < n; i++) {
        const job_t *q = queued[i];
        if (!q || q->state != JOB_QUEUED)
            continue;
        if (strcmp(q->user, job->user) == 0)
            continue;
        if (!quota_user_over(q->user, total_cluster_cores)) {
            other = q;
            break;
        }
    }

    if (!other)
        return false;

    if (!dedup_seen_or_add(job->user, other->user)) {
        log_line("SCHEDULER",
                 "Skipping Job %u (user %s, quota exceeded) in favor of Job %u (user %s)",
                 (unsigned)job->id, job->user, (unsigned)other->id, other->user);
    }
    return true;
}
