/*
 * quota.c - Fair-share 50% rule.  (Member 3)
 *
 * TODO Step 8: per-user running cores, strict > 50% test, per-pass log dedup set.
 */
#include "scheduler/quota.h"

void quota_begin_pass(void)
{
    /* TODO Step 8: clear dedup set */
}

bool quota_user_over(const char *user, uint32_t total_cluster_cores)
{
    (void)user; (void)total_cluster_cores;   /* TODO Step 8 */
    return false;
}

bool quota_should_skip(const job_t *job, job_t *const *queued, size_t n,
                       uint32_t total_cluster_cores)
{
    (void)job; (void)queued; (void)n; (void)total_cluster_cores;   /* TODO Step 8 */
    return false;
}
