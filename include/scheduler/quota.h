/*
 * quota.h - Fair-share: no user may hog > 50% of cluster cores (Section 11).
 * Owner: Member 3.
 */
#ifndef SCHEDULER_QUOTA_H
#define SCHEDULER_QUOTA_H

#include <stdbool.h>
#include <stddef.h>

#include "scheduler/job_table.h"

/* Call at the start of every pass: clears the per-pass log-dedup set. */
void quota_begin_pass(void);

/* user_cores > 0.50 * total_cluster_cores (STRICT; exactly 50% is fine).
 * total = cores of all workers not DEAD. Caller holds job_table_lock. */
bool quota_user_over(const char *user, uint32_t total_cluster_cores);

/* Should `job` be skipped this pass? True if its user is over quota AND some other,
 * not-over-quota user has a QUEUED job in queued[0..n-1]. Logs
 *   [SCHEDULER] Skipping Job <a> (user <u1>, quota exceeded) in favor of Job <b> (user <u2>)
 * at most once per (u1,u2) pair per pass. */
bool quota_should_skip(const job_t *job, job_t *const *queued, size_t n,
                       uint32_t total_cluster_cores);

#endif /* SCHEDULER_QUOTA_H */
