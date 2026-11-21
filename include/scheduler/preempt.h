/*
 * preempt.h - Priority 1 preemption of -preemptible jobs (Section 10).
 * Owner: Member 3.
 */
#ifndef SCHEDULER_PREEMPT_H
#define SCHEDULER_PREEMPT_H

#include <stdbool.h>
#include <stdint.h>

#include "scheduler/job_table.h"

/* Step 4 of the pass, priority-1 jobs only. Find the worker where killing the fewest
 * preemptible jobs (lowest prio first, newest first) frees enough resources, kill them,
 * requeue them (push_force, NO attempt used, held_by_prio1_job_id = prio1_job->id).
 * Returns true if victims were evicted (the prio-1 job will fit on a later pass).
 * Caller holds job_table_lock. */
bool preempt_try(job_t *prio1_job);

/* Clear holds that were set for `prio1_job_id` (it started, was cancelled, or failed).
 * Caller holds job_table_lock. */
void preempt_release_holds(uint32_t prio1_job_id);

#endif /* SCHEDULER_PREEMPT_H */
