/*
 * preempt.c - Priority 1 preemption.  (Member 3)
 *
 * TODO Step 9: victim selection (lowest prio first, newest first, minimal set),
 *              kill via hooks, push_force, hold flag, hold release.
 */
#include "scheduler/preempt.h"

bool preempt_try(job_t *prio1_job)
{
    (void)prio1_job;                   /* TODO Step 9 */
    return false;
}

void preempt_release_holds(uint32_t prio1_job_id)
{
    (void)prio1_job_id;                /* TODO Step 9 */
}
