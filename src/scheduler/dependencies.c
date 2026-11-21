/*
 * dependencies.c - -depends-on / -group.  (Member 3)
 *
 * TODO Step 7: parse "1,2,g3", group expansion, WAITING -> QUEUED, cascade cancel.
 */
#include "scheduler/dependencies.h"

#include <string.h>

proto_err_t dependencies_parse(const char *dep_str, uint32_t *out_ids, size_t max,
                               uint32_t *out_count, char *err, size_t err_len)
{
    (void)dep_str; (void)out_ids; (void)max;
    if (out_count) *out_count = 0;
    if (err && err_len) err[0] = '\0';
    return ERR_NONE;                   /* TODO Step 7 */
}

job_state_t dependencies_initial_state(job_t *job)
{
    (void)job;
    return JOB_QUEUED;                 /* TODO Step 7 */
}

void dependencies_on_job_terminal(uint32_t job_id, job_state_t final_state)
{
    (void)job_id; (void)final_state;   /* TODO Step 7 */
}
