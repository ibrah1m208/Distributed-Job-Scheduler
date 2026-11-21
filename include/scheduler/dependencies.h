/*
 * dependencies.h - -depends-on / -group handling (Section 8).
 * Owner: Member 3.
 */
#ifndef SCHEDULER_DEPENDENCIES_H
#define SCHEDULER_DEPENDENCIES_H

#include <stddef.h>
#include <stdint.h>

#include "common/proto.h"
#include "scheduler/job_table.h"

/* Parse "1,2,g3". g<id> expands to the CURRENT members of group <id>.
 * Rejects unknown job ids / empty groups with ERR_BAD_REQUEST (+ err text).
 * Caller must hold job_table_lock (it reads the table). */
proto_err_t dependencies_parse(const char *dep_str, uint32_t *out_ids, size_t max,
                               uint32_t *out_count, char *err, size_t err_len);

/* Decide the initial state of a freshly created job: WAITING if any dependency is not
 * COMPLETED yet (sets remaining_deps), else QUEUED. Caller holds job_table_lock. */
job_state_t dependencies_initial_state(job_t *job);

/* A job reached a terminal state. COMPLETED -> unblock dependents; FAILED / FAILED_PERMANENT /
 * CANCELLED -> cascade-cancel WAITING dependents (recursively, cycle-safe).
 * Caller holds job_table_lock. */
void dependencies_on_job_terminal(uint32_t job_id, job_state_t final_state);

#endif /* SCHEDULER_DEPENDENCIES_H */
