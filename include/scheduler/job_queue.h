/*
 * job_queue.h - Bounded, thread-safe queue of QUEUED jobs (Section 4A).
 * Owner: Member 3.  Capacity JOB_QUEUE_CAPACITY (1024).
 */
#ifndef SCHEDULER_JOB_QUEUE_H
#define SCHEDULER_JOB_QUEUE_H

#include <stddef.h>
#include <stdint.h>

#include "common/proto.h"
#include "scheduler/job_table.h"

int  job_queue_init(void);
void job_queue_shutdown(void);

/* Normal submission path. Never blocks. Returns ERR_NONE or ERR_QUEUE_FULL. */
proto_err_t job_queue_push(job_t *job);

/* Internal re-queue (rescued / preempted / migrated / cron?no: cron uses push).
 * Bypasses the capacity cap - such jobs must never be dropped. Always ERR_NONE. */
proto_err_t job_queue_push_force(job_t *job);

/* Unlink a job by id (cancel, or scheduler picked it). Returns it, or NULL if absent. */
job_t *job_queue_remove(uint32_t job_id);

/* Copy up to `max` queued job pointers (queue order) into `out`; *count = number copied. */
void job_queue_snapshot(job_t **out, size_t max, size_t *count);

size_t job_queue_count(void);

#endif /* SCHEDULER_JOB_QUEUE_H */
