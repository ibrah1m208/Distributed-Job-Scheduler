/*
 * checkpoint_store.h - Latest checkpoint per job + `migrate` (Section 14).
 * Owner: Member 3.  Thread-safe (own mutex).
 */
#ifndef SCHEDULER_CHECKPOINT_STORE_H
#define SCHEDULER_CHECKPOINT_STORE_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "common/proto.h"

typedef struct {
    uint32_t job_id;
    uint32_t seq;        /* checkpoint number */
    uint32_t size;       /* bytes */
    double   age_sec;
} ckpt_info_t;

int  checkpoint_store_init(void);
void checkpoint_store_shutdown(void);

/* MSG_CHECKPOINT from a worker: keep only the latest per job. */
int  checkpoint_store_put(uint32_t job_id, uint32_t seq, const void *data, uint32_t len);

bool checkpoint_store_get_info(uint32_t job_id, ckpt_info_t *out);

/* Malloc'd copy of the blob for dispatch. Returns 0 and fills data_out, len_out, seq_out; -1 if none.
 * Caller frees *data_out. */
int  checkpoint_store_get_copy(uint32_t job_id, void **data_out, size_t *len_out, uint32_t *seq_out);

void checkpoint_store_drop(uint32_t job_id);   /* job reached a terminal state */

/* `migrate <job_id>`: validate (exists, owner, RUNNING, not already migrating), ask the
 * worker to stop it (hooks->migrate_worker_job) and mark it migrating. The job is requeued
 * (no attempt used, source worker excluded) when the worker reports STOP_MIGRATED, see
 * job_table_on_stopped(). On success msg holds the text for the client; otherwise a clear
 * error (ERR_NO_SUCH_JOB / ERR_NOT_OWNER / ERR_BAD_REQUEST). */
proto_err_t checkpoint_store_migrate(uint32_t job_id, const char *requested_by,
                                     char *msg, size_t msg_len);

#endif /* SCHEDULER_CHECKPOINT_STORE_H */
