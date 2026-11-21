#ifndef WORKER_CHECKPOINT_H
#define WORKER_CHECKPOINT_H
/* Section 14 (worker side). Job writes $OSN_CHECKPOINT_DIR/state via rename();
 * we poll stat() every 500 ms and ship new states to the scheduler. */
#include "common/proto_ext.h"
#include "worker/job_runner.h"

#define CHECKPOINT_POLL_MS 500
#define MIGRATE_GRACE_MS   2000     /* SIGTERM, then SIGKILL after this long */

int  checkpoint_start(void);                                    /* poller thread */
/* Before fork: ensure checkpoint dir exists and write any restored state into it. */
int  checkpoint_prepare_locked(job_t *j);
/* MSG_CHECKPOINT_RESTORE arrives BEFORE the job's MSG_JOB_ASSIGN: stash it by job_id... */
void checkpoint_on_restore(const msg_checkpoint_t *h, const void *data);
/* ...and move it into the job when the assign arrives. 1 if there was one. Lock held. */
int  checkpoint_attach_stash_locked(job_t *j);
/* Send a CHECKPOINT message if state changed. Lock held. 1 = sent, 0 = nothing new. */
int  checkpoint_poll_locked(job_t *j);
/* Migration: SIGTERM now, monitor thread SIGKILLs after MIGRATE_GRACE_MS. Lock held. */
void checkpoint_begin_migrate_locked(job_t *j);

#endif
