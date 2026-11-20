#ifndef WORKER_CHECKPOINT_H
#define WORKER_CHECKPOINT_H
/* Section 14 (worker side). Job writes $OSN_CHECKPOINT_DIR/state via rename();
 * we poll stat() every 500 ms and ship new states to the scheduler. */
#include "worker/job_runner.h"

#define CHECKPOINT_POLL_MS 500
#define MIGRATE_GRACE_MS   2000     /* SIGTERM, then SIGKILL after this long */

int  checkpoint_start(void);                                    /* poller thread */
/* Before fork: ensure checkpoint dir exists and write any restored state into it. */
int  checkpoint_prepare_locked(job_t *j);
/* Main loop: CHECKPOINT_RESTORE message (header + data). */
void checkpoint_on_restore(const checkpoint_hdr_t *h, const void *data);
/* Send a CHECKPOINT message if state changed. Lock held. 1 = sent, 0 = nothing new. */
int  checkpoint_poll_locked(job_t *j);
/* Migration: SIGTERM now, monitor thread SIGKILLs after MIGRATE_GRACE_MS. Lock held. */
void checkpoint_begin_migrate_locked(job_t *j);

#endif
