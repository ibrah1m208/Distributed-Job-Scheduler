#ifndef WORKER_DIAGNOSE_H
#define WORKER_DIAGNOSE_H
/* Section 5E: turn a waitpid() status into a human-readable diagnosis. */
#include <stddef.h>
#include <stdint.h>

/* Why the WORKER killed a job (if it did). KILL_NONE = the job died on its own. */
typedef enum {
    KILL_NONE = 0, KILL_TIMEOUT, KILL_CANCEL, KILL_PREEMPT, KILL_MIGRATE, KILL_MEMORY
} kill_reason_t;

typedef enum {
    JOBEND_COMPLETED = 0, JOBEND_FAILED, JOBEND_CANCELLED, JOBEND_PREEMPTED, JOBEND_MIGRATED, JOBEND_REJECTED
} jobend_t;

/* Fills `out` with the diagnosis, sets *exit_code (-1 if signalled) and
 * *term_signal (0 if exited), and returns the RES_* status for job_result_t. */
jobend_t diagnose_status(int wait_status, kill_reason_t reason, uint32_t time_sec,
                         uint32_t ram_mb, char *out, size_t cap,
                         int *exit_code, int *term_signal);

#endif
