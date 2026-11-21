/*
 * job_table.c - Job table, state machine, submit / cancel / rescue.  (Member 3)
 *
 * TODO Step 1: real table (hash or list + next-id counter starting at 1)
 * TODO Step 3: job_set_state notifications, rescue, cancel, status snapshot
 */
#include "scheduler/job_table.h"

#include <string.h>

#include "common/log.h"
#include "common/proto_ext.h"
#include "scheduler/sched_hooks.h"

static pthread_mutex_t g_table_lock = PTHREAD_MUTEX_INITIALIZER;

int  job_table_init(void)     { return 0; }
void job_table_shutdown(void) { }
void job_table_lock(void)     { pthread_mutex_lock(&g_table_lock); }
void job_table_unlock(void)   { pthread_mutex_unlock(&g_table_lock); }

void job_now(struct timespec *ts)
{
    clock_gettime(CLOCK_MONOTONIC, ts);
}

double job_elapsed_sec(const struct timespec *from, const struct timespec *to)
{
    return (double)(to->tv_sec - from->tv_sec) +
           (double)(to->tv_nsec - from->tv_nsec) / 1e9;
}

job_t *job_table_find(uint32_t job_id)
{
    (void)job_id;                      /* TODO Step 1 */
    return NULL;
}

/* Single choke point for every state change (Section 7: log every transition). */
void job_set_state(job_t *job, job_state_t new_state, const char *reason)
{
    job_state_t old = job->state;
    job->state = new_state;
    log_line("SCHEDULER", "Job %u %s -> %s (%s)", job->id,
             job_state_str(old), job_state_str(new_state), reason ? reason : "");
    /* TODO Step 3: sched_notify(job->user, "[Event] ..."), terminal-state bookkeeping */
}

proto_err_t job_table_submit(const job_spec_t *spec, const char *user,
                             uint32_t *job_id_out, job_state_t *state_out,
                             char *err_msg, size_t err_len)
{
    (void)spec; (void)user;            /* TODO Step 3 / 7 / 10 */
    if (job_id_out) *job_id_out = 0;
    if (state_out)  *state_out  = JOB_QUEUED;
    if (err_msg && err_len) strncpy(err_msg, "not implemented", err_len - 1);
    return ERR_BAD_REQUEST;
}

proto_err_t job_table_get_status(uint32_t job_id, job_status_t *out)
{
    (void)job_id;                      /* TODO Step 3 / 12 */
    memset(out, 0, sizeof *out);
    return ERR_NO_SUCH_JOB;
}

proto_err_t job_table_cancel(uint32_t job_id, const char *requested_by)
{
    (void)job_id; (void)requested_by;  /* TODO Step 3 */
    return ERR_NO_SUCH_JOB;
}

bool job_table_exists(uint32_t job_id)
{
    (void)job_id;
    return false;
}

size_t job_table_group_members(uint32_t group_id, uint32_t *out, size_t max)
{
    (void)group_id; (void)out; (void)max;   /* TODO Step 7 */
    return 0;
}

void job_table_rescue(uint32_t dead_worker_id)
{
    (void)dead_worker_id;              /* TODO Step 3: RUNNING -> LOST -> QUEUED / FAILED_PERMANENT */
}

void job_table_on_finished(uint32_t job_id, int32_t exit_code, int32_t term_signal, const char *reason)
{
    (void)job_id; (void)exit_code; (void)term_signal; (void)reason;   /* TODO Step 3 */
}

void job_table_on_stopped(uint32_t job_id, uint32_t kind, const char *reason)
{
    (void)job_id; (void)kind; (void)reason;   /* TODO: STOP_PREEMPTED / MIGRATED / REJECTED -> requeue, no attempt */
}

void job_table_on_stats(uint32_t job_id, uint64_t peak_rss_kb, uint64_t cpu_ms, uint64_t page_faults)
{
    (void)job_id; (void)peak_rss_kb; (void)cpu_ms; (void)page_faults;
}

void job_table_on_telemetry(uint32_t job_id, uint64_t rss_kb, uint64_t peak_rss_kb,
                            uint64_t page_faults, uint64_t cpu_ms)
{
    (void)job_id; (void)rss_kb; (void)peak_rss_kb; (void)page_faults; (void)cpu_ms;
}

void job_table_on_need_binary(uint32_t job_id, uint32_t worker_id, const char *sha1)
{
    (void)job_id; (void)worker_id; (void)sha1;   /* TODO Step 11: cache_map_remove + re-dispatch full binary */
}
