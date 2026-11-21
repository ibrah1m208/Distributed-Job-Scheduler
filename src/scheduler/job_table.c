/*
 * job_table.c - Job table, state machine, submit / cancel / rescue.  (Member 3)
 *
 * Step 1 (done): storage - hash table (chained via job->table_next), id counter starting at 1,
 *                create / find / exists / foreach / group lookup, timing bookkeeping in job_set_state.
 * TODO Step 3 : job_set_state notifications, rescue, cancel, status snapshot, worker-event handlers
 * TODO Step 7 : submit with dependencies / cron
 *
 * Jobs are heap-allocated, kept after they finish (so `status` works on history), and freed only
 * in job_table_init()/job_table_shutdown().
 */
#include "scheduler/job_table.h"

#include <stdlib.h>
#include <string.h>

#include "common/log.h"
#include "common/proto_ext.h"
#include "scheduler/sched_hooks.h"

#define JOB_BUCKETS 256

static pthread_mutex_t g_table_lock = PTHREAD_MUTEX_INITIALIZER;
static job_t          *g_buckets[JOB_BUCKETS];
static uint32_t        g_next_id = 1;

/* Caller holds the lock. */
static void free_all_locked(void)
{
    for (size_t b = 0; b < JOB_BUCKETS; b++) {
        job_t *j = g_buckets[b];
        while (j) {
            job_t *next = j->table_next;
            free(j);
            j = next;
        }
        g_buckets[b] = NULL;
    }
}

int job_table_init(void)
{
    pthread_mutex_lock(&g_table_lock);
    free_all_locked();
    g_next_id = 1;
    pthread_mutex_unlock(&g_table_lock);
    return 0;
}

void job_table_shutdown(void)
{
    pthread_mutex_lock(&g_table_lock);
    free_all_locked();
    pthread_mutex_unlock(&g_table_lock);
}

void job_table_lock(void)   { pthread_mutex_lock(&g_table_lock); }
void job_table_unlock(void) { pthread_mutex_unlock(&g_table_lock); }

void job_now(struct timespec *ts)
{
    clock_gettime(CLOCK_MONOTONIC, ts);
}

double job_elapsed_sec(const struct timespec *from, const struct timespec *to)
{
    return (double)(to->tv_sec - from->tv_sec) +
           (double)(to->tv_nsec - from->tv_nsec) / 1e9;
}

/* ---------------------------------------------------------------- storage (Step 1) */

job_t *job_table_create(const job_spec_t *spec, const char *user)
{
    if (!spec || !user)
        return NULL;

    job_t *j = calloc(1, sizeof *j);
    if (!j)
        return NULL;

    j->id = g_next_id++;
    strncpy(j->user, user, USERNAME_MAX_LEN);       /* calloc'd: always NUL-terminated */
    j->spec  = *spec;
    j->state = JOB_QUEUED;                          /* initial, not logged; caller may switch to WAITING */
    job_now(&j->submit_time);
    j->queued_since = j->submit_time;
    j->assigned_worker_id = JOB_NO_WORKER;
    j->excluded_worker_id = JOB_NO_WORKER;

    size_t b = j->id % JOB_BUCKETS;
    j->table_next = g_buckets[b];
    g_buckets[b]  = j;
    return j;
}

job_t *job_table_find(uint32_t job_id)
{
    if (job_id == 0)
        return NULL;
    for (job_t *j = g_buckets[job_id % JOB_BUCKETS]; j; j = j->table_next)
        if (j->id == job_id)
            return j;
    return NULL;
}

void job_table_foreach(void (*fn)(job_t *job, void *arg), void *arg)
{
    for (size_t b = 0; b < JOB_BUCKETS; b++)
        for (job_t *j = g_buckets[b]; j; j = j->table_next)
            fn(j, arg);
}

bool job_table_exists(uint32_t job_id)
{
    pthread_mutex_lock(&g_table_lock);
    bool found = job_table_find(job_id) != NULL;
    pthread_mutex_unlock(&g_table_lock);
    return found;
}

static int cmp_u32(const void *a, const void *b)
{
    uint32_t x = *(const uint32_t *)a, y = *(const uint32_t *)b;
    return (x > y) - (x < y);
}

/* Ids of every job (any state) whose -group is group_id, ascending. Used to expand g<id> (Section 8). */
size_t job_table_group_members(uint32_t group_id, uint32_t *out, size_t max)
{
    size_t n = 0;

    if (group_id == 0 || !out)
        return 0;

    pthread_mutex_lock(&g_table_lock);
    for (size_t b = 0; b < JOB_BUCKETS; b++)
        for (job_t *j = g_buckets[b]; j && n < max; j = j->table_next)
            if (j->spec.group_id == group_id)
                out[n++] = j->id;
    pthread_mutex_unlock(&g_table_lock);

    qsort(out, n, sizeof out[0], cmp_u32);
    return n;
}

/* ---------------------------------------------------------------- state machine */

/* Single choke point for every state change (Section 7: log every transition). Caller holds the lock. */
void job_set_state(job_t *job, job_state_t new_state, const char *reason)
{
    job_state_t old = job->state;
    job->state = new_state;

    if (new_state == JOB_QUEUED)
        job_now(&job->queued_since);            /* aging restarts every time the job re-enters the queue */
    else if (new_state == JOB_RUNNING)
        job_now(&job->start_time);
    else if (job_state_is_terminal(new_state))
        job_now(&job->finish_time);

    log_line("SCHEDULER", "Job %u %s -> %s (%s)", job->id,
             job_state_str(old), job_state_str(new_state), reason ? reason : "");
    /* TODO Step 3: sched_notify(job->user, "[Event] ..."), dependencies / preempt-hold hooks */
}

/* ---------------------------------------------------------------- still stubs */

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
