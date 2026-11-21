/*
 * job_queue.c - Bounded, thread-safe queue of QUEUED jobs (Section 4A).  (Member 3)
 *
 * Intrusive singly linked list (job->queue_next) with head/tail pointers and a count,
 * all guarded by one mutex. Order is insertion order; the scheduling pass sorts a snapshot
 * (FIFO by submit_time, PRIORITY by effective priority), so queue order itself carries no meaning.
 *
 *  - job_queue_push        : submit path, refuses at JOB_QUEUE_CAPACITY, never blocks.
 *  - job_queue_push_force  : rescued / preempted / migrated jobs, ignores the cap (never dropped).
 *
 * The queue does not own jobs (the job table does) and never changes job->state.
 */
#include "scheduler/job_queue.h"

#include <pthread.h>

static pthread_mutex_t g_queue_lock = PTHREAD_MUTEX_INITIALIZER;
static job_t  *g_head  = NULL;
static job_t  *g_tail  = NULL;
static size_t  g_count = 0;

/* Unlink everything and clear the jobs' queue flags. Caller holds the lock. */
static void reset_locked(void)
{
    job_t *j = g_head;
    while (j) {
        job_t *next = j->queue_next;
        j->queue_next = NULL;
        j->in_queue   = false;
        j = next;
    }
    g_head = g_tail = NULL;
    g_count = 0;
}

/* Append at the tail. Caller holds the lock. */
static proto_err_t append_locked(job_t *job)
{
    if (!job || job->in_queue)          /* NULL, or already queued: would corrupt the list */
        return ERR_BAD_REQUEST;

    job->queue_next = NULL;
    if (g_tail)
        g_tail->queue_next = job;
    else
        g_head = job;
    g_tail = job;
    job->in_queue = true;
    g_count++;
    return ERR_NONE;
}

int job_queue_init(void)
{
    pthread_mutex_lock(&g_queue_lock);
    reset_locked();
    pthread_mutex_unlock(&g_queue_lock);
    return 0;
}

void job_queue_shutdown(void)
{
    pthread_mutex_lock(&g_queue_lock);
    reset_locked();
    pthread_mutex_unlock(&g_queue_lock);
}

proto_err_t job_queue_push(job_t *job)
{
    proto_err_t rc;

    if (!job)
        return ERR_BAD_REQUEST;

    pthread_mutex_lock(&g_queue_lock);
    if (g_count >= JOB_QUEUE_CAPACITY)
        rc = ERR_QUEUE_FULL;            /* caller reports QUEUE_FULL to the client; job is not stored */
    else
        rc = append_locked(job);
    pthread_mutex_unlock(&g_queue_lock);
    return rc;
}

proto_err_t job_queue_push_force(job_t *job)
{
    pthread_mutex_lock(&g_queue_lock);
    proto_err_t rc = append_locked(job);   /* no capacity check on purpose */
    pthread_mutex_unlock(&g_queue_lock);
    return rc;
}

job_t *job_queue_remove(uint32_t job_id)
{
    job_t *found = NULL;

    pthread_mutex_lock(&g_queue_lock);
    job_t *prev = NULL;
    for (job_t *j = g_head; j; prev = j, j = j->queue_next) {
        if (j->id != job_id)
            continue;
        if (prev)
            prev->queue_next = j->queue_next;
        else
            g_head = j->queue_next;
        if (g_tail == j)
            g_tail = prev;
        j->queue_next = NULL;
        j->in_queue   = false;
        g_count--;
        found = j;
        break;
    }
    pthread_mutex_unlock(&g_queue_lock);
    return found;
}

void job_queue_snapshot(job_t **out, size_t max, size_t *count)
{
    size_t n = 0;

    pthread_mutex_lock(&g_queue_lock);
    for (job_t *j = g_head; j && n < max; j = j->queue_next)
        out[n++] = j;
    pthread_mutex_unlock(&g_queue_lock);

    /* Pointers stay valid after unlock: the job table owns jobs and never frees them mid-run.
     * A job may be removed from the queue after the snapshot: the scheduling pass re-checks
     * job->state / job_queue_remove() result before acting on it. */
    if (count)
        *count = n;
}

size_t job_queue_count(void)
{
    pthread_mutex_lock(&g_queue_lock);
    size_t n = g_count;
    pthread_mutex_unlock(&g_queue_lock);
    return n;
}
