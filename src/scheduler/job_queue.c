/*
 * job_queue.c - Bounded thread-safe queue.  (Member 3)
 *
 * TODO Step 2: intrusive list (job->queue_next) + count under one mutex;
 *              push fails with ERR_QUEUE_FULL at JOB_QUEUE_CAPACITY, push_force never does.
 */
#include "scheduler/job_queue.h"

#include <pthread.h>

static pthread_mutex_t g_queue_lock = PTHREAD_MUTEX_INITIALIZER;

int  job_queue_init(void)     { return 0; }
void job_queue_shutdown(void) { }

proto_err_t job_queue_push(job_t *job)
{
    (void)job;                         /* TODO Step 2 */
    pthread_mutex_lock(&g_queue_lock);
    pthread_mutex_unlock(&g_queue_lock);
    return ERR_BAD_REQUEST;
}

proto_err_t job_queue_push_force(job_t *job)
{
    (void)job;                         /* TODO Step 2 */
    return ERR_BAD_REQUEST;
}

job_t *job_queue_remove(uint32_t job_id)
{
    (void)job_id;
    return NULL;
}

void job_queue_snapshot(job_t **out, size_t max, size_t *count)
{
    (void)out; (void)max;
    if (count) *count = 0;
}

size_t job_queue_count(void)
{
    return 0;
}
