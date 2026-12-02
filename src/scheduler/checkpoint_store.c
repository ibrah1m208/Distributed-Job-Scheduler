/*
 * checkpoint_store.c - Latest checkpoint per job + `migrate` (Section 14).  (Member 3)
 *
 * Mutex-protected in-memory store of the latest checkpoint per job (put / get_info /
 * get_copy / drop) and the `migrate` command: the scheduler asks the job's worker to stop it
 * (SIGTERM, SIGKILL 2 s later); when the worker reports STOP_MIGRATED the job is requeued
 * without using an attempt and its old worker is excluded from the next placement.
 *
 * Lock order: job_table_lock -> g_ckpt_mtx (never acquire job_table_lock while holding g_ckpt_mtx).
 */
#include "scheduler/checkpoint_store.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "common/log.h"
#include "scheduler/job_table.h"
#include "scheduler/sched_hooks.h"

typedef struct ckpt_entry {
    uint32_t           job_id;
    uint32_t           seq;
    uint32_t           size;
    void              *data;
    struct timespec    updated_at;
    struct ckpt_entry *next;
} ckpt_entry_t;

static pthread_mutex_t g_ckpt_mtx = PTHREAD_MUTEX_INITIALIZER;
static ckpt_entry_t   *g_ckpts = NULL;

static void free_all_locked(void)
{
    ckpt_entry_t *e = g_ckpts;
    while (e) {
        ckpt_entry_t *next = e->next;
        free(e->data);
        free(e);
        e = next;
    }
    g_ckpts = NULL;
}

static ckpt_entry_t *find_locked(uint32_t job_id)
{
    for (ckpt_entry_t *e = g_ckpts; e; e = e->next)
        if (e->job_id == job_id)
            return e;
    return NULL;
}

int checkpoint_store_init(void)
{
    pthread_mutex_lock(&g_ckpt_mtx);
    free_all_locked();
    pthread_mutex_unlock(&g_ckpt_mtx);
    return 0;
}

void checkpoint_store_shutdown(void)
{
    pthread_mutex_lock(&g_ckpt_mtx);
    free_all_locked();
    pthread_mutex_unlock(&g_ckpt_mtx);
}

int checkpoint_store_put(uint32_t job_id, uint32_t seq, const void *data, uint32_t len)
{
    if (job_id == 0 || (len > 0 && !data))
        return -1;

    void *copy = NULL;
    if (len > 0) {
        copy = malloc(len);
        if (!copy)
            return -1;
        memcpy(copy, data, len);
    }

    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);

    pthread_mutex_lock(&g_ckpt_mtx);
    ckpt_entry_t *e = find_locked(job_id);
    if (!e) {
        e = calloc(1, sizeof *e);
        if (!e) {
            pthread_mutex_unlock(&g_ckpt_mtx);
            free(copy);
            return -1;
        }
        e->job_id = job_id;
        e->next   = g_ckpts;
        g_ckpts   = e;
    } else {
        free(e->data);
    }

    e->seq        = seq;
    e->size       = len;
    e->data       = copy;
    e->updated_at = now;
    pthread_mutex_unlock(&g_ckpt_mtx);
    return 0;
}

bool checkpoint_store_get_info(uint32_t job_id, ckpt_info_t *out)
{
    if (out)
        memset(out, 0, sizeof *out);
    if (job_id == 0)
        return false;

    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);

    pthread_mutex_lock(&g_ckpt_mtx);
    ckpt_entry_t *e = find_locked(job_id);
    if (!e) {
        pthread_mutex_unlock(&g_ckpt_mtx);
        return false;
    }
    if (out) {
        out->job_id  = e->job_id;
        out->seq     = e->seq;
        out->size    = e->size;
        out->age_sec = job_elapsed_sec(&e->updated_at, &now);
        if (out->age_sec < 0.0)
            out->age_sec = 0.0;
    }
    pthread_mutex_unlock(&g_ckpt_mtx);
    return true;
}

int checkpoint_store_get_copy(uint32_t job_id, void **data_out, size_t *len_out, uint32_t *seq_out)
{
    if (data_out) *data_out = NULL;
    if (len_out)  *len_out  = 0;
    if (seq_out)  *seq_out  = 0;
    if (job_id == 0)
        return -1;

    pthread_mutex_lock(&g_ckpt_mtx);
    ckpt_entry_t *e = find_locked(job_id);
    if (!e) {
        pthread_mutex_unlock(&g_ckpt_mtx);
        return -1;
    }

    void *copy = NULL;
    if (e->size > 0) {
        copy = malloc(e->size);
        if (!copy) {
            pthread_mutex_unlock(&g_ckpt_mtx);
            return -1;
        }
        memcpy(copy, e->data, e->size);
    }

    if (data_out) *data_out = copy;
    else          free(copy);
    if (len_out)  *len_out  = e->size;
    if (seq_out)  *seq_out  = e->seq;

    pthread_mutex_unlock(&g_ckpt_mtx);
    return 0;
}

void checkpoint_store_drop(uint32_t job_id)
{
    if (job_id == 0)
        return;

    pthread_mutex_lock(&g_ckpt_mtx);
    ckpt_entry_t *prev = NULL;
    for (ckpt_entry_t *e = g_ckpts; e; prev = e, e = e->next) {
        if (e->job_id != job_id)
            continue;
        if (prev)
            prev->next = e->next;
        else
            g_ckpts = e->next;
        free(e->data);
        free(e);
        break;
    }
    pthread_mutex_unlock(&g_ckpt_mtx);
}

proto_err_t checkpoint_store_migrate(uint32_t job_id, const char *requested_by,
                                     char *msg, size_t msg_len)
{
    if (msg && msg_len)
        msg[0] = '\0';

    const sched_hooks_t *h = sched_hooks();

    job_table_lock();
    job_t *j = job_table_find(job_id);
    if (!j) {
        job_table_unlock();
        if (msg && msg_len) snprintf(msg, msg_len, "Job %u does not exist", (unsigned)job_id);
        return ERR_NO_SUCH_JOB;
    }
    if (requested_by && strcmp(j->user, requested_by) != 0) {
        job_table_unlock();
        if (msg && msg_len) snprintf(msg, msg_len, "Job %u belongs to another user", (unsigned)job_id);
        return ERR_NOT_OWNER;
    }
    if (j->state != JOB_RUNNING || j->assigned_worker_id == JOB_NO_WORKER) {
        job_table_unlock();
        if (msg && msg_len)
            snprintf(msg, msg_len, "Job %u is not RUNNING (state %s), cannot migrate",
                     (unsigned)job_id, job_state_str(j->state));
        return ERR_BAD_REQUEST;
    }
    if (j->migrating) {
        job_table_unlock();
        if (msg && msg_len)
            snprintf(msg, msg_len, "Job %u is already being migrated", (unsigned)job_id);
        return ERR_BAD_REQUEST;
    }

    uint32_t src_wid = j->assigned_worker_id;
    if (!h->migrate_worker_job || h->migrate_worker_job(src_wid, job_id) != 0) {
        job_table_unlock();
        if (msg && msg_len)
            snprintf(msg, msg_len, "Could not reach Worker %u to migrate Job %u",
                     (unsigned)src_wid, (unsigned)job_id);
        return ERR_BAD_REQUEST;
    }

    /* The job stays RUNNING (and keeps its resources) until the worker reports STOP_MIGRATED:
     * it gets SIGTERM, 2 s to write a last checkpoint, then SIGKILL. job_table_on_stopped()
     * then requeues it without using an attempt and excludes this worker for the next pass. */
    j->migrating          = true;
    j->excluded_worker_id = src_wid;
    log_line("SCHEDULER", "Job %u migrating off Worker %u (requested by %s)",
             (unsigned)job_id, (unsigned)src_wid, requested_by ? requested_by : "system");
    job_table_unlock();

    ckpt_info_t ck;
    if (msg && msg_len) {
        if (checkpoint_store_get_info(job_id, &ck))
            snprintf(msg, msg_len, "[Client] Migrating Job %u off Worker %u. "
                     "It will resume from checkpoint #%u.",
                     (unsigned)job_id, (unsigned)src_wid, (unsigned)ck.seq);
        else
            snprintf(msg, msg_len, "[Client] Migrating Job %u off Worker %u. "
                     "No checkpoint yet, it will restart from the beginning.",
                     (unsigned)job_id, (unsigned)src_wid);
    }
    return ERR_NONE;
}
