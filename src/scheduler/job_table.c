/*
 * job_table.c - Job table, state machine, submit / cancel / rescue.  (Member 3)
 *
 *  - Storage: hash table chained via job->table_next, ids start at 1, never reused.
 *  - job_set_state(): the single choke point for every job state change. It logs the
 *    transition (Section 7), pushes the owner's [Event] (Section 3), triggers dependency
 *    unblocking / cascading cancels (Section 8), drops the checkpoint of a finished job
 *    (Section 14), releases preemption holds (Section 10) and ends `logs -f` followers.
 *  - Client entry points: submit (incl. -every / -depends-on), status, cancel.
 *  - Worker events: finished / stopped (cancel, preempt, migrate, reject) / stats /
 *    telemetry / need-binary, and rescue of jobs on a DEAD worker (Section 4C).
 *
 * Jobs are heap-allocated, kept after they finish (so `status` works on history), and freed only
 * in job_table_init()/job_table_shutdown().
 */
#include "scheduler/job_table.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "common/log.h"
#include "common/proto.h"
#include "common/sha1.h"
#include "scheduler/cache_map.h"
#include "scheduler/checkpoint_store.h"
#include "scheduler/cron.h"
#include "scheduler/dependencies.h"
#include "scheduler/job_queue.h"
#include "scheduler/preempt.h"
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

/* ---------------------------------------------------------------- storage */

job_t *job_table_create(const job_spec_t *spec, const char *user)
{
    if (!spec || !user)
        return NULL;

    job_t *j = calloc(1, sizeof *j);
    if (!j)
        return NULL;

    j->id = g_next_id++;
    snprintf(j->user, sizeof j->user, "%s", user);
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

    if (new_state != JOB_RUNNING)
        job->migrating = false;
    if (new_state == JOB_QUEUED) {
        job_now(&job->queued_since);            /* aging restarts every time the job re-enters the queue */
        job->aged_prio = 0;                     /* ... and so does the "aged:" log line */
    }
    else if (new_state == JOB_RUNNING)
        job_now(&job->start_time);
    else if (job_state_is_terminal(new_state))
        job_now(&job->finish_time);

    log_line("SCHEDULER", "Job %u %s -> %s (%s)", (unsigned)job->id,
             job_state_str(old), job_state_str(new_state), reason ? reason : "");

    /* client_handler_notify_event() prepends "[Event] " automatically. */
    switch (new_state) {
    case JOB_RUNNING:
        if (job->attempts > 0)
            sched_notify(job->user, "Job %u (attempt %u) RUNNING on Worker %u.",
                         (unsigned)job->id, (unsigned)(job->attempts + 1),
                         (unsigned)job->assigned_worker_id);
        else
            sched_notify(job->user, "Job %u RUNNING on Worker %u.",
                         (unsigned)job->id, (unsigned)job->assigned_worker_id);
        break;
    case JOB_COMPLETED:
        sched_notify(job->user, "Job %u COMPLETED successfully.", (unsigned)job->id);
        break;
    case JOB_FAILED:
        sched_notify(job->user, "Job %u FAILED. Reason: %s",
                     (unsigned)job->id, reason && reason[0] ? reason : "unknown");
        break;
    case JOB_FAILED_PERMANENT:
        sched_notify(job->user, "Job %u FAILED_PERMANENT (exceeded %u attempts).",
                     (unsigned)job->id, (unsigned)JOB_MAX_ATTEMPTS);
        break;
    case JOB_CANCELLED: {
        /* The log line says "kill sent, requested by X"; the user only needs "requested by X". */
        const char *why = reason && reason[0] ? reason : "cancelled";
        if (strncmp(why, "kill sent, ", 11) == 0)
            why += 11;
        sched_notify(job->user, "Job %u %s -> CANCELLED (%s).",
                     (unsigned)job->id, job_state_str(old), why);
        break;
    }
    case JOB_QUEUED:
        if (old == JOB_LOST)
            sched_notify(job->user, "Job %u (attempt %u) moved back to QUEUED.",
                         (unsigned)job->id, (unsigned)job->attempts);
        break;
    default:
        break;
    }

    if (job_state_is_terminal(new_state)) {
        dependencies_on_job_terminal(job->id, new_state);
        checkpoint_store_drop(job->id);
        const sched_hooks_t *h = sched_hooks();
        if (h->job_terminal)
            h->job_terminal(job->id);
    }
    if (new_state == JOB_RUNNING || job_state_is_terminal(new_state))
        preempt_release_holds(job->id);
}

/* ---------------------------------------------------------------- client entry points */

static void set_err(char *buf, size_t len, const char *msg)
{
    if (buf && len > 0)
        snprintf(buf, len, "%s", msg ? msg : "");
}

/* Section 13: "The scheduler process has to be able to read [the binary]".
 * The client sends its own realpath(), which only matches the scheduler's filesystem when
 * both run on the same machine. For a client on another laptop (TEST.md: "any two members
 * may be asked to run clients") try the path's trailing parts relative to the scheduler's
 * working directory, longest first, keeping at least one directory component:
 *   /home/alice/osn/sample_test/hello -> home/alice/osn/sample_test/hello, alice/osn/...,
 *   osn/sample_test/hello, sample_test/hello.
 * Bare command names ("ls") are left alone: the worker runs them from PATH. */
static void resolve_binary_path(job_spec_t *spec)
{
    const char *p = spec->binary_path;
    if (!strchr(p, '/'))
        return;

    struct stat st;
    char *abs = NULL;
    if (stat(p, &st) == 0 && S_ISREG(st.st_mode)) {
        abs = realpath(p, NULL);
    } else {
        for (const char *s = strchr(p, '/'); s; s = strchr(s, '/')) {
            while (*s == '/')
                s++;
            if (!strchr(s, '/'))
                break;                                  /* never match on a bare file name */
            if (stat(s, &st) == 0 && S_ISREG(st.st_mode) && (abs = realpath(s, NULL)) != NULL) {
                log_line("SCHEDULER", "Binary %s not found on the scheduler, using %s", p, abs);
                break;
            }
        }
    }

    if (!abs) {
        log_line("SCHEDULER", "WARNING: scheduler cannot read %s; the worker will try to run "
                 "it by path (no transfer)", p);
        return;
    }
    if (strlen(abs) < sizeof spec->binary_path)
        memcpy(spec->binary_path, abs, strlen(abs) + 1);
    free(abs);
}

proto_err_t job_table_submit(const job_spec_t *spec, const char *user,
                             uint32_t *job_id_out, job_state_t *state_out,
                             char *err_msg, size_t err_len)
{
    if (job_id_out) *job_id_out = 0;
    if (state_out)  *state_out  = JOB_QUEUED;
    set_err(err_msg, err_len, "");

    if (!spec || !user || !user[0]) {
        set_err(err_msg, err_len, "invalid submit arguments");
        return ERR_BAD_REQUEST;
    }
    if (spec->binary_path[0] == '\0' || spec->cores == 0 || spec->ram_mb == 0 ||
        spec->time_sec == 0 || spec->prio < 1 || spec->prio > JOB_PRIO_MAX) {
        set_err(err_msg, err_len, "invalid job resource or priority parameters");
        return ERR_BAD_REQUEST;
    }
    if (spec->depends_count > MAX_DEPS) {
        set_err(err_msg, err_len, "too many dependencies");
        return ERR_BAD_REQUEST;
    }
    job_spec_t resolved = *spec;                /* cron templates store the resolved path too */
    resolve_binary_path(&resolved);
    spec = &resolved;

    if (spec->cron_every_sec > 0) {
        if (spec->depends_count > 0) {
            set_err(err_msg, err_len, "cannot combine -every with -depends-on");
            return ERR_BAD_REQUEST;
        }
        if (state_out)
            *state_out = JOB_QUEUED;
        return cron_add_template(spec, user, job_id_out, err_msg, err_len);
    }

    /* Inspect binary outside the table lock: readable regular file -> hash + transfer;
     * otherwise treat as a bare PATH command (e.g. "ls") with no transfer. */
    bool     is_path_cmd = true;
    uint64_t binary_size = 0;
    char     binary_sha1[SHA1_HEX_LEN];
    binary_sha1[0] = '\0';

    struct stat st;
    if (stat(spec->binary_path, &st) == 0 && S_ISREG(st.st_mode) &&
        access(spec->binary_path, R_OK) == 0) {
        if (sha1_file(spec->binary_path, binary_sha1) == 0) {
            is_path_cmd = false;
            binary_size = (uint64_t)st.st_size;
        }
    }

    pthread_mutex_lock(&g_table_lock);

    for (uint32_t i = 0; i < spec->depends_count; i++) {
        if (!job_table_find(spec->depends_on_ids[i])) {
            pthread_mutex_unlock(&g_table_lock);
            set_err(err_msg, err_len, "unknown dependency job id");
            return ERR_BAD_REQUEST;
        }
    }

    /* Check capacity BEFORE creating the job so QUEUE_FULL does not burn an id or leave a
     * half-created job behind (a job whose dependencies are already COMPLETED goes straight
     * into the queue too). */
    if (job_queue_count() >= JOB_QUEUE_CAPACITY) {
        pthread_mutex_unlock(&g_table_lock);
        set_err(err_msg, err_len, "Queue is full");
        return ERR_QUEUE_FULL;
    }

    job_t *j = job_table_create(spec, user);
    if (!j) {
        pthread_mutex_unlock(&g_table_lock);
        set_err(err_msg, err_len, "out of memory");
        return ERR_BAD_REQUEST;
    }

    j->is_path_cmd = is_path_cmd;
    j->binary_size = binary_size;
    snprintf(j->binary_sha1, sizeof j->binary_sha1, "%s", binary_sha1);

    job_state_t init_state = dependencies_initial_state(j);
    if (init_state == JOB_WAITING) {
        job_set_state(j, JOB_WAITING, "waiting on dependencies");
    } else if (init_state == JOB_CANCELLED) {
        j->state = JOB_WAITING;                 /* never queued: it starts out waiting */
        job_set_state(j, JOB_CANCELLED, "dependency already failed or cancelled");
    } else {
        proto_err_t rc = job_queue_push(j);
        if (rc != ERR_NONE) {
            j->state = JOB_FAILED;
            pthread_mutex_unlock(&g_table_lock);
            set_err(err_msg, err_len, rc == ERR_QUEUE_FULL ? "Queue is full" : "failed to enqueue job");
            return rc;
        }
    }

    if (job_id_out) *job_id_out = j->id;
    if (state_out)  *state_out  = j->state;

    pthread_mutex_unlock(&g_table_lock);
    return ERR_NONE;
}

proto_err_t job_table_get_status(uint32_t job_id, job_status_t *out)
{
    if (!out)
        return ERR_BAD_REQUEST;
    memset(out, 0, sizeof *out);

    pthread_mutex_lock(&g_table_lock);
    job_t *j = job_table_find(job_id);
    if (!j) {
        pthread_mutex_unlock(&g_table_lock);
        return ERR_NO_SUCH_JOB;
    }

    out->id                 = j->id;
    snprintf(out->user, sizeof out->user, "%s", j->user);
    out->state              = j->state;
    out->assigned_worker_id = j->assigned_worker_id;
    out->attempts           = j->attempts;
    out->exit_code          = j->exit_code;
    out->term_signal        = j->term_signal;
    snprintf(out->fail_reason, sizeof out->fail_reason, "%s", j->fail_reason);
    out->ram_limit_mb       = j->spec.ram_mb;
    out->current_ram_mb     = j->current_ram_mb;
    out->peak_ram_mb        = j->peak_ram_mb;
    out->cpu_time_sec       = j->cpu_time_sec;
    out->page_faults        = j->page_faults;
    out->group_id           = j->spec.group_id;
    out->remaining_deps     = j->remaining_deps;
    out->cron_template_id   = j->cron_template_id;
    ckpt_info_t ckpt;
    if (checkpoint_store_get_info(job_id, &ckpt)) {
        out->has_checkpoint = true;
        out->ckpt_seq       = ckpt.seq;
        out->ckpt_size      = ckpt.size;
        out->ckpt_age_sec   = ckpt.age_sec;
    } else {
        out->has_checkpoint = false;
    }

    pthread_mutex_unlock(&g_table_lock);
    return ERR_NONE;
}

proto_err_t job_table_cancel(uint32_t job_id, const char *requested_by)
{
    pthread_mutex_lock(&g_table_lock);
    job_t *j = job_table_find(job_id);
    if (!j) {
        pthread_mutex_unlock(&g_table_lock);
        return ERR_NO_SUCH_JOB;
    }

    if (requested_by && strcmp(j->user, requested_by) != 0) {
        pthread_mutex_unlock(&g_table_lock);
        return ERR_NOT_OWNER;
    }

    if (job_state_is_terminal(j->state)) {
        pthread_mutex_unlock(&g_table_lock);
        return ERR_BAD_REQUEST;
    }

    const char *who = requested_by ? requested_by : "system";
    char reason[REASON_MAX_LEN];

    if (j->state == JOB_QUEUED) {
        job_queue_remove(job_id);
        snprintf(reason, sizeof reason, "requested by %s", who);
        job_set_state(j, JOB_CANCELLED, reason);
    } else if (j->state == JOB_WAITING) {
        snprintf(reason, sizeof reason, "requested by %s", who);
        job_set_state(j, JOB_CANCELLED, reason);
    } else if (j->state == JOB_RUNNING) {
        const sched_hooks_t *h = sched_hooks();
        uint32_t wid = j->assigned_worker_id;

        if (wid != JOB_NO_WORKER) {
            /* Reason must NOT start with "preempt" so worker_handler sends MSG_JOB_KILL. */
            if (h->kill_worker_job)
                h->kill_worker_job(wid, job_id, "cancelled by user");
            if (h->release_resources)
                h->release_resources(wid, j->spec.cores, j->spec.ram_mb, j->spec.gpus);
        }
        j->assigned_worker_id = JOB_NO_WORKER;
        snprintf(reason, sizeof reason, "kill sent, requested by %s", who);
        job_set_state(j, JOB_CANCELLED, reason);
    } else {
        pthread_mutex_unlock(&g_table_lock);
        return ERR_BAD_REQUEST;
    }

    pthread_mutex_unlock(&g_table_lock);
    return ERR_NONE;
}

/* ---------------------------------------------------------------- rescue (Section 4C) */

void job_table_rescue(uint32_t dead_worker_id)
{
    if (dead_worker_id == JOB_NO_WORKER)
        return;

    const sched_hooks_t *h = sched_hooks();

    pthread_mutex_lock(&g_table_lock);
    for (size_t b = 0; b < JOB_BUCKETS; b++) {
        for (job_t *j = g_buckets[b]; j; j = j->table_next) {
            if (j->state != JOB_RUNNING || j->assigned_worker_id != dead_worker_id)
                continue;

            if (h->release_resources)
                h->release_resources(dead_worker_id, j->spec.cores, j->spec.ram_mb, j->spec.gpus);
            j->assigned_worker_id = JOB_NO_WORKER;

            /* Section 14: migrate never costs a retry. If the source worker dies during the
             * SIGTERM -> 2 s -> SIGKILL window (before STOP_MIGRATED arrives), the job was
             * already being moved, so finish the migration instead of charging an attempt.
             * Read the flag BEFORE job_set_state(), which clears it on leaving RUNNING. */
            bool was_migrating = j->migrating;

            job_set_state(j, JOB_LOST, was_migrating ? "worker died during migration" : "worker died");
            if (!was_migrating)
                j->attempts++;

            if (j->attempts >= JOB_MAX_ATTEMPTS) {
                snprintf(j->fail_reason, sizeof j->fail_reason,
                         "exceeded %u retry attempts", (unsigned)JOB_MAX_ATTEMPTS);
                job_set_state(j, JOB_FAILED_PERMANENT, j->fail_reason);
            } else {
                job_set_state(j, JOB_QUEUED, "rescued from dead worker");
                job_queue_push_force(j);        /* bypasses JOB_QUEUE_CAPACITY */
            }
        }
    }
    pthread_mutex_unlock(&g_table_lock);
}

/* ---------------------------------------------------------------- worker events */

void job_table_on_finished(uint32_t job_id, int32_t exit_code, int32_t term_signal, const char *reason)
{
    const sched_hooks_t *h = sched_hooks();

    pthread_mutex_lock(&g_table_lock);
    job_t *j = job_table_find(job_id);
    if (!j || j->state != JOB_RUNNING) {        /* ignore stale message after cancel/rescue */
        pthread_mutex_unlock(&g_table_lock);
        return;
    }

    uint32_t wid = j->assigned_worker_id;
    if (wid != JOB_NO_WORKER && h->release_resources)
        h->release_resources(wid, j->spec.cores, j->spec.ram_mb, j->spec.gpus);
    j->assigned_worker_id = JOB_NO_WORKER;

    j->exit_code   = exit_code;
    j->term_signal = term_signal;
    if (reason && reason[0])
        snprintf(j->fail_reason, sizeof j->fail_reason, "%s", reason);

    if (exit_code == 0 && term_signal == 0) {
        job_set_state(j, JOB_COMPLETED, "exited 0");
    } else {
        job_set_state(j, JOB_FAILED, j->fail_reason[0] ? j->fail_reason : "job failed");
    }
    pthread_mutex_unlock(&g_table_lock);
}

void job_table_on_stopped(uint32_t job_id, uint32_t kind, const char *reason, uint32_t worker_id)
{
    const sched_hooks_t *h = sched_hooks();

    pthread_mutex_lock(&g_table_lock);
    job_t *j = job_table_find(job_id);
    if (!j || j->state != JOB_RUNNING ||
        (worker_id != JOB_NO_WORKER && j->assigned_worker_id != worker_id)) {
        /* Stale message after cancel/rescue/preemption or from an old worker. */
        pthread_mutex_unlock(&g_table_lock);
        return;
    }

    uint32_t wid = j->assigned_worker_id;
    if (wid != JOB_NO_WORKER && h->release_resources)
        h->release_resources(wid, j->spec.cores, j->spec.ram_mb, j->spec.gpus);
    j->assigned_worker_id = JOB_NO_WORKER;

    if (kind == STOP_CANCELLED) {
        job_set_state(j, JOB_CANCELLED, reason && reason[0] ? reason : "stopped");
    } else if (kind == STOP_MIGRATED) {
        /* Section 14: the job wrote its last checkpoint (SIGTERM) before this message, so the
         * stored one is the one it resumes from. excluded_worker_id stays set for the pass. */
        j->excluded_worker_id = wid;
        job_set_state(j, JOB_QUEUED, reason && reason[0] ? reason : "migrated");
        job_queue_push_force(j);
        ckpt_info_t ck;
        if (checkpoint_store_get_info(job_id, &ck))
            sched_notify(j->user, "Job %u stopped on Worker %u and moved back to QUEUED; "
                         "it resumes from checkpoint #%u.",
                         (unsigned)job_id, (unsigned)wid, (unsigned)ck.seq);
        else
            sched_notify(j->user, "Job %u stopped on Worker %u and moved back to QUEUED; "
                         "no checkpoint yet, it restarts from the beginning.",
                         (unsigned)job_id, (unsigned)wid);
    } else {
        /* STOP_PREEMPTED, STOP_REJECTED: re-queue WITHOUT consuming an attempt. */
        const char *why = (reason && reason[0]) ? reason : "requeued";
        job_set_state(j, JOB_QUEUED, why);
        job_queue_push_force(j);
    }
    pthread_mutex_unlock(&g_table_lock);
}

void job_table_on_stats(uint32_t job_id, uint64_t peak_rss_kb, uint64_t cpu_ms, uint64_t page_faults)
{
    pthread_mutex_lock(&g_table_lock);
    job_t *j = job_table_find(job_id);
    if (j) {
        j->peak_ram_mb  = (uint32_t)(peak_rss_kb / 1024);
        j->cpu_time_sec = (double)cpu_ms / 1000.0;
        j->page_faults  = page_faults;
    }
    pthread_mutex_unlock(&g_table_lock);
}

void job_table_on_telemetry(uint32_t job_id, uint64_t rss_kb, uint64_t peak_rss_kb,
                            uint64_t page_faults, uint64_t cpu_ms)
{
    pthread_mutex_lock(&g_table_lock);
    job_t *j = job_table_find(job_id);
    if (j) {
        j->current_ram_mb = (uint32_t)(rss_kb / 1024);
        j->peak_ram_mb    = (uint32_t)(peak_rss_kb / 1024);
        j->page_faults    = page_faults;
        j->cpu_time_sec   = (double)cpu_ms / 1000.0;
    }
    pthread_mutex_unlock(&g_table_lock);
}

void job_table_on_need_binary(uint32_t job_id, uint32_t worker_id, const char *sha1)
{
    if (worker_id != JOB_NO_WORKER && sha1 && sha1[0])
        cache_map_remove(worker_id, sha1);

    const sched_hooks_t *h = sched_hooks();
    if (!h->dispatch)
        return;

    pthread_mutex_lock(&g_table_lock);
    job_t *j = job_table_find(job_id);
    if (!j || j->state != JOB_RUNNING || j->assigned_worker_id != worker_id) {
        pthread_mutex_unlock(&g_table_lock);
        return;
    }
    job_t job_copy = *j;
    pthread_mutex_unlock(&g_table_lock);

    void    *cp_data = NULL;
    size_t   cp_len  = 0;
    uint32_t cp_seq  = 0;
    if (checkpoint_store_get_copy(job_id, &cp_data, &cp_len, &cp_seq) != 0) {
        cp_data = NULL;
        cp_len  = 0;
        cp_seq  = 0;
    }

    h->dispatch(worker_id, &job_copy, cp_data, cp_len, cp_seq, true);
    free(cp_data);
}

bool job_table_is_running_on(uint32_t job_id, uint32_t worker_id)
{
    pthread_mutex_lock(&g_table_lock);
    job_t *j = job_table_find(job_id);
    bool ok = j && j->state == JOB_RUNNING && j->assigned_worker_id == worker_id;
    pthread_mutex_unlock(&g_table_lock);
    return ok;
}
