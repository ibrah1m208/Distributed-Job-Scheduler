/*
 * job_table.h - Job data model, state machine, submit/cancel/rescue (Sections 4C, 14 status).
 * Owner: Member 3.
 *
 * LOCKING RULE (whole scheduler core):
 *   lock order is   job_table lock  ->  job_queue lock  ->  (worker table, via hooks)
 *   Public entry points below that Member 2 calls (job_table_submit, _cancel, _rescue,
 *   _get_status, _on_*) take the table lock themselves.
 *   job_set_state() and job_table_find() expect the CALLER to hold job_table_lock().
 */
#ifndef SCHEDULER_JOB_TABLE_H
#define SCHEDULER_JOB_TABLE_H

#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <time.h>

#include "common/proto.h"
#include "common/sha1.h"

#define MAX_DEPS      32
#define JOB_NO_WORKER 0u   /* assigned_worker_id / excluded_worker_id when unset */

/* What the user asked for (maps 1:1 to submit flags). */
typedef struct {
    char     binary_path[PATH_MAX_LEN];
    uint32_t cores;
    uint32_t ram_mb;
    uint32_t time_sec;
    uint32_t prio;                     /* 1..3 */
    uint32_t gpus;
    bool     preemptible;              /* Section 10 */
    uint32_t group_id;                 /* 0 = none (Section 8) */
    uint32_t depends_on_ids[MAX_DEPS]; /* already expanded: g<id> -> member job ids */
    uint32_t depends_count;
    uint32_t cron_every_sec;           /* 0 = normal job (Section 12) */
} job_spec_t;

/* Full job control block. All timestamps are CLOCK_MONOTONIC. */
typedef struct job {
    uint32_t    id;
    char        user[USERNAME_MAX_LEN + 1];
    job_state_t state;
    job_spec_t  spec;

    /* Binary identity (Section 13). is_path_cmd => no transfer, worker runs by name. */
    char        binary_sha1[SHA1_HEX_LEN];
    bool        is_path_cmd;
    uint64_t    binary_size;

    /* Lifecycle / retries (Section 4C) */
    uint32_t    attempts;              /* only worker-death rescues count; max JOB_MAX_ATTEMPTS */
    uint32_t    dispatch_failures;     /* consecutive dispatch() errors -> FAILED at JOB_MAX_ATTEMPTS */
    int32_t     exit_code;
    int32_t     term_signal;
    char        fail_reason[REASON_MAX_LEN];

    struct timespec submit_time;
    struct timespec queued_since;      /* reset every time the job re-enters QUEUED (aging) */
    uint32_t    aged_prio;             /* last effective prio logged as "aged:", 0 = none yet */
    struct timespec start_time;
    struct timespec finish_time;

    /* Placement */
    uint32_t    assigned_worker_id;
    uint32_t    excluded_worker_id;    /* migration: avoid this worker if another qualifies */
    bool        migrating;             /* MSG_JOB_MIGRATE sent, waiting for STOP_MIGRATED */
    uint32_t    held_by_prio1_job_id;  /* preemption hold (Section 10), 0 = none */

    /* Dependencies (Section 8) */
    uint32_t    remaining_deps;

    /* Cron (Section 12) */
    uint32_t    cron_template_id;      /* 0 = not spawned by a template */
    uint32_t    cron_run_number;

    /* Telemetry snapshot (Section 5D) */
    uint32_t    current_ram_mb;
    uint32_t    peak_ram_mb;
    double      cpu_time_sec;
    uint64_t    page_faults;

    /* Intrusive list links */
    bool        in_queue;          /* true while linked into job_queue (guards double-push) */
    struct job *queue_next;
    struct job *table_next;
} job_t;

/* Immutable copy handed to client_handler for `status <id>`. */
typedef struct {
    uint32_t    id;
    char        user[USERNAME_MAX_LEN + 1];
    job_state_t state;
    uint32_t    assigned_worker_id;
    uint32_t    attempts;
    int32_t     exit_code;
    int32_t     term_signal;
    char        fail_reason[REASON_MAX_LEN];
    uint32_t    ram_limit_mb;
    uint32_t    current_ram_mb;
    uint32_t    peak_ram_mb;
    double      cpu_time_sec;
    uint64_t    page_faults;
    uint32_t    group_id;
    uint32_t    remaining_deps;
    uint32_t    cron_template_id;
    bool        has_checkpoint;        /* Section 14 */
    uint32_t    ckpt_seq;
    uint32_t    ckpt_size;
    double      ckpt_age_sec;
} job_status_t;

static inline bool job_state_is_terminal(job_state_t s)
{
    return s == JOB_COMPLETED || s == JOB_FAILED || s == JOB_CANCELLED ||
           s == JOB_FAILED_PERMANENT;
}

/* ---- lifecycle ---- */
int  job_table_init(void);
void job_table_shutdown(void);
void job_table_lock(void);
void job_table_unlock(void);

/* ---- time helpers (monotonic) ---- */
void   job_now(struct timespec *ts);
double job_elapsed_sec(const struct timespec *from, const struct timespec *to);

/* ---- internal helpers (caller holds job_table_lock) ---- */
job_t *job_table_find(uint32_t job_id);
void   job_set_state(job_t *job, job_state_t new_state, const char *reason);

/* Allocate a job with the next id (1, 2, 3, ...) and insert it into the table. State is QUEUED but
 * the job is NOT put in the queue: the caller decides (dependencies -> WAITING, else job_queue_push).
 * Caller holds job_table_lock. Returns NULL on bad args / out of memory. */
job_t *job_table_create(const job_spec_t *spec, const char *user);

/* Visit every job (any state, unspecified order). fn must not create or destroy jobs.
 * Caller holds job_table_lock. */
void   job_table_foreach(void (*fn)(job_t *job, void *arg), void *arg);

/* ---- called by Member 2's client_handler ---- */
/* Single submit entry point: handles -every (cron), -depends-on (WAITING), queue-full.
 * On success *job_id_out is the new job id (or the cron TEMPLATE id if cron_every_sec > 0),
 * *state_out the initial state. Returns ERR_NONE / ERR_QUEUE_FULL / ERR_BAD_REQUEST / ... */
proto_err_t job_table_submit(const job_spec_t *spec, const char *user,
                             uint32_t *job_id_out, job_state_t *state_out,
                             char *err_msg, size_t err_len);
proto_err_t job_table_get_status(uint32_t job_id, job_status_t *out);
proto_err_t job_table_cancel(uint32_t job_id, const char *requested_by);
bool        job_table_exists(uint32_t job_id);
size_t      job_table_group_members(uint32_t group_id, uint32_t *out, size_t max);

/* ---- called by heartbeat / worker_table (Member 2) when a worker turns DEAD ---- */
void job_table_rescue(uint32_t dead_worker_id);
#define job_table_rescue_worker_jobs job_table_rescue   /* name used in mds/Member_2.md */

/* ---- called by worker_handler (Member 2) for worker -> scheduler messages ---- */
void job_table_on_finished(uint32_t job_id, int32_t exit_code, int32_t term_signal, const char *reason);
void job_table_on_stopped(uint32_t job_id, uint32_t kind /* STOP_* in proto.h */, const char *reason,
                          uint32_t worker_id);
void job_table_on_stats(uint32_t job_id, uint64_t peak_rss_kb, uint64_t cpu_ms, uint64_t page_faults);
void job_table_on_telemetry(uint32_t job_id, uint64_t rss_kb, uint64_t peak_rss_kb,
                            uint64_t page_faults, uint64_t cpu_ms);
void job_table_on_need_binary(uint32_t job_id, uint32_t worker_id, const char *sha1);

/* true if the job is RUNNING on worker_id (checkpoints from any other worker are stale). */
bool job_table_is_running_on(uint32_t job_id, uint32_t worker_id);

#endif /* SCHEDULER_JOB_TABLE_H */
