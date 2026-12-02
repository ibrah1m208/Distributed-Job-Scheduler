#ifndef WORKER_JOB_RUNNER_H
#define WORKER_JOB_RUNNER_H
/* Sections 5A-5C: fork/exec jobs, watch them, reap them, report results.
 *
 * LOCKING: one coarse mutex protects every job_t. Functions ending in
 * _locked expect the caller to hold it (job_runner_lock()). */
#include <limits.h>
#include <stdint.h>
#include <sys/types.h>
#include <time.h>

#include "common/proto.h"
#include "worker/diagnose.h"
#include "worker/telemetry.h"

#define JOB_SLOTS     64
#define JOB_PATH_MAX  512
#define MAX_BINARY_BYTES (1ull << 30)   /* refuse absurd transfers (held in RAM until verified + cached) */

#define AWAIT_BINARY  0x1u     /* waiting for binary chunks / MSG_JOB_BINARY_CACHED */

enum { CANCEL_USER = 0, CANCEL_PREEMPT = 1, CANCEL_MIGRATE = 2 };

typedef enum { JS_FREE = 0, JS_PENDING, JS_RUNNING } job_slot_state_t;

typedef struct {
    job_slot_state_t state;
    int32_t  job_id;
    pid_t    pid;
    uint32_t attempt;
    uint32_t ram_mb, time_sec;

    int      is_path_cmd;                   /* bare command resolved through PATH */
    uint64_t binary_size;                   /* bytes announced in MSG_JOB_ASSIGN */
    uint8_t *bin_buf;                       /* chunks accumulate here until complete */
    uint64_t bin_got;
    char     path[PATH_MAX_LEN];            /* as submitted */
    char     sha1[PROTO_SHA1_HEX];          /* set once the binary is verified/cached */
    uint32_t awaiting;                      /* AWAIT_* bits still outstanding */
    int      cache_ref;                     /* holds a cache_mark_used() reference */

    char     workdir[JOB_PATH_MAX];         /* /tmp/osn_job_<id> */
    dev_t    workdir_dev;                   /* identity of the directory WE created, so   */
    ino_t    workdir_ino;                   /* cleanup never deletes another worker's one */
    char     logpath[JOB_PATH_MAX];         /* <workdir>/output.log */
    char     ckpt_dir[JOB_PATH_MAX];        /* <workdir>/checkpoint */
    char     exec_path[JOB_PATH_MAX + PATH_MAX_LEN]; /* what execvp() runs */

    uint64_t start_ms, deadline_ms;         /* wall-clock enforcement */
    uint64_t last_sample_ms;
    kill_reason_t kill_reason;
    int      sigkill_sent;
    uint64_t kill_at_ms;                    /* migrate: SIGKILL due time (SIGTERM + 2 s) */
    int      wait_status;

    off_t    out_offset;                    /* output.c: bytes already sent */

    struct timespec ckpt_mtime;             /* checkpoint.c: last state mtime/inode seen */
    ino_t    ckpt_ino;
    uint32_t ckpt_seq;
    void    *ckpt_data;                     /* restored state, until the job starts */
    size_t   ckpt_len;

    job_telemetry_t telem;
} job_t;

int  job_runner_init(void);                 /* starts the monitor thread */
void job_runner_lock(void);
void job_runner_unlock(void);
job_t *job_runner_slot(int i);              /* 0 .. JOB_SLOTS-1 */
job_t *job_runner_find_locked(int job_id);  /* NULL if unknown */

/* Message handlers called from the main receive loop (payloads are still in NETWORK byte order). */
void job_runner_on_assign(const msg_job_assign_t *a);
void job_runner_on_binary_chunk(const void *data, size_t len);   /* chunks follow the most recent assign */
void job_runner_on_binary_cached(const msg_binary_ref_t *b);
void job_runner_on_cancel(int job_id, uint32_t reason);          /* CANCEL_* */
void job_runner_reject(int job_id, const char *why);             /* tell scheduler we won't run it */

int  job_runner_active_count(void);         /* pending + running */
int  job_runner_snapshot_telemetry(job_telemetry_t *out, int max);
void job_runner_kill_all(void);             /* connection lost: SIGKILL all, reap, clean up */
void job_runner_kill_group(job_t *j, int sig);

#endif
