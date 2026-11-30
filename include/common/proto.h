/*
 * proto.h — Shared wire protocol for scheduler, worker and client.
 *
 * Everything all three programs need (message types, payload structs,
 * job/worker state enums, global limits) lives here — do not duplicate.
 *
 * Wire format: every message = msg_header_t followed by `len` bytes of payload.
 * All multi-byte integer fields are sent in NETWORK byte order (htonl/htons).
 */
#ifndef COMMON_PROTO_H
#define COMMON_PROTO_H

#include <ctype.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

/* ------------------------------------------------------------------ */
/* Global constants                                                    */
/* ------------------------------------------------------------------ */
#define PROTO_MAGIC              0x44434331u   /* "DCC1" — sanity check on every header */
#define PROTO_MAX_PAYLOAD        (1u << 20)    /* 1 MB cap per message (binary chunks go in pieces) */

#define DEFAULT_DISCOVERY_PORT   9999
#define USERNAME_MAX_LEN         31            /* 1..31 chars: [A-Za-z0-9_.-] */
#define PATH_MAX_LEN             256
#define REASON_MAX_LEN           128

#define JOB_QUEUE_CAPACITY       1024          /* Section 4A: bounded queue */
#define JOB_MAX_ATTEMPTS         3             /* Section 4C: retry limit (constant, not a flag) */
#define JOB_PRIO_MAX             3             /* Section 3: submit flags */

#define HEARTBEAT_INTERVAL_SEC   2             /* Section 4C */
#define HEARTBEAT_SUSPECT_MISSES 1
#define HEARTBEAT_DEAD_MISSES    3

#define LOG_BUFFER_BYTES         (64 * 1024)   /* Section 6: per-job ring buffer */

#define PROTO_SHA1_HEX           41            /* binary cache key: 40 hex chars + NUL */
#define PROTO_OUT_CHUNK          4096          /* worker output chunk size */
#define PROTO_MAX_CKPT           (64 * 1024)   /* checkpoints are "a few KB" */

#ifndef MAX_DEPS
#define MAX_DEPS 32
#endif

/* PDF Section 3: a username is 1..USERNAME_MAX_LEN chars of letters, digits,
 * '_', '-' and '.'. The ONE copy of this rule: the client checks it before
 * sending, the scheduler checks it again on MSG_HELLO_CLIENT. */
static inline int proto_username_valid(const char *name)
{
    if (!name)
        return 0;
    size_t n = strlen(name);
    if (n < 1 || n > USERNAME_MAX_LEN)
        return 0;
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)name[i];   /* isalnum(negative char) is UB */
        if (!isalnum(c) && c != '_' && c != '-' && c != '.')
            return 0;
    }
    return 1;
}

/* ------------------------------------------------------------------ */
/* Scheduling algorithm (CLI arg of ./scheduler)                       */
/* ------------------------------------------------------------------ */
typedef enum {
    ALGO_FIFO = 0,
    ALGO_PRIORITY = 1,
} sched_algo_t;

/* ------------------------------------------------------------------ */
/* Job states — design for the FULL lifecycle now (spec: "State Machines") */
/* ------------------------------------------------------------------ */
typedef enum {
    JOB_QUEUED = 0,
    JOB_RUNNING,
    JOB_COMPLETED,
    JOB_FAILED,
    JOB_CANCELLED,
    JOB_WAITING,          /* Section 8: blocked on dependencies   */
    JOB_LOST,             /* Section 4C: transient, worker died   */
    JOB_FAILED_PERMANENT, /* Section 4C: exceeded JOB_MAX_ATTEMPTS */
} job_state_t;

/* ------------------------------------------------------------------ */
/* Worker states                                                       */
/* ------------------------------------------------------------------ */
typedef enum {
    WORKER_ALIVE = 0,
    WORKER_SUSPECTED,
    WORKER_DEAD,
    WORKER_DRAINING,
} worker_state_t;

/* ------------------------------------------------------------------ */
/* Message types                                                       */
/* Group them by direction so it's obvious who sends what.             */
/* ------------------------------------------------------------------ */
typedef enum {
    /* --- Handshake (first message on any new TCP connection) --- */
    MSG_HELLO_CLIENT      = 1,   /* client -> sched : msg_login_t            */
    MSG_HELLO_WORKER      = 2,   /* worker -> sched : msg_worker_register_t  */
    MSG_LOGIN_ACK         = 3,   /* sched  -> client: (empty)                */
    MSG_REGISTER_ACK      = 4,   /* sched  -> worker: msg_register_ack_t     */

    /* --- Client requests --- */
    MSG_SUBMIT            = 10,  /* client -> sched : msg_submit_t           */
    MSG_SUBMIT_RESP       = 11,  /* sched  -> client: msg_submit_resp_t      */
    MSG_STATUS_REQ        = 12,  /* client -> sched : msg_job_ref_t          */
    MSG_NODES_REQ         = 13,  /* client -> sched : (empty)                */
    MSG_LOGS_REQ          = 14,  /* client -> sched : msg_logs_req_t         */
    MSG_CANCEL_REQ        = 15,  /* client -> sched : msg_job_ref_t          */
    MSG_LOGS_DETACH       = 16,  /* client -> sched : (empty) Ctrl+C in -f   */
    MSG_TEXT_RESP         = 17,  /* sched  -> client: preformatted text reply */
    MSG_EVENT             = 18,  /* sched  -> client: "[Event] ..." line      */
    MSG_LOG_CHUNK         = 19,  /* sched  -> client: raw job output bytes (logs -f) */
    MSG_MIGRATE_REQ       = 20,  /* client -> sched : msg_job_ref_t (Section 14) */
    MSG_CRONS_REQ         = 21,  /* client -> sched : (empty)       (Section 12) */
    MSG_CANCEL_CRON_REQ   = 22,  /* client -> sched : msg_job_ref_t, job_id = template id */
    MSG_LOG_FOLLOW_END    = 23,  /* sched  -> client: msg_job_ref_t, followed job ended */

    /* --- Worker <-> scheduler: core --- */
    MSG_HEARTBEAT         = 30,  /* worker -> sched : msg_heartbeat_t + telemetry */
    MSG_JOB_ASSIGN        = 31,  /* sched  -> worker: msg_job_assign_t       */
    MSG_JOB_BINARY_CHUNK  = 32,  /* sched  -> worker: raw bytes              */
    MSG_JOB_OUTPUT        = 33,  /* worker -> sched : msg_job_output_t + data */
    MSG_JOB_FINISHED      = 34,  /* worker -> sched : msg_job_finished_t     */
    MSG_JOB_KILL          = 35,  /* sched  -> worker: msg_job_ref_t          */

    /* --- Scheduler -> worker: cache, preemption, migration, checkpoints --- */
    MSG_JOB_BINARY_CACHED  = 40, /* msg_binary_ref_t. Sent INSTEAD of binary chunks: the preceding
                                    MSG_JOB_ASSIGN had is_path_cmd=0 and binary_size=0
                                    ("you already have this one"). */
    MSG_JOB_PREEMPT        = 41, /* msg_job_ref_t: SIGKILL, report STOP_PREEMPTED */
    MSG_JOB_MIGRATE        = 42, /* msg_job_ref_t: SIGTERM, SIGKILL after 2 s, report STOP_MIGRATED */
    MSG_CHECKPOINT_RESTORE = 43, /* msg_checkpoint_t + data. Sent BEFORE that job's MSG_JOB_ASSIGN. */

    /* --- Worker -> scheduler: drain, stats, stops, cache, checkpoints --- */
    MSG_DRAIN              = 50, /* (empty) worker entered DRAINING */
    MSG_JOB_STATS          = 51, /* msg_job_stats_t, sent just before the job's final message */
    MSG_JOB_STOPPED        = 52, /* msg_job_stopped_t: cancelled / preempted / migrated / rejected */
    MSG_CACHE_REPORT       = 53, /* msg_cache_report_t + count * char[PROTO_SHA1_HEX] (full list) */
    MSG_NEED_BINARY        = 54, /* msg_binary_ref_t: cached file vanished. Scheduler answers with a
                                    fresh MSG_JOB_ASSIGN (same job_id, real binary_size) + chunks.
                                    No attempt used. */
    MSG_CHECKPOINT         = 55, /* msg_checkpoint_t + data (latest state file of a running job) */

    MSG_ERROR             = 99,  /* either way: msg_error_t                  */
} msg_type_t;

/* ------------------------------------------------------------------ */
/* How a job ended on the worker                                       */
/* ------------------------------------------------------------------ */
/* MSG_JOB_FINISHED is used for COMPLETED (exit_code == 0 && term_signal == 0)
 * and FAILED (anything else); `reason` carries the diagnosis.
 * Everything else the worker ends goes through MSG_JOB_STOPPED with one of: */
typedef enum {
    STOP_CANCELLED = 1,
    STOP_PREEMPTED = 2,   /* requeue WITHOUT using up an attempt */
    STOP_MIGRATED  = 3,   /* requeue WITHOUT using up an attempt */
    STOP_REJECTED  = 4,   /* requeue WITHOUT using up an attempt */
} stop_kind_t;

/* ------------------------------------------------------------------ */
/* Header                                                              */
/* ------------------------------------------------------------------ */
typedef struct __attribute__((packed)) {
    uint32_t magic;     /* PROTO_MAGIC                 */
    uint16_t type;      /* msg_type_t                  */
    uint16_t reserved;  /* 0 for now                   */
    uint32_t len;       /* payload length in bytes     */
} msg_header_t;

/* ------------------------------------------------------------------ */
/* Payloads: handshake + client                                        */
/* ------------------------------------------------------------------ */
typedef struct __attribute__((packed)) {
    char username[USERNAME_MAX_LEN + 1];
} msg_login_t;

typedef struct __attribute__((packed)) {
    uint32_t cores;
    uint32_t ram_mb;
    uint32_t gpus;
} msg_worker_register_t;

typedef struct __attribute__((packed)) {
    uint32_t worker_id;
} msg_register_ack_t;

typedef struct __attribute__((packed)) {
    char     binary[PATH_MAX_LEN];
    uint32_t cores;
    uint32_t ram_mb;
    uint32_t time_sec;
    uint32_t prio;       /* 1..JOB_PRIO_MAX */
    uint32_t gpus;
    
    uint32_t group_id;       /* -group <id>, 0 = none      (Section 8)  */
    uint32_t preemptible;    /* -preemptible, 0 / 1        (Section 10) */
    uint32_t cron_every_sec; /* -every <sec>, 0 = one-off  (Section 12) */
    char     depends_expr[512]; /* -depends-on "1,2,g3", "" = none (Section 8) */
} msg_submit_t;

typedef struct __attribute__((packed)) {
    int32_t  status;     /* 0 = OK, else error code (e.g. QUEUE_FULL) */
    uint32_t job_id;
    char     note[REASON_MAX_LEN];  /* optional detail, e.g. "WAITING on Job 1" */
} msg_submit_resp_t;

typedef struct __attribute__((packed)) {
    uint32_t job_id;
} msg_job_ref_t;

typedef struct __attribute__((packed)) {
    uint32_t job_id;
    uint8_t  follow;     /* 1 = logs -f */
} msg_logs_req_t;

/* ------------------------------------------------------------------ */
/* Payloads: worker <-> scheduler                                      */
/* ------------------------------------------------------------------ */

/* Heartbeat payload = msg_heartbeat_t followed by
 * (len - sizeof(msg_heartbeat_t)) / sizeof(msg_job_telemetry_t) entries. */
typedef struct __attribute__((packed)) {
    uint32_t cpu_load_pct;   /* 0..100 (Section 4D) */
    uint32_t running_jobs;
} msg_heartbeat_t;

typedef struct __attribute__((packed)) {
    uint32_t job_id;
    uint64_t rss_kb;
    uint64_t peak_rss_kb;
    uint64_t page_faults;
    uint64_t cpu_ms;
} msg_job_telemetry_t;       /* Section 5D: per-job telemetry */

typedef struct __attribute__((packed)) {
    uint32_t job_id;
    uint32_t attempt;
    char     binary[PATH_MAX_LEN];
    uint8_t  is_path_cmd;    /* 1 = bare command in PATH, no transfer */
    uint64_t binary_size;    /* bytes that follow in MSG_JOB_BINARY_CHUNKs */
    uint32_t ram_mb;
    uint32_t time_sec;
} msg_job_assign_t;

typedef struct __attribute__((packed)) {
    uint32_t job_id;
    uint8_t  stream;         /* 1 = stdout, 2 = stderr */
    /* followed by raw output bytes (at most PROTO_OUT_CHUNK) */
} msg_job_output_t;

typedef struct __attribute__((packed)) {
    uint32_t job_id;
    int32_t  exit_code;
    int32_t  term_signal;
    char     reason[REASON_MAX_LEN];
} msg_job_finished_t;

typedef struct __attribute__((packed)) {
    uint32_t job_id;
    uint32_t kind;           /* stop_kind_t */
    char     reason[REASON_MAX_LEN];
} msg_job_stopped_t;

typedef struct __attribute__((packed)) {
    uint32_t job_id;
    uint64_t peak_rss_kb;
    uint64_t cpu_ms;
    uint64_t page_faults;
} msg_job_stats_t;

typedef struct __attribute__((packed)) {
    uint32_t job_id;
    char     sha1[PROTO_SHA1_HEX];
} msg_binary_ref_t;          /* MSG_JOB_BINARY_CACHED, MSG_NEED_BINARY */

typedef struct __attribute__((packed)) {
    uint32_t count;
    /* followed by count * char[PROTO_SHA1_HEX] */
} msg_cache_report_t;

typedef struct __attribute__((packed)) {
    uint32_t job_id;
    uint32_t seq;
    uint32_t len;            /* data bytes that follow (at most PROTO_MAX_CKPT) */
} msg_checkpoint_t;          /* MSG_CHECKPOINT, MSG_CHECKPOINT_RESTORE */

/* ------------------------------------------------------------------ */
/* Errors (either direction)                                           */
/* ------------------------------------------------------------------ */
typedef enum {
    ERR_NONE = 0,
    ERR_QUEUE_FULL,
    ERR_BAD_REQUEST,
    ERR_NO_SUCH_JOB,
    ERR_NOT_OWNER,
} proto_err_t;

typedef struct __attribute__((packed)) {
    int32_t code;            /* proto_err_t */
    char    msg[REASON_MAX_LEN];
} msg_error_t;

/* ------------------------------------------------------------------ */
/* Pretty-printers                                                     */
/* ------------------------------------------------------------------ */
static inline const char *job_state_str(job_state_t s)
{
    switch (s) {
    case JOB_QUEUED:           return "QUEUED";
    case JOB_RUNNING:          return "RUNNING";
    case JOB_COMPLETED:        return "COMPLETED";
    case JOB_FAILED:           return "FAILED";
    case JOB_CANCELLED:        return "CANCELLED";
    case JOB_WAITING:          return "WAITING";
    case JOB_LOST:             return "LOST";
    case JOB_FAILED_PERMANENT: return "FAILED_PERMANENT";
    }
    return "UNKNOWN";
}

static inline const char *worker_state_str(worker_state_t s)
{
    switch (s) {
    case WORKER_ALIVE:     return "ALIVE";
    case WORKER_SUSPECTED: return "SUSPECTED";
    case WORKER_DEAD:      return "DEAD";
    case WORKER_DRAINING:  return "DRAINING";
    }
    return "UNKNOWN";
}

#endif /* COMMON_PROTO_H */