/*
 * proto_ext.h - worker-side message additions. Sits ON TOP of Member 2's proto.h (which it includes);
 * ask Member 2 to merge it into proto.h when convenient. Type numbers 40-59 do not collide with proto.h.
 * Same rules as proto.h: packed structs, multi-byte fields in NETWORK byte order.
 */
#ifndef COMMON_PROTO_EXT_H
#define COMMON_PROTO_EXT_H

#include <stdint.h>
#include "common/proto.h"

#define PROTO_SHA1_HEX   41              /* 40 hex chars + NUL */
#define PROTO_OUT_CHUNK  4096            /* worker output chunk size */
#define PROTO_MAX_CKPT   (64 * 1024)     /* checkpoints are "a few KB" */

typedef enum {
    /* scheduler -> worker */
    MSG_JOB_BINARY_CACHED  = 40,  /* msg_binary_ref_t. Sent INSTEAD of binary chunks: the preceding MSG_JOB_ASSIGN
                                     had is_path_cmd=0 and binary_size=0 ("you already have this one"). */
    MSG_JOB_PREEMPT        = 41,  /* msg_job_ref_t: SIGKILL, report STOP_PREEMPTED   */
    MSG_JOB_MIGRATE        = 42,  /* msg_job_ref_t: SIGTERM, SIGKILL after 2 s, report STOP_MIGRATED */
    MSG_CHECKPOINT_RESTORE = 43,  /* msg_checkpoint_t + data. Sent BEFORE that job's MSG_JOB_ASSIGN. */

    /* worker -> scheduler */
    MSG_DRAIN              = 50,  /* (empty) worker entered DRAINING */
    MSG_JOB_STATS          = 51,  /* msg_job_stats_t, sent just before the job's final message */
    MSG_JOB_STOPPED        = 52,  /* msg_job_stopped_t: cancelled / preempted / migrated / rejected */
    MSG_CACHE_REPORT       = 53,  /* msg_cache_report_t + count * char[PROTO_SHA1_HEX] (full list) */
    MSG_NEED_BINARY        = 54,  /* msg_binary_ref_t: cached file vanished. Scheduler answers with a fresh
                                     MSG_JOB_ASSIGN (same job_id, real binary_size) + chunks. No attempt used. */
    MSG_CHECKPOINT         = 55,  /* msg_checkpoint_t + data (latest state file of a running job) */
} msg_type_ext_t;

/* MSG_JOB_FINISHED (proto.h) is used for COMPLETED (exit_code==0 && term_signal==0) and FAILED (anything else);
 * `reason` carries the diagnosis. Everything else the worker ends goes through MSG_JOB_STOPPED. */
enum { STOP_CANCELLED = 1, STOP_PREEMPTED = 2, STOP_MIGRATED = 3, STOP_REJECTED = 4 };
/* PREEMPTED / MIGRATED / REJECTED must be requeued WITHOUT using up an attempt. */

typedef struct __attribute__((packed)) { uint32_t job_id; char sha1[PROTO_SHA1_HEX]; } msg_binary_ref_t;
typedef struct __attribute__((packed)) { uint32_t job_id; uint32_t seq; uint32_t len; } msg_checkpoint_t;
typedef struct __attribute__((packed)) { uint32_t job_id; uint32_t kind; char reason[REASON_MAX_LEN]; } msg_job_stopped_t;
typedef struct __attribute__((packed)) { uint32_t job_id; uint64_t peak_rss_kb, cpu_ms, page_faults; } msg_job_stats_t;
typedef struct __attribute__((packed)) { uint32_t count; } msg_cache_report_t;

/* Heartbeat payload = msg_heartbeat_t (proto.h) followed by (len - sizeof) / sizeof(msg_job_telemetry_t) entries. */
typedef struct __attribute__((packed)) {
    uint32_t job_id;
    uint64_t rss_kb, peak_rss_kb, page_faults, cpu_ms;
} msg_job_telemetry_t;

#endif
