/*
 * log_buffer.h - Per-job output kept in scheduler memory (Section 6).
 * Owner: Member 2.
 *
 * Every job keeps (at least) the last LOG_BUFFER_BYTES (64 KB) of its output in a ring
 * buffer, so a plain `logs <id>` still shows something after the job has printed.
 * New output is also pushed to every client following the job with `logs <id> -f`.
 *
 * Ordering guarantee for followers: log_buffer_append() fans a chunk out while holding the
 * buffer lock, and log_buffer_attach() takes the snapshot and subscribes the follower under
 * that same lock. So a follower sees the snapshot, then every later chunk, with nothing
 * missing or repeated.
 */
#ifndef SCHEDULER_LOG_BUFFER_H
#define SCHEDULER_LOG_BUFFER_H

#include <stddef.h>
#include <stdint.h>

#include "common/proto.h"

/* Initialize and release all stored job logs. */
int  log_buffer_init(void);
void log_buffer_shutdown(void);

/* Append new output (from MSG_JOB_OUTPUT) and forward it to live followers. */
void log_buffer_append(uint32_t job_id, const void *data, size_t len);

/* Copy the retained output (oldest first) into dst. Returns the number of bytes copied. */
size_t log_buffer_snapshot(uint32_t job_id, void *dst, size_t capacity);

/* log_buffer_snapshot() + subscribe atomically: copies the retained output into dst, then
 * calls attach(arg) while still holding the buffer lock, so no chunk can be appended in
 * between. Returns the number of bytes copied. */
size_t log_buffer_attach(uint32_t job_id, void *dst, size_t capacity,
                         void (*attach)(void *arg), void *arg);

#endif /* SCHEDULER_LOG_BUFFER_H */
