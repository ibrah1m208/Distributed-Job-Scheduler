
#ifndef SCHEDULER_LOG_BUFFER_H
#define SCHEDULER_LOG_BUFFER_H

#include <stddef.h>
#include <stdint.h>

#include "common/proto.h"

/* Initialize and release all stored job logs. */
int log_buffer_init(void);
void log_buffer_shutdown(void);

/* Append new output and notify live followers. */
void log_buffer_append(uint32_t job_id,
                       const void *data,
                       size_t len);

/* Copy retained output into dst.
   Returns the number of bytes copied. */
size_t log_buffer_snapshot(uint32_t job_id,
                           void *dst,
                           size_t capacity);

#endif
