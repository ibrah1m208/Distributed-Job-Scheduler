#ifndef WORKER_OUTPUT_H
#define WORKER_OUTPUT_H
/* Section 5B: incremental capture of <workdir>/output.log (~500 ms). */
#include "common/proto_ext.h"   /* PROTO_OUT_CHUNK */
#include "worker/job_runner.h"

#define OUTPUT_POLL_MS 500

int output_start(void);                     /* starts the reader thread */
/* Both require job_runner_lock() held. Return bytes sent, or -1 on error. */
int output_pump_locked(job_t *j);           /* send what is new (bounded per call) */
int output_flush_locked(job_t *j);          /* send everything remaining (job finished) */

#endif
