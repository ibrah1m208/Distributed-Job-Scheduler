#ifndef WORKER_TELEMETRY_H
#define WORKER_TELEMETRY_H
/* Section 5D: live RSS / page faults / CPU time of a running process. */
#include <stdint.h>
#include <sys/types.h>

/* Host-order per-job record; heartbeat.c converts it to msg_job_telemetry_t (proto.h). */
typedef struct {
    uint64_t rss_kb;          /* current resident memory */
    uint64_t peak_rss_kb;     /* highest rss_kb seen */
    uint64_t page_faults;     /* minor + major */
    uint64_t cpu_ms;          /* user + system */
    uint64_t vm_kb;           /* virtual address space (what RLIMIT_AS caps on Linux) */
    int32_t  job_id;
    uint32_t pad;
} job_telemetry_t;

/* Raw read from the OS (/proc on Linux, proc_pidinfo on macOS). 0 / -1. */
int telemetry_sample(pid_t pid, job_telemetry_t *out);
/* Sample and refresh *t in place, keeping job_id and updating peak_rss_kb. */
int telemetry_update(pid_t pid, job_telemetry_t *t);
/* getloadavg()/cores*100, capped at 100 (Section 4D). */
uint32_t telemetry_cpu_load_pct(uint32_t cores);

#endif
