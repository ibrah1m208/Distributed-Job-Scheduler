#define _GNU_SOURCE
#include "worker/heartbeat.h"

#include <pthread.h>
#include <string.h>

#include "common/util.h"
#include "worker/job_runner.h"
#include "worker/register.h"
#include "worker/telemetry.h"

int heartbeat_send_now(void)
{
    uint8_t buf[sizeof(heartbeat_hdr_t) + JOB_SLOTS * sizeof(job_telemetry_t)];
    heartbeat_hdr_t hdr;
    job_telemetry_t *arr = (job_telemetry_t *)(buf + sizeof hdr);

    int n = job_runner_snapshot_telemetry(arr, JOB_SLOTS);
    memset(&hdr, 0, sizeof hdr);
    hdr.cpu_load_pct = telemetry_cpu_load_pct(g_worker.cores);
    hdr.running_jobs = (uint32_t)job_runner_active_count();
    hdr.n_jobs       = (uint32_t)n;
    memcpy(buf, &hdr, sizeof hdr);
    return worker_send(MSG_HEARTBEAT, buf, (uint32_t)(sizeof hdr + (size_t)n * sizeof(job_telemetry_t)));
}

static void *heartbeat_main(void *arg)
{
    (void)arg;
    while (!__atomic_load_n(&g_worker.shutdown, __ATOMIC_SEQ_CST)) {
        if (__atomic_load_n(&g_worker.conn_up, __ATOMIC_SEQ_CST))
            heartbeat_send_now();                      /* keeps going while DRAINING, too */
        for (unsigned waited = 0; waited < HEARTBEAT_INTERVAL_MS; waited += 100) {
            if (__atomic_load_n(&g_worker.shutdown, __ATOMIC_SEQ_CST)) break;
            util_sleep_ms(100);
        }
    }
    return NULL;
}

int heartbeat_start(void)
{
    pthread_t t;
    if (pthread_create(&t, NULL, heartbeat_main, NULL) != 0) return -1;
    pthread_detach(t);
    return 0;
}
