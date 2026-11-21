#define _GNU_SOURCE
#include "worker/heartbeat.h"

#include <arpa/inet.h>
#include <pthread.h>
#include <string.h>

#include "common/proto.h"
#include "common/proto_ext.h"
#include "common/util.h"
#include "worker/job_runner.h"
#include "worker/register.h"
#include "worker/telemetry.h"

/* Payload = msg_heartbeat_t, then one msg_job_telemetry_t per running job (all network byte order). */
int heartbeat_send_now(void)
{
    uint8_t buf[sizeof(msg_heartbeat_t) + JOB_SLOTS * sizeof(msg_job_telemetry_t)];
    job_telemetry_t arr[JOB_SLOTS];

    int n = job_runner_snapshot_telemetry(arr, JOB_SLOTS);
    msg_heartbeat_t hb = { htonl(telemetry_cpu_load_pct(g_worker.cores)),
                           htonl((uint32_t)job_runner_active_count()) };
    memcpy(buf, &hb, sizeof hb);
    for (int i = 0; i < n; i++) {
        msg_job_telemetry_t t = { htonl((uint32_t)arr[i].job_id), util_hton64(arr[i].rss_kb),
                                  util_hton64(arr[i].peak_rss_kb), util_hton64(arr[i].page_faults),
                                  util_hton64(arr[i].cpu_ms) };
        memcpy(buf + sizeof hb + (size_t)i * sizeof t, &t, sizeof t);
    }
    return worker_send(MSG_HEARTBEAT, buf, (uint32_t)(sizeof hb + (size_t)n * sizeof(msg_job_telemetry_t)));
}

static void *heartbeat_main(void *arg)
{
    (void)arg;
    while (!__atomic_load_n(&g_worker.shutdown, __ATOMIC_SEQ_CST)) {
        if (__atomic_load_n(&g_worker.conn_up, __ATOMIC_SEQ_CST))
            heartbeat_send_now();                      /* keeps going while DRAINING, too */
        for (unsigned waited = 0; waited < HEARTBEAT_INTERVAL_SEC * 1000u; waited += 100) {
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
