/*
 * heartbeat.c — see heartbeat.h
 */
#include "scheduler/heartbeat.h"
#include "scheduler/worker_handler.h"
#include "scheduler/worker_table.h"
#include "common/log.h"

#include <errno.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

/* Clock for the condvar deadline. CLOCK_MONOTONIC so NTP / wall-clock jumps
 * can't cause false DEADs or long sleeps. macOS has no
 * pthread_condattr_setclock, so there the condvar (and so the deadline) uses
 * the default CLOCK_REALTIME; the DEAD decision itself still uses the
 * monotonic last_heartbeat in worker_table.c. */
#ifdef __APPLE__
#define HB_COND_CLOCK CLOCK_REALTIME
#else
#define HB_COND_CLOCK CLOCK_MONOTONIC
#endif

static pthread_t       g_thread;
static bool            g_started;        /* thread exists: stop() may join it */
static pthread_mutex_t g_mtx = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  g_cond;           /* stop() signals it to wake the thread early */
static bool            g_stop;           /* protected by g_mtx */

/* ================================================================== */
/* One pass                                                            */
/* ================================================================== */

static void report_suspected(uint32_t id)
{
    log_line(NULL, "Worker %u -> SUSPECTED (missed heartbeat)", (unsigned)id);   /* Section 7 */
    /* PDF 4C example, word for word after "[Event] " */
    worker_handler_warn_users(id, "WARNING: Worker %u SUSPECTED (missed heartbeat).", (unsigned)id);
}

void heartbeat_tick(void)
{
    /* The table switches the states and releases its lock before returning:
     * we hold NOTHING from here on, so calling into job_table is safe. */
    worker_transition_t tr[MAX_WORKERS];
    size_t n = worker_table_check_heartbeats(tr, MAX_WORKERS);

    for (size_t i = 0; i < n; i++) {
        uint32_t id = tr[i].id;

        if (tr[i].new_state == WORKER_SUSPECTED) {
            report_suspected(id);
        }
        else if (tr[i].new_state == WORKER_DEAD) {
            /* Jumped straight from ALIVE (e.g. the scheduler itself was paused):
             * still show SUSPECTED first, so users always see it before DEAD. */
            if (tr[i].old_state == WORKER_ALIVE)
                report_suspected(id);

            /* "Worker N -> DEAD (3 missed heartbeats)" (PDF Section 7), then warn
             * owners, job_table_rescue, cache_map_drop_worker, kick. */
            char why[64];
            snprintf(why, sizeof why, "%u missed heartbeats", (unsigned)tr[i].missed);
            worker_handler_on_dead(id, why);

            /* AFTER on_dead, so the DEAD line carries the missed-heartbeat reason.
             * Wakes the handler thread blocked in recv on that socket; its
             * worker_table_disconnect() then returns WORKER_DEAD, so the rescue
             * does NOT run twice. A worker that was only slow notices the closed
             * socket, reconnects and registers with a NEW id (PDF 2B). */
            worker_handler_drop_connection(id);
        }
    }
}

/* ================================================================== */
/* Thread                                                              */
/* ================================================================== */

/* Absolute time `ms` from now on HB_COND_CLOCK (for pthread_cond_timedwait). */
static struct timespec deadline_in(long ms)
{
    struct timespec t;
    clock_gettime(HB_COND_CLOCK, &t);
    t.tv_sec  += ms / 1000;
    t.tv_nsec += (ms % 1000) * 1000000L;
    if (t.tv_nsec >= 1000000000L) {
        t.tv_sec++;
        t.tv_nsec -= 1000000000L;
    }
    return t;
}

static void *monitor_thread(void *arg)
{
    (void)arg;

    /* A condvar, not sleep(): stop() can wake it at once, so shutdown isn't
     * delayed by up to HEARTBEAT_CHECK_MS. */
    pthread_mutex_lock(&g_mtx);
    while (!g_stop) {
        struct timespec until = deadline_in(HEARTBEAT_CHECK_MS);

        /* Sleep until the deadline really passes or stop() signals; loop on
         * spurious wakeups. */
        while (!g_stop && pthread_cond_timedwait(&g_cond, &g_mtx, &until) != ETIMEDOUT)
            ;
        if (g_stop)
            break;

        pthread_mutex_unlock(&g_mtx);   /* NEVER tick while holding g_mtx: */
        heartbeat_tick();               /* the tick takes job_table_lock etc. */
        pthread_mutex_lock(&g_mtx);
    }
    pthread_mutex_unlock(&g_mtx);
    return NULL;
}

int heartbeat_monitor_start(void)
{
    /* The condvar must wait on HB_COND_CLOCK, the clock deadline_in() uses. */
    int rc;
#ifdef __APPLE__
    rc = pthread_cond_init(&g_cond, NULL);            /* default: CLOCK_REALTIME */
#else
    pthread_condattr_t ca;
    pthread_condattr_init(&ca);
    pthread_condattr_setclock(&ca, CLOCK_MONOTONIC);
    rc = pthread_cond_init(&g_cond, &ca);
    pthread_condattr_destroy(&ca);
#endif
    if (rc != 0) {
        log_line(NULL, "ERROR: cannot start heartbeat monitor: %s", strerror(rc));
        return -1;
    }

    g_stop = false;

    /* SIGINT/SIGTERM are blocked by main at this point, so the thread
     * inherits that, like the other background threads. */
    int err = pthread_create(&g_thread, NULL, monitor_thread, NULL);
    if (err != 0) {
        log_line(NULL, "ERROR: cannot start heartbeat monitor: %s", strerror(err));
        pthread_cond_destroy(&g_cond);
        return -1;
    }

    g_started = true;
    return 0;
}

void heartbeat_monitor_stop(void)
{
    if (!g_started)                     /* start failed or never called */
        return;

    pthread_mutex_lock(&g_mtx);
    g_stop = true;
    pthread_cond_signal(&g_cond);
    pthread_mutex_unlock(&g_mtx);

    pthread_join(g_thread, NULL);

    pthread_cond_destroy(&g_cond);
    g_started = false;
}