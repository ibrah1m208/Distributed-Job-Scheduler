/*
 * sched_policy.c - Scheduling pass + ticker thread + hooks storage.  (Member 3)
 *
 * sched_effective_prio() and sched_policy_tick() follow the exact "Order of Scheduling
 * Decisions": FIFO / PRIORITY + aging, preemption hold, quota, resource match, migration
 * exclusion, load balance, then checkpoint + binary dispatch (network I/O happens after
 * job_table_lock is released) with rollback on dispatch failure.
 * The ticker thread runs a pass (plus cron_tick) every second, or at once on
 * sched_policy_kick().
 */
#include "scheduler/sched_policy.h"

#include <errno.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common/log.h"
#include "scheduler/cache_map.h"
#include "scheduler/checkpoint_store.h"
#include "scheduler/cron.h"
#include "scheduler/job_queue.h"
#include "scheduler/job_table.h"
#include "scheduler/load_balance.h"
#include "scheduler/preempt.h"
#include "scheduler/quota.h"

#define SCHED_MAX_WORKERS 64

static sched_hooks_t g_hooks;                 /* zero-initialised: all members NULL */
static sched_algo_t  g_algo = ALGO_FIFO;

void sched_set_hooks(const sched_hooks_t *h)
{
    if (h)
        g_hooks = *h;
    else
        memset(&g_hooks, 0, sizeof g_hooks);
}

const sched_hooks_t *sched_hooks(void)
{
    return &g_hooks;
}

void sched_notify(const char *user, const char *fmt, ...)
{
    if (!g_hooks.notify_event || !user || !fmt)
        return;

    char buf[512];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof buf, fmt, ap);
    va_end(ap);
    g_hooks.notify_event(user, buf);
}

int sched_policy_init(sched_algo_t algo, const sched_hooks_t *hooks)
{
    g_algo = algo;
    sched_set_hooks(hooks);
    if (job_queue_init() < 0 || job_table_init() < 0 || cron_init() < 0 ||
        cache_map_init() < 0 || checkpoint_store_init() < 0)
        return -1;
    return 0;
}

#define TICK_PERIOD_SEC 1

static pthread_t       g_ticker;
static pthread_mutex_t g_tick_mtx = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  g_tick_cv  = PTHREAD_COND_INITIALIZER;
static bool            g_kick, g_stop, g_started;

static void *ticker_main(void *arg)
{
    (void)arg;
    pthread_mutex_lock(&g_tick_mtx);
    while (!g_stop) {
        if (!g_kick) {
            struct timespec dl;
            clock_gettime(CLOCK_REALTIME, &dl);   /* macOS has no condattr_setclock */
            dl.tv_sec += TICK_PERIOD_SEC;
            pthread_cond_timedwait(&g_tick_cv, &g_tick_mtx, &dl);
        }
        g_kick = false;
        if (g_stop)
            break;

        pthread_mutex_unlock(&g_tick_mtx);        /* never hold g_tick_mtx during a pass */
        cron_tick();
        sched_policy_tick();
        pthread_mutex_lock(&g_tick_mtx);
    }
    pthread_mutex_unlock(&g_tick_mtx);
    return NULL;
}

int sched_policy_start(void)
{
    if (g_started)
        return 0;

    pthread_mutex_lock(&g_tick_mtx);
    g_stop = false;
    g_kick = false;
    pthread_mutex_unlock(&g_tick_mtx);

    if (pthread_create(&g_ticker, NULL, ticker_main, NULL) != 0)
        return -1;

    g_started = true;
    return 0;
}

void sched_policy_kick(void)
{
    pthread_mutex_lock(&g_tick_mtx);
    g_kick = true;
    pthread_cond_signal(&g_tick_cv);
    pthread_mutex_unlock(&g_tick_mtx);
}

void sched_policy_stop(void)
{
    if (g_started) {
        pthread_mutex_lock(&g_tick_mtx);
        g_stop = true;
        pthread_cond_signal(&g_tick_cv);
        pthread_mutex_unlock(&g_tick_mtx);

        pthread_join(g_ticker, NULL);
        g_started = false;
    }

    checkpoint_store_shutdown();
    cache_map_shutdown();
    cron_shutdown();
    job_queue_shutdown();
    job_table_shutdown();
}

/* ---------------------------------------------------------------- aging & sorting */

uint32_t sched_effective_prio(const job_t *job, const struct timespec *now)
{
    if (!job)
        return JOB_PRIO_MAX;
    if (g_algo != ALGO_PRIORITY || !now)
        return job->spec.prio;

    double wait_sec = job_elapsed_sec(&job->queued_since, now);
    if (wait_sec < 0.0)
        wait_sec = 0.0;

    uint32_t boost = (uint32_t)(wait_sec / 10.0);
    if (boost >= job->spec.prio || job->spec.prio - boost < 1u)
        return 1u;
    return job->spec.prio - boost;
}

typedef struct {
    job_t   *job;
    uint32_t eff_prio;
} sched_entry_t;

/* TEST.md (Section 4B aging) waits for this line in the scheduler log:
 *   [SCHEDULER] Job 7 aged: priority 3 -> 2 (queued 10s)
 * One line per step, each exactly once per stay in the queue (job_set_state() resets
 * aged_prio when the job re-enters QUEUED). Caller holds job_table_lock. */
static void log_aging(job_t *j, uint32_t eff_prio)
{
    uint32_t prev = j->aged_prio ? j->aged_prio : j->spec.prio;
    for (uint32_t p = prev; p > eff_prio; p--)
        log_line("SCHEDULER", "Job %u aged: priority %u -> %u (queued %us)",
                 (unsigned)j->id, (unsigned)p, (unsigned)(p - 1),
                 (unsigned)((j->spec.prio - p + 1) * 10u));
    if (eff_prio < prev)
        j->aged_prio = eff_prio;
}

static int cmp_timespec(const struct timespec *a, const struct timespec *b)
{
    if (a->tv_sec != b->tv_sec)
        return (a->tv_sec > b->tv_sec) - (a->tv_sec < b->tv_sec);
    return (a->tv_nsec > b->tv_nsec) - (a->tv_nsec < b->tv_nsec);
}

static int cmp_fifo(const void *pa, const void *pb)
{
    const sched_entry_t *a = (const sched_entry_t *)pa;
    const sched_entry_t *b = (const sched_entry_t *)pb;

    int t = cmp_timespec(&a->job->submit_time, &b->job->submit_time);
    if (t != 0)
        return t;
    return (a->job->id > b->job->id) - (a->job->id < b->job->id);
}

static int cmp_priority(const void *pa, const void *pb)
{
    const sched_entry_t *a = (const sched_entry_t *)pa;
    const sched_entry_t *b = (const sched_entry_t *)pb;

    if (a->eff_prio != b->eff_prio)
        return (a->eff_prio > b->eff_prio) - (a->eff_prio < b->eff_prio);
    return cmp_fifo(pa, pb);
}

/* ---------------------------------------------------------------- scheduling pass */

static bool worker_fits(const worker_view_t *w, const job_t *j)
{
    return w->state == WORKER_ALIVE &&
           w->free_cores  >= j->spec.cores &&
           w->free_ram_mb >= j->spec.ram_mb &&
           w->free_gpus   >= j->spec.gpus;
}

typedef struct {
    job_t   *job;
    job_t    job_copy;
    uint32_t worker_id;
    uint32_t runner_up;
    size_t   cand_n;
    char     reason[128];
    void    *cp_data;
    size_t   cp_len;
    uint32_t cp_seq;
    bool     send_full_binary;
} pending_dispatch_t;

void sched_policy_tick(void)
{
    const sched_hooks_t *h = sched_hooks();
    if (!h->snapshot_workers)
        return;

    job_table_lock();

    /* 1. Snapshot all QUEUED jobs (capacity may exceed JOB_QUEUE_CAPACITY via push_force). */
    size_t qcap = job_queue_count();
    if (qcap == 0) {
        job_table_unlock();
        return;
    }

    job_t              **raw     = malloc(qcap * sizeof *raw);
    sched_entry_t       *entries = malloc(qcap * sizeof *entries);
    job_t              **ordered = malloc(qcap * sizeof *ordered);
    pending_dispatch_t  *dispatches = malloc(qcap * sizeof *dispatches);
    size_t               dispatch_n = 0;
    if (!raw || !entries || !ordered || !dispatches) {
        free(raw);
        free(entries);
        free(ordered);
        free(dispatches);
        job_table_unlock();
        return;
    }

    size_t raw_n = 0;
    job_queue_snapshot(raw, qcap, &raw_n);

    /* 2. Filter to QUEUED only and compute effective priorities using one timestamp. */
    struct timespec now;
    job_now(&now);

    size_t n = 0;
    for (size_t i = 0; i < raw_n; i++) {
        if (!raw[i] || raw[i]->state != JOB_QUEUED)
            continue;
        entries[n].job      = raw[i];
        entries[n].eff_prio = sched_effective_prio(raw[i], &now);
        if (g_algo == ALGO_PRIORITY)
            log_aging(raw[i], entries[n].eff_prio);
        n++;
    }
    free(raw);

    if (n == 0) {
        free(entries);
        free(ordered);
        free(dispatches);
        job_table_unlock();
        return;
    }

    /* 3. Sort: FIFO by submission order; PRIORITY by effective priority then older first. */
    qsort(entries, n, sizeof *entries, g_algo == ALGO_PRIORITY ? cmp_priority : cmp_fifo);
    for (size_t i = 0; i < n; i++)
        ordered[i] = entries[i].job;

    /* Snapshot non-DEAD workers once for this pass. */
    worker_view_t workers[SCHED_MAX_WORKERS];
    size_t nw = h->snapshot_workers(workers, SCHED_MAX_WORKERS);

    uint32_t total_cluster_cores = 0;
    for (size_t i = 0; i < nw; i++)
        total_cluster_cores += workers[i].total_cores;

    quota_begin_pass();

    /* 4. Per-job loop in exact Order of Scheduling Decisions. */
    for (size_t i = 0; i < n; i++) {
        job_t *j = entries[i].job;
        if (j->state != JOB_QUEUED)
            continue;

        /* (a) Preempted-job hold (Section 10) */
        if (j->held_by_prio1_job_id != 0)
            continue;

        /* (b) Fair-share user quota (Section 11) */
        if (quota_should_skip(j, ordered, n, total_cluster_cores))
            continue;

        /* (c) Resource match + migration source exclusion (only if another qualifies) */
        bool has_non_excluded = false;
        if (j->excluded_worker_id != JOB_NO_WORKER) {
            for (size_t k = 0; k < nw; k++) {
                if (workers[k].id != j->excluded_worker_id && worker_fits(&workers[k], j)) {
                    has_non_excluded = true;
                    break;
                }
            }
        }

        worker_view_t cands[SCHED_MAX_WORKERS];
        size_t        cand_idx[SCHED_MAX_WORKERS];
        size_t        cand_n = 0;

        for (size_t k = 0; k < nw; k++) {
            if (!worker_fits(&workers[k], j))
                continue;
            if (has_non_excluded && workers[k].id == j->excluded_worker_id)
                continue;
            cands[cand_n]    = workers[k];
            cand_idx[cand_n] = k;
            cand_n++;
        }

        /* (d) No match: Prio 1 tries preemption; FIFO stops pass; PRIORITY moves on. */
        if (cand_n == 0) {
            if (j->spec.prio == 1)
                preempt_try(j);
            if (g_algo == ALGO_FIFO)
                break;
            continue;
        }

        /* (e) Choose one worker (Sections 4D + 13) */
        uint32_t runner_up = 0;
        char     reason[128] = "";
        int best = lb_choose_worker(cands, cand_n, j, &runner_up, reason, sizeof reason);
        if (best < 0)
            continue;

        worker_view_t *chosen = &workers[cand_idx[best]];

        /* Reserve resources under worker_table lock (re-checks freshness). */
        if (h->reserve_resources &&
            h->reserve_resources(chosen->id, j->spec.cores, j->spec.ram_mb, j->spec.gpus) != 0) {
            continue;
        }

        /* Unlink from queue, update job & local worker snapshot, and defer network
         * dispatch() until AFTER job_table_lock() is released (Section 4A: status/nodes
         * must never block behind a large binary transfer). */
        job_queue_remove(j->id);
        j->assigned_worker_id = chosen->id;
        j->excluded_worker_id = JOB_NO_WORKER;

        bool send_full_binary = !j->is_path_cmd &&
                                (j->binary_sha1[0] == '\0' ||
                                 !cache_map_has(chosen->id, j->binary_sha1));

        /* Mark it cached NOW, not after dispatch(): a later job in this same pass with the
         * same binary must see the copy that is about to land on this worker (Section 13
         * tiebreaker), and must get the short "already cached" message instead of a second
         * full transfer. Both go over the same socket in order, so the worker has stored the
         * file before it reads the second assignment. Undone below if the dispatch fails. */
        if (send_full_binary && j->binary_sha1[0] != '\0')
            cache_map_add(chosen->id, j->binary_sha1);

        void    *cp_data = NULL;
        size_t   cp_len  = 0;
        uint32_t cp_seq  = 0;
        if (checkpoint_store_get_copy(j->id, &cp_data, &cp_len, &cp_seq) != 0) {
            cp_data = NULL;
            cp_len  = 0;
            cp_seq  = 0;
        }

        chosen->free_cores  -= j->spec.cores;
        chosen->free_ram_mb -= j->spec.ram_mb;
        chosen->free_gpus   -= j->spec.gpus;
        chosen->running_jobs++;

        job_set_state(j, JOB_RUNNING, "dispatched");

        pending_dispatch_t *pd = &dispatches[dispatch_n++];
        pd->job              = j;
        pd->job_copy         = *j;
        pd->worker_id        = chosen->id;
        pd->runner_up        = runner_up;
        pd->cand_n           = cand_n;
        snprintf(pd->reason, sizeof pd->reason, "%s", reason);
        pd->cp_data          = cp_data;
        pd->cp_len           = cp_len;
        pd->cp_seq           = cp_seq;
        pd->send_full_binary = send_full_binary;
    }

    free(entries);
    free(ordered);
    job_table_unlock();

    /* Perform network I/O outside job_table_lock. */
    for (size_t i = 0; i < dispatch_n; i++) {
        pending_dispatch_t *pd = &dispatches[i];
        int drc = 0;
        if (h->dispatch)
            drc = h->dispatch(pd->worker_id, &pd->job_copy,
                              pd->cp_data, pd->cp_len, pd->cp_seq,
                              pd->send_full_binary);
        free(pd->cp_data);

        if (drc != 0) {
            if (pd->send_full_binary && pd->job_copy.binary_sha1[0] != '\0')
                cache_map_remove(pd->worker_id, pd->job_copy.binary_sha1);

            /* Rollback under lock if the job wasn't already cancelled/rescued mid-flight. */
            job_table_lock();
            job_t *j = pd->job;
            if (j->state == JOB_RUNNING && j->assigned_worker_id == pd->worker_id) {
                if (h->release_resources)
                    h->release_resources(pd->worker_id, j->spec.cores, j->spec.ram_mb, j->spec.gpus);
                j->assigned_worker_id = JOB_NO_WORKER;
                j->dispatch_failures++;
                if (j->dispatch_failures >= JOB_MAX_ATTEMPTS) {
                    snprintf(j->fail_reason, sizeof j->fail_reason,
                             "dispatch failed %u times", (unsigned)j->dispatch_failures);
                    job_set_state(j, JOB_FAILED, j->fail_reason);
                } else {
                    job_set_state(j, JOB_QUEUED, "dispatch failed");
                    job_queue_push_force(j);
                }
            }
            job_table_unlock();
        } else {
            if (pd->cand_n > 1 && pd->runner_up != 0) {
                log_line("SCHEDULER", "Job %u -> Worker %u (chosen over %u: %s)",
                         (unsigned)pd->job_copy.id, (unsigned)pd->worker_id,
                         (unsigned)pd->runner_up,
                         pd->reason[0] ? pd->reason : "tiebreaker");
            } else {
                log_line("SCHEDULER", "Job %u -> Worker %u (only qualifying worker)",
                         (unsigned)pd->job_copy.id, (unsigned)pd->worker_id);
            }
            job_table_lock();
            if (pd->job->state == JOB_RUNNING && pd->job->assigned_worker_id == pd->worker_id)
                pd->job->dispatch_failures = 0;
            job_table_unlock();
        }
    }

    free(dispatches);
}
