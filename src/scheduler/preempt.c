/*
 * preempt.c - Priority 1 preemption of -preemptible jobs (Section 10).  (Member 3)
 *
 * Step 9: victim selection (lowest prio first, newest first, minimal set),
 *         kill via hooks ("preempt..." -> MSG_JOB_PREEMPT), push_force without
 *         consuming an attempt, and hold victims until the prio-1 job starts
 *         or reaches a terminal state.
 */
#include "scheduler/preempt.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "scheduler/job_queue.h"
#include "scheduler/sched_hooks.h"

#define PREEMPT_MAX_WORKERS 64
#define PREEMPT_MAX_VICTIMS 128

typedef struct {
    uint32_t worker_id;
    job_t  **list;
    size_t   count;
    size_t   cap;
} victim_collect_ctx_t;

static void collect_victims_cb(job_t *j, void *arg)
{
    victim_collect_ctx_t *ctx = (victim_collect_ctx_t *)arg;
    if (j->state == JOB_RUNNING &&
        j->assigned_worker_id == ctx->worker_id &&
        j->spec.preemptible &&
        j->spec.prio > 1) {
        if (ctx->count < ctx->cap)
            ctx->list[ctx->count++] = j;
    }
}

static int cmp_timespec_desc(const struct timespec *a, const struct timespec *b)
{
    if (a->tv_sec != b->tv_sec)
        return (b->tv_sec > a->tv_sec) - (b->tv_sec < a->tv_sec);
    return (b->tv_nsec > a->tv_nsec) - (b->tv_nsec < a->tv_nsec);
}

/* Lowest priority (highest prio number) first, then most recently submitted, then higher id. */
static int cmp_victim(const void *pa, const void *pb)
{
    const job_t *a = *(const job_t *const *)pa;
    const job_t *b = *(const job_t *const *)pb;

    if (a->spec.prio != b->spec.prio)
        return (b->spec.prio > a->spec.prio) - (b->spec.prio < a->spec.prio);
    int t = cmp_timespec_desc(&a->submit_time, &b->submit_time);
    if (t != 0)
        return t;
    return (b->id > a->id) - (b->id < a->id);
}

static size_t find_min_victims_for_worker(const worker_view_t *w, const job_t *prio1_job,
                                          job_t **out_victims, size_t max_victims)
{
    if (w->state != WORKER_ALIVE ||
        w->total_cores < prio1_job->spec.cores ||
        w->total_ram_mb < prio1_job->spec.ram_mb ||
        w->total_gpus < prio1_job->spec.gpus) {
        return 0;
    }

    job_t *cands[PREEMPT_MAX_VICTIMS];
    victim_collect_ctx_t ctx = {
        .worker_id = w->id,
        .list      = cands,
        .count     = 0,
        .cap       = PREEMPT_MAX_VICTIMS
    };
    job_table_foreach(collect_victims_cb, &ctx);
    if (ctx.count == 0)
        return 0;

    qsort(cands, ctx.count, sizeof cands[0], cmp_victim);

    uint32_t avail_cores = w->free_cores;
    uint32_t avail_ram   = w->free_ram_mb;
    uint32_t avail_gpus  = w->free_gpus;

    size_t needed = 0;
    for (size_t i = 0; i < ctx.count && needed < max_victims; i++) {
        out_victims[needed++] = cands[i];
        avail_cores += cands[i]->spec.cores;
        avail_ram   += cands[i]->spec.ram_mb;
        avail_gpus  += cands[i]->spec.gpus;
        if (avail_cores >= prio1_job->spec.cores &&
            avail_ram   >= prio1_job->spec.ram_mb &&
            avail_gpus  >= prio1_job->spec.gpus) {
            return needed;
        }
    }
    return 0;
}

bool preempt_try(job_t *prio1_job)
{
    if (!prio1_job || prio1_job->spec.prio != 1)
        return false;

    const sched_hooks_t *h = sched_hooks();
    if (!h->snapshot_workers)
        return false;

    worker_view_t workers[PREEMPT_MAX_WORKERS];
    size_t nw = h->snapshot_workers(workers, PREEMPT_MAX_WORKERS);
    if (nw == 0)
        return false;

    job_t   *best_victims[PREEMPT_MAX_VICTIMS];
    size_t   best_count = 0;
    uint32_t best_wid = JOB_NO_WORKER;

    /* Respect migration exclusion if any non-excluded worker can satisfy preemption. */
    for (int pass = 0; pass < 2 && best_count == 0; pass++) {
        bool allow_excluded = (pass == 1) || (prio1_job->excluded_worker_id == JOB_NO_WORKER);
        if (pass == 1 && prio1_job->excluded_worker_id == JOB_NO_WORKER)
            break;

        for (size_t i = 0; i < nw; i++) {
            if (!allow_excluded && workers[i].id == prio1_job->excluded_worker_id)
                continue;

            job_t *v[PREEMPT_MAX_VICTIMS];
            size_t n = find_min_victims_for_worker(&workers[i], prio1_job, v, PREEMPT_MAX_VICTIMS);
            if (n == 0)
                continue;

            if (best_count == 0 || n < best_count ||
                (n == best_count && workers[i].id < best_wid)) {
                best_count = n;
                best_wid   = workers[i].id;
                memcpy(best_victims, v, n * sizeof v[0]);
            }
        }
    }

    if (best_count == 0)
        return false;

    for (size_t i = 0; i < best_count; i++) {
        job_t *v = best_victims[i];
        /* Reason must start with "preempt" so worker_handler sends MSG_JOB_PREEMPT. */
        if (h->kill_worker_job)
            h->kill_worker_job(best_wid, v->id, "preempted by priority 1 job");
        if (h->release_resources)
            h->release_resources(best_wid, v->spec.cores, v->spec.ram_mb, v->spec.gpus);

        v->assigned_worker_id   = JOB_NO_WORKER;
        v->held_by_prio1_job_id = prio1_job->id;

        job_set_state(v, JOB_QUEUED, "preempted by priority 1 job");
        job_queue_push_force(v);        /* no attempt consumed */
        sched_notify(v->user, "Job %u preempted by Priority 1 Job %u and moved back to QUEUED.",
                     (unsigned)v->id, (unsigned)prio1_job->id);
    }

    return true;
}

static void release_hold_cb(job_t *j, void *arg)
{
    uint32_t prio1_id = *(const uint32_t *)arg;
    if (j->held_by_prio1_job_id == prio1_id)
        j->held_by_prio1_job_id = 0;
}

void preempt_release_holds(uint32_t prio1_job_id)
{
    if (prio1_job_id == 0)
        return;
    job_table_foreach(release_hold_cb, &prio1_job_id);
}
