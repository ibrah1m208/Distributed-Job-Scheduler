/*
 * sched_policy.c - Scheduling pass + ticker thread + hooks storage.  (Member 3)
 *
 * TODO Step 4: sched_policy_tick() = order (FIFO / PRIORITY+aging) -> per job:
 *              hold check -> quota -> match -> choose -> dispatch -> (no match: preempt / FIFO stop)
 * TODO Step 6: ticker thread (1 s, or earlier on sched_policy_kick)
 */
#include "scheduler/sched_policy.h"

#include <stdarg.h>
#include <stdio.h>
#include <string.h>

#include "scheduler/cache_map.h"
#include "scheduler/checkpoint_store.h"
#include "scheduler/cron.h"
#include "scheduler/job_queue.h"
#include "scheduler/job_table.h"

static sched_hooks_t g_hooks;                 /* zero-initialised: all members NULL */
static sched_algo_t  g_algo = ALGO_FIFO;

void sched_set_hooks(const sched_hooks_t *h)
{
    if (h) g_hooks = *h;
}

const sched_hooks_t *sched_hooks(void)
{
    return &g_hooks;
}

void sched_notify(const char *user, const char *fmt, ...)
{
    if (!g_hooks.notify_event) return;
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
    if (job_table_init() < 0 || job_queue_init() < 0 || cron_init() < 0 ||
        cache_map_init() < 0 || checkpoint_store_init() < 0)
        return -1;
    return 0;
}

int  sched_policy_start(void) { return 0; }   /* TODO Step 6: pthread_create ticker */
void sched_policy_stop(void)  { }             /* TODO Step 6: join + shutdown subsystems */
void sched_policy_kick(void)  { }             /* TODO Step 6: pthread_cond_signal */

void sched_policy_tick(void)
{
    (void)g_algo;                      /* TODO Step 4 */
}

uint32_t sched_effective_prio(const job_t *job, const struct timespec *now)
{
    (void)now;                         /* TODO Step 4: aging under ALGO_PRIORITY */
    return job->spec.prio;
}
