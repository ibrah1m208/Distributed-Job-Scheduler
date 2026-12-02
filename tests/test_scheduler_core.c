/*
 * tests/test_scheduler_core.c - Standalone checks for Member 3's core. No sockets, no workers.
 * Build + run:  make test
 */
#include <assert.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#include "common/proto.h"
#include "scheduler/cache_map.h"
#include "scheduler/checkpoint_store.h"
#include "scheduler/cron.h"
#include "scheduler/dependencies.h"
#include "scheduler/job_queue.h"
#include "scheduler/job_table.h"
#include "scheduler/load_balance.h"
#include "scheduler/preempt.h"
#include "scheduler/quota.h"
#include "scheduler/sched_hooks.h"
#include "scheduler/sched_policy.h"

static int g_pass, g_fail;

#define CHECK(cond) do {                                                   \
    if (cond) { g_pass++; }                                                \
    else { g_fail++; printf("  FAIL %s:%d  %s\n", __FILE__, __LINE__, #cond); } \
} while (0)

static job_spec_t make_spec(uint32_t cores, uint32_t prio, uint32_t group)
{
    job_spec_t s;
    memset(&s, 0, sizeof s);
    strcpy(s.binary_path, "/bin/true");
    s.cores = cores; s.ram_mb = 100; s.time_sec = 10; s.prio = prio; s.group_id = group;
    return s;
}

/* ------------------------------------------------------------ Step 1: job table */
static void test_job_table_basic(void)
{
    printf("test_job_table_basic\n");
    job_table_init();

    job_spec_t s1 = make_spec(1, 2, 7), s2 = make_spec(2, 1, 0), s3 = make_spec(1, 3, 7);

    job_table_lock();
    job_t *a = job_table_create(&s1, "lordz");
    job_t *b = job_table_create(&s2, "mdot");
    job_t *c = job_table_create(&s3, "lordz");
    CHECK(a && b && c);
    CHECK(a->id == 1 && b->id == 2 && c->id == 3);          /* ids start at 1, increase by 1 */
    CHECK(strcmp(a->user, "lordz") == 0 && strcmp(b->user, "mdot") == 0);
    CHECK(a->state == JOB_QUEUED && !a->in_queue);          /* created, not enqueued */
    CHECK(job_table_find(2) == b && job_table_find(99) == NULL && job_table_find(0) == NULL);

    /* job_set_state: records timestamps, restarts the aging clock on re-queue */
    job_set_state(a, JOB_RUNNING, "test");
    CHECK(a->state == JOB_RUNNING && a->start_time.tv_sec + a->start_time.tv_nsec > 0);
    struct timespec before = a->queued_since;
    job_set_state(a, JOB_QUEUED, "test requeue");
    CHECK(job_elapsed_sec(&before, &a->queued_since) >= 0.0);
    job_set_state(a, JOB_COMPLETED, "test done");
    CHECK(job_state_is_terminal(a->state));
    job_table_unlock();

    CHECK(job_table_exists(1) && job_table_exists(3) && !job_table_exists(4));

    uint32_t ids[8];
    size_t n = job_table_group_members(7, ids, 8);
    CHECK(n == 2 && ids[0] == 1 && ids[1] == 3);             /* ascending */
    CHECK(job_table_group_members(9, ids, 8) == 0);          /* unknown group */
    CHECK(job_table_group_members(0, ids, 8) == 0);          /* 0 = "no group" */

    job_table_shutdown();
}

/* ------------------------------------------------------------ Step 2: job queue */
static void test_queue_capacity(void)
{
    static job_t jobs[JOB_QUEUE_CAPACITY + 2];
    int all_ok = 1;

    printf("test_queue_capacity\n");
    job_queue_init();
    memset(jobs, 0, sizeof jobs);
    for (int i = 0; i < JOB_QUEUE_CAPACITY; i++) {
        jobs[i].id = (uint32_t)i + 1;
        if (job_queue_push(&jobs[i]) != ERR_NONE) all_ok = 0;
    }
    CHECK(all_ok);
    CHECK(job_queue_count() == JOB_QUEUE_CAPACITY);
    CHECK(job_queue_push(&jobs[JOB_QUEUE_CAPACITY]) == ERR_QUEUE_FULL);      /* #1025 refused ...        */
    CHECK(job_queue_count() == JOB_QUEUE_CAPACITY);                           /* ... and not stored       */
    CHECK(job_queue_push_force(&jobs[JOB_QUEUE_CAPACITY + 1]) == ERR_NONE);  /* internal requeue bypasses */
    CHECK(job_queue_count() == (size_t)JOB_QUEUE_CAPACITY + 1);
    job_queue_shutdown();
    CHECK(job_queue_count() == 0);
}

static void test_queue_order_remove(void)
{
    job_t j[5];
    job_t *snap[8];
    size_t n;

    printf("test_queue_order_remove\n");
    memset(j, 0, sizeof j);
    for (int i = 0; i < 5; i++) j[i].id = (uint32_t)i + 1;

    job_queue_init();
    CHECK(job_queue_push(&j[0]) == ERR_NONE);
    CHECK(job_queue_push(&j[1]) == ERR_NONE);
    CHECK(job_queue_push(&j[2]) == ERR_NONE);

    job_queue_snapshot(snap, 8, &n);
    CHECK(n == 3 && snap[0] == &j[0] && snap[1] == &j[1] && snap[2] == &j[2]);

    CHECK(job_queue_push(&j[1]) == ERR_BAD_REQUEST);          /* already queued: refused, list intact */
    CHECK(job_queue_push(NULL) == ERR_BAD_REQUEST);
    CHECK(job_queue_count() == 3);

    CHECK(job_queue_remove(2) == &j[1]);                      /* middle */
    CHECK(!j[1].in_queue && job_queue_count() == 2);
    CHECK(job_queue_remove(2) == NULL);                       /* already gone */
    CHECK(job_queue_remove(42) == NULL);                      /* never queued */

    CHECK(job_queue_remove(3) == &j[2]);                      /* tail: tail pointer must move back */
    CHECK(job_queue_push(&j[3]) == ERR_NONE);                 /* append after the removed tail */
    job_queue_snapshot(snap, 8, &n);
    CHECK(n == 2 && snap[0] == &j[0] && snap[1] == &j[3]);

    CHECK(job_queue_remove(1) == &j[0]);                      /* head */
    job_queue_snapshot(snap, 8, &n);
    CHECK(n == 1 && snap[0] == &j[3]);

    job_queue_snapshot(snap, 0, &n);                          /* max = 0 copies nothing */
    CHECK(n == 0);

    CHECK(job_queue_remove(4) == &j[3]);                      /* last one: queue empty and reusable */
    CHECK(job_queue_count() == 0);
    CHECK(job_queue_push(&j[4]) == ERR_NONE);
    CHECK(job_queue_count() == 1);

    job_queue_shutdown();
    CHECK(!j[4].in_queue);                                    /* shutdown clears flags */
}

/* ------------------------------------------------------------ Step 3: job table ops */
static int      mock_releases = 0;
static int      mock_kills    = 0;
static int      mock_events   = 0;
static uint32_t mock_last_kill_job = 0;
static char     mock_last_kill_reason[64];

static void mock_release(uint32_t wid, uint32_t cores, uint32_t ram_mb, uint32_t gpus)
{
    (void)wid; (void)cores; (void)ram_mb; (void)gpus;
    mock_releases++;
}

static int mock_kill(uint32_t wid, uint32_t job_id, const char *reason)
{
    (void)wid;
    mock_kills++;
    mock_last_kill_job = job_id;
    snprintf(mock_last_kill_reason, sizeof mock_last_kill_reason, "%s", reason ? reason : "");
    return 0;
}

static void mock_notify(const char *user, const char *text)
{
    (void)user; (void)text;
    mock_events++;
}

static job_spec_t make_spec3(const char *bin, uint32_t cores, uint32_t prio)
{
    job_spec_t s;
    memset(&s, 0, sizeof s);
    snprintf(s.binary_path, sizeof s.binary_path, "%s", bin);
    s.cores    = cores;
    s.ram_mb   = 256;
    s.time_sec = 30;
    s.prio     = prio;
    return s;
}

/* Helper to simulate a job starting on a worker (before Step 4 exists). */
static void force_job_running(uint32_t job_id, uint32_t worker_id)
{
    job_table_lock();
    job_t *j = job_table_find(job_id);
    assert(j != NULL);
    job_queue_remove(job_id);
    j->assigned_worker_id = worker_id;
    job_set_state(j, JOB_RUNNING, "test dispatch");
    job_table_unlock();
}

static void test_step3_job_table_ops(void)
{
    sched_hooks_t h;
    memset(&h, 0, sizeof h);
    h.release_resources = mock_release;
    h.kill_worker_job   = mock_kill;
    h.notify_event      = mock_notify;

    mock_releases = mock_kills = mock_events = 0;
    assert(sched_policy_init(ALGO_FIFO, &h) == 0);

    /* 1. Submit + status + binary detection (PATH command vs real file) */
    job_spec_t sp = make_spec3("ls", 2, 1);
    uint32_t id1 = 0;
    job_state_t st = JOB_FAILED;
    char err[REASON_MAX_LEN];

    assert(job_table_submit(&sp, "lordz", &id1, &st, err, sizeof err) == ERR_NONE);
    assert(id1 == 1 && st == JOB_QUEUED);

    job_status_t status;
    assert(job_table_get_status(id1, &status) == ERR_NONE);
    assert(status.state == JOB_QUEUED);
    assert(strcmp(status.user, "lordz") == 0);
    assert(status.ram_limit_mb == 256);

    /* 2. Cancel QUEUED + ownership check */
    assert(job_table_cancel(id1, "kaush") == ERR_NOT_OWNER);
    assert(job_table_cancel(id1, "lordz") == ERR_NONE);
    assert(job_table_get_status(id1, &status) == ERR_NONE);
    assert(status.state == JOB_CANCELLED);
    assert(job_queue_count() == 0);

    /* 3. Cancel RUNNING -> kill hook + release resources */
    uint32_t id2 = 0;
    assert(job_table_submit(&sp, "mdot", &id2, &st, err, sizeof err) == ERR_NONE);
    force_job_running(id2, 1001);
    assert(job_table_cancel(id2, "mdot") == ERR_NONE);
    assert(mock_kills == 1 && mock_last_kill_job == id2);
    assert(strncmp(mock_last_kill_reason, "preempt", 7) != 0);
    assert(mock_releases == 1);
    assert(job_table_get_status(id2, &status) == ERR_NONE);
    assert(status.state == JOB_CANCELLED && status.assigned_worker_id == JOB_NO_WORKER);

    /* 4. Rescue loop: 3rd attempt -> FAILED_PERMANENT */
    uint32_t id3 = 0;
    assert(job_table_submit(&sp, "kaush", &id3, &st, err, sizeof err) == ERR_NONE);

    for (uint32_t attempt = 1; attempt <= JOB_MAX_ATTEMPTS; attempt++) {
        force_job_running(id3, 1000 + attempt);
        job_table_rescue(1000 + attempt);
        assert(job_table_get_status(id3, &status) == ERR_NONE);
        assert(status.attempts == attempt);
        if (attempt < JOB_MAX_ATTEMPTS)
            assert(status.state == JOB_QUEUED);
        else
            assert(status.state == JOB_FAILED_PERMANENT);
    }

    /* 5. on_stopped (STOP_PREEMPTED): ignores stale worker_id, requeues on matching worker_id */
    uint32_t id4 = 0;
    assert(job_table_submit(&sp, "lordz", &id4, &st, err, sizeof err) == ERR_NONE);
    force_job_running(id4, 1005);
    job_table_on_stopped(id4, STOP_PREEMPTED, "stale", 9999);
    assert(job_table_get_status(id4, &status) == ERR_NONE && status.state == JOB_RUNNING);
    job_table_on_stopped(id4, STOP_PREEMPTED, "preempted", 1005);
    assert(job_table_get_status(id4, &status) == ERR_NONE);
    assert(status.state == JOB_QUEUED && status.attempts == 0);

    /* 6. on_telemetry + on_finished (COMPLETED) */
    force_job_running(id4, 1005);
    job_table_on_telemetry(id4, 10240, 20480, 42, 1500);
    job_table_on_finished(id4, 0, 0, "");
    assert(job_table_get_status(id4, &status) == ERR_NONE);
    assert(status.state == JOB_COMPLETED);
    assert(status.current_ram_mb == 10 && status.peak_ram_mb == 20);
    assert(status.page_faults == 42);

    /* 7. QUEUE_FULL check (1024 cap) + rescue push_force still works */
    assert(sched_policy_init(ALGO_FIFO, &h) == 0);
    for (size_t i = 0; i < JOB_QUEUE_CAPACITY; i++) {
        uint32_t tmp_id = 0;
        assert(job_table_submit(&sp, "lordz", &tmp_id, &st, err, sizeof err) == ERR_NONE);
    }
    uint32_t overflow_id = 0;
    assert(job_table_submit(&sp, "lordz", &overflow_id, &st, err, sizeof err) == ERR_QUEUE_FULL);
    assert(job_queue_count() == JOB_QUEUE_CAPACITY);

    job_queue_shutdown();
    job_table_shutdown();
    printf("[PASS] test_step3_job_table_ops\n");
}

/* ------------------------------------------------------------ Step 4: sched_policy */
static pthread_mutex_t s4_mtx = PTHREAD_MUTEX_INITIALIZER;
static worker_view_t   s4_workers[4];
static size_t          s4_nw = 0;
static uint32_t        s4_dispatched_jobs[16];
static uint32_t        s4_dispatched_workers[16];
static atomic_size_t   s4_dispatch_count = 0;
static atomic_int      s4_dispatch_rc = 0;

static size_t s4_snapshot(worker_view_t *out, size_t max)
{
    pthread_mutex_lock(&s4_mtx);
    size_t n = s4_nw < max ? s4_nw : max;
    for (size_t i = 0; i < n; i++)
        out[i] = s4_workers[i];
    pthread_mutex_unlock(&s4_mtx);
    return n;
}

static int s4_reserve(uint32_t wid, uint32_t cores, uint32_t ram_mb, uint32_t gpus)
{
    pthread_mutex_lock(&s4_mtx);
    for (size_t i = 0; i < s4_nw; i++) {
        if (s4_workers[i].id != wid)
            continue;
        if (s4_workers[i].state != WORKER_ALIVE ||
            s4_workers[i].free_cores < cores ||
            s4_workers[i].free_ram_mb < ram_mb ||
            s4_workers[i].free_gpus < gpus) {
            pthread_mutex_unlock(&s4_mtx);
            return -1;
        }
        s4_workers[i].free_cores  -= cores;
        s4_workers[i].free_ram_mb -= ram_mb;
        s4_workers[i].free_gpus   -= gpus;
        s4_workers[i].running_jobs++;
        pthread_mutex_unlock(&s4_mtx);
        return 0;
    }
    pthread_mutex_unlock(&s4_mtx);
    return -1;
}

static void s4_release(uint32_t wid, uint32_t cores, uint32_t ram_mb, uint32_t gpus)
{
    pthread_mutex_lock(&s4_mtx);
    for (size_t i = 0; i < s4_nw; i++) {
        if (s4_workers[i].id != wid)
            continue;
        s4_workers[i].free_cores  += cores;
        s4_workers[i].free_ram_mb += ram_mb;
        s4_workers[i].free_gpus   += gpus;
        if (s4_workers[i].running_jobs > 0)
            s4_workers[i].running_jobs--;
        pthread_mutex_unlock(&s4_mtx);
        return;
    }
    pthread_mutex_unlock(&s4_mtx);
}

static int s4_dispatch(uint32_t wid, const job_t *job,
                       const void *cp_data, size_t cp_len, uint32_t cp_seq,
                       bool send_full_binary)
{
    (void)cp_data; (void)cp_len; (void)cp_seq; (void)send_full_binary;
    if (atomic_load(&s4_dispatch_rc) != 0)
        return atomic_load(&s4_dispatch_rc);
    size_t idx = atomic_fetch_add(&s4_dispatch_count, 1);
    if (idx < 16) {
        pthread_mutex_lock(&s4_mtx);
        s4_dispatched_jobs[idx]    = job->id;
        s4_dispatched_workers[idx] = wid;
        pthread_mutex_unlock(&s4_mtx);
    }
    return 0;
}

static worker_view_t make_worker(uint32_t id, worker_state_t st, uint32_t cores,
                                 uint32_t ram_mb, uint32_t gpus)
{
    worker_view_t w;
    memset(&w, 0, sizeof w);
    w.id = id; w.state = st;
    w.total_cores = w.free_cores = cores;
    w.total_ram_mb = w.free_ram_mb = ram_mb;
    w.total_gpus = w.free_gpus = gpus;
    return w;
}

static void test_step4_sched_policy(void)
{
    printf("test_step4_sched_policy\n");

    sched_hooks_t h;
    memset(&h, 0, sizeof h);
    h.snapshot_workers  = s4_snapshot;
    h.reserve_resources = s4_reserve;
    h.release_resources = s4_release;
    h.dispatch          = s4_dispatch;

    char err[REASON_MAX_LEN];
    job_state_t st;
    uint32_t id1 = 0, id2 = 0, id3 = 0;

    /* 1. FIFO head-of-line blocking: 4-core head blocks 1-core job behind it on a 2-core worker */
    s4_nw = 1;
    s4_workers[0] = make_worker(1001, WORKER_ALIVE, 2, 1024, 0);
    s4_dispatch_count = 0;
    s4_dispatch_rc = 0;
    CHECK(sched_policy_init(ALGO_FIFO, &h) == 0);

    job_spec_t big   = make_spec3("ls", 4, 2);
    job_spec_t small = make_spec3("ls", 1, 1);
    CHECK(job_table_submit(&big,   "lordz", &id1, &st, err, sizeof err) == ERR_NONE);
    CHECK(job_table_submit(&small, "kaush", &id2, &st, err, sizeof err) == ERR_NONE);
    sched_policy_tick();
    CHECK(s4_dispatch_count == 0);
    CHECK(job_queue_count() == 2);

    /* 2. PRIORITY does NOT head-of-line block + orders Prio 1 before Prio 3 */
    s4_workers[0] = make_worker(1001, WORKER_ALIVE, 2, 1024, 0);
    s4_dispatch_count = 0;
    CHECK(sched_policy_init(ALGO_PRIORITY, &h) == 0);

    job_spec_t p3 = make_spec3("ls", 1, 3);
    job_spec_t p1 = make_spec3("ls", 1, 1);
    CHECK(job_table_submit(&big, "lordz", &id1, &st, err, sizeof err) == ERR_NONE); /* doesn't fit */
    CHECK(job_table_submit(&p3,  "mdot",  &id2, &st, err, sizeof err) == ERR_NONE);
    CHECK(job_table_submit(&p1,  "kaush", &id3, &st, err, sizeof err) == ERR_NONE);
    sched_policy_tick();
    CHECK(s4_dispatch_count == 2);
    CHECK(s4_dispatched_jobs[0] == id3);   /* Prio 1 dispatched before Prio 3 */
    CHECK(s4_dispatched_jobs[1] == id2);
    CHECK(job_queue_count() == 1);         /* big job still queued */

    /* 3. PRIORITY aging: Prio 3 queued 20s -> effective Prio 1; base prio untouched */
    s4_workers[0] = make_worker(1001, WORKER_ALIVE, 1, 1024, 0);
    s4_dispatch_count = 0;
    CHECK(sched_policy_init(ALGO_PRIORITY, &h) == 0);

    job_spec_t p2 = make_spec3("ls", 1, 2);
    CHECK(job_table_submit(&p3, "lordz", &id1, &st, err, sizeof err) == ERR_NONE);
    CHECK(job_table_submit(&p2, "mdot",  &id2, &st, err, sizeof err) == ERR_NONE);

    struct timespec now;
    job_now(&now);
    job_table_lock();
    job_t *j1 = job_table_find(id1);
    j1->queued_since.tv_sec -= 20;         /* 20s wait -> 3 - 2 = 1 */
    CHECK(sched_effective_prio(j1, &now) == 1);
    CHECK(j1->spec.prio == 3);             /* base priority never mutated */
    j1->queued_since.tv_sec += 10;         /* 10s wait -> 3 - 1 = 2 */
    CHECK(sched_effective_prio(j1, &now) == 2);
    j1->queued_since.tv_sec -= 10;         /* back to 20s wait -> beats fresh Prio 2 */
    job_table_unlock();

    sched_policy_tick();
    CHECK(s4_dispatch_count == 1 && s4_dispatched_jobs[0] == id1);

    /* 4. SUSPECTED / DRAINING workers excluded; dispatch failure rolls back cleanly */
    s4_nw = 2;
    s4_workers[0] = make_worker(1001, WORKER_SUSPECTED, 4, 1024, 0);
    s4_workers[1] = make_worker(1002, WORKER_DRAINING,  4, 1024, 0);
    s4_dispatch_count = 0;
    CHECK(sched_policy_init(ALGO_FIFO, &h) == 0);
    CHECK(job_table_submit(&small, "lordz", &id1, &st, err, sizeof err) == ERR_NONE);
    sched_policy_tick();
    CHECK(s4_dispatch_count == 0);

    s4_workers[0].state = WORKER_ALIVE;
    s4_dispatch_rc = -1;                   /* simulate network failure during dispatch */
    sched_policy_tick();
    CHECK(s4_workers[0].free_cores == 4 && s4_workers[0].running_jobs == 0);
    CHECK(job_queue_count() == 1);

    job_status_t status;
    CHECK(job_table_get_status(id1, &status) == ERR_NONE && status.state == JOB_QUEUED);

    job_queue_shutdown();
    job_table_shutdown();
}

/* ------------------------------------------------------------ Step 5: load_balance */
static void test_step5_load_balance(void)
{
    printf("test_step5_load_balance\n");

    char reason[128];
    uint32_t runner_up = 99;
    job_t dummy_job;
    memset(&dummy_job, 0, sizeof dummy_job);

    /* 1. n=0 returns -1 */
    CHECK(lb_choose_worker(NULL, 0, &dummy_job, &runner_up, reason, sizeof reason) == -1);
    CHECK(runner_up == 0 && reason[0] == '\0');

    /* 2. n=1 returns index 0, runner_up == 0, reason empty */
    worker_view_t one = make_worker(1001, WORKER_ALIVE, 4, 1024, 0);
    one.cpu_load_pct = 50;
    runner_up = 99;
    strcpy(reason, "stale");
    CHECK(lb_choose_worker(&one, 1, &dummy_job, &runner_up, reason, sizeof reason) == 0);
    CHECK(runner_up == 0 && reason[0] == '\0');

    /* 3. Lower CPU wins (8% vs 61%), exact reason string */
    worker_view_t c2[2];
    c2[0] = make_worker(1001, WORKER_ALIVE, 4, 1024, 0); c2[0].cpu_load_pct = 61;
    c2[1] = make_worker(1002, WORKER_ALIVE, 4, 1024, 0); c2[1].cpu_load_pct = 8;
    int idx = lb_choose_worker(c2, 2, &dummy_job, &runner_up, reason, sizeof reason);
    CHECK(idx == 1 && runner_up == 1001);
    CHECK(strcmp(reason, "CPU 8% vs 61%") == 0);

    /* 4. CPU tie: fewer running jobs wins */
    c2[0].cpu_load_pct = 20; c2[0].running_jobs = 3;
    c2[1].cpu_load_pct = 20; c2[1].running_jobs = 1;
    idx = lb_choose_worker(c2, 2, &dummy_job, &runner_up, reason, sizeof reason);
    CHECK(idx == 1 && runner_up == 1001);
    CHECK(strcmp(reason, "CPU 20% tie, 1 job vs 3 jobs") == 0);

    /* 5. Full tie: lower id wins */
    c2[0] = make_worker(1005, WORKER_ALIVE, 4, 1024, 0); c2[0].cpu_load_pct = 10; c2[0].running_jobs = 2;
    c2[1] = make_worker(1002, WORKER_ALIVE, 4, 1024, 0); c2[1].cpu_load_pct = 10; c2[1].running_jobs = 2;
    idx = lb_choose_worker(c2, 2, &dummy_job, &runner_up, reason, sizeof reason);
    CHECK(idx == 1 && runner_up == 1005);
    CHECK(strcmp(reason, "all equal, lower id") == 0);

    /* 6. Order independence + 7. Three candidates: best not first, true runner-up */
    worker_view_t c3[3];
    c3[0] = make_worker(1001, WORKER_ALIVE, 4, 1024, 0); c3[0].cpu_load_pct = 75;
    c3[1] = make_worker(1002, WORKER_ALIVE, 4, 1024, 0); c3[1].cpu_load_pct = 12;
    c3[2] = make_worker(1003, WORKER_ALIVE, 4, 1024, 0); c3[2].cpu_load_pct = 30;
    idx = lb_choose_worker(c3, 3, &dummy_job, &runner_up, reason, sizeof reason);
    CHECK(idx == 1 && runner_up == 1003);
    CHECK(strcmp(reason, "CPU 12% vs 30%") == 0);

    /* Shuffled order: same winner id (1002) and runner-up (1003) */
    worker_view_t c3_shuf[3] = { c3[2], c3[0], c3[1] };
    idx = lb_choose_worker(c3_shuf, 3, &dummy_job, &runner_up, reason, sizeof reason);
    CHECK(c3_shuf[idx].id == 1002 && runner_up == 1003);

    /* 8. Antisymmetry */
    CHECK(!lb_better_worker(&c3[0], &c3[0], &dummy_job, NULL, 0));
    CHECK(lb_better_worker(&c3[1], &c3[0], &dummy_job, NULL, 0));
    CHECK(!lb_better_worker(&c3[0], &c3[1], &dummy_job, NULL, 0));

    /* 9. Robustness: reason == NULL and reason_len == 1 */
    char tiny[1] = { 'x' };
    CHECK(lb_choose_worker(c3, 3, &dummy_job, NULL, NULL, 0) == 1);
    CHECK(lb_choose_worker(c3, 3, &dummy_job, &runner_up, tiny, 1) == 1 && tiny[0] == '\0');

    /* 10. Integration with sched_policy_tick(): CPU 61% vs 8% -> dispatches to 8% worker */
    sched_hooks_t h;
    memset(&h, 0, sizeof h);
    h.snapshot_workers  = s4_snapshot;
    h.reserve_resources = s4_reserve;
    h.release_resources = s4_release;
    h.dispatch          = s4_dispatch;

    s4_nw = 2;
    s4_workers[0] = make_worker(1001, WORKER_ALIVE, 4, 1024, 0); s4_workers[0].cpu_load_pct = 61;
    s4_workers[1] = make_worker(1002, WORKER_ALIVE, 4, 1024, 0); s4_workers[1].cpu_load_pct = 8;
    s4_dispatch_count = 0;
    s4_dispatch_rc = 0;
    CHECK(sched_policy_init(ALGO_FIFO, &h) == 0);

    job_spec_t sp = make_spec3("ls", 1, 2);
    uint32_t jid = 0;
    job_state_t st;
    char err[REASON_MAX_LEN];
    CHECK(job_table_submit(&sp, "lordz", &jid, &st, err, sizeof err) == ERR_NONE);
    sched_policy_tick();
    CHECK(s4_dispatch_count == 1);
    CHECK(s4_dispatched_jobs[0] == jid && s4_dispatched_workers[0] == 1002);

    job_queue_shutdown();
    job_table_shutdown();
}

/* ------------------------------------------------------------ Step 6: ticker */
static void test_step6_ticker(void)
{
    printf("test_step6_ticker\n");

    sched_hooks_t h;
    memset(&h, 0, sizeof h);
    h.snapshot_workers  = s4_snapshot;
    h.reserve_resources = s4_reserve;
    h.release_resources = s4_release;
    h.dispatch          = s4_dispatch;

    char err[REASON_MAX_LEN];
    job_state_t st;
    uint32_t id = 0;
    job_spec_t sp = make_spec3("ls", 1, 2);

    /* 1. kick() before start() doesn't crash */
    sched_policy_kick();

    /* 2. Kick latency: dispatch within ~300 ms */
    pthread_mutex_lock(&s4_mtx);
    s4_nw = 1;
    s4_workers[0] = make_worker(1001, WORKER_ALIVE, 4, 1024, 0);
    pthread_mutex_unlock(&s4_mtx);
    atomic_store(&s4_dispatch_count, 0);
    atomic_store(&s4_dispatch_rc, 0);

    CHECK(sched_policy_init(ALGO_FIFO, &h) == 0);
    CHECK(sched_policy_start() == 0);
    /* 5a. start() twice returns 0 both times */
    CHECK(sched_policy_start() == 0);

    CHECK(job_table_submit(&sp, "lordz", &id, &st, err, sizeof err) == ERR_NONE);
    sched_policy_kick();

    int waited_ms = 0;
    while (atomic_load(&s4_dispatch_count) < 1 && waited_ms < 300) {
        usleep(10000);
        waited_ms += 10;
    }
    CHECK(atomic_load(&s4_dispatch_count) == 1);

    /* 3. Periodic pass with no kick: add worker after job is queued, dispatch within 1.5 s */
    pthread_mutex_lock(&s4_mtx);
    s4_nw = 0;
    pthread_mutex_unlock(&s4_mtx);
    atomic_store(&s4_dispatch_count, 0);

    CHECK(job_table_submit(&sp, "kaush", &id, &st, err, sizeof err) == ERR_NONE);
    usleep(50000);
    pthread_mutex_lock(&s4_mtx);
    s4_nw = 1;
    s4_workers[0] = make_worker(1001, WORKER_ALIVE, 4, 1024, 0);
    pthread_mutex_unlock(&s4_mtx);

    waited_ms = 0;
    while (atomic_load(&s4_dispatch_count) < 1 && waited_ms < 1500) {
        usleep(20000);
        waited_ms += 20;
    }
    CHECK(atomic_load(&s4_dispatch_count) == 1);

    /* 4. Coalescing: 100 kicks in a loop -> no crash, dispatched once */
    atomic_store(&s4_dispatch_count, 0);
    CHECK(job_table_submit(&sp, "mdot", &id, &st, err, sizeof err) == ERR_NONE);
    for (int i = 0; i < 100; i++)
        sched_policy_kick();

    waited_ms = 0;
    while (atomic_load(&s4_dispatch_count) < 1 && waited_ms < 300) {
        usleep(10000);
        waited_ms += 10;
    }
    usleep(30000);
    CHECK(atomic_load(&s4_dispatch_count) == 1);

    /* 5b. stop() joins cleanly and returns promptly (< 500 ms) */
    struct timespec t0, t1;
    job_now(&t0);
    sched_policy_stop();
    job_now(&t1);
    CHECK(job_elapsed_sec(&t0, &t1) < 0.5);

    /* 6. Start, stop, re-init, start again works */
    atomic_store(&s4_dispatch_count, 0);
    CHECK(sched_policy_init(ALGO_FIFO, &h) == 0);
    CHECK(sched_policy_start() == 0);
    CHECK(job_table_submit(&sp, "lordz", &id, &st, err, sizeof err) == ERR_NONE);
    sched_policy_kick();

    waited_ms = 0;
    while (atomic_load(&s4_dispatch_count) < 1 && waited_ms < 300) {
        usleep(10000);
        waited_ms += 10;
    }
    CHECK(atomic_load(&s4_dispatch_count) == 1);
    sched_policy_stop();
}

/* ------------------------------------------------------------ Step 7: dependencies */
static void test_step7_dependencies(void)
{
    printf("test_step7_dependencies\n");

    sched_hooks_t h;
    memset(&h, 0, sizeof h);
    h.release_resources = mock_release;
    h.kill_worker_job   = mock_kill;
    h.notify_event      = mock_notify;
    CHECK(sched_policy_init(ALGO_FIFO, &h) == 0);

    char err[REASON_MAX_LEN];
    job_state_t st;
    uint32_t id1 = 0, id2 = 0, id3 = 0, id4 = 0, id5 = 0;

    /* Two jobs in group 7, one standalone */
    job_spec_t g7a = make_spec3("ls", 1, 2); g7a.group_id = 7;
    job_spec_t g7b = make_spec3("ls", 1, 2); g7b.group_id = 7;
    job_spec_t s1  = make_spec3("ls", 1, 2);
    CHECK(job_table_submit(&g7a, "lordz", &id1, &st, err, sizeof err) == ERR_NONE);
    CHECK(job_table_submit(&g7b, "lordz", &id2, &st, err, sizeof err) == ERR_NONE);
    CHECK(job_table_submit(&s1,  "lordz", &id3, &st, err, sizeof err) == ERR_NONE);

    /* 1. Parse "3,g7" expands g7 at submit time and deduplicates */
    uint32_t parsed[MAX_DEPS];
    uint32_t pcount = 0;
    job_table_lock();
    CHECK(dependencies_parse("3,g7,3", parsed, MAX_DEPS, &pcount, err, sizeof err) == ERR_NONE);
    CHECK(pcount == 3);
    /* Reject unknown job / unknown group */
    CHECK(dependencies_parse("999", parsed, MAX_DEPS, &pcount, err, sizeof err) == ERR_BAD_REQUEST);
    CHECK(dependencies_parse("g88", parsed, MAX_DEPS, &pcount, err, sizeof err) == ERR_BAD_REQUEST);
    job_table_unlock();

    /* 2. Reject -every combined with -depends-on */
    job_spec_t bad_cron = make_spec3("ls", 1, 2);
    bad_cron.cron_every_sec = 5;
    bad_cron.depends_on_ids[0] = id1;
    bad_cron.depends_count = 1;
    CHECK(job_table_submit(&bad_cron, "lordz", &id4, &st, err, sizeof err) == ERR_BAD_REQUEST);

    /* 3. Job waiting on g7 (id1, id2) -> WAITING -> QUEUED when both complete */
    job_spec_t wait_g7 = make_spec3("ls", 1, 2);
    wait_g7.depends_on_ids[0] = id1;
    wait_g7.depends_on_ids[1] = id2;
    wait_g7.depends_count = 2;
    CHECK(job_table_submit(&wait_g7, "lordz", &id4, &st, err, sizeof err) == ERR_NONE);
    CHECK(st == JOB_WAITING);
    CHECK(job_queue_count() == 3); /* id4 is NOT in job_queue while WAITING */

    /* Another job joins group 7 AFTER id4 was submitted -> must NOT affect id4 */
    CHECK(job_table_submit(&g7a, "lordz", &id5, &st, err, sizeof err) == ERR_NONE);

    force_job_running(id1, 1001);
    job_table_on_finished(id1, 0, 0, "");
    job_status_t status;
    CHECK(job_table_get_status(id4, &status) == ERR_NONE && status.state == JOB_WAITING);
    CHECK(status.remaining_deps == 1);

    force_job_running(id2, 1001);
    job_table_on_finished(id2, 0, 0, "");
    CHECK(job_table_get_status(id4, &status) == ERR_NONE && status.state == JOB_QUEUED);
    CHECK(status.remaining_deps == 0);

    /* 4. Cascade cancellation: A <- B <- C; A fails -> B and C both CANCELLED */
    uint32_t a_id = 0, b_id = 0, c_id = 0;
    CHECK(job_table_submit(&s1, "mdot", &a_id, &st, err, sizeof err) == ERR_NONE);

    job_spec_t dep_b = make_spec3("ls", 1, 2);
    dep_b.depends_on_ids[0] = a_id; dep_b.depends_count = 1;
    CHECK(job_table_submit(&dep_b, "mdot", &b_id, &st, err, sizeof err) == ERR_NONE);

    job_spec_t dep_c = make_spec3("ls", 1, 2);
    dep_c.depends_on_ids[0] = b_id; dep_c.depends_count = 1;
    CHECK(job_table_submit(&dep_c, "mdot", &c_id, &st, err, sizeof err) == ERR_NONE);

    force_job_running(a_id, 1001);
    job_table_on_finished(a_id, 1, 0, "nonzero exit");
    CHECK(job_table_get_status(a_id, &status) == ERR_NONE && status.state == JOB_FAILED);
    CHECK(job_table_get_status(b_id, &status) == ERR_NONE && status.state == JOB_CANCELLED);
    CHECK(job_table_get_status(c_id, &status) == ERR_NONE && status.state == JOB_CANCELLED);

    job_queue_shutdown();
    job_table_shutdown();
}

/* ------------------------------------------------------------ Step 8: quota */
static void test_step8_quota(void)
{
    printf("test_step8_quota\n");

    sched_hooks_t h;
    memset(&h, 0, sizeof h);
    h.snapshot_workers  = s4_snapshot;
    h.reserve_resources = s4_reserve;
    h.release_resources = s4_release;
    h.dispatch          = s4_dispatch;

    /* 1. Boundary: exactly 50% (2 of 4 cores) is NOT over quota; 3 of 4 IS over quota */
    pthread_mutex_lock(&s4_mtx);
    s4_nw = 1;
    s4_workers[0] = make_worker(1001, WORKER_ALIVE, 4, 4096, 0);
    pthread_mutex_unlock(&s4_mtx);
    atomic_store(&s4_dispatch_count, 0);
    atomic_store(&s4_dispatch_rc, 0);

    CHECK(sched_policy_init(ALGO_PRIORITY, &h) == 0);

    char err[REASON_MAX_LEN];
    job_state_t st;
    uint32_t r1 = 0, q_mdot = 0, q_kaush = 0;

    job_spec_t two_cores = make_spec3("ls", 2, 1);
    CHECK(job_table_submit(&two_cores, "mdot", &r1, &st, err, sizeof err) == ERR_NONE);
    force_job_running(r1, 1001);
    pthread_mutex_lock(&s4_mtx);
    s4_workers[0].free_cores -= 2;
    s4_workers[0].running_jobs = 1;
    pthread_mutex_unlock(&s4_mtx);

    job_table_lock();
    CHECK(!quota_user_over("mdot", 4)); /* exactly 50% is NOT over */
    job_table_unlock();

    /* 2. Spec example: 4-core worker, mdot runs 3 cores (75% > 50%), has 2-core Prio 1 queued,
     *    kaush submits 1-core Prio 3 -> kaush's job runs despite lower priority. */
    pthread_mutex_lock(&s4_mtx);
    s4_workers[0] = make_worker(1001, WORKER_ALIVE, 4, 4096, 0);
    pthread_mutex_unlock(&s4_mtx);
    atomic_store(&s4_dispatch_count, 0);
    CHECK(sched_policy_init(ALGO_PRIORITY, &h) == 0);

    job_spec_t three_cores = make_spec3("ls", 3, 1);
    job_spec_t mdot_q      = make_spec3("ls", 1, 1); /* fits in remaining 1 core too! */
    job_spec_t kaush_q     = make_spec3("ls", 1, 3); /* lower priority than mdot_q */

    CHECK(job_table_submit(&three_cores, "mdot", &r1, &st, err, sizeof err) == ERR_NONE);
    force_job_running(r1, 1001);
    pthread_mutex_lock(&s4_mtx);
    s4_workers[0].free_cores = 1;
    s4_workers[0].running_jobs = 1;
    pthread_mutex_unlock(&s4_mtx);

    CHECK(job_table_submit(&mdot_q,  "mdot",  &q_mdot,  &st, err, sizeof err) == ERR_NONE);
    CHECK(job_table_submit(&kaush_q, "kaush", &q_kaush, &st, err, sizeof err) == ERR_NONE);

    sched_policy_tick();
    CHECK(atomic_load(&s4_dispatch_count) == 1);
    CHECK(s4_dispatched_jobs[0] == q_kaush); /* kaush ran instead of mdot */

    job_queue_shutdown();
    job_table_shutdown();
}

/* ------------------------------------------------------------ Step 9: preemption */
static void test_step9_preempt(void)
{
    printf("test_step9_preempt\n");

    sched_hooks_t h;
    memset(&h, 0, sizeof h);
    h.snapshot_workers  = s4_snapshot;
    h.reserve_resources = s4_reserve;
    h.release_resources = s4_release;
    h.dispatch          = s4_dispatch;
    h.kill_worker_job   = mock_kill;
    h.notify_event      = mock_notify;

    pthread_mutex_lock(&s4_mtx);
    s4_nw = 1;
    s4_workers[0] = make_worker(1001, WORKER_ALIVE, 4, 4096, 0);
    pthread_mutex_unlock(&s4_mtx);
    atomic_store(&s4_dispatch_count, 0);
    atomic_store(&s4_dispatch_rc, 0);
    mock_kills = 0;

    CHECK(sched_policy_init(ALGO_PRIORITY, &h) == 0);

    char err[REASON_MAX_LEN];
    job_state_t st;
    uint32_t id_nonpre = 0, id_p2 = 0, id_p3 = 0, id_p1 = 0;

    /* 1. Non-preemptible job is never evicted */
    job_spec_t nonpre = make_spec3("ls", 4, 3);
    nonpre.preemptible = false;
    CHECK(job_table_submit(&nonpre, "lordz", &id_nonpre, &st, err, sizeof err) == ERR_NONE);
    sched_policy_tick();
    CHECK(atomic_load(&s4_dispatch_count) == 1);

    job_spec_t p1 = make_spec3("ls", 2, 1);
    CHECK(job_table_submit(&p1, "kaush", &id_p1, &st, err, sizeof err) == ERR_NONE);
    sched_policy_tick();
    CHECK(mock_kills == 0);
    CHECK(job_table_cancel(id_nonpre, "lordz") == ERR_NONE);
    CHECK(job_table_cancel(id_p1, "kaush") == ERR_NONE);

    /* 2. Minimum victim selection: Prio 2 (2c) + Prio 3 (2c) running; 2c Prio 1 arrives ->
     *    ONLY Prio 3 is killed, Prio 2 stays RUNNING, no attempt used, kill reason "preempt..." */
    pthread_mutex_lock(&s4_mtx);
    s4_workers[0] = make_worker(1001, WORKER_ALIVE, 4, 4096, 0);
    pthread_mutex_unlock(&s4_mtx);
    atomic_store(&s4_dispatch_count, 0);
    mock_kills = 0;
    CHECK(sched_policy_init(ALGO_PRIORITY, &h) == 0);

    job_spec_t p2_pre = make_spec3("ls", 2, 2); p2_pre.preemptible = true;
    job_spec_t p3_pre = make_spec3("ls", 2, 3); p3_pre.preemptible = true;
    CHECK(job_table_submit(&p2_pre, "lordz", &id_p2, &st, err, sizeof err) == ERR_NONE);
    CHECK(job_table_submit(&p3_pre, "mdot",  &id_p3, &st, err, sizeof err) == ERR_NONE);
    sched_policy_tick();
    CHECK(atomic_load(&s4_dispatch_count) == 2);

    /* Prio 1 arrives */
    CHECK(job_table_submit(&p1, "kaush", &id_p1, &st, err, sizeof err) == ERR_NONE);
    sched_policy_tick(); /* Pass 1: no match -> preempts id_p3 */
    CHECK(mock_kills == 1 && mock_last_kill_job == id_p3);
    CHECK(strncmp(mock_last_kill_reason, "preempt", 7) == 0);

    job_status_t status;
    CHECK(job_table_get_status(id_p2, &status) == ERR_NONE && status.state == JOB_RUNNING);
    CHECK(job_table_get_status(id_p3, &status) == ERR_NONE && status.state == JOB_QUEUED);
    CHECK(status.attempts == 0); /* no attempt consumed */

    job_table_lock();
    job_t *vp3 = job_table_find(id_p3);
    CHECK(vp3 && vp3->held_by_prio1_job_id == id_p1);
    job_table_unlock();

    /* Pass 2: Prio 1 starts, hold on id_p3 is released; id_p3 still doesn't fit (0 cores free) */
    atomic_store(&s4_dispatch_count, 0);
    sched_policy_tick();
    CHECK(atomic_load(&s4_dispatch_count) == 1 && s4_dispatched_jobs[0] == id_p1);

    job_table_lock();
    CHECK(vp3->held_by_prio1_job_id == 0);
    job_table_unlock();

    /* 3. Cancel Prio 1 before it starts -> releases hold on victim */
    CHECK(job_table_cancel(id_p2, "lordz") == ERR_NONE);
    /* Re-preempt id_p3 by another Prio 1, then cancel that Prio 1 */
    uint32_t id_p1b = 0;
    job_spec_t p1_big = make_spec3("ls", 4, 1);
    CHECK(job_table_submit(&p1_big, "kaush", &id_p1b, &st, err, sizeof err) == ERR_NONE);
    sched_policy_tick(); /* id_p1b can't fit (id_p1 is 2c non-preemptible), verify cancel release directly */
    job_table_lock();
    vp3->held_by_prio1_job_id = id_p1b;
    job_table_unlock();
    CHECK(job_table_cancel(id_p1b, "kaush") == ERR_NONE);
    job_table_lock();
    CHECK(vp3->held_by_prio1_job_id == 0);
    job_table_unlock();

    job_queue_shutdown();
    job_table_shutdown();
}

/* ------------------------------------------------------------ Step 10: cron */
static void test_step10_cron(void)
{
    printf("test_step10_cron\n");

    sched_hooks_t h;
    memset(&h, 0, sizeof h);
    h.notify_event = mock_notify;
    CHECK(sched_policy_init(ALGO_FIFO, &h) == 0);

    char err[REASON_MAX_LEN];
    uint32_t tid = 0;
    job_state_t st;

    /* 1. Reject -every combined with -depends-on */
    job_spec_t bad = make_spec3("ls", 1, 2);
    bad.cron_every_sec = 5;
    bad.depends_count  = 1;
    bad.depends_on_ids[0] = 1;
    CHECK(job_table_submit(&bad, "lordz", &tid, &st, err, sizeof err) == ERR_BAD_REQUEST);

    /* 2. Valid cron template injects run #1 immediately */
    job_spec_t sp = make_spec3("ls", 1, 2);
    sp.cron_every_sec = 1;
    CHECK(job_table_submit(&sp, "lordz", &tid, &st, err, sizeof err) == ERR_NONE);
    CHECK(tid == 1 && job_queue_count() == 1);

    char list_buf[512];
    CHECK(cron_list_templates(list_buf, sizeof list_buf) > 0);
    CHECK(strstr(list_buf, "lordz") != NULL && strstr(list_buf, "ls") != NULL);

    /* 3. Wait ~1.1s -> cron_tick() injects run #2 */
    usleep(1100000);
    cron_tick();
    CHECK(job_queue_count() == 2);

    /* 4. cancel-cron stops future runs; unknown / already-cancelled returns error */
    CHECK(cron_cancel_template(tid, "kaush", err, sizeof err) == ERR_NOT_OWNER);
    CHECK(cron_cancel_template(tid, "lordz", err, sizeof err) == ERR_NONE);
    CHECK(cron_cancel_template(tid, "lordz", err, sizeof err) == ERR_BAD_REQUEST);
    CHECK(cron_cancel_template(999, "lordz", err, sizeof err) == ERR_BAD_REQUEST);

    usleep(1100000);
    cron_tick();
    CHECK(job_queue_count() == 2); /* no new run injected after cancel */

    cron_shutdown();
    job_queue_shutdown();
    job_table_shutdown();
}

/* ------------------------------------------------------------ Step 11: cache_map & 4-tier tiebreaker */
static void test_step11_cache_and_tiebreaker(void)
{
    printf("test_step11_cache_and_tiebreaker\n");

    CHECK(cache_map_init() == 0);
    const char *h1 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const char *h2 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    cache_map_add(1001, h1);
    CHECK(cache_map_has(1001, h1));
    CHECK(!cache_map_has(1002, h1));
    cache_map_remove(1001, h1);
    CHECK(!cache_map_has(1001, h1));

    char list[2][SHA1_HEX_LEN];
    snprintf(list[0], SHA1_HEX_LEN, "%s", h1);
    snprintf(list[1], SHA1_HEX_LEN, "%s", h2);
    cache_map_set_all(1002, (const char (*)[SHA1_HEX_LEN])list, 2);
    CHECK(cache_map_has(1002, h1) && cache_map_has(1002, h2));

    /* Idle-uncached (1001) beats busy-cached (1002) */
    job_t j;
    memset(&j, 0, sizeof j);
    j.is_path_cmd = false;
    snprintf(j.binary_sha1, sizeof j.binary_sha1, "%s", h1);

    worker_view_t cands[2];
    cands[0] = make_worker(1002, WORKER_ALIVE, 4, 1024, 0);
    cands[0].running_jobs = 1; cands[0].cpu_load_pct = 5;  /* busy, cached, lower CPU */
    cands[1] = make_worker(1001, WORKER_ALIVE, 4, 1024, 0);
    cands[1].running_jobs = 0; cands[1].cpu_load_pct = 50; /* idle, uncached, higher CPU */

    uint32_t runner_up = 0;
    char reason[128];
    int best = lb_choose_worker(cands, 2, &j, &runner_up, reason, sizeof reason);
    CHECK(best == 1 && runner_up == 1002);
    CHECK(strcmp(reason, "idle vs busy") == 0);

    /* Both idle: cached (1002) beats uncached (1001) even with higher CPU% */
    cands[0].running_jobs = 0;
    best = lb_choose_worker(cands, 2, &j, &runner_up, reason, sizeof reason);
    CHECK(best == 0 && runner_up == 1001);
    CHECK(strcmp(reason, "binary cached vs not cached, both idle") == 0);

    cache_map_drop_worker(1002);
    CHECK(!cache_map_has(1002, h1));
    cache_map_shutdown();
}

/* ------------------------------------------------------------ Step 12: checkpoint_store & migrate */
static uint32_t s12_migrated_job = 0;
static uint32_t s12_migrated_wid = 0;
static uint32_t s12_last_cp_seq  = 0;
static size_t   s12_last_cp_len  = 0;
static char     s12_last_cp_data[64];

static int s12_migrate_hook(uint32_t wid, uint32_t job_id)
{
    s12_migrated_wid = wid;
    s12_migrated_job = job_id;
    return 0;
}

static int s12_dispatch(uint32_t wid, const job_t *job,
                        const void *cp_data, size_t cp_len, uint32_t cp_seq,
                        bool send_full_binary)
{
    s12_last_cp_seq = cp_seq;
    s12_last_cp_len = cp_len;
    if (cp_data && cp_len > 0 && cp_len <= sizeof s12_last_cp_data)
        memcpy(s12_last_cp_data, cp_data, cp_len);
    return s4_dispatch(wid, job, cp_data, cp_len, cp_seq, send_full_binary);
}

static void test_step12_checkpoint_and_migrate(void)
{
    printf("test_step12_checkpoint_and_migrate\n");

    sched_hooks_t h;
    memset(&h, 0, sizeof h);
    h.snapshot_workers   = s4_snapshot;
    h.reserve_resources  = s4_reserve;
    h.release_resources  = s4_release;
    h.dispatch           = s12_dispatch;
    h.migrate_worker_job = s12_migrate_hook;
    h.notify_event       = mock_notify;

    pthread_mutex_lock(&s4_mtx);
    s4_nw = 2;
    s4_workers[0] = make_worker(1001, WORKER_ALIVE, 4, 4096, 0);
    s4_workers[1] = make_worker(1002, WORKER_ALIVE, 4, 4096, 0);
    pthread_mutex_unlock(&s4_mtx);
    atomic_store(&s4_dispatch_count, 0);
    atomic_store(&s4_dispatch_rc, 0);
    s12_migrated_job = s12_migrated_wid = 0;

    CHECK(sched_policy_init(ALGO_FIFO, &h) == 0);

    char err[REASON_MAX_LEN];
    job_state_t st;
    uint32_t jid = 0;
    job_spec_t sp = make_spec3("ls", 1, 2);
    CHECK(job_table_submit(&sp, "lordz", &jid, &st, err, sizeof err) == ERR_NONE);

    /* Cannot migrate before RUNNING */
    CHECK(checkpoint_store_migrate(jid, "lordz", err, sizeof err) == ERR_BAD_REQUEST);
    CHECK(checkpoint_store_migrate(999, "lordz", err, sizeof err) == ERR_NO_SUCH_JOB);

    /* Start on Worker 1001 */
    sched_policy_tick();
    CHECK(atomic_load(&s4_dispatch_count) == 1 && s4_dispatched_workers[0] == 1001);

    /* Store two checkpoints -> latest wins */
    CHECK(checkpoint_store_put(jid, 1, "step1", 5) == 0);
    CHECK(checkpoint_store_put(jid, 2, "step2-blob", 10) == 0);

    job_status_t status;
    CHECK(job_table_get_status(jid, &status) == ERR_NONE);
    CHECK(status.has_checkpoint && status.ckpt_seq == 2 && status.ckpt_size == 10);

    /* Migrate: ownership enforced, then the worker is asked to stop the job */
    CHECK(checkpoint_store_migrate(jid, "kaush", err, sizeof err) == ERR_NOT_OWNER);
    CHECK(checkpoint_store_migrate(jid, "lordz", err, sizeof err) == ERR_NONE);
    CHECK(strstr(err, "Migrating Job") && strstr(err, "Worker 1001") && strstr(err, "checkpoint #2"));
    CHECK(s12_migrated_job == jid && s12_migrated_wid == 1001);

    /* Still RUNNING on 1001 until the worker confirms (SIGTERM -> last checkpoint -> stop) */
    CHECK(job_table_get_status(jid, &status) == ERR_NONE);
    CHECK(status.state == JOB_RUNNING && status.assigned_worker_id == 1001);
    CHECK(checkpoint_store_migrate(jid, "lordz", err, sizeof err) == ERR_BAD_REQUEST);  /* already migrating */
    CHECK(job_table_is_running_on(jid, 1001) && !job_table_is_running_on(jid, 1002));

    /* Worker writes a final checkpoint on SIGTERM, then reports STOP_MIGRATED */
    CHECK(checkpoint_store_put(jid, 3, "step3-final", 11) == 0);
    job_table_on_stopped(jid, STOP_MIGRATED, "Stopped for migration", 1001);
    CHECK(job_table_get_status(jid, &status) == ERR_NONE);
    CHECK(status.state == JOB_QUEUED && status.attempts == 0 && status.assigned_worker_id == 0);
    CHECK(!job_table_is_running_on(jid, 1001));

    /* Next pass: excludes 1001 and dispatches to 1002 with the final checkpoint (#3) */
    atomic_store(&s4_dispatch_count, 0);
    s12_last_cp_seq = 0; s12_last_cp_len = 0;
    sched_policy_tick();
    CHECK(atomic_load(&s4_dispatch_count) == 1 && s4_dispatched_workers[0] == 1002);
    CHECK(s12_last_cp_seq == 3 && s12_last_cp_len == 11);
    CHECK(memcmp(s12_last_cp_data, "step3-final", 11) == 0);
    CHECK(job_table_is_running_on(jid, 1002));

    /* Fallback: migrate off 1002 when 1001 is DEAD -> falls back to 1002 */
    pthread_mutex_lock(&s4_mtx);
    s4_nw = 1;
    s4_workers[0] = make_worker(1002, WORKER_ALIVE, 4, 4096, 0);
    pthread_mutex_unlock(&s4_mtx);
    CHECK(checkpoint_store_migrate(jid, "lordz", err, sizeof err) == ERR_NONE);
    job_table_on_stopped(jid, STOP_MIGRATED, "Stopped for migration", 1002);
    atomic_store(&s4_dispatch_count, 0);
    sched_policy_tick();
    CHECK(atomic_load(&s4_dispatch_count) == 1 && s4_dispatched_workers[0] == 1002);

    /* Worker dies during the SIGTERM -> SIGKILL grace period (before STOP_MIGRATED):
     * the job was being migrated anyway, so the rescue must not use up an attempt. */
    CHECK(checkpoint_store_migrate(jid, "lordz", err, sizeof err) == ERR_NONE);
    job_table_rescue(1002);
    CHECK(job_table_get_status(jid, &status) == ERR_NONE);
    CHECK(status.state == JOB_QUEUED && status.attempts == 0);
    atomic_store(&s4_dispatch_count, 0);
    sched_policy_tick();
    CHECK(atomic_load(&s4_dispatch_count) == 1 && s4_dispatched_workers[0] == 1002);

    /* Terminal state drops checkpoint */
    job_table_on_finished(jid, 0, 0, "");
    ckpt_info_t info;
    CHECK(!checkpoint_store_get_info(jid, &info));

    checkpoint_store_shutdown();
    job_queue_shutdown();
    job_table_shutdown();
}

int main(void)
{
    test_job_table_basic();
    test_queue_capacity();
    test_queue_order_remove();
    test_step3_job_table_ops();
    test_step4_sched_policy();
    test_step5_load_balance();
    test_step6_ticker();
    test_step7_dependencies();
    test_step8_quota();
    test_step9_preempt();
    test_step10_cron();
    test_step11_cache_and_tiebreaker();
    test_step12_checkpoint_and_migrate();

    printf("\n%d passed, %d failed\n", g_pass, g_fail);
    return g_fail ? 1 : 0;
}
