/*
 * tests/test_scheduler_core.c - Standalone checks for Member 3's core. No sockets, no workers.
 * Build + run:  make test
 */
#include <assert.h>
#include <stdio.h>
#include <string.h>

#include "common/proto.h"
#include "scheduler/job_queue.h"
#include "scheduler/job_table.h"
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

    /* 5. on_stopped (STOP_PREEMPTED): requeues WITHOUT consuming an attempt */
    uint32_t id4 = 0;
    assert(job_table_submit(&sp, "lordz", &id4, &st, err, sizeof err) == ERR_NONE);
    force_job_running(id4, 1005);
    job_table_on_stopped(id4, STOP_PREEMPTED, "preempted");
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

    job_table_shutdown();
    job_queue_shutdown();
    printf("[PASS] test_step3_job_table_ops\n");
}

/* TODO Step 4: FIFO head-of-line blocking, PRIORITY aging (needs a mock sched_hooks_t)
 * TODO Step 8: quota boundary (exactly 50% is NOT over)                                  */

int main(void)
{
    test_job_table_basic();
    test_queue_capacity();
    test_queue_order_remove();
    test_step3_job_table_ops();

    printf("\n%d passed, %d failed\n", g_pass, g_fail);
    return g_fail ? 1 : 0;
}
