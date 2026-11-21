/*
 * tests/test_scheduler_core.c - Standalone checks for Member 3's core. No sockets, no workers.
 * Build + run:  make test
 */
#include <stdio.h>
#include <string.h>

#include "common/proto.h"
#include "scheduler/job_queue.h"
#include "scheduler/job_table.h"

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

/* TODO Step 3: rescue (RUNNING -> LOST -> QUEUED x3 -> FAILED_PERMANENT)
 * TODO Step 4: FIFO head-of-line blocking, PRIORITY aging (needs a mock sched_hooks_t)
 * TODO Step 8: quota boundary (exactly 50% is NOT over)                                  */

int main(void)
{
    test_job_table_basic();
    test_queue_capacity();
    test_queue_order_remove();

    printf("\n%d passed, %d failed\n", g_pass, g_fail);
    return g_fail ? 1 : 0;
}
