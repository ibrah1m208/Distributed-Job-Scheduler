/*
 * tests/test_scheduler_core.c - Standalone checks for Member 3's core. No sockets, no workers.
 * Build + run:  make test
 *
 * New tests are added step by step. Until a step is implemented its test FAILS ("red"): that's expected.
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

/* Step 2: queue holds 1024; push #1025 is refused; push_force still works. */
static void test_queue_capacity(void)
{
    static job_t jobs[JOB_QUEUE_CAPACITY + 2];
    int all_ok = 1;

    printf("test_queue_capacity\n");
    job_queue_init();
    for (int i = 0; i < JOB_QUEUE_CAPACITY; i++) {
        memset(&jobs[i], 0, sizeof jobs[i]);
        jobs[i].id = (uint32_t)i + 1;
        if (job_queue_push(&jobs[i]) != ERR_NONE) all_ok = 0;
    }
    CHECK(all_ok);
    CHECK(job_queue_push(&jobs[JOB_QUEUE_CAPACITY]) == ERR_QUEUE_FULL);
    CHECK(job_queue_push_force(&jobs[JOB_QUEUE_CAPACITY + 1]) == ERR_NONE);
    CHECK(job_queue_count() == (size_t)JOB_QUEUE_CAPACITY + 1);
    job_queue_shutdown();
}

/* TODO Step 3: rescue (RUNNING -> LOST -> QUEUED x3 -> FAILED_PERMANENT)
 * TODO Step 4: FIFO head-of-line blocking, PRIORITY aging (needs a mock sched_hooks_t)
 * TODO Step 8: quota boundary (exactly 50% is NOT over)                                  */

int main(void)
{
    test_queue_capacity();

    printf("\n%d passed, %d failed\n", g_pass, g_fail);
    return g_fail ? 1 : 0;
}
