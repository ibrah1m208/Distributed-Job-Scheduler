/* tests/test_worker_table.c — unit test for scheduler/worker_table.c
 *
 * Build (from project root):
 *   gcc -Wall -Wextra -std=gnu11 -pthread -Iinclude \
 *       tests/test_worker_table.c src/common/log.c src/common/net.c -o test_worker_table
 *   ./test_worker_table
 *
 * The .c file is #included (not linked) so the test can move a worker's
 * last_heartbeat into the past instead of sleeping for seconds.
 */
#include "../src/scheduler/worker_table.c"

#include <sys/socket.h>
#include <unistd.h>

static int passed, failed;
#define CHECK(cond, name) do { if (cond) { passed++; printf("  PASS  %s\n", name); } \
                               else      { failed++; printf("  FAIL  %s\n", name); } } while (0)

/* Pretend the worker's last heartbeat was `secs` seconds ago. */
static void age_heartbeat(uint32_t id, double secs)
{
    pthread_mutex_lock(&g_lock);
    worker_slot_t *s = find_slot(id);
    if (s) {
        clock_gettime(CLOCK_MONOTONIC, &s->info.last_heartbeat);
        long whole = (long)secs;
        long nsec  = (long)((secs - (double)whole) * 1e9);
        s->info.last_heartbeat.tv_sec -= whole;
        s->info.last_heartbeat.tv_nsec -= nsec;
        if (s->info.last_heartbeat.tv_nsec < 0) {
            s->info.last_heartbeat.tv_nsec += 1000000000L;
            s->info.last_heartbeat.tv_sec  -= 1;
        }
    }
    pthread_mutex_unlock(&g_lock);
}

static worker_state_t state_of(uint32_t id)
{
    worker_info_t w;
    return worker_table_get(id, &w) == 0 ? w.state : (worker_state_t)-1;
}

static int send_two(int fd, void *arg)
{
    (void)arg;
    if (net_send_msg(fd, 30, "a", 1) < 0) return -1;
    return net_send_msg(fd, 31, "bc", 2);
}

int main(void)
{
    printf("worker_table test\n");
    worker_transition_t tr[8];
    size_t n;

    CHECK(worker_table_init() == 0, "init");

    /* ---- add / ids ---- */
    uint32_t a = worker_table_add("10.0.0.1", -1, 4, 2048, 1);
    uint32_t b = worker_table_add("10.0.0.2", -1, 8, 8192, 0);
    CHECK(a == 1001 && b == 1002, "ids start at 1001 and increase");

    worker_info_t w;
    CHECK(worker_table_get(a, &w) == 0 && w.state == WORKER_ALIVE &&
          w.free_cores == 4 && w.free_ram_mb == 2048 && w.free_gpus == 1 &&
          strcmp(w.ip, "10.0.0.1") == 0, "new worker ALIVE with full free resources");
    CHECK(worker_table_get(9999, &w) == -1, "get unknown id -> -1");

    /* ---- reserve / release ---- */
    CHECK(worker_table_reserve(a, 2, 1024, 1) == 0, "reserve 2c/1024MB/1gpu");
    CHECK(worker_table_reserve(a, 2, 1024, 0) == 0, "reserve the rest (2c/1024MB)");
    CHECK(worker_table_reserve(a, 1, 1, 0) == -1, "reserve beyond capacity fails");
    CHECK(worker_table_reserve(a, 0, 0, 1) == -1, "reserve GPU when none free fails");
    worker_table_get(a, &w);
    CHECK(w.free_cores == 0 && w.free_ram_mb == 0 && w.running_jobs == 2, "free = 0, 2 jobs");

    worker_table_release(a, 2, 1024, 1);
    worker_table_get(a, &w);
    CHECK(w.free_cores == 2 && w.free_gpus == 1 && w.running_jobs == 1, "release gives it back");
    worker_table_release(a, 2, 1024, 0);
    worker_table_release(a, 2, 1024, 0);            /* double release */
    worker_table_get(a, &w);
    CHECK(w.free_cores == 4 && w.free_ram_mb == 2048 && w.running_jobs == 0,
          "double release never goes below 0");
    worker_table_release(9999, 1, 1, 1);            /* unknown id: no crash */
    CHECK(1, "release unknown id is a no-op");

    /* ---- heartbeat timing (grace 0.5 s, interval 2 s) ---- */
    age_heartbeat(a, 2.3);
    n = worker_table_check_heartbeats(tr, 8);
    CHECK(n == 0 && state_of(a) == WORKER_ALIVE, "2.3 s silence: still ALIVE (grace)");

    age_heartbeat(a, 2.7);
    n = worker_table_check_heartbeats(tr, 8);
    CHECK(n == 1 && tr[0].id == a && tr[0].old_state == WORKER_ALIVE &&
          tr[0].new_state == WORKER_SUSPECTED, "2.7 s: ALIVE -> SUSPECTED reported");
    n = worker_table_check_heartbeats(tr, 8);
    CHECK(n == 0, "SUSPECTED reported only once");

    CHECK(worker_table_reserve(a, 1, 1, 0) == -1, "SUSPECTED worker gets no new job");
    worker_view_t v[8];
    size_t nv = worker_table_snapshot_views(v, 8);
    CHECK(nv == 2 && v[0].state == WORKER_SUSPECTED, "snapshot_views shows SUSPECTED");

    CHECK(worker_table_on_heartbeat(a, 150, 0) == WORKER_SUSPECTED &&
          state_of(a) == WORKER_ALIVE, "heartbeat: SUSPECTED -> ALIVE");
    worker_table_get(a, &w);
    CHECK(w.cpu_load_pct == 100 && w.missed_heartbeats == 0, "cpu load clamped to 100");

    age_heartbeat(a, 6.7);
    n = worker_table_check_heartbeats(tr, 8);
    CHECK(n == 1 && tr[0].old_state == WORKER_ALIVE && tr[0].new_state == WORKER_DEAD,
          "6.7 s silence: straight to DEAD");
    n = worker_table_check_heartbeats(tr, 8);
    CHECK(n == 0, "DEAD reported only once");
    CHECK(worker_table_on_heartbeat(a, 10, 0) == WORKER_DEAD && state_of(a) == WORKER_DEAD,
          "heartbeat after DEAD: stays DEAD, returns WORKER_DEAD");
    nv = worker_table_snapshot_views(v, 8);
    CHECK(nv == 1 && v[0].id == b, "snapshot_views excludes DEAD");

    /* ---- draining ---- */
    CHECK(worker_table_set_draining(b) == 0, "set_draining");
    nv = worker_table_snapshot_views(v, 8);
    CHECK(nv == 1 && v[0].state == WORKER_DRAINING, "draining reported as WORKER_DRAINING");
    CHECK(worker_table_reserve(b, 1, 1, 0) == -1, "draining worker gets no new job");
    CHECK(worker_table_set_draining(9999) == -1, "set_draining unknown id -> -1");

    /* ---- disconnect ---- */
    CHECK(worker_table_disconnect(b) == WORKER_ALIVE && state_of(b) == WORKER_DEAD,
          "disconnect returns previous state, now DEAD");
    CHECK(worker_table_disconnect(b) == WORKER_DEAD, "second disconnect returns DEAD");
    CHECK(worker_table_disconnect(9999) == -1, "disconnect unknown id -> -1");

    /* ---- nodes ---- */
    char buf[4096];
    size_t len = worker_table_format_nodes(buf, sizeof buf);
    printf("%s", buf);
    CHECK(len > 0 && strstr(buf, "1001") && strstr(buf, "1002") && strstr(buf, "DEAD"),
          "format_nodes lists both workers incl. DEAD");
    char tiny[40];
    len = worker_table_format_nodes(tiny, sizeof tiny);
    CHECK(len == sizeof tiny - 1 && tiny[sizeof tiny - 1] == '\0', "format_nodes truncates safely");

    /* ---- sending over a real socket ---- */
    int sv[2];
    socketpair(AF_UNIX, SOCK_STREAM, 0, sv);
    uint32_t c = worker_table_add("127.0.0.1", sv[0], 2, 512, 0);
    CHECK(worker_table_send(c, 30, "hi", 2) == 0, "send to connected worker");
    msg_header_t h; char rb[16];
    CHECK(net_recv_msg(sv[1], &h, rb, sizeof rb) == 1 && h.type == 30 && h.len == 2 &&
          memcmp(rb, "hi", 2) == 0, "frame arrives intact");
    CHECK(worker_table_send_seq(c, send_two, NULL) == 0 &&
          net_recv_msg(sv[1], &h, rb, sizeof rb) == 1 && h.type == 30 &&
          net_recv_msg(sv[1], &h, rb, sizeof rb) == 1 && h.type == 31, "send_seq: 2 frames in order");
    worker_table_disconnect(c);
    CHECK(worker_table_send(c, 30, "x", 1) == -1, "send after disconnect -> -1");
    CHECK(worker_table_send(9999, 30, "x", 1) == -1, "send to unknown id -> -1");
    close(sv[0]); close(sv[1]);

    /* ---- full table + slot reuse ---- */
    uint32_t last = 0;
    for (int i = 0; i < MAX_WORKERS; i++) {
        uint32_t id = worker_table_add("10.1.1.1", -1, 1, 1, 0);
        if (id) last = id;
    }
    /* 3 slots used (a, b, c) are DEAD with fd -1, so 61 fresh + 3 reused = 64 adds succeed */
    CHECK(last != 0, "DEAD slots get reused when the table is full");
    CHECK(worker_table_add("10.1.1.1", -1, 1, 1, 0) == 0, "table full -> add returns 0");
    CHECK(state_of(a) == (worker_state_t)-1, "oldest DEAD worker was evicted");

    worker_table_shutdown();
    printf("%d passed, %d failed\n", passed, failed);
    return failed ? 1 : 0;
}
