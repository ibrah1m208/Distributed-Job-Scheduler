/* tests/test_heartbeat.c — test for scheduler/heartbeat.c
 *
 * Build (from project root):
 *   gcc -Wall -Wextra -std=gnu11 -pthread -Iinclude \
 *       tests/test_heartbeat.c src/common/log.c src/common/net.c -o test_heartbeat
 *   ./test_heartbeat
 *
 * - worker_table.c and heartbeat.c are #included (not linked), so the test can
 *   move a worker's last heartbeat into the past instead of waiting. Don't add
 *   them to the gcc line.
 * - worker_handler's three functions that heartbeat.c calls are replaced by
 *   STUBS that record the calls (and their order). Don't link worker_handler.c.
 */
#include "../src/scheduler/worker_table.c"
#include "../src/scheduler/heartbeat.c"

#include <unistd.h>

static int passed, failed;
#define CHECK(cond, name) do { if (cond) { passed++; printf("  PASS  %s\n", name); } \
                               else      { failed++; printf("  FAIL  %s\n", name); } } while (0)

/* ---------------- stubs for worker_handler.c ---------------- */
static pthread_mutex_t g_rec_mtx = PTHREAD_MUTEX_INITIALIZER;
static char g_rec[1024];            /* call log: "W1001:SUSPECTED;D1001:3 missed heartbeats;X1001;" */

static void rec(const char *fmt, ...)
{
    pthread_mutex_lock(&g_rec_mtx);
    size_t off = strlen(g_rec);
    va_list ap; va_start(ap, fmt);
    vsnprintf(g_rec + off, sizeof g_rec - off, fmt, ap);
    va_end(ap);
    pthread_mutex_unlock(&g_rec_mtx);
}
static void rec_reset(void) { pthread_mutex_lock(&g_rec_mtx); g_rec[0] = '\0'; pthread_mutex_unlock(&g_rec_mtx); }
static int  rec_has(const char *s)
{
    pthread_mutex_lock(&g_rec_mtx); int r = strstr(g_rec, s) != NULL; pthread_mutex_unlock(&g_rec_mtx); return r;
}
static int  rec_is(const char *s)
{
    pthread_mutex_lock(&g_rec_mtx); int r = strcmp(g_rec, s) == 0; pthread_mutex_unlock(&g_rec_mtx); return r;
}

void worker_handler_warn_users(uint32_t worker_id, const char *fmt, ...)
{
    char text[256];
    va_list ap; va_start(ap, fmt); vsnprintf(text, sizeof text, fmt, ap); va_end(ap);
    rec("W%u:%s;", (unsigned)worker_id, strstr(text, "SUSPECTED") ? "SUSPECTED" : text);
}
void worker_handler_on_dead(uint32_t worker_id, const char *why)  { rec("D%u:%s;", (unsigned)worker_id, why); }
void worker_handler_drop_connection(uint32_t worker_id)           { rec("X%u;", (unsigned)worker_id); }

/* ---------------- helpers ---------------- */
static void age_heartbeat(uint32_t id, double secs)
{
    pthread_mutex_lock(&g_lock);
    worker_slot_t *s = find_slot(id);
    if (s) {
        clock_gettime(CLOCK_MONOTONIC, &s->info.last_heartbeat);
        long whole = (long)secs, nsec = (long)((secs - (double)whole) * 1e9);
        s->info.last_heartbeat.tv_sec  -= whole;
        s->info.last_heartbeat.tv_nsec -= nsec;
        if (s->info.last_heartbeat.tv_nsec < 0) {
            s->info.last_heartbeat.tv_nsec += 1000000000L;
            s->info.last_heartbeat.tv_sec  -= 1;
        }
    }
    pthread_mutex_unlock(&g_lock);
}

static double now_sec(void)
{
    struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t);
    return (double)t.tv_sec + (double)t.tv_nsec / 1e9;
}

int main(void)
{
    printf("heartbeat test\n");
    worker_table_init();
    worker_info_t w;

    /* ---------------- tick: one worker, step by step ---------------- */
    uint32_t a = worker_table_add("10.0.0.1", -1, 4, 2048, 1);

    heartbeat_tick();
    CHECK(rec_is(""), "fresh worker: tick does nothing");

    age_heartbeat(a, 2.3);
    heartbeat_tick();
    CHECK(rec_is(""), "2.3 s silent: nothing (grace)");

    age_heartbeat(a, 2.7);
    heartbeat_tick();
    CHECK(rec_is("W1001:SUSPECTED;"), "2.7 s silent: SUSPECTED warning, once");
    heartbeat_tick();
    CHECK(rec_is("W1001:SUSPECTED;"), "next tick: no repeat");

    worker_table_on_heartbeat(a, 10, 0);          /* worker_handler would do this */
    worker_table_get(a, &w);
    CHECK(w.state == WORKER_ALIVE, "heartbeat arrives: back to ALIVE");

    rec_reset();
    age_heartbeat(a, 4.6);                        /* SUSPECTED ... */
    heartbeat_tick();
    age_heartbeat(a, 6.7);                        /* ... then DEAD */
    heartbeat_tick();
    CHECK(rec_is("W1001:SUSPECTED;D1001:3 missed heartbeats;X1001;"),
          "SUSPECTED -> DEAD: one warning, then on_dead('3 missed heartbeats'), then drop");
    heartbeat_tick();
    CHECK(rec_is("W1001:SUSPECTED;D1001:3 missed heartbeats;X1001;"), "DEAD handled only once");
    worker_table_get(a, &w);
    CHECK(w.state == WORKER_DEAD, "worker is DEAD in the table");

    /* ---------------- straight ALIVE -> DEAD ---------------- */
    rec_reset();
    uint32_t b = worker_table_add("10.0.0.2", -1, 4, 2048, 0);
    age_heartbeat(b, 8.0);                        /* scheduler 'paused': no SUSPECTED tick */
    heartbeat_tick();
    CHECK(rec_is("W1002:SUSPECTED;D1002:3 missed heartbeats;X1002;"),
          "ALIVE -> DEAD in one tick: SUSPECTED warning still comes first");

    /* ---------------- several workers in one tick ---------------- */
    rec_reset();
    uint32_t c = worker_table_add("10.0.0.3", -1, 1, 1, 0);
    uint32_t d = worker_table_add("10.0.0.4", -1, 1, 1, 0);
    uint32_t e = worker_table_add("10.0.0.5", -1, 1, 1, 0);
    age_heartbeat(c, 2.7); age_heartbeat(d, 2.7);          /* e stays healthy */
    heartbeat_tick();
    CHECK(rec_has("W1003:SUSPECTED;") && rec_has("W1004:SUSPECTED;") && !rec_has("1005"),
          "two silent workers reported, healthy one untouched");
    (void)e;

    /* ---------------- the thread ---------------- */
    heartbeat_monitor_stop();
    CHECK(1, "stop() before start() is safe");

    rec_reset();
    uint32_t f = worker_table_add("10.0.0.6", -1, 1, 1, 0);
    age_heartbeat(f, 2.7);
    CHECK(heartbeat_monitor_start() == 0, "monitor thread starts");
    int seen = 0;
    for (int i = 0; i < 30 && !seen; i++) { usleep(50000); seen = rec_has("W1006:SUSPECTED;"); }
    CHECK(seen, "thread notices the silent worker within ~0.5 s");

    double t0 = now_sec();
    heartbeat_monitor_stop();
    double took = now_sec() - t0;
    printf("        (stop took %.3f s)\n", took);
    CHECK(took < 0.2, "stop() wakes the thread at once (< 0.2 s)");

    CHECK(heartbeat_monitor_start() == 0, "restart after stop works");
    heartbeat_monitor_stop();
    heartbeat_monitor_stop();
    CHECK(1, "double stop is safe");

    printf("%d passed, %d failed\n", passed, failed);
    return failed ? 1 : 0;
}
