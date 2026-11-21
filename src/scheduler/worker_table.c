/*
 * worker_table.c — see worker_table.h
 */
#include "scheduler/worker_table.h"
#include "common/log.h"
#include "common/net.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Internal slot. `info` and `used_*` are only touched with g_lock held.
 * `fd` is written under BOTH g_lock and send_mtx, and read by senders under
 * send_mtx alone (see worker_table_send). */
typedef struct {
    bool            in_use;
    worker_info_t   info;            /* what snapshots copy                 */
    uint32_t        used_cores, used_ram_mb, used_gpus;
    int             fd;              /* -1 once disconnected                */
    pthread_mutex_t send_mtx;        /* serialises frames on fd             */
} worker_slot_t;

static pthread_mutex_t g_lock = PTHREAD_MUTEX_INITIALIZER;
static worker_slot_t   g_slots[MAX_WORKERS];
static uint32_t        g_next_id = WORKER_FIRST_ID;

/* ================================================================== */
/* Internal helpers (caller holds g_lock)                              */
/* ================================================================== */

/* Find the slot for id, or NULL. */
static worker_slot_t *find_slot(uint32_t id)
{
    /* TODO: linear scan of g_slots for in_use && info.id == id (64 entries: fine). */
    (void)id;
    return NULL;
}

/* Recompute free_* = total_* - used_* (call after any change to used_*). */
static void refresh_free(worker_slot_t *s)
{
    /* TODO: s->info.free_cores = s->info.total_cores - s->used_cores; same for ram, gpus.
     *       (used_* never exceeds total_*: reserve checks it.) */
    (void)s;
}

static double seconds_since(const struct timespec *t, const struct timespec *now)
{
    /* TODO: (now->tv_sec - t->tv_sec) + (now->tv_nsec - t->tv_nsec) / 1e9 */
    (void)t; (void)now;
    return 0.0;
}

/* Lock a worker's send mutex and return its slot, with g_lock already
 * released again. NULL if unknown. Lock order g_lock -> send_mtx, same as
 * worker_table_disconnect(), so they cannot deadlock. */
static worker_slot_t *lock_sender(uint32_t id)
{
    /* TODO:
     *  1. pthread_mutex_lock(&g_lock); s = find_slot(id);
     *  2. if (s) pthread_mutex_lock(&s->send_mtx);
     *  3. pthread_mutex_unlock(&g_lock);   // rule 3: no I/O under the table lock
     *  4. return s;
     *  Safe without g_lock because a slot is only REUSED once its fd == -1,
     *  and the caller re-checks s->fd >= 0 under send_mtx.
     */
    (void)id;
    return NULL;
}

/* ================================================================== */
/* Lifecycle                                                           */
/* ================================================================== */

int worker_table_init(void)
{
    /* TODO:
     *  1. memset(g_slots, 0, sizeof g_slots); g_next_id = WORKER_FIRST_ID.
     *  2. For each slot: fd = -1; pthread_mutex_init(&send_mtx, NULL).
     *     (All send mutexes are initialised ONCE here, never on add, so a
     *      mutex is never re-initialised while another thread holds it.)
     *  3. return 0.
     */
    return 0;
}

void worker_table_shutdown(void)
{
    /* TODO: destroy the send mutexes. Only call after every handler thread is gone. */
}

/* ================================================================== */
/* Registration / connection                                           */
/* ================================================================== */

uint32_t worker_table_add(const char *ip, int fd,
                          uint32_t cores, uint32_t ram_mb, uint32_t gpus)
{
    /* TODO:
     *  1. lock.
     *  2. Pick a slot: first !in_use. If none, reuse a DEAD slot with fd == -1
     *     (lowest id = oldest). None -> unlock, return 0.
     *     (DEAD workers stay visible in `nodes` until their slot is reused.)
     *  3. Fill it (take send_mtx around the fd write, same as disconnect):
     *       in_use = true; fd = fd;
     *       info = (worker_info_t){0}; info.id = g_next_id++; copy ip (bounded);
     *       info.state = WORKER_ALIVE; info.draining = false;
     *       info.total_* = cores/ram_mb/gpus; used_* = 0; refresh_free(s);
     *       clock_gettime(CLOCK_MONOTONIC, &info.last_heartbeat);
     *  4. id = info.id; unlock; return id.
     *  Logging "Worker 1001 connected. Cores: 4, RAM: 2048MB, GPU: 1" (PDF 2B)
     *  is worker_handler's job, after this returns.
     */
    (void)ip; (void)fd; (void)cores; (void)ram_mb; (void)gpus;
    (void)find_slot; (void)refresh_free; (void)seconds_since; (void)lock_sender;
    (void)g_lock; (void)g_slots; (void)g_next_id;
    return 0;
}

int worker_table_disconnect(uint32_t id)
{
    /* TODO:
     *  1. lock; s = find_slot(id); none -> unlock, return -1.
     *  2. old = s->info.state; s->info.state = WORKER_DEAD;
     *  3. Detach the fd under the send lock, so nobody is mid-frame on it and
     *     nobody sends to it afterwards (the OS may hand the same number to a
     *     new socket once worker_handler closes it):
     *        pthread_mutex_lock(&s->send_mtx); s->fd = -1; pthread_mutex_unlock(&s->send_mtx);
     *     (g_lock -> send_mtx: same order as lock_sender.)
     *  4. unlock; return old.
     *  Caller (worker_handler), if old != WORKER_DEAD:
     *     log "Worker N -> DEAD (connection lost)", warn clients,
     *     job_table_rescue(id), sched_policy_kick(). Then close(fd).
     */
    (void)id;
    return -1;
}

/* ================================================================== */
/* Heartbeats                                                          */
/* ================================================================== */

int worker_table_on_heartbeat(uint32_t id, uint32_t cpu_load_pct, uint32_t running_jobs)
{
    /* TODO:
     *  1. lock; s = find_slot(id); none -> unlock, return -1.
     *  2. old = s->info.state.
     *  3. old == WORKER_DEAD -> unlock, return old (ignore it: its jobs were
     *     already rescued; per PDF 2B a lost worker re-registers with a new id).
     *  4. last_heartbeat = now; missed_heartbeats = 0;
     *     cpu_load_pct = min(cpu_load_pct, 100);
     *     running_jobs from the worker is informational only: the reserve /
     *     release count stays authoritative (optionally log a mismatch).
     *     old == WORKER_SUSPECTED -> state = WORKER_ALIVE.
     *  5. unlock; return old.
     *  Caller: if old was SUSPECTED, log "Worker N -> ALIVE"; then sched_policy_kick().
     */
    (void)id; (void)cpu_load_pct; (void)running_jobs;
    return -1;
}

size_t worker_table_check_heartbeats(worker_transition_t *out, size_t max)
{
    /* TODO:
     *  1. clock_gettime(CLOCK_MONOTONIC, &now); n = 0; lock.
     *  2. For each in_use slot with state != WORKER_DEAD:
     *       missed = (uint32_t)(seconds_since(&last_heartbeat, &now) / HEARTBEAT_INTERVAL_SEC);
     *       info.missed_heartbeats = missed;
     *       new = state;
     *       if      (missed >= HEARTBEAT_DEAD_MISSES)    new = WORKER_DEAD;
     *       else if (missed >= HEARTBEAT_SUSPECT_MISSES) new = WORKER_SUSPECTED;
     *       if (new != state) {
     *           if (n == max) continue;          // caught on the next tick
     *           out[n++] = (worker_transition_t){ id, state, new, missed };
     *           state = new;
     *       }
     *     Recording only real changes makes each SUSPECTED / DEAD log line and
     *     [Event] happen exactly once.
     *  3. unlock; return n.
     *  Don't touch the fd here: the worker_handler thread is still blocked in
     *  recv on it. heartbeat.c decides whether to shutdown() it (e.g. through
     *  worker_table_send_seq) so the handler thread wakes up and exits.
     */
    (void)out; (void)max;
    return 0;
}

int worker_table_set_draining(uint32_t id)
{
    /* TODO: lock; find; draining = true; unlock. Return 0 / -1. */
    (void)id;
    return -1;
}

/* ================================================================== */
/* Hooks for Member 3                                                  */
/* ================================================================== */

size_t worker_table_snapshot_views(worker_view_t *out, size_t max)
{
    /* TODO:
     *  1. lock; n = 0.
     *  2. For each in_use slot with state != WORKER_DEAD, while n < max:
     *       worker_view_t *v = &out[n++];
     *       v->id = info.id;
     *       v->state = info.draining ? WORKER_DRAINING : info.state;
     *       v->total_cores = info.total_cores; v->free_cores = info.free_cores;
     *       (same for ram, gpus); v->cpu_load_pct; v->running_jobs.
     *  3. unlock; return n.
     *  Only copies: Member 3 decides on the copy, then calls reserve, which
     *  re-checks under the lock.
     */
    (void)out; (void)max;
    return 0;
}

int worker_table_reserve(uint32_t id, uint32_t cores, uint32_t ram_mb, uint32_t gpus)
{
    /* TODO:
     *  1. lock; s = find_slot(id).
     *  2. Fail (unlock, return -1) unless:
     *       s && s->info.state == WORKER_ALIVE && !s->info.draining &&
     *       s->info.free_cores >= cores && s->info.free_ram_mb >= ram_mb &&
     *       s->info.free_gpus >= gpus
     *     (PDF 4B step 2: only ALIVE workers with enough free resources.)
     *  3. used_* += ...; info.running_jobs++; refresh_free(s).
     *  4. unlock; return 0.
     */
    (void)id; (void)cores; (void)ram_mb; (void)gpus;
    return -1;
}

void worker_table_release(uint32_t id, uint32_t cores, uint32_t ram_mb, uint32_t gpus)
{
    /* TODO:
     *  1. lock; s = find_slot(id); none -> unlock, return.
     *  2. Subtract with a floor at 0 (a double release must not wrap around):
     *       used_cores = used_cores > cores ? used_cores - cores : 0;   (ram, gpus too)
     *       if (info.running_jobs) info.running_jobs--;
     *     refresh_free(s).
     *  3. unlock.
     */
    (void)id; (void)cores; (void)ram_mb; (void)gpus;
}

/* ================================================================== */
/* Queries                                                             */
/* ================================================================== */

int worker_table_get(uint32_t id, worker_info_t *out)
{
    /* TODO: lock; find; *out = s->info (struct copy); unlock. 0 / -1. */
    (void)id; (void)out;
    return -1;
}

static int cmp_info_id(const void *a, const void *b)
{
    /* TODO: compare ((const worker_info_t *)a)->id with b's; return -1 / 0 / 1
     *       (don't return a - b: uint32_t subtraction can overflow int). */
    (void)a; (void)b;
    return 0;
}

size_t worker_table_snapshot(worker_info_t *out, size_t max)
{
    /* TODO:
     *  1. lock; copy info of every in_use slot (including DEAD) into out,
     *     up to max; unlock.
     *  2. qsort(out, n, sizeof *out, cmp_info_id) — outside the lock.
     *  3. return n.
     */
    (void)out; (void)max; (void)cmp_info_id;
    return 0;
}

size_t worker_table_format_nodes(char *buf, size_t len)
{
    /* TODO:
     *  1. worker_info_t w[MAX_WORKERS]; n = worker_table_snapshot(w, MAX_WORKERS);
     *     (snapshot first: no formatting under the lock)
     *  2. Append with snprintf, tracking the offset; stop before overflowing:
     *       "--- Cluster Status ---\n"
     *       "ID     Status     Cores (Free/Total)   RAM (Free/Total)   GPU (Free/Total)   Jobs\n"
     *     one row per worker, e.g.
     *       "%-6u %-10s %4u / %-4u          %6u / %-6u      %3u / %-3u          %u\n"
     *       status = (draining && state != WORKER_DEAD) ? "DRAINING" : worker_state_str(state)
     *     n == 0 -> "(no workers connected)\n"
     *       "----------------------\n"
     *     (PDF: the layout is an illustration; the same information is what matters.)
     *  3. return bytes written.
     */
    (void)buf; (void)len;
    return 0;
}

/* ================================================================== */
/* Sending                                                             */
/* ================================================================== */

int worker_table_send(uint32_t id, uint16_t type, const void *payload, uint32_t len)
{
    /* TODO:
     *  1. s = lock_sender(id); if (!s) return -1;
     *  2. rc = (s->fd >= 0) ? net_send_msg(s->fd, type, payload, len) : -1;
     *  3. pthread_mutex_unlock(&s->send_mtx); return rc;
     */
    (void)id; (void)type; (void)payload; (void)len;
    return -1;
}

int worker_table_send_seq(uint32_t id, int (*fn)(int fd, void *arg), void *arg)
{
    /* TODO: same as worker_table_send, but call rc = fn(s->fd, arg) instead of
     *       one net_send_msg. fn must not call any worker_table_* function
     *       (the send lock is held and not recursive). */
    (void)id; (void)fn; (void)arg;
    return -1;
}
