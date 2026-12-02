/*
 * worker_table.c — see worker_table.h
 */
#include "scheduler/worker_table.h"
#include "common/log.h"
#include "common/net.h"

#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>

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

/* Slack before a heartbeat counts as missed. Delivery is never exactly every
 * HEARTBEAT_INTERVAL_SEC; without this, a heartbeat a few ms late flips a healthy
 * worker to SUSPECTED and straight back. With 0.5 s of slack:
 *   SUSPECTED after ~2.5 s of silence, DEAD after ~6.5 s (PDF: "~6 s"). */
#define HEARTBEAT_GRACE_SEC  0.5

static pthread_mutex_t g_lock = PTHREAD_MUTEX_INITIALIZER;
static worker_slot_t   g_slots[MAX_WORKERS];
static uint32_t        g_next_id = WORKER_FIRST_ID;

/* ================================================================== */
/* Internal helpers (caller holds g_lock)                              */
/* ================================================================== */

/* Find the slot for id, or NULL. */
static worker_slot_t *find_slot(uint32_t id)
{
    /* Linear scan: 64 entries, cheap. */
    for (size_t i = 0; i < MAX_WORKERS; i++) {
        if (g_slots[i].in_use && g_slots[i].info.id == id)
            return &g_slots[i];
    }
    return NULL;
}

/* Recompute free_* = total_* - used_* (call after any change to used_*).
 * used_* never exceeds total_*: reserve checks it. */
static void refresh_free(worker_slot_t *s)
{
    s->info.free_cores  = s->info.total_cores  - s->used_cores;
    s->info.free_ram_mb = s->info.total_ram_mb - s->used_ram_mb;
    s->info.free_gpus   = s->info.total_gpus   - s->used_gpus;
}

static double seconds_since(const struct timespec *t, const struct timespec *now)
{
    return (double)(now->tv_sec - t->tv_sec) + (double)(now->tv_nsec - t->tv_nsec) / 1e9;
}

/* Lock a worker's send mutex and return its slot, with g_lock already
 * released again. NULL if unknown. Lock order g_lock -> send_mtx, same as
 * worker_table_disconnect(), so they cannot deadlock.
 * Safe without g_lock afterwards because a slot is only REUSED once its
 * fd == -1, and the caller re-checks s->fd >= 0 under send_mtx. */
static worker_slot_t *lock_sender(uint32_t id)
{
    pthread_mutex_lock(&g_lock);
    worker_slot_t *s = find_slot(id);
    if (s)
        pthread_mutex_lock(&s->send_mtx);
    pthread_mutex_unlock(&g_lock);           /* rule 3: no I/O under the table lock */
    return s;
}

/* ================================================================== */
/* Lifecycle                                                           */
/* ================================================================== */

int worker_table_init(void)
{
    memset(g_slots, 0, sizeof g_slots);
    g_next_id = WORKER_FIRST_ID;

    /* All send mutexes are initialised ONCE here, never on add, so a mutex
     * is never re-initialised while another thread holds it. */
    for (size_t i = 0; i < MAX_WORKERS; i++) {
        g_slots[i].fd = -1;
        if (pthread_mutex_init(&g_slots[i].send_mtx, NULL) != 0) {
            log_line(NULL, "ERROR: worker table: cannot init send mutex");
            return -1;
        }
    }
    return 0;
}

void worker_table_shutdown(void)
{
    /* Only call after every handler thread is gone. */
    for (size_t i = 0; i < MAX_WORKERS; i++)
        pthread_mutex_destroy(&g_slots[i].send_mtx);
}

/* ================================================================== */
/* Registration / connection                                           */
/* ================================================================== */

uint32_t worker_table_add(const char *ip, int fd,
                          uint32_t cores, uint32_t ram_mb, uint32_t gpus)
{
    pthread_mutex_lock(&g_lock);

    /* Pick a slot: first free one; otherwise reuse the oldest (lowest id)
     * DEAD slot whose fd is already detached. DEAD workers stay visible in
     * `nodes` until their slot is reused. */
    worker_slot_t *s = NULL;
    for (size_t i = 0; i < MAX_WORKERS && !s; i++) {
        if (!g_slots[i].in_use)
            s = &g_slots[i];
    }
    if (!s) {
        for (size_t i = 0; i < MAX_WORKERS; i++) {
            worker_slot_t *c = &g_slots[i];
            if (c->info.state == WORKER_DEAD && c->fd == -1 &&
                (!s || c->info.id < s->info.id))
                s = c;
        }
    }
    if (!s) {
        pthread_mutex_unlock(&g_lock);
        return 0;                                /* table full */
    }

    /* fd is written under the send lock too, same as disconnect. */
    pthread_mutex_lock(&s->send_mtx);
    s->fd = fd;
    pthread_mutex_unlock(&s->send_mtx);

    s->in_use = true;
    memset(&s->info, 0, sizeof s->info);
    s->info.id = g_next_id++;
    snprintf(s->info.ip, sizeof s->info.ip, "%s", ip ? ip : "?");
    s->info.state    = WORKER_ALIVE;
    s->info.draining = false;

    s->info.total_cores  = cores;
    s->info.total_ram_mb = ram_mb;
    s->info.total_gpus   = gpus;
    s->used_cores = s->used_ram_mb = s->used_gpus = 0;
    refresh_free(s);

    clock_gettime(CLOCK_MONOTONIC, &s->info.last_heartbeat);

    uint32_t id = s->info.id;
    pthread_mutex_unlock(&g_lock);

    /* Logging "Worker 1001 connected. ..." is worker_handler's job. */
    return id;
}

int worker_table_disconnect(uint32_t id)
{
    pthread_mutex_lock(&g_lock);
    worker_slot_t *s = find_slot(id);
    if (!s) {
        pthread_mutex_unlock(&g_lock);
        return -1;
    }

    int old = (int)s->info.state;
    s->info.state = WORKER_DEAD;

    /* Detach the fd under the send lock: nobody is mid-frame on it, and nobody
     * sends to it afterwards (the OS may reuse the number once it's closed).
     * g_lock -> send_mtx: same order as lock_sender. */
    pthread_mutex_lock(&s->send_mtx);
    s->fd = -1;
    pthread_mutex_unlock(&s->send_mtx);

    pthread_mutex_unlock(&g_lock);

    /* Caller, if old != WORKER_DEAD: log, warn clients, job_table_rescue(id),
     * sched_policy_kick(). Then close(fd). */
    return old;
}

/* ================================================================== */
/* Heartbeats                                                          */
/* ================================================================== */

int worker_table_on_heartbeat(uint32_t id, uint32_t cpu_load_pct, uint32_t running_jobs)
{
    /* The worker's running_jobs is informational only: the reserve / release
     * count stays authoritative. */
    (void)running_jobs;

    pthread_mutex_lock(&g_lock);
    worker_slot_t *s = find_slot(id);
    if (!s) {
        pthread_mutex_unlock(&g_lock);
        return -1;
    }

    int old = (int)s->info.state;
    if (old == WORKER_DEAD) {
        /* Its jobs were already rescued, so this worker is never used again.
         * Caller (worker_handler) must drop the connection: worker_table_disconnect()
         * + close(fd). The worker then reconnects and registers with a NEW id (PDF 2B). */
        pthread_mutex_unlock(&g_lock);
        return old;
    }

    clock_gettime(CLOCK_MONOTONIC, &s->info.last_heartbeat);
    s->info.missed_heartbeats = 0;
    s->info.cpu_load_pct = cpu_load_pct > 100 ? 100 : cpu_load_pct;
    if (old == WORKER_SUSPECTED)
        s->info.state = WORKER_ALIVE;

    pthread_mutex_unlock(&g_lock);

    /* Caller: if old was SUSPECTED, log "Worker N -> ALIVE"; then sched_policy_kick().
     *         (old == WORKER_DEAD was handled above: drop the connection.) */
    return old;
}

size_t worker_table_check_heartbeats(worker_transition_t *out, size_t max)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    size_t n = 0;

    pthread_mutex_lock(&g_lock);
    for (size_t i = 0; i < MAX_WORKERS; i++) {
        worker_slot_t *s = &g_slots[i];
        if (!s->in_use || s->info.state == WORKER_DEAD)
            continue;

        /* Whole intervals of silence, after the grace period. */
        double late = seconds_since(&s->info.last_heartbeat, &now) - HEARTBEAT_GRACE_SEC;
        uint32_t missed = late > 0 ? (uint32_t)(late / HEARTBEAT_INTERVAL_SEC) : 0;
        s->info.missed_heartbeats = missed;

        worker_state_t new_state = s->info.state;
        if (missed >= HEARTBEAT_DEAD_MISSES)
            new_state = WORKER_DEAD;
        else if (missed >= HEARTBEAT_SUSPECT_MISSES)
            new_state = WORKER_SUSPECTED;

        /* Record only real changes, so each SUSPECTED / DEAD log line and
         * [Event] happens exactly once. */
        if (new_state != s->info.state) {
            if (n == max)
                continue;                        /* caught on the next tick */
            out[n].id        = s->info.id;
            out[n].old_state = s->info.state;
            out[n].new_state = new_state;
            out[n].missed    = missed;
            n++;
            s->info.state = new_state;
        }
    }
    pthread_mutex_unlock(&g_lock);

    /* The fd is left alone: the worker_handler thread is still blocked in recv
     * on it. heartbeat.c decides whether to shutdown() it. */
    return n;
}

int worker_table_set_draining(uint32_t id)
{
    pthread_mutex_lock(&g_lock);
    worker_slot_t *s = find_slot(id);
    if (s)
        s->info.draining = true;
    pthread_mutex_unlock(&g_lock);
    return s ? 0 : -1;
}

/* ================================================================== */
/* Hooks for Member 3                                                  */
/* ================================================================== */

size_t worker_table_snapshot_views(worker_view_t *out, size_t max)
{
    size_t n = 0;

    pthread_mutex_lock(&g_lock);
    for (size_t i = 0; i < MAX_WORKERS && n < max; i++) {
        const worker_slot_t *s = &g_slots[i];
        if (!s->in_use || s->info.state == WORKER_DEAD)
            continue;

        worker_view_t *v = &out[n++];
        v->id    = s->info.id;
        /* worker_view_t has no draining flag: report it as the state. */
        v->state = s->info.draining ? WORKER_DRAINING : s->info.state;
        v->total_cores  = s->info.total_cores;   v->free_cores  = s->info.free_cores;
        v->total_ram_mb = s->info.total_ram_mb;  v->free_ram_mb = s->info.free_ram_mb;
        v->total_gpus   = s->info.total_gpus;    v->free_gpus   = s->info.free_gpus;
        v->cpu_load_pct = s->info.cpu_load_pct;
        v->running_jobs = s->info.running_jobs;
    }
    pthread_mutex_unlock(&g_lock);

    /* Only copies: Member 3 decides on the copy, then reserve re-checks under the lock. */
    return n;
}

int worker_table_reserve(uint32_t id, uint32_t cores, uint32_t ram_mb, uint32_t gpus)
{
    pthread_mutex_lock(&g_lock);
    worker_slot_t *s = find_slot(id);

    /* PDF 4B step 2: only ALIVE, non-draining workers with enough free resources.
     * Re-checked here because the snapshot the pass decided on may be stale. */
    if (!s || s->info.state != WORKER_ALIVE || s->info.draining ||
        s->info.free_cores < cores || s->info.free_ram_mb < ram_mb ||
        s->info.free_gpus < gpus) {
        pthread_mutex_unlock(&g_lock);
        return -1;
    }

    s->used_cores  += cores;
    s->used_ram_mb += ram_mb;
    s->used_gpus   += gpus;
    s->info.running_jobs++;
    refresh_free(s);

    pthread_mutex_unlock(&g_lock);
    return 0;
}

void worker_table_release(uint32_t id, uint32_t cores, uint32_t ram_mb, uint32_t gpus)
{
    pthread_mutex_lock(&g_lock);
    worker_slot_t *s = find_slot(id);
    if (s) {
        /* Floor at 0: a double release must not wrap around. */
        s->used_cores  = s->used_cores  > cores  ? s->used_cores  - cores  : 0;
        s->used_ram_mb = s->used_ram_mb > ram_mb ? s->used_ram_mb - ram_mb : 0;
        s->used_gpus   = s->used_gpus   > gpus   ? s->used_gpus   - gpus   : 0;
        if (s->info.running_jobs)
            s->info.running_jobs--;
        refresh_free(s);
    }
    pthread_mutex_unlock(&g_lock);
}

/* ================================================================== */
/* Queries                                                             */
/* ================================================================== */

int worker_table_get(uint32_t id, worker_info_t *out)
{
    pthread_mutex_lock(&g_lock);
    worker_slot_t *s = find_slot(id);
    if (s)
        *out = s->info;                          /* struct copy */
    pthread_mutex_unlock(&g_lock);
    return s ? 0 : -1;
}

static int cmp_info_id(const void *a, const void *b)
{
    /* Not a - b: uint32_t subtraction can overflow int. */
    uint32_t x = ((const worker_info_t *)a)->id;
    uint32_t y = ((const worker_info_t *)b)->id;
    return (x > y) - (x < y);
}

size_t worker_table_snapshot(worker_info_t *out, size_t max)
{
    size_t n = 0;

    pthread_mutex_lock(&g_lock);
    for (size_t i = 0; i < MAX_WORKERS && n < max; i++) {
        if (g_slots[i].in_use)
            out[n++] = g_slots[i].info;          /* includes DEAD */
    }
    pthread_mutex_unlock(&g_lock);

    qsort(out, n, sizeof *out, cmp_info_id);     /* outside the lock */
    return n;
}

/* Append formatted text at buf + *off without overflowing.
 * Returns 0, or -1 once the buffer is full (output stays NUL-terminated). */
static int append(char *buf, size_t len, size_t *off, const char *fmt, ...)
    __attribute__((format(printf, 4, 5)));

static int append(char *buf, size_t len, size_t *off, const char *fmt, ...)
{
    if (*off >= len)
        return -1;

    va_list ap;
    va_start(ap, fmt);
    int w = vsnprintf(buf + *off, len - *off, fmt, ap);
    va_end(ap);

    if (w < 0)
        return -1;
    if ((size_t)w >= len - *off) {               /* truncated: buffer is full */
        *off = len - 1;
        return -1;
    }
    *off += (size_t)w;
    return 0;
}

size_t worker_table_format_nodes(char *buf, size_t len)
{
    if (!buf || len == 0)
        return 0;
    buf[0] = '\0';

    /* Snapshot first: no formatting under the lock. */
    worker_info_t w[MAX_WORKERS];
    size_t n = worker_table_snapshot(w, MAX_WORKERS);
    size_t off = 0;

    if (append(buf, len, &off, "--- Cluster Status ---\n") < 0 ||
        append(buf, len, &off, "ID     Status     Cores (Free/Total)   RAM (Free/Total)   "
                               "GPU (Free/Total)   Jobs\n") < 0)
        return off;

    if (n == 0 && append(buf, len, &off, "(no workers connected)\n") < 0)
        return off;

    for (size_t i = 0; i < n; i++) {
        const worker_info_t *x = &w[i];
        /* A drained worker that left is not a failure (Section 9): show it as DRAINED. */
        const char *status = !x->draining             ? worker_state_str(x->state)
                           : x->state == WORKER_DEAD ? "DRAINED" : "DRAINING";

        if (append(buf, len, &off,
                   "%-6u %-10s %4u / %-4u          %6u / %-6u      %3u / %-3u          %u\n",
                   (unsigned)x->id, status,
                   (unsigned)x->free_cores,  (unsigned)x->total_cores,
                   (unsigned)x->free_ram_mb, (unsigned)x->total_ram_mb,
                   (unsigned)x->free_gpus,   (unsigned)x->total_gpus,
                   (unsigned)x->running_jobs) < 0)
            return off;
    }

    append(buf, len, &off, "----------------------\n");
    return off;
}

/* ================================================================== */
/* Sending                                                             */
/* ================================================================== */

int worker_table_send(uint32_t id, uint16_t type, const void *payload, uint32_t len)
{
    worker_slot_t *s = lock_sender(id);
    if (!s)
        return -1;

    int rc = (s->fd >= 0) ? net_send_msg(s->fd, type, payload, len) : -1;
    if (rc < 0 && s->fd >= 0)
        shutdown(s->fd, SHUT_RDWR);      /* half a frame may be on the wire: drop */

    pthread_mutex_unlock(&s->send_mtx);
    return rc;
}

int worker_table_send_seq(uint32_t id, int (*fn)(int fd, void *arg), void *arg)
{
    /* fn must not call any worker_table_* function: the send lock is held
     * and not recursive. */
    worker_slot_t *s = lock_sender(id);
    if (!s)
        return -1;

    int rc = (s->fd >= 0) ? fn(s->fd, arg) : -1;
    /* A failed / timed-out send may have left half a frame on the stream, so the
     * connection is unusable: shut it down. The handler thread's recv() then
     * returns 0 and the normal disconnect path (DEAD + job rescue) runs, instead
     * of the next dispatch blocking on (or corrupting) the same socket. */
    if (rc < 0 && s->fd >= 0)
        shutdown(s->fd, SHUT_RDWR);

    pthread_mutex_unlock(&s->send_mtx);
    return rc;
}