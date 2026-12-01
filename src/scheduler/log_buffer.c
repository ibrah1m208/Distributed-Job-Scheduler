/*
 * log_buffer.c - see log_buffer.h
 */
#include "scheduler/log_buffer.h"
#include "scheduler/client_handler.h"

#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

/* One ring buffer per job: `used` bytes starting at `start` (wrapping). */
typedef struct log_entry {
    uint32_t          job_id;
    unsigned char     data[LOG_BUFFER_BYTES];
    size_t            start;
    size_t            used;
    struct log_entry *next;
} log_entry_t;

static log_entry_t    *g_head = NULL;
static pthread_mutex_t g_lock = PTHREAD_MUTEX_INITIALIZER;

int log_buffer_init(void)
{
    return 0;
}

/* Caller holds g_lock. */
static log_entry_t *find_locked(uint32_t id)
{
    for (log_entry_t *p = g_head; p; p = p->next)
        if (p->job_id == id)
            return p;
    return NULL;
}

/* Caller holds g_lock. NULL on out of memory. */
static log_entry_t *find_or_create_locked(uint32_t id)
{
    log_entry_t *p = find_locked(id);
    if (p)
        return p;

    p = calloc(1, sizeof *p);
    if (!p)
        return NULL;
    p->job_id = id;
    p->next   = g_head;
    g_head    = p;
    return p;
}

/* Copy the newest min(used, capacity) bytes, oldest first. Caller holds g_lock. */
static size_t snapshot_locked(uint32_t id, void *dst, size_t capacity)
{
    log_entry_t *e = find_locked(id);
    if (!e || !dst || capacity == 0)
        return 0;

    size_t n      = e->used < capacity ? e->used : capacity;
    size_t offset = e->used - n;
    for (size_t i = 0; i < n; i++)
        ((unsigned char *)dst)[i] = e->data[(e->start + offset + i) % LOG_BUFFER_BYTES];
    return n;
}

void log_buffer_append(uint32_t id, const void *data, size_t len)
{
    if (!id || !data || !len)
        return;

    pthread_mutex_lock(&g_lock);

    log_entry_t *e = find_or_create_locked(id);
    if (e) {
        const unsigned char *bytes = data;
        for (size_t i = 0; i < len; i++) {
            if (e->used < LOG_BUFFER_BYTES) {
                e->data[(e->start + e->used) % LOG_BUFFER_BYTES] = bytes[i];
                e->used++;
            } else {                                  /* full: overwrite the oldest byte */
                e->data[e->start] = bytes[i];
                e->start = (e->start + 1) % LOG_BUFFER_BYTES;
            }
        }
    }

    /* Fan out under the lock (see log_buffer.h): keeps followers in order with their
     * snapshot. A stuck client is bounded by the client send timeout. */
    const unsigned char *bytes = data;
    while (len) {
        uint32_t n = len > PROTO_OUT_CHUNK ? PROTO_OUT_CHUNK : (uint32_t)len;
        client_handler_send_log_chunk(id, bytes, n);
        bytes += n;
        len   -= n;
    }

    pthread_mutex_unlock(&g_lock);
}

size_t log_buffer_snapshot(uint32_t id, void *dst, size_t capacity)
{
    pthread_mutex_lock(&g_lock);
    size_t n = snapshot_locked(id, dst, capacity);
    pthread_mutex_unlock(&g_lock);
    return n;
}

size_t log_buffer_attach(uint32_t id, void *dst, size_t capacity,
                         void (*attach)(void *arg), void *arg)
{
    pthread_mutex_lock(&g_lock);
    size_t n = snapshot_locked(id, dst, capacity);
    if (attach)
        attach(arg);
    pthread_mutex_unlock(&g_lock);
    return n;
}

void log_buffer_shutdown(void)
{
    pthread_mutex_lock(&g_lock);
    while (g_head) {
        log_entry_t *next = g_head->next;
        free(g_head);
        g_head = next;
    }
    pthread_mutex_unlock(&g_lock);
}
