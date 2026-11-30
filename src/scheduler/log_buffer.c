
#include "scheduler/log_buffer.h"
#include "scheduler/client_handler.h"

#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

typedef struct log_entry {
    uint32_t job_id;
    unsigned char data[LOG_BUFFER_BYTES];
    size_t start;
    size_t used;
    struct log_entry *next;
} log_entry_t;

static log_entry_t *head = NULL;
static pthread_mutex_t lock =
    PTHREAD_MUTEX_INITIALIZER;

int log_buffer_init(void)
{
    return 0;
}

static log_entry_t *find_or_create(uint32_t id)
{
    for (log_entry_t *p = head; p; p = p->next)
        if (p->job_id == id)
            return p;

    log_entry_t *p = calloc(1, sizeof(*p));
    if (!p)
        return NULL;

    p->job_id = id;
    p->next = head;
    head = p;
    return p;
}

void log_buffer_append(uint32_t id,
                       const void *data,
                       size_t len)
{
    if (!id || !data || !len)
        return;

    pthread_mutex_lock(&lock);

    log_entry_t *e = find_or_create(id);

    if (e) {
        const unsigned char *bytes = data;

        for (size_t i = 0; i < len; i++) {
            if (e->used < LOG_BUFFER_BYTES) {
                size_t pos =
                    (e->start + e->used) %
                    LOG_BUFFER_BYTES;
                e->data[pos] = bytes[i];
                e->used++;
            } else {
                e->data[e->start] = bytes[i];
                e->start =
                    (e->start + 1) %
                    LOG_BUFFER_BYTES;
            }
        }
    }

    pthread_mutex_unlock(&lock);

    /* Never hold buffer lock during network I/O. */
    if (e) {
        const unsigned char *bytes = data;
        while (len) {
            uint32_t n = len > PROTO_OUT_CHUNK
                       ? PROTO_OUT_CHUNK
                       : (uint32_t)len;

            client_handler_send_log_chunk(
                id, bytes, n);

            bytes += n;
            len -= n;
        }
    }
}

size_t log_buffer_snapshot(uint32_t id,
                           void *dst,
                           size_t capacity)
{
    if (!dst || !capacity)
        return 0;

    pthread_mutex_lock(&lock);

    log_entry_t *e = NULL;
    for (log_entry_t *p = head; p; p = p->next) {
        if (p->job_id == id) {
            e = p;
            break;
        }
    }

    size_t n = 0;
    if (e) {
        n = e->used < capacity
          ? e->used : capacity;

        /* Keep the newest n bytes. */
        size_t offset = e->used - n;

        for (size_t i = 0; i < n; i++) {
            size_t pos =
                (e->start + offset + i) %
                LOG_BUFFER_BYTES;
            ((unsigned char *)dst)[i] =
                e->data[pos];
        }
    }

    pthread_mutex_unlock(&lock);
    return n;
}

void log_buffer_shutdown(void)
{
    pthread_mutex_lock(&lock);

    while (head) {
        log_entry_t *next = head->next;
        free(head);
        head = next;
    }

    pthread_mutex_unlock(&lock);
}
