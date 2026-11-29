/*
 * cache_map.c - worker_id -> set of SHA-1 hashes (Section 13).  (Member 3)
 *
 * Step 11: thread-safe per-worker hash tracking for executable caching.
 */
#include "scheduler/cache_map.h"

#include <pthread.h>
#include <stdio.h>
#include <string.h>

#define CACHE_MAP_MAX_WORKERS 64
#define CACHE_MAP_MAX_HASHES  1024

typedef struct {
    bool     used;
    uint32_t worker_id;
    char     hashes[CACHE_MAP_MAX_HASHES][SHA1_HEX_LEN];
    size_t   count;
} worker_cache_t;

static pthread_mutex_t g_cache_mtx = PTHREAD_MUTEX_INITIALIZER;
static worker_cache_t  g_workers[CACHE_MAP_MAX_WORKERS];

static worker_cache_t *find_or_alloc_locked(uint32_t worker_id, bool create)
{
    worker_cache_t *free_slot = NULL;
    for (size_t i = 0; i < CACHE_MAP_MAX_WORKERS; i++) {
        if (g_workers[i].used && g_workers[i].worker_id == worker_id)
            return &g_workers[i];
        if (!g_workers[i].used && !free_slot)
            free_slot = &g_workers[i];
    }
    if (!create || !free_slot)
        return NULL;
    free_slot->used      = true;
    free_slot->worker_id = worker_id;
    free_slot->count     = 0;
    return free_slot;
}

int cache_map_init(void)
{
    pthread_mutex_lock(&g_cache_mtx);
    memset(g_workers, 0, sizeof g_workers);
    pthread_mutex_unlock(&g_cache_mtx);
    return 0;
}

void cache_map_shutdown(void)
{
    pthread_mutex_lock(&g_cache_mtx);
    memset(g_workers, 0, sizeof g_workers);
    pthread_mutex_unlock(&g_cache_mtx);
}

void cache_map_add(uint32_t worker_id, const char *sha1_hex)
{
    if (worker_id == 0 || !sha1_hex || !sha1_hex[0])
        return;

    pthread_mutex_lock(&g_cache_mtx);
    worker_cache_t *wc = find_or_alloc_locked(worker_id, true);
    if (wc) {
        bool exists = false;
        for (size_t i = 0; i < wc->count; i++) {
            if (strcmp(wc->hashes[i], sha1_hex) == 0) {
                exists = true;
                break;
            }
        }
        if (!exists && wc->count < CACHE_MAP_MAX_HASHES) {
            snprintf(wc->hashes[wc->count], SHA1_HEX_LEN, "%s", sha1_hex);
            wc->count++;
        }
    }
    pthread_mutex_unlock(&g_cache_mtx);
}

bool cache_map_has(uint32_t worker_id, const char *sha1_hex)
{
    if (worker_id == 0 || !sha1_hex || !sha1_hex[0])
        return false;

    bool found = false;
    pthread_mutex_lock(&g_cache_mtx);
    worker_cache_t *wc = find_or_alloc_locked(worker_id, false);
    if (wc) {
        for (size_t i = 0; i < wc->count; i++) {
            if (strcmp(wc->hashes[i], sha1_hex) == 0) {
                found = true;
                break;
            }
        }
    }
    pthread_mutex_unlock(&g_cache_mtx);
    return found;
}

void cache_map_remove(uint32_t worker_id, const char *sha1_hex)
{
    if (worker_id == 0 || !sha1_hex || !sha1_hex[0])
        return;

    pthread_mutex_lock(&g_cache_mtx);
    worker_cache_t *wc = find_or_alloc_locked(worker_id, false);
    if (wc) {
        for (size_t i = 0; i < wc->count; i++) {
            if (strcmp(wc->hashes[i], sha1_hex) == 0) {
                wc->count--;
                if (i < wc->count)
                    memcpy(wc->hashes[i], wc->hashes[wc->count], SHA1_HEX_LEN);
                break;
            }
        }
    }
    pthread_mutex_unlock(&g_cache_mtx);
}

void cache_map_set_all(uint32_t worker_id, const char (*hashes)[SHA1_HEX_LEN], size_t count)
{
    if (worker_id == 0)
        return;

    pthread_mutex_lock(&g_cache_mtx);
    worker_cache_t *wc = find_or_alloc_locked(worker_id, true);
    if (wc) {
        wc->count = 0;
        for (size_t i = 0; i < count && wc->count < CACHE_MAP_MAX_HASHES; i++) {
            if (hashes[i][0] != '\0') {
                snprintf(wc->hashes[wc->count], SHA1_HEX_LEN, "%s", hashes[i]);
                wc->count++;
            }
        }
    }
    pthread_mutex_unlock(&g_cache_mtx);
}

void cache_map_drop_worker(uint32_t worker_id)
{
    if (worker_id == 0)
        return;

    pthread_mutex_lock(&g_cache_mtx);
    worker_cache_t *wc = find_or_alloc_locked(worker_id, false);
    if (wc) {
        wc->used      = false;
        wc->worker_id = 0;
        wc->count     = 0;
    }
    pthread_mutex_unlock(&g_cache_mtx);
}
