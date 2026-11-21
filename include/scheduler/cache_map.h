/*
 * cache_map.h - Which executables (SHA-1) each worker has cached (Section 13).
 * Owner: Member 3.  Thread-safe (own mutex).
 */
#ifndef SCHEDULER_CACHE_MAP_H
#define SCHEDULER_CACHE_MAP_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "common/sha1.h"

int  cache_map_init(void);
void cache_map_shutdown(void);

void cache_map_add(uint32_t worker_id, const char *sha1_hex);
bool cache_map_has(uint32_t worker_id, const char *sha1_hex);
void cache_map_remove(uint32_t worker_id, const char *sha1_hex);

/* Replace the worker's whole set (MSG_CACHE_REPORT after restart / eviction). */
void cache_map_set_all(uint32_t worker_id, const char (*hashes)[SHA1_HEX_LEN], size_t count);

/* Worker left the cluster. */
void cache_map_drop_worker(uint32_t worker_id);

#endif /* SCHEDULER_CACHE_MAP_H */
