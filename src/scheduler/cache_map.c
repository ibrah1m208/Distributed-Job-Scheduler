/*
 * cache_map.c - worker_id -> set of SHA-1 hashes.  (Member 3)
 *
 * TODO Step 11: mutex-protected table (worker_id -> small array / hash set of hashes).
 */
#include "scheduler/cache_map.h"

int  cache_map_init(void)     { return 0; }
void cache_map_shutdown(void) { }

void cache_map_add(uint32_t worker_id, const char *sha1_hex)
{
    (void)worker_id; (void)sha1_hex;
}

bool cache_map_has(uint32_t worker_id, const char *sha1_hex)
{
    (void)worker_id; (void)sha1_hex;
    return false;
}

void cache_map_remove(uint32_t worker_id, const char *sha1_hex)
{
    (void)worker_id; (void)sha1_hex;
}

void cache_map_set_all(uint32_t worker_id, const char (*hashes)[SHA1_HEX_LEN], size_t count)
{
    (void)worker_id; (void)hashes; (void)count;
}

void cache_map_drop_worker(uint32_t worker_id)
{
    (void)worker_id;
}
