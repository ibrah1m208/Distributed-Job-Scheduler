#ifndef WORKER_CACHE_H
#define WORKER_CACHE_H
/* Section 13: SHA-1-keyed executable cache with LRU eviction.
 * Files live in $OSN_CACHE_DIR (default "cache") as "<sha1>_<name>".
 * Size limit: $OSN_CACHE_SIZE_MB (default 512). */
#include <stddef.h>
#include <stdint.h>

int  cache_init(void);                              /* mkdir, scan existing files, enforce limit */
int  cache_has(const char *sha1);                   /* 1 if present on disk (drops stale entries) */
int  cache_path(const char *sha1, char *out, size_t cap);
/* Verify hash, store atomically, evict LRU (never this file nor in-use ones),
 * and send a CACHE_REPORT if anything was evicted. 0 / -1. */
int  cache_store(const char *name, const char *sha1, const void *data, size_t len);
void cache_mark_used(const char *sha1);             /* job starts: bump LRU + in_use++ */
void cache_release(const char *sha1);               /* job finished: in_use-- */
int  cache_send_report(void);                       /* tell scheduler which hashes we have */
uint64_t cache_limit_bytes(void);

#endif
