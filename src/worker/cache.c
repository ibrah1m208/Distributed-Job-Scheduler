#define _GNU_SOURCE
#include "worker/cache.h"

#include <ctype.h>
#include <dirent.h>
#include <limits.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include <arpa/inet.h>
#include "common/proto_ext.h"
#include "common/sha1.h"
#include "common/util.h"
#include "worker/register.h"

#define CACHE_MAX_ENTRIES 1024

typedef struct {
    int      used;
    char     sha1[PROTO_SHA1_HEX];
    char     name[PATH_MAX_LEN];
    uint64_t size;
    uint64_t last_used;          /* logical clock: bigger = more recent */
    int      in_use;             /* running jobs using it */
} entry_t;

static entry_t         g_ent[CACHE_MAX_ENTRIES];
static pthread_mutex_t g_mtx = PTHREAD_MUTEX_INITIALIZER;
static char            g_dir[PATH_MAX] = "cache";
static uint64_t        g_limit = 512ull << 20;
static uint64_t        g_clock;

uint64_t cache_limit_bytes(void) { return g_limit; }

static entry_t *find_locked(const char *sha1)
{
    for (int i = 0; i < CACHE_MAX_ENTRIES; i++)
        if (g_ent[i].used && !strcmp(g_ent[i].sha1, sha1)) return &g_ent[i];
    return NULL;
}

static void file_path(const entry_t *e, char *out, size_t cap)
{
    snprintf(out, cap, "%s/%s_%s", g_dir, e->sha1, e->name);
}

static entry_t *add_locked(const char *sha1, const char *name, uint64_t size)
{
    entry_t *e = find_locked(sha1);
    if (!e) {
        for (int i = 0; i < CACHE_MAX_ENTRIES && !e; i++) if (!g_ent[i].used) e = &g_ent[i];
        if (!e) return NULL;                       /* TODO: grow the table if you expect >1024 programs */
        memset(e, 0, sizeof *e);
        e->used = 1;
        util_strlcpy(e->sha1, sha1, sizeof e->sha1);
    }
    util_strlcpy(e->name, name, sizeof e->name);
    e->size = size;
    e->last_used = ++g_clock;
    return e;
}

/* Delete least-recently-used entries until under the limit. Never touches `keep`
 * (the file just stored) or anything a running job is using. Returns #evicted. */
static int evict_locked(const char *keep)
{
    int evicted = 0;
    for (;;) {
        uint64_t total = 0;
        for (int i = 0; i < CACHE_MAX_ENTRIES; i++) if (g_ent[i].used) total += g_ent[i].size;
        if (total <= g_limit) break;

        entry_t *victim = NULL;
        for (int i = 0; i < CACHE_MAX_ENTRIES; i++) {
            entry_t *e = &g_ent[i];
            if (!e->used || e->in_use > 0 || (keep && !strcmp(e->sha1, keep))) continue;
            if (!victim || e->last_used < victim->last_used) victim = e;
        }
        if (!victim) { wlog("Cache over limit (%llu > %llu bytes) but nothing is evictable",
                            (unsigned long long)total, (unsigned long long)g_limit); break; }

        char p[PATH_MAX];
        file_path(victim, p, sizeof p);
        unlink(p);
        wlog("Cache evict %s (%s, %llu bytes) to fit %llu MB limit", victim->name, victim->sha1,
             (unsigned long long)victim->size, (unsigned long long)(g_limit >> 20));
        victim->used = 0;
        evicted++;
    }
    return evicted;
}

static int is_hex40(const char *s)
{
    for (int i = 0; i < 40; i++) if (!isxdigit((unsigned char)s[i])) return 0;
    return 1;
}

int cache_init(void)
{
    const char *d = getenv("OSN_CACHE_DIR");
    if (d && *d) util_strlcpy(g_dir, d, sizeof g_dir);
    const char *m = getenv("OSN_CACHE_SIZE_MB");
    if (m && *m) { long mb = atol(m); if (mb > 0) g_limit = (uint64_t)mb << 20; }

    if (util_mkdir_p(g_dir, 0755) < 0) { wlog("ERROR: cannot create cache dir %s", g_dir); return -1; }

    pthread_mutex_lock(&g_mtx);
    DIR *dir = opendir(g_dir);
    struct dirent *de;
    while (dir && (de = readdir(dir)) != NULL) {            /* restart: rediscover what we still have */
        const char *n = de->d_name;
        if (strlen(n) <= 41 || n[40] != '_' || !is_hex40(n)) continue;
        char sha[PROTO_SHA1_HEX]; memcpy(sha, n, 40); sha[40] = '\0';
        char p[PATH_MAX];
        if (snprintf(p, sizeof p, "%s/%s", g_dir, n) >= (int)sizeof p) continue;
        struct stat st;
        if (stat(p, &st) < 0 || !S_ISREG(st.st_mode)) continue;
        entry_t *e = add_locked(sha, n + 41, (uint64_t)st.st_size);
        if (e) e->last_used = (uint64_t)st.st_mtime;         /* approximate LRU order from mtime */
        if (e && e->last_used >= g_clock) g_clock = e->last_used + 1;
    }
    if (dir) closedir(dir);
    evict_locked(NULL);
    pthread_mutex_unlock(&g_mtx);
    wlog("Executable cache: %s, limit %llu MB", g_dir, (unsigned long long)(g_limit >> 20));
    return 0;
}

int cache_has(const char *sha1)
{
    pthread_mutex_lock(&g_mtx);
    entry_t *e = find_locked(sha1);
    int ok = 0;
    if (e) {
        char p[PATH_MAX]; struct stat st;
        file_path(e, p, sizeof p);
        if (stat(p, &st) == 0) ok = 1;
        else e->used = 0;                                    /* file vanished: forget it */
    }
    pthread_mutex_unlock(&g_mtx);
    return ok;
}

int cache_path(const char *sha1, char *out, size_t cap)
{
    pthread_mutex_lock(&g_mtx);
    entry_t *e = find_locked(sha1);
    if (e) file_path(e, out, cap);
    pthread_mutex_unlock(&g_mtx);
    return e ? 0 : -1;
}

int cache_store(const char *name, const char *sha1, const void *data, size_t len)
{
    char actual[SHA1_HEX_LEN];
    sha1_buf_hex(data, len, actual);
    if (strcmp(actual, sha1) != 0) { wlog("ERROR: binary %s hash mismatch (got %s, expected %s)", name, actual, sha1); return -1; }

    pthread_mutex_lock(&g_mtx);
    entry_t *e = add_locked(sha1, util_basename(name), len);
    if (!e) { pthread_mutex_unlock(&g_mtx); return -1; }
    char p[PATH_MAX];
    file_path(e, p, sizeof p);
    if (util_write_file_atomic(p, data, len, 0755) < 0) { e->used = 0; pthread_mutex_unlock(&g_mtx); return -1; }
    wlog("Cache stored %s (%s, %zu bytes)", e->name, sha1, len);
    int evicted = evict_locked(sha1);
    pthread_mutex_unlock(&g_mtx);

    if (evicted) cache_send_report();                        /* so the scheduler forgets the evicted hashes */
    return 0;
}

void cache_mark_used(const char *sha1)
{
    pthread_mutex_lock(&g_mtx);
    entry_t *e = find_locked(sha1);
    if (e) { e->in_use++; e->last_used = ++g_clock; }        /* "used" = a job starts from it */
    pthread_mutex_unlock(&g_mtx);
}

void cache_release(const char *sha1)
{
    pthread_mutex_lock(&g_mtx);
    entry_t *e = find_locked(sha1);
    if (e && e->in_use > 0) e->in_use--;
    evict_locked(NULL);                                      /* may have been over the limit while pinned */
    pthread_mutex_unlock(&g_mtx);
}

int cache_send_report(void)
{
    pthread_mutex_lock(&g_mtx);
    uint32_t n = 0;
    for (int i = 0; i < CACHE_MAX_ENTRIES; i++) if (g_ent[i].used) n++;
    size_t sz = sizeof(msg_cache_report_t) + (size_t)n * PROTO_SHA1_HEX;
    uint8_t *buf = calloc(1, sz);
    if (!buf) { pthread_mutex_unlock(&g_mtx); return -1; }
    msg_cache_report_t h = { htonl(n) };
    memcpy(buf, &h, sizeof h);
    size_t off = sizeof h;
    for (int i = 0; i < CACHE_MAX_ENTRIES; i++)
        if (g_ent[i].used) { memcpy(buf + off, g_ent[i].sha1, PROTO_SHA1_HEX); off += PROTO_SHA1_HEX; }
    pthread_mutex_unlock(&g_mtx);

    int rc = worker_send(MSG_CACHE_REPORT, buf, (uint32_t)sz);
    free(buf);
    return rc;
}
