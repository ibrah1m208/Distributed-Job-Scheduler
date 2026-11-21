#define _GNU_SOURCE
#include "worker/checkpoint.h"

#include <arpa/inet.h>
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "common/util.h"
#include "worker/register.h"

#ifdef __APPLE__
#define ST_MTIME(st) ((st).st_mtimespec)
#else
#define ST_MTIME(st) ((st).st_mtim)
#endif

static int ts_after(const struct timespec *a, const struct timespec *b)
{
    return a->tv_sec > b->tv_sec || (a->tv_sec == b->tv_sec && a->tv_nsec > b->tv_nsec);
}

int checkpoint_prepare_locked(job_t *j)
{
    if (mkdir(j->ckpt_dir, 0755) < 0 && errno != EEXIST) return -1;   /* chowned later by limits_chown_tree */

    if (j->ckpt_data) {                                               /* restore on a new worker */
        char state[JOB_PATH_MAX + 8];
        snprintf(state, sizeof state, "%s/state", j->ckpt_dir);
        int rc = util_write_file_atomic(state, j->ckpt_data, j->ckpt_len, 0644);
        free(j->ckpt_data);
        j->ckpt_data = NULL; j->ckpt_len = 0;
        if (rc < 0) return -1;
        struct stat st;                                               /* don't re-send what we just restored */
        if (stat(state, &st) == 0) { j->ckpt_mtime = ST_MTIME(st); j->ckpt_ino = st.st_ino; }
    }
    return 0;
}

#define STASH_MAX 8
static struct { int used; int32_t job_id; uint32_t seq; void *data; size_t len; } g_stash[STASH_MAX];
static pthread_mutex_t g_stash_mtx = PTHREAD_MUTEX_INITIALIZER;

void checkpoint_on_restore(const msg_checkpoint_t *h, const void *data)
{
    int32_t id = (int32_t)ntohl(h->job_id);
    uint32_t len = ntohl(h->len);
    void *copy = malloc(len ? len : 1);
    if (!copy) return;
    memcpy(copy, data, len);

    pthread_mutex_lock(&g_stash_mtx);
    int slot = -1;
    for (int i = 0; i < STASH_MAX; i++) if (g_stash[i].used && g_stash[i].job_id == id) slot = i;
    for (int i = 0; i < STASH_MAX && slot < 0; i++) if (!g_stash[i].used) slot = i;
    if (slot < 0) slot = 0;                                           /* table full: drop the oldest-ish */
    if (g_stash[slot].used) free(g_stash[slot].data);
    g_stash[slot].used = 1; g_stash[slot].job_id = id; g_stash[slot].seq = ntohl(h->seq);
    g_stash[slot].data = copy; g_stash[slot].len = len;
    pthread_mutex_unlock(&g_stash_mtx);
    wlog("Checkpoint #%u for Job %d stashed (%u bytes), waiting for its assignment", ntohl(h->seq), id, len);
}

int checkpoint_attach_stash_locked(job_t *j)
{
    int found = 0;
    pthread_mutex_lock(&g_stash_mtx);
    for (int i = 0; i < STASH_MAX; i++) {
        if (g_stash[i].used && g_stash[i].job_id == j->job_id) {
            free(j->ckpt_data);
            j->ckpt_data = g_stash[i].data; j->ckpt_len = g_stash[i].len; j->ckpt_seq = g_stash[i].seq;
            g_stash[i].used = 0; g_stash[i].data = NULL;
            found = 1;
        }
    }
    pthread_mutex_unlock(&g_stash_mtx);
    return found;
}

int checkpoint_poll_locked(job_t *j)
{
    if (!__atomic_load_n(&g_worker.conn_up, __ATOMIC_SEQ_CST)) return 0;
    char state[JOB_PATH_MAX + 8];
    snprintf(state, sizeof state, "%s/state", j->ckpt_dir);

    struct stat st;
    if (stat(state, &st) < 0) return 0;
    /* mtime is the documented trigger; inode also changes on every rename(), which
     * catches coarse-timestamp filesystems. */
    if (!ts_after(&ST_MTIME(st), &j->ckpt_mtime) && st.st_ino == j->ckpt_ino) return 0;

    void *data; size_t len;
    if (util_read_file(state, &data, &len, PROTO_MAX_CKPT) < 0) {
        wlog("Job %d: checkpoint unreadable or larger than %d bytes (%s)", j->job_id, PROTO_MAX_CKPT, strerror(errno));
        j->ckpt_mtime = ST_MTIME(st); j->ckpt_ino = st.st_ino;        /* don't retry every 500 ms */
        return 0;
    }
    uint8_t *buf = malloc(sizeof(msg_checkpoint_t) + len);
    if (!buf) { free(data); return 0; }
    msg_checkpoint_t h = { htonl((uint32_t)j->job_id), htonl(j->ckpt_seq + 1), htonl((uint32_t)len) };
    memcpy(buf, &h, sizeof h);
    memcpy(buf + sizeof h, data, len);
    int rc = worker_send(MSG_CHECKPOINT, buf, (uint32_t)(sizeof h + len));
    free(buf); free(data);
    if (rc < 0) return 0;                                             /* retry on next poll */

    j->ckpt_seq++;
    j->ckpt_mtime = ST_MTIME(st);
    j->ckpt_ino = st.st_ino;
    wlog("Job %d checkpoint #%u forwarded (%zu bytes)", j->job_id, j->ckpt_seq, len);
    return 1;
}

void checkpoint_begin_migrate_locked(job_t *j)
{
    if (j->kill_reason != KILL_NONE) return;
    j->kill_reason = KILL_MIGRATE;
    j->kill_at_ms = util_now_ms() + MIGRATE_GRACE_MS;                 /* monitor thread sends SIGKILL */
    j->sigkill_sent = 0;
    job_runner_kill_group(j, SIGTERM);                                /* chance to write a last checkpoint */
    wlog("Job %d: SIGTERM sent for migration, SIGKILL in %d ms", j->job_id, MIGRATE_GRACE_MS);
}

static void *checkpoint_main(void *arg)
{
    (void)arg;
    while (!__atomic_load_n(&g_worker.shutdown, __ATOMIC_SEQ_CST)) {
        util_sleep_ms(CHECKPOINT_POLL_MS);
        job_runner_lock();
        for (int i = 0; i < JOB_SLOTS; i++) {
            job_t *j = job_runner_slot(i);
            if (j->state == JS_RUNNING) checkpoint_poll_locked(j);
        }
        job_runner_unlock();
    }
    return NULL;
}

int checkpoint_start(void)
{
    pthread_t t;
    if (pthread_create(&t, NULL, checkpoint_main, NULL) != 0) return -1;
    pthread_detach(t);
    return 0;
}
