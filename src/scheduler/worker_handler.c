/*
 * worker_handler.c — see worker_handler.h
 */
#include "scheduler/worker_handler.h"
#include "scheduler/cache_map.h"
#include "scheduler/checkpoint_store.h"
#include "scheduler/job_table.h"
#include "scheduler/sched_hooks.h"
#include "scheduler/sched_policy.h"
#include "scheduler/worker_table.h"
#include "scheduler/log_buffer.h"
#include "common/log.h"
#include "common/net.h"
#include "common/util.h"     /* util_hton64 / util_ntoh64 (Member 1) */

#include <arpa/inet.h>
#include <errno.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>

/* The cache report hashes are passed straight to cache_map_set_all(). */
_Static_assert(PROTO_SHA1_HEX == SHA1_HEX_LEN, "SHA-1 hex lengths must match");

#define MAX_WARN_USERS 64      /* distinct owners warned per worker event */

/* ================================================================== */
/* Helpers                                                             */
/* ================================================================== */

/* Copy a fixed-size string field from the network and force NUL termination.
 * The field is NUL-padded, so string functions stop at the first '\0'. */
static void copy_netstr(char *dst, size_t dst_len, const char *src, size_t src_len)
{
    if (dst_len == 0)
        return;
    size_t n = src_len < dst_len - 1 ? src_len : dst_len - 1;
    memcpy(dst, src, n);
    dst[n] = '\0';
}

/* ================================================================== */
/* Incoming messages (one function per type; all in HOST order after) */
/* Every handler first checks h->len against the expected size and     */
/* returns -1 on a mismatch = protocol error = drop the worker.        */
/* Payloads are memcpy'd into locals: buf + offset may be unaligned.   */
/* ================================================================== */

/* MSG_HEARTBEAT: msg_heartbeat_t + N * msg_job_telemetry_t.
 * Returns 0 ok, -1 protocol error, 1 = worker is already DEAD -> drop it. */
static int on_heartbeat(uint32_t wid, const msg_header_t *h, const char *buf)
{
    if (h->len < sizeof(msg_heartbeat_t) ||
        (h->len - sizeof(msg_heartbeat_t)) % sizeof(msg_job_telemetry_t) != 0)
        return -1;

    msg_heartbeat_t hb;
    memcpy(&hb, buf, sizeof hb);

    int old = worker_table_on_heartbeat(wid, ntohl(hb.cpu_load_pct), ntohl(hb.running_jobs));
    if (old < 0 || old == WORKER_DEAD)
        return 1;                            /* jobs already rescued: drop so it re-registers */
    if (old == WORKER_SUSPECTED)
        log_line(NULL, "Worker %u -> ALIVE (heartbeat resumed)", (unsigned)wid);

    size_t n = (h->len - sizeof(msg_heartbeat_t)) / sizeof(msg_job_telemetry_t);
    const char *p = buf + sizeof(msg_heartbeat_t);
    for (size_t i = 0; i < n; i++, p += sizeof(msg_job_telemetry_t)) {
        msg_job_telemetry_t t;
        memcpy(&t, p, sizeof t);
        job_table_on_telemetry(ntohl(t.job_id), util_ntoh64(t.rss_kb), util_ntoh64(t.peak_rss_kb),
                               util_ntoh64(t.page_faults), util_ntoh64(t.cpu_ms));
    }

    sched_policy_kick();                     /* sched_policy.h: kick on heartbeat */
    return 0;
}


static int on_job_output(uint32_t wid,
                         const msg_header_t *h,
                         const char *buf)
{
    (void)wid;

    if (h->len < sizeof(msg_job_output_t))
        return -1;

    msg_job_output_t output;
    memcpy(&output, buf, sizeof(output));

    uint32_t job_id = ntohl(output.job_id);

    const char *data =
        buf + sizeof(msg_job_output_t);

    size_t data_len =
        h->len - sizeof(msg_job_output_t);

    if (data_len > 0)
        log_buffer_append(job_id,
                          data,
                          data_len);

    return 0;
}


/* MSG_JOB_FINISHED: msg_job_finished_t (COMPLETED or FAILED, reason = diagnosis). */
static int on_job_finished(uint32_t wid, const msg_header_t *h, const char *buf)
{
    (void)wid;
    if (h->len != sizeof(msg_job_finished_t))
        return -1;

    msg_job_finished_t f;
    memcpy(&f, buf, sizeof f);
    char reason[REASON_MAX_LEN];
    copy_netstr(reason, sizeof reason, f.reason, sizeof f.reason);

    /* Member 3 releases the worker's resources, logs the change, sends the [Event] and
     * (through the job_terminal hook) ends any `logs -f` following this job. */
    job_table_on_finished(ntohl(f.job_id), (int32_t)ntohl((uint32_t)f.exit_code),
                          (int32_t)ntohl((uint32_t)f.term_signal), reason);
    sched_policy_kick();                     /* freed resources: try queued jobs */
    return 0;
}

/* MSG_JOB_STOPPED: msg_job_stopped_t (cancelled / preempted / migrated / rejected). */
static int on_job_stopped(uint32_t wid, const msg_header_t *h, const char *buf)
{
    if (h->len != sizeof(msg_job_stopped_t))
        return -1;

    msg_job_stopped_t s;
    memcpy(&s, buf, sizeof s);
    char reason[REASON_MAX_LEN];
    copy_netstr(reason, sizeof reason, s.reason, sizeof s.reason);

    job_table_on_stopped(ntohl(s.job_id), ntohl(s.kind), reason, wid);
    sched_policy_kick();
    return 0;
}

/* MSG_JOB_STATS: msg_job_stats_t, sent just before the job's final message. */
static int on_job_stats(uint32_t wid, const msg_header_t *h, const char *buf)
{
    (void)wid;
    if (h->len != sizeof(msg_job_stats_t))
        return -1;

    msg_job_stats_t s;
    memcpy(&s, buf, sizeof s);
    job_table_on_stats(ntohl(s.job_id), util_ntoh64(s.peak_rss_kb), util_ntoh64(s.cpu_ms),
                       util_ntoh64(s.page_faults));
    return 0;
}

/* MSG_NEED_BINARY: msg_binary_ref_t (worker's cached copy vanished, Section 13). */
static int on_need_binary(uint32_t wid, const msg_header_t *h, const char *buf)
{
    if (h->len != sizeof(msg_binary_ref_t))
        return -1;

    msg_binary_ref_t r;
    memcpy(&r, buf, sizeof r);
    char sha1[PROTO_SHA1_HEX];
    copy_netstr(sha1, sizeof sha1, r.sha1, sizeof r.sha1);

    /* Member 3 re-dispatches with send_full_binary = true, no attempt used. */
    job_table_on_need_binary(ntohl(r.job_id), wid, sha1);
    return 0;
}

/* MSG_CACHE_REPORT: msg_cache_report_t + count * char[PROTO_SHA1_HEX]. */
static int on_cache_report(uint32_t wid, const msg_header_t *h, const char *buf)
{
    if (h->len < sizeof(msg_cache_report_t))
        return -1;

    msg_cache_report_t r;
    memcpy(&r, buf, sizeof r);
    uint32_t count = ntohl(r.count);

    /* Bound count first so the size check below can't overflow. */
    if (count > WORKER_RX_MAX / PROTO_SHA1_HEX ||
        h->len != sizeof(msg_cache_report_t) + (size_t)count * PROTO_SHA1_HEX)
        return -1;

    /* Copy out (buf stays untouched) and force NUL termination of every hash. */
    char (*hashes)[SHA1_HEX_LEN] = NULL;
    if (count > 0) {
        hashes = malloc((size_t)count * SHA1_HEX_LEN);
        if (!hashes) {
            log_line(NULL, "ERROR: Worker %u cache report: out of memory", (unsigned)wid);
            return 0;                        /* not the worker's fault: keep it */
        }
        memcpy(hashes, buf + sizeof(msg_cache_report_t), (size_t)count * SHA1_HEX_LEN);
        for (uint32_t i = 0; i < count; i++)
            hashes[i][SHA1_HEX_LEN - 1] = '\0';
    }

    cache_map_set_all(wid, (const char (*)[SHA1_HEX_LEN])hashes, count);
    free(hashes);
    return 0;
}

/* MSG_CHECKPOINT: msg_checkpoint_t + data (Section 14). */
static int on_checkpoint(uint32_t wid, const msg_header_t *h, const char *buf)
{
    if (h->len < sizeof(msg_checkpoint_t))
        return -1;

    msg_checkpoint_t c;
    memcpy(&c, buf, sizeof c);
    uint32_t len = ntohl(c.len);
    if (len > PROTO_MAX_CKPT || h->len != sizeof(msg_checkpoint_t) + len)
        return -1;

    /* Only the worker the job is RUNNING on may update its checkpoint: a late one from a
     * worker it already left must not overwrite newer progress. */
    uint32_t job_id = ntohl(c.job_id);
    if (!job_table_is_running_on(job_id, wid)) {
        log_line(NULL, "Ignoring stale checkpoint for Job %u from Worker %u",
                 (unsigned)job_id, (unsigned)wid);
        return 0;
    }
    checkpoint_store_put(job_id, ntohl(c.seq), buf + sizeof(msg_checkpoint_t), len);
    return 0;
}

/* MSG_DRAIN: (empty) worker entered DRAINING (Section 9). */
static int on_drain(uint32_t wid, const msg_header_t *h)
{
    if (h->len != 0)
        return -1;

    worker_table_set_draining(wid);
    log_line(NULL, "Worker %u -> DRAINING", (unsigned)wid);
    /* No kick: it can only take fewer jobs now. */
    return 0;
}

/* Route one message to its handler. Returns 0 ok, -1 protocol error, 1 drop (DEAD). */
static int handle_msg(uint32_t wid, const msg_header_t *h, const char *buf)
{
    if (h->type == MSG_HEARTBEAT)    return on_heartbeat(wid, h, buf);
    if (h->type == MSG_JOB_OUTPUT)   return on_job_output(wid, h, buf);
    if (h->type == MSG_JOB_FINISHED) return on_job_finished(wid, h, buf);
    if (h->type == MSG_JOB_STOPPED)  return on_job_stopped(wid, h, buf);
    if (h->type == MSG_JOB_STATS)    return on_job_stats(wid, h, buf);
    if (h->type == MSG_NEED_BINARY)  return on_need_binary(wid, h, buf);
    if (h->type == MSG_CACHE_REPORT) return on_cache_report(wid, h, buf);
    if (h->type == MSG_CHECKPOINT)   return on_checkpoint(wid, h, buf);
    if (h->type == MSG_DRAIN)        return on_drain(wid, h);

    log_line(NULL, "Worker %u sent unexpected message type %u, ignoring",
             (unsigned)wid, (unsigned)h->type);
    return 0;
}

/* ================================================================== */
/* Connection thread                                                   */
/* ================================================================== */

static void count_running(job_t *job, void *arg)
{
    uint32_t *ctx = arg;                     /* ctx[0] = worker id, ctx[1] = count */
    if (job->state == JOB_RUNNING && job->assigned_worker_id == ctx[0])
        ctx[1]++;
}

/* Jobs the job table still has RUNNING on this worker. */
static uint32_t running_jobs_on(uint32_t wid)
{
    uint32_t ctx[2] = { wid, 0 };
    job_table_lock();
    job_table_foreach(count_running, ctx);
    job_table_unlock();
    return ctx[1];
}

void worker_handler_run(int fd, const char *ip, const msg_worker_register_t *reg)
{
    /* A stuck worker must not block senders forever (see WORKER_SEND_TIMEOUT_SEC). */
    struct timeval tv = { .tv_sec = WORKER_SEND_TIMEOUT_SEC, .tv_usec = 0 };
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);

    /* 1. Register. */
    uint32_t wid = worker_table_add(ip, fd, reg->cores, reg->ram_mb, reg->gpus);
    if (wid == 0) {
        log_line(NULL, "ERROR: worker table full, rejecting %s", ip ? ip : "?");
        msg_error_t e;
        memset(&e, 0, sizeof e);
        e.code = (int32_t)htonl((uint32_t)ERR_BAD_REQUEST);
        snprintf(e.msg, sizeof e.msg, "Worker table full");
        net_send_msg(fd, MSG_ERROR, &e, sizeof e);   /* not in the table: send directly */
        close(fd);
        return;
    }

    /* 2. Ack through the table, so it uses the send lock like every other send. */
    msg_register_ack_t ack = { htonl(wid) };
    if (worker_table_send(wid, MSG_REGISTER_ACK, &ack, sizeof ack) == 0) {
        /* 3. Exact PDF 2B line. */
        log_line(NULL, "Worker %u connected. Cores: %u, RAM: %uMB, GPU: %u",
                 (unsigned)wid, (unsigned)reg->cores, (unsigned)reg->ram_mb,
                 (unsigned)reg->gpus);
        sched_policy_kick();                 /* new capacity: queued jobs may fit now */

        /* 4. Receive loop. Buffer on the HEAP: 64 workers x WORKER_RX_MAX on
         *    thread stacks would overflow them. */
        char *buf = malloc(WORKER_RX_MAX);
        if (!buf) {
            log_line(NULL, "ERROR: Worker %u: out of memory", (unsigned)wid);
        } else {
            msg_header_t h;
            while (net_recv_msg(fd, &h, buf, WORKER_RX_MAX) == 1) {
                int r = handle_msg(wid, &h, buf);
                if (r < 0)
                    log_line(NULL, "Worker %u: malformed message type %u, dropping",
                             (unsigned)wid, (unsigned)h.type);
                if (r != 0)                  /* -1 protocol error, 1 already DEAD */
                    break;
            }
            free(buf);
        }
    }

    /* 5. Gone. Disconnect BEFORE close: detaches fd so nobody sends to a reused number. */
    worker_info_t info;
    bool drained = worker_table_get(wid, &info) == 0 && info.draining &&
                   running_jobs_on(wid) == 0;
    int old = worker_table_disconnect(wid);
    if (old >= 0 && old != WORKER_DEAD && drained) {
        /* Section 9: a drained worker leaving is not a failure: its jobs have all
         * finished, so there is nothing to rescue. */
        log_line(NULL, "Worker %u DRAINING -> DISCONNECTED (drain complete, left the cluster)",
                 (unsigned)wid);
        cache_map_drop_worker(wid);
        sched_policy_kick();
    } else if (old >= 0 && old != WORKER_DEAD) {
        /* Same as heartbeat.c for an ALIVE -> DEAD jump: users always see SUSPECTED first. */
        if (old == WORKER_ALIVE) {
            log_line(NULL, "Worker %u -> SUSPECTED (connection lost)", (unsigned)wid);
            worker_handler_warn_users(wid, "WARNING: Worker %u SUSPECTED (missed heartbeat).",
                                      (unsigned)wid);
        }
        worker_handler_on_dead(wid, "connection lost");
    } else {
        log_line(NULL, "Worker %u connection closed", (unsigned)wid);   /* already DEAD */
    }
    close(fd);
}

/* ================================================================== */
/* DEAD handling + user warnings (shared with heartbeat.c)             */
/* ================================================================== */

/* job_table_foreach callback: collect distinct owners of RUNNING jobs on a worker. */
typedef struct {
    uint32_t worker_id;
    char     users[MAX_WARN_USERS][USERNAME_MAX_LEN + 1];
    size_t   n;
} owners_t;

static void collect_owner(job_t *job, void *arg)
{
    owners_t *o = arg;
    if (job->state != JOB_RUNNING || job->assigned_worker_id != o->worker_id)
        return;

    for (size_t i = 0; i < o->n; i++) {
        if (strcmp(o->users[i], job->user) == 0)
            return;                          /* already listed */
    }
    if (o->n == MAX_WARN_USERS)
        return;
    snprintf(o->users[o->n], sizeof o->users[o->n], "%s", job->user);
    o->n++;
}

void worker_handler_warn_users(uint32_t worker_id, const char *fmt, ...)
{
    char text[256];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(text, sizeof text, fmt, ap);
    va_end(ap);

    /* Collect owners UNDER the job table lock, notify AFTER releasing it.
     * We hold nothing of ours here, and job_table is top of the lock order. */
    owners_t o;
    memset(&o, 0, sizeof o);
    o.worker_id = worker_id;

    job_table_lock();
    job_table_foreach(collect_owner, &o);
    job_table_unlock();

    /* sched_notify is NULL-safe; client_handler's notify_event adds "[Event] ". */
    for (size_t i = 0; i < o.n; i++)
        sched_notify(o.users[i], "%s", text);
}

void worker_handler_on_dead(uint32_t worker_id, const char *why)
{
    log_line(NULL, "Worker %u -> DEAD (%s)", (unsigned)worker_id, why ? why : "");

    /* BEFORE the rescue: afterwards its jobs are no longer RUNNING on it.
     * PDF: "[Event] WARNING: Worker 1001 DEAD." */
    worker_handler_warn_users(worker_id, "WARNING: Worker %u DEAD.", (unsigned)worker_id);

    job_table_rescue(worker_id);            /* RUNNING -> LOST -> QUEUED / FAILED_PERMANENT */
    cache_map_drop_worker(worker_id);
    sched_policy_kick();
}

static int shutdown_fd(int fd, void *arg)
{
    (void)arg;
    /* Not close: worker_handler_run still owns the fd and closes it. */
    shutdown(fd, SHUT_RDWR);
    return 0;
}

void worker_handler_drop_connection(uint32_t worker_id)
{
    /* The handler's recv() then returns 0, its loop ends, disconnect() returns
     * WORKER_DEAD (already), so on_dead is NOT run twice. */
    worker_table_send_seq(worker_id, shutdown_fd, NULL);
}

/* ================================================================== */
/* Hooks for Member 3                                                  */
/* ================================================================== */

/* Everything dispatch needs, prepared BEFORE taking the send lock. */
typedef struct {
    const void        *cp_data;
    size_t             cp_len;
    msg_checkpoint_t   cp_hdr;           /* network order */
    msg_job_assign_t   assign;           /* network order */
    int                mode;             /* 0 = PATH cmd, 1 = full binary, 2 = cached */
    FILE              *bin;              /* open file for mode 1 */
    uint64_t           bin_size;
    msg_binary_ref_t   cached;           /* network order, mode 2 */
} dispatch_ctx_t;

#define MODE_PATH    0
#define MODE_BINARY  1
#define MODE_CACHED  2

/* Runs with the worker's send lock held (worker_table_send_seq): no other
 * frames can land between these. */
static int dispatch_send(int fd, void *arg)
{
    dispatch_ctx_t *d = arg;

    /* 1. Checkpoint first: ONE message = msg_checkpoint_t + data. */
    if (d->cp_len > 0) {
        size_t total = sizeof d->cp_hdr + d->cp_len;
        char *msg = malloc(total);
        if (!msg)
            return -1;
        memcpy(msg, &d->cp_hdr, sizeof d->cp_hdr);
        memcpy(msg + sizeof d->cp_hdr, d->cp_data, d->cp_len);
        int rc = net_send_msg(fd, MSG_CHECKPOINT_RESTORE, msg, (uint32_t)total);
        free(msg);
        if (rc < 0)
            return -1;
    }

    /* 2. The assignment. */
    if (net_send_msg(fd, MSG_JOB_ASSIGN, &d->assign, sizeof d->assign) < 0)
        return -1;

    /* 3. The binary, the cache reference, or nothing. */
    if (d->mode == MODE_BINARY) {
        char *chunk = malloc(BINARY_CHUNK);
        if (!chunk)
            return -1;

        /* The worker counts bytes: exactly bin_size must go out. */
        uint64_t left = d->bin_size;
        int rc = 0;
        while (left > 0) {
            size_t want = left < BINARY_CHUNK ? (size_t)left : BINARY_CHUNK;
            size_t got  = fread(chunk, 1, want, d->bin);
            if (got != want ||                           /* short read: file changed */
                net_send_msg(fd, MSG_JOB_BINARY_CHUNK, chunk, (uint32_t)got) < 0) {
                rc = -1;
                break;
            }
            left -= got;
        }
        free(chunk);
        return rc;
    }
    if (d->mode == MODE_CACHED)
        return net_send_msg(fd, MSG_JOB_BINARY_CACHED, &d->cached, sizeof d->cached);
    return 0;                                            /* MODE_PATH: nothing more */
}

int worker_handler_dispatch(uint32_t worker_id, const job_t *job,
                            const void *cp_data, size_t cp_len, uint32_t cp_seq,
                            bool send_full_binary)
{
    dispatch_ctx_t d;
    memset(&d, 0, sizeof d);
    d.cp_data = cp_data;
    d.cp_len  = cp_data ? cp_len : 0;

    /* 1. Checkpoint header (network order). */
    if (d.cp_len > PROTO_MAX_CKPT) {
        log_line(NULL, "ERROR: Job %u checkpoint too large (%zu bytes)",
                 (unsigned)job->id, d.cp_len);
        return -1;
    }
    d.cp_hdr.job_id = htonl(job->id);
    d.cp_hdr.seq    = htonl(cp_seq);  /* worker logs "will resume from checkpoint #seq" */
    d.cp_hdr.len    = htonl((uint32_t)d.cp_len);

    /* 2. Mode. */
    if (job->is_path_cmd) {
        d.mode = MODE_PATH;
    } else if (send_full_binary) {
        d.mode = MODE_BINARY;
        d.bin = fopen(job->spec.binary_path, "rb");
        if (!d.bin) {
            log_line(NULL, "ERROR: cannot open %s: %s", job->spec.binary_path, strerror(errno));
            return -1;
        }
        /* Send what is on disk now: the worker counts exactly these bytes. */
        struct stat st;
        if (fstat(fileno(d.bin), &st) != 0) {
            log_line(NULL, "ERROR: cannot stat %s: %s", job->spec.binary_path, strerror(errno));
            fclose(d.bin);
            return -1;
        }
        d.bin_size = (uint64_t)st.st_size;
        /* binary_size == 0 in JOB_ASSIGN means "cached": an empty file would leave
         * the worker waiting for a MSG_JOB_BINARY_CACHED that never comes. */
        if (d.bin_size == 0) {
            log_line(NULL, "ERROR: %s is empty, cannot dispatch Job %u",
                     job->spec.binary_path, (unsigned)job->id);
            fclose(d.bin);
            return -1;
        }
        if (job->binary_size && job->binary_size != d.bin_size)
            log_line(NULL, "WARNING: %s changed size since submit (%llu -> %llu bytes)",
                     job->spec.binary_path, (unsigned long long)job->binary_size,
                     (unsigned long long)d.bin_size);
    } else {
        d.mode = MODE_CACHED;
        d.cached.job_id = htonl(job->id);
        copy_netstr(d.cached.sha1, sizeof d.cached.sha1, job->binary_sha1, sizeof job->binary_sha1);
    }

    /* 3. Assignment (network order, see proto.h). */
    d.assign.job_id  = htonl(job->id);
    d.assign.attempt = htonl(job->attempts + 1);   /* 1-based attempt number */
    /* PATH command name, or the binary's path on the scheduler (the worker uses its
     * basename as the file name inside the job directory). */
    copy_netstr(d.assign.binary, sizeof d.assign.binary,
                job->spec.binary_path, sizeof job->spec.binary_path);
    d.assign.is_path_cmd = (uint8_t)(d.mode == MODE_PATH);
    d.assign.binary_size = util_hton64(d.mode == MODE_BINARY ? d.bin_size : 0);  /* 0 = cached */
    d.assign.ram_mb      = htonl(job->spec.ram_mb);
    d.assign.time_sec    = htonl(job->spec.time_sec);

    /* 4. Send it all under the worker's send lock. */
    int rc = worker_table_send_seq(worker_id, dispatch_send, &d);

    if (d.bin)
        fclose(d.bin);
    if (rc < 0) {
        log_line(NULL, "ERROR: dispatch of Job %u to Worker %u failed",
                 (unsigned)job->id, (unsigned)worker_id);
    } else if (d.mode == MODE_BINARY) {
        log_line(NULL, "Job %u: sent %s (%llu bytes, sha1 %.4s...) -> Worker %u",
                 (unsigned)job->id, job->spec.binary_path, (unsigned long long)d.bin_size,
                 job->binary_sha1, (unsigned)worker_id);
    } else if (d.mode == MODE_CACHED) {
        log_line(NULL, "Job %u: %s already cached (sha1 %.4s...) on Worker %u, not sending",
                 (unsigned)job->id, job->spec.binary_path, job->binary_sha1, (unsigned)worker_id);
    }
    if (rc == 0 && d.cp_len > 0)
        log_line(NULL, "Job %u: sent checkpoint #%u (%zu bytes) -> Worker %u",
                 (unsigned)job->id, (unsigned)cp_seq, d.cp_len, (unsigned)worker_id);

    /* sched_policy_tick() calls this AFTER releasing job_table_lock, so a large binary
     * transfer never delays `status` / `nodes` (Section 4A). */
    return rc;
}

int worker_handler_kill_job(uint32_t worker_id, uint32_t job_id, const char *reason)
{
    /* The hook only passes a reason: preempt.c's reasons start with "preempt" and become
     * MSG_JOB_PREEMPT; anything else (user cancel) is MSG_JOB_KILL. */
    int preempt = reason && strncmp(reason, "preempt", 7) == 0;
    uint16_t type = preempt ? MSG_JOB_PREEMPT : MSG_JOB_KILL;

    msg_job_ref_t r = { htonl(job_id) };
    int rc = worker_table_send(worker_id, type, &r, sizeof r);

    log_line(NULL, "Job %u -> %s sent to Worker %u (%s)", (unsigned)job_id,
             preempt ? "preempt" : "kill", (unsigned)worker_id, reason ? reason : "");
    return rc;
}

int worker_handler_migrate_job(uint32_t worker_id, uint32_t job_id)
{
    msg_job_ref_t r = { htonl(job_id) };
    return worker_table_send(worker_id, MSG_JOB_MIGRATE, &r, sizeof r);
}