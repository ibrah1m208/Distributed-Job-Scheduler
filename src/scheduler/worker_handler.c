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
#include "common/log.h"
#include "common/net.h"

#include <arpa/inet.h>
#include <errno.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

/* ================================================================== */
/* Helpers                                                             */
/* ================================================================== */

/* 64-bit network <-> host. htonl only does 32 bits, and htobe64 isn't on macOS. */
static uint64_t hton64(uint64_t v)
{
    /* TODO: return ((uint64_t)htonl((uint32_t)v) << 32) | htonl((uint32_t)(v >> 32));
     *       (on a big-endian host htonl is a no-op and this still works: check it!
     *        Simpler portable version: if (htonl(1) == 1) return v; else swap.) */
    return v;
}
static uint64_t ntoh64(uint64_t v) { return hton64(v); }   /* same operation */

/* Copy a fixed-size string field from the network and force NUL termination. */
static void copy_netstr(char *dst, size_t dst_len, const char *src, size_t src_len)
{
    /* TODO: n = min(dst_len - 1, src_len); memcpy(dst, src, n); dst[n] = '\0';
     *       then cut at the first '\0' (memchr) — the field is NUL-padded. */
    (void)dst; (void)dst_len; (void)src; (void)src_len;
}

/* ================================================================== */
/* Incoming messages (one function per type; all in HOST order after) */
/* Every handler first checks h->len against the expected size and     */
/* returns -1 on a mismatch = protocol error = drop the worker.        */
/* ================================================================== */

/* MSG_HEARTBEAT: msg_heartbeat_t + N * msg_job_telemetry_t.
 * Returns 0 ok, -1 protocol error, 1 = worker is already DEAD -> drop it. */
static int on_heartbeat(uint32_t wid, const msg_header_t *h, const char *buf)
{
    /* TODO:
     *  1. h->len < sizeof(msg_heartbeat_t), or
     *     (h->len - sizeof(msg_heartbeat_t)) % sizeof(msg_job_telemetry_t) != 0  -> -1.
     *  2. hb = (const msg_heartbeat_t *)buf;
     *     old = worker_table_on_heartbeat(wid, ntohl(hb->cpu_load_pct), ntohl(hb->running_jobs));
     *     old == WORKER_DEAD      -> return 1 (jobs already rescued; drop so it re-registers)
     *     old == WORKER_SUSPECTED -> log_line(NULL, "Worker %u -> ALIVE (heartbeat resumed)", wid);
     *  3. For each telemetry entry t (memcpy it out: buf may be unaligned):
     *       job_table_on_telemetry(ntohl(t.job_id), ntoh64(t.rss_kb), ntoh64(t.peak_rss_kb),
     *                              ntoh64(t.page_faults), ntoh64(t.cpu_ms));
     *  4. sched_policy_kick();   (sched_policy.h: kick on heartbeat)
     *  5. return 0.
     */
    (void)wid; (void)h; (void)buf;
    return 0;
}

/* MSG_JOB_OUTPUT: msg_job_output_t + raw bytes. */
static int on_job_output(uint32_t wid, const msg_header_t *h, const char *buf)
{
    /* TODO:
     *  1. h->len < sizeof(msg_job_output_t) -> -1.
     *  2. job_id = ntohl(...); data = buf + sizeof(msg_job_output_t);
     *     n = h->len - sizeof(msg_job_output_t);
     *  3. TODO (Section 6, log_buffer.c): log_buffer_append(job_id, data, n);
     *     which also fans it out to clients following with `logs -f`.
     *     Until then: ignore (or debug-log the byte count).
     */
    (void)wid; (void)h; (void)buf;
    return 0;
}

/* MSG_JOB_FINISHED: msg_job_finished_t (COMPLETED or FAILED, reason = diagnosis). */
static int on_job_finished(uint32_t wid, const msg_header_t *h, const char *buf)
{
    /* TODO:
     *  1. h->len != sizeof(msg_job_finished_t) -> -1.
     *  2. copy the struct out; reason via copy_netstr.
     *  3. job_table_on_finished(ntohl(job_id), (int32_t)ntohl(exit_code),
     *                           (int32_t)ntohl(term_signal), reason);
     *     (Member 3 releases the worker's resources, logs the state change,
     *      sends the [Event] to the owner.)
     *  4. sched_policy_kick();   (freed resources -> try to place queued jobs)
     */
    (void)wid; (void)h; (void)buf;
    return 0;
}

/* MSG_JOB_STOPPED: msg_job_stopped_t (cancelled / preempted / migrated / rejected). */
static int on_job_stopped(uint32_t wid, const msg_header_t *h, const char *buf)
{
    /* TODO: size check; job_table_on_stopped(ntohl(job_id), ntohl(kind), reason);
     *       sched_policy_kick(). */
    (void)wid; (void)h; (void)buf;
    return 0;
}

/* MSG_JOB_STATS: msg_job_stats_t, sent just before the job's final message. */
static int on_job_stats(uint32_t wid, const msg_header_t *h, const char *buf)
{
    /* TODO: size check; job_table_on_stats(ntohl(job_id), ntoh64(peak_rss_kb),
     *                                      ntoh64(cpu_ms), ntoh64(page_faults)); */
    (void)wid; (void)h; (void)buf;
    return 0;
}

/* MSG_NEED_BINARY: msg_binary_ref_t (worker's cached copy vanished, Section 13). */
static int on_need_binary(uint32_t wid, const msg_header_t *h, const char *buf)
{
    /* TODO: size check; sha1 via copy_netstr (PROTO_SHA1_HEX);
     *       job_table_on_need_binary(ntohl(job_id), wid, sha1);
     *       (Member 3 re-dispatches with send_full_binary = true, no attempt used.) */
    (void)wid; (void)h; (void)buf;
    return 0;
}

/* MSG_CACHE_REPORT: msg_cache_report_t + count * char[PROTO_SHA1_HEX]. */
static int on_cache_report(uint32_t wid, const msg_header_t *h, const char *buf)
{
    /* TODO:
     *  1. h->len < sizeof(msg_cache_report_t) -> -1.
     *     count = ntohl(r->count);
     *     h->len != sizeof(msg_cache_report_t) + count * PROTO_SHA1_HEX -> -1.
     *     (Watch for overflow: check count <= (WORKER_RX_MAX / PROTO_SHA1_HEX) first.)
     *  2. hashes = (const char (*)[SHA1_HEX_LEN])(buf + sizeof(msg_cache_report_t));
     *     (PROTO_SHA1_HEX == SHA1_HEX_LEN == 41: add a _Static_assert for it.)
     *     Force every entry's [40] to '\0' first (network data) — copy into a
     *     malloc'd array if you don't want to write into buf.
     *  3. cache_map_set_all(wid, hashes, count);
     */
    (void)wid; (void)h; (void)buf;
    return 0;
}

/* MSG_CHECKPOINT: msg_checkpoint_t + data (Section 14). */
static int on_checkpoint(uint32_t wid, const msg_header_t *h, const char *buf)
{
    /* TODO:
     *  1. h->len < sizeof(msg_checkpoint_t) -> -1.
     *     len = ntohl(c->len); len > PROTO_MAX_CKPT or
     *     h->len != sizeof(msg_checkpoint_t) + len -> -1.
     *  2. checkpoint_store_put(ntohl(c->job_id), ntohl(c->seq),
     *                          buf + sizeof(msg_checkpoint_t), len);
     */
    (void)wid; (void)h; (void)buf;
    return 0;
}

/* MSG_DRAIN: (empty) worker entered DRAINING (Section 9). */
static int on_drain(uint32_t wid, const msg_header_t *h)
{
    /* TODO: h->len != 0 -> -1; worker_table_set_draining(wid);
     *       log_line(NULL, "Worker %u -> DRAINING", wid);
     *       (no kick needed: it can only take fewer jobs now) */
    (void)wid; (void)h;
    return 0;
}

/* ================================================================== */
/* Connection thread                                                   */
/* ================================================================== */

void worker_handler_run(int fd, const char *ip, const msg_worker_register_t *reg)
{
    /* TODO:
     *  1. Register:
     *       wid = worker_table_add(ip, fd, reg->cores, reg->ram_mb, reg->gpus);
     *       wid == 0 -> log "ERROR: worker table full, rejecting <ip>",
     *                   optionally send MSG_ERROR, close(fd), return.
     *
     *  2. Ack (through the table, so it uses the send lock like every other send):
     *       msg_register_ack_t ack = { htonl(wid) };
     *       if (worker_table_send(wid, MSG_REGISTER_ACK, &ack, sizeof ack) < 0) -> goto gone;
     *
     *  3. log_line(NULL, "Worker %u connected. Cores: %u, RAM: %uMB, GPU: %u",
     *              wid, reg->cores, reg->ram_mb, reg->gpus);       (exact PDF 2B line)
     *     sched_policy_kick();   (new capacity: queued jobs may fit now)
     *
     *  4. Receive loop. One buffer per thread on the HEAP (64 workers x
     *     WORKER_RX_MAX on thread stacks would overflow them):
     *       char *buf = malloc(WORKER_RX_MAX);  (NULL -> goto gone)
     *       msg_header_t h;
     *       while (net_recv_msg(fd, &h, buf, WORKER_RX_MAX) == 1) {
     *           int r;
     *           switch (h.type) {
     *           case MSG_HEARTBEAT:    r = on_heartbeat(wid, &h, buf);    break;
     *           case MSG_JOB_OUTPUT:   r = on_job_output(wid, &h, buf);   break;
     *           case MSG_JOB_FINISHED: r = on_job_finished(wid, &h, buf); break;
     *           case MSG_JOB_STOPPED:  r = on_job_stopped(wid, &h, buf);  break;
     *           case MSG_JOB_STATS:    r = on_job_stats(wid, &h, buf);    break;
     *           case MSG_NEED_BINARY:  r = on_need_binary(wid, &h, buf);  break;
     *           case MSG_CACHE_REPORT: r = on_cache_report(wid, &h, buf); break;
     *           case MSG_CHECKPOINT:   r = on_checkpoint(wid, &h, buf);   break;
     *           case MSG_DRAIN:        r = on_drain(wid, &h);             break;
     *           default:
     *               log_line(NULL, "Worker %u sent unexpected message type %u, ignoring", ...);
     *               r = 0;
     *           }
     *           if (r != 0) {   // -1 protocol error, 1 already DEAD
     *               if (r < 0) log_line(NULL, "Worker %u: malformed message type %u, dropping", ...);
     *               break;
     *           }
     *       }
     *       free(buf);
     *
     *  5. gone:
     *       old = worker_table_disconnect(wid);       // BEFORE close: detaches fd
     *       if (old >= 0 && old != WORKER_DEAD)
     *           worker_handler_on_dead(wid, "connection lost");
     *       else
     *           log_line(NULL, "Worker %u connection closed", wid);   // already DEAD
     *       close(fd);
     */
    (void)fd; (void)ip; (void)reg;
    (void)on_heartbeat; (void)on_job_output; (void)on_job_finished; (void)on_job_stopped;
    (void)on_job_stats; (void)on_need_binary; (void)on_cache_report; (void)on_checkpoint;
    (void)on_drain; (void)ntoh64; (void)copy_netstr;
}

/* ================================================================== */
/* DEAD handling + user warnings (shared with heartbeat.c)             */
/* ================================================================== */

/* job_table_foreach callback: collect distinct owners of RUNNING jobs on a worker. */
typedef struct {
    uint32_t worker_id;
    char     users[64][USERNAME_MAX_LEN + 1];
    size_t   n;
} owners_t;

static void collect_owner(job_t *job, void *arg)
{
    /* TODO:
     *  owners_t *o = arg;
     *  if (job->state != JOB_RUNNING || job->assigned_worker_id != o->worker_id) return;
     *  skip if job->user is already in o->users (strcmp loop); skip if o->n == 64;
     *  else copy it in, o->n++.
     */
    (void)job; (void)arg;
}

void worker_handler_warn_users(uint32_t worker_id, const char *fmt, ...)
{
    /* TODO:
     *  1. Format the text: char text[256]; vsnprintf(text, ..., fmt, ap).
     *  2. Collect owners UNDER the job table lock, notify AFTER releasing it:
     *       owners_t o = { .worker_id = worker_id };
     *       job_table_lock(); job_table_foreach(collect_owner, &o); job_table_unlock();
     *  3. for each user: sched_notify(o.users[i], "%s", text);
     *     (sched_notify is NULL-safe and goes through hooks->notify_event,
     *      i.e. client_handler.c, which adds the "[Event] " prefix or not —
     *      agree on that with yourself in client_handler.)
     *  Lock rule: we hold nothing of ours when taking job_table_lock (top of the order).
     */
    (void)worker_id; (void)fmt; (void)collect_owner;
}

void worker_handler_on_dead(uint32_t worker_id, const char *why)
{
    /* TODO, in this order:
     *  1. log_line(NULL, "Worker %u -> DEAD (%s)", worker_id, why);       (Section 7)
     *  2. worker_handler_warn_users(worker_id, "WARNING: Worker %u DEAD.", worker_id);
     *     BEFORE the rescue: afterwards its jobs are no longer RUNNING on it.
     *     (PDF: "[Event] WARNING: Worker 1001 DEAD.")
     *  3. job_table_rescue(worker_id);   (Member 3: RUNNING -> LOST -> QUEUED / FAILED_PERMANENT,
     *                                     releases resources, sends the job events)
     *  4. cache_map_drop_worker(worker_id);
     *  5. sched_policy_kick();
     */
    (void)worker_id; (void)why;
}

static int shutdown_fd(int fd, void *arg)
{
    (void)arg;
    /* TODO: shutdown(fd, SHUT_RDWR); return 0;
     *       (Not close: worker_handler_run still owns the fd and closes it.) */
    (void)fd;
    return 0;
}

void worker_handler_drop_connection(uint32_t worker_id)
{
    /* TODO: worker_table_send_seq(worker_id, shutdown_fd, NULL);
     *       The handler's recv() then returns 0, its loop ends, disconnect()
     *       returns WORKER_DEAD (already), so on_dead is NOT run twice. */
    (void)worker_id; (void)shutdown_fd;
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

/* Runs with the worker's send lock held (worker_table_send_seq). */
static int dispatch_send(int fd, void *arg)
{
    /* TODO:
     *  dispatch_ctx_t *d = arg;
     *  1. Checkpoint first (if d->cp_len > 0): ONE message =
     *       header + msg_checkpoint_t + data. net_send_msg takes one buffer, so
     *       either malloc(sizeof hdr + cp_len) and memcpy both in, or add a
     *       net_send_msg2(fd, type, a, alen, b, blen) helper to net.c.
     *       type MSG_CHECKPOINT_RESTORE.
     *  2. net_send_msg(fd, MSG_JOB_ASSIGN, &d->assign, sizeof d->assign).
     *  3. mode 1: read d->bin in BINARY_CHUNK pieces (fread into a malloc'd
     *             buffer), net_send_msg(fd, MSG_JOB_BINARY_CHUNK, chunk, n) each;
     *             total sent must equal d->bin_size (the worker counts bytes),
     *             a short read -> return -1.
     *     mode 2: net_send_msg(fd, MSG_JOB_BINARY_CACHED, &d->cached, sizeof d->cached).
     *     mode 0: nothing.
     *  Any send failure -> return -1.
     */
    (void)fd; (void)arg;
    return -1;
}

int worker_handler_dispatch(uint32_t worker_id, const job_t *job,
                            const void *cp_data, size_t cp_len, bool send_full_binary)
{
    /* TODO:
     *  dispatch_ctx_t d = {0}; d.cp_data = cp_data; d.cp_len = cp_len;
     *
     *  1. Checkpoint header (network order):
     *       cp_len > PROTO_MAX_CKPT -> log, return -1.
     *       d.cp_hdr.job_id = htonl(job->id); d.cp_hdr.len = htonl(cp_len);
     *       d.cp_hdr.seq = 0;   // ASK MEMBER 3: the hook doesn't pass seq.
     *                           // Either add it to the hook, or the worker ignores it.
     *
     *  2. Mode:
     *       job->is_path_cmd      -> mode 0
     *       else send_full_binary -> mode 1: d.bin = fopen(job->spec.binary_path, "rb");
     *                                 NULL -> log "cannot open <path>: <err>", return -1;
     *                                 d.bin_size = job->binary_size, or if that is 0,
     *                                 fseek/ftell (ASK MEMBER 3 whether it's set at submit).
     *       else                  -> mode 2: d.cached.job_id = htonl(job->id);
     *                                 copy job->binary_sha1 into d.cached.sha1.
     *
     *  3. Assign (network order), see proto.h:
     *       job_id = htonl(job->id); attempt = htonl(job->attempts + 1);  // confirm with M3
     *       binary = the PATH command name (mode 0) or the file's path/basename;
     *       is_path_cmd = mode == 0;
     *       binary_size = hton64(mode == 1 ? d.bin_size : 0);   // 0 = "you have it cached"
     *       ram_mb = htonl(job->spec.ram_mb); time_sec = htonl(job->spec.time_sec);
     *
     *  4. rc = worker_table_send_seq(worker_id, dispatch_send, &d);
     *  5. if (d.bin) fclose(d.bin);
     *  6. rc < 0 -> log_line(NULL, "ERROR: dispatch of Job %u to Worker %u failed", ...);
     *     return rc.
     *
     *  NOTE (raise with Member 3): this hook runs while they hold job_table_lock,
     *  and mode 1 sends a whole binary over the network. Every `status` waits
     *  for that. Fine for small binaries; for big ones, dispatch should happen
     *  after the job lock is released.
     */
    (void)worker_id; (void)job; (void)cp_data; (void)cp_len; (void)send_full_binary;
    (void)dispatch_send; (void)hton64;
    return -1;
}

int worker_handler_kill_job(uint32_t worker_id, uint32_t job_id, const char *reason)
{
    /* TODO:
     *  1. sched_hooks.h says this hook sends MSG_JOB_KILL *or* MSG_JOB_PREEMPT,
     *     but only passes a reason string. Until Member 3 adds a flag, decide
     *     by the reason:  reason && strncmp(reason, "preempt", 7) == 0
     *       -> MSG_JOB_PREEMPT, else MSG_JOB_KILL.     *** CONFIRM WITH MEMBER 3 ***
     *  2. msg_job_ref_t r = { htonl(job_id) };
     *     rc = worker_table_send(worker_id, type, &r, sizeof r);
     *  3. log_line(NULL, "Job %u -> kill sent to Worker %u (%s)", job_id, worker_id, reason ? reason : "");
     *     (Member 3 logs the job state change itself; keep this one short or drop it.)
     *  4. return rc.
     */
    (void)worker_id; (void)job_id; (void)reason;
    return -1;
}

int worker_handler_migrate_job(uint32_t worker_id, uint32_t job_id)
{
    /* TODO: msg_job_ref_t r = { htonl(job_id) };
     *       return worker_table_send(worker_id, MSG_JOB_MIGRATE, &r, sizeof r); */
    (void)worker_id; (void)job_id;
    return -1;
}
