/*
 * client_handler.c — see client_handler.h
 */
#include "scheduler/client_handler.h"
#include "scheduler/job_table.h"
#include "scheduler/sched_policy.h"
#include "scheduler/worker_table.h"
#include "common/log.h"
#include "common/net.h"

#include <arpa/inet.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

/* ================================================================== */
/* Client registry                                                     */
/* ================================================================== */

/* One connected client. `fd` is written under BOTH g_reg_lock and send_mtx,
 * and read by senders under send_mtx alone (same pattern as worker_table). */
typedef struct {
    bool            in_use;
    uint64_t        conn_id;          /* unique per connection (two "kg"s differ) */
    char            user[USERNAME_MAX_LEN + 1];
    char            ip[46];
    int             fd;               /* -1 once disconnected */
    uint32_t        following_job;    /* Section 6: 0 = not following */
    pthread_mutex_t send_mtx;
} client_slot_t;

static pthread_mutex_t g_reg_lock = PTHREAD_MUTEX_INITIALIZER;
static client_slot_t   g_clients[MAX_CLIENTS];
static uint64_t        g_next_conn = 1;

/* Add a client. Returns its slot, or NULL if full. */
static client_slot_t *reg_add(int fd, const char *ip, const char *user)
{
    /* TODO:
     *  1. lock(g_reg_lock); find the first !in_use slot; none -> unlock, return NULL.
     *  2. lock(send_mtx); s->fd = fd; unlock(send_mtx);
     *  3. in_use = true; conn_id = g_next_conn++; copy user, ip (bounded);
     *     following_job = 0.
     *  4. unlock; return s.
     *  (A slot pointer stays valid while its own handler thread runs: only
     *   reg_remove(), called by that same thread, frees it.)
     */
    (void)fd; (void)ip; (void)user;
    return NULL;
}

/* Remove a client: detach fd under its send lock (so notify_event can't write
 * to a closed / reused fd number), then free the slot. Caller closes fd after. */
static void reg_remove(client_slot_t *s)
{
    /* TODO:
     *  lock(g_reg_lock);
     *  lock(s->send_mtx); s->fd = -1; unlock(s->send_mtx);
     *  s->in_use = false; s->following_job = 0;
     *  unlock(g_reg_lock);
     */
    (void)s;
}

/* Send one frame to this client under its send lock. 0 / -1. */
static int client_send(client_slot_t *s, uint16_t type, const void *payload, uint32_t len)
{
    /* TODO:
     *  lock(s->send_mtx);
     *  rc = s->fd >= 0 ? net_send_msg(s->fd, type, payload, len) : -1;
     *  unlock(s->send_mtx); return rc;
     */
    (void)s; (void)type; (void)payload; (void)len;
    return -1;
}

static int send_text(client_slot_t *s, const char *text)
{
    /* TODO: return client_send(s, MSG_TEXT_RESP, text, (uint32_t)strlen(text)); */
    (void)s; (void)text;
    return -1;
}

static int send_error(client_slot_t *s, proto_err_t code, const char *fmt, ...)
    __attribute__((format(printf, 3, 4)));

static int send_error(client_slot_t *s, proto_err_t code, const char *fmt, ...)
{
    /* TODO:
     *  msg_error_t e; memset(&e, 0, sizeof e);
     *  e.code = (int32_t)htonl((uint32_t)code);
     *  vsnprintf(e.msg, sizeof e.msg, fmt, ap);
     *  return client_send(s, MSG_ERROR, &e, sizeof e);
     *  (The client prints "Error: <msg>" — see commands_print_reply.)
     */
    (void)s; (void)code; (void)fmt;
    return -1;
}

/* ================================================================== */
/* Requests                                                            */
/* ================================================================== */

/* `nodes` (Section 3). Answered from the worker table snapshot: no waiting. */
static int on_nodes(client_slot_t *c, const msg_header_t *h)
{
    /* TODO:
     *  1. h->len != 0 -> send_error(c, ERR_BAD_REQUEST, "bad nodes request"); return 0.
     *  2. char *text = malloc(CLIENT_TEXT_MAX);  (8 KB: heap, not stack)
     *     worker_table_format_nodes(text, CLIENT_TEXT_MAX);
     *  3. rc = send_text(c, text); free(text); return rc;
     */
    (void)c; (void)h;
    return 0;
}

/* `submit` (Section 3). */
static int on_submit(client_slot_t *c, const msg_header_t *h, const char *buf)
{
    /* TODO:
     *  1. h->len != sizeof(msg_submit_t) -> send_error(BAD_REQUEST, "bad submit"); return 0.
     *     msg_submit_t m; memcpy(&m, buf, sizeof m);
     *
     *  2. Convert + validate (never trust the client; it's a second check):
     *       binary: force m.binary[PATH_MAX_LEN-1] = '\0'; must not be empty.
     *       cores, ram_mb, time_sec = ntohl(...) must be > 0;
     *       prio = ntohl(m.prio) in 1..JOB_PRIO_MAX; gpus = ntohl(m.gpus) (0 ok).
     *     Bad -> reply MSG_SUBMIT_RESP { htonl(ERR_BAD_REQUEST), 0 } or a MSG_ERROR
     *     with the reason (pick one and make the client print it).
     *
     *  3. job_spec_t spec; memset(&spec, 0, sizeof spec);
     *     copy binary into spec.binary_path; spec.cores/ram_mb/time_sec/prio/gpus.
     *     (preemptible, group_id, depends_on_ids, cron_every_sec stay 0 until
     *      Member 3's sections add them to msg_submit_t.)
     *
     *  4. uint32_t id = 0; job_state_t st; char err[REASON_MAX_LEN] = "";
     *     proto_err_t e = job_table_submit(&spec, c->user, &id, &st, err, sizeof err);
     *     (Member 3: queue-full, PATH-vs-file detection, SHA-1, binary_size.
     *      ASK THEM: who logs "Job 7 SUBMITTED by lordz" (PDF Section 3)?
     *      If they don't, log it here when e == ERR_NONE.)
     *
     *  5. msg_submit_resp_t r = { (int32_t)htonl((uint32_t)e), htonl(id) };
     *     client_send(c, MSG_SUBMIT_RESP, &r, sizeof r);
     *     (Client prints "Job submitted / Job ID assigned: N", or "queue is
     *      full" for ERR_QUEUE_FULL — PDF Section 4A: the submit must not
     *      block and the job must not vanish silently.)
     *     If e is another error and err[0], also send_error(c, e, "%s", err).
     *
     *  6. e == ERR_NONE -> sched_policy_kick();   (sched_policy.h: kick on submit)
     */
    (void)c; (void)h; (void)buf;
    return 0;
}

/* Turn a status snapshot into text (PDF Section 3 example + later sections). */
static void format_status(const job_status_t *s, char *out, size_t len)
{
    /* TODO: build with snprintf / an append helper (copy append() from worker_table.c):
     *    [Job 1] Status: QUEUED
     *    [Job 1] User: lordz
     *    [Job 1] Assigned to: None            (or "Worker 1002" if assigned_worker_id)
     *  Add when non-empty / relevant (later sections — cheap to show now):
     *    [Job 1] Attempts: 2/3                (attempts > 0, Section 4C)
     *    [Job 1] Exit code: 1 / Signal: 11     (finished)
     *    [Job 1] Reason: <fail_reason>         (FAILED / FAILED_PERMANENT)
     *    [Job 1] RAM: <current>/<limit> MB (peak <peak>), CPU: <cpu> s, Page faults: <pf>  (5D)
     *    [Job 1] Waiting on <remaining_deps> dependencies                  (Section 8)
     *    [Job 1] Checkpoint #<seq>, <size> bytes, <age> s ago             (Section 14)
     *  PDF: "The status and nodes layouts are illustrations. What matters is
     *  that you show the same information."
     */
    (void)s; (void)out; (void)len;
}

/* `status <id>` (Section 3, 4A: answered immediately). */
static int on_status(client_slot_t *c, const msg_header_t *h, const char *buf)
{
    /* TODO:
     *  1. h->len != sizeof(msg_job_ref_t) -> BAD_REQUEST.
     *  2. id = ntohl(ref.job_id);
     *     job_status_t s; e = job_table_get_status(id, &s);
     *     e != ERR_NONE -> send_error(c, e, "Job %u not found", id); return 0.
     *  3. Owner check? The PDF says only the OWNER gets a job's EVENTS; it
     *     says nothing about status. Showing anyone's status is the simple,
     *     defensible choice (status even shows "User: <owner>").
     *  4. char *text = malloc(CLIENT_TEXT_MAX); format_status(&s, text, ...);
     *     send_text(c, text); free(text).
     */
    (void)c; (void)h; (void)buf; (void)format_status;
    return 0;
}

/* `cancel <id>` (Section 3, 5C). */
static int on_cancel(client_slot_t *c, const msg_header_t *h, const char *buf)
{
    /* TODO:
     *  1. size check; id = ntohl(ref.job_id).
     *  2. e = job_table_cancel(id, c->user);
     *     (Member 3 decides ownership -> ERR_NOT_OWNER, sends MSG_JOB_KILL via
     *      the kill hook, logs "Job 3 RUNNING -> CANCELLED (kill sent,
     *      requested by mdot)" — PDF Section 3.)
     *  3. e == ERR_NONE      -> send_text(c, "[Client] Cancel requested for Job N.")
     *                           (the state change itself arrives as an [Event])
     *     e == ERR_NO_SUCH_JOB -> send_error(c, e, "Job %u not found", id)
     *     e == ERR_NOT_OWNER   -> send_error(c, e, "Job %u belongs to another user", id)
     *     else                 -> send_error(c, e, "Cannot cancel Job %u", id)
     *  4. e == ERR_NONE -> sched_policy_kick();  (freed resources)
     */
    (void)c; (void)h; (void)buf;
    return 0;
}

/* `logs <id> [-f]` and Ctrl+C detach (Section 6 — later). */
static int on_logs(client_slot_t *c, const msg_header_t *h, const char *buf)
{
    /* TODO (Section 6, log_buffer.c):
     *  1. size check (sizeof(msg_logs_req_t)); id = ntohl(r.job_id); follow = r.follow.
     *  2. Job must exist (job_table_get_status) -> else send_error(NO_SUCH_JOB).
     *  3. Send what's in the 64 KB ring buffer so far as MSG_LOG_CHUNK(s).
     *  4. follow -> set c->following_job = id (under g_reg_lock),
     *     log_line(NULL, "Client '%s' following Job %u logs", c->user, id);  (PDF)
     *     else  -> done (maybe a MSG_TEXT_RESP "--- end of logs ---" so the
     *              client knows when to show the prompt again).
     *  Until Section 6: send_text(c, "logs: not implemented yet").
     */
    (void)c; (void)h; (void)buf;
    return 0;
}

static int on_logs_detach(client_slot_t *c, const msg_header_t *h)
{
    /* TODO (Section 6): h->len != 0 -> BAD_REQUEST; lock registry;
     *       c->following_job = 0; unlock; log "Client 'x' stopped following Job N". */
    (void)c; (void)h;
    return 0;
}

/* Route one request. Returns 0 to keep going, -1 to drop the client
 * (send failed = it's gone). Malformed requests get an error reply, not a drop. */
static int handle_request(client_slot_t *c, const msg_header_t *h, const char *buf)
{
    /* TODO:
     *  switch on h->type:
     *    MSG_NODES_REQ   -> on_nodes(c, h)
     *    MSG_SUBMIT      -> on_submit(c, h, buf)
     *    MSG_STATUS_REQ  -> on_status(c, h, buf)
     *    MSG_CANCEL_REQ  -> on_cancel(c, h, buf)
     *    MSG_LOGS_REQ    -> on_logs(c, h, buf)
     *    MSG_LOGS_DETACH -> on_logs_detach(c, h)
     *    TODO (M3/M4): migrate, crons, cancel-cron
     *    default -> send_error(c, ERR_BAD_REQUEST, "Unknown request type %u", type), 0
     */
    (void)c; (void)h; (void)buf;
    (void)on_nodes; (void)on_submit; (void)on_status; (void)on_cancel;
    (void)on_logs; (void)on_logs_detach; (void)send_text; (void)send_error;
    return 0;
}

/* ================================================================== */
/* Connection thread                                                   */
/* ================================================================== */

int client_handler_init(void)
{
    /* TODO: memset(g_clients, 0, ...); for each slot: fd = -1;
     *       pthread_mutex_init(&send_mtx, NULL) (fail -> log, return -1).
     *       Init ONCE here, never per connection (same reason as worker_table). */
    return 0;
}

void client_handler_run(int fd, const char *ip, const char *username)
{
    /* TODO:
     *  1. c = reg_add(fd, ip, username);
     *     NULL -> log "ERROR: too many clients, rejecting '<user>' from <ip>";
     *             send MSG_ERROR directly on fd ("Scheduler full"); close(fd); return.
     *
     *  2. client_send(c, MSG_LOGIN_ACK, NULL, 0) < 0 -> goto gone.
     *     log_line(NULL, "Client '%s' logged in from %s", user, ip);
     *     (Two clients with the same name are fine: PDF "Just don't reject or
     *      discard the second one". Each has its own slot + conn_id.)
     *
     *  3. Receive loop (buffer: CLIENT_RX_MAX is small -> stack is fine):
     *       char buf[CLIENT_RX_MAX]; msg_header_t h;
     *       while (net_recv_msg(fd, &h, buf, sizeof buf) == 1)
     *           if (handle_request(c, &h, buf) < 0) break;
     *     A request bigger than CLIENT_RX_MAX or with bad magic makes
     *     net_recv_msg return -1 -> the client is dropped (its framing is broken).
     *
     *  4. gone:
     *       reg_remove(c);                   // BEFORE close: detaches fd
     *       log_line(NULL, "Client '%s' disconnected", user);
     *       close(fd);
     *     (The client reconnects by itself and logs in again without a prompt.)
     */
    (void)fd; (void)ip; (void)username;
    (void)reg_add; (void)reg_remove; (void)client_send; (void)handle_request;
    (void)g_next_conn; (void)g_reg_lock; (void)g_clients;
}

/* ================================================================== */
/* Hook + Section 6 fan-out                                            */
/* ================================================================== */

void client_handler_notify_event(const char *user, const char *text)
{
    /* TODO:
     *  May be called with job_table_lock held (sched_hooks.h): touch only the
     *  registry and sockets.
     *
     *  1. Build the line once: char line[512];
     *       n = snprintf(line, sizeof line, "[Event] %s", text);
     *     (PDF lines: "[Event] Job 2 RUNNING on Worker 1001.",
     *      "[Event] WARNING: Worker 1001 DEAD." — Member 3 / worker_handler
     *      pass the text WITHOUT the "[Event] " prefix.)
     *
     *  2. For each slot i:
     *       lock(g_reg_lock);
     *       match = g_clients[i].in_use && strcmp(g_clients[i].user, user) == 0;
     *       if (match) lock(g_clients[i].send_mtx);      // registry -> send order
     *       unlock(g_reg_lock);                           // no I/O under the registry lock
     *       if (match) {
     *           if (g_clients[i].fd >= 0) net_send_msg(fd, MSG_EVENT, line, n);
     *           unlock(g_clients[i].send_mtx);
     *       }
     *     (Lock + unlock the registry per slot, so a slow client never holds
     *      it for long. A send failure is ignored here: that client's own
     *      thread notices the dead socket and cleans up.)
     *
     *  3. Also log it? Member 3 / worker_handler already log the state change;
     *     no extra log line needed.
     */
    (void)user; (void)text;
}

void client_handler_send_log_chunk(uint32_t job_id, const void *data, uint32_t len)
{
    /* TODO (Section 6): same loop as notify_event, matching
     *   in_use && following_job == job_id, sending MSG_LOG_CHUNK(data, len). */
    (void)job_id; (void)data; (void)len;
}
