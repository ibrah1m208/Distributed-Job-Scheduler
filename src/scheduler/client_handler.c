/*
 * client_handler.c — see client_handler.h
 */
#include "scheduler/client_handler.h"
#include "scheduler/job_table.h"
#include "scheduler/sched_policy.h"
#include "scheduler/worker_table.h"
#include "scheduler/log_buffer.h"
#include "scheduler/cron.h"
#include "scheduler/checkpoint_store.h"
#include "scheduler/dependencies.h"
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
#include <sys/time.h>
#include <unistd.h>

/* A client that stops reading must not stall whoever is sending to it:
 * notify_event can run with job_table_lock held, so a blocked send would
 * freeze the scheduling pass. After this long, the send fails and the
 * client is dropped (its own thread then cleans up). */
#define CLIENT_SEND_TIMEOUT_SEC  2

/* ================================================================== */
/* Client registry                                                     */
/* ================================================================== */

/* One connected client. `fd`, `in_use` and `conn_id` are written under BOTH
 * g_reg_lock and send_mtx, so senders may read them under send_mtx alone
 * (same pattern as worker_table). */
typedef struct {
    bool            in_use;
    uint64_t        conn_id;          /* unique per connection (two "kg"s differ) */
    char            user[USERNAME_MAX_LEN + 1];
    char            ip[46];
    int             fd;               /* -1 until activated, and once disconnected */
    uint32_t        following_job;    /* Section 6: 0 = not following */
    pthread_mutex_t send_mtx;
} client_slot_t;

static pthread_mutex_t g_reg_lock = PTHREAD_MUTEX_INITIALIZER;
static client_slot_t   g_clients[MAX_CLIENTS];
static uint64_t        g_next_conn = 1;

/* Reserve a slot for a client. fd stays -1 for now, so notify_event skips
 * the slot until reg_activate(): nothing may reach the client before its
 * MSG_LOGIN_ACK. Returns the slot, or NULL if full.
 * (A slot pointer stays valid while its own handler thread runs: only
 *  reg_remove(), called by that same thread, frees it.) */
static client_slot_t *reg_add(const char *ip, const char *user)
{
    pthread_mutex_lock(&g_reg_lock);

    client_slot_t *s = NULL;
    for (size_t i = 0; i < MAX_CLIENTS && !s; i++) {
        if (!g_clients[i].in_use)
            s = &g_clients[i];
    }
    if (s) {
        pthread_mutex_lock(&s->send_mtx);
        s->fd      = -1;
        s->in_use  = true;
        s->conn_id = g_next_conn++;
        pthread_mutex_unlock(&s->send_mtx);

        snprintf(s->user, sizeof s->user, "%s", user ? user : "?");
        snprintf(s->ip, sizeof s->ip, "%s", ip ? ip : "?");
        s->following_job = 0;
    }

    pthread_mutex_unlock(&g_reg_lock);
    return s;
}

/* Publish the socket: from now on replies and events can be sent. */
static void reg_activate(client_slot_t *s, int fd)
{
    pthread_mutex_lock(&g_reg_lock);
    pthread_mutex_lock(&s->send_mtx);
    s->fd = fd;
    pthread_mutex_unlock(&s->send_mtx);
    pthread_mutex_unlock(&g_reg_lock);
}

/* Remove a client: detach fd under its send lock (so notify_event can't write
 * to a closed / reused fd number), then free the slot. Caller closes fd after. */
static void reg_remove(client_slot_t *s)
{
    pthread_mutex_lock(&g_reg_lock);
    pthread_mutex_lock(&s->send_mtx);
    s->fd     = -1;
    s->in_use = false;
    pthread_mutex_unlock(&s->send_mtx);
    s->following_job = 0;
    pthread_mutex_unlock(&g_reg_lock);
}

/* One frame on s->fd. Caller holds s->send_mtx. A failed send (peer gone,
 * or stuck past CLIENT_SEND_TIMEOUT_SEC) may have left half a frame on the
 * wire, so the stream is broken: shut it down, which wakes the client's own
 * thread out of recv() so it cleans up. */
static int locked_send(client_slot_t *s, uint16_t type, const void *payload, uint32_t len)
{
    if (s->fd < 0)
        return -1;
    if (net_send_msg(s->fd, type, payload, len) < 0) {
        shutdown(s->fd, SHUT_RDWR);
        return -1;
    }
    return 0;
}

/* Send one frame to this client under its send lock. 0 / -1. */
static int client_send(client_slot_t *s, uint16_t type, const void *payload, uint32_t len)
{
    pthread_mutex_lock(&s->send_mtx);
    int rc = locked_send(s, type, payload, len);
    pthread_mutex_unlock(&s->send_mtx);
    return rc;
}

static int send_text(client_slot_t *s, const char *text)
{
    return client_send(s, MSG_TEXT_RESP, text, (uint32_t)strlen(text));
}

static int send_error(client_slot_t *s, proto_err_t code, const char *fmt, ...)
    __attribute__((format(printf, 3, 4)));

static int send_error(client_slot_t *s, proto_err_t code, const char *fmt, ...)
{
    msg_error_t e;
    memset(&e, 0, sizeof e);
    e.code = (int32_t)htonl((uint32_t)code);

    va_list ap;
    va_start(ap, fmt);
    vsnprintf(e.msg, sizeof e.msg, fmt, ap);
    va_end(ap);

    /* The client prints "Error: <msg>" (commands_print_reply). */
    return client_send(s, MSG_ERROR, &e, sizeof e);
}

/* Append formatted text at buf + *off without overflowing (same as worker_table.c).
 * Returns 0, or -1 once the buffer is full (output stays NUL-terminated). */
static int append(char *buf, size_t len, size_t *off, const char *fmt, ...)
    __attribute__((format(printf, 4, 5)));

static int append(char *buf, size_t len, size_t *off, const char *fmt, ...)
{
    if (*off >= len)
        return -1;

    va_list ap;
    va_start(ap, fmt);
    int w = vsnprintf(buf + *off, len - *off, fmt, ap);
    va_end(ap);

    if (w < 0)
        return -1;
    if ((size_t)w >= len - *off) {               /* truncated: buffer is full */
        *off = len - 1;
        return -1;
    }
    *off += (size_t)w;
    return 0;
}

/* ================================================================== */
/* Requests                                                            */
/* Each returns 0 to keep the client, -1 if a send failed (it's gone). */
/* ================================================================== */

/* `nodes` (Section 3). Answered from the worker table snapshot: no waiting. */
static int on_nodes(client_slot_t *c, const msg_header_t *h)
{
    if (h->len != 0)
        return send_error(c, ERR_BAD_REQUEST, "bad nodes request");

    char *text = malloc(CLIENT_TEXT_MAX);        /* 8 KB: heap, not stack */
    if (!text)
        return send_error(c, ERR_BAD_REQUEST, "scheduler out of memory");

    worker_table_format_nodes(text, CLIENT_TEXT_MAX);
    int rc = send_text(c, text);
    free(text);
    return rc;
}

/* Reply to a submit: the status/id pair (+ an optional note such as "WAITING on Job 1"),
 * plus the reason as an error line when it failed. */
static int submit_reply_note(client_slot_t *c, proto_err_t e, uint32_t id, const char *reason,
                             const char *note)
{
    msg_submit_resp_t r;
    memset(&r, 0, sizeof r);
    r.status = (int32_t)htonl((uint32_t)e);
    r.job_id = htonl(id);
    if (note)
        snprintf(r.note, sizeof r.note, "%s", note);
    if (client_send(c, MSG_SUBMIT_RESP, &r, sizeof r) < 0)
        return -1;
    if (e != ERR_NONE && e != ERR_QUEUE_FULL && reason && reason[0])
        return send_error(c, e, "%s", reason);
    return 0;
}

static int submit_reply(client_slot_t *c, proto_err_t e, uint32_t id, const char *reason)
{
    return submit_reply_note(c, e, id, reason, NULL);
}

/* "WAITING on Job 1" / "WAITING on Jobs 1, 2, 3" for the client's submit confirmation. */
static void waiting_note(const job_spec_t *spec, char *out, size_t len)
{
    size_t off = 0;
    append(out, len, &off, "WAITING on Job%s ", spec->depends_count == 1 ? "" : "s");
    for (uint32_t i = 0; i < spec->depends_count; i++)
        append(out, len, &off, "%s%u", i ? ", " : "", (unsigned)spec->depends_on_ids[i]);
}

/* `submit` (Section 3, plus the flags of Sections 8, 10, 12). */
static int on_submit(client_slot_t *c, const msg_header_t *h, const char *buf)
{
    if (h->len != sizeof(msg_submit_t))
        return submit_reply(c, ERR_BAD_REQUEST, 0, "bad submit request");

    msg_submit_t m;
    memcpy(&m, buf, sizeof m);

    /* Convert + validate: never trust the client (this is a second check). */
    m.binary[PATH_MAX_LEN - 1] = '\0';
    uint32_t cores = ntohl(m.cores), ram_mb = ntohl(m.ram_mb), time_sec = ntohl(m.time_sec);
    uint32_t prio  = ntohl(m.prio),  gpus   = ntohl(m.gpus);

    const char *bad = NULL;
    if (m.binary[0] == '\0')                 bad = "binary must not be empty";
    else if (cores == 0)                     bad = "-cores must be > 0";
    else if (ram_mb == 0)                    bad = "-ram must be > 0";
    else if (time_sec == 0)                  bad = "-time must be > 0";
    else if (prio < 1 || prio > JOB_PRIO_MAX) bad = "-prio must be 1-3";
    if (bad)
        return submit_reply(c, ERR_BAD_REQUEST, 0, bad);

    job_spec_t spec;
    memset(&spec, 0, sizeof spec);
    snprintf(spec.binary_path, sizeof spec.binary_path, "%s", m.binary);
    spec.cores          = cores;
    spec.ram_mb         = ram_mb;
    spec.time_sec       = time_sec;
    spec.prio           = prio;
    spec.gpus           = gpus;
    spec.group_id       = ntohl(m.group_id);
    spec.preemptible    = ntohl(m.preemptible) != 0;
    spec.cron_every_sec = ntohl(m.cron_every_sec);

    m.depends_expr[sizeof m.depends_expr - 1] = '\0';
    if (spec.cron_every_sec > 0 && m.depends_expr[0] != '\0')
        return submit_reply(c, ERR_BAD_REQUEST, 0, "Cannot combine -every with -depends-on");

    /* Section 8: resolve "1,2,g3" into job ids NOW (submit time), rejecting unknown
     * jobs / groups. dependencies_parse() reads the job table, so it needs its lock. */
    char dep_error[REASON_MAX_LEN] = "";
    job_table_lock();
    proto_err_t dep_result = dependencies_parse(m.depends_expr, spec.depends_on_ids, MAX_DEPS,
                                                &spec.depends_count, dep_error, sizeof dep_error);
    job_table_unlock();
    if (dep_result != ERR_NONE)
        return submit_reply(c, dep_result, 0, dep_error);

    /* Section 12: -every registers a template (own id numbering) and injects run #1 now. */
    if (spec.cron_every_sec > 0) {
        uint32_t template_id = 0;
        char cron_error[REASON_MAX_LEN] = "";
        proto_err_t cron_err = cron_add_template(&spec, c->user, &template_id,
                                                 cron_error, sizeof cron_error);
        if (cron_err != ERR_NONE)
            return submit_reply(c, cron_err, 0, cron_error);

        log_line(NULL, "Cron template %u (every %us, %s) SUBMITTED by %s",
                 (unsigned)template_id, (unsigned)spec.cron_every_sec, spec.binary_path, c->user);
        char reply[128];
        snprintf(reply, sizeof reply, "[Client] Cron template registered.\n"
                 "[Client] Template ID assigned: %u", (unsigned)template_id);
        sched_policy_kick();
        return send_text(c, reply);
    }

    /* Member 3: queue-full, PATH-vs-file detection, SHA-1, binary_size, WAITING state.
     * Never blocks: a full queue comes back as ERR_QUEUE_FULL (Section 4A). */
    uint32_t id = 0;
    job_state_t st = JOB_QUEUED;
    char err[REASON_MAX_LEN] = "";
    proto_err_t e = job_table_submit(&spec, c->user, &id, &st, err, sizeof err);

    char note[REASON_MAX_LEN] = "";
    if (e == ERR_NONE) {
        log_line(NULL, "Job %u SUBMITTED by %s", (unsigned)id, c->user);
        if (st == JOB_WAITING)
            waiting_note(&spec, note, sizeof note);
        else if (st == JOB_CANCELLED)
            snprintf(note, sizeof note, "CANCELLED: a dependency already failed");
    }

    /* Client prints "Job submitted / Job ID assigned: N", or "queue is full". */
    int rc = submit_reply_note(c, e, id, err, note);

    if (e == ERR_NONE)
        sched_policy_kick();                     /* sched_policy.h: kick on submit */
    return rc;
}

/* Turn a status snapshot into text (PDF Section 3 example + later sections).
 * PDF: "The status and nodes layouts are illustrations. What matters is that
 * you show the same information." */
static void format_status(const job_status_t *s, char *out, size_t len)
{
    size_t off = 0;
    unsigned id = (unsigned)s->id;
    out[0] = '\0';

    append(out, len, &off, "[Job %u] Status: %s\n", id, job_state_str(s->state));
    append(out, len, &off, "[Job %u] User: %s\n", id, s->user);
    if (s->assigned_worker_id != JOB_NO_WORKER)
        append(out, len, &off, "[Job %u] Assigned to: Worker %u\n", id, (unsigned)s->assigned_worker_id);
    else
        append(out, len, &off, "[Job %u] Assigned to: None\n", id);

    if (s->attempts > 0)                         /* Section 4C */
        append(out, len, &off, "[Job %u] Attempts: %u/%u\n", id,
               (unsigned)s->attempts, (unsigned)JOB_MAX_ATTEMPTS);

    if (s->state == JOB_COMPLETED || s->state == JOB_FAILED || s->state == JOB_FAILED_PERMANENT)
        append(out, len, &off, "[Job %u] Exit code: %d / Signal: %d\n", id,
               (int)s->exit_code, (int)s->term_signal);

    if (s->fail_reason[0])
        append(out, len, &off, "[Job %u] Reason: %s\n", id, s->fail_reason);

    if (s->state == JOB_RUNNING || s->peak_ram_mb > 0)   /* Section 5D */
        append(out, len, &off,
               "[Job %u] RAM: %u/%u MB (peak %u MB), CPU: %.1f s, Page faults: %llu\n", id,
               (unsigned)s->current_ram_mb, (unsigned)s->ram_limit_mb, (unsigned)s->peak_ram_mb,
               s->cpu_time_sec, (unsigned long long)s->page_faults);

    if (s->group_id)                             /* Section 8 */
        append(out, len, &off, "[Job %u] Group: %u\n", id, (unsigned)s->group_id);
    if (s->state == JOB_WAITING && s->remaining_deps > 0)
        append(out, len, &off, "[Job %u] Waiting on %u dependencies\n", id,
               (unsigned)s->remaining_deps);

    if (s->cron_template_id)                     /* Section 12 */
        append(out, len, &off, "[Job %u] Cron template: %u\n", id, (unsigned)s->cron_template_id);

    if (s->has_checkpoint)                       /* Section 14 */
        append(out, len, &off, "[Job %u] Checkpoint #%u, %u bytes, %.0f s ago\n", id,
               (unsigned)s->ckpt_seq, (unsigned)s->ckpt_size, s->ckpt_age_sec);
}

/* Read the msg_job_ref_t of status / cancel. 0 and *id, or -1 (wrong size). */
static int read_job_ref(const msg_header_t *h, const char *buf, uint32_t *id)
{
    if (h->len != sizeof(msg_job_ref_t))
        return -1;
    msg_job_ref_t ref;
    memcpy(&ref, buf, sizeof ref);
    *id = ntohl(ref.job_id);
    return 0;
}

/* `status <id>` (Section 3, 4A: answered immediately). */
static int on_status(client_slot_t *c, const msg_header_t *h, const char *buf)
{
    uint32_t id;
    if (read_job_ref(h, buf, &id) < 0)
        return send_error(c, ERR_BAD_REQUEST, "bad status request");

    job_status_t s;
    proto_err_t e = job_table_get_status(id, &s);
    if (e != ERR_NONE)
        return send_error(c, e, "Job %u not found", (unsigned)id);

    /* Anyone may see any job's status (the PDF only limits EVENTS to the
     * owner, and status shows "User: <owner>" anyway). */
    char *text = malloc(CLIENT_TEXT_MAX);
    if (!text)
        return send_error(c, ERR_BAD_REQUEST, "scheduler out of memory");
    format_status(&s, text, CLIENT_TEXT_MAX);
    int rc = send_text(c, text);
    free(text);
    return rc;
}

/* `cancel <id>` (Section 3, 5C). */
static int on_cancel(client_slot_t *c, const msg_header_t *h, const char *buf)
{
    uint32_t id;
    if (read_job_ref(h, buf, &id) < 0)
        return send_error(c, ERR_BAD_REQUEST, "bad cancel request");

    /* Member 3 checks ownership, sends the kill through the hook and logs
     * "Job 3 RUNNING -> CANCELLED (kill sent, requested by mdot)". */
    proto_err_t e = job_table_cancel(id, c->user);

    if (e == ERR_NONE) {
        char text[96];
        snprintf(text, sizeof text, "[Client] Cancel requested for Job %u.", (unsigned)id);
        int rc = send_text(c, text);             /* the state change arrives as an [Event] */
        sched_policy_kick();                     /* freed resources */
        return rc;
    }
    if (e == ERR_NO_SUCH_JOB)
        return send_error(c, e, "Job %u not found", (unsigned)id);
    if (e == ERR_NOT_OWNER)
        return send_error(c, e, "Job %u belongs to another user", (unsigned)id);
    return send_error(c, e, "Cannot cancel Job %u", (unsigned)id);
}


/* Subscribe a client to a job's live output (called by log_buffer_attach() with the
 * buffer lock held). Leaves the client's send lock HELD, so the snapshot goes out before
 * any live chunk; on_logs() releases it. */
typedef struct {
    client_slot_t *c;
    uint32_t       job_id;
} follow_attach_t;

static void follow_attach_cb(void *arg)
{
    follow_attach_t *a = arg;
    pthread_mutex_lock(&g_reg_lock);
    a->c->following_job = a->job_id;
    pthread_mutex_unlock(&g_reg_lock);
    pthread_mutex_lock(&a->c->send_mtx);
}

/* End this client's follow of job_id (if still following it) with MSG_LOG_FOLLOW_END. */
static int end_follow_one(client_slot_t *c, uint32_t job_id)
{
    pthread_mutex_lock(&g_reg_lock);
    bool match = c->following_job == job_id;
    if (match) {
        c->following_job = 0;
        pthread_mutex_lock(&c->send_mtx);
    }
    pthread_mutex_unlock(&g_reg_lock);
    if (!match)
        return 0;

    msg_job_ref_t ref = { htonl(job_id) };
    int rc = locked_send(c, MSG_LOG_FOLLOW_END, &ref, sizeof ref);
    pthread_mutex_unlock(&c->send_mtx);
    return rc;
}

/* `logs <job_id>` and `logs <job_id> -f` (Section 6). */
static int on_logs(client_slot_t *c, const msg_header_t *h, const char *buf)
{
    if (h->len != sizeof(msg_logs_req_t))
        return send_error(c, ERR_BAD_REQUEST, "Invalid logs request");

    msg_logs_req_t req;
    memcpy(&req, buf, sizeof req);
    uint32_t job_id = ntohl(req.job_id);
    bool     follow = req.follow != 0;

    job_status_t status;
    proto_err_t err = job_table_get_status(job_id, &status);
    if (err != ERR_NONE)
        return send_error(c, err, "Job %u not found", (unsigned)job_id);

    /* Room for the 64 KB of retained output plus the footer. Heap: thread stacks are small. */
    static const char footer[] = "-- End of logs --";
    size_t cap = LOG_BUFFER_BYTES + sizeof footer + 64;
    char *out = malloc(cap);
    if (!out)
        return send_error(c, ERR_BAD_REQUEST, "scheduler out of memory");

    if (!follow) {
        /* One text reply, so the client prints it in one piece. */
        size_t n = log_buffer_snapshot(job_id, out, LOG_BUFFER_BYTES);
        if (n == 0)
            n = (size_t)snprintf(out, cap, "(no output yet)\n");
        else if (out[n - 1] != '\n')
            out[n++] = '\n';
        memcpy(out + n, footer, sizeof footer - 1);
        n += sizeof footer - 1;
        int rc = client_send(c, MSG_TEXT_RESP, out, (uint32_t)n);
        free(out);
        return rc;
    }

    /* Follow: snapshot + subscribe atomically, then send the snapshot while still holding
     * our send lock (taken in follow_attach_cb) so live chunks queue up behind it. */
    follow_attach_t a = { c, job_id };
    size_t total = log_buffer_attach(job_id, out, LOG_BUFFER_BYTES, follow_attach_cb, &a);
    int rc = 0;
    for (size_t off = 0; off < total && rc == 0;) {
        uint32_t n = (total - off > PROTO_OUT_CHUNK) ? PROTO_OUT_CHUNK : (uint32_t)(total - off);
        rc = locked_send(c, MSG_LOG_CHUNK, out + off, n);
        off += n;
    }
    pthread_mutex_unlock(&c->send_mtx);
    free(out);
    if (rc < 0)
        return -1;

    log_line(NULL, "Client '%s' following Job %u logs", c->user, (unsigned)job_id);

    /* Already finished (or finished while we subscribed): end the follow right away. */
    if (job_table_get_status(job_id, &status) == ERR_NONE && job_state_is_terminal(status.state))
        return end_follow_one(c, job_id);
    return 0;
}

static int on_logs_detach(client_slot_t *c, const msg_header_t *h)
{
    if (h->len != 0)
        return send_error(c, ERR_BAD_REQUEST, "bad logs detach request");

    pthread_mutex_lock(&g_reg_lock);
    uint32_t was = c->following_job;
    c->following_job = 0;
    pthread_mutex_unlock(&g_reg_lock);

    if (was)
        log_line(NULL, "Client '%s' stopped following Job %u", c->user, (unsigned)was);
    return 0;
}


/* migrate <job_id> */
static int on_migrate(client_slot_t *c,
                      const msg_header_t *h,
                      const char *buf)
{
    uint32_t job_id;

    if (read_job_ref(h, buf, &job_id) < 0)
        return send_error(c, ERR_BAD_REQUEST,
                          "Invalid migrate request");

    char msg[REASON_MAX_LEN] = "";

    proto_err_t err =
        checkpoint_store_migrate(
            job_id, c->user,
            msg, sizeof msg);

    if (err != ERR_NONE)
        return send_error(c, err, "%s", msg);

    /* The job is requeued (and a pass kicked) once its worker reports STOP_MIGRATED. */
    return send_text(c, msg);
}

/* crons */
static int on_crons(client_slot_t *c,
                    const msg_header_t *h)
{
    if (h->len != 0)
        return send_error(c, ERR_BAD_REQUEST,
                          "Invalid crons request");

    char text[CLIENT_TEXT_MAX];

    cron_list_templates(text, sizeof text);

    return send_text(c, text);
}

/* cancel-cron <template_id> */
static int on_cancel_cron(client_slot_t *c,
                          const msg_header_t *h,
                          const char *buf)
{
    uint32_t template_id;

    if (read_job_ref(h, buf,
                     &template_id) < 0)
        return send_error(c, ERR_BAD_REQUEST,
                          "Invalid cancel-cron request");

    char err_msg[REASON_MAX_LEN] = "";

    proto_err_t err =
        cron_cancel_template(
            template_id,
            c->user,
            err_msg,
            sizeof err_msg);

    if (err != ERR_NONE)
        return send_error(c, err,
                          "%s", err_msg);

    char reply[128];

    snprintf(reply, sizeof reply,
             "[Client] Cron template %u cancelled (already queued or running copies are left alone).",
             (unsigned)template_id);
    log_line(NULL, "Cron template %u CANCELLED by %s", (unsigned)template_id, c->user);

    return send_text(c, reply);
}


/* Route one request. Returns 0 to keep going, -1 to drop the client
 * (send failed = it's gone). Malformed requests get an error reply, not a drop. */
static int handle_request(client_slot_t *c, const msg_header_t *h, const char *buf)
{
    int rc;
    if (h->type == MSG_NODES_REQ)        rc = on_nodes(c, h);
    else if (h->type == MSG_SUBMIT)      rc = on_submit(c, h, buf);
    else if (h->type == MSG_STATUS_REQ)  rc = on_status(c, h, buf);
    else if (h->type == MSG_CANCEL_REQ)  rc = on_cancel(c, h, buf);
    else if (h->type == MSG_LOGS_REQ)    rc = on_logs(c, h, buf);
    else if (h->type == MSG_LOGS_DETACH) rc = on_logs_detach(c, h);
    else if (h->type == MSG_MIGRATE_REQ)
        rc = on_migrate(c, h, buf);
    else if (h->type == MSG_CRONS_REQ)
        rc = on_crons(c, h);
    else if (h->type == MSG_CANCEL_CRON_REQ)
        rc = on_cancel_cron(c, h, buf);
    else
        rc = send_error(c, ERR_BAD_REQUEST, "Unknown request type %u", (unsigned)h->type);

    return rc < 0 ? -1 : 0;
}

/* ================================================================== */
/* Connection thread                                                   */
/* ================================================================== */

int client_handler_init(void)
{
    memset(g_clients, 0, sizeof g_clients);

    /* Init ONCE here, never per connection (same reason as worker_table). */
    for (size_t i = 0; i < MAX_CLIENTS; i++) {
        g_clients[i].fd = -1;
        if (pthread_mutex_init(&g_clients[i].send_mtx, NULL) != 0) {
            log_line(NULL, "ERROR: client registry: cannot init send mutex");
            return -1;
        }
    }
    return 0;
}

void client_handler_run(int fd, const char *ip, const char *username)
{
    const char *user = username ? username : "?";

    /* A stuck client must not block senders forever (see CLIENT_SEND_TIMEOUT_SEC). */
    struct timeval tv = { .tv_sec = CLIENT_SEND_TIMEOUT_SEC, .tv_usec = 0 };
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);

    /* 1. Reserve a slot (not visible to notify_event yet). */
    client_slot_t *c = reg_add(ip, user);
    if (!c) {
        log_line(NULL, "ERROR: too many clients, rejecting '%s' from %s", user, ip ? ip : "?");
        msg_error_t e;
        memset(&e, 0, sizeof e);
        e.code = (int32_t)htonl((uint32_t)ERR_BAD_REQUEST);
        snprintf(e.msg, sizeof e.msg, "Scheduler full");
        net_send_msg(fd, MSG_ERROR, &e, sizeof e);   /* not registered: send directly */
        close(fd);
        return;
    }

    /* 2. ACK first, directly on fd: nobody else can send to it yet, so it is
     *    guaranteed to be the first frame the client sees. Then publish the fd. */
    if (net_send_msg(fd, MSG_LOGIN_ACK, NULL, 0) == 0) {
        reg_activate(c, fd);
        /* Two clients with the same name are fine (PDF: "Just don't reject or
         * discard the second one"): each has its own slot + conn_id. */
        log_line(NULL, "Client '%s' logged in from %s", user, ip ? ip : "?");

        /* 3. Receive loop. CLIENT_RX_MAX is small: the stack is fine.
         *    Too big or bad magic -> net_recv_msg returns -1 -> client dropped. */
        char buf[CLIENT_RX_MAX];
        msg_header_t h;
        while (net_recv_msg(fd, &h, buf, sizeof buf) == 1) {
            if (handle_request(c, &h, buf) < 0)
                break;
        }
    }

    /* 4. Gone. reg_remove BEFORE close: detaches fd. The client reconnects
     *    by itself and logs in again without a prompt. */
    reg_remove(c);
    log_line(NULL, "Client '%s' disconnected", user);
    close(fd);
}

/* ================================================================== */
/* Hook + Section 6 fan-out                                            */
/* ================================================================== */

/* Send one frame to every client that matches.
 * The registry lock is held only to test the match and note the slot's
 * conn_id; it is released BEFORE waiting for the client's send lock. So a
 * client whose own thread is stuck mid-send (up to CLIENT_SEND_TIMEOUT_SEC)
 * only delays its own events, never everyone else's, logins or disconnects.
 * Under the send lock, conn_id is checked again: if the slot was freed or
 * reused in between, that event is not sent to the newcomer.
 * A send failure shuts that client down (locked_send); its thread cleans up. */
static void fan_out(bool (*match)(const client_slot_t *s, const void *key), const void *key,
                    uint16_t type, const void *payload, uint32_t len)
{
    for (size_t i = 0; i < MAX_CLIENTS; i++) {
        client_slot_t *s = &g_clients[i];

        pthread_mutex_lock(&g_reg_lock);
        bool hit = s->in_use && match(s, key);
        uint64_t conn = s->conn_id;
        pthread_mutex_unlock(&g_reg_lock);

        if (!hit)
            continue;

        pthread_mutex_lock(&s->send_mtx);
        if (s->in_use && s->conn_id == conn)     /* still the same connection */
            locked_send(s, type, payload, len);
        pthread_mutex_unlock(&s->send_mtx);
    }
}

static bool match_user(const client_slot_t *s, const void *key)
{
    return strcmp(s->user, (const char *)key) == 0;
}

static bool match_following(const client_slot_t *s, const void *key)
{
    return s->following_job != 0 && s->following_job == *(const uint32_t *)key;
}

void client_handler_notify_event(const char *user, const char *text)
{
    /* May be called with job_table_lock held (sched_hooks.h): touches only
     * the registry and sockets. */
    if (!user || !text)
        return;

    /* Callers should pass the text WITHOUT the prefix ("Job 2 RUNNING on Worker 1001."),
     * but if one already starts with "[Event]", send it as-is: never "[Event] [Event] ...". */
    char line[512];
    int n = strncmp(text, "[Event]", 7) == 0
            ? snprintf(line, sizeof line, "%s", text)
            : snprintf(line, sizeof line, "[Event] %s", text);
    if (n < 0)
        return;
    if ((size_t)n >= sizeof line)
        n = (int)sizeof line - 1;                /* truncated */

    fan_out(match_user, user, MSG_EVENT, line, (uint32_t)n);
    /* No extra log: Member 3 / worker_handler already log the state change. */
}

void client_handler_send_log_chunk(uint32_t job_id, const void *data, uint32_t len)
{
    /* Section 6: every client following job_id with `logs <id> -f`. */
    if (job_id == 0 || !data || len == 0)
        return;
    fan_out(match_following, &job_id, MSG_LOG_CHUNK, data, len);
}


void client_handler_finish_follow(uint32_t job_id)
{
    /* hooks.job_terminal: may be called with job_table_lock held, touches only the
     * registry and sockets. */
    if (job_id == 0)
        return;
    for (size_t i = 0; i < MAX_CLIENTS; i++) {
        client_slot_t *c = &g_clients[i];
        pthread_mutex_lock(&g_reg_lock);
        bool hit = c->in_use && c->following_job == job_id;
        pthread_mutex_unlock(&g_reg_lock);
        if (hit)
            end_follow_one(c, job_id);
    }
}
