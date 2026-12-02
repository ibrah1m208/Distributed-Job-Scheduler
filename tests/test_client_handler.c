/* tests/test_client_handler.c — test for scheduler/client_handler.c
 *
 * Build (from project root):
 *   gcc -Wall -Wextra -std=gnu11 -pthread -Iinclude \
 *       tests/test_client_handler.c src/scheduler/client_handler.c \
 *       src/common/net.c src/common/log.c -o test_client_handler
 *   ./test_client_handler          (takes ~5 s: one test waits for the 2 s send timeout)
 *
 * - Member 3's job_table_submit / _get_status / _cancel, sched_policy_kick and
 *   worker_table_format_nodes are replaced by STUBS below that record what
 *   client_handler passed and return what the test chose.
 *   Don't link job_table.c, sched_policy.c or worker_table.c.
 *
 * The test plays the CLIENT over socketpairs: client_handler_run() runs in a
 * thread on one end, the test reads/writes framed messages on the other.
 */
#include "scheduler/client_handler.h"
#include "scheduler/job_table.h"
#include "scheduler/sched_policy.h"
#include "scheduler/worker_table.h"
#include "scheduler/dependencies.h"
#include "scheduler/cron.h"
#include "scheduler/log_buffer.h"
#include "scheduler/checkpoint_store.h"
#include "common/log.h"
#include "common/net.h"

#include <arpa/inet.h>
#include <poll.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

static int passed, failed;
#define CHECK(cond, name) do { if (cond) { passed++; printf("  PASS  %s\n", name); } \
                               else      { failed++; printf("  FAIL  %s\n", name); } } while (0)

/* ================================================================== */
/* Stubs (Member 3 + worker_table)                                     */
/* ================================================================== */
static struct {
    int         submits;  job_spec_t spec; char user[USERNAME_MAX_LEN + 1];
    proto_err_t submit_ret; uint32_t submit_id; char submit_err[REASON_MAX_LEN];
    proto_err_t status_ret; job_status_t status;
    int         cancels;  uint32_t cancel_id; char cancel_by[USERNAME_MAX_LEN + 1];
    proto_err_t cancel_ret;
    int         kicks;
} S;

proto_err_t job_table_submit(const job_spec_t *spec, const char *user, uint32_t *job_id_out,
                             job_state_t *state_out, char *err_msg, size_t err_len)
{
    S.submits++; S.spec = *spec; snprintf(S.user, sizeof S.user, "%s", user);
    *job_id_out = S.submit_ret == ERR_NONE ? S.submit_id : 0;
    *state_out = JOB_QUEUED;
    snprintf(err_msg, err_len, "%s", S.submit_err);
    return S.submit_ret;
}
proto_err_t job_table_get_status(uint32_t job_id, job_status_t *out)
{
    if (S.status_ret != ERR_NONE) return S.status_ret;
    *out = S.status; out->id = job_id;
    return ERR_NONE;
}
proto_err_t job_table_cancel(uint32_t job_id, const char *requested_by)
{
    S.cancels++; S.cancel_id = job_id; snprintf(S.cancel_by, sizeof S.cancel_by, "%s", requested_by);
    return S.cancel_ret;
}
void job_table_lock(void) {}
void job_table_unlock(void) {}
void sched_policy_kick(void) { S.kicks++; }
size_t worker_table_format_nodes(char *buf, size_t len)
{
    return (size_t)snprintf(buf, len, "--- Cluster Status ---\n1001 ALIVE\n");
}

/* ================================================================== */
/* Test doubles for Member 2 client-handler integrations               */
/* These satisfy isolated linking, not production subsystem tests.    */
/* ================================================================== */
proto_err_t dependencies_parse(const char *dep_str, uint32_t *out_ids,
                               size_t max, uint32_t *out_count,
                               char *err, size_t err_len)
{
    (void)out_ids;
    (void)max;
    if (out_count) *out_count = 0;
    if (err && err_len) err[0] = '\0';
    if (!dep_str || !dep_str[0]) return ERR_NONE;
    if (err && err_len) snprintf(err, err_len, "Mock dependency not configured");
    return ERR_BAD_REQUEST;
}

proto_err_t cron_add_template(const job_spec_t *spec, const char *user,
                              uint32_t *template_id_out,
                              char *err, size_t err_len)
{
    (void)spec;
    (void)user;
    if (template_id_out) *template_id_out = 1;
    if (err && err_len) err[0] = '\0';
    return ERR_NONE;
}

size_t log_buffer_snapshot(uint32_t job_id, void *dst, size_t capacity)
{
    static const char sample[] = "Mock job output\n";
    (void)job_id;
    if (!dst || capacity == 0) return 0;
    size_t len = sizeof(sample) - 1;
    if (len > capacity) len = capacity;
    memcpy(dst, sample, len);
    return len;
}

size_t log_buffer_attach(uint32_t job_id, void *dst, size_t capacity,
                         void (*attach)(void *arg), void *arg)
{
    size_t n = log_buffer_snapshot(job_id, dst, capacity);
    if (attach) attach(arg);
    return n;
}

proto_err_t checkpoint_store_migrate(uint32_t job_id,
                                     const char *requested_by,
                                     char *msg, size_t msg_len)
{
    (void)requested_by;
    if (msg && msg_len)
        snprintf(msg, msg_len, "Migrating Job %u", (unsigned)job_id);
    return ERR_NONE;
}

size_t cron_list_templates(char *out, size_t out_len)
{
    if (!out || !out_len) return 0;
    int n = snprintf(out, out_len, "Cron Templates\n1 30s alice ls\n");
    if (n < 0) return 0;
    return (size_t)n >= out_len ? out_len - 1 : (size_t)n;
}

proto_err_t cron_cancel_template(uint32_t template_id,
                                 const char *requested_by,
                                 char *err, size_t err_len)
{
    (void)template_id;
    (void)requested_by;
    if (err && err_len) err[0] = '\0';
    return ERR_NONE;
}

/* ================================================================== */
/* Fake client                                                         */
/* ================================================================== */
typedef struct { int fd; int sv; char user[USERNAME_MAX_LEN + 1]; pthread_t t; } conn_t;

static void *run_handler(void *arg)
{
    conn_t *c = arg;
    client_handler_run(c->fd, "127.0.0.1", c->user);
    return NULL;
}

/* Connect as `user`; returns 1 if the first frame was MSG_LOGIN_ACK. */
static int login(conn_t *c, const char *user)
{
    int sv[2];
    socketpair(AF_UNIX, SOCK_STREAM, 0, sv);
    c->fd = sv[0]; c->sv = sv[1];
    snprintf(c->user, sizeof c->user, "%s", user);
    pthread_create(&c->t, NULL, run_handler, c);
    msg_header_t h; char b[64];
    return net_recv_msg(c->sv, &h, b, sizeof b) == 1 && h.type == MSG_LOGIN_ACK && h.len == 0;
}

static void logout(conn_t *c)
{
    shutdown(c->sv, SHUT_RDWR);
    pthread_join(c->t, NULL);
    close(c->sv);
}

static int quiet(int fd, int ms)
{
    struct pollfd p = { .fd = fd, .events = POLLIN };
    return poll(&p, 1, ms) == 0;
}

static char rbuf[CLIENT_TEXT_MAX + 1];

/* Receive one frame; returns its type (or -1), text in rbuf (NUL-terminated). */
static int recv_frame(int fd, msg_header_t *h)
{
    if (net_recv_msg(fd, h, rbuf, CLIENT_TEXT_MAX) != 1) return -1;
    rbuf[h->len] = '\0';
    return h->type;
}

/* Receive a MSG_ERROR and return its text (in rbuf + offset). */
static const char *recv_error(int fd, int *code)
{
    msg_header_t h;
    if (recv_frame(fd, &h) != MSG_ERROR || h.len != sizeof(msg_error_t)) return NULL;
    msg_error_t e; memcpy(&e, rbuf, sizeof e);
    *code = (int32_t)ntohl((uint32_t)e.code);
    static char msg[REASON_MAX_LEN]; memcpy(msg, e.msg, sizeof msg); msg[sizeof msg - 1] = '\0';
    return msg;
}

static msg_submit_t make_submit(const char *bin, uint32_t cores, uint32_t ram, uint32_t t,
                                uint32_t prio, uint32_t gpus)
{
    msg_submit_t m; memset(&m, 0, sizeof m);
    snprintf(m.binary, sizeof m.binary, "%s", bin);
    m.cores = htonl(cores); m.ram_mb = htonl(ram); m.time_sec = htonl(t);
    m.prio = htonl(prio); m.gpus = htonl(gpus);
    return m;
}

static int recv_submit_resp(int fd, int32_t *status, uint32_t *id)
{
    msg_header_t h; msg_submit_resp_t r;
    if (recv_frame(fd, &h) != MSG_SUBMIT_RESP || h.len != sizeof r) return 0;
    memcpy(&r, rbuf, sizeof r);
    *status = (int32_t)ntohl((uint32_t)r.status); *id = ntohl(r.job_id);
    return 1;
}

static double now_sec(void)
{
    struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t);
    return (double)t.tv_sec + (double)t.tv_nsec / 1e9;
}

/* ================================================================== */

int main(void)
{
    printf("client_handler test\n");
    client_handler_init();
    msg_header_t h;
    int code;
    int32_t st; uint32_t id;

    /* ---------------- login ---------------- */
    conn_t a;
    CHECK(login(&a, "alice"), "first frame is MSG_LOGIN_ACK");

    /* ---------------- nodes ---------------- */
    net_send_msg(a.sv, MSG_NODES_REQ, NULL, 0);
    CHECK(recv_frame(a.sv, &h) == MSG_TEXT_RESP && strstr(rbuf, "Cluster Status"),
          "nodes -> TEXT_RESP with the worker table");
    net_send_msg(a.sv, MSG_NODES_REQ, "x", 1);
    const char *em = recv_error(a.sv, &code);
    CHECK(em && code == ERR_BAD_REQUEST, "nodes with a payload -> MSG_ERROR");

    /* ---------------- submit ---------------- */
    S.submit_ret = ERR_NONE; S.submit_id = 5;
    msg_submit_t m = make_submit("/home/u/a.out", 2, 1024, 10, 1, 1);
    net_send_msg(a.sv, MSG_SUBMIT, &m, sizeof m);
    CHECK(recv_submit_resp(a.sv, &st, &id) && st == ERR_NONE && id == 5, "submit -> SUBMIT_RESP {OK, 5}");
    CHECK(S.submits == 1 && strcmp(S.user, "alice") == 0 && strcmp(S.spec.binary_path, "/home/u/a.out") == 0 &&
          S.spec.cores == 2 && S.spec.ram_mb == 1024 && S.spec.time_sec == 10 && S.spec.prio == 1 &&
          S.spec.gpus == 1, "job_table_submit got the right spec (host order) and user");
    CHECK(S.kicks == 1, "kick after a successful submit");
    CHECK(quiet(a.sv, 100), "no extra frame after a successful submit");

    int before = S.submits;
    m = make_submit("ls", 1, 64, 5, 4, 0);
    net_send_msg(a.sv, MSG_SUBMIT, &m, sizeof m);
    CHECK(recv_submit_resp(a.sv, &st, &id) && st == ERR_BAD_REQUEST && id == 0 &&
          (em = recv_error(a.sv, &code)) && strstr(em, "-prio"), "prio 4 -> BAD_REQUEST + reason");
    m = make_submit("ls", 0, 64, 5, 1, 0);
    net_send_msg(a.sv, MSG_SUBMIT, &m, sizeof m);
    CHECK(recv_submit_resp(a.sv, &st, &id) && st == ERR_BAD_REQUEST &&
          (em = recv_error(a.sv, &code)) && strstr(em, "-cores"), "cores 0 -> BAD_REQUEST + reason");
    m = make_submit("", 1, 64, 5, 1, 0);
    net_send_msg(a.sv, MSG_SUBMIT, &m, sizeof m);
    CHECK(recv_submit_resp(a.sv, &st, &id) && st == ERR_BAD_REQUEST &&
          (em = recv_error(a.sv, &code)) && strstr(em, "binary"), "empty binary -> BAD_REQUEST + reason");
    net_send_msg(a.sv, MSG_SUBMIT, &m, 10);
    CHECK(recv_submit_resp(a.sv, &st, &id) && st == ERR_BAD_REQUEST &&
          recv_error(a.sv, &code), "wrong-size submit -> BAD_REQUEST");
    CHECK(S.submits == before, "invalid submits never reach job_table_submit");

    m = make_submit("x", 1, 64, 5, 2, 0);
    memset(m.binary, 'A', sizeof m.binary);                       /* no NUL at all */
    net_send_msg(a.sv, MSG_SUBMIT, &m, sizeof m);
    CHECK(recv_submit_resp(a.sv, &st, &id) && st == ERR_NONE &&
          strlen(S.spec.binary_path) == PATH_MAX_LEN - 1, "binary without NUL is cut safely");

    S.submit_ret = ERR_QUEUE_FULL;
    m = make_submit("ls", 1, 64, 5, 1, 0);
    net_send_msg(a.sv, MSG_SUBMIT, &m, sizeof m);
    CHECK(recv_submit_resp(a.sv, &st, &id) && st == ERR_QUEUE_FULL && quiet(a.sv, 100),
          "queue full -> SUBMIT_RESP {QUEUE_FULL} only (client prints it)");

    S.submit_ret = ERR_BAD_REQUEST; snprintf(S.submit_err, sizeof S.submit_err, "dependency 9 does not exist");
    net_send_msg(a.sv, MSG_SUBMIT, &m, sizeof m);
    CHECK(recv_submit_resp(a.sv, &st, &id) && st == ERR_BAD_REQUEST &&
          (em = recv_error(a.sv, &code)) && strcmp(em, "dependency 9 does not exist") == 0,
          "Member 3's error text is passed to the client");
    S.submit_ret = ERR_NONE; S.submit_err[0] = '\0';

    /* ---------------- status ---------------- */
    S.status_ret = ERR_NONE;
    memset(&S.status, 0, sizeof S.status);
    S.status.state = JOB_RUNNING; snprintf(S.status.user, sizeof S.status.user, "alice");
    S.status.assigned_worker_id = 1002; S.status.ram_limit_mb = 1024; S.status.current_ram_mb = 300;
    msg_job_ref_t ref = { htonl(5) };
    net_send_msg(a.sv, MSG_STATUS_REQ, &ref, sizeof ref);
    CHECK(recv_frame(a.sv, &h) == MSG_TEXT_RESP && strstr(rbuf, "[Job 5] Status: RUNNING") &&
          strstr(rbuf, "User: alice") && strstr(rbuf, "Assigned to: Worker 1002") && strstr(rbuf, "RAM: 300/1024"),
          "status -> state, user, worker, telemetry");
    printf("%s", rbuf);

    S.status.state = JOB_QUEUED; S.status.assigned_worker_id = 0;
    net_send_msg(a.sv, MSG_STATUS_REQ, &ref, sizeof ref);
    CHECK(recv_frame(a.sv, &h) == MSG_TEXT_RESP && strstr(rbuf, "Assigned to: None") && !strstr(rbuf, "RAM:"),
          "queued job -> 'Assigned to: None', no telemetry line");

    S.status_ret = ERR_NO_SUCH_JOB;
    net_send_msg(a.sv, MSG_STATUS_REQ, &ref, sizeof ref);
    CHECK((em = recv_error(a.sv, &code)) && code == ERR_NO_SUCH_JOB && strstr(em, "Job 5 not found"),
          "unknown job -> MSG_ERROR 'Job 5 not found'");

    /* ---------------- cancel ---------------- */
    S.cancel_ret = ERR_NONE;
    int kicks = S.kicks;
    net_send_msg(a.sv, MSG_CANCEL_REQ, &ref, sizeof ref);
    CHECK(recv_frame(a.sv, &h) == MSG_TEXT_RESP && strstr(rbuf, "Cancel requested for Job 5") &&
          S.cancel_id == 5 && strcmp(S.cancel_by, "alice") == 0 && S.kicks == kicks + 1,
          "cancel -> confirmation, requested_by = alice, kick");
    S.cancel_ret = ERR_NOT_OWNER;
    net_send_msg(a.sv, MSG_CANCEL_REQ, &ref, sizeof ref);
    CHECK((em = recv_error(a.sv, &code)) && code == ERR_NOT_OWNER && strstr(em, "another user"),
          "not owner -> MSG_ERROR");

    /* ---------------- logs / detach / unknown ---------------- */
    S.status_ret = ERR_NONE;
    S.status.state = JOB_RUNNING;
    msg_logs_req_t lr = { htonl(5), 0 };
    net_send_msg(a.sv, MSG_LOGS_REQ, &lr, sizeof lr);
    CHECK(recv_frame(a.sv, &h) == MSG_TEXT_RESP &&
          strstr(rbuf, "Mock job output") != NULL &&
          strstr(rbuf, "End of logs") != NULL,
          "logs -> single reply with output and end marker received");
    net_send_msg(a.sv, MSG_LOGS_DETACH, NULL, 0);
    CHECK(quiet(a.sv, 100), "detach while not following -> no reply");
    net_send_msg(a.sv, 77, "zz", 2);
    CHECK((em = recv_error(a.sv, &code)) && code == ERR_BAD_REQUEST, "unknown type -> MSG_ERROR");
    net_send_msg(a.sv, MSG_NODES_REQ, NULL, 0);
    CHECK(recv_frame(a.sv, &h) == MSG_TEXT_RESP, "...and the connection is still usable");

    /* ---------------- events ---------------- */
    conn_t a2, b;
    CHECK(login(&a2, "alice") && login(&b, "bob"), "second 'alice' and 'bob' log in");
    client_handler_notify_event("alice", "Job 2 RUNNING on Worker 1001.");
    CHECK(recv_frame(a.sv, &h) == MSG_EVENT && strcmp(rbuf, "[Event] Job 2 RUNNING on Worker 1001.") == 0,
          "alice #1 gets '[Event] Job 2 RUNNING on Worker 1001.'");
    CHECK(recv_frame(a2.sv, &h) == MSG_EVENT && strcmp(rbuf, "[Event] Job 2 RUNNING on Worker 1001.") == 0,
          "alice #2 (same name) gets it too");
    CHECK(quiet(b.sv, 100), "bob gets nothing");
    client_handler_notify_event("alice", "[Event] already prefixed");
    CHECK(recv_frame(a.sv, &h) == MSG_EVENT && strcmp(rbuf, "[Event] already prefixed") == 0,
          "already-prefixed text is NOT double-prefixed");
    recv_frame(a2.sv, &h);
    client_handler_notify_event("nobody", "x");
    client_handler_notify_event(NULL, "x");
    CHECK(1, "notify for unknown / NULL user is harmless");
    client_handler_send_log_chunk(5, "out", 3);
    CHECK(quiet(a.sv, 100) && quiet(b.sv, 100), "log chunk with no followers goes nowhere");

    /* ---------------- disconnect + reconnect ---------------- */
    logout(&a2);
    client_handler_notify_event("alice", "after a2 left");
    CHECK(recv_frame(a.sv, &h) == MSG_EVENT && strstr(rbuf, "after a2 left"),
          "after one 'alice' leaves, the other still gets events");
    conn_t a3;
    CHECK(login(&a3, "alice"), "alice reconnects (re-login without prompt)");
    client_handler_notify_event("alice", "hello again");
    CHECK(recv_frame(a3.sv, &h) == MSG_EVENT && strstr(rbuf, "hello again"), "reconnected client gets events");
    recv_frame(a.sv, &h);

    /* ---------------- oversized request -> dropped ---------------- */
    conn_t big;
    login(&big, "carol");
    static char huge[CLIENT_RX_MAX + 100];
    net_send_msg(big.sv, MSG_SUBMIT, huge, sizeof huge);
    char tmp;
    /* Unread bytes left behind make close() reset the socket: read gives 0 or -1. */
    CHECK(read(big.sv, &tmp, 1) <= 0, "request > CLIENT_RX_MAX -> connection dropped");
    pthread_join(big.t, NULL);
    close(big.sv);

    /* ---------------- stuck client can't block others ---------------- */
    conn_t stuck;
    login(&stuck, "dave");                       /* never reads */
    char ev[400]; memset(ev, 'e', sizeof ev - 1); ev[sizeof ev - 1] = '\0';
    double t0 = now_sec();
    for (int i = 0; i < 2000; i++)               /* ~800 KB: far more than the socket buffer */
        client_handler_notify_event("dave", ev);
    double took = now_sec() - t0;
    printf("        (2000 events to a stuck client took %.2f s)\n", took);
    CHECK(took < 5.0, "sending to a stuck client gives up after the send timeout");
    t0 = now_sec();
    client_handler_notify_event("bob", "still fast");
    CHECK(recv_frame(b.sv, &h) == MSG_EVENT && now_sec() - t0 < 0.5, "other clients still get events at once");
    pthread_join(stuck.t, NULL);                 /* its thread was shut down and cleaned up */
    CHECK(1, "stuck client's thread exited");
    close(stuck.sv);

    /* ---------------- registry full ---------------- */
    static conn_t many[MAX_CLIENTS];
    int ok = 0;
    for (int i = 0; i < MAX_CLIENTS - 3; i++)    /* a, a3, b already connected */
        ok += login(&many[i], "u");
    CHECK(ok == MAX_CLIENTS - 3, "registry fills to MAX_CLIENTS");
    conn_t extra;
    int sv[2]; socketpair(AF_UNIX, SOCK_STREAM, 0, sv);
    extra.fd = sv[0]; extra.sv = sv[1]; snprintf(extra.user, sizeof extra.user, "late");
    pthread_create(&extra.t, NULL, run_handler, &extra);
    CHECK((em = recv_error(extra.sv, &code)) && strstr(em, "full"), "one more -> MSG_ERROR 'Scheduler full'");
    pthread_join(extra.t, NULL);
    close(extra.sv);
    for (int i = 0; i < MAX_CLIENTS - 3; i++) logout(&many[i]);

    logout(&a); logout(&a3); logout(&b);
    printf("%d passed, %d failed\n", passed, failed);
    return failed ? 1 : 0;
}
