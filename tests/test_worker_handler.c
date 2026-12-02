/* tests/test_worker_handler.c — test for scheduler/worker_handler.c
 *
 * Build (from project root):
 *   gcc -Wall -Wextra -std=gnu11 -pthread -Iinclude \
 *       tests/test_worker_handler.c src/scheduler/worker_handler.c \
 *       src/common/net.c src/common/log.c -o test_worker_handler
 *   ./test_worker_handler
 *
 * - worker_table.c is #included (not linked) so the test can force a worker
 *   to DEAD. Don't add it to the gcc line.
 * - Member 3's functions (job_table_*, cache_map_*, checkpoint_store_put,
 *   sched_policy_kick, sched_notify) are replaced by STUBS below that record
 *   what worker_handler called. Don't link Member 3's .c files.
 * - util_hton64 / util_ntoh64 are defined here too. If that clashes with
 *   util.h (e.g. they're static inline there), compile with -DHAVE_UTIL_C and
 *   add src/common/util.c to the gcc line instead.
 *
 * The test plays the WORKER over a socketpair: worker_handler_run() runs in a
 * thread on one end, the test reads/writes framed messages on the other.
 */
#include "../src/scheduler/worker_table.c"

#include "scheduler/worker_handler.h"
#include "scheduler/cache_map.h"
#include "scheduler/checkpoint_store.h"
#include "scheduler/job_table.h"
#include "scheduler/sched_hooks.h"
#include "scheduler/sched_policy.h"
#include "common/util.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

/* Mock only the two cross-module callbacks added to worker_handler.c. */
void log_buffer_append(uint32_t job_id, const void *data, size_t len)
{
    (void)job_id;
    (void)data;
    (void)len;
}

void client_handler_finish_follow(uint32_t job_id)
{
    (void)job_id;
}

static int passed, failed;
#define CHECK(cond, name) do { if (cond) { passed++; printf("  PASS  %s\n", name); } \
                               else      { failed++; printf("  FAIL  %s\n", name); } } while (0)

/* ================================================================== */
/* 64-bit byte order (stand-in for Member 1's util.c)                  */
/* ================================================================== */
#ifndef HAVE_UTIL_C
uint64_t util_hton64(uint64_t v)
{
    return ((uint64_t)htonl((uint32_t)v) << 32) | htonl((uint32_t)(v >> 32));
}
uint64_t util_ntoh64(uint64_t v) { return util_hton64(v); }
#endif

/* ================================================================== */
/* Stubs for Member 3: record what worker_handler called               */
/* ================================================================== */
static pthread_mutex_t g_stub = PTHREAD_MUTEX_INITIALIZER;

static struct {
    int kicks;
    int telemetry;   uint32_t tel_job; uint64_t tel_rss, tel_peak, tel_pf, tel_cpu;
    int finished;    uint32_t fin_job; int32_t fin_exit, fin_sig; char fin_reason[REASON_MAX_LEN];
    int stopped;     uint32_t stop_job, stop_kind; char stop_reason[REASON_MAX_LEN];
    int stats;       uint32_t st_job; uint64_t st_peak, st_cpu, st_pf;
    int need;        uint32_t need_job, need_worker; char need_sha[SHA1_HEX_LEN];
    int cache;       uint32_t cache_worker; size_t cache_count; char cache_first[SHA1_HEX_LEN];
    int ckpt;        uint32_t ck_job, ck_seq, ck_len; char ck_data[16];
    int rescues;     uint32_t rescue_worker;
    int cache_drops;
    int notifies;    char notified[8][USERNAME_MAX_LEN + 1]; char notify_text[256];
} R;

void sched_policy_kick(void) { pthread_mutex_lock(&g_stub); R.kicks++; pthread_mutex_unlock(&g_stub); }
bool job_table_is_running_on(uint32_t job_id, uint32_t worker_id) { (void)job_id; (void)worker_id; return true; }

void job_table_on_telemetry(uint32_t job_id, uint64_t rss_kb, uint64_t peak_rss_kb,
                            uint64_t page_faults, uint64_t cpu_ms)
{
    pthread_mutex_lock(&g_stub);
    R.telemetry++; R.tel_job = job_id; R.tel_rss = rss_kb; R.tel_peak = peak_rss_kb;
    R.tel_pf = page_faults; R.tel_cpu = cpu_ms;
    pthread_mutex_unlock(&g_stub);
}
void job_table_on_finished(uint32_t job_id, int32_t exit_code, int32_t term_signal, const char *reason)
{
    pthread_mutex_lock(&g_stub);
    R.finished++; R.fin_job = job_id; R.fin_exit = exit_code; R.fin_sig = term_signal;
    snprintf(R.fin_reason, sizeof R.fin_reason, "%s", reason);
    pthread_mutex_unlock(&g_stub);
}
void job_table_on_stopped(uint32_t job_id, uint32_t kind, const char *reason, uint32_t worker_id)
{
    (void)worker_id;
    pthread_mutex_lock(&g_stub);
    R.stopped++; R.stop_job = job_id; R.stop_kind = kind;
    snprintf(R.stop_reason, sizeof R.stop_reason, "%s", reason);
    pthread_mutex_unlock(&g_stub);
}
void job_table_on_stats(uint32_t job_id, uint64_t peak_rss_kb, uint64_t cpu_ms, uint64_t page_faults)
{
    pthread_mutex_lock(&g_stub);
    R.stats++; R.st_job = job_id; R.st_peak = peak_rss_kb; R.st_cpu = cpu_ms; R.st_pf = page_faults;
    pthread_mutex_unlock(&g_stub);
}
void job_table_on_need_binary(uint32_t job_id, uint32_t worker_id, const char *sha1)
{
    pthread_mutex_lock(&g_stub);
    R.need++; R.need_job = job_id; R.need_worker = worker_id;
    snprintf(R.need_sha, sizeof R.need_sha, "%s", sha1);
    pthread_mutex_unlock(&g_stub);
}
void cache_map_set_all(uint32_t worker_id, const char (*hashes)[SHA1_HEX_LEN], size_t count)
{
    pthread_mutex_lock(&g_stub);
    R.cache++; R.cache_worker = worker_id; R.cache_count = count;
    if (count) snprintf(R.cache_first, sizeof R.cache_first, "%s", hashes[0]);
    pthread_mutex_unlock(&g_stub);
}
void cache_map_drop_worker(uint32_t worker_id)
{
    (void)worker_id;
    pthread_mutex_lock(&g_stub); R.cache_drops++; pthread_mutex_unlock(&g_stub);
}
int checkpoint_store_put(uint32_t job_id, uint32_t seq, const void *data, uint32_t len)
{
    pthread_mutex_lock(&g_stub);
    R.ckpt++; R.ck_job = job_id; R.ck_seq = seq; R.ck_len = len;
    memcpy(R.ck_data, data, len < sizeof R.ck_data ? len : sizeof R.ck_data);
    pthread_mutex_unlock(&g_stub);
    return 0;
}
void job_table_rescue(uint32_t dead_worker_id)
{
    pthread_mutex_lock(&g_stub); R.rescues++; R.rescue_worker = dead_worker_id; pthread_mutex_unlock(&g_stub);
}
void sched_notify(const char *user, const char *fmt, ...)
{
    pthread_mutex_lock(&g_stub);
    if (R.notifies < 8) snprintf(R.notified[R.notifies], sizeof R.notified[0], "%s", user);
    va_list ap; va_start(ap, fmt); vsnprintf(R.notify_text, sizeof R.notify_text, fmt, ap); va_end(ap);
    R.notifies++;
    pthread_mutex_unlock(&g_stub);
}

/* A tiny fake job table for job_table_foreach / warn_users. */
static pthread_mutex_t g_jt = PTHREAD_MUTEX_INITIALIZER;
static job_t g_jobs[6];
static size_t g_njobs;
void job_table_lock(void)   { pthread_mutex_lock(&g_jt); }
void job_table_unlock(void) { pthread_mutex_unlock(&g_jt); }
void job_table_foreach(void (*fn)(job_t *job, void *arg), void *arg)
{
    for (size_t i = 0; i < g_njobs; i++) fn(&g_jobs[i], arg);
}

/* ================================================================== */
/* Test helpers                                                        */
/* ================================================================== */

/* Wait (up to 2 s) until *counter reaches want. */
static int wait_count(const int *counter, int want)
{
    for (int i = 0; i < 200; i++) {
        pthread_mutex_lock(&g_stub);
        int v = *counter;
        pthread_mutex_unlock(&g_stub);
        if (v >= want) return 1;
        usleep(10000);
    }
    return 0;
}

/* Does the socket deliver nothing within ms? */
static int quiet(int fd, int ms)
{
    struct pollfd p = { .fd = fd, .events = POLLIN };
    return poll(&p, 1, ms) == 0;
}

typedef struct { int fd; char ip[16]; msg_worker_register_t reg; pthread_t t; int sv; } fake_worker_t;

static void *run_handler(void *arg)
{
    fake_worker_t *w = arg;
    worker_handler_run(w->fd, w->ip, &w->reg);
    return NULL;
}

/* Connect a fake worker: start the handler thread, read the REGISTER_ACK.
 * Returns the worker id it got (0 on failure). */
static uint32_t connect_worker(fake_worker_t *w, uint32_t cores, uint32_t ram, uint32_t gpus)
{
    int sv[2];
    socketpair(AF_UNIX, SOCK_STREAM, 0, sv);
    w->fd = sv[0]; w->sv = sv[1];
    snprintf(w->ip, sizeof w->ip, "10.0.0.5");
    w->reg.cores = cores; w->reg.ram_mb = ram; w->reg.gpus = gpus;    /* host order */
    pthread_create(&w->t, NULL, run_handler, w);

    msg_header_t h; msg_register_ack_t ack;
    if (net_recv_msg(w->sv, &h, &ack, sizeof ack) != 1 || h.type != MSG_REGISTER_ACK)
        return 0;
    return ntohl(ack.worker_id);
}

static void send_msg(int fd, uint16_t type, const void *p, uint32_t len)
{
    net_send_msg(fd, type, p, len);
}

/* ================================================================== */

int main(void)
{
    printf("worker_handler test\n");
    worker_table_init();

    /* ---------------- registration ---------------- */
    fake_worker_t w1;
    uint32_t id1 = connect_worker(&w1, 4, 2048, 1);
    CHECK(id1 == 1001, "worker registers, REGISTER_ACK carries id 1001");
    worker_info_t info;
    CHECK(worker_table_get(id1, &info) == 0 && info.total_cores == 4 && info.total_ram_mb == 2048 &&
          info.total_gpus == 1 && strcmp(info.ip, "10.0.0.5") == 0, "worker added to the table");
    CHECK(wait_count(&R.kicks, 1), "kick after registration");

    /* ---------------- heartbeat + telemetry ---------------- */
    struct __attribute__((packed)) { msg_heartbeat_t hb; msg_job_telemetry_t t; } hb = {
        { htonl(42), htonl(1) },
        { htonl(7), util_hton64(1000), util_hton64(5000000000ULL), util_hton64(33), util_hton64(1234) } };
    send_msg(w1.sv, MSG_HEARTBEAT, &hb, sizeof hb);
    CHECK(wait_count(&R.telemetry, 1) && R.tel_job == 7 && R.tel_rss == 1000 &&
          R.tel_peak == 5000000000ULL && R.tel_pf == 33 && R.tel_cpu == 1234,
          "heartbeat telemetry decoded (incl. 64-bit values > 4 GB)");
    worker_table_get(id1, &info);
    CHECK(info.cpu_load_pct == 42, "cpu load stored in the table");

    /* ---------------- job messages ---------------- */
    msg_job_finished_t fin; memset(&fin, 0, sizeof fin);
    fin.job_id = htonl(7); fin.exit_code = (int32_t)htonl((uint32_t)-1); fin.term_signal = htonl(11);
    memset(fin.reason, 'X', sizeof fin.reason);                  /* NOT NUL-terminated */
    send_msg(w1.sv, MSG_JOB_FINISHED, &fin, sizeof fin);
    CHECK(wait_count(&R.finished, 1) && R.fin_job == 7 && R.fin_exit == -1 && R.fin_sig == 11 &&
          strlen(R.fin_reason) == REASON_MAX_LEN - 1, "JOB_FINISHED: negative exit, signal, reason terminated");

    msg_job_stopped_t st; memset(&st, 0, sizeof st);
    st.job_id = htonl(8); st.kind = htonl(STOP_PREEMPTED); snprintf(st.reason, sizeof st.reason, "preempted");
    send_msg(w1.sv, MSG_JOB_STOPPED, &st, sizeof st);
    CHECK(wait_count(&R.stopped, 1) && R.stop_job == 8 && R.stop_kind == STOP_PREEMPTED &&
          strcmp(R.stop_reason, "preempted") == 0, "JOB_STOPPED decoded");

    msg_job_stats_t ss = { htonl(9), util_hton64(777), util_hton64(888), util_hton64(999) };
    send_msg(w1.sv, MSG_JOB_STATS, &ss, sizeof ss);
    CHECK(wait_count(&R.stats, 1) && R.st_job == 9 && R.st_peak == 777 && R.st_cpu == 888 &&
          R.st_pf == 999, "JOB_STATS decoded");

    msg_binary_ref_t nb; memset(&nb, 0, sizeof nb);
    nb.job_id = htonl(10); memset(nb.sha1, 'a', 40);
    send_msg(w1.sv, MSG_NEED_BINARY, &nb, sizeof nb);
    CHECK(wait_count(&R.need, 1) && R.need_job == 10 && R.need_worker == id1 && strlen(R.need_sha) == 40,
          "NEED_BINARY decoded with worker id");

    char cr[sizeof(msg_cache_report_t) + 2 * PROTO_SHA1_HEX]; memset(cr, 0, sizeof cr);
    uint32_t two = htonl(2); memcpy(cr, &two, 4);
    memset(cr + 4, 'b', PROTO_SHA1_HEX);                         /* no NUL at all */
    memset(cr + 4 + PROTO_SHA1_HEX, 'c', 40);
    send_msg(w1.sv, MSG_CACHE_REPORT, cr, sizeof cr);
    CHECK(wait_count(&R.cache, 1) && R.cache_worker == id1 && R.cache_count == 2 &&
          strlen(R.cache_first) == 40, "CACHE_REPORT: 2 hashes, each NUL-terminated");

    char ck[sizeof(msg_checkpoint_t) + 3];
    msg_checkpoint_t ch = { htonl(11), htonl(5), htonl(3) };
    memcpy(ck, &ch, sizeof ch); memcpy(ck + sizeof ch, "xyz", 3);
    send_msg(w1.sv, MSG_CHECKPOINT, ck, sizeof ck);
    CHECK(wait_count(&R.ckpt, 1) && R.ck_job == 11 && R.ck_seq == 5 && R.ck_len == 3 &&
          memcmp(R.ck_data, "xyz", 3) == 0, "CHECKPOINT stored");

    send_msg(w1.sv, 77, "junk", 4);                               /* unknown type: ignored */
    send_msg(w1.sv, MSG_DRAIN, NULL, 0);
    for (int i = 0; i < 100; i++) { worker_table_get(id1, &info); if (info.draining) break; usleep(10000); }
    CHECK(info.draining, "unknown type ignored, then DRAIN marks the worker draining");

    /* ---------------- warn_users ---------------- */
    g_njobs = 5;
    g_jobs[0] = (job_t){ .id = 1, .state = JOB_RUNNING, .assigned_worker_id = id1 };
    snprintf(g_jobs[0].user, sizeof g_jobs[0].user, "alice");
    g_jobs[1] = g_jobs[0]; g_jobs[1].id = 2;                                     /* alice again */
    g_jobs[2] = g_jobs[0]; g_jobs[2].id = 3; snprintf(g_jobs[2].user, sizeof g_jobs[2].user, "bob");
    g_jobs[3] = g_jobs[0]; g_jobs[3].id = 4; g_jobs[3].state = JOB_QUEUED;
    snprintf(g_jobs[3].user, sizeof g_jobs[3].user, "carol");                    /* not running */
    g_jobs[4] = g_jobs[0]; g_jobs[4].id = 5; g_jobs[4].assigned_worker_id = 4242;
    snprintf(g_jobs[4].user, sizeof g_jobs[4].user, "dave");                     /* other worker */
    worker_handler_warn_users(id1, "WARNING: Worker %u SUSPECTED (missed heartbeat).", (unsigned)id1);
    CHECK(R.notifies == 2 && strcmp(R.notified[0], "alice") == 0 && strcmp(R.notified[1], "bob") == 0 &&
          strstr(R.notify_text, "SUSPECTED"), "warn_users: alice + bob once each, not carol/dave");

    /* ---------------- malformed message -> DEAD + rescue ---------------- */
    R.notifies = 0;
    send_msg(w1.sv, MSG_HEARTBEAT, "1234567", 7);                 /* wrong size */
    char tmp;
    CHECK(read(w1.sv, &tmp, 1) == 0, "malformed heartbeat: scheduler closes the connection");
    pthread_join(w1.t, NULL);
    CHECK(R.rescues == 1 && R.rescue_worker == id1 && R.cache_drops == 1,
          "on_dead: job_table_rescue + cache_map_drop_worker once");
    CHECK(R.notifies == 4 && strstr(R.notify_text, "DEAD"), "on_dead warns owners BEFORE rescue");
    CHECK(worker_table_get(id1, &info) == 0 && info.state == WORKER_DEAD,
          "worker is DEAD in the table");
    close(w1.sv);
    g_njobs = 0;

    /* ---------------- dispatch (second worker) ---------------- */
    fake_worker_t w2;
    uint32_t id2 = connect_worker(&w2, 8, 8192, 0);
    CHECK(id2 == 1002, "second worker gets 1002");
    msg_header_t h;
    static char rb[PROTO_MAX_PAYLOAD];

    job_t job; memset(&job, 0, sizeof job);
    job.id = 21; job.attempts = 0; job.spec.ram_mb = 128; job.spec.time_sec = 10;

    /* PATH command */
    job.is_path_cmd = true; snprintf(job.spec.binary_path, sizeof job.spec.binary_path, "ls");
    CHECK(worker_handler_dispatch(id2, &job, NULL, 0, 0, false) == 0, "dispatch PATH command returns 0");
    msg_job_assign_t a;
    CHECK(net_recv_msg(w2.sv, &h, &a, sizeof a) == 1 && h.type == MSG_JOB_ASSIGN &&
          ntohl(a.job_id) == 21 && ntohl(a.attempt) == 1 && a.is_path_cmd == 1 &&
          util_ntoh64(a.binary_size) == 0 && strcmp(a.binary, "ls") == 0 &&
          ntohl(a.ram_mb) == 128 && ntohl(a.time_sec) == 10, "PATH: one ASSIGN, nothing else");
    CHECK(quiet(w2.sv, 100), "PATH: no extra frames");

    /* Full binary + checkpoint */
    char path[] = "/tmp/test_wh_binXXXXXX";
    int bfd = mkstemp(path);
    size_t bsize = 150000;                                        /* 3 chunks: 64K + 64K + rest */
    char *bin = malloc(bsize);
    for (size_t i = 0; i < bsize; i++) bin[i] = (char)(i * 7 + 3);
    if (write(bfd, bin, bsize) != (ssize_t)bsize) perror("write");
    close(bfd);
    job.is_path_cmd = false; snprintf(job.spec.binary_path, sizeof job.spec.binary_path, "%s", path);
    job.attempts = 1;
    CHECK(worker_handler_dispatch(id2, &job, "abc", 3, 7, true) == 0, "dispatch full binary returns 0");

    CHECK(net_recv_msg(w2.sv, &h, rb, sizeof rb) == 1 && h.type == MSG_CHECKPOINT_RESTORE &&
          h.len == sizeof(msg_checkpoint_t) + 3, "1st frame: CHECKPOINT_RESTORE");
    msg_checkpoint_t cph; memcpy(&cph, rb, sizeof cph);
    CHECK(ntohl(cph.job_id) == 21 && ntohl(cph.seq) == 7 && ntohl(cph.len) == 3 &&
          memcmp(rb + sizeof cph, "abc", 3) == 0, "checkpoint carries seq 7 and the data");
    CHECK(net_recv_msg(w2.sv, &h, &a, sizeof a) == 1 && h.type == MSG_JOB_ASSIGN &&
          a.is_path_cmd == 0 && util_ntoh64(a.binary_size) == bsize && ntohl(a.attempt) == 2,
          "2nd frame: ASSIGN with exact binary_size, attempt 2");
    size_t got = 0; int chunks = 0, same = 1;
    while (got < bsize && net_recv_msg(w2.sv, &h, rb, sizeof rb) == 1 && h.type == MSG_JOB_BINARY_CHUNK) {
        if (memcmp(rb, bin + got, h.len) != 0) same = 0;
        got += h.len; chunks++;
    }
    CHECK(got == bsize && same && chunks == 3, "binary arrives as 3 chunks, exact bytes");
    CHECK(quiet(w2.sv, 100), "no bytes beyond binary_size");

    /* Cached */
    snprintf(job.binary_sha1, sizeof job.binary_sha1, "%040d", 0);
    CHECK(worker_handler_dispatch(id2, &job, NULL, 0, 0, false) == 0, "dispatch cached returns 0");
    msg_binary_ref_t ref;
    CHECK(net_recv_msg(w2.sv, &h, &a, sizeof a) == 1 && h.type == MSG_JOB_ASSIGN &&
          a.is_path_cmd == 0 && util_ntoh64(a.binary_size) == 0 &&
          net_recv_msg(w2.sv, &h, &ref, sizeof ref) == 1 && h.type == MSG_JOB_BINARY_CACHED &&
          ntohl(ref.job_id) == 21 && strlen(ref.sha1) == 40, "cached: ASSIGN(size 0) + BINARY_CACHED");

    /* Empty file and missing file */
    bfd = open(path, O_TRUNC | O_WRONLY); close(bfd);
    CHECK(worker_handler_dispatch(id2, &job, NULL, 0, 0, true) == -1 && quiet(w2.sv, 100),
          "empty binary: -1, nothing sent");
    unlink(path);
    CHECK(worker_handler_dispatch(id2, &job, NULL, 0, 0, true) == -1 && quiet(w2.sv, 100),
          "missing binary: -1, nothing sent");
    free(bin);

    /* kill / preempt / migrate */
    msg_job_ref_t ref2;
    CHECK(worker_handler_kill_job(id2, 21, "cancelled by alice") == 0 &&
          net_recv_msg(w2.sv, &h, &ref2, sizeof ref2) == 1 && h.type == MSG_JOB_KILL &&
          ntohl(ref2.job_id) == 21, "kill -> MSG_JOB_KILL");
    CHECK(worker_handler_kill_job(id2, 22, "preempted by Job 9") == 0 &&
          net_recv_msg(w2.sv, &h, &ref2, sizeof ref2) == 1 && h.type == MSG_JOB_PREEMPT,
          "reason 'preempt...' -> MSG_JOB_PREEMPT");
    CHECK(worker_handler_migrate_job(id2, 23) == 0 &&
          net_recv_msg(w2.sv, &h, &ref2, sizeof ref2) == 1 && h.type == MSG_JOB_MIGRATE &&
          ntohl(ref2.job_id) == 23, "migrate -> MSG_JOB_MIGRATE");
    CHECK(worker_handler_kill_job(9999, 1, "x") == -1, "kill on unknown worker -> -1");

    /* ---------------- already-DEAD worker: no second rescue ---------------- */
    int rescues_before = R.rescues;
    pthread_mutex_lock(&g_lock);                    /* pretend heartbeat.c declared it DEAD */
    find_slot(id2)->info.state = WORKER_DEAD;
    pthread_mutex_unlock(&g_lock);
    worker_handler_drop_connection(id2);
    CHECK(read(w2.sv, &tmp, 1) == 0, "drop_connection: socket shut down");
    pthread_join(w2.t, NULL);
    CHECK(R.rescues == rescues_before, "already DEAD: handler exits WITHOUT a second rescue");
    close(w2.sv);

    /* ---------------- heartbeat after DEAD -> dropped, no rescue ---------------- */
    fake_worker_t w3;
    uint32_t id3 = connect_worker(&w3, 1, 1, 0);
    pthread_mutex_lock(&g_lock);
    find_slot(id3)->info.state = WORKER_DEAD;
    pthread_mutex_unlock(&g_lock);
    msg_heartbeat_t hb3 = { htonl(1), htonl(0) };
    send_msg(w3.sv, MSG_HEARTBEAT, &hb3, sizeof hb3);
    CHECK(read(w3.sv, &tmp, 1) == 0, "heartbeat after DEAD: connection dropped");
    pthread_join(w3.t, NULL);
    CHECK(R.rescues == rescues_before, "...and no rescue (jobs were already rescued)");
    close(w3.sv);

    /* ---------------- table full -> MSG_ERROR ---------------- */
    while (worker_table_add("10.9.9.9", -1, 1, 1, 0) != 0) ;       /* fill it (DEAD slots too) */
    fake_worker_t w4;
    int sv[2]; socketpair(AF_UNIX, SOCK_STREAM, 0, sv);
    w4.fd = sv[0]; w4.sv = sv[1]; snprintf(w4.ip, sizeof w4.ip, "10.0.0.9");
    w4.reg.cores = 1; w4.reg.ram_mb = 1; w4.reg.gpus = 0;
    pthread_create(&w4.t, NULL, run_handler, &w4);
    msg_error_t e;
    CHECK(net_recv_msg(w4.sv, &h, &e, sizeof e) == 1 && h.type == MSG_ERROR &&
          (int32_t)ntohl((uint32_t)e.code) == ERR_BAD_REQUEST, "table full: MSG_ERROR, then closed");
    pthread_join(w4.t, NULL);
    close(w4.sv);

    printf("%d passed, %d failed\n", passed, failed);
    return failed ? 1 : 0;
}
