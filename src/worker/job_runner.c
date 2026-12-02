#define _GNU_SOURCE
#include "worker/job_runner.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif

#include "common/sha1.h"
#include "common/util.h"
#include "worker/cache.h"
#include "worker/checkpoint.h"
#include "worker/limits.h"
#include "worker/output.h"
#include "worker/register.h"

extern char **environ;

#define MONITOR_TICK_MS   50
#define SAMPLE_PERIOD_MS  250

static job_t           g_jobs[JOB_SLOTS];
static pthread_mutex_t g_mtx = PTHREAD_MUTEX_INITIALIZER;

void   job_runner_lock(void)   { pthread_mutex_lock(&g_mtx); }
void   job_runner_unlock(void) { pthread_mutex_unlock(&g_mtx); }
job_t *job_runner_slot(int i)  { return &g_jobs[i]; }

job_t *job_runner_find_locked(int job_id)
{
    for (int i = 0; i < JOB_SLOTS; i++)
        if (g_jobs[i].state != JS_FREE && g_jobs[i].job_id == job_id) return &g_jobs[i];
    return NULL;
}

void job_runner_kill_group(job_t *j, int sig)
{
    if (j->pid <= 0) return;
    if (kill(-j->pid, sig) < 0) kill(j->pid, sig);      /* job is its own process group leader */
}

/* ---------- reporting (wire format: proto.h, network byte order) ---------- */

static void send_stats(int job_id, const job_telemetry_t *t)
{
    msg_job_stats_t m = { htonl((uint32_t)job_id), util_hton64(t->peak_rss_kb),
                          util_hton64(t->cpu_ms), util_hton64(t->page_faults) };
    worker_send(MSG_JOB_STATS, &m, sizeof m);
}

/* COMPLETED (exit 0, no signal) or FAILED (anything else): the diagnosis goes in `reason`. */
static void send_finished(int job_id, int exit_code, int term_signal, const char *diag)
{
    msg_job_finished_t m;
    memset(&m, 0, sizeof m);
    m.job_id = htonl((uint32_t)job_id);
    m.exit_code = (int32_t)htonl((uint32_t)exit_code);
    m.term_signal = (int32_t)htonl((uint32_t)term_signal);
    util_strlcpy(m.reason, diag, sizeof m.reason);
    worker_send(MSG_JOB_FINISHED, &m, sizeof m);
}

/* Cancelled / preempted / migrated / rejected (the last three: requeue without using an attempt). */
static void send_stopped(int job_id, uint32_t kind, const char *why)
{
    msg_job_stopped_t m;
    memset(&m, 0, sizeof m);
    m.job_id = htonl((uint32_t)job_id);
    m.kind = htonl(kind);
    util_strlcpy(m.reason, why, sizeof m.reason);
    worker_send(MSG_JOB_STOPPED, &m, sizeof m);
}

void job_runner_reject(int job_id, const char *why) { send_stopped(job_id, STOP_REJECTED, why); }

/* Remove /tmp/osn_job_<id>, but only if it is still the directory this job created.
 * With several workers on one machine (and the same job id moving between them on
 * migrate / rescue / preemption) the new worker may already have re-created the
 * directory; deleting by name alone would wipe the new run's files. */
static void cleanup_workdir_locked(job_t *j)
{
    if (!j->workdir[0] || j->workdir_ino == 0) return;      /* never created by us */
    struct stat st;
    if (lstat(j->workdir, &st) == 0 && S_ISDIR(st.st_mode) &&
        st.st_dev == j->workdir_dev && st.st_ino == j->workdir_ino)
        util_rm_rf(j->workdir);
    j->workdir_ino = 0;
}

static void free_slot_locked(job_t *j)
{
    if (j->cache_ref) cache_release(j->sha1);
    free(j->ckpt_data);
    free(j->bin_buf);
    memset(j, 0, sizeof *j);                            /* state = JS_FREE */
}

/* Job is over: flush output, diagnose, report, clean up (5B, 5E). Lock held. */
static void finalize_locked(job_t *j)
{
    telemetry_update(j->pid, &j->telem);                /* best effort: usually already reaped */
    checkpoint_poll_locked(j);                          /* capture a last checkpoint written on SIGTERM */
    output_flush_locked(j);                             /* remaining output BEFORE the final message */

    char diag[REASON_MAX_LEN];
    int code, sig;
    jobend_t end = diagnose_status(j->wait_status, j->kill_reason, j->time_sec, j->ram_mb,
                                   diag, sizeof diag, &code, &sig);
    /* Output and the last checkpoint were sent above, so nothing needs the directory any
     * more. Remove it BEFORE the final report: as soon as the scheduler reads that report it
     * may requeue the job onto another worker on this same machine, which re-creates
     * /tmp/osn_job_<id>. */
    cleanup_workdir_locked(j);
    send_stats(j->job_id, &j->telem);

    switch (end) {
    case JOBEND_COMPLETED:
        send_finished(j->job_id, code, sig, diag);
        wlog("Job %d RUNNING -> COMPLETED", j->job_id);
        break;
    case JOBEND_FAILED:
        send_finished(j->job_id, code, sig, diag);
        wlog("[ERROR] Job %d Failed. Diagnosis: %s", j->job_id, diag);
        break;
    default:
        send_stopped(j->job_id, end == JOBEND_CANCELLED ? STOP_CANCELLED :
                                end == JOBEND_PREEMPTED ? STOP_PREEMPTED :
                                end == JOBEND_MIGRATED  ? STOP_MIGRATED  : STOP_REJECTED, diag);
        wlog("Job %d stopped: %s", j->job_id, diag);
    }

    free_slot_locked(j);
}

static void fail_pending_locked(job_t *j, const char *why)
{
    wlog("Job %d could not start: %s", j->job_id, why);
    cleanup_workdir_locked(j);                          /* before the report: see finalize_locked */
    send_finished(j->job_id, -1, 0, why);
    free_slot_locked(j);
}

/* ---------- starting a job (5A) ---------- */

static char **build_env(const job_t *j, char **kv_out)
{
    int n = 0;
    while (environ && environ[n]) n++;
    char **env = calloc((size_t)n + 2, sizeof *env);
    if (!env) return NULL;
    for (int i = 0; i < n; i++) env[i] = environ[i];
    char *kv = malloc(JOB_PATH_MAX + 32);
    if (!kv) { free(env); return NULL; }
    snprintf(kv, JOB_PATH_MAX + 32, "OSN_CHECKPOINT_DIR=%s", j->ckpt_dir);
    env[n] = kv;
    *kv_out = kv;                                       /* the only string we own */
    return env;
}

/* Child between fork() and exec. Allocation-free from here on. */
static void child_exec(const job_t *j, char **envp)
{
    setpgid(0, 0);
#ifdef __linux__
    pid_t worker_pid = getppid();
#endif
    if (apply_job_limits(j->job_id, (int)j->ram_mb, (int)j->time_sec) < 0) _exit(126);
#ifdef __linux__
    /* If the worker is killed outright (kill -9, crash) nobody would ever reap or stop this
     * job: it would keep running as an orphan. Ask the kernel to SIGKILL it when the worker
     * dies. Set AFTER the setuid() in apply_job_limits(): a credential change clears it.
     * (fork() runs on the worker's main thread, which lives as long as the worker.) */
    if (prctl(PR_SET_PDEATHSIG, SIGKILL) < 0 || getppid() != worker_pid) _exit(126);
#endif

    int fd = open(j->logpath, O_WRONLY | O_CREAT | O_TRUNC, 0644);   /* 5B: stdout+stderr -> output.log */
    if (fd < 0) _exit(126);
    dup2(fd, STDOUT_FILENO);
    dup2(fd, STDERR_FILENO);
    if (fd > 2) close(fd);
    int nul = open("/dev/null", O_RDONLY);
    if (nul >= 0) { dup2(nul, STDIN_FILENO); if (nul > 2) close(nul); }

    long maxfd = sysconf(_SC_OPEN_MAX);                 /* never leak the scheduler socket to a job */
    if (maxfd < 0 || maxfd > 4096) maxfd = 4096;
    for (int f = 3; f < maxfd; f++) close(f);

    signal(SIGINT, SIG_DFL);
    signal(SIGPIPE, SIG_DFL);
    sigset_t none; sigemptyset(&none); sigprocmask(SIG_SETMASK, &none, NULL);

    environ = envp;
    char *argv[2] = { (char *)j->exec_path, NULL };
    execvp(j->exec_path, argv);
    static const char msg[] = "worker: exec failed\n";
    (void)!write(STDERR_FILENO, msg, sizeof msg - 1);
    _exit(127);
}

static void start_locked(job_t *j)
{
    if (limits_prepare_workdir(j->job_id, j->workdir, sizeof j->workdir) < 0) {
        fail_pending_locked(j, "could not create job directory"); return;
    }
    struct stat wst;
    if (lstat(j->workdir, &wst) == 0) { j->workdir_dev = wst.st_dev; j->workdir_ino = wst.st_ino; }
    if (snprintf(j->logpath,  sizeof j->logpath,  "%s/output.log", j->workdir) >= (int)sizeof j->logpath ||
    snprintf(j->ckpt_dir, sizeof j->ckpt_dir, "%s/checkpoint", j->workdir) >= (int)sizeof j->ckpt_dir) {
    fail_pending_locked(j, "job directory path too long"); return;
    }

    if (j->is_path_cmd) {
        util_strlcpy(j->exec_path, j->path, sizeof j->exec_path);          /* execvp finds it in PATH */
    } else {
        char src[JOB_PATH_MAX];
        if (cache_path(j->sha1, src, sizeof src) < 0) { fail_pending_locked(j, "binary missing from cache"); return; }
        snprintf(j->exec_path, sizeof j->exec_path, "%s/%s", j->workdir, util_basename(j->path));
        if (util_copy_file(src, j->exec_path, 0755) < 0) { fail_pending_locked(j, "could not copy binary into job dir"); return; }
        cache_mark_used(j->sha1);                                           /* LRU touch + pin */
        j->cache_ref = 1;
    }
    if (checkpoint_prepare_locked(j) < 0) { fail_pending_locked(j, "could not prepare checkpoint dir"); return; }
    if (limits_chown_tree(j->workdir) < 0) { fail_pending_locked(j, "could not chown job dir to nobody"); return; }

    char *kv = NULL;
    char **env = build_env(j, &kv);
    if (!env) { fail_pending_locked(j, "out of memory"); return; }

    pid_t pid = fork();
    if (pid < 0) { free(kv); free(env); fail_pending_locked(j, "fork failed"); return; }
    if (pid == 0) child_exec(j, env);                                      /* never returns */

    setpgid(pid, pid);                                                      /* also done in child: avoids a race */
    free(kv);
    free(env);
    j->pid = pid;
    j->state = JS_RUNNING;
    j->start_ms = util_now_ms();
    j->deadline_ms = j->start_ms + (uint64_t)j->time_sec * 1000u;
    j->telem.job_id = j->job_id;
    wlog("Job %d forked as pid %d (%s)", j->job_id, (int)pid, j->path);
}

void job_runner_mark_ready_locked(job_t *j, uint32_t await_bit)
{
    j->awaiting &= ~await_bit;
    if (j->awaiting == 0 && j->state == JS_PENDING) start_locked(j);
}

/* ---------- message handlers ---------- */

static int32_t g_recv_job = -1;     /* job the current run of MSG_JOB_BINARY_CHUNKs belongs to */

void job_runner_on_assign(const msg_job_assign_t *a)
{
    int32_t id = (int32_t)ntohl(a->job_id);
    job_runner_lock();
    job_t *j = job_runner_find_locked(id);
    int fresh = 0;                                                        /* first assign for this job */
    if (j) {
        /* A second assign for a pending job is the scheduler's answer to MSG_NEED_BINARY: restart the transfer. */
        if (!(j->state == JS_PENDING && (j->awaiting & AWAIT_BINARY))) { job_runner_unlock(); return; }
        free(j->bin_buf); j->bin_buf = NULL; j->bin_got = 0;
    } else {
        for (int i = 0; i < JOB_SLOTS && !j; i++) if (g_jobs[i].state == JS_FREE) j = &g_jobs[i];
        if (!j) { job_runner_reject(id, "worker has no free job slots"); job_runner_unlock(); return; }
        memset(j, 0, sizeof *j);
        j->state = JS_PENDING;
        j->job_id = id;
        fresh = 1;
    }
    j->attempt = ntohl(a->attempt);
    j->ram_mb = ntohl(a->ram_mb);
    j->time_sec = ntohl(a->time_sec);
    j->is_path_cmd = a->is_path_cmd != 0;
    j->binary_size = util_ntoh64(a->binary_size);
    memcpy(j->path, a->binary, sizeof j->path - 1);                       /* field may lack a NUL */
    j->path[sizeof j->path - 1] = '\0';
    /* The scheduler sends MSG_CHECKPOINT_RESTORE right before every assign (also the
     * re-sent one after MSG_NEED_BINARY), so pick it up whenever the job has not started. */
    if (checkpoint_attach_stash_locked(j) && fresh) wlog("Job %d will resume from checkpoint #%u", id, j->ckpt_seq);

    wlog("Job %d ASSIGNED (attempt %u), forking...", id, j->attempt);
    j->awaiting = 0;
    if (!j->is_path_cmd) {
        j->awaiting |= AWAIT_BINARY;                                      /* chunks, or a BINARY_CACHED message */
        if (j->binary_size > 0) {
            if (j->binary_size > MAX_BINARY_BYTES || !(j->bin_buf = malloc((size_t)j->binary_size))) {
                fail_pending_locked(j, "binary too large to receive"); job_runner_unlock(); return;
            }
            g_recv_job = id;
        }
    }
    if (j->awaiting == 0) start_locked(j);
    job_runner_unlock();
}

void job_runner_on_binary_chunk(const void *data, size_t len)
{
    job_runner_lock();
    job_t *j = job_runner_find_locked(g_recv_job);
    if (!j || j->state != JS_PENDING || !j->bin_buf) { job_runner_unlock(); return; }   /* cancelled meanwhile */
    if (j->bin_got + len > j->binary_size) { fail_pending_locked(j, "binary larger than announced"); job_runner_unlock(); return; }
    memcpy(j->bin_buf + j->bin_got, data, len);
    j->bin_got += len;

    if (j->bin_got == j->binary_size) {                                   /* complete: hash, cache, go */
        sha1_buf_hex(j->bin_buf, (size_t)j->binary_size, j->sha1);
        int ok = cache_store(j->path, j->sha1, j->bin_buf, (size_t)j->binary_size) == 0;
        free(j->bin_buf); j->bin_buf = NULL;
        if (!ok) { fail_pending_locked(j, "could not store received binary in cache"); job_runner_unlock(); return; }
        j->awaiting &= ~AWAIT_BINARY;
        start_locked(j);
    }
    job_runner_unlock();
}

void job_runner_on_binary_cached(const msg_binary_ref_t *b)
{
    int32_t id = (int32_t)ntohl(b->job_id);
    char sha[PROTO_SHA1_HEX];
    memcpy(sha, b->sha1, sizeof sha); sha[sizeof sha - 1] = '\0';

    job_runner_lock();
    job_t *j = job_runner_find_locked(id);
    if (j && j->state == JS_PENDING && (j->awaiting & AWAIT_BINARY)) {
        if (cache_has(sha)) {
            util_strlcpy(j->sha1, sha, sizeof j->sha1);
            j->awaiting &= ~AWAIT_BINARY;
            start_locked(j);
        } else {                                                            /* file vanished: ask for a re-send */
            wlog("Job %d: cached binary %s is gone, requesting full transfer", id, sha);
            msg_binary_ref_t need;
            memset(&need, 0, sizeof need);
            need.job_id = htonl((uint32_t)id);
            util_strlcpy(need.sha1, sha, sizeof need.sha1);
            worker_send(MSG_NEED_BINARY, &need, sizeof need);
        }
    }
    job_runner_unlock();
}

void job_runner_on_cancel(int job_id, uint32_t reason)
{
    job_runner_lock();
    job_t *j = job_runner_find_locked(job_id);
    if (!j) { job_runner_unlock(); return; }

    if (j->state == JS_PENDING) {                                           /* never started */
        cleanup_workdir_locked(j);                                          /* before the report */
        send_stopped(job_id, reason == CANCEL_PREEMPT ? STOP_PREEMPTED : reason == CANCEL_MIGRATE ? STOP_MIGRATED : STOP_CANCELLED,
                     "Stopped before start");
        free_slot_locked(j);
    } else if (j->state == JS_RUNNING && j->kill_reason == KILL_NONE) {
        switch (reason) {
        case CANCEL_PREEMPT: j->kill_reason = KILL_PREEMPT; job_runner_kill_group(j, SIGKILL); break;
        case CANCEL_MIGRATE: checkpoint_begin_migrate_locked(j); break;
        default:             j->kill_reason = KILL_CANCEL;  job_runner_kill_group(j, SIGKILL); break;
        }
        wlog("Job %d kill sent (reason %u)", job_id, reason);               /* monitor thread reaps it */
    }
    job_runner_unlock();
}

/* ---------- monitor thread: watchdog, memory watch, reaping (5A, 5C) ---------- */

/* -ram enforcement on top of setrlimit (5A).
 * macOS ignores RLIMIT_AS: enforce -ram on resident memory instead.
 * Linux: RLIMIT_AS (= -ram) never kills anything; malloc() just starts returning NULL.
 * A job that keeps leaking and ignores NULL (sample_test/leak) would then sit there until
 * its -time limit and be reported as a timeout. So: a job whose address space has run
 * into the cap (within max(10%, 8MB), never below half of it) AND that really uses the
 * memory (resident >= half the cap) is reported as over its memory limit. */
static int over_memory_limit(const job_t *j)
{
    uint64_t cap_kb = (uint64_t)j->ram_mb * 1024u;
#ifdef __APPLE__
    return j->telem.rss_kb > cap_kb;
#else
    uint64_t headroom = cap_kb / 10 > 8192u ? cap_kb / 10 : 8192u;
    uint64_t near_cap = cap_kb > headroom ? cap_kb - headroom : 0;
    if (near_cap < cap_kb / 2) near_cap = cap_kb / 2;
    return j->telem.vm_kb >= near_cap && j->telem.rss_kb >= cap_kb / 2;
#endif
}

static void *monitor_main(void *arg)
{
    (void)arg;
    for (;;) {
        util_sleep_ms(MONITOR_TICK_MS);
        job_runner_lock();
        uint64_t now = util_now_ms();
        for (int i = 0; i < JOB_SLOTS; i++) {
            job_t *j = &g_jobs[i];
            if (j->state != JS_RUNNING) continue;

            if (now - j->last_sample_ms >= SAMPLE_PERIOD_MS) {              /* 5D: live numbers */
                j->last_sample_ms = now;
                if (telemetry_update(j->pid, &j->telem) == 0) {
                    if (j->kill_reason == KILL_NONE && over_memory_limit(j)) {
                        j->kill_reason = KILL_MEMORY;
                        job_runner_kill_group(j, SIGKILL);
                    }
                }
            }
            if (j->kill_reason == KILL_NONE && now >= j->deadline_ms) {     /* wall-clock deadline */
                j->kill_reason = KILL_TIMEOUT;
                job_runner_kill_group(j, SIGKILL);
            }
            if (j->kill_reason == KILL_MIGRATE && !j->sigkill_sent && now >= j->kill_at_ms) {
                j->sigkill_sent = 1;                                        /* SIGTERM grace period over */
                job_runner_kill_group(j, SIGKILL);
            }

            int st = 0;
            pid_t r = waitpid(j->pid, &st, WNOHANG);                        /* reap: no zombies */
            if (r == j->pid || (r < 0 && errno == ECHILD)) {
                j->wait_status = (r == j->pid) ? st : 0;
                finalize_locked(j);
            }
        }
        job_runner_unlock();
    }
    return NULL;
}

int job_runner_init(void)
{
    pthread_t t;
    if (pthread_create(&t, NULL, monitor_main, NULL) != 0) return -1;
    pthread_detach(t);
    return 0;
}

/* ---------- queries / bulk operations ---------- */

int job_runner_active_count(void)
{
    int n = 0;
    job_runner_lock();
    for (int i = 0; i < JOB_SLOTS; i++) if (g_jobs[i].state != JS_FREE) n++;
    job_runner_unlock();
    return n;
}

int job_runner_snapshot_telemetry(job_telemetry_t *out, int max)
{
    int n = 0;
    job_runner_lock();
    for (int i = 0; i < JOB_SLOTS && n < max; i++)
        if (g_jobs[i].state == JS_RUNNING) out[n++] = g_jobs[i].telem;
    job_runner_unlock();
    return n;
}

/* Connection to the scheduler is gone: the scheduler will requeue these, so just clean up. */
void job_runner_kill_all(void)
{
    job_runner_lock();
    for (int i = 0; i < JOB_SLOTS; i++) {
        job_t *j = &g_jobs[i];
        if (j->state == JS_RUNNING) {
            job_runner_kill_group(j, SIGKILL);
            int st; waitpid(j->pid, &st, 0);
        }
        if (j->state != JS_FREE) { cleanup_workdir_locked(j); free_slot_locked(j); }
    }
    job_runner_unlock();
}
