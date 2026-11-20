#define _GNU_SOURCE
#include "worker/job_runner.h"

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

/* ---------- reporting ---------- */

static void send_result(int job_id, uint32_t status, const char *diag, const job_telemetry_t *t,
                        int exit_code, int term_signal)
{
    job_result_t r;
    memset(&r, 0, sizeof r);
    r.job_id = job_id; r.status = status; r.exit_code = exit_code; r.term_signal = term_signal;
    if (t) { r.peak_rss_kb = t->peak_rss_kb; r.cpu_ms = t->cpu_ms; r.page_faults = t->page_faults; }
    util_strlcpy(r.diagnosis, diag, sizeof r.diagnosis);
    worker_send(MSG_JOB_RESULT, &r, sizeof r);
}

static void free_slot_locked(job_t *j)
{
    if (j->cache_ref) cache_release(j->sha1);
    free(j->ckpt_data);
    memset(j, 0, sizeof *j);                            /* state = JS_FREE */
}

/* Job is over: flush output, diagnose, report, clean up (5B, 5E). Lock held. */
static void finalize_locked(job_t *j)
{
    telemetry_update(j->pid, &j->telem);                /* best effort: usually already reaped */
    checkpoint_poll_locked(j);                          /* capture a last checkpoint written on SIGTERM */
    output_flush_locked(j);                             /* remaining output BEFORE the result */

    char diag[PROTO_DIAG_MAX];
    int code, sig;
    uint32_t status = diagnose_status(j->wait_status, j->kill_reason, j->time_sec, j->ram_mb,
                                      diag, sizeof diag, &code, &sig);
    send_result(j->job_id, status, diag, &j->telem, code, sig);

    if (status == RES_COMPLETED)   wlog("Job %d RUNNING -> COMPLETED", j->job_id);
    else if (status == RES_FAILED) wlog("[ERROR] Job %d Failed. Diagnosis: %s", j->job_id, diag);
    else                           wlog("Job %d stopped: %s", j->job_id, diag);

    util_rm_rf(j->workdir);                             /* only now: output is already sent */
    free_slot_locked(j);
}

static void fail_pending_locked(job_t *j, uint32_t status, const char *why)
{
    wlog("Job %d could not start: %s", j->job_id, why);
    send_result(j->job_id, status, why, NULL, -1, 0);
    util_rm_rf(j->workdir);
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
    if (apply_job_limits(j->job_id, (int)j->ram_mb, (int)j->time_sec) < 0) _exit(126);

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
        fail_pending_locked(j, RES_FAILED, "could not create job directory"); return;
    }
    snprintf(j->logpath,  sizeof j->logpath,  "%s/output.log",  j->workdir);
    snprintf(j->ckpt_dir, sizeof j->ckpt_dir, "%s/checkpoint", j->workdir);

    if (j->binary_mode == BIN_PATH) {
        util_strlcpy(j->exec_path, j->path, sizeof j->exec_path);          /* execvp finds it in PATH */
    } else {
        char src[JOB_PATH_MAX];
        if (cache_path(j->sha1, src, sizeof src) < 0) { fail_pending_locked(j, RES_FAILED, "binary missing from cache"); return; }
        snprintf(j->exec_path, sizeof j->exec_path, "%s/%s", j->workdir, util_basename(j->path));
        if (util_copy_file(src, j->exec_path, 0755) < 0) { fail_pending_locked(j, RES_FAILED, "could not copy binary into job dir"); return; }
        cache_mark_used(j->sha1);                                           /* LRU touch + pin */
        j->cache_ref = 1;
    }
    if (checkpoint_prepare_locked(j) < 0) { fail_pending_locked(j, RES_FAILED, "could not prepare checkpoint dir"); return; }
    if (limits_chown_tree(j->workdir) < 0) { fail_pending_locked(j, RES_FAILED, "could not chown job dir to nobody"); return; }

    char *kv = NULL;
    char **env = build_env(j, &kv);
    if (!env) { fail_pending_locked(j, RES_FAILED, "out of memory"); return; }

    pid_t pid = fork();
    if (pid < 0) { free(kv); free(env); fail_pending_locked(j, RES_FAILED, "fork failed"); return; }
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

void job_runner_on_assign(const job_assign_t *a)
{
    job_runner_lock();
    if (job_runner_find_locked(a->job_id)) { job_runner_unlock(); return; }   /* duplicate assign */

    job_t *j = NULL;
    for (int i = 0; i < JOB_SLOTS && !j; i++) if (g_jobs[i].state == JS_FREE) j = &g_jobs[i];
    if (!j) {
        send_result(a->job_id, RES_REJECTED, "worker has no free job slots", NULL, -1, 0);
        job_runner_unlock(); return;
    }
    memset(j, 0, sizeof *j);
    j->state = JS_PENDING;
    j->job_id = a->job_id;
    j->cores = a->cores; j->ram_mb = a->ram_mb; j->time_sec = a->time_sec; j->gpus = a->gpus;
    j->binary_mode = a->binary_mode;
    util_strlcpy(j->path, a->path, sizeof j->path);
    util_strlcpy(j->sha1, a->sha1, sizeof j->sha1);
    if (a->binary_mode != BIN_PATH) j->awaiting |= AWAIT_BINARY;
    if (a->has_checkpoint)          j->awaiting |= AWAIT_CKPT;

    wlog("Job %d ASSIGNED, forking...", j->job_id);
    if (j->awaiting == 0) start_locked(j);
    job_runner_unlock();
}

void job_runner_on_binary_payload(const binary_hdr_t *h, const void *data)
{
    int ok = cache_store(h->name, h->sha1, data, (size_t)h->size) == 0;    /* cache it even if the job is gone */
    job_runner_lock();
    job_t *j = job_runner_find_locked(h->job_id);
    if (j && j->state == JS_PENDING) {
        if (ok) job_runner_mark_ready_locked(j, AWAIT_BINARY);
        else    fail_pending_locked(j, RES_FAILED, "received binary failed verification");
    }
    job_runner_unlock();
}

void job_runner_on_binary_cached(const binary_cached_t *b)
{
    job_runner_lock();
    job_t *j = job_runner_find_locked(b->job_id);
    if (j && j->state == JS_PENDING) {
        if (cache_has(b->sha1)) {
            job_runner_mark_ready_locked(j, AWAIT_BINARY);
        } else {                                                            /* file vanished: ask for a re-send */
            wlog("Job %d: cached binary %s is gone, requesting full transfer", b->job_id, b->sha1);
            binary_cached_t need = { b->job_id, {0} };
            util_strlcpy(need.sha1, b->sha1, sizeof need.sha1);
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
        uint32_t st = reason == CANCEL_PREEMPT ? RES_PREEMPTED : reason == CANCEL_MIGRATE ? RES_MIGRATED : RES_CANCELLED;
        send_result(job_id, st, "Stopped before start", NULL, -1, 0);
        util_rm_rf(j->workdir);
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
#ifdef __APPLE__
                    /* macOS ignores RLIMIT_AS: enforce -ram on resident memory instead. */
                    if (j->kill_reason == KILL_NONE && j->telem.rss_kb > (uint64_t)j->ram_mb * 1024u) {
                        j->kill_reason = KILL_MEMORY;
                        job_runner_kill_group(j, SIGKILL);
                    }
#endif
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
        if (j->state != JS_FREE) { util_rm_rf(j->workdir); free_slot_locked(j); }
    }
    job_runner_unlock();
}
