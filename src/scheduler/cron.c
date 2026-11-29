/*
 * cron.c - Recurring job templates (Section 12).  (Member 3)
 *
 * Step 10: template table (ids from 1), add / cancel / list, 1 s cron_tick().
 *
 * Lock rule: g_cron_lock is NEVER held while acquiring job_table_lock, so
 * cron_tick() and cron_add_template() never deadlock with job_table_submit().
 */
#include "scheduler/cron.h"

#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "common/log.h"
#include "common/sha1.h"
#include "scheduler/job_queue.h"
#include "scheduler/sched_hooks.h"

#define CRON_MAX_TEMPLATES 128

typedef struct {
    bool            used;
    bool            active;
    uint32_t        id;
    char            user[USERNAME_MAX_LEN + 1];
    job_spec_t      spec;
    bool            is_path_cmd;
    uint64_t        binary_size;
    char            binary_sha1[SHA1_HEX_LEN];
    uint32_t        interval_sec;
    uint32_t        run_count;
    struct timespec next_due_time;
} cron_template_t;

static pthread_mutex_t g_cron_lock = PTHREAD_MUTEX_INITIALIZER;
static cron_template_t g_templates[CRON_MAX_TEMPLATES];
static uint32_t        g_next_tmpl_id = 1;

static void set_err(char *err, size_t len, const char *msg)
{
    if (err && len > 0)
        snprintf(err, len, "%s", msg ? msg : "");
}

static bool ts_reached(const struct timespec *now, const struct timespec *due)
{
    if (now->tv_sec != due->tv_sec)
        return now->tv_sec > due->tv_sec;
    return now->tv_nsec >= due->tv_nsec;
}

int cron_init(void)
{
    pthread_mutex_lock(&g_cron_lock);
    memset(g_templates, 0, sizeof g_templates);
    g_next_tmpl_id = 1;
    pthread_mutex_unlock(&g_cron_lock);
    return 0;
}

void cron_shutdown(void)
{
    pthread_mutex_lock(&g_cron_lock);
    memset(g_templates, 0, sizeof g_templates);
    pthread_mutex_unlock(&g_cron_lock);
}

static proto_err_t spawn_cron_job(const cron_template_t *tmpl, uint32_t run_number,
                                  char *err, size_t err_len)
{
    job_spec_t jspec = tmpl->spec;
    jspec.cron_every_sec = 0;           /* spawned copy is a regular job, not another template */

    job_table_lock();
    if (job_queue_count() >= JOB_QUEUE_CAPACITY) {
        job_table_unlock();
        set_err(err, err_len, "Queue is full");
        return ERR_QUEUE_FULL;
    }

    job_t *j = job_table_create(&jspec, tmpl->user);
    if (!j) {
        job_table_unlock();
        set_err(err, err_len, "out of memory");
        return ERR_BAD_REQUEST;
    }

    j->is_path_cmd      = tmpl->is_path_cmd;
    j->binary_size      = tmpl->binary_size;
    snprintf(j->binary_sha1, sizeof j->binary_sha1, "%s", tmpl->binary_sha1);
    j->cron_template_id = tmpl->id;
    j->cron_run_number  = run_number;

    proto_err_t rc = job_queue_push(j);
    if (rc != ERR_NONE) {
        j->state = JOB_FAILED;
        job_table_unlock();
        set_err(err, err_len, rc == ERR_QUEUE_FULL ? "Queue is full" : "failed to enqueue cron job");
        return rc;
    }

    uint32_t jid = j->id;
    log_line("SCHEDULER", "Cron %u injected Job %u (run #%u)",
             (unsigned)tmpl->id, (unsigned)jid, (unsigned)run_number);
    sched_notify(tmpl->user, "Cron %u injected Job %u (run #%u)",
                 (unsigned)tmpl->id, (unsigned)jid, (unsigned)run_number);

    job_table_unlock();
    return ERR_NONE;
}

proto_err_t cron_add_template(const job_spec_t *spec, const char *user,
                              uint32_t *template_id_out, char *err, size_t err_len)
{
    if (template_id_out) *template_id_out = 0;
    set_err(err, err_len, "");

    if (!spec || !user || !user[0]) {
        set_err(err, err_len, "invalid cron arguments");
        return ERR_BAD_REQUEST;
    }
    if (spec->cron_every_sec == 0) {
        set_err(err, err_len, "-every interval must be > 0");
        return ERR_BAD_REQUEST;
    }
    if (spec->depends_count > 0) {
        set_err(err, err_len, "cannot combine -every with -depends-on");
        return ERR_BAD_REQUEST;
    }
    if (spec->binary_path[0] == '\0' || spec->cores == 0 || spec->ram_mb == 0 ||
        spec->time_sec == 0 || spec->prio < 1 || spec->prio > JOB_PRIO_MAX) {
        set_err(err, err_len, "invalid job resource or priority parameters");
        return ERR_BAD_REQUEST;
    }

    bool     is_path_cmd = true;
    uint64_t binary_size = 0;
    char     binary_sha1[SHA1_HEX_LEN];
    binary_sha1[0] = '\0';

    struct stat st;
    if (stat(spec->binary_path, &st) == 0 && S_ISREG(st.st_mode) &&
        access(spec->binary_path, R_OK) == 0) {
        if (sha1_file(spec->binary_path, binary_sha1) == 0) {
            is_path_cmd = false;
            binary_size = (uint64_t)st.st_size;
        }
    }

    struct timespec now;
    job_now(&now);

    cron_template_t snapshot;
    pthread_mutex_lock(&g_cron_lock);

    int slot = -1;
    for (int i = 0; i < CRON_MAX_TEMPLATES; i++) {
        if (!g_templates[i].used) {
            slot = i;
            break;
        }
    }
    if (slot < 0) {
        pthread_mutex_unlock(&g_cron_lock);
        set_err(err, err_len, "cron template table full");
        return ERR_BAD_REQUEST;
    }

    cron_template_t *t = &g_templates[slot];
    memset(t, 0, sizeof *t);
    t->used         = true;
    t->active       = true;
    t->id           = g_next_tmpl_id++;
    snprintf(t->user, sizeof t->user, "%s", user);
    t->spec         = *spec;
    t->is_path_cmd  = is_path_cmd;
    t->binary_size  = binary_size;
    snprintf(t->binary_sha1, sizeof t->binary_sha1, "%s", binary_sha1);
    t->interval_sec = spec->cron_every_sec;
    t->run_count    = 1;
    t->next_due_time = now;
    t->next_due_time.tv_sec += (time_t)t->interval_sec;

    snapshot = *t;
    pthread_mutex_unlock(&g_cron_lock);

    proto_err_t rc = spawn_cron_job(&snapshot, 1, err, err_len);
    if (rc != ERR_NONE) {
        pthread_mutex_lock(&g_cron_lock);
        for (int i = 0; i < CRON_MAX_TEMPLATES; i++) {
            if (g_templates[i].used && g_templates[i].id == snapshot.id) {
                g_templates[i].used   = false;
                g_templates[i].active = false;
                break;
            }
        }
        pthread_mutex_unlock(&g_cron_lock);
        return rc;
    }

    if (template_id_out)
        *template_id_out = snapshot.id;
    return ERR_NONE;
}

proto_err_t cron_cancel_template(uint32_t template_id, const char *requested_by,
                                 char *err, size_t err_len)
{
    set_err(err, err_len, "");
    if (template_id == 0) {
        set_err(err, err_len, "invalid cron template id");
        return ERR_BAD_REQUEST;
    }

    pthread_mutex_lock(&g_cron_lock);
    cron_template_t *found = NULL;
    for (int i = 0; i < CRON_MAX_TEMPLATES; i++) {
        if (g_templates[i].used && g_templates[i].id == template_id) {
            found = &g_templates[i];
            break;
        }
    }

    if (!found) {
        pthread_mutex_unlock(&g_cron_lock);
        char msg[REASON_MAX_LEN];
        snprintf(msg, sizeof msg, "unknown cron template %u", (unsigned)template_id);
        set_err(err, err_len, msg);
        return ERR_BAD_REQUEST;
    }
    if (requested_by && strcmp(found->user, requested_by) != 0) {
        pthread_mutex_unlock(&g_cron_lock);
        set_err(err, err_len, "permission denied: not template owner");
        return ERR_NOT_OWNER;
    }
    if (!found->active) {
        pthread_mutex_unlock(&g_cron_lock);
        char msg[REASON_MAX_LEN];
        snprintf(msg, sizeof msg, "cron template %u already cancelled", (unsigned)template_id);
        set_err(err, err_len, msg);
        return ERR_BAD_REQUEST;
    }

    found->active = false;
    log_line("SCHEDULER", "Cron %u cancelled by %s",
             (unsigned)template_id, requested_by ? requested_by : "system");
    pthread_mutex_unlock(&g_cron_lock);
    return ERR_NONE;
}

size_t cron_list_templates(char *out, size_t out_len)
{
    if (!out || out_len == 0)
        return 0;

    size_t off = 0;
    pthread_mutex_lock(&g_cron_lock);

    int n = snprintf(out, out_len, "%-4s %-10s %-6s %-10s %-16s %s\n",
                     "ID", "EVERY(s)", "RUNS", "STATUS", "USER", "COMMAND");
    if (n > 0)
        off = (size_t)n < out_len ? (size_t)n : out_len - 1;

    for (int i = 0; i < CRON_MAX_TEMPLATES && off + 1 < out_len; i++) {
        const cron_template_t *t = &g_templates[i];
        if (!t->used)
            continue;
        n = snprintf(out + off, out_len - off, "%-4u %-10u %-6u %-10s %-16s %s\n",
                     (unsigned)t->id, (unsigned)t->interval_sec, (unsigned)t->run_count,
                     t->active ? "ACTIVE" : "CANCELLED", t->user, t->spec.binary_path);
        if (n > 0)
            off += (size_t)n < (out_len - off) ? (size_t)n : (out_len - off - 1);
    }

    pthread_mutex_unlock(&g_cron_lock);
    return off;
}

void cron_tick(void)
{
    cron_template_t due[CRON_MAX_TEMPLATES];
    uint32_t        due_runs[CRON_MAX_TEMPLATES];
    size_t          due_n = 0;

    struct timespec now;
    job_now(&now);

    pthread_mutex_lock(&g_cron_lock);
    for (int i = 0; i < CRON_MAX_TEMPLATES; i++) {
        cron_template_t *t = &g_templates[i];
        if (!t->used || !t->active)
            continue;
        if (!ts_reached(&now, &t->next_due_time))
            continue;

        t->run_count++;
        t->next_due_time.tv_sec += (time_t)t->interval_sec;
        due[due_n]      = *t;
        due_runs[due_n] = t->run_count;
        due_n++;
    }
    pthread_mutex_unlock(&g_cron_lock);

    for (size_t i = 0; i < due_n; i++)
        spawn_cron_job(&due[i], due_runs[i], NULL, 0);
}
