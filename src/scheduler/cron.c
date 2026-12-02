/*
 * cron.c - Recurring job templates (Section 12).  (Member 3)
 *
 * Template table (ids from 1, separate from job ids), add / cancel / list, and the 1 s
 * cron_tick() that injects a fresh job for every due template.
 */
#include "scheduler/cron.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "common/log.h"
#include "scheduler/sched_hooks.h"

typedef struct cron_tmpl {
    uint32_t         id;
    char             user[USERNAME_MAX_LEN + 1];
    job_spec_t       spec;
    uint32_t         interval_sec;
    uint32_t         run_count;
    struct timespec  next_due;
    bool             active;
    struct cron_tmpl *next;
} cron_tmpl_t;

static pthread_mutex_t g_cron_mtx = PTHREAD_MUTEX_INITIALIZER;
static cron_tmpl_t    *g_tmpls = NULL;
static uint32_t        g_next_tmpl_id = 1;

static void free_all_locked(void)
{
    cron_tmpl_t *t = g_tmpls;
    while (t) {
        cron_tmpl_t *next = t->next;
        free(t);
        t = next;
    }
    g_tmpls = NULL;
}

int cron_init(void)
{
    pthread_mutex_lock(&g_cron_mtx);
    free_all_locked();
    g_next_tmpl_id = 1;
    pthread_mutex_unlock(&g_cron_mtx);
    return 0;
}

void cron_shutdown(void)
{
    pthread_mutex_lock(&g_cron_mtx);
    free_all_locked();
    pthread_mutex_unlock(&g_cron_mtx);
}

static void spawn_cron_job(uint32_t tmpl_id, uint32_t run_num,
                           const job_spec_t *spec, const char *user)
{
    job_spec_t jspec = *spec;
    jspec.cron_every_sec = 0;

    uint32_t jid = 0;
    job_state_t st = JOB_QUEUED;
    char err[REASON_MAX_LEN] = "";
    if (job_table_submit(&jspec, user, &jid, &st, err, sizeof err) != ERR_NONE) {
        log_line("SCHEDULER", "Cron %u failed to inject run #%u: %s",
                 (unsigned)tmpl_id, (unsigned)run_num, err);
        return;
    }

    job_table_lock();
    job_t *j = job_table_find(jid);
    if (j) {
        j->cron_template_id = tmpl_id;
        j->cron_run_number  = run_num;
    }
    job_table_unlock();

    log_line("SCHEDULER", "Cron %u injected Job %u (run #%u)",
             (unsigned)tmpl_id, (unsigned)jid, (unsigned)run_num);
    sched_notify(user, "Cron %u injected Job %u (run #%u)",
                 (unsigned)tmpl_id, (unsigned)jid, (unsigned)run_num);
}

proto_err_t cron_add_template(const job_spec_t *spec, const char *user,
                              uint32_t *template_id_out, char *err, size_t err_len)
{
    if (template_id_out) *template_id_out = 0;
    if (err && err_len) err[0] = '\0';

    if (!spec || !user || !user[0] || spec->cron_every_sec == 0) {
        if (err && err_len) snprintf(err, err_len, "invalid cron template arguments");
        return ERR_BAD_REQUEST;
    }
    if (spec->depends_count > 0) {
        if (err && err_len) snprintf(err, err_len, "cannot combine -every with -depends-on");
        return ERR_BAD_REQUEST;
    }

    cron_tmpl_t *t = calloc(1, sizeof *t);
    if (!t) {
        if (err && err_len) snprintf(err, err_len, "out of memory");
        return ERR_BAD_REQUEST;
    }

    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);

    pthread_mutex_lock(&g_cron_mtx);
    t->id           = g_next_tmpl_id++;
    snprintf(t->user, sizeof t->user, "%s", user);
    t->spec         = *spec;
    t->spec.cron_every_sec = 0;
    t->interval_sec = spec->cron_every_sec;
    t->run_count    = 1;
    t->next_due     = now;
    t->next_due.tv_sec += t->interval_sec;
    t->active       = true;
    t->next         = g_tmpls;
    g_tmpls         = t;

    uint32_t tid    = t->id;
    job_spec_t jspec = t->spec;
    pthread_mutex_unlock(&g_cron_mtx);

    if (template_id_out)
        *template_id_out = tid;

    spawn_cron_job(tid, 1, &jspec, user);
    return ERR_NONE;
}

proto_err_t cron_cancel_template(uint32_t template_id, const char *requested_by,
                                 char *err, size_t err_len)
{
    if (err && err_len) err[0] = '\0';

    pthread_mutex_lock(&g_cron_mtx);
    cron_tmpl_t *found = NULL;
    for (cron_tmpl_t *t = g_tmpls; t; t = t->next) {
        if (t->id == template_id) {
            found = t;
            break;
        }
    }
    if (!found) {
        pthread_mutex_unlock(&g_cron_mtx);
        if (err && err_len) snprintf(err, err_len, "unknown cron template %u", (unsigned)template_id);
        return ERR_BAD_REQUEST;
    }
    if (!found->active) {
        pthread_mutex_unlock(&g_cron_mtx);
        if (err && err_len) snprintf(err, err_len, "cron template %u already cancelled", (unsigned)template_id);
        return ERR_BAD_REQUEST;
    }
    if (requested_by && strcmp(found->user, requested_by) != 0) {
        pthread_mutex_unlock(&g_cron_mtx);
        if (err && err_len) snprintf(err, err_len, "not owner of cron template %u", (unsigned)template_id);
        return ERR_NOT_OWNER;
    }
    found->active = false;
    pthread_mutex_unlock(&g_cron_mtx);
    return ERR_NONE;
}

size_t cron_list_templates(char *out, size_t out_len)
{
    if (!out || out_len == 0)
        return 0;

    size_t off = 0;
    int w = snprintf(out, out_len, "%-4s %-8s %-6s %-12s %s\n",
                     "ID", "EVERY", "RUNS", "USER", "COMMAND");
    bool any = false;
    if (w > 0)
        off = (size_t)w < out_len ? (size_t)w : out_len - 1;

    pthread_mutex_lock(&g_cron_mtx);
    for (cron_tmpl_t *t = g_tmpls; t && off + 1 < out_len; t = t->next) {
        if (!t->active)
            continue;
        char every[16];
        snprintf(every, sizeof every, "%us", (unsigned)t->interval_sec);
        w = snprintf(out + off, out_len - off, "%-4u %-8s %-6u %-12s %s\n",
                     (unsigned)t->id, every, (unsigned)t->run_count, t->user,
                     t->spec.binary_path);
        any = true;
        if (w > 0) {
            size_t add = (size_t)w;
            off += (add < out_len - off) ? add : (out_len - off - 1);
        }
    }
    pthread_mutex_unlock(&g_cron_mtx);

    if (!any && off + 1 < out_len) {
        w = snprintf(out + off, out_len - off, "(no active cron templates)\n");
        if (w > 0)
            off += (size_t)w < out_len - off ? (size_t)w : out_len - off - 1;
    }
    return off;
}

typedef struct {
    uint32_t   id;
    uint32_t   run_num;
    job_spec_t spec;
    char       user[USERNAME_MAX_LEN + 1];
} due_cron_t;

void cron_tick(void)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);

    due_cron_t due[64];
    size_t due_n = 0;

    pthread_mutex_lock(&g_cron_mtx);
    for (cron_tmpl_t *t = g_tmpls; t && due_n < 64; t = t->next) {
        if (!t->active)
            continue;
        if (now.tv_sec > t->next_due.tv_sec ||
            (now.tv_sec == t->next_due.tv_sec && now.tv_nsec >= t->next_due.tv_nsec)) {
            t->run_count++;
            t->next_due.tv_sec += t->interval_sec;
            due[due_n].id      = t->id;
            due[due_n].run_num = t->run_count;
            due[due_n].spec    = t->spec;
            snprintf(due[due_n].user, sizeof due[due_n].user, "%s", t->user);
            due_n++;
        }
    }
    pthread_mutex_unlock(&g_cron_mtx);

    for (size_t i = 0; i < due_n; i++)
        spawn_cron_job(due[i].id, due[i].run_num, &due[i].spec, due[i].user);
}
