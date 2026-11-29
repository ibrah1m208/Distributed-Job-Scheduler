/*
 * dependencies.c - -depends-on / -group handling (Section 8).  (Member 3)
 *
 * Step 7: parse "1,2,g3" with submit-time group expansion, WAITING -> QUEUED
 *         when all dependencies complete, and cycle-safe cascading cancel.
 */
#include "scheduler/dependencies.h"

#include <ctype.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "scheduler/job_queue.h"
#include "scheduler/sched_hooks.h"

static void set_err(char *err, size_t len, const char *msg)
{
    if (err && len > 0)
        snprintf(err, len, "%s", msg ? msg : "");
}

static bool id_in_array(const uint32_t *arr, size_t n, uint32_t id)
{
    for (size_t i = 0; i < n; i++)
        if (arr[i] == id)
            return true;
    return false;
}

static int parse_u32_strict(const char *s, uint32_t *out)
{
    if (!s || !*s || !isdigit((unsigned char)*s))
        return -1;
    errno = 0;
    char *end = NULL;
    unsigned long v = strtoul(s, &end, 10);
    if (errno || end == s || *end != '\0' || v == 0 || v > UINT32_MAX)
        return -1;
    *out = (uint32_t)v;
    return 0;
}

typedef struct {
    uint32_t  group_id;
    uint32_t *out_ids;
    size_t    max;
    uint32_t *out_count;
    size_t    matched;
    bool      overflow;
} group_collect_ctx_t;

static void collect_group_cb(job_t *j, void *arg)
{
    group_collect_ctx_t *ctx = (group_collect_ctx_t *)arg;
    if (j->spec.group_id != ctx->group_id)
        return;
    ctx->matched++;
    if (id_in_array(ctx->out_ids, *ctx->out_count, j->id))
        return;
    if (*ctx->out_count >= ctx->max) {
        ctx->overflow = true;
        return;
    }
    ctx->out_ids[(*ctx->out_count)++] = j->id;
}

proto_err_t dependencies_parse(const char *dep_str, uint32_t *out_ids, size_t max,
                               uint32_t *out_count, char *err, size_t err_len)
{
    if (out_count) *out_count = 0;
    set_err(err, err_len, "");

    if (!dep_str || dep_str[0] == '\0')
        return ERR_NONE;
    if (!out_ids || !out_count) {
        set_err(err, err_len, "invalid dependency buffer");
        return ERR_BAD_REQUEST;
    }

    char copy[512];
    if (strlen(dep_str) >= sizeof copy) {
        set_err(err, err_len, "dependency list too long");
        return ERR_BAD_REQUEST;
    }
    snprintf(copy, sizeof copy, "%s", dep_str);

    char *p = copy;
    while (p) {
        char *comma = strchr(p, ',');
        if (comma)
            *comma = '\0';

        while (*p == ' ' || *p == '\t') p++;
        size_t tlen = strlen(p);
        while (tlen > 0 && (p[tlen - 1] == ' ' || p[tlen - 1] == '\t'))
            p[--tlen] = '\0';

        if (tlen == 0) {
            set_err(err, err_len, "empty dependency token");
            return ERR_BAD_REQUEST;
        }

        if (p[0] == 'g' || p[0] == 'G') {
            uint32_t gid = 0;
            if (parse_u32_strict(p + 1, &gid) < 0) {
                set_err(err, err_len, "invalid group id in -depends-on");
                return ERR_BAD_REQUEST;
            }
            group_collect_ctx_t ctx = {
                .group_id  = gid,
                .out_ids   = out_ids,
                .max       = max,
                .out_count = out_count,
                .matched   = 0,
                .overflow  = false
            };
            job_table_foreach(collect_group_cb, &ctx);
            if (ctx.matched == 0) {
                char msg[REASON_MAX_LEN];
                snprintf(msg, sizeof msg, "unknown or empty group g%u", (unsigned)gid);
                set_err(err, err_len, msg);
                return ERR_BAD_REQUEST;
            }
            if (ctx.overflow) {
                set_err(err, err_len, "too many dependencies");
                return ERR_BAD_REQUEST;
            }
        } else {
            uint32_t jid = 0;
            if (parse_u32_strict(p, &jid) < 0) {
                set_err(err, err_len, "invalid job id in -depends-on");
                return ERR_BAD_REQUEST;
            }
            if (!job_table_find(jid)) {
                char msg[REASON_MAX_LEN];
                snprintf(msg, sizeof msg, "unknown dependency job %u", (unsigned)jid);
                set_err(err, err_len, msg);
                return ERR_BAD_REQUEST;
            }
            if (!id_in_array(out_ids, *out_count, jid)) {
                if (*out_count >= max) {
                    set_err(err, err_len, "too many dependencies");
                    return ERR_BAD_REQUEST;
                }
                out_ids[(*out_count)++] = jid;
            }
        }

        p = comma ? comma + 1 : NULL;
    }

    return ERR_NONE;
}

job_state_t dependencies_initial_state(job_t *job)
{
    if (!job || job->spec.depends_count == 0) {
        if (job) job->remaining_deps = 0;
        return JOB_QUEUED;
    }

    uint32_t pending = 0;
    bool any_failed = false;

    for (uint32_t i = 0; i < job->spec.depends_count; i++) {
        job_t *dep = job_table_find(job->spec.depends_on_ids[i]);
        if (!dep) {
            any_failed = true;
            pending++;
            continue;
        }
        if (dep->state == JOB_COMPLETED)
            continue;
        if (dep->state == JOB_FAILED || dep->state == JOB_FAILED_PERMANENT ||
            dep->state == JOB_CANCELLED) {
            any_failed = true;
        }
        pending++;
    }

    job->remaining_deps = pending;
    if (any_failed)
        return JOB_CANCELLED;
    return pending > 0 ? JOB_WAITING : JOB_QUEUED;
}

static bool job_depends_on(const job_t *j, uint32_t target_id)
{
    for (uint32_t i = 0; i < j->spec.depends_count; i++)
        if (j->spec.depends_on_ids[i] == target_id)
            return true;
    return false;
}

typedef struct {
    uint32_t  target_id;
    job_t   **list;
    size_t    count;
    size_t    cap;
} dep_match_ctx_t;

static void collect_waiting_dep_cb(job_t *j, void *arg)
{
    dep_match_ctx_t *ctx = (dep_match_ctx_t *)arg;
    if (j->state == JOB_WAITING && job_depends_on(j, ctx->target_id)) {
        if (ctx->count < ctx->cap)
            ctx->list[ctx->count++] = j;
    }
}

/* Cycle-safe cascade tracking (protected by job_table_lock). */
#define CASCADE_VIS_MAX 1024
static uint32_t g_vis[CASCADE_VIS_MAX];
static size_t   g_vis_n = 0;
static int      g_cascade_depth = 0;

void dependencies_on_job_terminal(uint32_t job_id, job_state_t final_state)
{
    job_t *matches[1024];
    dep_match_ctx_t ctx = {
        .target_id = job_id,
        .list      = matches,
        .count     = 0,
        .cap       = sizeof matches / sizeof matches[0]
    };

    if (final_state == JOB_COMPLETED) {
        job_table_foreach(collect_waiting_dep_cb, &ctx);
        for (size_t i = 0; i < ctx.count; i++) {
            job_t *w = matches[i];
            if (w->remaining_deps > 0)
                w->remaining_deps--;
            if (w->remaining_deps == 0) {
                job_set_state(w, JOB_QUEUED, "dependency satisfied");
                job_queue_push_force(w);
                sched_notify(w->user,
                             "Job %u moved from WAITING to QUEUED (dependency satisfied).",
                             (unsigned)w->id);
            }
        }
        return;
    }

    if (final_state != JOB_FAILED && final_state != JOB_FAILED_PERMANENT &&
        final_state != JOB_CANCELLED) {
        return;
    }

    if (g_cascade_depth == 0)
        g_vis_n = 0;
    if (id_in_array(g_vis, g_vis_n, job_id))
        return;
    if (g_vis_n < CASCADE_VIS_MAX)
        g_vis[g_vis_n++] = job_id;

    g_cascade_depth++;
    job_table_foreach(collect_waiting_dep_cb, &ctx);
    for (size_t i = 0; i < ctx.count; i++) {
        job_t *w = matches[i];
        if (w->state == JOB_WAITING) {
            char reason[REASON_MAX_LEN];
            snprintf(reason, sizeof reason, "dependency Job %u %s",
                     (unsigned)job_id, job_state_str(final_state));
            job_set_state(w, JOB_CANCELLED, reason);
        }
    }
    g_cascade_depth--;
}
