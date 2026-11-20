#define _GNU_SOURCE
#include "worker/limits.h"

#include <errno.h>
#include <grp.h>
#include <pwd.h>
#include <stdio.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>

#include "common/util.h"
#include "worker/register.h"

static int   g_is_root;
static int   g_have_nobody;
static uid_t g_uid;
static gid_t g_gid;

int limits_init(void)
{
    g_is_root = (geteuid() == 0);
    if (!g_is_root) {
        wlog("WARNING: not running as root - jobs will run WITHOUT privilege dropping "
             "(chown and setuid/setgid are skipped). Use sudo for the real thing.");
        return 0;
    }
    struct passwd *pw = getpwnam("nobody");
    if (!pw) {
        wlog("ERROR: user 'nobody' not found; jobs cannot be started safely");
        return -1;
    }
    g_uid = pw->pw_uid;
    g_gid = pw->pw_gid;
    g_have_nobody = 1;
    return 0;
}

int limits_is_root(void) { return g_is_root; }

void limits_workdir_path(int job_id, char *out, size_t cap)
{
    snprintf(out, cap, "/tmp/osn_job_%d", job_id);
}

int limits_prepare_workdir(int job_id, char *dir_out, size_t cap)
{
    limits_workdir_path(job_id, dir_out, cap);
    util_rm_rf(dir_out);                       /* stale leftovers from a crashed run */
    if (mkdir(dir_out, 0755) < 0) return -1;
    return 0;
}

int limits_chown_tree(const char *dir)
{
    if (!g_is_root) return 0;
    if (!g_have_nobody) return -1;
    return util_chown_tree(dir, g_uid, g_gid);
}

/* Runs in the forked child: keep to simple syscalls (no malloc, no getpwnam). */
int apply_job_limits(int job_id, int ram_mb, int time_sec)
{
    char dir[256];
    limits_workdir_path(job_id, dir, sizeof dir);
    if (mkdir(dir, 0755) < 0 && errno != EEXIST) return -1;
    if (chdir(dir) < 0) return -1;

    /* 2. Drop privileges: groups, then gid, then uid. Never run the job if this fails. */
    if (g_is_root) {
        if (!g_have_nobody) return -1;
        if (setgroups(0, NULL) < 0) return -1;
        if (setgid(g_gid) < 0) return -1;
        if (setuid(g_uid) < 0) return -1;
        if (setuid(0) == 0) return -1;         /* must NOT be able to get root back */
    }

    struct rlimit r;
    /* 3. CPU time. Soft = limit (SIGXCPU), hard = limit+1 (SIGKILL) */
    r.rlim_cur = (rlim_t)time_sec;
    r.rlim_max = (rlim_t)time_sec + 1;
    if (setrlimit(RLIMIT_CPU, &r) < 0) return -1;

    /* 4. Address space (Linux). macOS ignores it; the monitor enforces RSS there. */
    r.rlim_cur = r.rlim_max = (rlim_t)ram_mb * 1024 * 1024;
    if (setrlimit(RLIMIT_AS, &r) < 0) {
#ifndef __APPLE__
        return -1;
#endif
    }

    /* 5. Fork-bomb guard (per-user, so shared by all jobs on this worker). */
    r.rlim_cur = r.rlim_max = JOB_NPROC_LIMIT;
    if (setrlimit(RLIMIT_NPROC, &r) < 0) return -1;
    return 0;
}
