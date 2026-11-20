#ifndef WORKER_LIMITS_H
#define WORKER_LIMITS_H
/* Section 5A: working dir, privilege drop, rlimits. */
#include <stddef.h>

#define JOB_NPROC_LIMIT 64          /* RLIMIT_NPROC (shared by all jobs: same user) */

/* Once at startup, BEFORE any threads: looks up `nobody`, warns if not root.
 * (getpwnam is not safe to call in a forked child of a threaded process.) */
int  limits_init(void);
int  limits_is_root(void);

void limits_workdir_path(int job_id, char *out, size_t cap);      /* /tmp/osn_job_<id> */
/* Parent side, before fork: mkdir the job dir (+ checkpoint/ subdir). */
int  limits_prepare_workdir(int job_id, char *dir_out, size_t cap);
/* Parent side, before fork, after files were copied in: chown tree to nobody (no-op if !root). */
int  limits_chown_tree(const char *dir);

/* CHILD side, between fork() and execvp(): mkdir/chdir, drop privileges
 * (setgroups, setgid, setuid), then RLIMIT_CPU / RLIMIT_AS / RLIMIT_NPROC.
 * Returns 0 on success, -1 on failure (child must NOT exec the job). */
int  apply_job_limits(int job_id, int ram_mb, int time_sec);

#endif
