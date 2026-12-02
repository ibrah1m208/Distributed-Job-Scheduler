#define _GNU_SOURCE
#include "worker/telemetry.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#ifdef __APPLE__
#include <libproc.h>
#include <mach/mach_time.h>
#endif

#ifdef __APPLE__
int telemetry_sample(pid_t pid, job_telemetry_t *t)
{
    struct proc_taskinfo ti;
    int n = proc_pidinfo(pid, PROC_PIDTASKINFO, 0, &ti, sizeof ti);
    if (n != (int)sizeof ti) return -1;

    /* pti_total_* are in mach time units (== ns on Intel, not on Apple Silicon). */
    static mach_timebase_info_data_t tb;
    if (tb.denom == 0) mach_timebase_info(&tb);
    uint64_t ns = (ti.pti_total_user + ti.pti_total_system) * tb.numer / tb.denom;

    t->rss_kb      = ti.pti_resident_size / 1024;
    t->vm_kb       = ti.pti_virtual_size / 1024;
    t->page_faults = (uint64_t)ti.pti_faults;
    t->cpu_ms      = ns / 1000000;
    return 0;
}
#else
int telemetry_sample(pid_t pid, job_telemetry_t *t)
{
    char path[64], buf[2048];
    FILE *f;
    size_t n;

    snprintf(path, sizeof path, "/proc/%d/stat", (int)pid);
    if (!(f = fopen(path, "r"))) return -1;
    n = fread(buf, 1, sizeof buf - 1, f);
    fclose(f);
    buf[n] = '\0';

    /* The command name is in parentheses and may contain spaces: parse after the LAST ')'.
     * Fields after it: 3 state, 4-8 ppid..tpgid, 9 flags, 10 minflt, 11 cminflt,
     * 12 majflt, 13 cmajflt, 14 utime, 15 stime. */
    char *rp = strrchr(buf, ')');
    if (!rp) return -1;
    char state;
    unsigned long minflt, majflt, utime, stime;
    if (sscanf(rp + 2, "%c %*d %*d %*d %*d %*d %*u %lu %*u %lu %*u %lu %lu",
               &state, &minflt, &majflt, &utime, &stime) != 5)
        return -1;

    long hz = sysconf(_SC_CLK_TCK);
    t->cpu_ms      = (uint64_t)(utime + stime) * 1000u / (uint64_t)(hz > 0 ? hz : 100);
    t->page_faults = (uint64_t)minflt + majflt;

    snprintf(path, sizeof path, "/proc/%d/statm", (int)pid);   /* "size resident shared ..." in pages */
    if (!(f = fopen(path, "r"))) return -1;
    unsigned long vm_pages = 0, res_pages = 0;
    int ok = fscanf(f, "%lu %lu", &vm_pages, &res_pages);
    fclose(f);
    if (ok != 2) return -1;
    uint64_t page_kb = (uint64_t)sysconf(_SC_PAGESIZE) / 1024u;
    t->rss_kb = (uint64_t)res_pages * page_kb;
    t->vm_kb  = (uint64_t)vm_pages * page_kb;
    return 0;
}
#endif

int telemetry_update(pid_t pid, job_telemetry_t *t)
{
    job_telemetry_t s;
    memset(&s, 0, sizeof s);
    if (telemetry_sample(pid, &s) < 0) return -1;
    t->rss_kb = s.rss_kb;
    t->page_faults = s.page_faults;
    t->cpu_ms = s.cpu_ms;
    t->vm_kb = s.vm_kb;
    if (s.rss_kb > t->peak_rss_kb) t->peak_rss_kb = s.rss_kb;
    return 0;
}

uint32_t telemetry_cpu_load_pct(uint32_t cores)
{
    double la[1];
    if (cores == 0 || getloadavg(la, 1) != 1) return 0;
    double pct = la[0] / (double)cores * 100.0;
    if (pct < 0) pct = 0;
    if (pct > 100) pct = 100;
    return (uint32_t)(pct + 0.5);
}
