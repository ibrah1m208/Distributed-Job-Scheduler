#include "worker/diagnose.h"

#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/wait.h>


static const char *signal_text(int sig)
{
    switch (sig) {
    case SIGSEGV: return "SIGSEGV - Segmentation Fault";
    case SIGFPE:  return "SIGFPE - Floating Point Exception";
    case SIGABRT: return "SIGABRT - Aborted";
    case SIGILL:  return "SIGILL - Illegal Instruction";
    case SIGBUS:  return "SIGBUS - Bus Error";
    case SIGPIPE: return "SIGPIPE - Broken Pipe";
    case SIGKILL: return "SIGKILL - Killed, possibly out of memory";
    case SIGTERM: return "SIGTERM - Terminated";
    case SIGXCPU: return "SIGXCPU - CPU time limit exceeded";
    default:      return strsignal(sig);
    }
}

jobend_t diagnose_status(int st, kill_reason_t reason, uint32_t time_sec, uint32_t ram_mb,
                         char *out, size_t cap, int *exit_code, int *term_signal)
{
    *exit_code = WIFEXITED(st) ? WEXITSTATUS(st) : -1;
    *term_signal = WIFSIGNALED(st) ? WTERMSIG(st) : 0;

    /* The worker itself killed it: report that reason, not a signal number (5E). */
    switch (reason) {
    case KILL_TIMEOUT:
        snprintf(out, cap, "Wall-clock timeout exceeded (%us limit)", time_sec);  return JOBEND_FAILED;
    case KILL_MEMORY:
        snprintf(out, cap, "Memory limit exceeded (%uMB limit)", ram_mb);         return JOBEND_FAILED;
    case KILL_CANCEL:
        snprintf(out, cap, "Cancelled by user");                                  return JOBEND_CANCELLED;
    case KILL_PREEMPT:
        snprintf(out, cap, "Preempted by a higher-priority job");                 return JOBEND_PREEMPTED;
    case KILL_MIGRATE:
        snprintf(out, cap, "Stopped for migration to another worker");            return JOBEND_MIGRATED;
    case KILL_NONE: break;
    }

    if (WIFEXITED(st)) {
        int c = WEXITSTATUS(st);
        if (c == 0)        { snprintf(out, cap, "Exited normally (code 0)");                        return JOBEND_COMPLETED; }
        if (c == 127)      snprintf(out, cap, "Exited with code 127 (command not found)");
        else if (c == 126) snprintf(out, cap, "Exited with code 126 (could not set up job sandbox / not executable)");
        else               snprintf(out, cap, "Exited with code %d", c);
        return JOBEND_FAILED;
    }
    if (WIFSIGNALED(st)) {
        int s = WTERMSIG(st);
        if (s == SIGXCPU)  /* kernel CPU limit == the -time budget: same report as wall-clock */
            snprintf(out, cap, "Wall-clock timeout exceeded (%us limit)", time_sec);
        else
            snprintf(out, cap, "Terminated by signal %d (%s)", s, signal_text(s));
        return JOBEND_FAILED;
    }
    snprintf(out, cap, "Ended with unknown wait status 0x%x", (unsigned)st);
    return JOBEND_FAILED;
}
