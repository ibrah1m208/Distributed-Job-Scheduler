/*
 * log.c — see log.h
 */
#include "common/log.h"

#include <pthread.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

static pthread_mutex_t g_log_lock = PTHREAD_MUTEX_INITIALIZER;
/* Replaced at runtime, e.g. "WORKER 1001" once the worker gets its ID. */
static char g_default_tag[32] = "LOG";

void log_set_default_tag(const char *tag)
{
    if (!tag) return;
    pthread_mutex_lock(&g_log_lock);    /* log_vline may be reading it */
    snprintf(g_default_tag, sizeof g_default_tag, "%s", tag);
    pthread_mutex_unlock(&g_log_lock);
}

void log_vline(const char *tag, const char *fmt, va_list ap)
{
    char timebuf[16];
    char msg[1024];
    struct tm tm_now;
    time_t now = time(NULL);
    
    /* localtime_r: localtime() uses a shared static buffer, not thread-safe. */
    if (localtime_r(&now, &tm_now) == NULL ||
        strftime(timebuf, sizeof timebuf, "%H:%M:%S", &tm_now) == 0) {
        snprintf(timebuf, sizeof timebuf, "??:??:??");
    }

    /* Format outside the lock to keep the critical section short. */
    if (fmt) vsnprintf(msg, sizeof msg, fmt, ap);
    else msg[0] = '\0';

    pthread_mutex_lock(&g_log_lock);
    fprintf(stdout, "[%s] [%s] %s\n", timebuf, tag ? tag : g_default_tag, msg);
    fflush(stdout);
    pthread_mutex_unlock(&g_log_lock);
}

void log_line(const char *tag, const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    log_vline(tag, fmt, ap);
    va_end(ap);
}