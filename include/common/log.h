/*
 * log.h — Centralised, thread-safe logging (Section 7).
 *
 * Format:  [HH:MM:SS] [TAG] message
 * e.g.     [14:02:11] [SCHEDULER] Job 7 SUBMITTED by lordz
 *
 * Safe from any thread; lines never interleave. Flushes stdout per line.
 * Messages truncated at 1023 bytes, tags at 31.
 */
#ifndef COMMON_LOG_H
#define COMMON_LOG_H

#include <stdarg.h>

/* Set the process-wide default tag (initially "LOG"). String is copied. */
void log_set_default_tag(const char *tag);

/* Log one line. tag == NULL -> default tag. Newline is added for you. */
void log_line(const char *tag, const char *fmt, ...)
    __attribute__((format(printf, 2, 3)));

/* va_list variant for wrappers. ap is consumed; caller still calls va_end. */
void log_vline(const char *tag, const char *fmt, va_list ap)
    __attribute__((format(printf, 2, 0)));

#endif /* COMMON_LOG_H */