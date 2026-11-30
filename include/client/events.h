/*
 * events.h — Section 3 (Events): asynchronous "[Event] ..." lines from the scheduler.
 */
#ifndef CLIENT_EVENTS_H
#define CLIENT_EVENTS_H

#include <stddef.h>

/* Print one MSG_EVENT payload (not NUL-terminated) on its own line. */
void events_print(const char *data, size_t len);

#endif /* CLIENT_EVENTS_H */
