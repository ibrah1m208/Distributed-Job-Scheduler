#ifndef WORKER_DRAIN_H
#define WORKER_DRAIN_H
/* Section 9: `drain` on stdin or SIGINT -> DRAINING -> finish jobs -> exit. */

int  drain_init(void);                      /* installs SIGINT handler, starts watcher thread */
void drain_begin(const char *source);       /* idempotent: "stdin" or "SIGINT" */
int  drain_is_active(void);

#endif
