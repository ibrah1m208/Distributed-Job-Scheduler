#ifndef WORKER_HEARTBEAT_H
#define WORKER_HEARTBEAT_H
/* Sections 4C/5D (worker side): heartbeat every 2 s with load + telemetry. */
#define HEARTBEAT_INTERVAL_MS 2000

int heartbeat_start(void);          /* starts the sender thread */
int heartbeat_send_now(void);       /* one heartbeat immediately; 0 / -1 */

#endif
