/*
 * heartbeat.h — Worker failure detection (Section 4C, Member 2's part).
 * Owner: Member 2.
 *
 * Workers send MSG_HEARTBEAT every HEARTBEAT_INTERVAL_SEC (2 s); worker_handler
 * records each one in the worker table. This module runs ONE background thread
 * that, every HEARTBEAT_CHECK_MS, asks the worker table which workers changed
 * state because their heartbeats stopped, and reacts:
 *
 *   ALIVE     -> SUSPECTED : log + "[Event] WARNING: Worker N SUSPECTED (missed heartbeat)."
 *   * -> DEAD             : worker_handler_on_dead()  (log, warn owners, job_table_rescue,
 *                           cache_map_drop_worker, kick) + drop the connection
 *   SUSPECTED -> ALIVE    : not here — worker_handler logs it when a heartbeat arrives.
 *
 * Timing (worker_table.c, grace 0.5 s): SUSPECTED after ~2.5 s of silence,
 * DEAD after ~6.5 s (PDF: 1 miss ~2 s -> SUSPECTED, 3 misses ~6 s -> DEAD).
 *
 * Lifecycle (scheduler/main.c):
 *   heartbeat_monitor_start();   after sched_policy_start(), while SIGINT/SIGTERM
 *                                are still blocked (the thread inherits the mask)
 *   ... server_run() ...
 *   heartbeat_monitor_stop();    BEFORE sched_policy_stop(): a DEAD found during
 *                                shutdown still calls into Member 3's job_table
 */
#ifndef SCHEDULER_HEARTBEAT_H
#define SCHEDULER_HEARTBEAT_H

#define HEARTBEAT_CHECK_MS  500    /* how often the monitor looks (well under 2 s) */

/* Start the monitor thread. Returns 0 / -1. Call once. */
int  heartbeat_monitor_start(void);

/* Stop it and wait for the thread to exit (returns within ~HEARTBEAT_CHECK_MS,
 * sooner if woken). Safe to call if start failed or was never called. */
void heartbeat_monitor_stop(void);

/* One check pass (what the thread does every HEARTBEAT_CHECK_MS).
 * Public so a test can drive it without waiting for the thread. */
void heartbeat_tick(void);

#endif /* SCHEDULER_HEARTBEAT_H */
