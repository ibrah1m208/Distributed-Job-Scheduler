/*
 * client_handler.h — One thread per logged-in client (Sections 3, 4A) + the
 * notify_event hook for Member 3 (sched_hooks.h).
 * Owner: Member 2.
 *
 * server.c's handshake_thread calls client_handler_run() after a valid
 * MSG_HELLO_CLIENT; that thread then IS the client's connection thread.
 *
 * Requests (client -> scheduler)       Reply
 *   MSG_NODES_REQ   (empty)            MSG_TEXT_RESP  worker_table_format_nodes()
 *   MSG_SUBMIT      msg_submit_t       MSG_SUBMIT_RESP {status, job_id}
 *   MSG_STATUS_REQ  msg_job_ref_t      MSG_TEXT_RESP  or MSG_ERROR (no such job)
 *   MSG_CANCEL_REQ  msg_job_ref_t      MSG_TEXT_RESP  or MSG_ERROR
 *   MSG_LOGS_REQ    msg_logs_req_t     logs: MSG_TEXT_RESP (output + "-- End of logs --")
 *                                      logs -f: MSG_LOG_CHUNKs, MSG_LOG_FOLLOW_END at the end
 *   MSG_LOGS_DETACH (empty)            Section 6: stop following (Ctrl+C on the client)
 *   MSG_MIGRATE_REQ msg_job_ref_t      MSG_TEXT_RESP  or MSG_ERROR      (Section 14)
 *   MSG_CRONS_REQ   (empty)            MSG_TEXT_RESP  template table    (Section 12)
 *   MSG_CANCEL_CRON_REQ msg_job_ref_t  MSG_TEXT_RESP  or MSG_ERROR      (Section 12)
 * Pushed at any time (scheduler -> client):
 *   MSG_EVENT "[Event] ..."            via the notify_event hook
 *   MSG_LOG_CHUNK                      Section 6
 *
 * Section 4A: `status` and `nodes` are answered straight from this thread
 * (short job_table / worker_table locks), never waiting for a scheduling pass.
 *
 * Hook for Member 3 (fill into sched_hooks_t in main.c):
 *     .notify_event = client_handler_notify_event,
 * It may be called WITH job_table_lock held, so it only touches the client
 * registry and sockets, never job_table_*.
 *
 * LOCKING
 *   Global order:  job_table -> job_queue -> worker table -> client registry -> per-client send lock
 *   - The registry lock is only held to find / add / remove a slot (no I/O).
 *   - Every send to a client (replies AND events) goes through that client's
 *     send lock, because the client's own thread and notify_event (any thread)
 *     can write to the same socket at the same time.
 */
#ifndef SCHEDULER_CLIENT_HANDLER_H
#define SCHEDULER_CLIENT_HANDLER_H

#include <stddef.h>
#include <stdint.h>

#include "common/proto.h"

#define MAX_CLIENTS        128
#define CLIENT_RX_MAX      1024    /* largest request: msg_submit_t (800 B) */
#define CLIENT_TEXT_MAX    8192    /* largest text reply (nodes table, status) */

/* Call once in main() before server_run(). Returns 0 / -1. */
int  client_handler_init(void);

/* Send MSG_LOGIN_ACK, register the client, serve its requests until it
 * disconnects. Takes ownership of fd (closes it before returning).
 * username is already validated and NUL-terminated by server.c. */
void client_handler_run(int fd, const char *ip, const char *username);

/* hooks.notify_event: send "[Event] <text>" to EVERY connection logged in as
 * `user` (the PDF allows two people with the same name: both get it).
 * No-op if that user isn't connected. */
void client_handler_notify_event(const char *user, const char *text);

/* Section 6: send raw job output to every client following job_id with
 * `logs <id> -f`. Called by log_buffer.c. */
void client_handler_send_log_chunk(uint32_t job_id, const void *data, uint32_t len);

/* hooks.job_terminal: job_id reached a terminal state; send MSG_LOG_FOLLOW_END to every
 * client following it (the client prints "-- Job <id> finished --"). */
void client_handler_finish_follow(uint32_t job_id);

#endif /* SCHEDULER_CLIENT_HANDLER_H */
