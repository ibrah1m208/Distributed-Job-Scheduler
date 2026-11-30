/*
 * commands.h — Section 3 (Commands): parse what the user types at "client>"
 * into protocol requests, and print the scheduler's replies.
 *
 *   nodes                     -> MSG_NODES_REQ   (empty)
 *   submit <binary> <flags>   -> MSG_SUBMIT      (msg_submit_t)
 *   status <job_id>           -> MSG_STATUS_REQ  (msg_job_ref_t)
 *   logs <job_id> [-f]        -> MSG_LOGS_REQ    (msg_logs_req_t)
 *   cancel <job_id>           -> MSG_CANCEL_REQ  (msg_job_ref_t)
 *   migrate <job_id>          -> MSG_MIGRATE_REQ (msg_job_ref_t)          Section 14
 *   crons                     -> MSG_CRONS_REQ   (empty)                  Section 12
 *   cancel-cron <template_id> -> MSG_CANCEL_CRON_REQ (msg_job_ref_t)      Section 12
 *   submit also takes -depends-on, -group (8), -preemptible (10), -every (12).
 *
 * Design: commands_handle() only SENDS. Replies come back through main.c's
 * poll() loop and are printed by commands_print_reply(), so [Event] lines
 * are never missed while a command is "waiting".
 */
#ifndef CLIENT_COMMANDS_H
#define CLIENT_COMMANDS_H

#include "common/proto.h"

#define USAGE_NODES   "Usage: nodes"
#define USAGE_SUBMIT  "Usage: submit <binary> -cores <n> -ram <MB> -time <sec> -prio <1-3> [-gpu <n>]\n" \
                      "              [-depends-on <id|g<group>>[,...]] [-group <id>] [-preemptible] [-every <sec>]"
#define USAGE_STATUS  "Usage: status <job_id>"
#define USAGE_LOGS    "Usage: logs <job_id> [-f]"
#define USAGE_CANCEL  "Usage: cancel <job_id>"
#define USAGE_MIGRATE "Usage: migrate <job_id>"
#define USAGE_CRONS   "Usage: crons"
#define USAGE_CANCEL_CRON "Usage: cancel-cron <template_id>"

typedef enum {
    CMD_SENT = 0,       /* request sent; reply will arrive on the socket          */
    CMD_LOCAL,          /* handled locally (usage error, help, ...): nothing sent */
    CMD_FOLLOW,         /* "logs <id> -f" sent: main.c should enter follow mode   */
    CMD_QUIT,           /* "exit" / "quit"                                        */
    CMD_CONN_ERR,       /* send failed: connection is gone, main.c reconnects     */
} cmd_result_t;

/* Parse one line (already stripped of '\n', non-empty) and send the request.
 * Prints its own usage/validation errors. */
cmd_result_t commands_handle(int fd, const char *line);

/* Print a reply from the scheduler (MSG_SUBMIT_RESP, MSG_TEXT_RESP, MSG_ERROR).
 * buf holds h->len payload bytes + room for a '\0'.
 * Returns 1 if the message type was handled here, 0 if not (e.g. MSG_EVENT,
 * MSG_LOG_CHUNK belong to events.c / follow.c). */
int commands_print_reply(const msg_header_t *h, char *buf);

/* Job id of the most recent `logs <id> -f` (valid right after CMD_FOLLOW). */
uint32_t commands_last_follow_job(void);

#endif /* CLIENT_COMMANDS_H */
