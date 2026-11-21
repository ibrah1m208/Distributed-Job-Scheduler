/*
 * commands.c — see commands.h
 */
#include "client/commands.h"
#include "common/net.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define MAX_ARGS 32

/* ================================================================== */
/* Helpers                                                             */
/* ================================================================== */

/* Split line into whitespace-separated words, in place.
 * Returns argc (0..max), or -1 if there are more than max words. */
static int split_args(char *line, char **argv, int max)
{
    /* TODO:
     *  1. Walk with strtok_r(line, " \t", &save) (or a manual loop).
     *  2. Store each token in argv[argc++]; if argc would exceed max -> return -1.
     *  3. Return argc.
     *  (No quoting support needed: binary paths with spaces are out of scope.)
     */
    (void)line; (void)argv; (void)max;
    return 0;
}

/* Strict positive integer: digits only, 1..max. Returns 0 and fills *out, or -1.
 * (strtol + endptr, like parse_port — "4abc", "-2", "" are rejected.) */
static int parse_uint(const char *s, uint32_t max, uint32_t *out)
{
    /* TODO:
     *  1. Reject if !isdigit((unsigned char)s[0])   (strtol would accept "+4", " 4").
     *  2. errno = 0; v = strtoul(s, &end, 10);
     *  3. Reject errno, *end != '\0', v == 0, v > max.
     *  4. *out = (uint32_t)v; return 0;
     */
    (void)s; (void)max; (void)out;
    return -1;
}

/* Parse "<job_id>" for status / logs / cancel. Prints usage on error. */
static int parse_job_id(int argc, char **argv, const char *usage, uint32_t *id)
{
    /* TODO:
     *  1. argc must be >= 2 (argv[0] is the command), else print usage, return -1.
     *  2. parse_uint(argv[1], UINT32_MAX, id) else print "Invalid job ID", return -1.
     */
    (void)argc; (void)argv; (void)usage; (void)id;
    return -1;
}

/* ================================================================== */
/* Commands                                                            */
/* ================================================================== */

static cmd_result_t cmd_nodes(int fd, int argc, char **argv)
{
    /* TODO:
     *  1. argc != 1 -> print "Usage: nodes", return CMD_LOCAL.
     *  2. net_send_msg(fd, MSG_NODES_REQ, NULL, 0) < 0 -> CMD_CONN_ERR.
     *  3. return CMD_SENT.   (Scheduler replies with MSG_TEXT_RESP: the table.)
     */
    (void)fd; (void)argc; (void)argv;
    return CMD_LOCAL;
}

static cmd_result_t cmd_submit(int fd, int argc, char **argv)
{
    /* TODO:
     *  usage: "submit <binary> -cores <n> -ram <MB> -time <sec> -prio <1-3> [-gpu <n>]"
     *
     *  1. argc < 2 -> usage, CMD_LOCAL.
     *
     *  2. Binary (PDF Section 3 + Intro "Binary transfer"):
     *     - Contains a '/'  -> it's a path. The SCHEDULER reads the file, and its
     *       working directory differs from ours, so send an ABSOLUTE path:
     *         realpath(argv[1], abs)  (fails -> "No such file: ...", CMD_LOCAL)
     *         access(abs, R_OK) != 0  -> "Cannot read ...", CMD_LOCAL
     *     - No '/' (e.g. "ls") -> bare command name, send as-is; the worker
     *       runs it from PATH and nothing is transferred.
     *     - Result must fit in msg_submit_t.binary (PATH_MAX_LEN incl. '\0').
     *
     *  3. Flags, i = 2 .. argc-1, each needs a value (i + 1 < argc):
     *       -cores <n>   required, parse_uint(.., UINT32_MAX, ..)
     *       -ram <MB>    required
     *       -time <sec>  required
     *       -prio <1-3>  required, parse_uint(.., 3, ..)
     *       -gpu <n>     optional, default 0 (0 IS allowed here: parse 0..max
     *                    separately, parse_uint rejects 0)
     *       TODO (M3): -depends-on, -group, -preemptible, -every
     *       unknown flag / missing value / bad number -> say which one, CMD_LOCAL.
     *     Track "seen" for each required flag; any missing -> name it, CMD_LOCAL.
     *     Don't check whether any worker can fit the job — that's the
     *     scheduler's decision (Section 4B: it stays QUEUED).
     *
     *  4. Build the payload in NETWORK byte order:
     *       msg_submit_t m; memset(&m, 0, sizeof m);
     *       snprintf(m.binary, sizeof m.binary, "%s", path);
     *       m.cores = htonl(cores); m.ram_mb = htonl(ram); m.time_sec = htonl(time);
     *       m.prio  = htonl(prio);  m.gpus   = htonl(gpus);
     *
     *  5. net_send_msg(fd, MSG_SUBMIT, &m, sizeof m) < 0 -> CMD_CONN_ERR.
     *  6. return CMD_SENT.   (Reply: MSG_SUBMIT_RESP, printed by commands_print_reply.)
     */
    (void)fd; (void)argc; (void)argv;
    return CMD_LOCAL;
}

static cmd_result_t cmd_status(int fd, int argc, char **argv)
{
    /* TODO:
     *  1. parse_job_id(argc, argv, "Usage: status <job_id>", &id) < 0 -> CMD_LOCAL.
     *     (extra args after the id -> usage too)
     *  2. msg_job_ref_t r = { htonl(id) };
     *  3. send MSG_STATUS_REQ -> CMD_SENT / CMD_CONN_ERR.
     *     (Reply: MSG_TEXT_RESP "[Job 1] Status: QUEUED ..." or MSG_ERROR NO_SUCH_JOB.)
     */
    (void)fd; (void)argc; (void)argv;
    return CMD_LOCAL;
}

static cmd_result_t cmd_logs(int fd, int argc, char **argv)
{
    /* TODO:
     *  1. parse_job_id(argc, argv, "Usage: logs <job_id> [-f]", &id) < 0 -> CMD_LOCAL.
     *  2. follow = (argc == 3 && strcmp(argv[2], "-f") == 0);
     *     argc == 3 but not "-f", or argc > 3 -> usage, CMD_LOCAL.
     *  3. msg_logs_req_t r = { .job_id = htonl(id), .follow = follow };
     *  4. send MSG_LOGS_REQ; error -> CMD_CONN_ERR.
     *  5. return follow ? CMD_FOLLOW : CMD_SENT.
     *     (Output arrives as MSG_LOG_CHUNK; follow mode + Ctrl+C detach = follow.c.)
     */
    (void)fd; (void)argc; (void)argv;
    return CMD_LOCAL;
}

static cmd_result_t cmd_cancel(int fd, int argc, char **argv)
{
    /* TODO: same shape as cmd_status, with MSG_CANCEL_REQ and
     *       "Usage: cancel <job_id>". */
    (void)fd; (void)argc; (void)argv;
    return CMD_LOCAL;
}

static void print_help(void)
{
    /* TODO: one line per command, same text as the usages above. Optional,
     *       but cheap and handy during the demo. */
}

/* ================================================================== */
/* Public API                                                          */
/* ================================================================== */

cmd_result_t commands_handle(int fd, const char *line)
{
    /* TODO:
     *  1. Copy line into a local buffer (split_args modifies it in place).
     *  2. argc = split_args(copy, argv, MAX_ARGS);
     *       argc < 0  -> "Too many arguments", CMD_LOCAL
     *       argc == 0 -> CMD_LOCAL (only spaces)
     *  3. Dispatch on argv[0]:
     *       "nodes"  -> cmd_nodes      "submit" -> cmd_submit
     *       "status" -> cmd_status     "logs"   -> cmd_logs
     *       "cancel" -> cmd_cancel     "help"   -> print_help(), CMD_LOCAL
     *       "exit" / "quit" -> CMD_QUIT
     *       TODO (M3/M4): "migrate", "crons", "cancel-cron"
     *       anything else -> "Unknown command: <x> (type 'help')", CMD_LOCAL
     */
    (void)fd; (void)line;
    (void)split_args; (void)parse_uint; (void)parse_job_id; (void)print_help;
    (void)cmd_nodes; (void)cmd_submit; (void)cmd_status; (void)cmd_logs; (void)cmd_cancel;
    return CMD_LOCAL;
}

int commands_print_reply(const msg_header_t *h, char *buf)
{
    /* TODO: switch (h->type):
     *
     *  MSG_SUBMIT_RESP (check h->len == sizeof(msg_submit_resp_t)):
     *     status = (int32_t)ntohl(r->status); id = ntohl(r->job_id);
     *     status == ERR_NONE       -> "[Client] Job submitted.\n"
     *                                 "[Client] Job ID assigned: %u\n"   (PDF wording)
     *     status == ERR_QUEUE_FULL -> "[Client] Job rejected: queue is full."
     *                                 (Section 4A: "the client tells the user the queue is full")
     *     else                     -> "[Client] Job rejected (error %d)."
     *     return 1;
     *
     *  MSG_TEXT_RESP:   buf[h->len] = '\0'; print it, adding '\n' only if missing.
     *                   return 1;   (nodes table, status lines, cancel result, ...)
     *
     *  MSG_ERROR (check size): force e->msg[REASON_MAX_LEN-1] = '\0';
     *                   print "Error: <msg>"; return 1;
     *
     *  default: return 0;   (MSG_EVENT -> events.c, MSG_LOG_CHUNK -> follow.c)
     *
     *  Moving the MSG_TEXT_RESP / MSG_ERROR printing here means main.c's
     *  handle_server_msg() just becomes:
     *      if (!commands_print_reply(h, buf) && !events_handle(h, buf)) { ignore }
     */
    (void)h; (void)buf;
    return 0;
}
