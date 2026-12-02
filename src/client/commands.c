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
#include <sys/stat.h>
#include <unistd.h>

#define MAX_ARGS 32

/* migrate (Section 14), crons / cancel-cron (Section 12): defined at the end. */
static cmd_result_t cmd_migrate(
    int fd, int argc, char **argv);

static cmd_result_t cmd_crons(
    int fd, int argc, char **argv);

static cmd_result_t cmd_cancel_cron(
    int fd, int argc, char **argv);

static uint32_t last_follow_job = 0;

uint32_t commands_last_follow_job(void)
{
    return last_follow_job;
}
/* ================================================================== */
/* Helpers                                                             */
/* ================================================================== */

/* Split line into whitespace-separated words, in place.
 * Returns argc (0..max), or -1 if there are more than max words.*/
static int split_args(char *line, char **argv, int max)
{
    int argc = 0;
    char *save = NULL;

    for (char *tok = strtok_r(line, " \t", &save); tok;
         tok = strtok_r(NULL, " \t", &save)) {
        if (argc == max)
            return -1;
        argv[argc++] = tok;
    }
    return argc;
}

/* Digits only, value 0..max. Returns 0 and fills *out, or -1. */
static int parse_uint0(const char *s, uint32_t max, uint32_t *out)
{
    /* strtoul would accept "+4", " 4" and even "-2" (wrapping it). */
    if (!isdigit((unsigned char)s[0]))
        return -1;

    char *end;
    errno = 0;
    unsigned long v = strtoul(s, &end, 10);
    if (errno || *end != '\0' || v > max)
        return -1;

    *out = (uint32_t)v;
    return 0;
}

/* Strict positive integer: digits only, 1..max. Returns 0 and fills *out, or -1.
 * ("4abc", "-2", "", "0" are rejected.) */
static int parse_uint(const char *s, uint32_t max, uint32_t *out)
{
    uint32_t v;
    if (parse_uint0(s, max, &v) < 0 || v == 0)
        return -1;
    *out = v;
    return 0;
}

/* Parse "<job_id>" for status / logs / cancel. Prints usage on error. */
static int parse_job_id(int argc, char **argv, const char *usage, uint32_t *id)
{
    if (argc < 2) {
        printf("%s\n", usage);
        return -1;
    }
    if (parse_uint(argv[1], UINT32_MAX, id) < 0) {
        printf("Invalid job ID: %s\n", argv[1]);
        return -1;
    }
    return 0;
}

/* Send a request; a failed send means the connection is gone. */
static cmd_result_t send_req(int fd, uint16_t type, const void *payload, uint32_t len)
{
    return net_send_msg(fd, type, payload, len) < 0 ? CMD_CONN_ERR : CMD_SENT;
}

/* ================================================================== */
/* Commands                                                            */
/* ================================================================== */

static cmd_result_t cmd_nodes(int fd, int argc, char **argv)
{
    (void)argv;
    if (argc != 1) {
        printf("%s\n", USAGE_NODES);
        return CMD_LOCAL;
    }
    /* Scheduler replies with MSG_TEXT_RESP: the table. */
    return send_req(fd, MSG_NODES_REQ, NULL, 0);
}

static cmd_result_t cmd_submit(int fd, int argc, char **argv)
{
    if (argc < 2) {
        printf("%s\n", USAGE_SUBMIT);
        return CMD_LOCAL;
    }

    /* --- Binary --- */
    /* "submit -cores 2 ..." means the binary was forgotten. */
    if (argv[1][0] == '-') {
        printf("Missing binary.\n%s\n", USAGE_SUBMIT);
        return CMD_LOCAL;
    }

    char path[PATH_MAX_LEN];                     /* what goes into msg_submit_t.binary */
    if (strchr(argv[1], '/')) {
        /* A path: the SCHEDULER reads the file from a different working
         * directory, so send an absolute path. realpath(.., NULL) mallocs a
         * buffer of the right size: no PATH_MAX needed, no overflow possible. */
        char *resolved = realpath(argv[1], NULL);
        if (!resolved && errno == ENOENT) {
            /* Not on THIS machine. The client may run on a different laptop from the
             * scheduler (TEST.md: any member may run a client), and the scheduler is the
             * one that reads the file (Section 13). Send the path as typed; the scheduler
             * resolves it against its own filesystem and logs what it used. */
            if (strlen(argv[1]) >= PATH_MAX_LEN) {
                printf("Binary path too long (max %d chars)\n", PATH_MAX_LEN - 1);
                return CMD_LOCAL;
            }
            printf("[Client] Note: %s not found locally, letting the scheduler resolve it.\n", argv[1]);
            memcpy(path, argv[1], strlen(argv[1]) + 1);
        } else if (!resolved) {
            printf("Cannot use %s: %s\n", argv[1], strerror(errno));   /* EACCES, ENOTDIR, ... */
            return CMD_LOCAL;
        } else {

            /* Must be a regular file: a directory passes realpath and access too. */
            struct stat st;
            int ok = 0;
            if (stat(resolved, &st) != 0 || !S_ISREG(st.st_mode))
                printf("Not a regular file: %s\n", resolved);
            else if (access(resolved, R_OK) != 0)
                printf("Cannot read %s: %s\n", resolved, strerror(errno));
            else if (strlen(resolved) >= PATH_MAX_LEN)       /* must fit with its '\0' */
                printf("Binary path too long (max %d chars): %s\n", PATH_MAX_LEN - 1, resolved);
            else {
                memcpy(path, resolved, strlen(resolved) + 1);
                ok = 1;
            }

            free(resolved);                          /* freed on every path */
            if (!ok)
                return CMD_LOCAL;
        }
    } else {
        /* Bare command (e.g. "ls"): the worker runs it from PATH, nothing is
         * transferred. Check the length BEFORE copying so it's never cut off. */
        if (strlen(argv[1]) >= PATH_MAX_LEN) {
            printf("Command name too long (max %d chars)\n", PATH_MAX_LEN - 1);
            return CMD_LOCAL;
        }
        memcpy(path, argv[1], strlen(argv[1]) + 1);
    }

    /* --- Flags --- */
    uint32_t cores = 0, ram = 0, time_sec = 0, prio = 0, gpus = 0;
    uint32_t group_id = 0;
    uint32_t cron_every_sec = 0;
    uint32_t preemptible = 0;
    char depends_expr[512] = "";
    int seen_cores = 0, seen_ram = 0, seen_time = 0, seen_prio = 0, seen_gpu = 0;
    int seen_group = 0, seen_every = 0, seen_preemptible = 0, seen_depends = 0;

    for (int i = 2; i < argc; i++) {
        const char *flag = argv[i];

        if (strcmp(flag, "-preemptible") == 0) {
            if (seen_preemptible++) {
                puts("Duplicate -preemptible flag");
                return CMD_LOCAL;
            }
            preemptible = 1;
            continue;
        }

        if (i + 1 >= argc) {
            printf("Missing value for %s\n", flag);
            return CMD_LOCAL;
        }
        const char *val = argv[++i];
        int bad = 0, dup = 0;

        if (strcmp(flag, "-cores") == 0) {
            dup = seen_cores++;
            bad = parse_uint(val, UINT32_MAX, &cores) < 0;
        } else if (strcmp(flag, "-ram") == 0) {
            dup = seen_ram++;
            bad = parse_uint(val, UINT32_MAX, &ram) < 0;
        } else if (strcmp(flag, "-time") == 0) {
            dup = seen_time++;
            bad = parse_uint(val, UINT32_MAX, &time_sec) < 0;
        } else if (strcmp(flag, "-prio") == 0) {
            dup = seen_prio++;
            bad = parse_uint(val, JOB_PRIO_MAX, &prio) < 0;
        } else if (strcmp(flag, "-gpu") == 0) {
            dup = seen_gpu++;
            bad = parse_uint0(val, UINT32_MAX, &gpus) < 0;   /* 0 GPUs is allowed */
        } else if (strcmp(flag, "-group") == 0) {            /* Section 8: positive id */
            dup = seen_group++;
            bad = parse_uint(val, UINT32_MAX, &group_id) < 0;
        } else if (strcmp(flag, "-every") == 0) {            /* Section 12: seconds > 0 */
            dup = seen_every++;
            bad = parse_uint(val, UINT32_MAX, &cron_every_sec) < 0;
        } else if (strcmp(flag, "-depends-on") == 0) {       /* Section 8: "1,2,g3" */
            dup = seen_depends++;
            /* Syntax only; the scheduler checks that the jobs / groups exist. */
            bad = strlen(val) >= sizeof depends_expr ||
                  strspn(val, "0123456789,gG") != strlen(val);
            if (!bad)
                snprintf(depends_expr, sizeof depends_expr, "%s", val);
        } else {
            printf("Unknown option: %s\n%s\n", flag, USAGE_SUBMIT);
            return CMD_LOCAL;
        }

        if (dup) {
            printf("Option %s given twice\n", flag);
            return CMD_LOCAL;
        }
        if (bad) {
            printf("Invalid value for %s: %s\n", flag, val);
            return CMD_LOCAL;
        }
    }

    /* Name the first missing required flag. */
    const char *missing = !seen_cores ? "-cores" : !seen_ram  ? "-ram"
                        : !seen_time  ? "-time"  : !seen_prio ? "-prio" : NULL;
    if (missing) {
        printf("Missing required option %s\n%s\n", missing, USAGE_SUBMIT);
        return CMD_LOCAL;
    }
    /* Whether any worker can fit the job is the scheduler's call (Section 4B). */
    if (seen_every && seen_depends) {                     /* Section 12 */
        puts("Cannot combine -every with -depends-on");
        return CMD_LOCAL;
    }

    /* --- Payload, network byte order --- */
    msg_submit_t m;
    memset(&m, 0, sizeof m);                     /* zero padding on the wire */
    memcpy(m.binary, path, strlen(path) + 1);   /* fits (checked above); rest stays zero */
    m.cores    = htonl(cores);
    m.ram_mb   = htonl(ram);
    m.time_sec = htonl(time_sec);
    m.prio     = htonl(prio);
    m.gpus     = htonl(gpus);
    m.group_id = htonl(group_id);
    m.preemptible = htonl(preemptible);
    m.cron_every_sec = htonl(cron_every_sec);
    snprintf(m.depends_expr, sizeof m.depends_expr, "%s", depends_expr);
    /* Reply: MSG_SUBMIT_RESP, printed by commands_print_reply. */
    return send_req(fd, MSG_SUBMIT, &m, sizeof m);
}

static cmd_result_t cmd_status(int fd, int argc, char **argv)
{
    uint32_t id;
    if (parse_job_id(argc, argv, USAGE_STATUS, &id) < 0)
        return CMD_LOCAL;
    if (argc != 2) {                             /* extra args after the id */
        printf("%s\n", USAGE_STATUS);
        return CMD_LOCAL;
    }

    msg_job_ref_t r = { htonl(id) };
    return send_req(fd, MSG_STATUS_REQ, &r, sizeof r);
}

static cmd_result_t cmd_logs(int fd, int argc, char **argv)
{
    uint32_t id;
    if (parse_job_id(argc, argv, USAGE_LOGS, &id) < 0)
        return CMD_LOCAL;

    int follow = (argc == 3 && strcmp(argv[2], "-f") == 0);
    if (argc > 3 || (argc == 3 && !follow)) {
        printf("%s\n", USAGE_LOGS);
        return CMD_LOCAL;
    }

    msg_logs_req_t r = { .job_id = htonl(id), .follow = (uint8_t)follow };
    cmd_result_t res = send_req(fd, MSG_LOGS_REQ, &r, sizeof r);

    /* Output arrives as MSG_LOG_CHUNK; follow mode + Ctrl+C detach = follow.c. */
    if (res == CMD_SENT && follow) {
        last_follow_job = id;
        return CMD_FOLLOW;
    }
    return res;
}

static cmd_result_t cmd_cancel(int fd, int argc, char **argv)
{
    uint32_t id;
    if (parse_job_id(argc, argv, USAGE_CANCEL, &id) < 0)
        return CMD_LOCAL;
    if (argc != 2) {
        printf("%s\n", USAGE_CANCEL);
        return CMD_LOCAL;
    }

    msg_job_ref_t r = { htonl(id) };
    return send_req(fd, MSG_CANCEL_REQ, &r, sizeof r);
}

static void print_help(void)
{
    printf("Commands:\n"
           "  %s\n  %s\n  %s\n  %s\n  %s\n  %s\n  %s\n  %s\n"
           "  help\n  exit | quit\n",
           USAGE_NODES, USAGE_SUBMIT, USAGE_STATUS, USAGE_LOGS, USAGE_CANCEL,
           USAGE_MIGRATE, USAGE_CRONS, USAGE_CANCEL_CRON);
}

/* ================================================================== */
/* Public API                                                          */
/* ================================================================== */

cmd_result_t commands_handle(int fd, const char *line)
{
    /* split_args modifies its input, so work on a copy. */
    char *copy = strdup(line);
    if (!copy) {
        printf("Out of memory\n");
        return CMD_LOCAL;
    }

    char *argv[MAX_ARGS];
    int argc = split_args(copy, argv, MAX_ARGS);
    cmd_result_t res = CMD_LOCAL;

    if (argc < 0)
        printf("Too many arguments (max %d)\n", MAX_ARGS);
    else if (argc == 0)
        ;                                        /* only spaces: nothing to do */
    else if (strcmp(argv[0], "nodes") == 0)
        res = cmd_nodes(fd, argc, argv);
    else if (strcmp(argv[0], "submit") == 0)
        res = cmd_submit(fd, argc, argv);
    else if (strcmp(argv[0], "status") == 0)
        res = cmd_status(fd, argc, argv);
    else if (strcmp(argv[0], "logs") == 0)
        res = cmd_logs(fd, argc, argv);
    else if (strcmp(argv[0], "cancel") == 0)
        res = cmd_cancel(fd, argc, argv);
    else if (strcmp(argv[0], "help") == 0)
        print_help();
    else if (strcmp(argv[0], "exit") == 0 || strcmp(argv[0], "quit") == 0)
        res = CMD_QUIT;
    else if (strcmp(argv[0], "migrate") == 0)
        res = cmd_migrate(fd, argc, argv);
    else if (strcmp(argv[0], "crons") == 0)
        res = cmd_crons(fd, argc, argv);
    else if (strcmp(argv[0], "cancel-cron") == 0)
        res = cmd_cancel_cron(fd, argc, argv);
    else
        printf("Unknown command: %s (type 'help')\n", argv[0]);

    free(copy);
    return res;
}

int commands_print_reply(const msg_header_t *h, char *buf)
{
    if (h->type == MSG_SUBMIT_RESP) {
        if (h->len != sizeof(msg_submit_resp_t))
            return 1;                            /* malformed: ignore */

        const msg_submit_resp_t *r = (const msg_submit_resp_t *)buf;
        int32_t  status = (int32_t)ntohl((uint32_t)r->status);
        uint32_t id     = ntohl(r->job_id);

        char note[REASON_MAX_LEN];
        memcpy(note, r->note, sizeof note);
        note[sizeof note - 1] = '\0';                   /* network data: force termination */

        if (status == ERR_NONE && note[0])               /* e.g. "(WAITING on Job 1)" */
            printf("[Client] Job submitted (%s).\n[Client] Job ID assigned: %u\n", note, (unsigned)id);
        else if (status == ERR_NONE)
            printf("[Client] Job submitted.\n[Client] Job ID assigned: %u\n", (unsigned)id);
        else if (status == ERR_QUEUE_FULL)
            printf("[Client] Job rejected: queue is full.\n");
        else
            printf("[Client] Job rejected.\n");         /* the reason follows as MSG_ERROR */
        return 1;
    }

    if (h->type == MSG_TEXT_RESP) {
        /* Preformatted text (nodes table, status lines, cancel result, ...). */
        buf[h->len] = '\0';
        printf("%s%s", buf, (h->len > 0 && buf[h->len - 1] == '\n') ? "" : "\n");
        return 1;
    }

    if (h->type == MSG_ERROR) {
        if (h->len != sizeof(msg_error_t))
            return 1;                            /* malformed: ignore */

        msg_error_t *e = (msg_error_t *)buf;
        e->msg[REASON_MAX_LEN - 1] = '\0';       /* network data: force termination */
        printf("Error: %s\n", e->msg);
        return 1;
    }
    return 0;  /* Message not handled here */
}

static cmd_result_t cmd_migrate(
    int fd, int argc, char **argv)
{
    uint32_t id;

    if (argc != 2 ||
        parse_uint(argv[1], UINT32_MAX, &id) < 0) {
        puts(USAGE_MIGRATE);
        return CMD_LOCAL;
    }

    msg_job_ref_t r = { htonl(id) };

    return send_req(fd, MSG_MIGRATE_REQ,
                    &r, sizeof(r));
}

static cmd_result_t cmd_crons(
    int fd, int argc, char **argv)
{
    (void)argv;

    if (argc != 1) {
        puts(USAGE_CRONS);
        return CMD_LOCAL;
    }

    return send_req(fd, MSG_CRONS_REQ,
                    NULL, 0);
}

static cmd_result_t cmd_cancel_cron(
    int fd, int argc, char **argv)
{
    uint32_t id;

    if (argc != 2 ||
        parse_uint(argv[1], UINT32_MAX, &id) < 0) {
        puts(USAGE_CANCEL_CRON);
        return CMD_LOCAL;
    }

    msg_job_ref_t r = { htonl(id) };

    return send_req(fd, MSG_CANCEL_CRON_REQ,
                    &r, sizeof(r));
}
