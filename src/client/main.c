/*
 * client/main.c — Section 3: client entry point.
 *
 *   ./client [<scheduler_ip> <scheduler_port>] [-user <username>] [-discovery-port <port>]
 *
 * Flow:
 *   parse args -> discovery (2C) / fallback -> connect -> "[Client] Connected to Scheduler."
 *   -> username (-user or prompt) -> hello -> "Logged in as <name>."
 *   -> poll() loop over stdin + scheduler socket (events can arrive any time)
 *   -> on disconnect: rediscover, reconnect, resend username WITHOUT prompting.
 *
 * Client output is user-facing text ("[Client] ...", "client> "), printed with
 * printf, not log_line(): Section 7's timestamps apply to scheduler/worker logs.
 * (discovery_resolve() still logs its own lines via log_line with tag "Client".)
 */
#include "client/commands.h"
#include "client/login.h"
#include "client/follow.h"
#include "common/discovery.h"
#include "common/log.h"
#include "common/net.h"
#include "common/proto.h"
#include "client/events.h"

#include <arpa/inet.h>
#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define CLIENT_TAG "Client"
#define RECONNECT_ATTEMPTS 5

typedef struct {
    char     fallback_ip[64];       /* "" = no fallback given */
    uint16_t fallback_port;
    uint16_t discovery_port;        /* default DEFAULT_DISCOVERY_PORT */
    char     username[USERNAME_MAX_LEN + 1];   /* "" = not given, prompt for it */
} client_args_t;

static void usage(const char *prog)
{
    fprintf(stderr,
            "Usage: %s [<scheduler_ip> <scheduler_port>] [-user <username>] [-discovery-port <port>]\n",
            prog);
}

/* Same rules as scheduler/main.c: strtol + endptr, 1..65535. */
static int parse_port(const char *s, uint16_t *out)
{
    char *end;
    errno = 0;
    long v = strtol(s, &end, 10);

    /* Reject overflow, empty input, trailing junk, and out-of-range values. */
    if (errno || end == s || *end || v < 1 || v > 65535)
        return -1;

    *out = (uint16_t)v;
    return 0;
}

static int parse_args(int argc, char **argv, client_args_t *a)
{
    memset(a, 0, sizeof *a);
    a->discovery_port = DEFAULT_DISCOVERY_PORT;

    int positional = 0;                     /* how many non-flag args seen so far */

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-user") == 0 && i + 1 < argc) {
            const char *name = argv[++i];
            if (!login_username_valid(name))
                return -1;
            snprintf(a->username, sizeof a->username, "%s", name);
        }
        else if (strcmp(argv[i], "-discovery-port") == 0 && i + 1 < argc) {
            if (parse_port(argv[++i], &a->discovery_port) < 0)
                return -1;
        }
        else if (argv[i][0] != '-') {
            if (positional == 0) {
                /* Fallback IP: validate now so a typo fails fast. */
                struct in_addr tmp;
                if (inet_pton(AF_INET, argv[i], &tmp) != 1)
                    return -1;
                snprintf(a->fallback_ip, sizeof a->fallback_ip, "%s", argv[i]);
            } else if (positional == 1) {
                if (parse_port(argv[i], &a->fallback_port) < 0)
                    return -1;
            } else {
                return -1;                  /* third positional arg */
            }
            positional++;
        }
        else {
            return -1;                      /* unknown flag or missing value */
        }
    }

    /* IP and port come as a pair: both or neither. */
    if (positional == 1)
        return -1;
    return 0;
}

/* Discovery first, fallback second, then TCP connect.
 * Returns the connected fd, or -1. Used at startup AND on every reconnect*/
static int connect_to_scheduler(const client_args_t *a)
{
    char ip[64];
    uint16_t port;

    if (discovery_resolve(a->discovery_port,
                          a->fallback_ip[0] ? a->fallback_ip : NULL, a->fallback_port,
                          CLIENT_TAG, ip, sizeof ip, &port) < 0)
        return -1;

    int fd = net_connect_tcp(ip, port);
    if (fd < 0) {
        fprintf(stderr, "[Client] ERROR: cannot connect to %s:%u: %s\n",
                ip, (unsigned)port, strerror(errno));
        return -1;
    }

    printf("[Client] Connected to Scheduler.\n");
    return fd;
}

/* After the connection drops: reconnect + resend the SAME username, no prompt.
 * Returns new fd or -1 (give up -> exit). */
static int reconnect(const client_args_t *a, const char *username)
{
    printf("[Client] Connection to scheduler lost. Reconnecting...\n");

    for (int attempt = 1; attempt <= RECONNECT_ATTEMPTS; attempt++) {
        int fd = connect_to_scheduler(a);
        if (fd >= 0 && login_send_hello(fd, username) == 0)
            return fd;
        if (fd >= 0)
            close(fd);

        /* Only this single-threaded client waits; nothing else is blocked. */
        if (attempt < RECONNECT_ATTEMPTS)
            sleep(1);
    }
    return -1;
}

/* stdin is read with read(), not stdio: poll() cannot see lines that getline() already
 * pulled into the FILE buffer, so several lines arriving at once (a paste, a script) would
 * stall. Complete lines are taken out of this buffer one at a time. */
static char   g_in[4096];
static size_t g_in_len;
static int    g_in_eof;

/* Read what is available on stdin. Returns 0, or -1 on EOF / error. */
static int stdin_fill(void)
{
    if (g_in_len >= sizeof g_in - 1)
        return 0;                           /* full: the next take_line() empties it */
    ssize_t n = read(STDIN_FILENO, g_in + g_in_len, sizeof g_in - 1 - g_in_len);
    if (n < 0 && errno == EINTR)
        return 0;
    if (n <= 0) {
        g_in_eof = 1;
        return -1;
    }
    g_in_len += (size_t)n;
    return 0;
}

/* Copy the next complete line (without '\n' / '\r') into out. A full buffer, or the
 * last unterminated line at EOF, counts as a line too. Returns 1 if one was taken. */
static int take_line(char *out, size_t cap)
{
    char *nl = memchr(g_in, '\n', g_in_len);
    size_t used;
    if (nl)
        used = (size_t)(nl - g_in) + 1;
    else if (g_in_len >= sizeof g_in - 1 || (g_in_eof && g_in_len > 0))
        used = g_in_len;
    else
        return 0;

    size_t n = nl ? (size_t)(nl - g_in) : used;
    while (n > 0 && g_in[n - 1] == '\r')
        n--;
    if (n >= cap)
        n = cap - 1;
    memcpy(out, g_in, n);
    out[n] = '\0';
    memmove(g_in, g_in + used, g_in_len - used);
    g_in_len -= used;
    return 1;
}

static void print_prompt(void)
{
    printf("client> ");
    fflush(stdout);
}

/* Print one message from the scheduler (a reply or an async event). */
static void handle_server_msg(const msg_header_t *h, char *buf)
{
    /* An error while waiting to follow (e.g. "Job 9 not found"): back to the prompt. */
    if (h->type == MSG_ERROR && follow_active())
        follow_end();

    /* Replies: MSG_SUBMIT_RESP, MSG_TEXT_RESP, MSG_ERROR. */
    if (commands_print_reply(h, buf))
        return;

    if (h->type == MSG_EVENT) {
        events_print(buf, h->len);
        return;
    }
    if (h->type == MSG_LOG_CHUNK) {
        follow_print_chunk(buf, h->len);
        return;
    }
    if (h->type == MSG_LOG_FOLLOW_END) {          /* Section 6: the followed job ended */
        uint32_t job = follow_job();
        if (h->len == sizeof(msg_job_ref_t)) {
            msg_job_ref_t ref;
            memcpy(&ref, buf, sizeof ref);
            job = ntohl(ref.job_id);
        }
        if (follow_active() && job == follow_job()) {
            follow_end();
            printf("\n-- Job %u finished --\n", (unsigned)job);
        }
        return;
    }
}

int main(int argc, char **argv)
{
    follow_install_signal_handler();
    log_set_default_tag(CLIENT_TAG);
    signal(SIGPIPE, SIG_IGN);               /* dead scheduler must not kill us on write */

    client_args_t args;
    if (parse_args(argc, argv, &args) < 0) {
        usage(argv[0]);
        return EXIT_FAILURE;
    }

    int fd = connect_to_scheduler(&args);
    if (fd < 0) {
        fprintf(stderr, "[Client] ERROR: could not reach the scheduler.\n");
        return EXIT_FAILURE;
    }

    /* Username comes AFTER "Connected to Scheduler.", matching the PDF order. */
    char user[USERNAME_MAX_LEN + 1];
    if (args.username[0]) {
        snprintf(user, sizeof user, "%s", args.username);   /* -user: skip the prompt */
    } else if (login_prompt_username(user, sizeof user) < 0) {
        close(fd);                          /* Ctrl+D at the prompt */
        return EXIT_SUCCESS;
    }

    if (login_send_hello(fd, user) < 0) {
        fprintf(stderr, "[Client] ERROR: login failed.\n");
        close(fd);
        return EXIT_FAILURE;
    }
    printf("Logged in as %s.\n\n", user);

    /* Payloads can be up to 1 MB: static, not on the stack. +1 for the '\0'. */
    static char buf[PROTO_MAX_PAYLOAD + 1];

    char line[sizeof g_in];

    print_prompt();
    for (;;) {
        /* Ctrl+C: while following, stop following and return to the prompt (never exit);
         * at the prompt, just start a fresh prompt line. */
        if (follow_interrupt_requested()) {
            if (follow_active()) {
                net_send_msg(fd, MSG_LOGS_DETACH, NULL, 0);
                follow_end();
            }
            follow_clear_interrupt();
            printf("\n");
            print_prompt();
        }

        /* A complete line is already buffered (typed or pasted ahead): run it now. */
        int have_line = !follow_active() && take_line(line, sizeof line);

        if (!have_line && !follow_active() && g_in_eof)
            break;                          /* Ctrl+D / end of input: quit */

        /* Wait on both: the user can type while events arrive at any time.
         * stdin is ignored while following (Ctrl+C is the only way out). */
        struct pollfd p[2] = {
            { .fd = (follow_active() || have_line || g_in_eof) ? -1 : STDIN_FILENO, .events = POLLIN },
            { .fd = fd, .events = POLLIN },
        };

        if (poll(p, 2, have_line ? 0 : -1) < 0) {
            if (errno == EINTR) continue;
            break;
        }

        /* a) Scheduler sent something (reply OR async [Event]). */
        if (p[1].revents & (POLLIN | POLLHUP | POLLERR)) {
            msg_header_t h;
            int r = net_recv_msg(fd, &h, buf, PROTO_MAX_PAYLOAD);

            if (!follow_active())
                printf("\r\033[K");      /* erase the half-typed prompt line */

            if (r <= 0) {                   /* closed or garbage */
                follow_end();               /* the subscription died with the connection */
                close(fd);
                fd = reconnect(&args, user);
                if (fd < 0) {
                    fprintf(stderr, "[Client] Giving up.\n");
                    break;
                }
                print_prompt();
                continue;                   /* p[] refers to the old fd: poll again */
            }

            handle_server_msg(&h, buf);

            if (!follow_active())
                print_prompt();             /* redraw */
        }

        /* b) More input from the user: buffer it, lines run at the top of the loop. */
        if (p[0].revents & (POLLIN | POLLHUP)) {
            if (stdin_fill() < 0 && g_in_len == 0)
                printf("\n");               /* Ctrl+D on an empty line */
            continue;
        }

        if (!have_line)
            continue;

        if (line[0] == '\0') {               /* empty line: just show the prompt again */
            print_prompt();
            continue;
        }

        /* Only SENDS the request; the reply arrives in (a),
         * so events are never missed while waiting. */
        cmd_result_t res = commands_handle(fd, line);

        if (res == CMD_QUIT)
            break;
        if (res == CMD_FOLLOW)
            follow_begin(commands_last_follow_job());
        if (res == CMD_LOCAL)               /* nothing sent, no reply will redraw it */
            print_prompt();
        if (res == CMD_CONN_ERR) {          /* send failed: connection is gone */
            close(fd);
            fd = reconnect(&args, user);
            if (fd < 0) {
                fprintf(stderr, "[Client] Giving up.\n");
                break;
            }
            print_prompt();
        }
    }

    if (fd >= 0)
        close(fd);
    return EXIT_SUCCESS;
}