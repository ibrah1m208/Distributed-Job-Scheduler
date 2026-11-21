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
#include "client/login.h"
#include "common/discovery.h"
#include "common/log.h"
#include "common/net.h"
#include "common/proto.h"
/* TODO (later): #include "client/commands.h", "client/events.h", "client/follow.h" */

#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define CLIENT_TAG "Client"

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
    /* TODO: copy the logic from scheduler/main.c (or move both into util.c
     *       so it isn't duplicated — ask Member 1, util.c is theirs). */
    (void)s; (void)out;
    return -1;
}

static int parse_args(int argc, char **argv, client_args_t *a)
{
    /* TODO:
     *  1. a->discovery_port = DEFAULT_DISCOVERY_PORT; everything else zero.
     *  2. Walk argv with i = 1:
     *       "-user" + value           -> must pass login_username_valid(), else -1
     *       "-discovery-port" + value -> parse_port()
     *       anything not starting with '-':
     *           first such arg  = fallback ip   (check with inet_pton, or leave it
     *                                            to net_connect_tcp to fail)
     *           second such arg = fallback port (parse_port)
     *           a third one     -> -1
     *       unknown flag / missing value -> -1
     *  3. IP given without port (or the reverse) -> -1. Both or neither.
     */
    (void)argc; (void)argv; (void)a;
    return -1;
}

/* Discovery first, fallback second, then TCP connect.
 * Returns the connected fd, or -1. Used at startup AND on every reconnect
 * (PDF 2C: "Run discovery at startup, and again whenever the connection drops"). */
static int connect_to_scheduler(const client_args_t *a)
{
    /* TODO:
     *  1. char ip[64]; uint16_t port;
     *     if (discovery_resolve(a->discovery_port,
     *                           a->fallback_ip[0] ? a->fallback_ip : NULL, a->fallback_port,
     *                           CLIENT_TAG, ip, sizeof ip, &port) < 0) return -1;
     *  2. fd = net_connect_tcp(ip, port); if (fd < 0) print why, return -1.
     *  3. printf("[Client] Connected to Scheduler.\n"); return fd;
     */
    (void)a;
    return -1;
}

/* After the connection drops: reconnect + resend the SAME username, no prompt.
 * Returns new fd or -1 (give up -> exit). */
static int reconnect(const client_args_t *a, const char *username)
{
    /* TODO:
     *  1. printf("[Client] Connection to scheduler lost. Reconnecting...\n");
     *  2. Try a few times (e.g. 5, with sleep(1) between — only this
     *     single-threaded client waits, nothing else is blocked):
     *       fd = connect_to_scheduler(a);
     *       if (fd >= 0 && login_send_hello(fd, username) == 0) return fd;
     *       if (fd >= 0) close(fd);
     *  3. return -1.
     */
    (void)a; (void)username;
    return -1;
}

static void print_prompt(void)
{
    /* TODO: printf("client> "); fflush(stdout); */
}

int main(int argc, char **argv)
{
    /* TODO:
     *  1. log_set_default_tag(CLIENT_TAG);
     *     signal(SIGPIPE, SIG_IGN);       // dead scheduler must not kill us on write
     *
     *  2. client_args_t args; if (parse_args(argc, argv, &args) < 0) { usage(); exit 1; }
     *
     *  3. int fd = connect_to_scheduler(&args);
     *     if (fd < 0) { fprintf(stderr, "[Client] ERROR: ..."); exit 1; }
     *
     *  4. Username (AFTER "Connected to Scheduler.", matching the PDF order):
     *       char user[USERNAME_MAX_LEN + 1];
     *       if (args.username[0]) copy it;                 // -user: skip the prompt
     *       else if (login_prompt_username(user, sizeof user) < 0) exit 0;   // Ctrl+D
     *
     *  5. if (login_send_hello(fd, user) < 0) { error; exit 1; }
     *     printf("Logged in as %s.\n\n", user);
     *
     *  6. Main loop:
     *       print_prompt();
     *       for (;;) {
     *           struct pollfd p[2] = { { STDIN_FILENO, POLLIN, 0 }, { fd, POLLIN, 0 } };
     *           if (poll(p, 2, -1) < 0) { if (errno == EINTR) continue; break; }
     *
     *           // a) Scheduler sent something (reply OR async [Event])
     *           if (p[1].revents & (POLLIN | POLLHUP | POLLERR)) {
     *               msg_header_t h; char buf[PROTO_MAX_PAYLOAD?];   // static/heap, not stack!
     *               int r = net_recv_msg(fd, &h, buf, sizeof buf);
     *               if (r <= 0) {                     // closed or garbage
     *                   close(fd);
     *                   fd = reconnect(&args, user);
     *                   if (fd < 0) { fprintf(stderr, "[Client] Giving up.\n"); break; }
     *                   print_prompt(); continue;
     *               }
     *               // Erase the half-typed prompt line, print, then redraw:
     *               //   printf("\r\033[K");   then handle, then print_prompt();
     *               // TODO (commands.c / events.c):
     *               //   MSG_TEXT_RESP / MSG_SUBMIT_RESP / MSG_ERROR -> print reply
     *               //   MSG_EVENT                                  -> print "[Event] ..."
     *           }
     *
     *           // b) User typed a line
     *           if (p[0].revents & (POLLIN | POLLHUP)) {
     *               char line[1024];
     *               if (!fgets(line, sizeof line, stdin)) break;     // Ctrl+D -> quit
     *               strip '\n'; skip empty lines (just print_prompt()).
     *               "exit" / "quit" -> break.
     *               // TODO (commands.c): commands_handle(fd, line);
     *               //   It only SENDS the request; the reply arrives in (a),
     *               //   so events are never missed while waiting.
     *               print_prompt();
     *           }
     *       }
     *
     *  7. close(fd); return 0;
     *
     *  NOTE: mixing fgets() (buffered stdin) with poll() is fine for line input
     *        in a terminal; if you later see "stuck" input, switch stdin reads to
     *        read(STDIN_FILENO, ...) with your own line buffer.
     */
    (void)argc; (void)argv;
    (void)usage; (void)parse_port; (void)parse_args;
    (void)connect_to_scheduler; (void)reconnect; (void)print_prompt;
    return 0;
}
