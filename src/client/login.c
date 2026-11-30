/*
 * login.c — see login.h
 */
#include "client/login.h"
#include "common/net.h"

#include <arpa/inet.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int login_username_valid(const char *name)
{
    /* The rule lives in proto.h, shared with the scheduler's check. */
    return proto_username_valid(name);
}

/* Read one line from stdin with read(), one byte at a time, so nothing after the '\n'
 * is consumed: main.c's poll() loop reads the rest of stdin itself. Over-long input is
 * read to the end of the line and reported as too long. Returns length, or -1 on EOF. */
static ssize_t read_line_raw(char *out, size_t cap, int *too_long)
{
    size_t n = 0;
    *too_long = 0;
    for (;;) {
        char ch;
        ssize_t r = read(STDIN_FILENO, &ch, 1);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            return n > 0 ? (ssize_t)n : -1;  /* EOF: a last unterminated line still counts */
        if (ch == '\n')
            break;
        if (n + 1 < cap)
            out[n++] = ch;
        else
            *too_long = 1;
    }
    out[n] = '\0';
    return (ssize_t)n;
}

int login_prompt_username(char *out, size_t out_len)
{
    char line[256];

    for (;;) {
        printf("Username: ");
        fflush(stdout);                     /* no '\n', so flush to show the prompt */

        int too_long;
        ssize_t n = read_line_raw(line, sizeof line, &too_long);
        if (n < 0) {
            printf("\n");                   /* Ctrl+D: keep the shell prompt on its own line */
            return -1;
        }

        /* Strip trailing '\r' (input pasted from Windows / some terminals). */
        while (n > 0 && line[n - 1] == '\r')
            line[--n] = '\0';

        if (!too_long && login_username_valid(line)) {
            snprintf(out, out_len, "%s", line);
            return 0;
        }
        printf("Invalid username (1-%d chars: letters, digits, _ - .)\n", USERNAME_MAX_LEN);
    }
}

int login_send_hello(int fd, const char *username)
{
    /* Zero the whole struct so no stack garbage goes on the wire. */
    msg_login_t m;
    memset(&m, 0, sizeof m);
    snprintf(m.username, sizeof m.username, "%s", username);

    if (net_send_msg(fd, MSG_HELLO_CLIENT, &m, sizeof m) < 0)
        return -1;

    /* Only blocking wait in the client; after login everything goes
     * through the poll() loop in main.c. */
    msg_header_t h;
    union { msg_error_t err; char raw[256]; } buf;
    if (net_recv_msg(fd, &h, &buf, sizeof buf) != 1)
        return -1;                          /* error, or scheduler closed */

    if (h.type == MSG_LOGIN_ACK)
        return 0;

    if (h.type == MSG_ERROR && h.len == sizeof buf.err) {
        /* Network data: force NUL-termination before printing. */
        buf.err.msg[REASON_MAX_LEN - 1] = '\0';
        fprintf(stderr, "Login failed: %s (code %d)\n",
                buf.err.msg, (int)ntohl((uint32_t)buf.err.code));
        return -1;
    }

    return -1;                              /* unexpected reply type */
}