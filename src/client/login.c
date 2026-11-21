/*
 * login.c — see login.h
 */
#include "client/login.h"
#include "common/net.h"

#include <ctype.h>
#include <stdio.h>
#include <string.h>

int login_username_valid(const char *name)
{
    /* TODO:
     *  1. NULL -> 0.
     *  2. n = strlen(name); reject n < 1 or n > USERNAME_MAX_LEN.
     *  3. Every char must be isalnum((unsigned char)c) or '_' / '-' / '.'.
     *     (PDF Section 3: "letters, digits, _, - and .")
     *  4. Return 1 if all checks pass.
     */
    (void)name;
    return 0;
}

int login_prompt_username(char *out, size_t out_len)
{
    /* TODO: loop forever:
     *  1. printf("Username: "); fflush(stdout);   // no '\n', user types on same line
     *  2. char line[128]; if (!fgets(line, sizeof line, stdin)) return -1;   // EOF
     *  3. If the line has no '\n' it was longer than the buffer:
     *       drain the rest with getchar() until '\n'/EOF, then treat as invalid
     *       (otherwise the leftover chars become the next "input").
     *  4. Strip the trailing '\n' (and '\r').
     *  5. If login_username_valid(line): snprintf(out, out_len, "%s", line); return 0.
     *  6. Else print a short hint, e.g.
     *       "Invalid username (1-31 chars: letters, digits, _ - .)"
     *     and loop again.
     */
    (void)out; (void)out_len;
    return -1;
}

int login_send_hello(int fd, const char *username)
{
    /* TODO:
     *  1. msg_login_t m; memset(&m, 0, sizeof m);          // zero padding on the wire
     *     snprintf(m.username, sizeof m.username, "%s", username);
     *  2. if (net_send_msg(fd, MSG_HELLO_CLIENT, &m, sizeof m) < 0) return -1;
     *  3. Wait for the reply:
     *       msg_header_t h; char buf[256];
     *       if (net_recv_msg(fd, &h, buf, sizeof buf) != 1) return -1;   // 0 = closed too
     *  4. h.type == MSG_LOGIN_ACK  -> return 0.
     *     h.type == MSG_ERROR      -> print the msg_error_t text, return -1.
     *     anything else            -> return -1.
     *  NOTE: this is the only place the client blocks waiting for a reply;
     *        after login everything goes through the poll() loop in main.c.
     */
    (void)fd; (void)username;
    return -1;
}
