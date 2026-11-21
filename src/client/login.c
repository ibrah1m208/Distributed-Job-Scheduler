/*
 * login.c — see login.h
 */
#include "client/login.h"
#include "common/net.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <stdio.h>
#include <string.h>
#include <stdlib.h>

int login_username_valid(const char *name)
{
    if (!name) return 0;

    size_t n = strlen(name);
    if (n < 1 || n > USERNAME_MAX_LEN)
        return 0;

    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)name[i];   /* cast: isalnum(negative char) is UB */
        if (!isalnum(c) && c != '_' && c != '-' && c != '.')
            return 0;
    }
    return 1;

}

int login_prompt_username(char *out, size_t out_len)
{
    char  *line = NULL;     /* getline allocates/grows this as needed */
    size_t cap  = 0;

    for (;;) {
        printf("Username: ");
        fflush(stdout);                     /* no '\n', so flush to show the prompt */

        /* getline reads the whole line whatever its length, so nothing is
         * left over in stdin to become the next "input". */
        ssize_t n = getline(&line, &cap, stdin);
        if (n < 0) {
            printf("\n");                   /* Ctrl+D: keep the shell prompt on its own line */
            free(line);
            return -1;
        }

        /* Strip trailing '\n' and '\r' (input pasted from Windows / some terminals). */
        while (n > 0 && (line[n - 1] == '\n' || line[n - 1] == '\r'))
            line[--n] = '\0';

        if (login_username_valid(line)) {
            snprintf(out, out_len, "%s", line);
            free(line);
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
        fprintf(stderr, "[Client] Login failed: %s (code %d)\n",
                buf.err.msg, (int)ntohl((uint32_t)buf.err.code));
        return -1;
    }

    return -1;                              /* unexpected reply type */
}
