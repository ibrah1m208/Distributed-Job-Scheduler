/*
 * login.h — Section 3 (Login): username validation, prompt, hello handshake.
 *
 *   ./client ... [-user <username>]
 *   [Client] Connected to Scheduler.
 *   Username: lordz
 *   Logged in as lordz.
 */
#ifndef CLIENT_LOGIN_H
#define CLIENT_LOGIN_H

#include <stddef.h>

#include "common/proto.h"      /* USERNAME_MAX_LEN */

/* 1 if name is 1..USERNAME_MAX_LEN chars from [A-Za-z0-9_.-], else 0. */
int login_username_valid(const char *name);

/* Print "Username: " and read a line from stdin (raw read(), so nothing typed
 * after it is consumed) until it is valid
 * ("If the input doesn't fit, ask again").
 * Fills out (size >= USERNAME_MAX_LEN + 1). Returns 0, or -1 on EOF (Ctrl+D). */
int login_prompt_username(char *out, size_t out_len);

/* Send MSG_HELLO_CLIENT {username} as the FIRST message on fd and wait for
 * MSG_LOGIN_ACK. Used for the first login AND after every reconnect
 * (no prompt then). Returns 0 on ACK, -1 on any error / unexpected reply. */
int login_send_hello(int fd, const char *username);

#endif /* CLIENT_LOGIN_H */
