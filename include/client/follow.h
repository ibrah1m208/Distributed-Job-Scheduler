/*
 * follow.h — Section 6 (client side): `logs <id> -f` follow mode.
 *
 * While following, main.c stops reading stdin and prints MSG_LOG_CHUNKs as they
 * arrive. Ctrl+C (SIGINT) only sets a flag: main.c then sends MSG_LOGS_DETACH and
 * returns to the prompt, it never exits the client. The scheduler ends the follow
 * itself with MSG_LOG_FOLLOW_END when the job finishes.
 */
#ifndef CLIENT_FOLLOW_H
#define CLIENT_FOLLOW_H

#include <stdint.h>

/* Install the SIGINT handler (no SA_RESTART, so poll() wakes up with EINTR). */
void     follow_install_signal_handler(void);

void     follow_begin(uint32_t job_id);
void     follow_end(void);
int      follow_active(void);
uint32_t follow_job(void);                 /* job being followed, 0 if none */

/* Ctrl+C was pressed since the last follow_begin() / follow_clear_interrupt(). */
int      follow_interrupt_requested(void);
void     follow_clear_interrupt(void);

void     follow_print_chunk(const void *data, uint32_t len);

#endif /* CLIENT_FOLLOW_H */
