
#ifndef CLIENT_FOLLOW_H
#define CLIENT_FOLLOW_H

#include <stdint.h>

void follow_install_signal_handler(void);
void follow_begin(uint32_t job_id);
void follow_end(void);

int follow_active(void);
int follow_interrupt_requested(void);

void follow_print_chunk(const void *data,
                        uint32_t len);

#endif
