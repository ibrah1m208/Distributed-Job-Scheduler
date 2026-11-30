
#include "client/follow.h"

#include <signal.h>
#include <stdint.h>
#include <stdio.h>

static volatile sig_atomic_t interrupted = 0;

static uint32_t followed_job = 0;

static void handle_sigint(int sig)
{
    (void)sig;
    interrupted = 1;
}

void follow_install_signal_handler(void)
{
    struct sigaction sa = {0};

    sa.sa_handler = handle_sigint;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;

    sigaction(SIGINT, &sa, NULL);
}

void follow_begin(uint32_t job_id)
{
    interrupted = 0;
    followed_job = job_id;
}

void follow_end(void)
{
    followed_job = 0;
    interrupted = 0;
}

int follow_active(void)
{
    return followed_job != 0;
}

int follow_interrupt_requested(void)
{
    return interrupted != 0;
}

void follow_print_chunk(const void *data,
                        uint32_t len)
{
    if (!data || !len)
        return;

    fwrite(data, 1, len, stdout);
    fflush(stdout);
}
