/*
 * follow.c — see follow.h
 */
#include "client/follow.h"

#include <signal.h>
#include <stdint.h>
#include <stdio.h>

static volatile sig_atomic_t g_interrupted = 0;
static uint32_t              g_followed_job = 0;

static void handle_sigint(int sig)
{
    (void)sig;
    g_interrupted = 1;                     /* async-signal-safe: just a flag */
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
    g_interrupted  = 0;
    g_followed_job = job_id;
}

void follow_end(void)
{
    g_followed_job = 0;
    g_interrupted  = 0;
}

int follow_active(void)
{
    return g_followed_job != 0;
}

uint32_t follow_job(void)
{
    return g_followed_job;
}

int follow_interrupt_requested(void)
{
    return g_interrupted != 0;
}

void follow_clear_interrupt(void)
{
    g_interrupted = 0;
}

void follow_print_chunk(const void *data, uint32_t len)
{
    if (!data || !len)
        return;
    fwrite(data, 1, len, stdout);
    fflush(stdout);
}
