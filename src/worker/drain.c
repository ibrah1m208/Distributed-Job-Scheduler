#define _GNU_SOURCE
#include "worker/drain.h"

#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <string.h>
#include <unistd.h>

#include "common/proto_ext.h"
#include "common/util.h"
#include "worker/job_runner.h"
#include "worker/register.h"

static volatile sig_atomic_t g_sigint;

static void on_sigint(int s) { (void)s; g_sigint = 1; }    /* handler only sets a flag */

int drain_is_active(void) { return __atomic_load_n(&g_worker.draining, __ATOMIC_SEQ_CST); }

void drain_begin(const char *source)
{
    int expected = 0;
    if (!__atomic_compare_exchange_n(&g_worker.draining, &expected, 1, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST))
        return;                                              /* already draining */
    g_worker.state = WORKER_DRAINING;
    wlog("Draining initiated locally (%s).", source);
    worker_send(MSG_DRAIN, NULL, 0);                         /* scheduler marks us DRAINING */
}

static void *drain_main(void *arg)
{
    (void)arg;
    int stdin_open = 1;
    char acc[256]; size_t acc_len = 0;

    while (!__atomic_load_n(&g_worker.shutdown, __ATOMIC_SEQ_CST)) {
        if (g_sigint) drain_begin("SIGINT");

        if (drain_is_active()) {
            if (job_runner_active_count() == 0) {
                wlog("Drain complete (0 active jobs). Exiting gracefully.");
                __atomic_store_n(&g_worker.shutdown, 1, __ATOMIC_SEQ_CST);
                register_shutdown_socket(&g_worker);          /* unblock main's recv loop */
                return NULL;
            }
            util_sleep_ms(200);
            continue;
        }

        if (!stdin_open) { util_sleep_ms(200); continue; }
        struct pollfd p = { STDIN_FILENO, POLLIN, 0 };
        int r = poll(&p, 1, 200);
        if (r <= 0) continue;                                 /* timeout or EINTR (SIGINT) */
        ssize_t n = read(STDIN_FILENO, acc + acc_len, sizeof acc - acc_len - 1);
        if (n <= 0) { stdin_open = 0; continue; }             /* EOF: keep watching for SIGINT only */
        acc_len += (size_t)n; acc[acc_len] = '\0';

        char *nl;
        while ((nl = strchr(acc, '\n')) != NULL) {
            *nl = '\0';
            char *cmd = acc;
            while (*cmd == ' ' || *cmd == '\t') cmd++;
            for (size_t k = strlen(cmd); k && (cmd[k-1] == ' ' || cmd[k-1] == '\r' || cmd[k-1] == '\t'); ) cmd[--k] = '\0';
            if (!strcmp(cmd, "drain")) drain_begin("stdin");
            else if (*cmd)             wlog("Unknown command '%s' (available: drain)", cmd);
            acc_len -= (size_t)(nl + 1 - acc);
            memmove(acc, nl + 1, acc_len + 1);
        }
        if (acc_len >= sizeof acc - 1) acc_len = 0;           /* overlong line: discard */
    }
    return NULL;
}

int drain_init(void)
{
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sigint;
    sigemptyset(&sa.sa_mask);
    if (sigaction(SIGINT, &sa, NULL) < 0) return -1;
    pthread_t t;
    if (pthread_create(&t, NULL, drain_main, NULL) != 0) return -1;
    pthread_detach(t);
    return 0;
}
