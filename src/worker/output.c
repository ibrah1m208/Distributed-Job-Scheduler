#define _GNU_SOURCE
#include "worker/output.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <string.h>
#include <unistd.h>

#include "common/proto.h"
#include "common/util.h"
#include "worker/register.h"

#define MAX_BYTES_PER_PUMP (64 * 1024)      /* fairness: don't let one chatty job hog the lock */

static int pump(job_t *j, size_t budget)
{
    if (!__atomic_load_n(&g_worker.conn_up, __ATOMIC_SEQ_CST)) return 0;
    int fd = open(j->logpath, O_RDONLY);
    if (fd < 0) return errno == ENOENT ? 0 : -1;   /* child may not have created it yet */
    if (lseek(fd, j->out_offset, SEEK_SET) < 0) { close(fd); return -1; }

    uint8_t buf[sizeof(msg_job_output_t) + PROTO_OUT_CHUNK];
    int sent = 0;
    while ((size_t)sent < budget) {
        ssize_t n = read(fd, buf + sizeof(msg_job_output_t), PROTO_OUT_CHUNK);
        if (n < 0) { if (errno == EINTR) continue; sent = -1; break; }
        if (n == 0) break;
        msg_job_output_t h = { htonl((uint32_t)j->job_id), 1 };   /* stdout+stderr share output.log: stream 1 */
        memcpy(buf, &h, sizeof h);
        if (worker_send(MSG_JOB_OUTPUT, buf, (uint32_t)(sizeof h + (size_t)n)) < 0) { sent = -1; break; }
        j->out_offset += n;                         /* only advance after a successful send */
        sent += (int)n;
    }
    close(fd);
    return sent;
}

int output_pump_locked(job_t *j)  { return pump(j, MAX_BYTES_PER_PUMP); }
int output_flush_locked(job_t *j) { return pump(j, (size_t)-1); }

static void *output_main(void *arg)
{
    (void)arg;
    while (!__atomic_load_n(&g_worker.shutdown, __ATOMIC_SEQ_CST)) {
        util_sleep_ms(OUTPUT_POLL_MS);
        job_runner_lock();
        for (int i = 0; i < JOB_SLOTS; i++) {
            job_t *j = job_runner_slot(i);
            if (j->state == JS_RUNNING) output_pump_locked(j);
        }
        job_runner_unlock();
    }
    return NULL;
}

int output_start(void)
{
    pthread_t t;
    if (pthread_create(&t, NULL, output_main, NULL) != 0) return -1;
    pthread_detach(t);
    return 0;
}
