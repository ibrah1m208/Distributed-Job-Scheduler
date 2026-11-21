/*
 * checkpoint_store.c - Latest checkpoint per job + migrate.  (Member 3)
 *
 * TODO Step 12: mutex-protected store, put / get / drop, migrate orchestration.
 */
#include "scheduler/checkpoint_store.h"

#include <string.h>

int  checkpoint_store_init(void)     { return 0; }
void checkpoint_store_shutdown(void) { }

int checkpoint_store_put(uint32_t job_id, uint32_t seq, const void *data, uint32_t len)
{
    (void)job_id; (void)seq; (void)data; (void)len;
    return -1;
}

bool checkpoint_store_get_info(uint32_t job_id, ckpt_info_t *out)
{
    (void)job_id;
    if (out) memset(out, 0, sizeof *out);
    return false;
}

int checkpoint_store_get_copy(uint32_t job_id, void **data_out, size_t *len_out, uint32_t *seq_out)
{
    (void)job_id;
    if (data_out) *data_out = NULL;
    if (len_out)  *len_out  = 0;
    if (seq_out)  *seq_out  = 0;
    return -1;
}

void checkpoint_store_drop(uint32_t job_id)
{
    (void)job_id;
}

proto_err_t checkpoint_store_migrate(uint32_t job_id, const char *requested_by,
                                     char *msg, size_t msg_len)
{
    (void)job_id; (void)requested_by;  /* TODO Step 12 */
    if (msg && msg_len) strncpy(msg, "not implemented", msg_len - 1);
    return ERR_BAD_REQUEST;
}
