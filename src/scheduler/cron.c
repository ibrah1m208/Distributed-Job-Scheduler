/*
 * cron.c - Recurring job templates.  (Member 3)
 *
 * TODO Step 10: template table (ids from 1), add / cancel / list, cron_tick().
 */
#include "scheduler/cron.h"

#include <string.h>

int  cron_init(void)     { return 0; }
void cron_shutdown(void) { }

proto_err_t cron_add_template(const job_spec_t *spec, const char *user,
                              uint32_t *template_id_out, char *err, size_t err_len)
{
    (void)spec; (void)user;            /* TODO Step 10 */
    if (template_id_out) *template_id_out = 0;
    if (err && err_len) strncpy(err, "not implemented", err_len - 1);
    return ERR_BAD_REQUEST;
}

proto_err_t cron_cancel_template(uint32_t template_id, const char *requested_by,
                                 char *err, size_t err_len)
{
    (void)template_id; (void)requested_by;   /* TODO Step 10 */
    if (err && err_len) strncpy(err, "not implemented", err_len - 1);
    return ERR_BAD_REQUEST;
}

size_t cron_list_templates(char *out, size_t out_len)
{
    if (out && out_len) out[0] = '\0';  /* TODO Step 10 */
    return 0;
}

void cron_tick(void)
{
    /* TODO Step 10 */
}
