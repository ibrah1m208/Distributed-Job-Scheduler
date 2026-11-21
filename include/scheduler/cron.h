/*
 * cron.h - Recurring job templates (Section 12).
 * Owner: Member 3.
 */
#ifndef SCHEDULER_CRON_H
#define SCHEDULER_CRON_H

#include <stddef.h>
#include <stdint.h>

#include "common/proto.h"
#include "scheduler/job_table.h"

int  cron_init(void);
void cron_shutdown(void);

/* Register a template (spec->cron_every_sec > 0, no dependencies) and inject run #1 now.
 * Template ids are separate from job ids, starting at 1. */
proto_err_t cron_add_template(const job_spec_t *spec, const char *user,
                              uint32_t *template_id_out, char *err, size_t err_len);

/* `cancel-cron <id>`: stops future runs only. ERR_BAD_REQUEST with text for unknown /
 * already-cancelled ids. */
proto_err_t cron_cancel_template(uint32_t template_id, const char *requested_by,
                                 char *err, size_t err_len);

/* `crons`: formatted table (id, interval, runs, user, command). Returns bytes written. */
size_t cron_list_templates(char *out, size_t out_len);

/* Called by the 1 s ticker: inject a fresh job for every due, active template. */
void cron_tick(void);

#endif /* SCHEDULER_CRON_H */
