# Member 3: Scheduler Core Intelligence & Advanced Cloud Engine

**Primary Ownership**:
- Core Scheduler Algorithms, Queues, and State Storage:
  - `include/scheduler/job_queue.h`, `src/scheduler/job_queue.c`
  - `include/scheduler/job_table.h`, `src/scheduler/job_table.c`
  - `include/scheduler/sched_policy.h`, `src/scheduler/sched_policy.c`
  - `include/scheduler/load_balance.h`, `src/scheduler/load_balance.c`
  - `include/scheduler/dependencies.h`, `src/scheduler/dependencies.c`
  - `include/scheduler/preempt.h`, `src/scheduler/preempt.c`
  - `include/scheduler/quota.h`, `src/scheduler/quota.c`
  - `include/scheduler/cron.h`, `src/scheduler/cron.c`
  - `include/scheduler/cache_map.h`, `src/scheduler/cache_map.c`
  - `include/scheduler/checkpoint_store.h`, `src/scheduler/checkpoint_store.c`

---

## 1. Assigned Sections & Marks (140 Marks)
- **Section 4A: Job Queue Architecture (15 Marks)**: Thread-safe, bounded queue (fixed capacity 1024 entries). Return `QUEUE_FULL` when full. Rescued/preempted jobs bypass queue cap.
- **Section 4B: Scheduling Algorithms (25 Marks)**:
  - FIFO: Strict submission order; head-of-line blocking if head job cannot fit.
  - PRIORITY: Prio 1 > Prio 2 > Prio 3, older jobs first within same priority. Aging: waiting 10s promotes priority by 1 (max Prio 1). Non-head-of-line blocking.
- **Section 4C: Job Rescue & Fault Recovery Logic (15 Marks)**: Handle dead worker notifications. Transition jobs: `RUNNING` -> `LOST` -> `QUEUED`. Increment retry count (max 3). Mark `FAILED_PERMANENT` if retry limit reached.
- **Section 4D: Load-Aware Placement (10 Marks)**: Tiebreaking qualifying workers using CPU load (0-100%) and running job count.
- **Section 8: Job Dependencies & Groups (20 Marks)**: `-depends-on` IDs and `-group <id>`, `g<id>` expansion at submit time. `WAITING` state, unblock when dependencies complete, cascading cancellations on failure.
- **Section 10: Preemptible Jobs (20 Marks)**: Priority 1 preemption pass at Step 4; pick worker where killing lowest priority preemptible jobs frees resources; re-queue killed jobs; hold re-queued jobs until Prio 1 job starts.
- **Section 11: Fair-Share User Quotas (15 Marks)**: Skip users holding >50% cluster cores when other non-over-quota users have `QUEUED` jobs. Log skip event once per pair per pass.
- **Section 12: Recurring (Cron) Jobs (15 Marks)**: `-every <sec>` template store, independent template IDs, 1s tick evaluation, inject fresh jobs into queue, handle `crons` and `cancel-cron`.
- **Section 13: Executable Caching Map & Tiebreaker (15 Marks)**: Track binary hashes per worker, full transfer vs cache-hit message, Step 3 tiebreaker: idle > cached > lowest CPU > fewest jobs.
- **Section 14: Scheduler Checkpoint Store & Live Migration (15 Marks)**: Store latest checkpoint per job, transmit checkpoint to new worker upon job retry/migration, implement `migrate <job_id>` routing excluding originating worker.

---

## 2. File-by-File Breakdown

### `src/scheduler/job_queue.c` & `include/scheduler/job_queue.h`
- Thread-safe circular queue or linked list bounded at 1024 jobs. Mutex & condition variable protected.
- Allow emergency re-queueing (rescued, preempted, migrated jobs) even if capacity is reached.

### `src/scheduler/job_table.c` & `include/scheduler/job_table.h`
- Comprehensive state table of all active and historic jobs.
- Implements `job_table_rescue(worker_id)`: iterate all jobs marked `RUNNING` on `worker_id`, move to `LOST`, check attempts counter, re-queue or transition to `FAILED_PERMANENT`.

### `src/scheduler/sched_policy.c` & `include/scheduler/sched_policy.h`
- Implements the strict multi-step scheduling pass in exact order:
  - Pre-pass: Filter `QUEUED` jobs only, apply PRIORITY aging (+1 per 10s wait), sort queue.
  - Per-job pass: Check preempted hold, check user quota, match ALIVE/non-draining workers, evaluate tiebreakers.
  - Step 4 fallback: If priority 1 fails to match, invoke preemption check.

### `src/scheduler/load_balance.c` & `include/scheduler/load_balance.h`
- Compares qualifying candidate workers.
- Selects lower CPU load, breaks ties with fewest running jobs.

### `src/scheduler/dependencies.c` & `include/scheduler/dependencies.h`
- Validate dependency IDs and resolve `g<group_id>` tokens at submission time.
- On job terminal event: if `COMPLETED`, check children and move to `QUEUED` if all deps met; if `FAILED`/`CANCELLED`, recursively mark waiting dependent jobs `CANCELLED`.

### `src/scheduler/preempt.c` & `include/scheduler/preempt.h`
- Search active workers for preemptible jobs whose reclaimed cores/RAM/GPU satisfy the Priority 1 job.
- Sort victims by lowest priority first, then newest submission. Signal worker handler to kill victim with `SIGKILL`. Put victim back into `QUEUED`.

### `src/scheduler/quota.c` & `include/scheduler/quota.h`
- Compute total active cluster cores.
- If a user holds > 50% of cores and another user with `QUEUED` jobs is <= 50%, skip the first user's job.

### `src/scheduler/cron.c` & `include/scheduler/cron.h`
- Table of cron templates (template ID, interval, command, params, last run timestamp).
- Evaluated on 1s scheduler tick to spawn fresh job instances into the queue.

### `src/scheduler/cache_map.c` & `include/scheduler/cache_map.h`
- Map of `worker_id -> set of sha1_hashes`.
- Integrates with `sched_policy.c` to favor workers that already have the executable cached.

### `src/scheduler/checkpoint_store.c` & `include/scheduler/checkpoint_store.h`
- In-memory store of latest checkpoint blob per job.
- Handles `migrate <job_id>` command: instructs worker to send `SIGTERM`, waits, moves job to `QUEUED` with exclusion of the source worker.

---

## 3. Milestones Execution Plan
- **Milestone 1**: Implement `job_queue.c`, `job_table.c`, basic FIFO and PRIORITY ordering in `sched_policy.c`.
- **Milestone 2**: Implement `load_balance.c`, worker failure rescue logic in `job_table.c`.
- **Milestone 3**: Implement `dependencies.c`, `preempt.c`, `quota.c`, `cron.c`, `cache_map.c`.
- **Milestone 4**: Implement `checkpoint_store.c` and migration exclusion rules.

---

## 4. Interfaces & Contracts with Teammates
- **With Member 2 (Network/Server)**:
  - Member 2's `client_handler.c` calls your `job_queue_push()`, `cron_add_template()`, `job_table_get_status()`.
  - Member 2's `worker_table.c` invokes your `job_table_rescue()` when a worker turns `DEAD`.
  - Your `sched_policy_tick()` tells Member 2 which worker socket to dispatch the job and binary/checkpoint to.
- **With Member 1 (Worker)**:
  - Your preemption and migration decisions produce assignment/kill commands that Member 1's worker processes execute.