# Job Scheduler - OSN Course Project

Developed a distributed job scheduler with 2 others for a course project on Operating Systems and Networks. The architecture consists of one central scheduler, multiple worker nodes, and multiple clients. Supports submitting and running binaries across workers with FIFO or PRIORITY scheduling, resource-aware placement (CPU cores, RAM, GPU), per-job resource isolation (`RLIMIT_AS`, `RLIMIT_CPU`, `RLIMIT_NPROC`), heartbeat monitoring with automatic job rescue/requeueing, cron scheduling, job dependencies, live log streaming (`logs -f`), and job migration. Built completely in C using the POSIX socket and thread (`pthread`) APIs.

---
## Team - Operating Table
- Saseeth Srilok Majeti 2025117009
- Mohammed Ibrahim Bin Faisal 2025117012
- Harry Aadith 2025117015
---

## Requirements

- GCC and GNU Make
- Paitience and Faith

---

## Build

```shell
# build all the executables at once
make all

# build the binaries individually
make scheduler
make worker
make client
```

---

## Run

**Step 1 - Start Scheduler**
```shell
./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]
```
**Step 2 - Start one (or more) worker(s)**
```shell
./worker [<scheduler-ip> <scheduler-port>] -cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]
```
**Connect a client:**
```shell
./client <scheduler-ip> <scheduler-port>
```

**Example**
```shell
# Start Scheduler
./scheduler 8080 PRIORITY
# ./scheduler 8080 FIFO -discovery-port 9999


# Start one worker
./worker 127.0.0.1 8080 -cores 4 -ram 2048

# Connect a Client
./client 127.0.0.1 8080

```

---

## Client Commands

Once connected and logged in, the client supports the following interactive commands:

- `submit <binary> [-cores <n>] [-ram <MB>] [-gpu <n>] [-prio <n>] [-timeout <s>] [-after <job_id>] [-cron "<expr>"]` — Submit a binary for execution with optional resource requirements, priority, deadline, dependency, or cron schedule.
- `status <job_id>` — Show the current state, assigned worker, and exit status of a job.
- `nodes` — List all connected worker nodes, their advertised resources, load, and status.
- `logs <job_id> [-f]` — Fetch job output, or stream live logs with `-f` (press `Ctrl+C` to detach).
- `cancel <job_id>` — Cancel a queued or running job (owner only).
- `migrate <job_id> <worker_id>` — Migrate a job to another worker (owner only).
- `crons` — List active cron jobs.
- `cancel-cron <cron_id>` — Cancel a scheduled cron job (owner only).

---

## Test

```shell
# Run all C unit test suites
make test

# Or run individual test suites
make test-core
make test-worker-table
make test-heartbeat
make test-worker-handler
make test-client-handler

# Worker end-to-end test against fake_scheduler.py (~65s)
make worker
sudo sh tests/worker/run_worker_test.sh
```

---

## Clean

```shell
# Remove all build artifacts and test binaries
make clean

# Remove only compiled test binaries
make clean-tests
```

## Design Choices

- **Concurrency model: thread per connection**
  - Each accepted socket gets its own thread. It reads the hello, then serves that worker or client for the rest of the connection.
  - Background threads: scheduler ticker (a pass plus the cron check every 1 s, or at once when an event wakes it through a condition variable), heartbeat monitor (every 0.5 s), discovery responder (UDP).
  - Shared state (job table, job queue, worker table, cache map, checkpoints) is guarded by mutexes. A scheduling pass picks workers under the job-table lock, then sends binaries after releasing it, so `status` and `nodes` never wait behind a transfer.
- **Bounded job queue** of 1024. A full queue answers `QUEUE_FULL`; jobs requeued by the scheduler itself (rescue, preemption) are never dropped.
- **Binary transfer** in 64 KB chunks over the existing TCP connection (plain `read()`/`write()`, no `sendfile()`), keyed by SHA-1 for the worker cache.
- **Worker tiebreak**: idle > binary cached > lower CPU % > fewer jobs > lower worker ID. Every choice is logged with its reason.
- **Duplicate usernames**: two clients with the same name both stay logged in, each on its own connection.
- **Job isolation**: each job runs in `/tmp/osn_job_<id>` with `RLIMIT_AS`, `RLIMIT_CPU`, `RLIMIT_NPROC` and a wall-clock deadline, and dies with its worker (`PR_SET_PDEATHSIG`).

## Changed Defaults

Values that are our own pick, or differ slightly from the requirements:

| Setting | Value | Why |
|---|---|---|
| Heartbeat grace | 0.5 s (SUSPECTED ~2.5 s, DEAD ~6.5 s) | A heartbeat a few ms late must not flip a healthy worker to SUSPECTED |
| `RLIMIT_NPROC` | 64 | Suggested starting point |
| Worker send timeout | 10 s | A stuck worker socket can't block the scheduler; the worker is dropped |
| Client send timeout | 2 s | Same, for a client that stops reading |
| Client reconnect | 5 attempts, then exits (~34 s) | no limit provided |
| Worker reconnect | every 2 s, forever (after the first connect) | Keeps the cluster up across a scheduler restart |
| Worker `-cores` / `-ram` | clamped to the machine's real cores / RAM | Can't advertise what isn't there |
| Hello timeout | 300 s | A new connection must send its hello (login or register) within 300 s or it is dropped. Long, because the client connects before the user types a username |

Unchanged defaults: discovery port 9999, heartbeat 2 s, 3 attempts per job, cache 512 MB (`OSN_CACHE_SIZE_MB`).

## Assumptions

- Linux or macOS, IPv4 only, all machines on one LAN where UDP broadcast works.
- The worker drops jobs to `nobody` only when run as root (`sudo`); otherwise jobs run as the user who started the worker.
- One shared `nobody` user for all jobs, so `RLIMIT_NPROC` is shared by every job on a worker.
- The scheduler must be able to read the submitted binary. A path the client can't find is forwarded and resolved on the scheduler's machine.
- Job visibility: Requirements only limit `[Event]` messages to the job's owner. So any client can run `status`, `logs` and `crons` on any user's jobs, but only the owner (same username) can `cancel`, `migrate` or `cancel-cron` them. There are no passwords, so this owner check stops accidents, not impersonation.
- `submit` takes no program arguments (Requirements defines `submit <binary> <flags>` only).
