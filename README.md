# Distributed Cluster Job Scheduler & Resource Manager

A fault-tolerant, distributed job scheduling and resource management system built in C using the POSIX socket and thread (`pthread`) APIs for an **Operating Systems and Networks (OSN)** course project.

The system consists of a **central scheduler**, **multiple worker nodes**, and **multiple interactive clients**—supporting resource-aware job placement, FIFO/PRIORITY scheduling, per-job sandboxed isolation, heartbeat-based failure recovery, live log streaming, cron scheduling, job dependencies, and live job migration.

---

## Table of Contents

- [Architecture](#architecture)
- [Key Features](#key-features)
- [Team — Operating Table](#team--operating-table)
- [Getting Started](#getting-started)
  - [Requirements](#requirements)
  - [Build](#build)
  - [Run](#run)
  - [Quick Example](#quick-example)
- [Client Command Reference](#client-command-reference)
- [Testing & Cleanup](#testing--cleanup)
- [Design Choices](#design-choices)
- [Configuration & Changed Defaults](#configuration--changed-defaults)
- [Assumptions](#assumptions)

---

## Architecture

```mermaid
flowchart LR
    C1["Client 1"] <-->|"TCP (submit, status, logs)"| S["Central Scheduler"]
    C2["Client 2"] <-->|"TCP (submit, status, logs)"| S
    S <-->|"TCP (binary transfer, heartbeats, telemetry)"| W1["Worker 1<br/>(cores, RAM, GPU)"]
    S <-->|"TCP (binary transfer, heartbeats, telemetry)"| W2["Worker 2<br/>(cores, RAM, GPU)"]
    S -.->|"UDP Broadcast Discovery (port 9999)"| W1
    S -.->|"UDP Broadcast Discovery (port 9999)"| W2
```

- **Central Scheduler (`scheduler`)**: Manages the job queue, worker table, SHA-1 binary cache map, cron schedules, dependency graph, and heartbeat monitoring.
- **Worker Nodes (`worker`)**: Advertise available CPU cores, RAM, and GPUs; cache binaries locally; execute jobs in isolated workspaces; and report telemetry and logs back to the scheduler.
- **Clients (`client`)**: Interactive CLI for submitting binaries, querying cluster/job state, streaming logs, and managing running or scheduled jobs.

---

## Key Features

- **Scheduling & Resource Placement**
  - Supports **FIFO** and **PRIORITY** scheduling policies.
  - Resource-aware placement matching job requirements (`-cores`, `-ram`, `-gpu`) against worker capacity.
  - Deterministic worker tie-breaking: `idle > binary cached > lower CPU % > fewer jobs > lower worker ID`.
  - Preemption and load balancing support across workers.
- **Fault Tolerance & Lifecycle**
  - Periodic worker heartbeats with automatic `SUSPECTED` / `DEAD` detection and job rescue/requeueing (up to 3 attempts).
  - Automatic worker reconnection across scheduler restarts.
  - Live job migration (`migrate`) between worker nodes.
- **Execution & Isolation**
  - Each job runs in an isolated `/tmp/osn_job_<id>` directory with `RLIMIT_AS`, `RLIMIT_CPU`, `RLIMIT_NPROC`, and wall-clock deadlines.
  - Child processes automatically terminate if the parent worker exits (`PR_SET_PDEATHSIG`).
  - SHA-1 keyed local binary cache on workers (512 MB default) to avoid redundant 64 KB-chunked TCP transfers.
- **Observability & Control**
  - Real-time log streaming (`logs <job_id> -f`) with `Ctrl+C` detach.
  - Cron-based recurring jobs (`-cron`) and job dependency chains (`-after <job_id>`).
  - Optional UDP broadcast discovery so workers can locate the scheduler without a hardcoded IP/port.

---

## Team — Operating Table

- **Saseeth Srilok Majeti**
- **Mohammed Ibrahim Bin Faisal**
- **Harry Aadith**

---

## Getting Started

### Requirements

- **GCC** and **GNU Make**
- Linux or macOS (IPv4 LAN)

### Build

```shell
# Build all executables (scheduler, worker, client)
make all

# Or build binaries individually
make scheduler
make worker
make client
```

### Run

**1. Start the Scheduler**
```shell
./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]
```

**2. Start one or more Workers**
```shell
./worker [<scheduler-ip> <scheduler-port>] -cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]
```

**3. Connect a Client**
```shell
./client <scheduler-ip> <scheduler-port>
```

### Quick Example

```shell
# Terminal 1 — Start Scheduler with PRIORITY scheduling
./scheduler 8080 PRIORITY
# (Optional) With custom UDP discovery port:
# ./scheduler 8080 FIFO -discovery-port 9999

# Terminal 2 — Start a Worker (4 cores, 2048 MB RAM)
./worker 127.0.0.1 8080 -cores 4 -ram 2048

# Terminal 3 — Connect a Client
./client 127.0.0.1 8080
```

---

## Client Command Reference

Once connected and logged in, the client provides an interactive prompt with the following commands:

| Command | Description |
|---|---|
| `submit <binary> [-cores <n>] [-ram <MB>] [-gpu <n>] [-prio <n>] [-timeout <s>] [-after <job_id>] [-cron "<expr>"]` | Submit a binary with optional resource requirements, priority, timeout, dependency, or cron schedule. |
| `status <job_id>` | Display current state, assigned worker, and exit status of a job. |
| `nodes` | List all connected workers, advertised resources, current load, and health status. |
| `logs <job_id> [-f]` | Fetch job output, or stream live logs with `-f` (`Ctrl+C` to detach). |
| `cancel <job_id>` | Cancel a queued or running job *(owner only)*. |
| `migrate <job_id> <worker_id>` | Migrate a job to another worker *(owner only)*. |
| `crons` | List all active scheduled cron jobs. |
| `cancel-cron <cron_id>` | Cancel a scheduled cron job *(owner only)*. |

---

## Testing & Cleanup

```shell
# Run all C unit test suites
make test

# Run individual test suites
make test-core
make test-worker-table
make test-heartbeat
make test-worker-handler
make test-client-handler

# Worker end-to-end test against fake_scheduler.py (~65s)
make worker
sudo sh tests/worker/run_worker_test.sh
```

```shell
# Remove all build artifacts and test binaries
make clean

# Remove only compiled test binaries
make clean-tests
```

---

## Design Choices

- **Thread-per-connection concurrency**: Each accepted socket is handled by a dedicated `pthread` for the lifetime of the connection. Background threads manage the scheduler ticker (1 s interval + condition-variable wakeups), heartbeat monitor (0.5 s interval), and UDP discovery responder.
- **Lock-aware scheduling**: Shared state (job table, job queue, worker table, cache map, checkpoints) is protected by mutexes. Scheduling passes select workers under the job-table lock, then release it before transferring binaries so `status` and `nodes` queries never block behind file transfers.
- **Bounded job queue**: Capacity of `1024`. New submissions receive `QUEUE_FULL` when full; internally requeued jobs (from rescue or preemption) are never dropped.
- **Chunked binary transfer**: Binaries are transferred in 64 KB chunks over existing TCP connections (`read()`/`write()`) and indexed by SHA-1 in the worker cache.
- **Duplicate usernames**: Multiple clients logging in with the same username remain connected concurrently on separate connections.

---

## Configuration & Changed Defaults

Values chosen or adjusted beyond baseline specifications:

| Setting | Value | Rationale |
|---|---|---|
| Heartbeat grace | `0.5 s` (`SUSPECTED` ~2.5 s, `DEAD` ~6.5 s) | Prevents a slightly delayed heartbeat from falsely flagging a healthy worker |
| `RLIMIT_NPROC` | `64` | Safe default process cap per job |
| Worker send timeout | `10 s` | Prevents a stalled worker socket from blocking the scheduler |
| Client send timeout | `2 s` | Prevents a non-reading client from blocking the scheduler |
| Client reconnect | `5` attempts (~34 s), then exits | Bounded retry window for client disconnects |
| Worker reconnect | Every `2 s`, indefinitely (after initial connect) | Keeps the cluster intact across scheduler restarts |
| Worker `-cores` / `-ram` | Clamped to host machine hardware | Prevents advertising unavailable resources |
| Hello timeout | `300 s` | Allows time for interactive login after TCP connection |

**Standard defaults**: UDP discovery port `9999`, heartbeat interval `2 s`, max `3` attempts per job, worker binary cache `512 MB` (`OSN_CACHE_SIZE_MB`).

---

## Assumptions

- Target platforms are **Linux or macOS** over **IPv4** on a LAN supporting UDP broadcast.
- Workers drop job privileges to `nobody` only when started as root (`sudo`); otherwise, jobs run under the launching user. All `nobody` jobs share `RLIMIT_NPROC`.
- Submitted binaries must be readable by the scheduler (if a path is not found on the client, it is forwarded and resolved on the scheduler's filesystem).
- **Job visibility**: Any connected client may inspect `status`, `logs`, and `crons`, while mutating actions (`cancel`, `migrate`, `cancel-cron`) require matching the job owner's username (lightweight ownership guard without passwords).
- `submit` accepts `<binary> <flags>` without forwarding arbitrary program arguments.
