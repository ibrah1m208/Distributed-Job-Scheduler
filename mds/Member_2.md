# Member 2: Client, Networking & Scheduler Server Infrastructure

**Primary Ownership**:
- `include/client/*` (all 4 header files)
- `src/client/*` (all 5 source files)
- `include/common/proto.h`
- `include/common/net.h`, `src/common/net.c`
- `include/common/discovery.h`, `src/common/discovery.c`
- `include/common/log.h`, `src/common/log.c`
- Scheduler Connection Infrastructure:
  - `include/scheduler/server.h`, `src/scheduler/server.c`
  - `include/scheduler/client_handler.h`, `src/scheduler/client_handler.c`
  - `include/scheduler/worker_handler.h`, `src/scheduler/worker_handler.c`
  - `include/scheduler/heartbeat.h`, `src/scheduler/heartbeat.c`
  - `include/scheduler/worker_table.h`, `src/scheduler/worker_table.c`
  - `include/scheduler/log_buffer.h`, `src/scheduler/log_buffer.c`
  - `src/scheduler/main.c`

---

## 1. Assigned Sections & Marks (130 Marks)
- **Section 2A: Scheduler Startup & CLI (5 Marks)**: Argument parsing (`./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]`), main initialization.
- **Section 2C: UDP Discovery Mechanism (10 Marks)**: UDP broadcast on discovery port, 2s timeout with 3 retries, scheduler responder with `SO_REUSEADDR`/`SO_REUSEPORT`, fallback handling.
- **Section 3: Client Login & CLI Interface (25 Marks)**: Username validation (1-31 alphanumeric chars, `_`, `-`), interactive `client>` prompt, multi-connection login support, command parser for `nodes`, `submit`, `status`, `logs`, `cancel`, `migrate`, `crons`, `cancel-cron`.
- **Section 3: Client Asynchronous Event Loop (Covered in Sec 3)**: Non-blocking client terminal handling using `poll()` over `stdin` and TCP socket to display scheduler `[Event]` lines without disrupting user typing.
- **Section 4A: Scheduler Concurrency Model (30 Marks)**: Server event/thread loop, client reader threads, worker connection handlers, non-blocking query responses for `status` and `nodes`.
- **Section 4C: Worker Heartbeat & Failure Detection (20 Marks)**: 2s worker heartbeat reception, consecutive miss counter (1 miss -> `SUSPECTED`, 3 misses (~6s) -> `DEAD`), worker table state synchronization.
- **Section 6: Streaming Logs Pipeline (20 Marks)**: Real-time forwarding of worker output to attached clients, `logs <job_id> -f` follow mode with clean Ctrl+C detach, circular 64KB log buffer per job in scheduler memory.
- **Section 7: Centralized Logging (10 Marks)**: Universal `log_line()` function with `[HH:MM:SS] [TAG]` formatting, logging all state transitions across scheduler and workers.

---

## 2. File-by-File Breakdown

### `include/common/proto.h`
- Define protocol messages, headers, payload types, enums for `job_state_t` (`QUEUED`, `RUNNING`, `COMPLETED`, `FAILED`, `CANCELLED`, `WAITING`, `LOST`, `FAILED_PERMANENT`) and `worker_state_t` (`ALIVE`, `SUSPECTED`, `DEAD`, `DRAINING`).

### `src/common/net.c` & `include/common/net.h`
- Socket creation, connection wrappers, robust buffered reading/writing (`send_all`, `recv_exact`).

### `src/common/discovery.c` & `include/common/discovery.h`
- Worker/Client UDP broadcast requester with timeout and retry logic.
- Scheduler UDP discovery responder replying with primary TCP IP and port.

### `src/common/log.c` & `include/common/log.h`
- Thread-safe `log_line(const char *tag, const char *fmt, ...)` emitting `[HH:MM:SS] [TAG] message`.

### `src/client/*`
- `login.c`: Command line `-user` or interactive prompt; username validation.
- `commands.c`: Parse user input strings into protocol command packets.
- `events.c`: Async listener for `[Event]` notifications from scheduler.
- `follow.c`: Handle `logs <id> -f` stream, capture SIGINT to restore prompt without killing client.
- `main.c`: Client entry point, discovery fallback flow, main `poll()` loop over `stdin` and scheduler socket.

### `src/scheduler/server.c`, `client_handler.c`, `worker_handler.c`
- `server.c`: Main TCP server socket listening on port. Spawns threads or runs poll loop.
- `client_handler.c`: Dedicated thread per client connection; processes queries (`status`, `nodes`) instantly without locking the scheduling algorithm.
- `worker_handler.c`: Handles incoming worker TCP packets (registration, telemetry, output streams, checkpoints).

### `src/scheduler/worker_table.c` & `heartbeat.c`
- Maintain synchronized array/hash-map of connected workers and capacities.
- Background ticker running every 1s: checks last heartbeat timestamp. Marks worker `SUSPECTED` at 2s, `DEAD` at 6s. If worker becomes `DEAD`, calls Member 3's rescue function.

### `src/scheduler/log_buffer.c` & `include/scheduler/log_buffer.h`
- In-memory circular buffer storing up to 64KB per job for immediate inspection via `logs <id>`.
- Fan-out live output chunks to any client currently attached in `-f` follow mode.

---

## 3. Milestones Execution Plan
- **Milestone 1**: Implement `proto.h`, `net.c`, `discovery.c`, `log.c`, client login + CLI prompt, `server.c`, `worker_table.c`. Connect client and worker to scheduler.
- **Milestone 2**: Implement `log_buffer.c`, `follow.c`, worker heartbeat tracker (ALIVE/SUSPECTED/DEAD), client async `[Event]` notifications.
- **Milestone 3 & 4**: Wire client commands for advanced features (`migrate`, `crons`, `cancel-cron`) to Member 3's backend routines.

---

## 4. Interfaces & Contracts with Teammates
- **With Member 1 (Worker)**: Ensure `proto.h` defines exact binary transfer packet formats and heartbeat telemetry fields.
- **With Member 3 (Scheduler Logic)**:
  - When a job is submitted by a client in `client_handler.c`, invoke `job_queue_push(queue, new_job)` written by Member 3.
  - When worker heartbeat changes a worker to `DEAD`, invoke `job_table_rescue_worker_jobs(worker_id)` written by Member 3.
  - Forward scheduling assignment decisions to the selected worker socket.