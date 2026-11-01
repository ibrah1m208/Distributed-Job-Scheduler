# Member 1: Worker Node & Process Execution Specialist

**Primary Ownership**:
- `include/worker/*` (all 10 header files)
- `src/worker/*` (all 11 source files)
- `include/common/sha1.h`, `src/common/sha1.c`
- `include/common/util.h`, `src/common/util.c`

---

## 1. Assigned Sections & Marks (130 Marks)
- **Section 2B: Worker Lifecycle & CLI (10 Marks)**: Hardware clamping (`sysconf`, `sysctl`), registration handshake, dynamic worker ID tracking.
- **Section 5A: Job Isolation & Resource Limiting (30 Marks)**: Working dir `/tmp/osn_job_<id>`, dummy user privilege drop (`nobody`), `setrlimit` (RLIMIT_CPU, RLIMIT_AS, RLIMIT_NPROC), wall-clock timer, macOS RSS memory monitor.
- **Section 5B: Output Redirection & Periodic Capture (10 Marks)**: Redirect `stdout`/`stderr` to `output.log`, 500ms incremental reader buffer to scheduler.
- **Section 5C: Job Cancellation (Worker Side) (5 Marks)**: Process termination via `SIGKILL`, process reaping with `waitpid()`, zombie prevention.
- **Section 5D: Live Resource Telemetry (10 Marks)**: Real-time RSS RAM, page faults, and CPU time collection via Linux `/proc/<pid>/stat(m)` and macOS `proc_pidinfo()`.
- **Section 5E: Crash Diagnosis (10 Marks)**: Parse `waitpid()` status codes (`WIFEXITED`, `WIFSIGNALED`), diagnose exit 127, segfaults, timeouts, and cancellations.
- **Section 9: Graceful Worker Draining (10 Marks)**: Handle `drain` command on stdin and `SIGINT` (Ctrl+C), reject new assignments, complete existing jobs, clean shutdown.
- **Section 13: Worker Executable Cache (20 Marks)**: Cache storage in `cache/` by hash, SHA-1 file hashing, LRU eviction algorithm respecting `OSN_CACHE_SIZE_MB`.
- **Section 14: Worker Checkpoint Polling & Resume (15 Marks)**: Export `OSN_CHECKPOINT_DIR`, poll `$OSN_CHECKPOINT_DIR/state` every 500ms via `stat()`, forward checkpoints to scheduler, deliver checkpoint on job resume, handle migration signals (`SIGTERM` -> 2s -> `SIGKILL`).

---

## 2. File-by-File Breakdown

### `src/worker/limits.c` & `include/worker/limits.h`
- Implement `apply_job_limits(int job_id, int ram_mb, int time_sec)`:
  - Create `/tmp/osn_job_<id>` and `chdir()` into it.
  - Drop privileges to `nobody` via `getpwnam()`, `setgid()`, `setuid()`. If not root, warn and skip cleanly.
  - Set `setrlimit(RLIMIT_CPU, &r_cpu)` and `setrlimit(RLIMIT_AS, &r_as)`.
  - Set `setrlimit(RLIMIT_NPROC, &r_nproc)` with a cap of 64.
- Implement wall-clock watchdog thread or timer: sends `SIGKILL` after `time_sec` elapsed real time.

### `src/worker/job_runner.c` & `include/worker/job_runner.h`
- Fork child process, redirect descriptors 1 and 2 to `output.log`.
- Handle PATH lookups vs cached binary execution.
- Monitor active jobs, reap children with `waitpid(WNOHANG)`.
- Coordinate cleanup of `/tmp/osn_job_<id>` after job finishes.

### `src/worker/output.c` & `include/worker/output.h`
- Background thread reading new bytes from `/tmp/osn_job_<id>/output.log` every ~500ms.
- Send incremental log chunks to scheduler over TCP.
- Flush remaining log data when job finishes.

### `src/worker/telemetry.c` & `include/worker/telemetry.h`
- Linux: Read `/proc/<pid>/stat` (CPU time) and `/proc/<pid>/statm` (RSS memory pages).
- macOS: Call `proc_pidinfo(pid, PROC_PIDTASKINFO, ...)` for memory and time counters.
- Package telemetry into worker heartbeat payloads.

### `src/worker/diagnose.c` & `include/worker/diagnose.h`
- Translate wait status:
  - Exit 127: "Exited with code 127 (command not found)"
  - Signal 11: "Terminated by signal 11 (SIGSEGV Segmentation Fault)"
  - Signal 8: "Terminated by signal 8 (SIGFPE Floating Point Exception)"
  - Timeout: "Wall-clock timeout exceeded (<time>s limit)"

### `src/worker/drain.c` & `include/worker/drain.h`
- Stdin reader watching for `drain` and signal handler catching `SIGINT`.
- Transition worker state to `DRAINING`, notify scheduler, wait for running child count to reach 0, then exit.

### `src/worker/cache.c` & `include/worker/cache.h`
- Read `OSN_CACHE_SIZE_MB` (default 512MB).
- Maintain local index of cached binaries keyed by SHA-1 hash.
- Implement LRU eviction when incoming binary pushes directory over limit, skipping currently running jobs and the newest binary.

### `src/worker/checkpoint.c` & `include/worker/checkpoint.h`
- Create `/tmp/osn_job_<id>/checkpoint/` chowned to `nobody`. Set `OSN_CHECKPOINT_DIR`.
- Background loop polling `stat()` on `$OSN_CHECKPOINT_DIR/state` every 500ms. If mtime increases, read file and transmit to scheduler.
- On job migration command: Send `SIGTERM`, sleep 2s, send `SIGKILL`.

### `src/worker/register.c`, `src/worker/heartbeat.c`, `src/worker/main.c`
- Worker CLI argument parser (`-cores`, `-ram`, `-gpu`, `-discovery-port`).
- Clamp cores to `sysconf(_SC_NPROCESSORS_ONLN)` and RAM to `sysconf(_SC_PHYS_PAGES) * sysconf(_SC_PAGESIZE)`.
- Connect to scheduler, register, receive ID, initiate heartbeat interval (2s).

---

## 3. Milestones Execution Plan
- **Milestone 1**: Implement `limits.c`, `job_runner.c`, `output.c`, `register.c`, `main.c`. Run a basic job and capture output.
- **Milestone 2**: Implement `telemetry.c`, `diagnose.c`, `drain.c`, heartbeat telemetry updates, job cancellation via `SIGKILL`.
- **Milestone 3**: Implement `cache.c` (LRU file caching and eviction).
- **Milestone 4**: Implement `checkpoint.c` (stat polling, migration signals).

---

## 4. Interfaces & Contracts with Teammates
- **With Member 2 (Networking)**: Call `net_send_msg()` and `net_recv_msg()` from `common/net.h` for communication with the scheduler. Provide worker heartbeat telemetry struct for serialization into `common/proto.h`.
- **With Member 3 (Scheduler Logic)**: Rely on scheduler sending `JOB_ASSIGN`, `JOB_CANCEL`, `BINARY_PAYLOAD`, `CHECKPOINT_RESTORE` messages.