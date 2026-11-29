# Job Scheduler - OSN Course Project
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