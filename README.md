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
./worker <scheduler-ip> <scheduler-port>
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
./worker 127.0.0.1 8080

# Connect a Client
./client 127.0.0.1 8080

```

---

## Test

```shell
make test
```

---

## Clean

```shell
make clean
```
