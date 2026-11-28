# Worker-only test kit

Runs your worker against a fake scheduler (no real scheduler needed). From the repo ROOT:

    make worker
    sudo sh tests/worker/run_worker_test.sh        # ~65 s. sudo => the privilege drop to 'nobody' is exercised

Needs: gcc, python3, ./worker. Port 19191 (override with PORT=xxxx).

It prints what the scheduler received (ls output, hog / segfault / exit-127 / timeout diagnoses, cancel, migrate,
preempt, checkpoint restore + forwarding, cached binary, NEED_BINARY, heartbeat telemetry, DRAIN), then the worker log,
leftover /tmp/osn_job_* dirs and zombies.

Message type numbers are read from include/common/proto.h (and proto_ext.h if it still exists). If a name was
renamed, the script says which; edit the WANT table in fake_scheduler.py.

Good run: ckpt prints `uid=65534` and `restored: step 9`; last lines show `<< DRAIN` and `worker exit code: 0`;
no leftover job dirs, no zombies. Do not commit tests/worker/bin/ (created by the script).
