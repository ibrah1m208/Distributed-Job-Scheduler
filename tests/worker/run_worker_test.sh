#!/bin/sh
# Worker-only test kit. Run from the repo ROOT after `make worker`:
#     sudo sh tests/worker/run_worker_test.sh        (sudo => privilege drop to 'nobody' is exercised)
# Needs: gcc, python3, ./worker. Takes ~25 s. Uses port 19191 (override: PORT=xxxx).
PORT=${PORT:-19191}
HERE=tests/worker; BIN=$HERE/bin; CACHE=$(mktemp -d); LOGS=$(mktemp -d)
[ -x ./worker ] || { echo "run 'make worker' first (from the repo root)"; exit 1; }
mkdir -p $BIN
for p in loop segv hog ckpt; do gcc -o $BIN/$p $HERE/$p.c || exit 1; done
HDRS="include/common/proto.h include/common/proto_ext.h"
timeout 60 python3 -u $HERE/fake_scheduler.py $PORT $CACHE $BIN $HDRS > $LOGS/sched.log 2>&1 &
sleep 1.5
# the worker looks for jobs' PATH commands in $PATH; 'drain' is typed 19 s in, like an operator would
(sleep 19; echo drain) | OSN_CACHE_DIR=$CACHE timeout 50 ./worker 127.0.0.1 $PORT -cores 2 -ram 1024 -gpu 1 > $LOGS/worker.log 2>&1
echo "worker exit code: $?" >> $LOGS/worker.log
wait
echo "================ SCHEDULER SIDE (what the scheduler received) ================"; cat $LOGS/sched.log
echo; echo "================ WORKER LOG ================"; cat $LOGS/worker.log
echo; echo "leftover job dirs (should be none):"; ls -d /tmp/osn_job_* 2>/dev/null || echo "  none"
echo "zombies (should be none):"; ps -eo stat,cmd | grep '^Z' | grep -v grep || echo "  none"
rm -rf $CACHE
