#!/usr/bin/env python3
"""Fake scheduler for testing ONLY the worker (Member 1). Speaks the real wire format.
usage: fake_scheduler.py <port> <cache_dir> <bin_dir> <proto.h> [more headers...]
Message type numbers are read from the header(s) so it follows whatever the team put in proto.h."""
import re, socket, struct, sys, threading, time, hashlib, os
port, cache_dir, bin_dir, *hdrs = sys.argv[1:]
num = {}
for h in hdrs:
    if os.path.exists(h):
        for n, v in re.findall(r'\b(MSG_[A-Z_]+)\s*=\s*(\d+)', open(h).read()): num[n] = int(v)
WANT = {'HELLO':'MSG_HELLO_WORKER','ACK':'MSG_REGISTER_ACK','HB':'MSG_HEARTBEAT','ASSIGN':'MSG_JOB_ASSIGN',
 'CHUNK':'MSG_JOB_BINARY_CHUNK','OUTPUT':'MSG_JOB_OUTPUT','FINISHED':'MSG_JOB_FINISHED','KILL':'MSG_JOB_KILL',
 'CACHED':'MSG_JOB_BINARY_CACHED','PREEMPT':'MSG_JOB_PREEMPT','MIGRATE':'MSG_JOB_MIGRATE',
 'CKPT_RESTORE':'MSG_CHECKPOINT_RESTORE','DRAIN':'MSG_DRAIN','STATS':'MSG_JOB_STATS','STOPPED':'MSG_JOB_STOPPED',
 'CACHE_REPORT':'MSG_CACHE_REPORT','NEED':'MSG_NEED_BINARY','CKPT':'MSG_CHECKPOINT'}
missing = [v for v in WANT.values() if v not in num]
if missing: sys.exit("These message names are not in the header(s): %s\n(edit WANT in this script if they were renamed)" % missing)
T = {k: num[v] for k, v in WANT.items()}; NAME = {v: k for k, v in T.items()}
MAGIC = 0x44434331
srv = socket.socket(); srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(('127.0.0.1', int(port))); srv.listen(1); srv.settimeout(20)
print("fake scheduler listening on", port, flush=True)
c, _ = srv.accept(); lock = threading.Lock()
def send(t, p=b''):
    with lock: c.sendall(struct.pack('>IHHI', MAGIC, T[t], 0, len(p)) + p)
def rx(n):
    b = b''
    while len(b) < n:
        d = c.recv(n - len(b))
        if not d: raise EOFError
        b += d
    return b
cstr = lambda b: b.split(b'\0')[0].decode(errors='replace')
bins = {}
for n in ('loop', 'ckpt', 'segv', 'hog'): bins[n] = open(os.path.join(bin_dir, n), 'rb').read()
sha = {n: hashlib.sha1(d).hexdigest() for n, d in bins.items()}
need = []; done = threading.Event()
def assign(job, name, tsec, mode, ram=512, attempt=1):       # mode: path | send | cached
    size = len(bins[name]) if mode == 'send' else 0
    send('ASSIGN', struct.pack('>II256sBQII', job, attempt, name.encode(), 1 if mode == 'path' else 0, size, ram, tsec))
    if mode == 'send':
        h = len(bins[name]) // 2; send('CHUNK', bins[name][:h]); send('CHUNK', bins[name][h:])   # 2 chunks
    if mode == 'cached': send('CACHED', struct.pack('>I41s', job, sha[name].encode()))
hb = [0]; tel = [False]
def reader():
    try:
        while True:
            m, t, _, l = struct.unpack('>IHHI', rx(12)); p = rx(l) if l else b''; n = NAME.get(t, str(t))
            if n == 'HB':
                hb[0] += 1
                cnt = (l - 8) // 36
                if hb[0] == 1: print("<< HEARTBEAT load=%d jobs=%d telemetry_entries=%d" % (*struct.unpack('>II', p[:8]), cnt))
                if cnt > 0 and not tel[0]:          # first heartbeat that carries per-job telemetry (Section 5D)
                    tel[0] = True; j, rss, peak, flt, cpu = struct.unpack('>IQQQQ', p[8:44])
                    print("<< HEARTBEAT with telemetry: job %d rss=%dKB peak=%dKB faults=%d cpu=%dms" % (j, rss, peak, flt, cpu))
            elif n == 'OUTPUT': j, s = struct.unpack('>IB', p[:5]); print("<< OUTPUT job %d: %r" % (j, p[5:].decode(errors='replace')))
            elif n == 'FINISHED': j, e, s, r = struct.unpack('>Iii128s', p); print("<< FINISHED job %d exit=%d sig=%d reason=%r" % (j, e, s, cstr(r)))
            elif n == 'STOPPED': j, k, r = struct.unpack('>II128s', p); print("<< STOPPED job %d kind=%d(1=cancel 2=preempt 3=migrate 4=reject) %r" % (j, k, cstr(r)))
            elif n == 'STATS': j, a, b, cc = struct.unpack('>IQQQ', p); print("<< STATS job %d peak=%dKB cpu=%dms faults=%d" % (j, a, b, cc))
            elif n == 'CACHE_REPORT': k = struct.unpack('>I', p[:4])[0]; print("<< CACHE_REPORT count=%d" % k)
            elif n == 'CKPT': j, s, ln = struct.unpack('>III', p[:12]); print("<< CHECKPOINT job %d #%d %r" % (j, s, p[12:12+ln]))
            elif n == 'NEED': j, s = struct.unpack('>I41s', p); print("<< NEED_BINARY job %d -> resending" % j); need.append(j)
            elif n == 'DRAIN': print("<< DRAIN (worker is draining)"); done.set()
            else: print("<<", n, l)
    except EOFError: print("-- worker closed the connection"); done.set()
m, t, _, l = struct.unpack('>IHHI', rx(12)); p = rx(l)
print(">> HELLO_WORKER cores=%d ram=%d gpus=%d" % struct.unpack('>III', p))
send('ACK', struct.pack('>I', 1001))
threading.Thread(target=reader, daemon=True).start()       # start AFTER the handshake
def step(msg, s): time.sleep(s); print(">>", msg, flush=True)
step("job1: PATH command 'ls'", .5);                              assign(1, 'ls', 5, 'path')
step("job8: memory hog, -ram 64 (expect malloc failure)", .2);    assign(8, 'hog', 5, 'send', ram=64)
step("job9: segfault (expect SIGSEGV diagnosis)", .3);            assign(9, 'segv', 5, 'send')
step("job10: nonexistent command (expect exit 127)", .3);         assign(10, 'definitely_not_a_command', 5, 'path')
step("job2: infinite loop, 2 s limit (expect timeout)", .5);      assign(2, 'loop', 2, 'send')
step("job3: same binary, CACHED, then KILL", 3.0);                assign(3, 'loop', 10, 'cached'); time.sleep(1); send('KILL', struct.pack('>I', 3))
step("job4: CHECKPOINT_RESTORE first, then ckpt binary", .5)
send('CKPT_RESTORE', struct.pack('>III', 4, 9, 7) + b'step 9\n'); assign(4, 'ckpt', 20, 'send')
step("job5: loop, MIGRATE", .5);                                  assign(5, 'loop', 30, 'cached'); time.sleep(.5); send('MIGRATE', struct.pack('>I', 5))
step("job6: loop, PREEMPT", 1.5);                                 assign(6, 'loop', 30, 'cached'); time.sleep(.5); send('PREEMPT', struct.pack('>I', 6))
step("delete cached file; job7 CACHED -> expect NEED_BINARY -> resend", 1.5)
for f in os.listdir(cache_dir):
    if f.startswith(sha['loop']): os.remove(os.path.join(cache_dir, f))
assign(7, 'loop', 2, 'cached')
for _ in range(50):
    if need: assign(need.pop(), 'loop', 2, 'send'); break
    time.sleep(.1)
print(">> now waiting for the drain command typed on the worker's stdin...", flush=True)
done.wait(30); time.sleep(1)
