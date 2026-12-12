"""KV-store benchmark: write every key, then read every key back and verify its value.

Usage:
  python kv_bench.py          # set phase, then get phase (read-after-write within one run)
  python kv_bench.py set      # write only
  python kv_bench.py get      # read + verify only, e.g. after restarting the server (durability)
"""

import http.client
import json
import queue
import sys
import threading
import time

EXPECTED_NODES = 3
CP_PORT = 7890
NUM_THREADS = 3
OPS_PER_THREAD = 100
NUM_KEYS = NUM_THREADS * OPS_PER_THREAD  # keys per phase
PRINT_INTERVAL = 3  # seconds between intermediate reports
MAX_LOGGED_PROBLEMS = 5  # print the first few errors/mismatches, count the rest

_local = threading.local()
_log_lock = threading.Lock()
_logged = 0


def http_request(method, path, body=None):
    """Make a keep-alive request using one connection per benchmark thread."""
    connection = getattr(_local, "connection", None)
    if connection is None:
        connection = http.client.HTTPConnection("127.0.0.1", CP_PORT, timeout=5)
        _local.connection = connection
    try:
        headers = {"Content-Type": "application/json"} if body is not None else {}
        connection.request(method, path, body=body, headers=headers)
        response = connection.getresponse()
        return response.status, response.read()
    except Exception:
        connection.close()
        _local.connection = None
        raise


def check_status(status, body):
    if not 200 <= status < 300:
        raise RuntimeError(f"HTTP {status}: {body.decode('utf-8', errors='replace')}")


def log_problem(msg):
    global _logged
    with _log_lock:
        _logged += 1
        if _logged <= MAX_LOGGED_PROBLEMS:
            print(msg)
        elif _logged == MAX_LOGGED_PROBLEMS + 1:
            print("  (further errors/mismatches suppressed; see counts in the results)")


def kv_store_operation(op_type, key, value):
    """Returns 'ok', 'mismatch', or 'error'. For 'get', value is the expected value."""
    try:
        if op_type == "set":
            status, body = http_request(
                "POST", f"/{key}", json.dumps({"value": value}).encode("utf-8")
            )
            check_status(status, body)
            return "ok"
        if op_type == "get":
            status, body = http_request("GET", f"/{key}")
            check_status(status, body)
            got = json.loads(body).get("value")
            if got == value:
                return "ok"
            log_problem(f"Mismatch on get '{key}': expected {value!r}, got {got!r}")
            return "mismatch"
        raise ValueError(f"Invalid operation type: {op_type}")
    except Exception as e:
        log_problem(f"Error during {op_type} for '{key}': {e}")
        return "error"


class PhaseStats:
    def __init__(self):
        self.lock = threading.Lock()
        self.latencies = []
        self.mismatch = 0
        self.error = 0


def worker(q, stats, barrier):
    barrier.wait()  # release all workers together
    while True:
        try:
            op, key, value = q.get_nowait()  # avoids the empty()/get() race
        except queue.Empty:
            return
        t0 = time.perf_counter()
        status = kv_store_operation(op, key, value)
        latency = time.perf_counter() - t0
        with stats.lock:
            stats.latencies.append(latency)
            if status == "mismatch":
                stats.mismatch += 1
            elif status != "ok":
                stats.error += 1


def monitor(stats, stop):
    # Reads new latencies without consuming them, so the final stats stay complete.
    seen, last = 0, time.perf_counter()
    while not stop.wait(PRINT_INTERVAL):
        with stats.lock:
            window = stats.latencies[seen:]
        now = time.perf_counter()
        if window:
            print(
                f"  [last {now - last:.1f}s] {len(window) / (now - last):.1f} ops/s, "
                f"avg latency {1e3 * sum(window) / len(window):.2f} ms"
            )
        seen += len(window)
        last = now


def run_phase(op_type):
    q = queue.Queue()
    for i in range(NUM_KEYS):
        # For 'set' this is the value to write; for 'get' it is the value we expect back.
        q.put((op_type, f"key_{i}", f"value_{i}"))

    stats = PhaseStats()
    barrier = threading.Barrier(NUM_THREADS + 1)
    stop = threading.Event()
    workers = [
        threading.Thread(target=worker, args=(q, stats, barrier))
        for _ in range(NUM_THREADS)
    ]
    mon = threading.Thread(target=monitor, args=(stats, stop), daemon=True)

    for t in workers:
        t.start()
    mon.start()
    barrier.wait()
    t0 = time.perf_counter()
    for t in workers:
        t.join()
    elapsed = time.perf_counter() - t0
    stop.set()
    mon.join()
    return stats, elapsed


def report(name, stats, elapsed):
    lats = sorted(stats.latencies)
    failed = stats.error + stats.mismatch
    total = len(lats)
    ok = total - failed
    avg = 1e3 * sum(lats) / total if total else float("nan")
    p99 = 1e3 * lats[int(0.99 * (total - 1))] if total else float("nan")
    error_rate = 100.0 * failed / total if total else 0.0
    print(
        f"{name}: ok={ok} mismatch={stats.mismatch} error={stats.error} "
        f"error_rate={error_rate:.2f}% "
        f"time={elapsed:.2f}s throughput={total / elapsed:.1f} ops/s "
        f"avg_latency={avg:.2f} ms p99={p99:.2f} ms"
    )
    return ok


def require_three_nodes():
    status, body = http_request("GET", "/_cp/nodes")
    check_status(status, body)
    nodes = json.loads(body).get("nodes", [])
    active = [
        node for node in nodes
        if node.get("state") == "ACTIVE" and node.get("in_ring")
    ]
    if len(active) != EXPECTED_NODES:
        sys.exit(
            f"expected {EXPECTED_NODES} ACTIVE in-ring KV nodes, "
            f"found {len(active)}"
        )


def run_benchmark(phases):
    require_three_nodes()

    results = {}
    for phase in phases:
        print(f"Running {phase} phase on {NUM_KEYS} keys with {NUM_THREADS} threads...")
        results[phase] = run_phase(phase)

    print("\nFinal Results:")
    total_ok, total_failed, total_attempted = 0, 0, 0
    total_time, total_latency = 0.0, 0.0
    for phase, (stats, elapsed) in results.items():
        total_ok += report(phase.upper(), stats, elapsed)
        total_failed += stats.error + stats.mismatch
        total_attempted += len(stats.latencies)
        total_latency += sum(stats.latencies)
        total_time += elapsed
    total_error_rate = 100.0 * total_failed / total_attempted if total_attempted else 0.0
    total_avg_latency = (
        1e3 * total_latency / total_attempted if total_attempted else float("nan")
    )
    print(
        f"TOTAL: {total_ok} successful, {total_failed} failed in {total_time:.2f}s "
        f"({total_attempted / total_time:.1f} ops/s, "
        f"avg_latency={total_avg_latency:.2f} ms, error_rate={total_error_rate:.2f}%)"
    )
    return 1 if total_failed else 0

if __name__ == "__main__":
    phases = sys.argv[1:] or ["set", "get"]
    if any(p not in ("set", "get") for p in phases):
        sys.exit("usage: python kv_bench.py [set] [get]")

    sys.exit(run_benchmark(phases))
