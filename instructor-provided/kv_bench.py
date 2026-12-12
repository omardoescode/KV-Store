# instructor-provided, adapted to our codebase
"""KV-store benchmark for a 3-node cluster behind the proxy: write every key, then read every key back and check it.

Changes from the provided script (Coding Assignment 1):
- Every request goes to the proxy (reverse proxy), which sends each key to one of
  the 3 storage nodes. The script checks first that the proxy has 3 ACTIVE nodes.
- Worker processes instead of threads (each has its own interpreter, so no shared
  GIL), and http.client with one keep-alive connection per worker.
- Every request is still one GET or one POST: no batching.

Usage:
  python kv_bench.py          # set phase, then get phase (read-after-write within one run)
  python kv_bench.py set      # write only
  python kv_bench.py get      # read + verify only, e.g. after restarting the server (durability)

Settings (environment variables):
  NUM_WORKERS     worker processes (default: half the CPUs, at least 3)
  OPS_PER_WORKER  keys per worker and phase (default 10000)
  BASE_URL        proxy address (default http://127.0.0.1:7890)
"""

import http.client
import json
import multiprocessing
import os
import sys
import time
import urllib.request

BASE_URL = os.environ.get("BASE_URL", "http://127.0.0.1:7890")
EXPECTED_NODES = 3
NUM_WORKERS = int(os.environ.get("NUM_WORKERS", max(3, (os.cpu_count() or 6) // 2)))
OPS_PER_WORKER = int(os.environ.get("OPS_PER_WORKER", 10000))
NUM_KEYS = NUM_WORKERS * OPS_PER_WORKER  # keys per phase
MAX_LOGGED_PROBLEMS = 5  # each worker prints its first few errors/mismatches, counts the rest
HEADERS = {"Content-Type": "application/json"}



def get_json(url):
    with urllib.request.urlopen(url, timeout=5) as response:
        return json.load(response)


def require_three_nodes():
    nodes = get_json(f"{BASE_URL}/_cp/nodes").get("nodes", [])
    active = [n for n in nodes if n.get("state") == "ACTIVE" and n.get("in_ring")]
    if len(active) != EXPECTED_NODES:
        sys.exit(f"expected {EXPECTED_NODES} ACTIVE in-ring KV nodes, found {len(active)}")


PROXY = BASE_URL.split("//", 1)[-1].rstrip("/").rsplit(":", 1)
_conn = None  # this worker process's keep-alive connection to the proxy
_logged = 0


def log_problem(msg):
    global _logged
    _logged += 1
    if _logged <= MAX_LOGGED_PROBLEMS:
        print(msg, flush=True)


def request(method, path, body=None):
    global _conn
    if _conn is None:
        _conn = http.client.HTTPConnection(PROXY[0], int(PROXY[1]), timeout=10)
    try:
        _conn.request(method, path, body, HEADERS if body is not None else {})
        response = _conn.getresponse()
        return response.status, response.read()
    except Exception:
        _conn.close()
        _conn = None
        raise


def kv_store_operation(op_type, key, value):
    """Returns 'ok', 'mismatch', or 'error'. For 'get', value is the expected value."""
    try:
        if op_type == "set":
            status, _ = request("POST", f"/{key}", json.dumps({"value": value}))
            if status != 200:
                raise RuntimeError(f"status {status}")
            return "ok"
        if op_type == "get":
            status, body = request("GET", f"/{key}")
            if status != 200:
                raise RuntimeError(f"status {status}")
            got = json.loads(body).get("value")
            if got == value:
                return "ok"
            log_problem(f"Mismatch on get '{key}': expected {value!r}, got {got!r}")
            return "mismatch"
        raise ValueError(f"Invalid operation type: {op_type}")
    except Exception as e:
        log_problem(f"Error during {op_type} for '{key}': {e}")
        return "error"


def worker(args):
    """One worker's share of a phase: keys i with i % NUM_WORKERS == w."""
    op_type, w = args
    latencies, mismatch, error = [], 0, 0
    for i in range(w, NUM_KEYS, NUM_WORKERS):
        t0 = time.perf_counter()
        status = kv_store_operation(op_type, f"key_{i}", f"value_{i}")
        latencies.append(time.perf_counter() - t0)
        if status == "mismatch":
            mismatch += 1
        elif status != "ok":
            error += 1
    return latencies, mismatch, error


def warm_up(_):
    """Open this worker's connection before the timed phases."""
    request("GET", "/_cp/health")
    return True


def run_phase(pool, op_type):
    t0 = time.perf_counter()
    parts = pool.map(worker, [(op_type, w) for w in range(NUM_WORKERS)])
    elapsed = time.perf_counter() - t0
    latencies = [x for part in parts for x in part[0]]
    return latencies, sum(p[1] for p in parts), sum(p[2] for p in parts), elapsed


def report(name, latencies, mismatch, error, elapsed):
    lats = sorted(latencies)
    failed = error + mismatch
    total = len(lats)
    ok = total - failed
    avg = 1e3 * sum(lats) / total if total else float("nan")
    p99 = 1e3 * lats[int(0.99 * (total - 1))] if total else float("nan")
    error_rate = 100.0 * failed / total if total else 0.0
    print(
        f"{name}: ok={ok} mismatch={mismatch} error={error} "
        f"error_rate={error_rate:.2f}% "
        f"time={elapsed:.2f}s throughput={total / elapsed:.1f} ops/s "
        f"avg_latency={avg:.3f} ms p99={p99:.3f} ms"
    )
    return ok


if __name__ == "__main__":
    phases = sys.argv[1:] or ["set", "get"]
    if any(p not in ("set", "get") for p in phases):
        sys.exit("usage: python kv_bench.py [set] [get]")

    require_three_nodes()
    with multiprocessing.Pool(NUM_WORKERS) as pool:
        pool.map(warm_up, range(NUM_WORKERS), chunksize=1)
        results = {}
        for phase in phases:
            print(f"Running {phase} phase on {NUM_KEYS} keys with {NUM_WORKERS} worker processes...")
            results[phase] = run_phase(pool, phase)

    print("\nFinal Results:")
    total_ok, total_failed, total_attempted = 0, 0, 0
    total_time, total_latency = 0.0, 0.0
    for phase, (latencies, mismatch, error, elapsed) in results.items():
        total_ok += report(phase.upper(), latencies, mismatch, error, elapsed)
        total_failed += error + mismatch
        total_attempted += len(latencies)
        total_latency += sum(latencies)
        total_time += elapsed
    total_error_rate = 100.0 * total_failed / total_attempted if total_attempted else 0.0
    total_avg_latency = (
        1e3 * total_latency / total_attempted if total_attempted else float("nan")
    )
    # Each request counts once: no multiplier.
    print(
        f"TOTAL: {total_ok} successful, {total_failed} failed in {total_time:.2f}s "
        f"({total_attempted / total_time:.1f} ops/s, "
        f"avg_latency={total_avg_latency:.3f} ms, error_rate={total_error_rate:.2f}%)"
    )
    if total_failed:
        sys.exit(1)
