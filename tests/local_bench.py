import argparse
import concurrent.futures
import json
import random
import time
import urllib.error
import urllib.parse
import urllib.request

parser = argparse.ArgumentParser()
parser.add_argument("--url", required=True, help="For example http://127.0.0.1:7890")
parser.add_argument("--requests", type=int, default=10000)
parser.add_argument("--concurrency", type=int, default=8)
parser.add_argument("--keys", type=int, default=1000)
parser.add_argument("--read-pct", type=int, default=95)
parser.add_argument("--value-size", type=int, default=100)
args = parser.parse_args()

base_url = args.url.rstrip("/")
value_body = json.dumps({"value": "x" * args.value_size}).encode()


def request(key, is_read):
    path = "/" + urllib.parse.quote(key, safe="")
    if is_read:
        req = urllib.request.Request(base_url + path, method="GET")
    else:
        req = urllib.request.Request(
            base_url + path,
            data=value_body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )

    start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=10) as response:
            status = response.status
            response.read()
    except urllib.error.HTTPError as error:
        status = error.code
        error.read()
    except Exception:
        return (time.perf_counter() - start) * 1000, False

    return (time.perf_counter() - start) * 1000, 200 <= status < 400


def preload(_):
    return request(f"key_{_}", False)[1]


with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
    if not all(pool.map(preload, range(args.keys))):
        raise SystemExit("Preload failed; check the cluster and URL")

def measure(_):
    key = f"key_{random.randrange(args.keys)}"
    is_read = random.randrange(100) < args.read_pct
    return request(key, is_read)

start = time.perf_counter()
with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
    results = list(pool.map(measure, range(args.requests)))
elapsed = time.perf_counter() - start

latencies = sorted(ms for ms, _ in results)
successes = sum(ok for _, ok in results)


def percentile(p):
    index = max(0, (p * len(latencies) + 99) // 100 - 1)
    return latencies[index]


print(f"Requests:       {len(results)}")
print(f"Concurrency:    {args.concurrency}")
print(f"Elapsed:        {elapsed:.2f} s")
print(f"Throughput:     {successes / elapsed:.2f} successful requests/s")
print(f"Errors:         {len(results) - successes} ({100 * (len(results)-successes) / len(results):.2f}%)")
print(f"Latency p50:    {percentile(50):.2f} ms")
print(f"Latency p95:    {percentile(95):.2f} ms")
print(f"Latency p99:    {percentile(99):.2f} ms")