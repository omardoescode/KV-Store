# Benchmark Report

## Setup

- One Linux machine with a 16-core / 32-thread AMD desktop CPU. The proxy, the 3 storage nodes and the
  benchmark all ran on this machine, so requests between them use loopback, not a real network.
- Build: `make DISABLE_LOGGING=1 DISABLE_CONSISTENCY=1 DISABLE_FAULT_TOLERANCE=1 DISABLE_PERSISTENCE=1`.
- Benchmark: `instructor-provided/kv_bench.py` (adapted, through the proxy) and
  `instructor-provided/kv_bench_direct.py` (no proxy hop). Each worker writes its share of the keys
  (SET phase), then reads them back and checks each value (GET phase). Every request is one GET or
  one POST.

## Results: adapted benchmark script

All requests go through the proxy.

| Workers | SET ops/s | GET ops/s | Total ops/s | Avg latency | Error rate |
|---:|---:|---:|---:|---:|---:|
| 3 | 39,153 | 46,262 | 42,412 | 0.070 ms | 0.00% |
| 8 | 85,481 | 101,257 | 92,703 | 0.081 ms | 0.00% |
| 16 | 116,139 | 146,194 | 129,445 | 0.107 ms | 0.00% |
| 20 | 144,987 | 174,787 | 158,498 | 0.115 ms | 0.00% |
| 16 (defaults: 10,000 keys per worker) | 144,387 | 165,608 | 154,271 | 0.099 ms | 0.00% |

5,000 keys per worker and phase unless noted. No GET returned a wrong value.

## Results: direct script (no proxy hop)

`kv_bench_direct.py` sends each key straight to its node (`crc32(key) % 3`).

| Workers | SET ops/s | GET ops/s | Total ops/s | Avg latency | Error rate |
|---:|---:|---:|---:|---:|---:|
| 3 | 50,081 | 62,957 | 55,785 | 0.053 ms | 0.00% |
| 8 | 107,275 | 137,559 | 120,544 | 0.061 ms | 0.00% |
| 16 | 169,905 | 206,161 | 186,285 | 0.083 ms | 0.00% |
| 20 | 181,574 | 214,005 | 196,460 | 0.098 ms | 0.00% |

5,000 keys per worker and phase. No GET returned a wrong value.

## Results: C load generator

`bench/loadgen.c`, 10 s per run, 10,000 keys, 100-byte values, 95% reads. Each process got its
own CPUs (`taskset`) and one thread per CPU. 32 CPUs in total, shared by the load generator and
the servers. Error rate 0.00% and no wrong values in every run.

| Path | Pipelining (requests in flight per connection) | Connections | CPUs: nodes / proxy / load generator | ops/s | Avg latency |
|---|---:|---:|---|---:|---:|
| Direct | 1 (none) | 96 | 18 / - / 14 | 1,385,993 | 0.069 ms |
| Direct | 4 | 96 | 18 / - / 14 | 1,862,791 | 0.206 ms |
| Direct | 64 | 96 | 18 / - / 14 | **1,964,555** | 3.126 ms |
| Proxy | 1 (none) | 64 | 12 / 14 / 6 | 622,354 | 0.103 ms |
| Proxy | 16 | 64 | 12 / 16 / 4 | **790,982** | 1.294 ms |

How the CPUs are shared matters more than any setting:

- Nodes with 6 CPUs and the load generator with 26 CPUs: 525,000 ops/s (direct). The nodes were
  the limit.
- Nodes with 18 CPUs: 1,375,000 ops/s.
- Through the proxy, one request costs the proxy about 2 times the CPU time of the node, so the
  proxy needs the most CPUs.

## Comparison: provided script, unchanged

The provided script uses the `requests` library and 3 threads in one process. On the same machine and build:

| Script | Total ops/s | Avg latency |
|---|---:|---:|
| Provided (3 threads) | 3,764 | 0.78 ms |
| Adapted (3 workers) | 42,412 | 0.070 ms |

Most of the time of the provided script is spent in the Python client, not in the server: the
full build and the benchmark build give the same result with it.

## What the build flags change

Measured with a load generator (k6), 64 clients, 50% reads, through the proxy:

| Build | ops/s |
|---|---:|
| Full (all features on) | 149,000-199,000 |
| Logging, consistency and fault tolerance off | 262,000-277,000 |

Persistence on or off makes little difference (within a few percent).

## Docker

Running the nodes and the proxy with Docker on the host network (`compose.yaml`) gives the same
results as running them directly. The Docker bridge network is 30-60% slower, so `compose.yaml`
uses the host network.
