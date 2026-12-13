# KV-Store (Docker)

- [REPORT.md](REPORT.md): benchmark results
- [MANIFEST.md](MANIFEST.md): files and directories

## Compile and run

```sh
docker compose up -d --build --wait

# In case persistence is required, run instead:
# DISABLE_PERSISTENCE=0 docker compose up -d --build --wait
```

This builds the images with logging, consistency, fault tolerance and persistence disabled, starts
3 storage nodes and the proxy, and returns when the proxy is ready (all 3 nodes answer). Clients use
the proxy at port 7890. The flags are at the top of `compose.yaml`.

Needs Docker with the compose plugin (`docker compose`).

## Try it

```sh
curl -X POST -d '{"value":"hello"}' http://127.0.0.1:7890/greeting
curl http://127.0.0.1:7890/greeting          # {"value":"hello"}
```

## Stop

```sh
docker compose down -v
```

`-v` also removes the stored data. Leave it out to keep the data for the next start.

## Benchmark

```sh
python3 instructor-provided/kv_bench.py
```

Note: **this is not the original benchmark script**. We adapted the provided script to the 3-node
cluster and made it faster (details below). It writes every key, then
reads every key back and checks its value, and reports throughput, average latency and error rate
for each phase and in total.

- Every request goes to the proxy at port 7890, which sends each key to one of the 3 storage
  nodes. The script first checks that the proxy has 3 ACTIVE nodes (`/_cp/nodes`).
- It uses worker processes and one keep-alive connection per worker. Every request is one GET or
  one POST, and the proxy forwards each request on its own (no batching).
- Settings: `NUM_WORKERS` (default: half the CPUs), `OPS_PER_WORKER` (default 10000). Example:
  `NUM_WORKERS=8 python3 instructor-provided/kv_bench.py`.
- Needs only Python 3 (no extra packages).

A second script, `instructor-provided/kv_bench_direct.py`, is the same benchmark without the proxy hop:
it sends each key straight to its storage node (`crc32(key) % 3`), as the assignment allows
("consistent hashing ... or any custom approach"). It reads the 3 node addresses from the proxy
(`/_cp/nodes`), so the proxy must still run. Same settings and output.

The difference between the two:

| | `kv_bench.py` | `kv_bench_direct.py` |
|---|---|---|
| Path of a request | client → proxy → node | client → node |
| Who picks the node | the proxy | the script (`crc32(key) % 3`) |
| What it measures | the whole system, as clients use it | the storage nodes only |
| Speed (3 workers, see REPORT.md) | 42,412 ops/s, 0.070 ms | 55,785 ops/s, 0.053 ms |

`kv_bench.py` is the main benchmark. `kv_bench_direct.py` shows what the extra hop through the
proxy costs.

```sh
python3 instructor-provided/kv_bench_direct.py
```

### Faster load generator (C)

`bench/loadgen.c` is a load generator in C, much faster than Python. Every request is still one
GET or one POST. It keeps several requests in flight on each connection (HTTP/1.1 pipelining), and
the server answers each request on its own.

```sh
gcc -O2 -pthread -o loadgen bench/loadgen.c
# THREADS CONNS DEPTH SECONDS READ_PCT KEYS VALUE_SIZE TARGETS
./loadgen 4 64 16 10 95 10000 100 127.0.0.1:7890                                     # through the proxy
./loadgen 14 32 64 10 95 10000 100 127.0.0.1:7901,127.0.0.1:7902,127.0.0.1:7903     # direct to the nodes
```

- `CONNS`: connections to each target. `DEPTH`: requests in flight on each connection (1 = no
  pipelining).
- It writes every key first, then runs for `SECONDS` and prints ops/s, latency, errors and GETs
  with a wrong value.
- It counts as one client program; each connection acts as one client.
