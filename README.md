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
