# KV-Store
A unecessarily elaborate KV Store. Might be better than DynamoDB

## Running the KV benchmark script
```
bash instructor-provided/kv_bench_setup.sh
python3 instructor-provided/kv_bench.py
bash instructor-provided/kv_bench_setup.sh stop
```
The setup script builds and starts the local three-node cluster. The benchmark script only sends
requests to the running cluster; pass `set` or `get` to run one phase. The setup script's `stop`
command shuts down the cluster. SQLite data and logs are kept in `cluster-run/` between runs.
The source archive includes the required third-party source, so no Git or submodule initialization
is needed. Requirements: Python 3, make, gcc, a C++ compiler, cmake, pkg-config, and OpenSSL,
zlib, and SQLite 3 development files.

## Quick start

If you only want to run the server, see [Docker](#docker) instead.

```sh
make                      # build (third-party sources are included)
cp .env.example .env     # config; see comments in the file
make run
curl -d '{"value":"v"}' 127.0.0.1:7890/k
curl 127.0.0.1:7890/k
```

Requires `gcc`, a C++ compiler, `make`, `cmake`, `pkg-config`, `clang-format`, `clang-tidy`, `valgrind`, `curl`, `sqlite3`, and OpenSSL, zlib and SQLite 3 dev files.

## How it works

- Reads come from an in-memory hashmap. At start, all rows load from SQLite (`KV_DB_PATH`).
- A writer thread commits POST/DELETE to SQLite every `KV_FLUSH_INTERVAL_MS`. Failed commits retry.
- If `KV_MAX_PENDING` changes wait, POST/DELETE return 503. GET still works.
- HTTP: [H2O](https://github.com/h2o/h2o), only `src/http/` includes it; use `src/http/http.h`.
- JSON: [yyjson](https://github.com/ibireme/yyjson), only `src/json/` includes it; use `src/json/json.h`.

## Commands

| Command | Function |
|---|---|
| `make` | Build `build/app` and `build/compile_commands.json` |
| `make run` | Build and run with `./.env` |
| `make test` | Unit tests |
| `make test-e2e` | HTTP, node, shutdown tests (ports 7891-7893) + cp tests in parallel (ports 10000+); `E2E_JOBS=N`, `E2E_SHARD=K/N` |
| `make memcheck` | HTTP tests under valgrind (port 7890) |
| `make bench` | Load test and profile, see [bench/README.md](bench/README.md) |
| `make format` / `format-check` | Format / check format |
| `make lint` / `lint-fix` | clang-tidy / apply fixes |
| `make clean` / `distclean` | Remove app build / remove `build/` and `build-fast/` |
| `make FAST=1` | Benchmark build in `build-fast/`, see below |

Pre-commit hook and CI run format check, clang-tidy and `make memcheck`.

## FAST build

`make FAST=1` builds `build-fast/app`, `build-fast/kv-cp`, `build-fast/kv-cp-proc` and `build-fast/kv-cp-static`
with `-DKV_FAST`, for
benchmarks. The default build does not change. Same HTTP API and env vars.

- cp (`src/cp/fast_main.c`): starts `KV_CP_INITIAL_NODES` nodes once (`kv-cp-static`: takes the first
  `KV_CP_INITIAL_NODES` entries of `KV_CP_NODES`), then sends each `/<key>` to node
  `key_position(key) % count` over keep-alive connections and relays the answer. `GET /_cp/nodes` lists them,
  all `ACTIVE`; no other `/_cp/` routes.
- No replication (N = 1, `KV_CP_REPLICAS` ignored), quorum, clocks, per-key order, probes, respawn, migration,
  autoscale or cp database. A dead node stays dead; its keys answer 503.
- Node: no request log; last write wins; DELETE removes the key (no tombstone).
- Logs: `src/log/sync_log.c` replaces the log thread; only rare lines (start-up, errors) remain.
- cp keeps each pooled node connection read-armed (no `epoll_ctl` per forward).
- Opt-in env for `kv-cp-proc` (off by default; the operator sets it, cp does not detect the deployment):
  - `KV_CP_NODE_UDS=1`: each node listens on the Unix socket `KV_CP_NODE_DIR/node-<id>/kv.sock` instead of
    TCP; cp forwards over it. Skips loopback TCP and its netfilter hooks. Use it only when cp and all nodes
    run on the same host. Benchmark numbers are reported over TCP unless they say otherwise.
  - `KV_CP_PIN_CPUS=1`: pin cp event loop i to the i-th CPU the process may run on (e.g. under `taskset`).
- Any build: `KV_LISTEN_ADDR=unix:/path` makes a node listen on a Unix socket (all loops share one listener).

## Nodes on other hosts (`kv-cp-static`)

`make` also builds `build/kv-cp-static`: cp with the static driver (`src/cp/driver_static.c`). The storage
nodes already run (any host); cp starts and stops none of them.

- `KV_CP_NODES=host:port,host:port,...` (required): node id i = entry i. cp resolves host names to IPv4 at
  start. It refuses empty entries, a bad `host:port` (port 1-65535), a name that does not resolve, two entries
  with the same address, and more than 1024 entries.
- `KV_CP_INITIAL_NODES` and `KV_CP_MAX_NODES` default to the entry count and must be <= it.
  `KV_CP_REPLICAS` still defaults to 3, so a list of 1 or 2 nodes needs a lower `KV_CP_REPLICAS`.
- A cp without state (no `cp.db` rows) adopts every listed node as `ACTIVE`.
- A dead node is not started again: respawn can only retry its address until the node answers again.
  Removal of a node (abort of a join) does not stop it.
- `KV_CP_NODE_*`, `KV_CP_DOCKER_SOCK` and `KV_CP_FAULT` have no effect.

```sh
KV_CP_NODES=10.0.0.11:7890,10.0.0.12:7890,10.0.0.13:7890 KV_CP_LISTEN_ADDR=0.0.0.0:7890 \
  KV_CP_DB_PATH=./in/cp.db KV_CP_LOG_PATH=- ./build/kv-cp-static
```

## Docker

Run `make init` first (submodules).

Full system (control plane on port 7890; it spawns storage nodes as containers through the Docker socket):

```sh
docker compose up --build
```

`compose.yaml` builds `Dockerfile.control` (image `kv-control`) and `Dockerfile.storage` (image `kv-storage`), and starts only cp. cp creates `kv-node-<id>` containers with volumes `kv-data-<id>` on network `kv-net`. Set `KV_CP_INITIAL_NODES`, `KV_CP_MAX_NODES`, `KV_CP_REPLICAS` (N), `KV_CP_READ_QUORUM` (R), `KV_CP_WRITE_QUORUM` (W), `KV_CP_SCALE_RPS` and `KV_SYNC_ACK` in the shell or `.env` (see `.env.cp.example`). `docker compose down` stops cp only; the node containers keep running and cp adopts them on its next start.

One storage node without cp:

```sh
docker build -f Dockerfile.storage -t kv-storage .
docker run -d --name kv -p 7890:7890 -v kv-data:/data kv-storage
```

Storage image defaults: `KV_LISTEN_ADDR=0.0.0.0:7890`, `KV_LOG_PATH=-` (request log goes to `docker logs`), `KV_DB_PATH=/data/kv.db`. `/data` is a volume; mount a named volume to keep the database. Set other keys with `-e`, e.g. `-e KV_THREADS=4 -e KV_FLUSH_INTERVAL_MS=50`. `docker stop` sends SIGTERM: the server commits pending writes and exits 0.
