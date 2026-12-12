# KV-Store

A key-value store in C17. A control plane (**cp**) is the only address clients use: it is a proxy that
sends each key to storage nodes and starts, watches and replaces those nodes. Each **storage node**
(`build/app`) keeps its keys in an in-memory hash map backed by SQLite. Both speak plain HTTP/1.1 with
a JSON body:

```sh
curl -X POST -d '{"value":"hello"}' http://127.0.0.1:7890/greeting   # 200, empty body
curl http://127.0.0.1:7890/greeting                                  # 200 {"value":"hello"}
curl http://127.0.0.1:7890/missing                                   # 404 Key not found.
curl -X DELETE http://127.0.0.1:7890/greeting                        # 200 (404 if absent)
```

The key is the URL path (percent-encoded, UTF-8, no NUL); the value is a JSON string. Writes are
`POST`; `PUT` answers 405. A 503 (with `retry-after: 1`) means the node(s) of that key cannot
answer now.

## Requirements

Linux, `gcc`, `g++` (to build H2O), `make`, `cmake`, `pkg-config`, `curl`, and the OpenSSL, zlib and
SQLite 3 development files. On Debian/Ubuntu:

```sh
sudo apt-get install gcc g++ make cmake pkg-config curl libssl-dev zlib1g-dev libsqlite3-dev sqlite3
```

`make init` checks these tools (it also wants `clang-format`, `clang-tidy` and `valgrind`, which only
development needs), fetches the git submodules (H2O, yyjson, SipHash) and enables the git hooks. To
build only, `git submodule update --init --depth 1` is enough (`make` also fetches missing
submodules).

## Compilation

```sh
make            # build/app (node), build/kv-cp (Docker driver), build/kv-cp-static (static driver)
```

(`make` also builds a cp binary for the tests.) The Docker images run the same `make` (see
Running). Four flags each turn off one feature
group, in any combination. The build stays in `build/`; a different flag set rebuilds everything, and
`make` prints the features that are off.

| Flag | Turns off |
|---|---|
| `DISABLE_LOGGING=1` | The request log of node and cp (one line per request) and the log writer thread: the few remaining lines (start-up, errors) are written at once. |
| `DISABLE_CONSISTENCY=1` | Replication in cp: N replicas, R/W quorums, vector clocks, one op at a time per key, read-before-write, read repair, anti-entropy, the hash ring and adding nodes. In the node: clocks and tombstones (the last write wins, a delete removes the key). cp sends each key to one node, `key_position(key) % KV_CP_INITIAL_NODES + 1` (SipHash), and relays its answer; `KV_CP_REPLICAS` is ignored. |
| `DISABLE_FAULT_TOLERANCE=1` | Health probes, the node states SUSPECT and DEAD, respawn and repair of dead nodes, adding nodes (POST `/_cp/nodes`, autoscale) and the cp database (`KV_CP_DB_PATH` is not used). cp starts the nodes once; they stay ACTIVE. |
| `DISABLE_PERSISTENCE=1` | The node's SQLite database, its writer thread, flush interval and pending-change limit (no 503 at `KV_MAX_PENDING`), and `KV_SYNC_ACK`. Keys live in memory only; `KV_DB_PATH` is not used. |

The HTTP API is the same in every build. What the combinations do:

- Without consistency, with fault tolerance: while a node is DEAD its keys answer 503, the other keys
  work. A respawned node keeps its data (Docker volume); with the static driver the node is taken back
  when it answers again. No node can be added: there is no ring to move keys on.
- With consistency, without fault tolerance: a dead replica stays ACTIVE in `/_cp/nodes`; a write or
  read still succeeds if W or R replicas answer, else that op fails with 503.
- Without persistence, with fault tolerance: a respawned node starts empty. With consistency, repair
  copies its keys back from the other replicas; without consistency they are lost.

Recommended build for the benchmark (persistence kept):

```sh
make DISABLE_LOGGING=1 DISABLE_CONSISTENCY=1 DISABLE_FAULT_TOLERANCE=1
```

We do not know if the assignment requires persistence, so that is your choice. If it does not, add
`DISABLE_PERSISTENCE=1`; then data does not survive a node restart:

```sh
make DISABLE_LOGGING=1 DISABLE_CONSISTENCY=1 DISABLE_FAULT_TOLERANCE=1 DISABLE_PERSISTENCE=1
```

## Running (Docker)

Two images: `kv-storage` (a storage node, `Dockerfile.storage`) and `kv-control` (cp,
`Dockerfile.control`). `kv-control` holds both cp binaries; the command picks the driver, not a
compile flag: `kv-cp` (default) uses the Docker driver, cp starts the nodes as containers itself;
`kv-cp-static` uses the static driver, you start the nodes and list them in `KV_CP_NODES`.

### 1. Build both images with the same flags

Default build:

```sh
docker build -f Dockerfile.storage -t kv-storage .
docker build -f Dockerfile.control -t kv-control .
```

Benchmark build (add `--build-arg DISABLE_PERSISTENCE=1` to both if persistence is not required):

```sh
docker build --build-arg DISABLE_LOGGING=1 --build-arg DISABLE_CONSISTENCY=1 \
  --build-arg DISABLE_FAULT_TOLERANCE=1 -f Dockerfile.storage -t kv-storage .
docker build --build-arg DISABLE_LOGGING=1 --build-arg DISABLE_CONSISTENCY=1 \
  --build-arg DISABLE_FAULT_TOLERANCE=1 -f Dockerfile.control -t kv-control .
```

cp and nodes must be built with the same flags. The Docker driver (2a) and the bridge variant of
2b need a network:

```sh
docker network create kv-net
```

Before a benchmark, wait until cp is ready: `GET /_cp/health` answers `200 ok` once all
`KV_CP_INITIAL_NODES` nodes answer, and 503 before. `GET /_cp/nodes` then lists 3 `ACTIVE`,
`in_ring` nodes.

```sh
until curl -fsS http://127.0.0.1:7890/_cp/health; do sleep 0.5; done
curl http://127.0.0.1:7890/_cp/nodes
# {"nodes":[{"id":1,"addr":"172.18.0.3:7890","state":"ACTIVE","in_ring":true}, ... 3 nodes]}
```

### 2a. Docker driver: cp starts the nodes (`kv-cp`)

The Docker driver always puts the nodes on the `kv-net` bridge, so it is slower than 2b (bridge and
NAT hops). cp talks to the Docker Engine API over the mounted socket (`KV_CP_DOCKER_SOCK`, default
`/var/run/docker.sock`) and starts node `id` as container `kv-node-<id>` of image `kv-storage`
(`KV_CP_NODE_IMAGE`) with volume `kv-data-<id>` on network `kv-net` (`KV_CP_NODE_NETWORK`).

```sh
docker run -d --name kv-cp --network kv-net -p 7890:7890 \
  -v /var/run/docker.sock:/var/run/docker.sock -v kv-cp-data:/data \
  -e KV_CP_INITIAL_NODES=3 -e KV_CP_MAX_NODES=3 kv-control
until curl -fsS http://127.0.0.1:7890/_cp/health; do sleep 0.5; done
```

Stop and clean up (`docker stop` sends SIGTERM; a node commits its pending writes before it
exits):

```sh
docker rm -f kv-cp
docker stop kv-node-1 kv-node-2 kv-node-3 && docker rm kv-node-1 kv-node-2 kv-node-3
docker volume rm kv-cp-data kv-data-1 kv-data-2 kv-data-3
docker network rm kv-net
```

### 2b. Static driver: you start the nodes (`kv-cp-static`), recommended

Recommended for the benchmark: host networking (`--network host`) costs nothing over native, while
the Docker bridge (`kv-net` with `-p`) adds NAT hops (measured 1.5-2.3x latency, 30-60% less
throughput). Start 3 nodes, each on its own port, then cp with their addresses:

```sh
for i in 1 2 3; do
  docker run -d --name kv-node-$i --network host -v kv-data-$i:/data \
    -e KV_LISTEN_ADDR=127.0.0.1:790$i kv-storage
done
docker run -d --name kv-cp --network host -v kv-cp-data:/data \
  -e KV_CP_LISTEN_ADDR=0.0.0.0:7890 \
  -e KV_CP_NODES=127.0.0.1:7901,127.0.0.1:7902,127.0.0.1:7903 kv-control kv-cp-static
until curl -fsS http://127.0.0.1:7890/_cp/health; do sleep 0.5; done
```

Nodes on other hosts: on each node host run the node with `--network host -e
KV_LISTEN_ADDR=0.0.0.0:7901`, then give cp the host IPs:
`-e KV_CP_NODES=10.0.0.11:7901,10.0.0.12:7901,10.0.0.13:7901`. On the bridge instead (slower):
`--network kv-net` for nodes and cp, `-p 7890:7890` for cp, and
`KV_CP_NODES=kv-node-1:7890,kv-node-2:7890,kv-node-3:7890` (start the nodes first: cp resolves the
names when it starts).

cp listens at once but serves no key (503) until every listed node answers its health check. If one
does not answer within `KV_CP_START_TIMEOUT_MS` (default 30 s), cp exits with status 1 and names it
(`docker logs kv-cp`), e.g. `driver: KV_CP_NODES did not answer within 30000 ms: node 3
(127.0.0.1:7903)`.

Rules and limits: cp starts and stops no node. Entry i of `KV_CP_NODES` is node id i; host names
resolve to IPv4 at cp start. cp refuses empty or duplicate entries, a bad `host:port` and more than
1024 entries. `KV_CP_INITIAL_NODES` and `KV_CP_MAX_NODES` default to the entry count and must not
exceed it; `KV_CP_REPLICAS` defaults to 3, so with fewer nodes set it lower. With fault tolerance, a
dead node is DEAD until it answers again at its address.

Stop and clean up:

```sh
docker rm -f kv-cp
docker stop kv-node-1 kv-node-2 kv-node-3 && docker rm kv-node-1 kv-node-2 kv-node-3
docker volume rm kv-cp-data kv-data-1 kv-data-2 kv-data-3
docker network rm kv-net    # only if you created it
```

Without Docker, the same binaries run directly: `build/app` with `KV_LISTEN_ADDR`, `KV_DB_PATH`,
`KV_LOG_PATH` per node, and `build/kv-cp-static` with `KV_CP_LISTEN_ADDR`, `KV_CP_LOG_PATH`,
`KV_CP_DB_PATH`, `KV_CP_NODES` (see Configuration).

### Driver API

`src/cp/driver.h` is the interface between cp and the thing that runs nodes. Exactly one driver is
linked into each cp binary: `driver_docker.c` (`kv-cp`) or `driver_static.c` (`kv-cp-static`).

| Function | Does |
|---|---|
| `int driver_init(const cp_config *cfg, logger log)` | Prepare the driver (static: parse `KV_CP_NODES` and wait for the initial nodes). |
| `int driver_spawn(int id, char addr[DRIVER_ADDR_LEN])` | Start node `id`, or start it again with its old data, and write its `ip:port` (static: only give the address). |
| `int driver_stop(int id)` | Stop and remove node `id`; its data stays (static: nothing). |
| `int driver_list(driver_node *out, size_t max)` | List the running nodes, so a cp without state adopts them (static: every entry). |
| `void driver_fault_point(const char *phase, int target)` | Fault hook for tests; the Docker and static drivers do nothing. |

### Opt-in knobs

Off by default; set them only when they fit your deployment:

- `KV_CP_PIN_CPUS=1`: pin cp event loop i to the i-th CPU cp may run on (e.g. under `taskset`).
- A node with `KV_LISTEN_ADDR=unix:/path` listens on a Unix socket.

## Configuration

Environment variables; empty means default.

Storage node (`build/app`):

| Variable | Default | Meaning |
|---|---|---|
| `KV_LISTEN_ADDR` | required | `host:port` to listen on (`0.0.0.0:port` for other hosts) |
| `KV_LOG_PATH` | required | Log file, `-` for stdout |
| `KV_DB_PATH` | required (unused without persistence) | SQLite file |
| `KV_THREADS` | one per CPU | Event loops |
| `KV_FLUSH_INTERVAL_MS` | 100 | Commit interval of the writer thread |
| `KV_MAX_PENDING` | 1000000 | Uncommitted changes before POST/DELETE answer 503 |
| `KV_SYNC_ACK` | 0 | 1: answer POST/DELETE after the commit |
| `KV_TOMBSTONE_TTL_S` | 3600 | Age before a delete marker may be purged |

cp (`kv-cp`, `kv-cp-static`):

| Variable | Default | Meaning |
|---|---|---|
| `KV_CP_LISTEN_ADDR` | required | `host:port` for clients |
| `KV_CP_LOG_PATH` | required | Log file, `-` for stdout |
| `KV_CP_DB_PATH` | required (unused without fault tolerance) | cp state (SQLite) |
| `KV_CP_NODES` | required by `kv-cp-static` | `host:port,...` of the nodes |
| `KV_CP_INITIAL_NODES` | 3 (static: entry count) | Nodes at start; without consistency, the key spread |
| `KV_CP_MAX_NODES` | 3 (static: entry count) | Upper limit for added nodes |
| `KV_CP_REPLICAS` | 3 | N, replicas per key (ignored without consistency) |
| `KV_CP_READ_QUORUM` / `KV_CP_WRITE_QUORUM` | N/2+1 | R / W |
| `KV_CP_THREADS` | one per CPU | Event loops |
| `KV_CP_FORWARD_TIMEOUT_MS` | 2000 | Limit for one request to a node |
| `KV_CP_START_TIMEOUT_MS` | 30000 | Time the initial nodes get to answer at start (static driver; every driver without fault tolerance) |
| `KV_CP_PROBE_INTERVAL_MS` / `KV_CP_PROBE_FAILS` | 1000 / 3 | Health probes; failed probes in a row before DEAD |
| `KV_CP_SCALE_RPS` | 0 (off) | RPS of one node that adds a node (autoscale) |
| `KV_CP_NODE_IMAGE`, `KV_CP_DOCKER_SOCK`, `KV_CP_NODE_NETWORK` | see Docker driver | Docker driver only |

`kv-cp` passes `KV_THREADS`, `KV_SYNC_ACK`, `KV_FLUSH_INTERVAL_MS`, `KV_MAX_PENDING` and
`KV_TOMBSTONE_TTL_S` from its own environment on to the node containers.

## Tests

```sh
make test         # unit tests
make test-e2e     # HTTP, node and shutdown tests, then the cp tests (local processes)
make test-flags   # build and test all 16 flag combinations (long)
```

Tests follow the flags of the current build and skip what needs a feature that is off.
Developer benchmarks: [bench/README.md](bench/README.md).
