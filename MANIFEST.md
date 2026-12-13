# Manifest

```
README.md                 How to build, run and benchmark
REPORT.md                 Benchmark results
MANIFEST.md               This file
compose.yaml              Docker setup: 3 storage nodes and the proxy, with the feature flags
Dockerfile.storage        Image of a storage node
Dockerfile.control        Image of the proxy (control plane)
Makefile                  Build (make, with DISABLE_* flags), tests (make test)
instructor-provided/
  kv_bench.py             The benchmark script (adapted for the 3-node cluster), through the proxy
  kv_bench_direct.py      The same benchmark, each key sent straight to its node (no proxy hop)
src/
  main.c                  Storage node entry point
  kv/                     Storage node: key-value store and HTTP handlers
  hashmap/                In-memory hash map
  http/                   HTTP server (wraps H2O)
  json/                   JSON (wraps yyjson)
  log/                    Logging
  config/                 Configuration and the feature flags (features.h)
  keypos/                 Key hashing
  vclock/                 Vector clocks
  cp/                     Proxy (control plane): routing, drivers, node management
third_party/              H2O, yyjson, SipHash (libraries)
tests/                    Unit and end-to-end tests
bench/                    Our development benchmarks (k6)
  loadgen.c               Fast load generator in C (see README.md)
.env.example, .env.cp.example   Example settings for a node and the proxy
LICENSE                   License
```
