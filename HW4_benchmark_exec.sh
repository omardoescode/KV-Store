#!/usr/bin/env bash
set -Eeuo pipefail

ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
RUN_DIR="$ROOT/cluster-run"
NODE_DIR="$RUN_DIR/nodes"
CP_BIN="$ROOT/build/kv-cp-proc"
NODE_BIN="$ROOT/build/app"
CP_PORT=7890
NODE_BASE_PORT=7900
VENV_PY="$ROOT/.venv/bin/python"
CP_PID=""

stop_pid_file() {
  local pid_file=$1
  local expected_bin=$2
  local pid="" running_exe=""

  [[ -f "$pid_file" ]] || return 0
  read -r pid <"$pid_file" || true
  if [[ "$pid" =~ ^[0-9]+$ ]] && [[ -e "/proc/$pid/exe" ]]; then
    running_exe=$(readlink -f -- "/proc/$pid/exe" 2>/dev/null || true)
    if [[ "$running_exe" == "$expected_bin" || "$running_exe" == "$expected_bin (deleted)" ]]; then
      kill -TERM "$pid" 2>/dev/null || true
      for _ in {1..50}; do
        [[ -e "/proc/$pid/exe" ]] || break
        sleep 0.1
      done
      if [[ -e "/proc/$pid/exe" ]]; then
        kill -KILL "$pid" 2>/dev/null || true
      fi
    fi
  fi
  rm -f -- "$pid_file"
}

stop_cluster() {
  if [[ -n "$CP_PID" ]]; then
    stop_pid_file "$RUN_DIR/cp.pid" "$CP_BIN"
    wait "$CP_PID" 2>/dev/null || true
    CP_PID=""
  else
    stop_pid_file "$RUN_DIR/cp.pid" "$CP_BIN"
  fi

  for node_id in 1 2 3; do
    stop_pid_file "$NODE_DIR/node-$node_id/pid" "$NODE_BIN"
  done
}

require_free_ports() {
  python3 - "$CP_PORT" "$((NODE_BASE_PORT + 1))" "$((NODE_BASE_PORT + 2))" \
    "$((NODE_BASE_PORT + 3))" <<'PY'
import sys

ports = {int(port) for port in sys.argv[1:]}
listeners = set()
for table in ("/proc/net/tcp", "/proc/net/tcp6"):
    try:
        with open(table, encoding="ascii") as stream:
            next(stream)
            for line in stream:
                fields = line.split()
                local_port = int(fields[1].rsplit(":", 1)[1], 16)
                if fields[3] == "0A" and local_port in ports:
                    listeners.add(local_port)
    except FileNotFoundError:
        continue

if listeners:
    for port in sorted(listeners):
        print(
            f"Required port 127.0.0.1:{port} already has a listener.\n"
            "Stop the existing KV cluster before rerunning this benchmark.",
            file=sys.stderr,
        )
    raise SystemExit(1)
PY
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM
  stop_cluster
  if [[ -d "$RUN_DIR" ]]; then
    printf 'Cluster stopped. Logs and results are in %s\n' "$RUN_DIR"
  fi
  exit "$status"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

command -v make >/dev/null || { echo "make is required" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl is required" >&2; exit 1; }
command -v python3 >/dev/null || { echo "python3 is required" >&2; exit 1; }

mkdir -p "$NODE_DIR"
stop_cluster
require_free_ports

echo "Building KV node and process-based control plane..."
make -C "$ROOT" -j2 build/app build/kv-cp-proc

if [[ ! -x "$VENV_PY" ]]; then
  python3 -m venv "$ROOT/.venv"
fi
if ! "$VENV_PY" -c 'import requests' >/dev/null 2>&1; then
  "$VENV_PY" -m pip install requests
fi

# Reset only known database files; leave the node directories and logs intact.
rm -f -- "$RUN_DIR/cp.db" "$RUN_DIR/cp.db-wal" "$RUN_DIR/cp.db-shm"
for node_id in 1 2 3; do
  rm -f -- "$NODE_DIR/node-$node_id/kv.db" \
    "$NODE_DIR/node-$node_id/kv.db-wal" "$NODE_DIR/node-$node_id/kv.db-shm"
done
: >"$RUN_DIR/cp.log"
: >"$RUN_DIR/cp.stdout"
: >"$RUN_DIR/cp.stderr"

env \
  KV_CP_LISTEN_ADDR="127.0.0.1:$CP_PORT" \
  KV_CP_DB_PATH="$RUN_DIR/cp.db" \
  KV_CP_LOG_PATH="$RUN_DIR/cp.log" \
  KV_CP_THREADS=2 \
  KV_CP_INITIAL_NODES=3 \
  KV_CP_MAX_NODES=3 \
  KV_CP_REPLICAS=3 \
  KV_CP_READ_QUORUM=2 \
  KV_CP_WRITE_QUORUM=2 \
  KV_CP_SCALE_RPS=0 \
  KV_CP_NODE_BASE_PORT="$NODE_BASE_PORT" \
  KV_CP_NODE_BIN="$NODE_BIN" \
  KV_CP_NODE_DIR="$NODE_DIR" \
  KV_CP_PROBE_INTERVAL_MS=100 \
  KV_CP_PROBE_FAILS=3 \
  "$CP_BIN" >"$RUN_DIR/cp.stdout" 2>"$RUN_DIR/cp.stderr" &
CP_PID=$!
printf '%s\n' "$CP_PID" >"$RUN_DIR/cp.pid"

NODES_JSON="$RUN_DIR/nodes.json"
ready=0
for _ in {1..60}; do
  if ! kill -0 "$CP_PID" 2>/dev/null; then
    echo "Control plane exited before becoming ready." >&2
    tail -n 50 "$RUN_DIR/cp.stderr" >&2 || true
    exit 1
  fi
  if curl -fsS --max-time 2 "http://127.0.0.1:$CP_PORT/_cp/nodes" \
    -o "$NODES_JSON" 2>/dev/null; then
    if "$VENV_PY" - "$NODES_JSON" "$NODE_DIR" "$NODE_BIN" >/dev/null 2>&1 <<'PY'
import json
import os
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    nodes = json.load(stream)["nodes"]
active = [node for node in nodes if node["state"] == "ACTIVE" and node["in_ring"]]
if len(active) != 3 or {node["id"] for node in active} != {1, 2, 3}:
    raise SystemExit(1)
for node_id in range(1, 4):
    with open(os.path.join(sys.argv[2], f"node-{node_id}", "pid"), encoding="utf-8") as stream:
        pid = int(stream.read())
    try:
        executable = os.path.realpath(f"/proc/{pid}/exe")
    except OSError:
        raise SystemExit(1)
    if executable != os.path.realpath(sys.argv[3]):
        raise SystemExit(1)
PY
    then
      ready=1
      break
    fi
  fi
  sleep 1
done

if [[ "$ready" != 1 ]]; then
  echo "Timed out waiting for exactly 3 ACTIVE in-ring nodes." >&2
  cat "$NODES_JSON" >&2 2>/dev/null || true
  tail -n 50 "$RUN_DIR/cp.stderr" "$RUN_DIR/cp.log" >&2 || true
  exit 1
fi

echo "Cluster ready with 3 ACTIVE in-ring nodes:"
cat "$NODES_JSON"

echo "Running SET and GET benchmark..."
"$VENV_PY" "$ROOT/instructor-provided/kv_bench.py" \
  | tee "$RUN_DIR/benchmark.out"
