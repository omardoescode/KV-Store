#!/usr/bin/env bash
set -Eeuo pipefail
umask 077

ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
RUN_DIR="$ROOT/cluster-run"
NODE_DIR="$RUN_DIR/nodes"
CP_BIN="$ROOT/build/kv-cp-proc"
NODE_BIN="$ROOT/build/app"
CP_PORT=7890
NODE_BASE_PORT=7900
KEEP_CLUSTER=0

stop_pid_file() {
  local pid_file=$1
  local expected_bin=$2
  local pid=""
  local running_exe=""

  [[ -f "$pid_file" ]] || return 0
  read -r pid <"$pid_file" || true
  if [[ ! "$pid" =~ ^[0-9]+$ ]]; then
    echo "Invalid PID file: $pid_file" >&2
    return 1
  fi
  if [[ ! -e "/proc/$pid/exe" ]]; then
    rm -f -- "$pid_file"
    return 0
  fi
  running_exe=$(readlink -f -- "/proc/$pid/exe" 2>/dev/null || true)
  if [[ "$running_exe" != "$(readlink -f -- "$expected_bin")" ]]; then
    echo "PID $pid in $pid_file is not $expected_bin; leaving it untouched." >&2
    return 1
  fi

  kill -TERM "$pid" 2>/dev/null || true
  for _ in {1..50}; do
    [[ -e "/proc/$pid/exe" ]] || break
    sleep 0.1
  done
  if [[ -e "/proc/$pid/exe" ]]; then
    kill -KILL "$pid" 2>/dev/null || true
  fi
  rm -f -- "$pid_file"
}

stop_cluster() {
  stop_pid_file "$RUN_DIR/cp.pid" "$CP_BIN"
  for node_id in 1 2 3; do
    stop_pid_file "$NODE_DIR/node-$node_id/pid" "$NODE_BIN"
  done
}

cleanup_on_failure() {
  local status=$?
  if [[ "$KEEP_CLUSTER" != 1 ]]; then
    stop_cluster || true
  fi
  exit "$status"
}

case "${1:-start}" in
  start) ;;
  stop)
    stop_cluster
    echo "Benchmark cluster stopped."
    exit 0
    ;;
  *)
    echo "usage: $0 [start|stop]" >&2
    exit 2
    ;;
esac

trap cleanup_on_failure EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir -p "$NODE_DIR"
stop_cluster

python3 - "$CP_PORT" "$((NODE_BASE_PORT + 1))" "$((NODE_BASE_PORT + 2))" \
  "$((NODE_BASE_PORT + 3))" <<'PY'
import socket
import sys

for port in map(int, sys.argv[1:]):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            listener.bind(("127.0.0.1", port))
        except OSError as error:
            raise SystemExit(f"required port 127.0.0.1:{port} is unavailable: {error}")
PY

make -C "$ROOT" -j2 build/app build/kv-cp-proc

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
  KV_THREADS=2 \
  nohup "$CP_BIN" >"$RUN_DIR/cp.stdout" 2>"$RUN_DIR/cp.stderr" </dev/null &
cp_pid=$!
printf '%s\n' "$cp_pid" >"$RUN_DIR/cp.pid"

ready=0
for _ in {1..60}; do
  if ! kill -0 "$cp_pid" 2>/dev/null; then
    echo "Control plane exited before becoming ready." >&2
    tail -n 50 "$RUN_DIR/cp.stderr" >&2 || true
    exit 1
  fi
  if python3 - "$CP_PORT" <<'PY'
import json
import sys
from urllib.request import urlopen

try:
    with urlopen(f"http://127.0.0.1:{sys.argv[1]}/_cp/nodes", timeout=1) as response:
        nodes = json.loads(response.read()).get("nodes", [])
except (OSError, ValueError):
    raise SystemExit(1)

active = [node for node in nodes if node.get("state") == "ACTIVE" and node.get("in_ring")]
if len(active) != 3 or {node.get("id") for node in active} != {1, 2, 3}:
    raise SystemExit(1)
PY
  then
    ready=1
    break
  fi
  sleep 1
done

if [[ "$ready" != 1 ]]; then
  echo "Timed out waiting for three ACTIVE in-ring nodes." >&2
  tail -n 50 "$RUN_DIR/cp.stderr" "$RUN_DIR/cp.log" >&2 || true
  exit 1
fi

KEEP_CLUSTER=1
echo "Benchmark cluster is ready. Run: python3 instructor-provided/kv_bench.py"
echo "Stop it with: bash instructor-provided/kv_bench_setup.sh stop"
echo "SQLite data and logs are in $RUN_DIR"
