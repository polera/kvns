#!/usr/bin/env bash
set -euo pipefail

# Runs memtier benchmark profiles against kvns and prints a summary.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "Missing required command: $1" >&2
    exit 1
  fi
}

require_cmd memtier_benchmark
require_cmd redis-cli
require_cmd jq
require_cmd awk

BENCH_DIR="${BENCH_DIR:-/tmp/kvns-bench-$(date +%s)}"
BENCH_TEST_TIME="${BENCH_TEST_TIME:-100}"
BENCH_PIPE_REQUESTS="${BENCH_PIPE_REQUESTS:-200000}"
BENCH_SHARD_COUNT="${BENCH_SHARD_COUNT:-64}"
KVNS_PORT="${KVNS_PORT:-6480}"

mkdir -p "$BENCH_DIR"

echo "Building release binary..."
cargo build --release >/dev/null

collect_metric() {
  local dir="$1"
  local out="$2"
  local direct_set_ops direct_get_ops direct_set_lat direct_get_lat
  local pipe_set_ops pipe_get_ops pipe_set_lat pipe_get_lat

  direct_set_ops="$(jq -r '.["ALL STATS"].Totals["Ops/sec"]' "$dir/direct_set.json")"
  direct_get_ops="$(jq -r '.["ALL STATS"].Totals["Ops/sec"]' "$dir/direct_get.json")"
  direct_set_lat="$(awk '/^Totals/ { print $5; exit }' "$dir/direct_set.txt")"
  direct_get_lat="$(awk '/^Totals/ { print $5; exit }' "$dir/direct_get.txt")"

  pipe_set_ops="$(jq -r '.["ALL STATS"].Totals["Ops/sec"]' "$dir/pipe_set.json")"
  pipe_get_ops="$(jq -r '.["ALL STATS"].Totals["Ops/sec"]' "$dir/pipe_get.json")"
  pipe_set_lat="$(awk '/^Totals/ { print $5; exit }' "$dir/pipe_set.txt")"
  pipe_get_lat="$(awk '/^Totals/ { print $5; exit }' "$dir/pipe_get.txt")"

  cat > "$out" <<METRICS
DIRECT_SET_OPS=$direct_set_ops
DIRECT_GET_OPS=$direct_get_ops
DIRECT_SET_LAT=$direct_set_lat
DIRECT_GET_LAT=$direct_get_lat
PIPE_SET_OPS=$pipe_set_ops
PIPE_GET_OPS=$pipe_get_ops
PIPE_SET_LAT=$pipe_set_lat
PIPE_GET_LAT=$pipe_get_lat
METRICS
}

run_suite() {
  local out_dir="$1"
  local kvns_pid=""

  mkdir -p "$out_dir"

  cleanup_local() {
    if [[ -n "$kvns_pid" ]]; then
      kill "$kvns_pid" >/dev/null 2>&1 || true
      wait "$kvns_pid" >/dev/null 2>&1 || true
    fi
  }
  trap cleanup_local RETURN

  echo "Starting kvns (KVNS_PORT=${KVNS_PORT}, KVNS_SHARD_COUNT=${BENCH_SHARD_COUNT})..."
  KVNS_PORT="$KVNS_PORT" \
  KVNS_MEMORY_LIMIT=0 \
  KVNS_SHARD_COUNT="$BENCH_SHARD_COUNT" \
  KVNS_DATA_DIR="${KVNS_DATA_DIR:-$out_dir/data}" \
  target/release/kvns >"$out_dir/server.log" 2>&1 &
  kvns_pid=$!

  for _ in $(seq 1 200); do
    if redis-cli -p "$KVNS_PORT" ping >/dev/null 2>&1; then
      break
    fi
    sleep 0.1
  done
  redis-cli -p "$KVNS_PORT" ping >/dev/null

  echo "Running direct SET benchmark..."
  memtier_benchmark \
    -s 127.0.0.1 -p "$KVNS_PORT" \
    -c 20 --test-time "$BENCH_TEST_TIME" -t 8 -d 256 \
    --distinct-client-seed --ratio 1:0 --hide-histogram \
    --out-file "$out_dir/direct_set.txt" \
    --json-out-file "$out_dir/direct_set.json" \
    >"$out_dir/direct_set.cmd.log" 2>&1

  echo "Running direct GET benchmark..."
  memtier_benchmark \
    -s 127.0.0.1 -p "$KVNS_PORT" \
    -c 20 --test-time "$BENCH_TEST_TIME" -t 8 -d 256 \
    --distinct-client-seed --ratio 0:1 --hide-histogram \
    --out-file "$out_dir/direct_get.txt" \
    --json-out-file "$out_dir/direct_get.json" \
    >"$out_dir/direct_get.cmd.log" 2>&1

  echo "Running pipelined SET benchmark..."
  memtier_benchmark \
    -s 127.0.0.1 -p "$KVNS_PORT" \
    --protocol redis --clients 30 --threads 8 --pipeline 30 \
    --requests "$BENCH_PIPE_REQUESTS" --ratio 1:0 --hide-histogram \
    --out-file "$out_dir/pipe_set.txt" \
    --json-out-file "$out_dir/pipe_set.json" \
    >"$out_dir/pipe_set.cmd.log" 2>&1

  echo "Running pipelined GET benchmark..."
  memtier_benchmark \
    -s 127.0.0.1 -p "$KVNS_PORT" \
    --protocol redis --clients 30 --threads 8 --pipeline 30 \
    --requests "$BENCH_PIPE_REQUESTS" --ratio 0:1 --hide-histogram \
    --out-file "$out_dir/pipe_get.txt" \
    --json-out-file "$out_dir/pipe_get.json" \
    >"$out_dir/pipe_get.cmd.log" 2>&1

  collect_metric "$out_dir" "$out_dir/metrics.env"

  kill "$kvns_pid" >/dev/null 2>&1 || true
  wait "$kvns_pid" >/dev/null 2>&1 || true
  kvns_pid=""
  trap - RETURN
}

read_metric_value() {
  local file="$1"
  local key="$2"
  awk -F= -v k="$key" '$1 == k { print $2; exit }' "$file"
}

print_mode_summary() {
  local mode_name="$1"
  local metrics_file="$2"

  local direct_set_ops direct_get_ops direct_set_lat direct_get_lat
  local pipe_set_ops pipe_get_ops pipe_set_lat pipe_get_lat
  direct_set_ops="$(read_metric_value "$metrics_file" DIRECT_SET_OPS)"
  direct_get_ops="$(read_metric_value "$metrics_file" DIRECT_GET_OPS)"
  direct_set_lat="$(read_metric_value "$metrics_file" DIRECT_SET_LAT)"
  direct_get_lat="$(read_metric_value "$metrics_file" DIRECT_GET_LAT)"
  pipe_set_ops="$(read_metric_value "$metrics_file" PIPE_SET_OPS)"
  pipe_get_ops="$(read_metric_value "$metrics_file" PIPE_GET_OPS)"
  pipe_set_lat="$(read_metric_value "$metrics_file" PIPE_SET_LAT)"
  pipe_get_lat="$(read_metric_value "$metrics_file" PIPE_GET_LAT)"

  echo
  echo "${mode_name} summary"
  printf "%-26s %14s\n" "Metric" "kvns"
  printf "%-26s %14s\n" "direct SET ops/sec" "$direct_set_ops"
  printf "%-26s %14s\n" "direct GET ops/sec" "$direct_get_ops"
  printf "%-26s %14s\n" "direct SET avg ms" "$direct_set_lat"
  printf "%-26s %14s\n" "direct GET avg ms" "$direct_get_lat"
  printf "%-26s %14s\n" "pipeline SET ops/sec" "$pipe_set_ops"
  printf "%-26s %14s\n" "pipeline GET ops/sec" "$pipe_get_ops"
  printf "%-26s %14s\n" "pipeline SET avg ms" "$pipe_set_lat"
  printf "%-26s %14s\n" "pipeline GET avg ms" "$pipe_get_lat"
}

echo
echo "kvns benchmark run"
echo "  artifacts: $BENCH_DIR"
echo "  direct profile: -c 20 -t 8 -d 256 --test-time $BENCH_TEST_TIME --ratio 1:0 / 0:1"
echo "  pipeline profile: --clients 30 --threads 8 --pipeline 30 --requests $BENCH_PIPE_REQUESTS"

run_suite "$BENCH_DIR"
print_mode_summary "kvns" "$BENCH_DIR/metrics.env"

echo
echo "Done."
