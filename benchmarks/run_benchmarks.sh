#!/usr/bin/env bash
# Benchmark the distributed Spark MLlib pipeline across data sizes (25%, 50%, 100%)
# and worker counts (1 and 2 Spark workers), with 3 runs per combination.
#
# Cluster must be up first (`make up`). Full data: `bash data/download.sh`.
# Usage:
#   bash benchmarks/run_benchmarks.sh [data-dir] [workers-list] [runs]
# Examples:
#   bash benchmarks/run_benchmarks.sh
#   bash benchmarks/run_benchmarks.sh data/sample "1 2" 3
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

DATA_DIR="${1:-${DATA_DIR:-data/raw/Khaleej}}"
WORKERS_LIST="${2:-${WORKERS:-1 2}}"
RUNS="${3:-${RUNS:-3}}"
DATA_PCTS="${DATA_PCTS:-25 50 100}"
RESULTS_CSV="${RESULTS_CSV:-benchmarks/results.csv}"
LOG_DIR="${LOG_DIR:-results/bench_logs}"
WORKER_TIMEOUT="${WORKER_TIMEOUT:-60}"
DRIVER_MEMORY="${DRIVER_MEMORY:-2g}"
RESUME="${RESUME:-1}"
DC="docker compose"

if command -v python3 >/dev/null 2>&1 && python3 --version >/dev/null 2>&1; then
  PY=python3
elif command -v python >/dev/null 2>&1 && python --version >/dev/null 2>&1; then
  PY=python
else
  echo "[error] python or python3 is required on the host to compute timings." >&2
  exit 1
fi

if ! [[ "$RUNS" =~ ^[1-9][0-9]*$ ]]; then
  echo "[error] RUNS must be a positive integer (got: '$RUNS')." >&2
  exit 1
fi

if [ ! -d "$DATA_DIR" ] || [ -z "$(find "$DATA_DIR" -type f -name '*.txt' -print -quit 2>/dev/null)" ]; then
  echo "[error] Dataset directory '$DATA_DIR' is missing or has no .txt articles." >&2
  echo "        Download full Khaleej data with: bash data/download.sh" >&2
  echo "        Or run on the sample subset with: make bench DATA_DIR=data/sample" >&2
  exit 1
fi

if ! $DC exec -T master true >/dev/null 2>&1; then
  echo "[error] Spark master container is not running. Start the cluster with: make up" >&2
  exit 1
fi

STOPPED_WORKER2=0
cleanup() {
  if [ "$STOPPED_WORKER2" -eq 1 ]; then
    echo "[cleanup] Restarting worker2..."
    $DC start worker2 >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

worker_states() {
  $DC exec -T master python benchmarks/_worker_states.py 2>/dev/null || true
}

alive_worker_count() {
  worker_states | grep -c '^ALIVE ' || true
}

configure_workers() {
  local target="$1"
  local elapsed=0

  if [ "$target" -eq 1 ]; then
    echo "[cluster] Configuring 1 Spark worker (starting worker1, stopping worker2)..."
    $DC start worker1 >/dev/null 2>&1 || true
    $DC stop worker2 >/dev/null 2>&1 || true
    STOPPED_WORKER2=1

    while [ "$(alive_worker_count)" -ne 1 ] && [ "$elapsed" -lt "$WORKER_TIMEOUT" ]; do
      sleep 2
      elapsed=$((elapsed + 2))
    done

    local alive
    alive="$(alive_worker_count)"
    if [ "$alive" -ne 1 ]; then
      echo "[error] Expected 1 ALIVE Spark worker, master reports $alive after ${WORKER_TIMEOUT}s." >&2
      return 1
    fi
  elif [ "$target" -eq 2 ]; then
    echo "[cluster] Configuring 2 Spark workers (ensuring worker1 and worker2 are ALIVE)..."
    $DC start worker1 worker2 >/dev/null 2>&1
    STOPPED_WORKER2=0

    while [ "$(alive_worker_count)" -lt 2 ] && [ "$elapsed" -lt "$WORKER_TIMEOUT" ]; do
      sleep 2
      elapsed=$((elapsed + 2))
    done

    local alive
    alive="$(alive_worker_count)"
    if [ "$alive" -lt 2 ]; then
      echo "[error] Expected at least 2 ALIVE Spark workers, master reports $alive after ${WORKER_TIMEOUT}s." >&2
      return 1
    fi
  else
    local alive
    alive="$(alive_worker_count)"
    if [ "$alive" -lt "$target" ]; then
      echo "[error] Requested $target workers, but master only reports $alive ALIVE." >&2
      return 1
    fi
  fi

  echo "[cluster] Active workers confirmed: $(alive_worker_count) ALIVE"
}

has_recorded_run() {
  local pct="$1"
  local workers="$2"
  local run="$3"
  grep -Eq "^${pct},${workers},${run},[^,]+,[^,]+$" "$RESULTS_CSV"
}

next_log_path() {
  local base="${LOG_DIR}/pct${1}_w${2}_r${3}"
  local candidate="${base}.log"
  if [ ! -e "$candidate" ]; then
    printf '%s' "$candidate"
    return
  fi
  local attempt=2
  while [ -e "${base}_attempt${attempt}.log" ]; do
    attempt=$((attempt + 1))
  done
  printf '%s' "${base}_attempt${attempt}.log"
}

mkdir -p "$(dirname "$RESULTS_CSV")" "$LOG_DIR"
EXPECTED_HEADER="data_pct,workers,run,time_s,articles_per_sec"
if [ "$RESUME" = "1" ] && [ -s "$RESULTS_CSV" ] && [ "$(head -n1 "$RESULTS_CSV" | tr -d '\r')" = "$EXPECTED_HEADER" ]; then
  existing_count="$(tail -n +2 "$RESULTS_CSV" | grep -c '[^[:space:]]' || true)"
  echo "[init] Resuming with existing $RESULTS_CSV (${existing_count} recorded row(s) preserved)"
else
  printf '%s\n' "$EXPECTED_HEADER" > "$RESULTS_CSV"
  echo "[init] Wrote header to $RESULTS_CSV"
fi

TOTAL_RUNS=0
SKIPPED_RUNS=0
SUCCEEDED_RUNS=0
FAILED_RUNS=0

for workers in $WORKERS_LIST; do
  if ! [[ "$workers" =~ ^[1-9][0-9]*$ ]]; then
    echo "[error] Invalid worker count: '$workers'" >&2
    exit 1
  fi

  need_worker_runs=0
  for pct in $DATA_PCTS; do
    for run in $(seq 1 "$RUNS"); do
      if ! has_recorded_run "$pct" "$workers" "$run"; then
        need_worker_runs=1
        break 2
      fi
    done
  done

  if [ "$need_worker_runs" -eq 0 ]; then
    echo "[skip] All requested runs for workers=${workers} are already recorded in $RESULTS_CSV"
    for pct in $DATA_PCTS; do
      for run in $(seq 1 "$RUNS"); do
        TOTAL_RUNS=$((TOTAL_RUNS + 1))
        SKIPPED_RUNS=$((SKIPPED_RUNS + 1))
      done
    done
    continue
  fi

  configure_workers "$workers"

  for pct in $DATA_PCTS; do
    for run in $(seq 1 "$RUNS"); do
      TOTAL_RUNS=$((TOTAL_RUNS + 1))
      if has_recorded_run "$pct" "$workers" "$run"; then
        SKIPPED_RUNS=$((SKIPPED_RUNS + 1))
        echo "[skip] data_pct=${pct}% workers=${workers} run=${run}/${RUNS} already recorded in $RESULTS_CSV"
        continue
      fi

      run_log="$(next_log_path "$pct" "$workers" "$run")"
      echo "[run] data_pct=${pct}% workers=${workers} run=${run}/${RUNS} (driver_memory=${DRIVER_MEMORY}) ..."

      t_start="$($PY -c 'import time; print(f"{time.time():.6f}")')"
      if $DC exec -T master spark-submit \
          --master spark://master:7077 \
          --driver-memory "$DRIVER_MEMORY" \
          --total-executor-cores "$workers" \
          --executor-cores 1 \
          src/distributed/train_classify.py \
          --data-dir "$DATA_DIR" \
          --data-pct "$pct" \
          > "$run_log" 2>&1; then
        rc=0
      else
        rc=$?
      fi
      t_end="$($PY -c 'import time; print(f"{time.time():.6f}")')"

      if [ "$rc" -ne 0 ] || ! grep -q "Pipeline completed successfully." "$run_log"; then
        FAILED_RUNS=$((FAILED_RUNS + 1))
        echo "[FAIL] data_pct=${pct}% workers=${workers} run=${run} failed (exit=${rc}); not recorded in $RESULTS_CSV. See $run_log" >&2
        continue
      fi

      total_articles="$(grep -E '^Total articles:[[:space:]]+[0-9]+' "$run_log" | tail -n1 | awk '{print $3}' || true)"
      if [ -z "$total_articles" ] || [ "$total_articles" -le 0 ] 2>/dev/null; then
        FAILED_RUNS=$((FAILED_RUNS + 1))
        echo "[FAIL] data_pct=${pct}% workers=${workers} run=${run} could not parse article count; not recorded in $RESULTS_CSV. See $run_log" >&2
        continue
      fi

      metrics="$($PY -c "
t0 = float('$t_start')
t1 = float('$t_end')
dt = t1 - t0
n = int('$total_articles')
if dt <= 0:
    raise SystemExit(1)
print(f'{dt:.4f},{n / dt:.2f}')
" 2>/dev/null || true)"

      if [ -z "$metrics" ]; then
        FAILED_RUNS=$((FAILED_RUNS + 1))
        echo "[FAIL] data_pct=${pct}% workers=${workers} run=${run} produced invalid elapsed time; not recorded in $RESULTS_CSV. See $run_log" >&2
        continue
      fi

      time_s="${metrics%%,*}"
      articles_per_sec="${metrics##*,}"
      printf '%s,%s,%s,%s,%s\n' "$pct" "$workers" "$run" "$time_s" "$articles_per_sec" >> "$RESULTS_CSV"
      SUCCEEDED_RUNS=$((SUCCEEDED_RUNS + 1))
      echo "[ok]   data_pct=${pct}% workers=${workers} run=${run}: articles=${total_articles}, time=${time_s}s, throughput=${articles_per_sec} articles/s (log: $run_log)"
    done
  done
done

echo ""
echo "[summary] Total: ${TOTAL_RUNS} | Skipped: ${SKIPPED_RUNS} | Succeeded: ${SUCCEEDED_RUNS} | Failed: ${FAILED_RUNS}"
echo "[summary] Results written to ${RESULTS_CSV}"

if [ "$((SKIPPED_RUNS + SUCCEEDED_RUNS))" -eq 0 ] || [ "$SUCCEEDED_RUNS" -eq 0 -a "$FAILED_RUNS" -gt 0 ]; then
  echo "[error] Benchmark run failed." >&2
  exit 1
fi

if [ "$FAILED_RUNS" -gt 0 ]; then
  echo "[warn] ${FAILED_RUNS} run(s) failed and were omitted from ${RESULTS_CSV}." >&2
fi
