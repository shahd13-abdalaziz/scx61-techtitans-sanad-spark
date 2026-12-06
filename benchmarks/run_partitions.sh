#!/usr/bin/env bash
# Partitioning experiment: 2 / 4 / 8 / 16 partitions. Cluster must be up (make up).
#   bash benchmarks/run_partitions.sh [data-dir] [warmup] [repeats]
# Defaults: full data, 1 discarded warm-up + 3 measured runs per N.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
DATA="${1:-data/raw/Khaleej}"
WARMUP="${2:-1}"
REPEATS="${3:-3}"
mkdir -p results
docker compose exec -T master spark-submit --master spark://master:7077 \
  src/extension/partition_experiment.py \
  --data-dir "${DATA}" --partitions 2 4 8 16 --warmup "${WARMUP}" --repeats "${REPEATS}" \
  --out results/partitions.csv
echo "[done] results/partitions.csv (medians) and results/partitions_runs.csv (every measured run)"
