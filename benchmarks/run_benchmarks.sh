#!/usr/bin/env bash
# Runs the benchmarks of the project. Cluster must be up (make up). Full data: bash data/download.sh
#   bash benchmarks/run_benchmarks.sh
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
bash benchmarks/run_partitions.sh "${1:-data/raw/Khaleej}"
