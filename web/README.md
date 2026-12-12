# web/ - local dashboard for the SANAD project

A small Flask page that runs the repository's own `Makefile` targets from the browser and shows the
files the pipeline writes. It is a thin wrapper: every button is a `make <target>` subprocess, and the
results page only reads `benchmarks/results.csv`, `results/partitions.csv`,
`results/fault_tolerance_summary.txt` and `docs/speedup.png`. No pipeline code lives here, and no
number is ever filled in by hand.

## Requirements

Python 3.9+ with Flask (`pip install -r web/requirements.txt`), plus what the project already needs:
Docker Desktop with `docker compose`, and `make`.

## How to run it

    pip install -r web/requirements.txt
    python web/app.py            # then open http://127.0.0.1:8000

## What each button does

| Button | Runs | Writes |
|---|---|---|
| Check environment | `make` / `docker` / `docker compose` version checks, then `docker compose ps` | nothing |
| Start cluster | `make up` | containers, Spark UI on http://localhost:8081 |
| Run pipeline | `make run` | serial baseline, then spark-submit on `data/sample` |
| Run tests | `make test` | correctness + partition-statistics tests |
| Benchmarks | `make bench` (optional `DATA_DIR`, `WORKERS`, `RUNS`) | `benchmarks/results.csv`, `docs/speedup.png` |
| Partition experiment | `make partitions` | `results/partitions.csv`, `results/partitions_runs.csv` |
| Fault tolerance | `make fault` | `results/fault_tolerance_summary.txt`, `results/fault_tolerance.log` |
| Cluster logs | `make logs` | nothing; streams until you press Stop |
| Stop cluster | `make down` | nothing |

The output streams into the console panel with the command, the log and the exit code. Only one run
runs at a time; Stop sends SIGTERM to `make` and its children.

## Results page

Reads the files, does not cache them:

- `benchmarks/results.csv` - averaged per (data size, workers). Speedup is `T(1 worker) / T(N workers)`
  on the same data size, efficiency is `speedup / N` (the same arithmetic as `benchmarks/plot_results.py`).
  The bar chart is drawn from those numbers.
- `results/partitions.csv` - shown as written by the experiment, columns and all.
- `results/fault_tolerance_summary.txt` - shown as text; `INCONCLUSIVE` appears exactly as the script prints it.

If a file is missing or holds only its header, the page says so and shows no numbers.

## Limits (on purpose)

- Binds `127.0.0.1` only and has no login: it can start Docker commands, so it is for the demo laptop,
  not for exposing on the network.
- Requires `make`. On Windows, run it inside WSL or Git Bash with GNU make installed, or point it at a
  binary: `python web/app.py --make "C:\path\to\make.exe"`. If `make` is missing, the environment check
  says so and the log tells you what to install.
- A run is stopped after 3 hours.
- Stop stops the `make` process. Containers started by `make up` keep running until `make down`.

## Running the targets by hand (no dashboard, no make)

    docker compose up -d --build
    docker compose exec master python src/serial/train_classify.py --data-dir data/sample
    docker compose exec master spark-submit --master spark://master:7077 src/distributed/train_classify.py --data-dir data/sample
    docker compose exec master python tests/test_correctness.py
    docker compose exec master python tests/test_partition_stats.py
    docker compose down

The experiments are the shell scripts in `benchmarks/`, exactly as the Makefile calls them.
