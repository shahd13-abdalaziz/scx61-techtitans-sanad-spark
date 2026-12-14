
# SANAD: Arabic News Classification at Scale with Spark MLlib

**Pitch:** A distributed Arabic news classification system that uses Apache Spark MLlib to process large volumes of Arabic news articles efficiently.

**Team:** Tech Titans
**Course:** SCx61 - Distributed Computing
**Faculty:** Faculty of Computers and Artificial Intelligence, Benha University
**Semester:** Fall 2026

## Problem

News websites receive thousands of Arabic articles every day, making fast and accurate classification challenging. Processing all articles on a single machine may take too much time as the dataset grows.

SANAD explores how distributed processing with Apache Spark can improve classification throughput. The project evaluates the effect of dataset size, number of workers, caching, and partition count on performance.

## Dataset

The project uses the Khaleej subset of the SANAD Arabic news dataset.

- **Number of articles:** 45,500
- **Categories:** 7 balanced categories
- **Compressed dataset size:** Approximately 66.8 MB
- **Dataset directory:** `data/raw/Khaleej`

The dataset is not included in the repository.

To download and extract it, run:

```bash
bash data/download.sh
```

If automatic downloading fails because of Mendeley/Cloudflare restrictions, download `Khaleej.zip` manually from:

https://data.mendeley.com/datasets/57zpx667y9/2

Place the ZIP file inside `data/raw/`, then run the download script again.

The `data/sample` directory is included for quick checks.

## System Architecture

The following diagram illustrates the project's data flow, processing pipelines, Spark cluster, measurement scripts, and outputs.

![SANAD System Architecture](docs/architecture.jpg)

## Environment and Cluster Setup

The project uses Docker Compose to run an Apache Spark cluster consisting of:

- One Spark Master.
- Two Spark Workers.
- One CPU core and 2 GB memory allocated to each Worker.

The Spark Master Web UI is available at:

http://localhost:8081

The Spark application UI is available at port `4040` while an application is running.

## Quick Start

Start the Spark cluster:

```bash
make up
```

Run the serial baseline and distributed Spark pipeline on the included sample dataset:

```bash
make run
```

**Note:** `make run` uses `data/sample` for quick checks. It does not run the full 45,500-article dataset.

Run the project tests:

```bash
make test
```

Stop the cluster:

```bash
make down
```

## What Is Verified Today

The following results come from experiments on the full Khaleej dataset using the team laptop (Intel Core i7-7820HQ, 8 logical CPUs, 31.85 GB RAM; Docker allocated 8 CPUs / 15.55 GiB), except where explicitly identified as sample results.

| Check | Command | Result |
|---|---|---|
| Serial and Spark correctness | `make test` | 42/42 sample articles compared, 40 identical predictions (95.24%), identical actual labels; partition stats tests passed |
| Partition count vs throughput | `make partitions` | 4 partition counts, 1 warm-up and 3 measured runs each |
| Spark worker failure | `make fault` | `worker2` killed during training, verdict `VALID`, job recovered on `worker1` |
| Serial vs Spark at scale | `make bench` | 25%, 50%, and 100% data, with 1 and 2 workers and 3 runs |

Evidence files for the experiments are stored in `docs/evidence/` where applicable. Benchmark results are saved in `benchmarks/results.csv`, with the speedup chart in `docs/speedup.png`.

## Classification Pipelines

### 1. Serial Baseline

Implementation: `src/serial/train_classify.py`

The serial implementation uses Scikit-learn with:

- `TfidfVectorizer` for text feature extraction.
- `LogisticRegression` for classification.

It processes the articles in a single process and provides a baseline for comparing classification performance and execution time.

### 2. Distributed Spark Pipeline

Implementation: `src/distributed/train_classify.py`

The distributed implementation uses Apache Spark MLlib with the following stages:

1. `StringIndexer` - Converts category labels into numeric indices.
2. `RegexTokenizer` - Splits Arabic text into tokens.
3. `HashingTF` - Converts tokens into term-frequency features.
4. `IDF` - Applies inverse document frequency weighting.
5. `Normalizer` - Normalizes feature vectors.
6. `LogisticRegression` - Performs classification.

The pipeline supports different dataset percentages and caching.

## Running on the Full Dataset

After downloading and extracting the Khaleej dataset, both implementations can be executed on the full dataset.

Run the serial baseline:

```bash
docker compose exec master python src/serial/train_classify.py --data-dir data/raw/Khaleej
```

Run the distributed Spark pipeline:

```bash
docker compose exec master spark-submit --master spark://master:7077 src/distributed/train_classify.py --data-dir data/raw/Khaleej
```

Both implementations use a stratified 80/20 train-test split by default, with random seed `42`.

## Correctness Testing

Implementation: `tests/test_correctness.py`

The correctness test evaluates the serial and Spark implementations on the same test articles using a shared test list.

It verifies that:

- Both implementations evaluate the exact same article paths.
- Actual labels match for every article.
- Classification metrics are calculated for both implementations.
- Prediction agreement is measured overall and per category.

The evaluation reports:

- Accuracy
- Weighted Precision
- Weighted Recall
- Weighted F1
- Macro-F1
- Per-class metrics

Prediction agreement is reported rather than requiring identical predictions, since the serial and Spark implementations use different feature extraction approaches.

### Sample Test Results

The following results were obtained using the sample test set of 42 articles across 7 categories.

| Metric | Serial | Spark |
|---|---:|---:|
| Accuracy | 92.86% | 95.24% |
| Weighted Precision | 93.54% | 95.92% |
| Weighted Recall | 92.86% | 95.24% |
| Weighted F1 | 92.82% | 95.20% |
| Macro-F1 | 92.82% | 95.20% |

The two models agreed on 40 out of 42 predictions, giving an overall prediction agreement of 95.24%.

**Note:** These are sample-dataset results and should not be interpreted as full-dataset performance results.

## Our Extension: How the Number of Partitions Affects Throughput

### Research Question

Why does the partition count change Spark's performance, and is there a best value?

### Why It Matters

One partition corresponds to one task, and one core runs one task at a time.

Too few partitions may leave cores idle and make uneven partitions more costly. Too many partitions add scheduling and serialization overhead.

Also, `repartition(N)` causes a full shuffle, where data is transferred across the network and may be written to disk.

A common rule of thumb is about 2-4 partitions per core. Our cluster has two workers with one core each, so we expected the best value around 4-8 partitions. The experiment tests this hypothesis against actual measurements.

### Method

The experiment compares partition counts of:

- 2 partitions
- 4 partitions
- 8 partitions
- 16 partitions

The same 80/20 split with seed 42 is used for every run. Only the partition count changes.

Training and test data are repartitioned and cached. The caches are materialized before timing.

For each partition count, the experiment performs:

- One warm-up run that is discarded.
- Three measured runs.
- Median calculation across the three measured runs.

### Results

The following results are from `results/partitions.csv`.

Hardware: Intel Core i7-7820HQ, 8 logical CPUs, 31.85 GB RAM. Docker allocated 8 CPUs / 15.55 GiB, with one master and two workers at 1 core each.

| Partitions | Train time, median (s) | Classification (articles/s), median | Accuracy |
|---:|---:|---:|---:|
| 2 | 40.04 | 3334.9 | 0.9573 |
| 4 | 39.59 | 3285.1 | 0.9573 |
| 8 | 39.09 | 3407.9 | 0.9573 |
| 16 | 41.51 | 3356.2 | 0.9573 |

Run-to-run details for each partition count are in `docs/evidence/partitions_runs.csv`. The results table is generated from the CSV by `benchmarks/make_partition_report.py`.

### Analysis

Training time and throughput are nearly flat across the tested partition counts:

- Median training times range from 39.09 to 41.51 seconds.
- Median throughput ranges from 3,285 to 3,408 articles per second.
- Accuracy is identical at 0.9573 for every partition count.

The small differences in training time and throughput are within the observed run-to-run variation.

The results suggest that partition count is not the main performance bottleneck on this cluster. With two worker cores and a 45,500-article corpus, the shuffle and model fitting are more significant than simply increasing the number of partitions.

The 4-8 partition range (2-4 partitions per core) remains a sensible default. Adding more workers or using a larger corpus may have a greater impact than increasing the partition count alone.

### Running the Experiment

Make sure the Spark cluster is running and the full dataset is available.

Run:

```bash
make partitions
```

The script uses the full dataset by default.

A quick smoke test can be run using the sample dataset:

```bash
bash benchmarks/run_partitions.sh data/sample 0 1
```

Implementation: `src/extension/partition_experiment.py`

Output files:

- `results/partitions.csv` - Aggregated results, including medians.
- `results/partitions_runs.csv` - Individual measured runs.

## Bonus: Fault Tolerance

Implementation: `benchmarks/fault_tolerance.sh`

The fault-tolerance experiment investigates Spark's behavior when a Worker fails during a training job.

The script uses the full dataset by default and starts a Spark job with 8 partitions. It then sends a `SIGKILL` to `worker2` while the job is running.

The experiment checks:

- Whether `worker2` had an executor before the failure.
- Whether training had started before the Worker was killed.
- Whether the job was still running at kill time.
- Whether the driver logged the executor loss.
- Whether the Master stopped reporting `worker2` as ALIVE.

The script reports one of the following outcomes:

- **VALID:** The required evidence confirms that the Worker was killed during the job and Spark detected the executor loss.
- **INCONCLUSIVE:** The required evidence was not available, so the experiment cannot establish what happened.

For a valid run, the script also reports whether the job completed successfully or failed after the Worker loss. It then restarts `worker2`.

### Verified Result (Full Dataset, 2026-12-14)

The worker failure was verified rather than assumed:

- `worker2` had an executor.
- Training had started.
- The job was still running when the worker was killed.
- The driver logged the executor loss.
- The Master listed `worker2` as `DEAD`.

The verdict was **VALID**, and Spark **recovered**. Lost tasks were re-run on `worker1`, and the job finished successfully with exit code 0 in 326 seconds after the kill. Accuracy remained unchanged at 0.9573.

Evidence files:

- `docs/evidence/fault_tolerance_summary.txt`
- `docs/evidence/fault_tolerance_key_lines.log`
- `docs/evidence/fault_run.csv`
- `results/fault_tolerance.log` - Full driver log.

The failure log (`docs/FAILURE_LOG.md`) records two bugs found in the script while developing the experiment:

- F-01: Median calculation from too few samples.
- F-02: A fault test that could pass without actually testing a fault.

Run the experiment using:

```bash
make fault
```

Output files:

- `results/fault_tolerance_summary.txt` - Experiment report.
- `results/fault_tolerance.log` - Full driver log.

Observations and failure evidence are documented in `docs/FAILURE_LOG.md`.

## Project Structure

The following tree shows the main project files and directories.

```text
SANAD/
├── data/
│   ├── sample/
│   ├── download.sh
│   └── raw/
├── src/
│   ├── serial/
│   │   └── train_classify.py
│   ├── distributed/
│   │   └── train_classify.py
│   └── extension/
│       └── partition_experiment.py
├── tests/
│   ├── test_correctness.py
│   └── test_partition_stats.py
├── benchmarks/
│   ├── run_benchmarks.sh
│   ├── run_partitions.sh
│   ├── fault_tolerance.sh
│   ├── plot_results.py
│   ├── _worker_states.py
│   └── results.csv
├── docs/
│   ├── architecture.jpg
│   ├── FAILURE_LOG.md
│   └── screenshots/
│       └── spark-ui-2-workers.png
├── web/
├── CONTRIBUTIONS.md
├── requirements.txt
├── docker-compose.yml
├── Dockerfile
├── Makefile
├── .gitignore
└── README.md
```
