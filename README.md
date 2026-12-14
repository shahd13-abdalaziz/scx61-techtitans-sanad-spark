# SANAD: Arabic News Classification at Scale with Spark MLlib

**Pitch:** A distributed Arabic news classification system that uses Apache Spark MLlib to process large volumes of news articles efficiently.

**Team: Tech Titans**

- Shahd Abdelaziz — [@shahd13-abdalaziz](https://github.com/shahd13-abdalaziz)
- Shrouq Hany — [@shrouq-hany163](https://github.com/shrouq-hany163)
- Marwa Lotfy — [@Marwalotfy1](https://github.com/Marwalotfy1)
- Mostafa Ashraff — [@mostafaashraff939-afk](https://github.com/mostafaashraff939-afk)
- Mustafa Eldegwey — [@Mustafa-Eldegwey](https://github.com/Mustafa-Eldegwey)
- Malak Samy — [@MalakSamy23](https://github.com/MalakSamy23)

**Course:** SCx61 Distributed Computing, BFCAI Benha University, Fall 2026.

## Problem

News websites receive thousands of Arabic articles every day, making fast and accurate classification a challenging task. Processing all articles on a single machine may take too much time as the dataset grows. SANAD explores how distributed processing with Apache Spark can improve classification throughput. The project evaluates the effect of dataset size, number of workers, and caching on performance.


## Quick start

```bash
make up                       # Spark master + 2 workers (UI: http://localhost:8081)
bash data/download.sh         # full Khaleej data (data/sample is committed for quick checks)
make run                      # serial baseline, then the Spark pipeline (src/distributed)
make test                     # tests
make down
```

## What is verified today

Every number below comes from a run on the full Khaleej data on the team laptop (Intel Core i7-7820HQ,
8 logical CPUs, 31.85 GB RAM; Docker allocated 8 CPUs / 15.55 GiB), not from a mock or a sample.

| Check | Command | Result |
|---|---|---|
| Serial and Spark agree article by article | `make test` | 42/42 sample articles compared, 40 identical predictions (95.24%), identical actual labels; `tests/test_partition_stats.py` 3/3 passed |
| Partition count vs throughput | `make partitions` | 4 values of N, 1 warm-up + 3 measured runs each; results in the extension section below |
| Spark survives a worker crash | `make fault` | worker2 SIGKILLed mid-training, verdict `VALID`, job recovered on worker1 in 326 s |
| Serial vs Spark at scale | `make bench` | 25/50/100% data x 1 and 2 workers x 3 runs; rows land in `benchmarks/results.csv`, chart in `docs/speedup.png` |

Evidence files for the first three live in `docs/evidence/`. Anything not measured yet says so in place.

## Our extension: how the number of partitions affects throughput

**Question:** why does the partition count change Spark's performance, and is there a best value?

**Why it matters.** One partition = one task, and one core runs one task at a time. Too few partitions
leave cores idle and make uneven partitions hurt more. Too many add scheduling and serialization
overhead per task, and `repartition(N)` is itself a full shuffle (data is written to disk and sent over
the network). The usual rule of thumb is about 2-4 partitions per core. Our cluster is 2 workers x 1 core,
so we expect the best value around 4-8 (a hypothesis, to be checked against the measurements below).

**Method.** Same 80/20 split (seed 42) for every run; only `repartition(N)` changes, N in {2, 4, 8, 16}.
Data is cached and materialized before timing (caching is a project requirement, so it is not part of the
extension). Per N: 1 discarded warm-up run + 3 measured runs; we report the **median** of the 3 and keep
every run in `results/partitions_runs.csv`. Use the full data: `data/sample` has only 42 test articles,
so its throughput is noise.

```bash
make partitions                                       # full data, 1 warm-up + 3 runs per N
bash benchmarks/run_partitions.sh data/sample 0 1     # quick smoke test only
```

Code: `src/extension/partition_experiment.py`. Output: `results/partitions.csv`
(median/min/max/stdev per N). All containers share one host CPU, so absolute numbers depend on the laptop.

**Results** (from `results/partitions.csv`; hardware: Intel Core i7-7820HQ, 8 logical CPUs, 31.85 GB RAM;
Docker allocated 8 CPUs / 15.55 GiB, one master + two workers at 1 core each):

| Partitions | Train time, median (s) | Classification (articles/s), median | Accuracy |
|-----------:|-----------------------:|------------------------------------:|---------:|
| 2  | 40.04 | 3334.9 | 0.9573 |
| 4  | 39.59 | 3285.1 | 0.9573 |
| 8  | 39.09 | 3407.9 | 0.9573 |
| 16 | 41.51 | 3356.2 | 0.9573 |

Run-to-run detail per N is in `docs/evidence/partitions_runs.csv`; the table above is generated from the
CSV by `benchmarks/make_partition_report.py`, not typed by hand.

**Analysis.** Training time and throughput are flat across N: the medians span 39.09-41.51 s (1.06x) and
3,285-3,408 articles/s (1.04x), and both spreads sit inside the run-to-run noise (largest stdev 1.89 s and
964 articles/s; one N=4 run dropped to 1,850/s). Accuracy is identical at 0.9573 for every N, so the
partition count changes neither speed nor quality here. The honest conclusion on this cluster is that the
partition count is not the bottleneck: with two worker cores and a 45,500-article corpus, Spark spends its
time in the shuffle and the model fit rather than in starving or overloading two cores. The 4-8 range
(2-4 partitions per core) remains the sensible default, and what would move the needle next is more
workers or a larger corpus, not more partitions.

### Bonus: fault tolerance

`make fault` SIGKILLs `worker2` (a crash, not a graceful stop) in the middle of a training job on the full
data, then checks from evidence that a worker really died: worker2 had an executor, the job was still
running at kill time, the driver logged the executor loss, and the master no longer lists worker2 as
ALIVE. If any of these is missing the script prints `INCONCLUSIVE` instead of a result. Report:
`results/fault_tolerance_summary.txt`; driver log: `results/fault_tolerance.log`.
**Result (full data, 2026-12-14).** The kill was verified rather than assumed: worker2 had an executor,
training had started, the job was still running at kill time, the driver logged the executor loss, and the
master listed worker2 as `DEAD`. Verdict `VALID`, and Spark **recovered**: the lost tasks were re-run on
`worker1`, the job finished with exit code 0 in 326 s after the kill, accuracy unchanged at 0.9573. Evidence:
`docs/evidence/fault_tolerance_summary.txt`, `docs/evidence/fault_tolerance_key_lines.log`,
`docs/evidence/fault_run.csv`; the full driver log is `results/fault_tolerance.log`. The failure log
(`docs/FAILURE_LOG.md`) records the two bugs found in the script itself while getting to this result
(F-01 median from too few samples, F-02 a fault test that could pass without testing a fault).
