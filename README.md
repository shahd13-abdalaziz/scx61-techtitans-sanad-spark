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

**Results** (to be filled from `results/partitions.csv`; hardware: ______):

| Partitions | Train time (s) | Classification (articles/s) | Accuracy |
|-----------:|---------------:|----------------------------:|---------:|
| 2  |  |  |  |
| 4  |  |  |  |
| 8  |  |  |  |
| 16 |  |  |  |

**Analysis.** (Write after measuring: where the curve peaks, the task count and shuffle read/write per
stage in the Spark UI, and why throughput drops at 16.)

### Bonus: fault tolerance

`make fault` SIGKILLs `worker2` (a crash, not a graceful stop) in the middle of a training job on the full
data, then checks from evidence that a worker really died: worker2 had an executor, the job was still
running at kill time, the driver logged the executor loss, and the master no longer lists worker2 as
ALIVE. If any of these is missing the script prints `INCONCLUSIVE` instead of a result. Report:
`results/fault_tolerance_summary.txt`; driver log: `results/fault_tolerance.log`.
What we expect (to be verified): lost tasks are re-run on the remaining worker, lost cached partitions are
recomputed from lineage, a task is retried up to `spark.task.maxFailures` (4) times, and the job finishes
slower. Observations go in `docs/FAILURE_LOG.md`.
