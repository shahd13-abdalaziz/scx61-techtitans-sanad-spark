# Progress Log — Mostafa Ashraf (Extension, Fault Tolerance & Failure Log)

**Date:** 2026-12-14  
**Cluster Hardware:** `Intel(R) Core(TM) i7-7820HQ CPU @ 2.90GHz` (4 cores, 8 logical CPUs), `31.85 GB` RAM; Docker Engine allocated `8` CPUs / `15.55 GiB` RAM (1 master + 2 workers × 1 core, 2 GB each).  
**Dataset:** Full SANAD Khaleej subset (`45,500` `.txt` articles across 7 balanced categories, `180,812,977` bytes; split `36,321` train / `9,179` test at `seed=42`).

## Milestones Completed `[RAN]`

1. **Real Docker Spark Cluster (`master` + `worker1` + `worker2`)**
   - Built images after fixing PyPI download timeout (`Dockerfile` `--default-timeout=600 --retries=15`, documented as `F-04`).
   - Verified `2` `ALIVE` workers via `benchmarks/_worker_states.py`.

2. **Partitioning Experiment (`make partitions` / `bash benchmarks/run_partitions.sh`)**
   - Executed all `16` runs on the full `45,500`-article dataset: `N = 2, 4, 8, 16` × (`1` discarded warm-up + `3` measured runs each).
   - Generated `results/partitions.csv`, `results/partitions_runs.csv`, and `docs/evidence/partitions_table.md`.
   - Best median training time and classification throughput occurred at `N = 8` (`39.0917 s`, `3407.9 articles/s`), while `N = 16` was slowest for training (`41.5098 s`) due to task scheduling and shuffle overhead on a 2-core cluster. Accuracy stayed constant at `0.9573` across all `N`.

3. **Fault Tolerance Experiment (`bash benchmarks/fault_tolerance.sh /data_fast/Khaleej`)**
   - Staged the exact `45,500`-file dataset in Docker volume `sanad_khaleej_data` (`/data_fast/Khaleej`, verified `45,500` files on `master`, `worker1`, and `worker2`) to eliminate Windows bind-mount 9P discovery latency (`F-05`).
   - Killed `worker2` (`172.19.0.4`) with `SIGKILL` mid-training (`[kill] 19:28:29 SIGKILL worker2 (job running: 1, fit started: 1)`).
   - Spark logged `Lost executor 1 on 172.19.0.4: worker lost: 172.19.0.4:33723 got disassociated`, reported `2` `Lost task` `FetchFailed` events, and completed all 3 runs on `worker1` (`172.19.0.3`) in `326 s` (`accuracy = 0.9573`).
   - Final verdict: **`VERDICT: VALID`** — **`RESULT : Spark RECOVERED: the job finished on the remaining worker.`** (exit code `0`).

4. **Verification & Failure Log (`docs/FAILURE_LOG.md`)**
   - Verified `tests/test_partition_stats.py` (`3 tests passed`) and Marwa's `src/distributed/train_classify.py --data-dir data/sample` (`Accuracy: 0.9048`, `F1 Score: 0.9044`, `Pipeline completed successfully.`).
   - Closed `F-03`, updated `F-01` and `F-02` with `[RAN]` cluster verification, and documented `F-04` and `F-05` with verbatim logs and preserved failure archives.
