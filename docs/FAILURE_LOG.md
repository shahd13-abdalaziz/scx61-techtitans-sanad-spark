# Failure Log

> Rule: log every error from day one (yours or a teammate's): the exact error text and what we tried.
> Step 1: paste it in the **Raw Error Inbox**. Step 2: promote the important ones to a full entry.
> Final version = the full entries (symptom → hypotheses → tests → root cause → fix → verification → AI use).
>
> **Evidence labels used below:** `[RAN]` = executed, output pasted. `[MOCK]` = executed against a fake
> `docker` stand-in, not a real cluster. `[REVIEW]` = found by reading the code/repo, not by running it.

---

## Raw Error Inbox (quick capture, no polish needed)

| # | Date | Who | Where (file / command) | Exact error text / observation | What we tried | Status |
|---|------|-----|------------------------|--------------------------------|---------------|--------|
| 1 | 2026-12-06 | Mostafa (review) | `benchmarks/partition_experiment.py` v1, `--repeats 3` | no error, wrong statistic: only 2 samples kept, "median" = 30.5 for runs 10/11/50 | split into `--warmup` and `--repeats` | fixed → F-01 |
| 2 | 2026-12-06 | Mostafa (review) | `benchmarks/fault_tolerance.sh` v1 | no error, false positive: reports "FINISHED despite losing worker2" even if the kill hit nothing | rewrote with evidence checks | fixed → F-02 |
| 3 | 2026-12-06 (closed 2026-12-14) | Mostafa | `make run`, 2nd command | `src/distributed/train_classify.py` was missing in early snapshot (`ls src/distributed/` was empty) | verified `src/distributed/train_classify.py` exists (`d0554ff`) and ran on cluster `[RAN]` | closed → F-03 |
| 4 | 2026-12-14 | Mostafa | `docker compose up -d --build` (`Dockerfile:4`) | `pip._vendor.urllib3.exceptions.ReadTimeoutError: HTTPSConnectionPool(host='files.pythonhosted.org', port=443): Read timed out.` | added `--default-timeout=600 --retries=15` to `Dockerfile` and built `master` image first | fixed → F-04 |
| 5 | 2026-12-14 | Mostafa | `bash benchmarks/fault_tolerance.sh /data_fast/Khaleej` | `pyspark.errors.exceptions.captured.IllegalArgumentException: java.net.URISyntaxException: Expected scheme-specific part at index 2: D:` (plus ~67 min `./:/app` 9P discovery > `START_TIMEOUT=600`) | staged 45,500 files in Docker volume `sanad_khaleej_data` (`/data_fast/Khaleej`) and ran with `MSYS_NO_PATHCONV=1` | fixed → F-05 |

---

## Full Entries

### F-01: Benchmark "median" was computed from only 2 samples

- **Date / Author:** 2026-12-06 / Mostafa
- **Symptom:** `--repeats 3` was supposed to give a median of 3 runs. The code dropped the first run as warm-up
  *out of the 3*, so only 2 runs were left, and the median of 2 numbers is just their mean. One slow run
  moves it a lot. `[REVIEW]`
- **Hypotheses:**
  1. Warm-up was subtracted from `--repeats` instead of being extra. (most likely)
  2. Even N makes `statistics.median` average the middle two.
  3. The cold first run is not the only noisy one (GC, other containers on the same CPU).
- **Tests:**

  | Hypothesis | Test we ran | Result |
  |------------|-------------|--------|
  | 1 | simulate runs `[10, 11, 50]`, drop the first as v1 did | `[RAN]` kept 2 samples, median = **30.5**, a value that never happened |
  | 2 | same as above | confirmed: with 2 samples median = mean |
  | 3 | run full `2/4/8/16` partition suite on the real Docker Spark cluster (`45,500` articles) | `[RAN]` exposed real run-to-run variance: `train_s_stdev` up to `1.8936 s` (`N=4`, min `36.6425 s`, max `40.1776 s`) and `classify_s_stdev` up to `1.3463 s` |

- **Root cause:** warm-up and measured runs shared one counter (H1), so the sample size was `repeats - 1`.
- **Fix:** separate `--warmup W` (discarded) and `--repeats R` (measured, default 3, a warning is printed if R is even);
  every measured run saved to `results/partitions_runs.csv`; median/min/max/stdev per N in `results/partitions.csv`.
- **Verification:** `[RAN]` `python tests/test_partition_stats.py` → `3 tests passed`
  (median of `[10, 50, 11]` = 11.0, i.e. the outlier no longer leaks into the result; 0 runs raises an error).
  `[RAN]` Verified on the real Docker Spark cluster (`2026-12-14`) across `N = 2, 4, 8, 16` on all `45,500` articles (`36,321` train / `9,179` test, 1 warm-up + 3 measured runs per `N`): `results/partitions.csv` and `results/partitions_runs.csv` recorded real medians, mins, maxes, and stdevs.
- **AI use:** asked Claude to fix the benchmark run count; it found the shared-counter cause, wrote the fix and the unit test.
  We checked the arithmetic ourselves by running the old logic (30.5).

### F-02: Fault-tolerance script could report success without testing a worker failure

- **Date / Author:** 2026-12-06 / Mostafa
- **Symptom:** v1 slept a fixed 40 s, ran `docker compose stop worker2`, then printed "job FINISHED despite
  losing worker2" if the job exit code was 0. `[REVIEW]`
- **Hypotheses:**
  1. The fixed sleep can fire before the job starts or after it ends, so the kill hits nothing.
  2. `docker compose stop` sends SIGTERM (graceful), which is not a crash.
  3. The final `grep` fallback hides the absence of any loss evidence (`(no matching lines)`).
- **Tests:** `[MOCK]` v2 run against a fake `docker` in three scenarios:

  | Scenario | What the script reported |
  |----------|--------------------------|
  | A. job long enough, loss logged | exit 0, `VERDICT: VALID`, `Spark RECOVERED`, worker2 `not ALIVE (DEAD)` |
  | B. job ends before the kill (the v1 failure mode) | exit 2, `INCONCLUSIVE: the job was not running when worker2 was killed` |
  | C. kill happens but no executor-loss line in the driver log | exit 2, `INCONCLUSIVE: no executor-loss line for worker2` |

  Scenario B is exactly where v1 would have printed "FINISHED despite losing worker2".
- **Root cause:** v1 never checked that a failure was injected *during* work, only that the job ended OK.
- **Fix:** kill with `docker compose kill` (SIGKILL); trigger on the `[phase] fit-start` marker instead of `sleep`;
  verify worker2 had an executor (`Executor added ... <worker2 ip>`), the job was alive at kill time, the driver log
  *after the kill* has `Lost executor` / `ExecutorLostFailure` for worker2's IP, and the master no longer lists worker2
  as ALIVE; otherwise exit 2 `INCONCLUSIVE`. Writes `results/fault_tolerance_summary.txt`.
- **Verification:** `[MOCK]` as in the table (kept as historical harness check). `[RAN]` Verified on the real Docker Spark cluster (`2026-12-14`, `bash benchmarks/fault_tolerance.sh /data_fast/Khaleej`): exit `0`, `VERDICT: VALID. worker2 was killed mid-job and Spark noticed.`, `RESULT : Spark RECOVERED: the job finished on the remaining worker.` (`[kill] 19:28:29 SIGKILL worker2`, `ERROR TaskSchedulerImpl: Lost executor 1 on 172.19.0.4: worker lost: 172.19.0.4:33723 got disassociated`, `2` `Lost task` `FetchFailed` lines, finished on `worker1` in `326s`, `accuracy = 0.9573`). Evidence saved in `results/fault_tolerance_summary.txt`, `results/fault_tolerance.log`, and `docs/evidence/fault_tolerance_key_lines.log`.
- **AI use:** asked Claude to fix the script and prove it tests a real failure; it rewrote it and built the mock
  harness. The mock only proves the script's control flow, not Spark's behaviour.

### F-03: Stale entry: `make run` pointed to `src/distributed/train_classify.py` before it was merged (closed)

- **Date / Author:** opened 2026-12-06, closed 2026-12-14 / Mostafa
- **Symptom:** the 2nd command of `make run` calls `spark-submit --master spark://master:7077 src/distributed/train_classify.py --data-dir data/sample`, and an early snapshot showed `src/distributed/` containing only `.gitkeep`. `[REVIEW]`
- **Hypotheses:** 1. Marwa's Spark MLlib pipeline was not merged into our local snapshot yet. 2. It lived on another branch / different path.
- **Tests:**

  | Hypothesis | Test we ran | Result |
  |---|---|---|
  | 1 | `git pull` + `ls -la src/distributed` + `git log --reverse -- src/distributed/train_classify.py` | `[RAN]` file exists (`13,254` bytes); first committed `d0554ff` (2026-12-06), updated `e0410bf` (2026-12-13) |
  | 2 | `docker compose exec -T master spark-submit --master spark://master:7077 src/distributed/train_classify.py --data-dir data/sample` | `[RAN]` exited cleanly: `Predictions evaluated: 42`, `Accuracy: 0.9048`, `Precision: 0.9116`, `Recall: 0.9048`, `F1 Score: 0.9044`, `Pipeline completed successfully.` |

- **Root cause:** the entry was opened against a pre-merge local snapshot before Marwa's commits landed on `main`.
- **Fix:** verified `src/distributed/train_classify.py` on `main` and executed it end-to-end on the Docker Spark cluster; closed F-03.
- **Verification:** `[RAN]` directory listing, git commit history (`d0554ff` → `e0410bf`), and live `spark-submit` execution on `data/sample` all succeeded.
- **AI use:** Claude spotted the mismatch on the 2026-12-06 snapshot; Antigravity executed the live cluster verification on 2026-12-14.

### F-04: Docker image build timed out downloading `pyspark-3.5.3.tar.gz` from PyPI

- **Date / Author:** 2026-12-14 / Mostafa
- **Symptom:** `docker compose up -d --build` failed twice during `Dockerfile` step 4 (`RUN pip install --no-cache-dir -r requirements.txt`) while downloading `pyspark-3.5.3.tar.gz` (`317.3 MB`), exiting with code `2`: `[RAN]`
  ```text
  pip._vendor.urllib3.exceptions.ReadTimeoutError: HTTPSConnectionPool(host='files.pythonhosted.org', port=443): Read timed out.
  target worker1: failed to solve: process "/bin/sh -c pip install --no-cache-dir -r requirements.txt" did not complete successfully: exit code: 2
  ```
- **Hypotheses:**
  1. `pip`'s default 15 s socket read timeout is too short for a `317.3 MB` package over a throttled connection (~300 KB/s) shared across 3 parallel service builds (`master`, `worker1`, `worker2`).
  2. Host DNS/connectivity to PyPI is completely down.
- **Tests:**

  | Hypothesis | Test we ran | Result |
  |---|---|---|
  | 2 | Fetch 1 MB of `pyspark-3.5.3.tar.gz` from `files.pythonhosted.org` on the host | `[RAN]` succeeded at `306 KB/s` (connectivity works, bandwidth is ~15–25 min for 317 MB) |
  | 1 | Add `--default-timeout=600 --retries=15` in `Dockerfile` and run `docker compose build master` first | `[RAN]` downloaded `317.3 MB`, built `pyspark-3.5.3-py2.py3-none-any.whl`, `Successfully installed`, `Image scx61-techtitans-sanad-spark-master Built`; `worker1`/`worker2` then reused cache |

- **Root cause:** `pip`'s default 15 s read timeout combined with 3 concurrent `docker compose` builds competing for ~300 KB/s bandwidth caused transient read stalls to abort the build (preserved in `handoff_results.fail_up.zip` and `handoff_results.fail_up2.zip`).
- **Fix:** updated `Dockerfile` line 4 to `RUN pip install --no-cache-dir --default-timeout=600 --retries=15 -r requirements.txt` and built `master` before bringing up all 3 services.
- **Verification:** `[RAN]` `docker compose up -d --build` brought up `master`, `worker1`, and `worker2` with `2` `ALIVE` workers (`benchmarks/_worker_states.py`).
- **AI use:** Antigravity diagnosed the PyPI download rate, applied the approved `Dockerfile` timeout/retry flags, and verified the cluster startup.

### F-05: Windows bind-mount 45,500-file latency and Git Bash MSYS path rewriting broke `fault_tolerance.sh` input path

- **Date / Author:** 2026-12-14 / Mostafa
- **Symptom:**
  1. Reading `45,500` individual `.txt` files over the Windows `./:/app` bind mount took ~67 minutes before `[phase] fit-start` (`35.5` min driver glob + `5.5` min Job 0 leaf-listing + `~26` min Job 1 `df.count()`), exceeding `fault_tolerance.sh`'s `START_TIMEOUT=600` (10 min). `[RAN]`
  2. Passing a container-local Linux path `/data_fast/Khaleej` from Git Bash without `MSYS_NO_PATHCONV=1` failed immediately (`job exit code = 1`, `VERDICT: INCONCLUSIVE`): `[RAN]`
     `pyspark.errors.exceptions.captured.IllegalArgumentException: java.net.URISyntaxException: Expected scheme-specific part at index 2: D:` (preserved in `handoff_results/logs/fault_msys_pathconv.log`).
- **Hypotheses:**
  1. Spark's `spark.read.text(.../*/*.txt)` issues per-file `stat`/`open` calls across the Windows NTFS → WSL2 9P `./:/app` bind mount.
  2. Git Bash's MSYS2 path converter rewrote `/data_fast/Khaleej` into `D:/Git/data_fast/Khaleej` before `docker.exe` passed it to the Linux container.
- **Tests:**

  | Hypothesis | Test we ran | Result |
  |---|---|---|
  | 1 | Compare `ls /app/data/raw/Khaleej/Culture \| wc -l` vs Spark `Job 0`/`Job 1` on `/app/data/raw/Khaleej` vs Docker-managed volume `/data_fast/Khaleej` (`45,500` files, `180,812,977` bytes) | `[RAN]` `ls` took `0.026s`, Spark `globStatus` + `Job 0` + `Job 1` took ~67 min on `./:/app` vs ~2 min on `/data_fast/Khaleej` |
  | 2 | Run `MSYS_NO_PATHCONV=1` with `bash benchmarks/fault_tolerance.sh /data_fast/Khaleej` | `[RAN]` `URISyntaxException` gone; `fit-start` reached within timeout, `worker2` killed mid-job, `VERDICT: VALID` |

- **Root cause:** per-file Spark I/O across Windows 9P bind mount is ~30x slower than Linux ext4 inside a Docker volume, and Git Bash rewrites leading-slash CLI arguments into Windows paths (`D:/Git/...`) unless `MSYS_NO_PATHCONV=1` is set.
- **Fix:** extracted the exact `45,500`-file `Khaleej.zip` dataset into Docker volume `sanad_khaleej_data` mounted at `/data_fast` across `master`, `worker1`, and `worker2` (verified `45,500` `.txt` files on all 3 containers), and ran `fault_tolerance.sh /data_fast/Khaleej` with `MSYS_NO_PATHCONV=1`.
- **Verification:** `[RAN]` `fault_tolerance.sh /data_fast/Khaleej` exited `0` with `VERDICT: VALID` and `RESULT : Spark RECOVERED: the job finished on the remaining worker.` (`results/fault_tolerance_summary.txt`, `results/fault_tolerance.log`).
- **AI use:** Antigravity diagnosed the Spark UI job timings and MSYS path rewrite, provisioned the Docker volume, verified dataset parity, and ran the recovery test.

---

## Evidence: serial baseline on the committed sample `[RAN]` 2026-12-06 (CPU only, python 3.12, scikit-learn 1.9.1)

```text
articles:            210
categories (7):      Culture, Finance, Medical, Politics, Religion, Sports, Tech
split:               train=168 test=42 (test_size=0.2, random_state=42, stratified)
training time:       0.30 s
accuracy:            0.9286
classification:      42 articles in 0.01 s = 3249.3 articles/second
```

Note: 42 test articles → the speed figure is noise. The full-data reference (`data/README.md`: 18.41 s, 0.9791,
4,253.7 articles/s) was measured by someone else on another laptop.
