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
| 3 | 2026-12-06 | Mostafa (review) | `make run`, 2nd command | `src/distributed/train_classify.py` does not exist (`ls src/distributed/` is empty) | waiting for Marwa's pipeline | open → F-03 |
| 4 |  |  |  | *(add real cluster errors here: paste the exact text)* |  |  |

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
  | 3 | not testable here; needs the real cluster | open: `*_stdev` / `*_max` columns now expose it |

- **Root cause:** warm-up and measured runs shared one counter (H1), so the sample size was `repeats - 1`.
- **Fix:** separate `--warmup W` (discarded) and `--repeats R` (measured, default 3, a warning is printed if R is even);
  every measured run saved to `results/partitions_runs.csv`; median/min/max/stdev per N in `results/partitions.csv`.
- **Verification:** `[RAN]` `python tests/test_partition_stats.py` → `3 tests passed`
  (median of `[10, 50, 11]` = 11.0, i.e. the outlier no longer leaks into the result; 0 runs raises an error).
  **Not yet verified on the real Spark cluster.**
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
- **Verification:** `[MOCK]` as in the table. **The real proof is a run on the cluster that prints `VERDICT: VALID`
  with the real driver log in `results/fault_tolerance.log`: not done yet.** Real Spark log wording may differ from
  the patterns; if it prints INCONCLUSIVE on a valid kill, open `results/fault_tolerance.log` and adjust the grep patterns.
- **AI use:** asked Claude to fix the script and prove it tests a real failure; it rewrote it and built the mock
  harness. The mock only proves the script's control flow, not Spark's behaviour.

### F-03: `make run` points to a script that does not exist yet

- **Date / Author:** 2026-12-06 / Mostafa
- **Symptom:** the 2nd command of `make run` calls `spark-submit ... src/distributed/train_classify.py data/sample`,
  but `src/distributed/` contains only `.gitkeep`. `[REVIEW]` (`ls src/distributed/` → empty). Exact runtime error text: *(paste it here the first time someone runs it)*.
- **Hypotheses:** 1. Marwa's Spark MLlib pipeline is not merged yet. (most likely) 2. It lives on another branch / different path.
- **Tests:** list the folder in the shared repo `[RAN]` → empty. Check other branches: *(todo)*.
- **Root cause / Fix / Verification:** open, depends on Marwa's pipeline. Until then use `make partitions` (self-contained).
- **AI use:** Claude spotted the mismatch while reading the repo.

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
