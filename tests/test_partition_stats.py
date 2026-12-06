#!/usr/bin/env python3
"""Unit test for the benchmark aggregation (no Spark needed): python tests/test_partition_stats.py"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src" / "extension"))
from partition_experiment import summarize  # noqa: E402


def run(t, tp):
    return {"n_train": 100, "n_test": 20, "train_s": t, "classify_s": 1.0,
            "articles_per_s": tp, "accuracy": 0.9}


def test_median_uses_all_measured_runs():
    s = summarize(4, [run(10.0, 100.0), run(50.0, 20.0), run(11.0, 90.0)])  # one outlier
    assert s["n_runs"] == 3
    assert s["train_s_median"] == 11.0          # outlier ignored by the median
    assert s["train_s_min"] == 10.0 and s["train_s_max"] == 50.0
    assert s["articles_per_s_median"] == 90.0


def test_single_run_has_zero_stdev():
    assert summarize(2, [run(5.0, 10.0)])["train_s_stdev"] == 0.0


def test_no_runs_is_an_error():
    try:
        summarize(2, [])
    except ValueError:
        return
    raise AssertionError("expected ValueError")


if __name__ == "__main__":
    test_median_uses_all_measured_runs()
    test_single_run_has_zero_stdev()
    test_no_runs_is_an_error()
    print("3 tests passed")
