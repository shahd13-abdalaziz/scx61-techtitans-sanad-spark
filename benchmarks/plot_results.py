#!/usr/bin/env python3
"""Plot Spark scaling speedup and parallel efficiency from benchmark results.

Reads benchmarks/results.csv, takes the median of valid runs per (data_pct, workers),
computes speedup = T(1) / T(N) and efficiency = speedup / N, and writes the
figure to docs/speedup.png.
"""
import argparse
import csv
import math
import statistics
import sys
from collections import defaultdict
from pathlib import Path

REQUIRED_COLUMNS = ("data_pct", "workers", "run", "time_s", "articles_per_sec")


def _parse_positive_float(raw, field_name):
    if raw is None or str(raw).strip() == "":
        raise ValueError(f"missing {field_name}")
    value = float(str(raw).strip())
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"non-positive or non-finite {field_name}: {raw!r}")
    return value


def _parse_positive_int(raw, field_name):
    if raw is None or str(raw).strip() == "":
        raise ValueError(f"missing {field_name}")
    value_f = float(str(raw).strip())
    if not math.isfinite(value_f) or value_f <= 0 or not value_f.is_integer():
        raise ValueError(f"invalid positive integer {field_name}: {raw!r}")
    return int(value_f)


def load_results(csv_path: Path):
    """Load valid benchmark rows from csv_path, skipping and reporting invalid rows."""
    if not csv_path.exists():
        raise FileNotFoundError(f"Results file not found: {csv_path}")

    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            raise ValueError(f"Results file {csv_path} is empty (missing CSV header)")

        missing_cols = [col for col in REQUIRED_COLUMNS if col not in reader.fieldnames]
        if missing_cols:
            raise ValueError(
                f"Results file {csv_path} missing required columns: {', '.join(missing_cols)}"
            )

        rows = []
        skipped = 0
        for line_num, raw_row in enumerate(reader, start=2):
            try:
                data_pct = _parse_positive_float(raw_row.get("data_pct"), "data_pct")
                workers = _parse_positive_int(raw_row.get("workers"), "workers")
                run = _parse_positive_int(raw_row.get("run"), "run")
                time_s = _parse_positive_float(raw_row.get("time_s"), "time_s")
                throughput = _parse_positive_float(
                    raw_row.get("articles_per_sec"), "articles_per_sec"
                )
            except ValueError as exc:
                skipped += 1
                print(
                    f"[warn] Skipping invalid/failed row at line {line_num}: {exc}",
                    file=sys.stderr,
                )
                continue

            rows.append(
                {
                    "data_pct": int(data_pct) if data_pct.is_integer() else data_pct,
                    "workers": workers,
                    "run": run,
                    "time_s": time_s,
                    "articles_per_sec": throughput,
                }
            )

    return rows, skipped


def compute_metrics(rows):
    """Aggregate median runtime, median throughput, speedup, and efficiency per data_pct and workers."""
    grouped = defaultdict(list)
    for row in rows:
        grouped[(row["data_pct"], row["workers"])].append(row)

    by_pct = defaultdict(dict)
    for (data_pct, workers), group in grouped.items():
        med_time = statistics.median(r["time_s"] for r in group)
        med_tput = statistics.median(r["articles_per_sec"] for r in group)
        by_pct[data_pct][workers] = {
            "n_runs": len(group),
            "median_time_s": med_time,
            "median_articles_per_sec": med_tput,
            "speedup": None,
            "efficiency": None,
        }

    for data_pct in sorted(by_pct):
        worker_map = by_pct[data_pct]
        if 1 not in worker_map:
            print(
                f"[warn] Missing valid 1-worker baseline for data_pct={data_pct}; "
                "speedup and efficiency cannot be computed for this data size.",
                file=sys.stderr,
            )
            continue

        baseline_t1 = worker_map[1]["median_time_s"]
        for workers, stats in worker_map.items():
            speedup = baseline_t1 / stats["median_time_s"]
            stats["speedup"] = speedup
            stats["efficiency"] = speedup / workers

    return dict(sorted(by_pct.items()))


def print_summary(metrics_by_pct):
    """Print an aligned summary table of aggregated benchmark metrics."""
    print(
        f"{'data_pct':>8}  {'workers':>7}  {'runs':>4}  {'med_time_s':>10}  "
        f"{'med_art/s':>10}  {'speedup':>8}  {'efficiency':>10}"
    )
    print("-" * 70)
    for data_pct, worker_map in metrics_by_pct.items():
        for workers in sorted(worker_map):
            s = worker_map[workers]
            sp = f"{s['speedup']:.3f}" if s["speedup"] is not None else "N/A"
            ef = f"{s['efficiency']:.3f}" if s["efficiency"] is not None else "N/A"
            print(
                f"{str(data_pct) + '%':>8}  {workers:>7}  {s['n_runs']:>4}  "
                f"{s['median_time_s']:>10.4f}  {s['median_articles_per_sec']:>10.2f}  "
                f"{sp:>8}  {ef:>10}"
            )


def render_plot(metrics_by_pct, output_path: Path):
    """Render Speedup and Efficiency plots to output_path."""
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError as exc:
        raise RuntimeError(
            "matplotlib is required to generate docs/speedup.png. "
            "Install dependencies with `pip install -r requirements.txt` or rebuild with `make up`."
        ) from exc

    all_workers = sorted(
        {
            w
            for worker_map in metrics_by_pct.values()
            for w, stats in worker_map.items()
            if stats["speedup"] is not None
        }
    )
    if not all_workers:
        raise ValueError(
            "No configurations have a valid 1-worker baseline; cannot plot speedup."
        )

    fig, (ax_speedup, ax_eff) = plt.subplots(1, 2, figsize=(11, 4.8))

    # Ideal reference lines
    ax_speedup.plot(
        all_workers,
        all_workers,
        linestyle="--",
        color="black",
        linewidth=1.5,
        label="Ideal speedup (linear)",
    )
    ax_eff.axhline(
        1.0,
        linestyle="--",
        color="black",
        linewidth=1.5,
        label="Ideal efficiency (1.0)",
    )

    markers = ["o", "s", "^", "D", "v"]
    for idx, (data_pct, worker_map) in enumerate(metrics_by_pct.items()):
        xs = sorted(
            w for w, stats in worker_map.items() if stats["speedup"] is not None
        )
        if not xs:
            continue

        ys_speedup = [worker_map[w]["speedup"] for w in xs]
        ys_eff = [worker_map[w]["efficiency"] for w in xs]
        marker = markers[idx % len(markers)]
        label = f"{data_pct}% data"

        ax_speedup.plot(xs, ys_speedup, marker=marker, linewidth=2, label=label)
        ax_eff.plot(xs, ys_eff, marker=marker, linewidth=2, label=label)

    ax_speedup.set_title("Spark Scaling: Speedup vs. Workers")
    ax_speedup.set_xlabel("Number of Spark Workers (N)")
    ax_speedup.set_ylabel("Speedup = T(1) / T(N)")
    ax_speedup.set_xticks(all_workers)
    ax_speedup.set_ylim(bottom=0)
    ax_speedup.grid(True, linestyle=":", alpha=0.6)
    ax_speedup.legend()

    ax_eff.set_title("Spark Scaling: Parallel Efficiency vs. Workers")
    ax_eff.set_xlabel("Number of Spark Workers (N)")
    ax_eff.set_ylabel("Efficiency = Speedup / N")
    ax_eff.set_xticks(all_workers)
    ax_eff.set_ylim(bottom=0)
    ax_eff.grid(True, linestyle=":", alpha=0.6)
    ax_eff.legend()

    fig.tight_layout()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=150)
    plt.close(fig)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Aggregate benchmark results and generate docs/speedup.png"
    )
    parser.add_argument(
        "--input",
        default="benchmarks/results.csv",
        help="Input CSV path (default: benchmarks/results.csv)",
    )
    parser.add_argument(
        "--output",
        default="docs/speedup.png",
        help="Output plot path (default: docs/speedup.png)",
    )
    args = parser.parse_args()

    try:
        rows, skipped = load_results(Path(args.input))
    except (FileNotFoundError, ValueError) as exc:
        print(f"[error] {exc}", file=sys.stderr)
        return 1

    if not rows:
        print(
            f"[error] No valid measurements found in {args.input} "
            f"(skipped {skipped} invalid/failed row(s)). Run benchmarks first.",
            file=sys.stderr,
        )
        return 1

    metrics = compute_metrics(rows)
    print_summary(metrics)

    try:
        render_plot(metrics, Path(args.output))
    except (RuntimeError, ValueError) as exc:
        print(f"[error] {exc}", file=sys.stderr)
        return 1

    print(f"\n[done] Saved scaling plot to {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
