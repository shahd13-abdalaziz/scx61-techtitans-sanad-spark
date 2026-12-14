#!/usr/bin/env python3
"""Turn results/partitions.csv into the README table + facts for the analysis, and collect evidence.

    python benchmarks/make_partition_report.py            # run from the repo root after `make partitions`

Writes docs/evidence/partitions_table.md (paste it into README.md) and copies the evidence files
(results/ is git-ignored) into docs/evidence/. It only reports what is in the CSV: no number is invented.
"""
import csv
import os
import platform
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RES, EVI = ROOT / "results", ROOT / "docs" / "evidence"


def f(row, key):
    return float(row[key])


def main() -> int:
    src = RES / "partitions.csv"
    if not src.exists():
        sys.exit(f"{src} not found: run `make partitions` first")
    rows = sorted(csv.DictReader(src.open()), key=lambda r: int(r["partitions"]))
    if not rows:
        sys.exit("partitions.csv is empty")

    warns = []
    if any(int(r["n_runs"]) != 3 for r in rows):
        warns.append("some N has n_runs != 3 (plan: warm-up + 3 measured runs)")
    if int(rows[0]["n_test"]) < 1000:
        warns.append(f"n_test={rows[0]['n_test']}: this is the SAMPLE data, not the full 9,100-article test set. "
                     "Do not publish these numbers.")
    accs = [f(r, "accuracy_median") for r in rows]
    if max(accs) - min(accs) > 0.01:
        warns.append(f"accuracy differs by {max(accs) - min(accs):.4f} across N: it should be ~constant, investigate")
    if len(rows) < 4:
        warns.append("fewer than 4 partition counts in the CSV (plan: 2/4/8/16)")

    lines = ["| Partitions | Train time, median (s) | stdev | Classification (articles/s), median | stdev | Accuracy |",
             "|-----------:|-----------------------:|------:|------------------------------------:|------:|---------:|"]
    for r in rows:
        lines.append(f"| {r['partitions']} | {f(r, 'train_s_median'):.2f} | {f(r, 'train_s_stdev'):.2f} | "
                     f"{f(r, 'articles_per_s_median'):.1f} | {f(r, 'articles_per_s_stdev'):.1f} | "
                     f"{f(r, 'accuracy_median'):.4f} |")

    best_tp = max(rows, key=lambda r: f(r, "articles_per_s_median"))
    worst_tp = min(rows, key=lambda r: f(r, "articles_per_s_median"))
    best_tr = min(rows, key=lambda r: f(r, "train_s_median"))
    worst_tr = max(rows, key=lambda r: f(r, "train_s_median"))
    last = rows[-1]
    facts = [
        f"- Fastest training: N={best_tr['partitions']} ({f(best_tr, 'train_s_median'):.2f} s); slowest: "
        f"N={worst_tr['partitions']} ({f(worst_tr, 'train_s_median'):.2f} s), "
        f"a {f(worst_tr, 'train_s_median') / f(best_tr, 'train_s_median'):.2f}x difference.",
        f"- Best classification throughput: N={best_tp['partitions']} ({f(best_tp, 'articles_per_s_median'):.1f}/s); "
        f"worst: N={worst_tp['partitions']} ({f(worst_tp, 'articles_per_s_median'):.1f}/s).",
        f"- Largest N tested ({last['partitions']}) vs best: train time "
        f"{f(last, 'train_s_median') / f(best_tr, 'train_s_median'):.2f}x the best.",
        f"- Run-to-run noise: largest train-time stdev = {max(f(r, 'train_s_stdev') for r in rows):.2f} s. "
        "A difference smaller than that is not a real difference.",
    ]
    hw = (f"Hardware: {platform.platform()}, {os.cpu_count()} logical CPUs (add the RAM and laptop model). "
          "All containers share this one host CPU.")

    out = ["## Partitions results (generated from results/partitions.csv)", "", hw, "", *lines, "",
           "Facts for the analysis paragraph (explain WHY in your own words; check them in the Spark UI):", *facts]
    if warns:
        out += ["", "WARNINGS:", *[f"- {w}" for w in warns]]
    text = "\n".join(out) + "\n"

    EVI.mkdir(parents=True, exist_ok=True)
    (EVI / "partitions_table.md").write_text(text, encoding="utf-8")
    for name in ("partitions.csv", "partitions_runs.csv", "fault_tolerance_summary.txt", "fault_run.csv"):
        if (RES / name).exists():
            shutil.copy(RES / name, EVI / name)
    log = RES / "fault_tolerance.log"
    if log.exists():
        keys = ("Executor added", "Lost executor", "ExecutorLostFailure", "Lost task", "[phase]", "Resubmitted")
        kept = [ln for ln in log.read_text(errors="replace").splitlines() if any(k in ln for k in keys)]
        (EVI / "fault_tolerance_key_lines.log").write_text("\n".join(kept) + "\n", encoding="utf-8")
    print(text)
    print(f"[done] wrote {EVI / 'partitions_table.md'} and copied evidence to {EVI}")
    return 1 if warns else 0


if __name__ == "__main__":
    sys.exit(main())
