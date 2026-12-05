#!/usr/bin/env python3
"""Build data/sample/<category>/*.txt from a folder that has one sub-folder per category.

Usage:  python data/make_sample.py data/raw/<portal-folder> [--per-class 30] [--seed 42]
Fails if the sample ends up larger than 5 MB.
"""
import argparse
import random
import shutil
import sys
from pathlib import Path

MAX_BYTES = 5 * 1024 * 1024


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("src", help="folder containing one sub-folder per category")
    ap.add_argument("--out", default=str(Path(__file__).resolve().parent / "sample"))
    ap.add_argument("--per-class", type=int, default=30)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    src, out = Path(args.src), Path(args.out)
    cats = sorted(d for d in src.iterdir() if d.is_dir())
    if not cats:
        sys.exit(f"no category folders found in {src}")

    rng = random.Random(args.seed)
    if out.exists():
        shutil.rmtree(out)
    total = 0
    for cat in cats:
        files = sorted(cat.rglob("*.txt"))
        if not files:
            print(f"skip {cat.name}: no .txt files")
            continue
        picked = rng.sample(files, min(args.per_class, len(files)))
        dest = out / cat.name
        dest.mkdir(parents=True)
        for f in picked:
            shutil.copyfile(f, dest / f.name)
            total += f.stat().st_size
        print(f"{cat.name}: {len(picked)} files")

    print(f"sample size: {total / 1024:.0f} KB ({total / 1024 / 1024:.2f} MB)")
    if total >= MAX_BYTES:
        sys.exit("sample is 5 MB or more: lower --per-class")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
