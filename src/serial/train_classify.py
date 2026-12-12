#!/usr/bin/env python3
"""Serial baseline (single process): TF-IDF + Logistic Regression on SANAD.

Usage:
    python src/serial/train_classify.py --data-dir data/raw/Khaleej
    python src/serial/train_classify.py --data-dir data/sample      # quick check

Evaluating on the SAME test set as the Spark pipeline (needed by the correctness test):
    # once: do the stratified 80/20 split (random_state=42) and save the test file list
    python src/serial/train_classify.py --data-dir data/raw/Khaleej \
        --write-test-list data/splits/test_files.txt
    # every later run (serial and Spark) evaluates on exactly those files;
    # everything else in --data-dir is used for training
    python src/serial/train_classify.py --data-dir data/raw/Khaleej \
        --test-list data/splits/test_files.txt

The list has one path per line, relative to --data-dir with forward slashes
(for example "Culture/0204.txt"), so it works the same on Windows and inside Docker.

--data-dir must contain one sub-folder per category, each with one .txt file per article.
Prints: number of articles, training time, accuracy, and articles per second (classification).
"""
import argparse
import random
import sys
import time
from pathlib import Path

from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline


def load_articles(root: Path, max_per_class: int | None, seed: int):
    cats = sorted(d for d in root.iterdir() if d.is_dir())
    paths, texts, labels = [], [], []
    rng = random.Random(seed)
    for cat in cats:
        files = sorted(cat.rglob("*.txt"))
        if not files:
            continue
        if max_per_class and len(files) > max_per_class:
            files = rng.sample(files, max_per_class)
        for f in files:
            paths.append(f.relative_to(root).as_posix())
            texts.append(f.read_text(encoding="utf-8", errors="ignore"))
            labels.append(cat.name)
    return paths, texts, labels


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--test-size", type=float, default=0.2)
    ap.add_argument("--seed", type=int, default=42, help="random_state for the split and the model")
    ap.add_argument("--max-per-class", type=int, default=None)
    ap.add_argument("--max-features", type=int, default=50000)
    ap.add_argument("--save-model", default=None, help="optional path for a joblib file")
    ap.add_argument("--test-list", default=None,
                    help="text file with the test articles (one relative path per line); "
                         "all other articles are used for training")
    ap.add_argument("--write-test-list", default=None,
                    help="after the stratified split, save the test articles' paths to this file")
    args = ap.parse_args()

    if args.test_list and args.write_test_list:
        sys.exit("use either --test-list (read) or --write-test-list (write), not both")
    if args.test_list and args.max_per_class:
        sys.exit("--test-list can't be combined with --max-per-class (the list must match the data)")

    root = Path(args.data_dir)
    t0 = time.perf_counter()
    paths, texts, labels = load_articles(root, args.max_per_class, args.seed)
    load_s = time.perf_counter() - t0
    classes = sorted(set(labels))
    if len(classes) < 2:
        sys.exit(f"found {len(classes)} categories in {args.data_dir}; point --data-dir at the "
                 "folder that directly contains the category sub-folders")

    # ---- split: either from a fixed test list, or stratified 80/20 ----
    if args.test_list:
        wanted = {ln.strip() for ln in Path(args.test_list).read_text(encoding="utf-8").splitlines()
                  if ln.strip()}
        index = {p: i for i, p in enumerate(paths)}
        missing = sorted(p for p in wanted if p not in index)
        if missing:
            sys.exit(f"{len(missing)} paths in {args.test_list} are not in {args.data_dir} "
                     f"(first: {missing[0]}). Wrong --data-dir or an old list?")
        test_idx = sorted(index[p] for p in wanted)
        test_set = set(test_idx)
        train_idx = [i for i in range(len(paths)) if i not in test_set]
        split_desc = f"from test list {args.test_list}"
    else:
        train_idx, test_idx = train_test_split(
            list(range(len(paths))), test_size=args.test_size,
            random_state=args.seed, stratify=labels,
        )
        split_desc = f"test_size={args.test_size}, random_state={args.seed}, stratified"
        if args.write_test_list:
            out = Path(args.write_test_list)
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text("\n".join(sorted(paths[i] for i in test_idx)) + "\n", encoding="utf-8",
                           newline="\n")
            print(f"test list written:   {out} ({len(test_idx)} files)")

    X_train = [texts[i] for i in train_idx]
    y_train = [labels[i] for i in train_idx]
    X_test = [texts[i] for i in test_idx]
    y_test = [labels[i] for i in test_idx]

    model = Pipeline([
        ("tfidf", TfidfVectorizer(max_features=args.max_features, sublinear_tf=True)),
        ("clf", LogisticRegression(max_iter=300, random_state=args.seed)),
    ])

    t0 = time.perf_counter()
    model.fit(X_train, y_train)
    train_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    pred = model.predict(X_test)
    classify_s = time.perf_counter() - t0

    acc = accuracy_score(y_test, pred)
    per_sec = len(X_test) / classify_s

    print(f"articles:            {len(texts)}")
    print(f"categories ({len(classes)}):      {', '.join(classes)}")
    print(f"split:               train={len(X_train)} test={len(X_test)} ({split_desc})")
    print(f"load time:           {load_s:.2f} s")
    print(f"training time:       {train_s:.2f} s")
    print(f"accuracy:            {acc:.4f}")
    print(f"classification:      {len(X_test)} articles in {classify_s:.2f} s "
          f"= {per_sec:.1f} articles/second")

    if args.save_model:
        import joblib
        joblib.dump(model, args.save_model)
        print(f"model saved to {args.save_model}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
