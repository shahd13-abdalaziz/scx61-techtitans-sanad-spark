#!/usr/bin/env python3
"""Serial baseline (single process): TF-IDF + Logistic Regression on SANAD.

Usage:
    python src/serial/train_classify.py --data-dir data/raw/<portal-folder>
    python src/serial/train_classify.py --data-dir data/sample      # quick check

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
    texts, labels = [], []
    rng = random.Random(seed)
    for cat in cats:
        files = sorted(cat.rglob("*.txt"))
        if not files:
            continue
        if max_per_class and len(files) > max_per_class:
            files = rng.sample(files, max_per_class)
        for f in files:
            texts.append(f.read_text(encoding="utf-8", errors="ignore"))
            labels.append(cat.name)
    return texts, labels


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--test-size", type=float, default=0.2)
    ap.add_argument("--seed", type=int, default=42, help="random_state for the split and the model")
    ap.add_argument("--max-per-class", type=int, default=None)
    ap.add_argument("--max-features", type=int, default=50000)
    ap.add_argument("--save-model", default=None, help="optional path for a joblib file")
    args = ap.parse_args()

    t0 = time.perf_counter()
    texts, labels = load_articles(Path(args.data_dir), args.max_per_class, args.seed)
    load_s = time.perf_counter() - t0
    classes = sorted(set(labels))
    if len(classes) < 2:
        sys.exit(f"found {len(classes)} categories in {args.data_dir}; point --data-dir at the "
                 "folder that directly contains the category sub-folders")

    X_train, X_test, y_train, y_test = train_test_split(
        texts, labels, test_size=args.test_size, random_state=args.seed, stratify=labels
    )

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
    print(f"split:               train={len(X_train)} test={len(X_test)} "
          f"(test_size={args.test_size}, random_state={args.seed}, stratified)")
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
