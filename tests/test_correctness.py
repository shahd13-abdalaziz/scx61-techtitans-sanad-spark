
import subprocess
import sys
from pathlib import Path

from sklearn.metrics import (
    accuracy_score,
    precision_recall_fscore_support,
)

ROOT = Path(__file__).resolve().parent.parent

DATA_DIR = "data/sample"
TEST_LIST = "data/splits/sample_test_files.txt"

SPARK_MASTER = "spark://master:7077"


def run_command(command, name):
    print(f"\nRunning {name}...", flush=True)

    result = subprocess.run(
        command,
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=600,
        encoding="utf-8",
        errors="replace",
    )

    output = result.stdout + "\n" + result.stderr

    if result.returncode != 0:
        print(f"\nFAIL: {name} could not run.")
        print(output[-5000:])
        sys.exit(1)

    predictions = {}

    for line in output.splitlines():
        if not line.startswith("PREDICTION\t"):
            continue

        parts = line.split("\t", 3)

        if len(parts) != 4:
            print(f"FAIL: Invalid prediction record: {line}")
            sys.exit(1)

        _, path, actual, predicted = parts

        if path in predictions:
            print(f"FAIL: Duplicate prediction path: {path}")
            sys.exit(1)

        predictions[path] = (actual, predicted)

    if not predictions:
        print(f"FAIL: No prediction records found in {name}.")
        print(output[-3000:])
        sys.exit(1)

    print(f"{name}: {len(predictions)} predictions collected.")

    return predictions


def calculate_metrics(predictions):
    actual = [value[0] for value in predictions.values()]
    predicted = [value[1] for value in predictions.values()]

    precision, recall, f1, support = (
        precision_recall_fscore_support(
            actual,
            predicted,
            labels=sorted(set(actual)),
            zero_division=0,
        )
    )

    weighted = precision_recall_fscore_support(
        actual,
        predicted,
        average="weighted",
        zero_division=0,
    )

    macro_f1 = precision_recall_fscore_support(
        actual,
        predicted,
        average="macro",
        zero_division=0,
    )[2]

    return {
        "accuracy": accuracy_score(actual, predicted),
        "weighted_precision": weighted[0],
        "weighted_recall": weighted[1],
        "weighted_f1": weighted[2],
        "macro_f1": macro_f1,
        "classes": sorted(set(actual)),
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "support": support,
    }


def print_metrics(name, metrics):
    print(f"\n========== {name} METRICS ==========")
    print(f"Accuracy:            {metrics['accuracy']:.4f}")
    print(f"Weighted Precision:  {metrics['weighted_precision']:.4f}")
    print(f"Weighted Recall:     {metrics['weighted_recall']:.4f}")
    print(f"Weighted F1:         {metrics['weighted_f1']:.4f}")
    print(f"Macro-F1:            {metrics['macro_f1']:.4f}")

    print("\nPer-class metrics:")
    print(
        f"{'Category':<15} {'Precision':>10} "
        f"{'Recall':>10} {'F1':>10} {'Support':>10}"
    )

    for category, precision, recall, f1, support in zip(
        metrics["classes"],
        metrics["precision"],
        metrics["recall"],
        metrics["f1"],
        metrics["support"],
    ):
        print(
            f"{category:<15} {precision:>10.4f} "
            f"{recall:>10.4f} {f1:>10.4f} {support:>10}"
        )


def main():
    test_list_path = ROOT / TEST_LIST

    if not test_list_path.exists():
        print(f"FAIL: Test list not found: {TEST_LIST}")
        sys.exit(1)

    expected_paths = {
        line.strip().replace("\\", "/")
        for line in test_list_path.read_text(
            encoding="utf-8"
        ).splitlines()
        if line.strip()
    }

    print(f"Expected test articles: {len(expected_paths)}")

    serial_predictions = run_command(
        [
            sys.executable,
            "src/serial/train_classify.py",
            "--data-dir", DATA_DIR,
            "--test-list", TEST_LIST,
        ],
        "Serial model",
    )

    spark_predictions = run_command(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "master",
            "spark-submit",
            "--master",
            SPARK_MASTER,
            "src/distributed/train_classify.py",
            "--data-dir",
            DATA_DIR,
            "--test-list",
            TEST_LIST,
            "--cache",
        ],
        "Spark model",
    )

    if set(serial_predictions) != expected_paths:
        print("\nFAIL: Serial test paths do not match the test list.")
        print("Missing:", sorted(expected_paths - set(serial_predictions))[:10])
        print("Extra:", sorted(set(serial_predictions) - expected_paths)[:10])
        sys.exit(1)

    if set(spark_predictions) != expected_paths:
        print("\nFAIL: Spark test paths do not match the test list.")
        print("Missing:", sorted(expected_paths - set(spark_predictions))[:10])
        print("Extra:", sorted(set(spark_predictions) - expected_paths)[:10])
        sys.exit(1)

    for path in sorted(expected_paths):
        serial_actual = serial_predictions[path][0]
        spark_actual = spark_predictions[path][0]

        if serial_actual != spark_actual:
            print(f"\nFAIL: Actual label mismatch for {path}")
            sys.exit(1)

    serial_metrics = calculate_metrics(serial_predictions)
    spark_metrics = calculate_metrics(spark_predictions)

    print_metrics("SERIAL", serial_metrics)
    print_metrics("SPARK", spark_metrics)

    agreements = 0
    class_results = {}
    disagreements_details = []

    for path in sorted(expected_paths):
        actual, serial_predicted = serial_predictions[path]
        _, spark_predicted = spark_predictions[path]

        if actual not in class_results:
            class_results[actual] = {
                "total": 0,
                "agreement": 0,
                "disagreement": 0,
            }

        class_results[actual]["total"] += 1

        if serial_predicted == spark_predicted:
            agreements += 1
            class_results[actual]["agreement"] += 1
        else:
            class_results[actual]["disagreement"] += 1

            disagreements_details.append({
                "path": path,
                "actual": actual,
                "serial": serial_predicted,
                "spark": spark_predicted,
            })

    total = len(expected_paths)
    agreement = agreements / total if total else 0

    print("\n========== CORRECTNESS COMPARISON ==========")
    print(f"Matched test articles: {total}")
    print(f"Prediction agreements: {agreements}")
    print(f"Prediction disagreements: {total - agreements}")
    print(f"Overall agreement: {agreement:.4f} ({agreement * 100:.2f}%)")

    print("\nPer-class prediction agreement:")
    print(
        f"{'Category':<15} {'Total':>8} "
        f"{'Agree':>8} {'Disagree':>10} {'Agreement':>12}"
    )

    for category in sorted(class_results):
        result = class_results[category]
        class_agreement = result["agreement"] / result["total"]

        print(
            f"{category:<15} {result['total']:>8} "
            f"{result['agreement']:>8} "
            f"{result['disagreement']:>10} "
            f"{class_agreement:>11.2%}"
        )

    print("\n========== DISAGREEMENT DETAILS ==========")

    if disagreements_details:
        for index, item in enumerate(disagreements_details, start=1):
            print(f"\nDisagreement #{index}")
            print(f"Article path:    {item['path']}")
            print(f"Actual category: {item['actual']}")
            print(f"Serial predicts: {item['serial']}")
            print(f"Spark predicts:  {item['spark']}")
    else:
        print("No disagreements found. Both models predicted the same labels.")

    print(
        "\nAccuracy difference: "
        f"{abs(serial_metrics['accuracy'] - spark_metrics['accuracy']):.4f}"
    )

    print(
        "Macro-F1 difference: "
        f"{abs(serial_metrics['macro_f1'] - spark_metrics['macro_f1']):.4f}"
    )

    print("\nPASS: Both models evaluated the exact same test articles.")
    print("PASS: Actual labels match for every article.")
    print("PASS: Metrics and prediction agreement were calculated.")


if __name__ == "__main__":
    main()
