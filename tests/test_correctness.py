
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

DATA_DIR = "data/sample"
TEST_LIST = "data/splits/sample_test_files.txt"

SPARK_MASTER = os.environ.get("SPARK_MASTER", "local[*]")
TOLERANCE = 0.005


def run_command(command, name):
    print(f"\nRunning {name}...", flush=True)

    result = subprocess.run(
        command,
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=600,
    )

    output = result.stdout + "\n" + result.stderr

    if result.returncode != 0:
        print(f"FAIL: {name} could not run.")
        print(output[-5000:])
        sys.exit(1)

    matches = re.findall(
        r"accuracy\s*:\s*([0-9]*\.?[0-9]+)",
        output,
        re.IGNORECASE,
    )

    if not matches:
        print(f"FAIL: Could not find accuracy in {name} output.")
        print(output[-3000:])
        sys.exit(1)

    accuracy = float(matches[-1])
    print(f"{name} accuracy: {accuracy:.4f}")

    return accuracy


def main():
    test_list_path = ROOT / TEST_LIST

    if not test_list_path.exists():
        print(f"FAIL: Test list not found: {TEST_LIST}")
        sys.exit(1)

    spark_submit = shutil.which("spark-submit")

    if not spark_submit:
        print("FAIL: spark-submit was not found in PATH.")
        print("Make sure PySpark is installed and Scripts is in PATH.")
        sys.exit(1)

    # Run Serial model
    serial_accuracy = run_command(
        [
            sys.executable,
            "src/serial/train_classify.py",
            "--data-dir", DATA_DIR,
            "--test-list", TEST_LIST,
        ],
        "Serial model",
    )

    # Run Spark model
    spark_command = [
        "cmd",
        "/c",
        spark_submit,
        "--master",
        SPARK_MASTER,
        "src/distributed/train_classify.py",
        "--data-dir",
        DATA_DIR,
        "--test-list",
        TEST_LIST,
        "--cache",
    ]

    spark_accuracy = run_command(
        spark_command,
        "Spark model",
    )

    # Compare results
    difference = abs(serial_accuracy - spark_accuracy)

    print("\n========== CORRECTNESS TEST ==========")
    print(f"Serial accuracy:      {serial_accuracy:.4f}")
    print(f"Spark accuracy:       {spark_accuracy:.4f}")
    print(f"Difference:            {difference:.4f}")
    print(f"Allowed difference:    {TOLERANCE:.4f}")

    if difference <= TOLERANCE:
        print("\nPASS: Accuracy is within tolerance.")
    else:
        print("\nFAIL: Accuracy difference exceeds tolerance.")
        sys.exit(1)


if __name__ == "__main__":
    main()
