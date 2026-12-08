
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = "data/sample"
TOLERANCE = 0.005


def run_command(command, name):
    print(f"\nRunning {name}...")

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
        print(output[-3000:])
        sys.exit(1)

    matches = re.findall(
        r"accuracy\s*:\s*([0-9]*\.?[0-9]+)",
        output,
        re.IGNORECASE,
    )

    if not matches:
        print(f"FAIL: Could not find accuracy in {name} output.")
        sys.exit(1)

    return float(matches[-1])


def main():
    serial_accuracy = run_command(
        [
            sys.executable,
            "src/serial/train_classify.py",
            "--data-dir", DATA_DIR,
            "--test-size", "0.2",
            "--seed", "42",
        ],
        "Serial model",
    )

    spark_accuracy = run_command(
        [
            "spark-submit",
            "--master", "spark://master:7077",
            "src/distributed/train_classify.py",
            "--data-dir", DATA_DIR,
            "--test-size", "0.2",
            "--seed", "42",
        ],
        "Distributed Spark model",
    )

    difference = abs(serial_accuracy - spark_accuracy)

    print("\n========== CORRECTNESS TEST ==========")
    print(f"Serial accuracy:      {serial_accuracy:.4f}")
    print(f"Distributed accuracy: {spark_accuracy:.4f}")
    print(f"Difference:            {difference:.4f}")
    print(f"Allowed difference:    {TOLERANCE:.4f}")

    if difference <= TOLERANCE:
        print("PASS: Accuracy is within tolerance.")
    else:
        print("FAIL: Accuracy difference exceeds tolerance.")
        sys.exit(1)


if __name__ == "__main__":
    main()
