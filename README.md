# SANAD: Arabic News Classification at Scale with Spark MLlib

**Team:** Tech Titans
**Course:** SCx61 - Distributed Computing
**Faculty:** Faculty of Computers and Artificial Intelligence, Benha University
**Semester:** Fall 2026

---

## 1. Project Overview

SANAD is a distributed Arabic news classification project. It uses Apache Spark MLlib to train and evaluate a machine-learning pipeline for assigning Arabic news articles to predefined categories.

The project includes a serial baseline and a distributed Spark implementation. Both implementations are evaluated on the same test articles so their results can be compared fairly.

## 2. Problem Statement

Arabic news collections can contain a large number of articles. Processing and classifying these articles efficiently is challenging when using a single machine.

This project explores how distributed processing with Apache Spark can be used to build and evaluate an Arabic news classification pipeline, while comparing its behavior with a serial implementation.

## 3. Project Objectives

- Build a serial baseline for Arabic news classification.
- Build a distributed classification pipeline using Spark MLlib.
- Evaluate both implementations on the same test data.
- Check that the serial and distributed implementations produce consistent results.
- Experiment with data partitioning and evaluate fault tolerance.

## 4. Dataset

The project uses the SANAD Arabic news dataset.

The sample dataset used for quick correctness checks contains **210 articles** across seven categories, with 30 articles per category:

- Culture
- Finance
- Medical
- Politics
- Religion
- Sports
- Tech

The sample correctness test uses 42 test articles (six per category), with the remaining 168 articles used for training.

The full dataset used in the experiments contains **45,500 articles**. The recorded split contains 36,321 training articles and 9,179 test articles.

## 5. System Architecture

The project has two main classification implementations:

1. **Serial baseline:** trains and evaluates the classification model using a single process.
2. **Distributed implementation:** uses Apache Spark and Spark MLlib to distribute the machine-learning workflow.

The Docker Compose setup runs a Spark master and two workers. The Spark master UI is available at `http://localhost:8081`.

See the architecture diagram:

![Project Architecture](docs/architecture.jpg)

## 6. Machine Learning Pipeline

The Spark MLlib pipeline uses the following stages:

1. `StringIndexer` to encode the category labels using alphabetical label ordering.
2. `RegexTokenizer` to tokenize the text and convert it to lowercase.
3. `CountVectorizer` to create term-frequency features.
4. `SublinearTF` to apply sublinear term-frequency scaling: `1 + log(tf)`.
5. `IDF` to apply inverse document-frequency weighting.
6. `Normalizer` to apply L2 normalization.
7. `LogisticRegression` for classification.

The recorded Logistic Regression configuration uses:

- `maxIter = 300`
- `regParam = 0.006`
- `standardization = False`

## 7. Correctness Testing

The correctness test checks that the serial and Spark implementations are evaluated on the exact same test articles. It compares their predictions and evaluation metrics.

Run the correctness test from the project root:

```bash
docker compose exec master python tests/test_correctness.py
```

### Latest sample correctness results

Both implementations produced the same recorded metrics on the 42-article sample test set:

| Metric | Serial | Spark |
|---|---:|---:|
| Accuracy | 92.86% | 92.86% |
| Weighted Precision | 93.54% | 93.54% |
| Weighted Recall | 92.86% | 92.86% |
| Weighted F1-score | 92.82% | 92.82% |
| Macro-F1 | 92.82% | 92.82% |

**Prediction agreement:** 42 out of 42 articles (100%).
**Disagreements:** 0.

All seven categories had 100% prediction agreement in this sample test.

Detailed output is saved in `docs/evidence/correctness_run.log`.

## 8. Partitioning Experiment

The project includes an experiment comparing different numbers of data partitions on the full dataset.

| Partitions | Recorded time (s) | Throughput (articles/s) | Accuracy |
|---:|---:|---:|---:|
| 2 | 40.04 | 3334.9 | 0.9573 |
| 4 | 39.59 | 3285.1 | 0.9573 |
| 8 | 39.09 | 3407.9 | 0.9573 |
| 16 | 41.51 | 3356.2 | 0.9573 |

These are the recorded experiment results; execution time and throughput can vary between runs.

Evidence:
- `docs/evidence/partitions_runs.csv`
- `docs/evidence/partitions_table.md`

## 9. Fault-Tolerance Experiment

A fault-tolerance experiment was conducted on the full dataset by stopping one Spark worker during execution. Spark recovered and the application completed successfully.

The recorded run completed with exit code 0 and an accuracy of 0.9573.

Evidence:
- `docs/evidence/fault_tolerance_summary.txt`
- `docs/evidence/fault_tolerance_key_lines.log`
- `docs/evidence/fault_run.csv`

## 10. Technologies Used

- Python
- Apache Spark 3.5.3
- Spark MLlib
- Docker and Docker Compose
- scikit-learn
- NumPy
- Matplotlib

## 11. Running the Project

Start the Spark cluster:

```bash
docker compose up -d --build
```

Run the sample correctness test:

```bash
docker compose exec master python tests/test_correctness.py
```

Run the partition statistics unit tests:

```bash
docker compose exec master python tests/test_partition_stats.py
```

Stop the cluster:

```bash
docker compose down
```

Additional commands and experiment scripts are available in the `Makefile` and `benchmarks/` directory.

## 12. Repository Structure

```text
.
├── benchmarks/
├── data/
│   ├── raw/
│   ├── sample/
│   └── splits/
├── docs/
│   ├── evidence/
│   ├── screenshots/
│   ├── architecture.jpg
│   ├── FAILURE_LOG.md
│   ├── PROGRESS.md
│   └── speedup.png
├── results/
├── src/
│   ├── distributed/
│   ├── extension/
│   └── serial/
├── tests/
├── docker-compose.yml
├── Makefile
├── CONTRIBUTIONS.md
└── README.md
```

## 13. Team Contributions

Team member responsibilities are documented in [`CONTRIBUTIONS.md`](CONTRIBUTIONS.md).

## 14. Project Evidence and Documentation

Additional project documentation and experiment outputs are available here:

- `docs/architecture.jpg` — system architecture diagram.
- `docs/PROGRESS.md` — project progress notes.
- `docs/FAILURE_LOG.md` — failure and recovery documentation.
- `docs/evidence/` — correctness, partitioning, and fault-tolerance evidence.
- `docs/speedup.png` — performance visualization.

---

## Acknowledgment

This project was developed as part of the SCx61 Distributed Computing course at the Faculty of Computers and Artificial Intelligence, Benha University.
