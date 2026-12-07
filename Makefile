.PHONY: up run bench test partitions fault down logs

DATA_DIR ?= data/raw/Khaleej
WORKERS ?= 1 2
RUNS ?= 3

up:
	docker compose up -d --build

run:
	docker compose exec master python src/serial/train_classify.py --data-dir data/sample
	docker compose exec master spark-submit --master spark://master:7077 src/distributed/train_classify.py --data-dir data/sample

bench:
	bash benchmarks/run_benchmarks.sh "$(DATA_DIR)" "$(WORKERS)" "$(RUNS)"
	@if python3 -c "import matplotlib" >/dev/null 2>&1; then \
		python3 benchmarks/plot_results.py; \
	elif python -c "import matplotlib" >/dev/null 2>&1; then \
		python benchmarks/plot_results.py; \
	else \
		docker compose exec -T master python benchmarks/plot_results.py; \
	fi

test:
	docker compose exec master python tests/test_correctness.py
	docker compose exec master python tests/test_partition_stats.py

partitions:
	bash benchmarks/run_partitions.sh

fault:
	bash benchmarks/fault_tolerance.sh

down:
	docker compose down

logs:
	docker compose logs -f