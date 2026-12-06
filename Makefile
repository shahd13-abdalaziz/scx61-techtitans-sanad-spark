.PHONY: up run bench test down logs

up:
	docker compose up -d --build

run:
	docker compose exec master python src/serial/train_classify.py --data-dir data/sample
	docker compose exec master spark-submit --master spark://master:7077 src/distributed/train_classify.py data/sample

bench:
	bash benchmarks/run_benchmarks.sh

test:
	docker compose exec master python tests/test_correctness.py

down:
	docker compose down

logs:
	docker compose logs -f