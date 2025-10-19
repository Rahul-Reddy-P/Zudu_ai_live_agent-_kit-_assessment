
.PHONY: run test lint build docker-run

run:
	python -m app.main

test:
	pytest -q

lint:
	python -m pip install ruff && ruff check .

build:
	docker build -t zudu/agent-assessment:latest .

docker-run:
	docker run --rm -p 9090:9090 zudu/agent-assessment:latest
