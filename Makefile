.PHONY: install test lint eval eval-live run worker up down

install:
	pip install -e ".[dev,otel]"

lint:
	ruff check . && mypy app

test:
	pytest -q

eval:
	python -m evals.run_eval

eval-live:
	python -m evals.run_eval --live

run:
	uvicorn app.main:app --reload

worker:
	python -m app.worker

up:
	docker compose up --build -d

down:
	docker compose down -v
