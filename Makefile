.PHONY: install lint test unit integration faults run report docker clean

install:        ## install package + dev tools
	pip install -e ".[dev]"
	pre-commit install || true

lint:
	ruff check . && ruff format --check .

test:           ## full suite
	pytest

unit:
	pytest -m unit

integration:
	pytest -m integration

faults:
	pytest -m fault_injection

run:            ## generate data, run all 7 batches, build reports
	dqp generate && dqp run --fresh

report:
	dqp report

docker:
	docker build -t payments-dq-platform . && docker run --rm -v "$(PWD)/reports:/app/reports" payments-dq-platform

clean:
	rm -rf data/landing data/expected data/*.duckdb reports .pytest_cache .coverage
