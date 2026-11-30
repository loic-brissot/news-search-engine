.PHONY: setup export-model up down dev lint test test-contracts test-integration generate-schemas check

setup:
	uv sync --all-groups
	uv run pre-commit install
	$(MAKE) export-model

export-model:
	uv run python -m nse.embeddings.export

up:
	docker compose -f deploy/compose.local.yaml up -d --wait
	uv run python -m nse.local_stack

down:
	docker compose -f deploy/compose.dev.yaml down --remove-orphans 2>/dev/null || true
	docker compose -f deploy/compose.local.yaml down -v --remove-orphans
	rm -rf .local-stack/iceberg

dev: up
	docker compose -f deploy/compose.dev.yaml up -d --build --wait

lint:
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy src tests

test:
	uv run pytest tests/unit --disable-socket

test-contracts:
	uv run pytest tests/contracts

generate-schemas:
	uv run python -m nse.contracts.generate

test-integration:
	uv run pytest tests/integration

check: lint test test-contracts
