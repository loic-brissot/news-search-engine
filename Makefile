.PHONY: setup lint test test-contracts test-integration check

setup:
	uv sync --all-groups
	uv run pre-commit install

lint:
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy src tests

test:
	uv run pytest tests/unit --disable-socket

test-contracts:
	uv run pytest tests/contracts

test-integration:
	uv run pytest tests/integration

check: lint test test-contracts
