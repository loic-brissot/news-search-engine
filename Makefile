.PHONY: setup export-model up down dev lint test test-contracts test-integration generate-schemas check tf-bootstrap tf-plan

AWS_PROFILE_NAME := news-search-engine-mfa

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
	uv run mypy src tests scripts
	terraform fmt -check -recursive infra/
	TF_DATA_DIR="$(CURDIR)/.cache/terraform-lint" terraform -chdir=infra/envs/dev init -backend=false -input=false >/dev/null && TF_DATA_DIR="$(CURDIR)/.cache/terraform-lint" terraform -chdir=infra/envs/dev validate
	tflint --init --config="$(CURDIR)/.tflint.hcl" >/dev/null && tflint --config="$(CURDIR)/.tflint.hcl" --chdir=infra/envs/dev --recursive
	trivy config --exit-code 1 --severity HIGH,CRITICAL infra/
	uv run python scripts/check_tags.py --infra-dir infra

test:
	uv run pytest tests/unit --disable-socket

test-contracts:
	uv run pytest tests/contracts

generate-schemas:
	uv run python -m nse.contracts.generate

test-integration:
	uv run pytest tests/integration

check: lint test test-contracts

tf-bootstrap: export AWS_PROFILE := $(AWS_PROFILE_NAME)
tf-bootstrap:
	bash scripts/check_aws_auth.sh
	uv run python scripts/tf_bootstrap.py

tf-plan: export AWS_PROFILE := $(AWS_PROFILE_NAME)
tf-plan:
	uv run python scripts/tf_plan.py
