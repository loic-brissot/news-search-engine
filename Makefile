.PHONY: setup export-model download-lid-model up down dev lint test test-contracts test-integration test-ranking generate-schemas check tf-bootstrap tf-plan deploy tunnel smoke logs cost ui-credentials rotate-ui-credentials public-url admin backfill destroy

AWS_PROFILE_NAME := news-search-engine-mfa
DAYS ?= 2

setup:
	uv sync --all-groups
	uv run pre-commit install
	$(MAKE) export-model

export-model:
	uv run python -m nse.embeddings.export
	$(MAKE) download-lid-model

download-lid-model:
	uv run python -m nse.langid.download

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

test-ranking:
	uv run pytest tests/ranking --disable-socket -s

check: lint test test-contracts

tf-bootstrap: export AWS_PROFILE := $(AWS_PROFILE_NAME)
tf-bootstrap:
	bash scripts/check_aws_auth.sh
	uv run python scripts/tf_bootstrap.py

tf-plan: export AWS_PROFILE := $(AWS_PROFILE_NAME)
tf-plan:
	uv run python scripts/tf_plan.py

deploy: export AWS_PROFILE := $(AWS_PROFILE_NAME)
deploy:
	bash scripts/check_aws_auth.sh
	uv run python scripts/deploy.py $(if $(VERSION),--version "$(VERSION)",)

tunnel: export AWS_PROFILE := $(AWS_PROFILE_NAME)
tunnel:
	bash scripts/check_aws_auth.sh
	uv run python scripts/tunnel.py

smoke: export AWS_PROFILE := $(AWS_PROFILE_NAME)
smoke:
	bash scripts/check_aws_auth.sh
	uv run python scripts/smoke.py

logs: export AWS_PROFILE := $(AWS_PROFILE_NAME)
logs:
	@if [ -z "$(SERVICE)" ]; then echo "Usage: make logs SERVICE=<service-name>" >&2; exit 1; fi
	bash scripts/check_aws_auth.sh
	AWS_PAGER="" aws logs tail "/nse/$(SERVICE)" --region eu-west-1 --follow --since 1h

cost: export AWS_PROFILE := $(AWS_PROFILE_NAME)
cost:
	bash scripts/check_aws_auth.sh
	uv run python scripts/cost.py

ui-credentials: export AWS_PROFILE := $(AWS_PROFILE_NAME)
ui-credentials:
	bash scripts/check_aws_auth.sh
	uv run python scripts/ui_credentials.py

rotate-ui-credentials: export AWS_PROFILE := $(AWS_PROFILE_NAME)
rotate-ui-credentials:
	bash scripts/check_aws_auth.sh
	uv run python scripts/rotate_ui_credentials.py

public-url: export AWS_PROFILE := $(AWS_PROFILE_NAME)
public-url:
	bash scripts/check_aws_auth.sh
	uv run python scripts/public_url.py

admin: export AWS_PROFILE := $(AWS_PROFILE_NAME)
admin:
	bash scripts/check_aws_auth.sh
	uv run python scripts/admin_remote.py -- $(ARGS)

backfill: export AWS_PROFILE := $(AWS_PROFILE_NAME)
backfill:
	bash scripts/check_aws_auth.sh
	uv run python scripts/backfill_remote.py --days $(DAYS)

destroy: export AWS_PROFILE := $(AWS_PROFILE_NAME)
destroy:
	bash scripts/check_aws_auth.sh
	uv run python scripts/tf_destroy.py
