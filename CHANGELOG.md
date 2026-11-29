# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
as described in [CONTRIBUTING.md](CONTRIBUTING.md#versioning--releases).

## [Unreleased]

### Added
- Repository scaffolding (`src/nse/`, `tests/`, `infra/`, `deploy/`, `seeds/`, `schemas/`, `docs/runbooks/`).
- Python 3.13 toolchain with `uv`, `ruff`, `mypy` (strict on `src/nse/contracts/`), `pytest`, `pytest-socket`, and `pre-commit`.
- `Makefile` targets (`setup`, `lint`, `test`, `test-contracts`, `test-integration`, `check`).
- GitHub Actions CI workflow running lint, unit, contract, and integration test jobs on PRs and pushes to `main`.
