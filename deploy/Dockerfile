# Single container image serving every NSE service role (D6).
# Usage: docker run nse:local <role> [args...]
# Roles: migrate, bootstrap, api (and upcoming: feed-poller, article-fetcher,
#        processor, indexer, lake-committer, backfill, admin)

FROM python:3.13-slim AS base

COPY --from=ghcr.io/astral-sh/uv:0.10.7 /uv /uvx /usr/local/bin/

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_NO_DEV=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH"

WORKDIR /app

# Install third-party dependencies first for layer caching.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-install-project --no-dev

# Copy application source (including SQL migrations under src/nse/db/migrations) and install project.
COPY src ./src
RUN uv sync --frozen --no-dev

# Run as an unprivileged user.
RUN useradd --create-home --uid 10001 nse \
    && mkdir -p /data/iceberg \
    && chown -R nse:nse /app /data/iceberg

USER nse

ENTRYPOINT ["nse"]
CMD ["--help"]
