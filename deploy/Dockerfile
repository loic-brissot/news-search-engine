# Single container image serving every NSE service role (D6).
# Usage: docker run nse:local <role> [args...]
# Roles: migrate, bootstrap, feed-poller, article-fetcher, processor, indexer,
#        lake-committer, api, admin (and upcoming: backfill)

FROM python:3.13-slim AS base

COPY --from=ghcr.io/astral-sh/uv:0.10.7 /uv /uvx /usr/local/bin/

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_NO_DEV=1 \
    PYTHONUNBUFFERED=1 \
    NSE_SEEDS_DIR=/app/seeds \
    NSE_EMBEDDING_MODEL_DIR=/app/models/multilingual-e5-small \
    NSE_LID_MODEL_PATH=/app/models/lid.176.ftz \
    PATH="/app/.venv/bin:$PATH"

WORKDIR /app

# Install postgresql-client so pg_dump is available for daily ctl schema dumps (§4.4).
RUN apt-get update \
    && apt-get install -y --no-install-recommends postgresql-client \
    && rm -rf /var/lib/apt/lists/*

# Install third-party dependencies first for layer caching.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-install-project --no-dev

# Copy application source, SQL migrations, and seed configuration, then install project.
COPY src ./src
COPY seeds ./seeds
RUN uv sync --frozen --no-dev

# Export the pinned multilingual-e5-small int8 ONNX model and download lid.176.ftz
# so runtime needs no network (D8, D14).
RUN python -m nse.embeddings.export --output-dir /app/models/multilingual-e5-small \
    && rm -rf /root/.cache/huggingface \
    && python -m nse.langid.download --output /app/models/lid.176.ftz

# Run as an unprivileged user.
RUN useradd --create-home --uid 10001 nse \
    && mkdir -p /data/iceberg \
    && chown -R nse:nse /app /data/iceberg

USER nse

ENTRYPOINT ["nse"]
CMD ["--help"]
