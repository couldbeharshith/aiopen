# syntax=docker/dockerfile:1

# Shared image for every Python service.
#   docker build -f docker/python.Dockerfile --build-arg SERVICE=inventory .
# SERVICE is the uv package name (inventory, checkout, catalog, payment-mock, notifier, ops-copilot).
# APP is the console script to run; it defaults to "<SERVICE>-api", else "<SERVICE>".
# Workers use the same image with a different command, e.g. `command: inventory-worker`.

ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.8.4-python3.13-bookworm-slim
ARG PYTHON_IMAGE=python:3.13-slim-bookworm

FROM ${UV_IMAGE} AS manifests
WORKDIR /src
COPY libs libs
COPY services services
RUN find libs services -type f ! -name pyproject.toml -delete \
 && find libs services -depth -type d -empty -delete

FROM ${UV_IMAGE} AS builder
ARG SERVICE
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0 \
    UV_PROJECT_ENVIRONMENT=/app/.venv
WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY --from=manifests /src ./
RUN --mount=type=cache,target=/root/.cache/uv \
    : "${SERVICE:?build arg SERVICE is required}" \
 && uv sync --frozen --no-dev --no-install-workspace --package "$SERVICE"
COPY libs libs
COPY services services
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-editable --package "$SERVICE"

FROM ${PYTHON_IMAGE} AS runtime
ARG SERVICE
ARG APP=
RUN groupadd --system --gid 10001 app \
 && useradd --system --uid 10001 --gid app --no-create-home --home-dir /nonexistent \
    --shell /usr/sbin/nologin app
COPY --from=builder /app/.venv /app/.venv
RUN set -eu; \
    bin=/app/.venv/bin; \
    app="$APP"; \
    if [ -z "$app" ]; then \
      app="$SERVICE-api"; \
      [ -x "$bin/$app" ] || app="$SERVICE"; \
    fi; \
    [ -x "$bin/$app" ] || { echo "package '$SERVICE' has no console script '$app'" >&2; exit 1; }; \
    ln -s "$app" "$bin/run-service"
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    SECRETS_DIR=/run/secrets
WORKDIR /app
USER 10001:10001
EXPOSE 8000 9000
CMD ["run-service"]
