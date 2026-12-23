FROM ghcr.io/astral-sh/uv:0.8.4-python3.13-bookworm-slim AS dependencies
WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY libs libs
COPY services services
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked

FROM python:3.13-slim-bookworm
WORKDIR /app
COPY --from=dependencies /app /app
COPY conftest.py ./
ENV PATH="/app/.venv/bin:$PATH" PYTHONDONTWRITEBYTECODE=1
CMD ["pytest", "-m", "not integration"]
