# syntax=docker/dockerfile:1

FROM python:3.12-slim AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

WORKDIR /app

RUN --mount=type=cache,target=/root/.cache/pip \
    pip install --upgrade uv

COPY pyproject.toml ./
COPY src ./src

RUN --mount=type=cache,target=/root/.cache/uv \
    uv venv /app/.venv && \
    uv pip install --python /app/.venv/bin/python .

FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH"

WORKDIR /app

RUN addgroup --system --gid 1001 appgroup && \
    adduser --system --uid 1001 --ingroup appgroup appuser

COPY --from=builder --link --chown=1001:1001 /app/.venv /app/.venv
COPY --link --chown=1001:1001 alembic.ini ./
COPY --link --chown=1001:1001 alembic ./alembic
COPY --link --chown=1001:1001 src ./src

USER appuser

EXPOSE 8000

CMD ["uvicorn", "payments.api.app:app", "--host", "0.0.0.0", "--port", "8000"]
