# syntax=docker/dockerfile:1.7
FROM ghcr.io/astral-sh/uv:0.11.28 AS uv

FROM python:3.12-slim AS runtime

ARG VUZOL_BUILD_GIT_SHA=unknown
LABEL org.opencontainers.image.revision=$VUZOL_BUILD_GIT_SHA
ENV VUZOL_BUILD_GIT_SHA=$VUZOL_BUILD_GIT_SHA

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

COPY --from=uv /uv /uvx /bin/

RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 vuzol \
    && useradd --system --uid 10001 --gid vuzol --create-home vuzol \
    && mkdir -p /srv/vuzol/artifacts \
    && chown -R vuzol:vuzol /srv/vuzol \
    && chmod 0770 /srv/vuzol/artifacts

WORKDIR /app

COPY pyproject.toml uv.lock README.md alembic.ini ./
RUN uv sync --frozen --no-dev --extra mcp --no-install-project

COPY src ./src
COPY alembic ./alembic
RUN uv sync --frozen --no-dev --extra mcp

ENV PATH="/app/.venv/bin:$PATH"

USER 10001:10001

EXPOSE 8000

CMD ["vuzol-app"]
