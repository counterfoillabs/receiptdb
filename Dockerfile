# ReceiptDB HTTP API. Build: docker build -t receiptdb .   Run: docker compose up (see docker-compose.yml)
# Installed from uv.lock (M5-04): the build stage syncs the locked set into /app/.venv, the final stage copies it and
# has no uv. The bases are pinned by digest; Dependabot proposes their bumps. scripts/check-image-lock.py checks the
# built image's packages against the lock for the extras on the `uv sync` lines below.
FROM ghcr.io/astral-sh/uv:0.13.6@sha256:af22a52f5eafef3d78e551599d405c02df61919d18028f0cea8eda93bc9986d0 AS uv

FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never UV_PROJECT_ENVIRONMENT=/app/.venv
WORKDIR /app
# The dependencies first, in a layer cached until the lock changes. otel: tracing is off unless RECEIPTDB_TRACING=on.
# pdf and office: `receipt ingest` reads PDF, Word and PowerPoint. anthropic: the default model provider, so memory,
# /mcp and model grounding start without a custom image (G-37: without it every model call failed
# "needs the SDK"). `receipt ask` also needs an embedder the image has: RECEIPTDB_EMBED_MODEL=openai:..., ollama:... or
# hash (the default needs sentence-transformers, `live`).
COPY pyproject.toml uv.lock README.pypi.md LICENSE NOTICE ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-install-project --extra server --extra otel --extra pdf --extra office --extra anthropic
COPY receiptdb ./receiptdb
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-editable --extra server --extra otel --extra pdf --extra office --extra anthropic

FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016
# The base's own pip goes too (ET-2): nothing in the image resolves packages, and its advisories don't ship
# (no bytecode written: the base ships none, and the layer stays a few kB).
# Debian's security updates newer than the base image (2026-11-30: libzstd1's CVE-2026-124851 was fixed in Debian
# before python:3.12-slim was rebuilt), so the image scan's HIGH gate sees the patched packages
RUN apt-get update && apt-get -y upgrade --no-install-recommends && rm -rf /var/lib/apt/lists/*
RUN PYTHONDONTWRITEBYTECODE=1 python -m pip uninstall -y -q pip \
    && useradd --create-home --uid 10001 receipt
WORKDIR /app
COPY --from=build /app/.venv /app/.venv

USER receipt
EXPOSE 8321
ENV PATH=/app/.venv/bin:$PATH \
    RECEIPTDB_SCHEMA=receipt \
    RECEIPTDB_LOG_FORMAT=json
HEALTHCHECK --interval=10s --timeout=3s --retries=5 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8321/health')" || exit 1
CMD ["receipt", "serve", "--host", "0.0.0.0", "--port", "8321"]
