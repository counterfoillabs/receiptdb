#!/bin/bash
# FP-1's A/B: a second benchmark virtualenv, the locked set (uv.lock) except the HTTP server stack, taken back to the
# newest releases as of a date. The one-process API was 2.5 times slower on 2026-10-29 than on 2026-10-14, on unchanged
# code, when each pair's venv was installed afresh and unpinned; only the stack is moved, so a difference is its own.
# On the app machine, in /opt/receiptdb, after bench/setup-server.sh app:
#   bench/venv-before.sh 2026-10-14            builds .venv-before
#   PY=.venv-before/bin/python API_ARGS="--workers 1 --repeat 3" STEPS=api bench/run-all.sh default
# and the same without PY, alternately; each run's pip-freeze.txt names what differs between the two.
set -euo pipefail
date=${1:?usage: bench/venv-before.sh YYYY-MM-DD}
cd "$(dirname "$0")/.."
STACK=(fastapi starlette uvicorn uvloop httptools h11 anyio pydantic pydantic-core)
# The locked set exactly as bench/setup-server.sh builds .venv (uv sync, so the lock's own indexes: an exported
# requirements file loses the CPU-only torch index and fails, Fable's read of the tooling)
UV_PROJECT_ENVIRONMENT=.venv-before uv sync -q --frozen --python python3.12 --extra dev --extra live --extra server --extra bench
if [ -f ee/pyproject.toml ]; then
  uv pip install -q --python .venv-before/bin/python --no-deps -e ee
fi
uv pip uninstall -q --python .venv-before/bin/python "${STACK[@]}"
uv pip install -q --python .venv-before/bin/python --exclude-newer "${date}T00:00:00Z" "${STACK[@]}"
.venv-before/bin/python -c "import fastapi, starlette, uvicorn; print('before', fastapi.__version__, starlette.__version__, uvicorn.__version__)"
.venv-before/bin/python -c "import httpx, numpy, pyarrow, huggingface_hub, receiptdb"  # the arm is whole (bench preflight's set)
if [ -x .venv/bin/python ]; then
  .venv/bin/python -c "import fastapi, starlette, uvicorn; print('locked', fastapi.__version__, starlette.__version__, uvicorn.__version__)"
fi
