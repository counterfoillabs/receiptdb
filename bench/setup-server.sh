#!/bin/bash
# Prepare a fresh Ubuntu 22.04 server for bench/run-all.sh. Run as root on the server, with the
# repository already at /opt/receiptdb (bench/deploy.sh puts it there):
#   bench/setup-server.sh db    Docker (Postgres runs in a container); the sysctls the tuned pass sets
#   bench/setup-server.sh app   Python 3.12, uv, the virtualenv with every benchmark dependency from uv.lock, /usr/bin/time
#   bench/setup-server.sh load  the api steps' load generator (bench/load_client.py): the system python3 alone, no venv
# Both roles are idempotent.
set -eu
role=${1:?db or app}
export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -y -q time lsb-release iputils-ping curl ca-certificates
case "$role" in
  db)
    command -v docker >/dev/null || curl -fsSL https://get.docker.com | sh
    docker compose version
    ;;
  app)
    apt-get install -y -q software-properties-common
    add-apt-repository -y ppa:deadsnakes/ppa
    apt-get install -y -q python3.12 python3.12-venv python3.12-dev build-essential
    # The benchmark set from uv.lock, as the images and make install have it (M5-04, ET-3), so the pair measures the
    # locked versions. uv is the release the Dockerfiles copy, its tarball checked against the hash pinned here.
    UV_VERSION=0.13.6
    case "$(uname -m)" in
      x86_64) uv_arch=x86_64 uv_sha=f29c3e94ffabd7e6f3ba521dba169a9b7ec12100bf3257087f0f24f6123f3645 ;;
      aarch64) uv_arch=aarch64 uv_sha=229e194255c7958d86d56e8790d969a6f74736592133f0dfd0076f754c642c1d ;;
      *) echo "no pinned uv for $(uname -m)" >&2; exit 1 ;;
    esac
    if ! uv --version 2>/dev/null | grep -qx "uv $UV_VERSION"; then
      tgz=/tmp/uv-$uv_arch.tar.gz
      curl -fsSL -o "$tgz" "https://github.com/astral-sh/uv/releases/download/$UV_VERSION/uv-$uv_arch-unknown-linux-gnu.tar.gz"
      echo "$uv_sha  $tgz" | sha256sum -c -
      tar -xzf "$tgz" -C /usr/local/bin --strip-components=1 "uv-$uv_arch-unknown-linux-gnu/uv"
      rm -f "$tgz"
    fi
    cd /opt/receiptdb
    uv sync --frozen --python python3.12 --extra dev --extra live --extra server --extra bench
    [ -f ee/pyproject.toml ] && uv pip install -q --python .venv/bin/python --no-deps -e ee
    # py-spy, pinned by uv.lock (the bench extra): the api step's profiled sample and the profile steps. It attaches by
    # ptrace, which run-all.sh runs as root for (its preflight's `bench.profiles check`); no container, so no SYS_PTRACE.
    want=$(sed -n '/^name = "py-spy"$/{n;s/^version = "\(.*\)"$/\1/p;}' uv.lock)
    [ "$(.venv/bin/py-spy --version)" = "py-spy $want" ] || { echo "py-spy isn't uv.lock's $want" >&2; exit 1; }
    .venv/bin/python -c "import fastapi, uvicorn, httpx, numpy, pyarrow, huggingface_hub, sentence_transformers; print('app ready')"
    ;;
  load)
    cd /opt/receiptdb  # -I -S: the standard library alone, as run-all.sh runs it over ssh
    python3 -I -S -c 'import sys; assert sys.version_info >= (3, 10), sys.version; sys.path.insert(0, "bench"); import load_client'
    echo "load ready"
    ;;
  *) echo "role must be db, app or load" >&2; exit 1 ;;
esac
