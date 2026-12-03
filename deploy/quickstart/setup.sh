#!/usr/bin/env bash
# One-time setup for the ReceiptDB quick-start kit: writes .env with a random API key, database password and
# subject secret (the keyed hashes erasure keeps). Re-running keeps an existing .env. Usage: ./setup.sh [version]
set -euo pipefail
cd "$(dirname "$0")"
VERSION=${1:-1.0.0-rc.1}
IMAGE=${RECEIPTDB_IMAGE:-ghcr.io/counterfoillabs/receiptdb}

if [ -f .env ]; then
  echo ".env already exists; keeping it (delete it to start over)."
else
  rand() { LC_ALL=C tr -dc 'A-Za-z0-9' < /dev/urandom | head -c "$1"; }
  umask 077
  cat > .env <<ENV
# Written by setup.sh. Keep this file private: it holds your API key, database password and subject secret.
RECEIPTDB_IMAGE=$IMAGE
RECEIPTDB_VERSION=$VERSION
RECEIPTDB_API_KEY=rdb_local_$(rand 40)
POSTGRES_PASSWORD=$(rand 32)
# The secret for the keyed hashes erasure keeps of subjects, URIs and content (docs/configuration.md). Keep it
# with your backups but outside the database: without it, those hashes can be confirmed against a guess.
RECEIPTDB_SUBJECT_SECRET=$(rand 48)
ENV
  echo "Wrote .env (API key, database password and subject secret generated)."
fi

cat <<NEXT

Next:
  1. Start it:
       docker compose up -d --wait
  2. Check it:
       curl -s http://127.0.0.1:8321/health
       curl -s -H "Authorization: Bearer \$(grep ^RECEIPTDB_API_KEY .env | cut -d= -f2)" http://127.0.0.1:8321/v1/status
     API reference: http://127.0.0.1:8321/docs

Then take the tour: docs/tour.md
NEXT
