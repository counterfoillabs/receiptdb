# The quick-start kit

PostgreSQL with pgvector and the ReceiptDB API under Docker Compose, on this machine only (`127.0.0.1`). It runs the
Community image, `ghcr.io/counterfoillabs/receiptdb`, by default.

```bash
./setup.sh                  # writes .env with a random API key, database password and subject secret; ./setup.sh X.Y.Z for a version
docker compose up -d --wait
curl -s http://127.0.0.1:8321/health
```

Every `RECEIPTDB_*` line in `.env` reaches the server ([configuration.md](../../docs/configuration.md)). Upgrading:
[ops/upgrading.md](../../docs/ops/upgrading.md). For production, see [ops/deploy.md](../../docs/ops/deploy.md).

## ReceiptDB Enterprise

One setting: `RECEIPTDB_IMAGE` names the Enterprise image, `ghcr.io/counterfoillabs/receiptdb-ee`, which includes the
core. Then set `RECEIPTDB_LICENSE=` to your licence in `.env`. Enterprise is released on its own
([releases.md](../../docs/releases.md#editions)), its first 1.x release after 1.0.0, so name the Enterprise version you
run.

```bash
RECEIPTDB_IMAGE=ghcr.io/counterfoillabs/receiptdb-ee ./setup.sh X.Y.Z   # your Enterprise version; or RECEIPTDB_IMAGE and RECEIPTDB_VERSION in an existing .env
echo "$GITHUB_TOKEN" | docker login ghcr.io -u <your-github-username> --password-stdin   # once: the image is private; the token needs read:packages
docker compose up -d --wait
```

The provenance explorer is then at http://127.0.0.1:8321/ui (sign in with the API key from `.env`). The Helm chart
switches the same way, with `image.repository` ([ops/deploy.md](../../docs/ops/deploy.md#kubernetes-helm)).
