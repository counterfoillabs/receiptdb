# Deploying ReceiptDB

For operators putting ReceiptDB into production: the components, supported versions, images, a path prefix and upgrades.
[The Helm chart](helm.md), [PostgreSQL](postgres.md), [sizing](scaling.md), [backups](backup-restore.md),
[security](security.md), [monitoring](monitoring.md) and [the integrations](integrations.md) each have a page.

ReceiptDB is a stateless API process in front of PostgreSQL with pgvector. Every durable piece of state lives in Postgres: records, derivation graph, vectors, audit events, and (Enterprise) directory, keys, tenants and sync state. Run it the way you run any Postgres-backed service.

```
clients (LangChain, LlamaIndex, TS, agents)
        │  HTTPS (API keys, OIDC tokens)
        ▼
┌──────────────────────────┐     ┌────────────────────────────┐
│  receipt serve  × N      │────▶│  PostgreSQL 16/17 + pgvector │
│  (stateless, behind LB)  │     │  primary  →  standby (HA)    │
└──────────────────────────┘     └────────────────────────────┘
        ▲                                  │
  connector watchers, jobs:                ▼
  receipt-ee sync, rederive workers,   backups / WAL archive
  receipt retention, verify-log        (see ops/backup-restore.md)
```

## Components

| Component | How to run | Scaling |
|---|---|---|
| API (`receipt serve`) | Community: the `ghcr.io/counterfoillabs/receiptdb` image (built from the root `Dockerfile`, with no Enterprise code in it; the default of the Helm chart and the quick-start kit). Enterprise: the `receiptdb-ee` image (the Helm chart uses it when `image.repository` names it, the quick-start kit when `RECEIPTDB_IMAGE` in its `.env` does: [deploy/quickstart](../../deploy/quickstart/README.md#receiptdb-enterprise)). 2+ replicas behind a load balancer | Stateless; scale horizontally. Each process holds a connection pool (`RECEIPTDB_POOL_SIZE`, default 10) and serves that many requests at once; the rest queue for up to `RECEIPTDB_POOL_TIMEOUT` seconds. Size Postgres `max_connections` for workers × pool × replicas ([Sizing](scaling.md#sizing)). A request that waits too long or an unreachable database answers 503 with `Retry-After`, and connections are re-checked after a database restart or failover. |
| MCP endpoint (`/mcp`) | Part of the API, when `RECEIPTDB_EMBED_MODEL` is set (`openai:`/`ollama:` embeddings need no local weights) | Stateless: any replica serves any request; authenticated per request like `/v1` |
| PostgreSQL + pgvector | PostgreSQL 16 or 17 with pgvector 0.8.2 or later ([supported versions](#supported-versions)): managed (validated on RDS, Cloud SQL and Azure Flexible Server: [validation](../validation/README.md); Aurora, Crunchy and Neon/Lakebase not yet run) or your own | Vertical first. Every API process needs the primary: read replicas aren't supported yet ([High availability](postgres.md#high-availability)) |
| Connector sync (Enterprise) | SharePoint and Google Drive by drive or folders: `receipt-ee sync … --watch`, a long-running process per source (the chart's `connectors:`, a Deployment). Confluence, Slack, the filesystem: `receipt-ee sync …` on a schedule (cron / Kubernetes CronJob) | One process or job per source, one replica (the connector's lock makes a second idle); sync state is per connector |
| Object-store watcher (Enterprise) | S3, GCS and Azure Blob with an event queue: `receipt-ee sync s3 \| gcs \| azure-blob … --events … --watch`, a long-running process per source (the chart's `connectors:`); without `--events`, on a schedule | One process or job per source, one replica (the connector's lock makes a second idle) |
| Authorization engine watcher (Enterprise) | `receipt-ee authz watch` (the chart's `authzWatch`, a Deployment), when a connector takes documents' readers from SpiceDB or OpenFGA (`--engine-readers`) | One process for the deployment, every tenant included (its lock makes a second idle) |
| Re-derivation workers | Your code calling `rederive()`, or any service using `GET/POST /v1/rederive` | As needed; items are claimed (`rederive()` does it; HTTP workers use `?claim=true`), so parallel workers never rebuild the same item |
| Housekeeping | `receipt retention --complete-only --all-tenants` (daily; the chart's `retentionJob`, on by default), `receipt retention …`, `receipt-ee anchor-log` (hourly), `receipt-ee verify-log`, `receipt-ee export-audit` on a schedule | Light |

## Supported versions

PostgreSQL 16 and 17 with pgvector 0.8.2 or later are supported and run in CI: the latest pgvector on PostgreSQL 17 in both pooler modes, and pgvector 0.8.2, the managed services' floor, on PostgreSQL 16 and 17. At start, and on every entry point that prepares the schema, ReceiptDB refuses pgvector older than 0.8.0 (filtered search relies on its iterative index scans) and logs a warning below 0.8.3, which fixed HNSW index corruption during `VACUUM`: update the extension (`ALTER EXTENSION vector UPDATE`, or the service's PostgreSQL minor), then rebuild the search indexes (`receipt index build` after dropping them, or `REINDEX INDEX CONCURRENTLY` each `ann_*` index). PostgreSQL 15 and older are unsupported; 18 is untested and best effort; both log a warning. `GET /v1/status` reports `database.postgres` and `database.pgvector`.

## Building on the images

Both images install their Python packages from the repository's `uv.lock`, the exact versions and hashes
(`scripts/check-image-lock.py` checks a built image against it), into `/app/.venv`, which is first on `PATH`: the
image's `python` and `receipt` are that environment's. The images carry no `pip` at all (the base image's is
removed), so nothing in them resolves packages. To add a package in an image built on one of them, bring
[uv](https://docs.astral.sh/uv/) in for the one step, as the images' own build does, and install into that environment
as root:

```dockerfile
FROM ghcr.io/astral-sh/uv:0.13.6 AS uv
FROM ghcr.io/counterfoillabs/receiptdb-ee:<version>
USER root
RUN --mount=from=uv,source=/uv,target=/usr/local/bin/uv \
    uv pip install --python /app/.venv/bin/python --no-cache 'torch>=2.3' --index-url https://download.pytorch.org/whl/cpu \
    && uv pip install --python /app/.venv/bin/python --no-cache 'receiptdb[promptguard]==<version>'
USER receipt
```

`receiptdb[...]==<version>` keeps the installed ReceiptDB and adds the extra's packages; uv isn't left in the image.
PyTorch's CPU wheels come from their own index in a step of their own (uv takes each package from the first index that
has it, so everything else stays on PyPI). A tool that runs `python -m pip` itself, such as spaCy's `python -m spacy
download`, needs `pip` in the environment: add `pip` to the second `uv pip install` line.

## Behind a path prefix

A reverse proxy or a shared ingress can serve the API under a prefix (`https://tools.example.com/receiptdb/…`). The
proxy strips the prefix before forwarding (`/receiptdb/v1/status` arrives as `/v1/status`), and the server is told
what it stripped: `receipt serve --root-path /receiptdb` (or `RECEIPTDB_ROOT_PATH`). A proxy that forwards the prefix
unchanged doesn't work: the server answers 404, with or without the setting. The explorer is then at `/receiptdb/ui`:
it loads its script relative to the page and calls the API under the prefix it was loaded from. With SSO, register
`https://tools.example.com/receiptdb/ui` as the redirect URI.

## Upgrades

Backing up, `receipt migrate`, what each release's migrations lock, the rolling-upgrade window and each release's
steps: [upgrading.md](upgrading.md).

## Kubernetes sketch

What the Helm chart renders, cut down: the API, and a SharePoint watcher as its own Deployment (`connectors:`). The
source's tokens are in a secret of their own, which the API pods don't get unless a connector is rechecked at the
source (the chart's `existingSecret` and `connectorSecret`).

```yaml
apiVersion: apps/v1
kind: Deployment
metadata: { name: receiptdb }
spec:
  replicas: 2
  selector: { matchLabels: { app: receiptdb } }
  template:
    metadata: { labels: { app: receiptdb } }
    spec:
      containers:
        - name: api
          image: ghcr.io/counterfoillabs/receiptdb-ee:<version>
          ports: [{ containerPort: 8321 }]
          envFrom: [{ secretRef: { name: receiptdb-secrets } }]
          readinessProbe: { httpGet: { path: /ready, port: 8321 } }
          livenessProbe: { httpGet: { path: /health, port: 8321 } }
          resources: { requests: { cpu: "500m", memory: 512Mi } }
---
apiVersion: apps/v1
kind: Deployment
metadata: { name: receiptdb-sync-sharepoint }
spec:
  replicas: 1                     # the connector's lock makes a second idle
  strategy: { type: Recreate }    # never two at once during a rollout
  selector: { matchLabels: { app: receiptdb-sync-sharepoint } }
  template:
    metadata: { labels: { app: receiptdb-sync-sharepoint } }
    spec:
      terminationGracePeriodSeconds: 120
      containers:
        - name: sync
          image: ghcr.io/counterfoillabs/receiptdb-ee:<version>
          command: ["receipt-ee", "sync", "sharepoint", "<drive id>", "--org-domain", "acme.com", "--watch"]
          envFrom:
            - secretRef: { name: receiptdb-secrets }
            - secretRef: { name: receiptdb-connector-secrets }   # the source's tokens
```
