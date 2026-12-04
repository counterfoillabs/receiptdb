# Deploying ReceiptDB

For operators putting ReceiptDB into production: the components, supported versions, images, a path prefix,
upgrades, and Kubernetes with the Helm chart, including running it from Argo CD, on OpenShift and from Terraform.
[PostgreSQL](postgres.md), [sizing](scaling.md), [backups](backup-restore.md), [security](security.md),
[monitoring](monitoring.md) and [the integrations](integrations.md) each have a page.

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

## Kubernetes (Helm)

The chart's `values.yaml` describes each value it takes; this section is what it installs and how to run it.

`deploy/helm/receiptdb` deploys the API: a Deployment (two replicas by default, spread across nodes,
rolling updates with no unavailable replica), a Service, a PodDisruptionBudget, and optionally an
Ingress, an autoscaler, housekeeping CronJobs (`jobs:`) and Enterprise connector watchers (`connectors:`, one
Deployment of `receipt-ee sync … --watch` per entry: one replica, `Recreate`, a termination grace period for one
batch, `jobEnv` over `env`, `connectorResources` (768Mi requested, no limit) unless the entry sets `resources`;
[enterprise/connectors/change-feeds.md](../enterprise/connectors/change-feeds.md), "Sizing") and the authorization engine's watcher
(`authzWatch.enabled`: one Deployment of `receipt-ee authz watch` with the API's secret and env;
[enterprise/engine-readers.md](../enterprise/engine-readers.md)). PostgreSQL isn't part of it.

```bash
kubectl create secret generic receiptdb \
  --from-literal=RECEIPTDB_DSN='postgresql://receipt:...@db.internal:5432/receipt?sslmode=require' \
  --from-literal=RECEIPTDB_API_KEY="$(openssl rand -hex 32)" \
  --from-literal=RECEIPTDB_METRICS_TOKEN="$(openssl rand -hex 32)" \
  --from-literal=RECEIPTDB_SUBJECT_SECRET="$(openssl rand -hex 32)"
helm install receiptdb oci://ghcr.io/counterfoillabs/charts/receiptdb --version <version> \
  --set 'jobs[0].name=retention' --set 'jobs[0].schedule=30 3 * * *' \
  --set 'jobs[0].args={receipt,retention,--all-tenants,--kind,answer,--older-than-days,365}'
```

Each release publishes the chart at its own version, `<version>` above (the release's tag without the `v`), to the
same registry as the image; no login is needed. `helm show values oci://ghcr.io/counterfoillabs/charts/receiptdb
--version <version>` prints the values it takes, and `helm upgrade receiptdb oci://ghcr.io/counterfoillabs/charts/receiptdb
--version <new version>` moves a release to another. Always pass `--version`: Helm leaves release candidates out of
"latest", so a candidate is named in full (this release is `--version 1.0.0-rc.1`). From a checkout of this
repository at a release's tag, the path `deploy/helm/receiptdb` installs the same chart.

Each release's chart is signed by the public repository's release workflow with Sigstore's keyless signing, by its
digest, as the image is. To check it before installing, use the `cosign verify` command in
[verifying-releases.md](../verifying-releases.md#verify-the-chart).

The chart pulls the Community image, `ghcr.io/counterfoillabs/receiptdb` at the chart's `appVersion`, unless
`image.repository` (and `image.tag`) say otherwise. To run exactly the image you verified, set `image.digest` to the
digest `cosign verify` printed (`--set image.digest=sha256:...`): the pods then run `<repository>@sha256:...` and the
tag is ignored. Keep the digest out of `image.repository`; the chart stops the render if it finds one there. **ReceiptDB Enterprise** sets its own image, the registry
secret that pulls it, and the licence in the Secret:

```bash
kubectl create secret generic receiptdb ... --from-literal=RECEIPTDB_LICENSE='...'
helm install receiptdb oci://ghcr.io/counterfoillabs/charts/receiptdb --version <version> \
  --set image.repository=ghcr.io/counterfoillabs/receiptdb-ee \
  --set 'imagePullSecrets[0].name=ghcr-counterfoil'
```

Here `<version>` is one with an Enterprise release: Enterprise is released on its own
([releases.md](../releases.md#editions)), its first 1.x release after 1.0.0.

Every container runs as the image's non-root user with no privilege escalation, every capability dropped and the
runtime's default seccomp profile (`seccompProfile: RuntimeDefault`), so the chart installs in a namespace that
enforces Kubernetes' `restricted` Pod Security Standard (`pod-security.kubernetes.io/enforce: restricted`). Each
container's root filesystem is read-only too (`readOnlyRootFilesystem`, on by default): ReceiptDB's containers write
to an `emptyDir` at `/tmp` and at `/home/receipt/.cache` (where an image built with a local embedder keeps the model
it downloads), Presidio's to `/tmp` and its home. A volume of your own at one of ReceiptDB's paths (`extraVolumes` and
`extraVolumeMounts`) takes the place of the chart's. The `emptyDir`s have no `sizeLimit`, since a downloaded model's
size is the image's choice: bound what a pod may write with `resources.limits.ephemeral-storage`, which counts them,
and the kubelet evicts a pod that exceeds it. No pod mounts a service-account token
(`serviceAccount.automountToken: false`): ReceiptDB never calls the Kubernetes API, and Vault's Kubernetes auth, which
logs in with the token, turns it on ([security.md](security.md#secrets-from-vault)).
containerd and CRI-O ship that default profile. CI installs the chart on a [kind](https://kind.sigs.k8s.io) cluster
(Kubernetes 1.37, Helm 4) in a namespace enforcing `restricted`, with two replicas on one database: a write, a search
through the Service and through each pod, a retraction, the retention CronJob, and a `helm upgrade` from the chart and
image before the change, its data kept, then the CronJob again (`scripts/kind-smoke.sh`, which runs on a laptop with
Docker too). No managed Kubernetes service is tested.

Every `RECEIPTDB_*` variable in the Secret reaches the API and the jobs; non-secret settings go in
`env` (see `values.yaml`). Each API pod upgrades the schema before the API starts, in an init container that runs
`receipt migrate` (`migrate.initContainer`, on by default): no probe times it, so a long migration isn't killed, each
migration commits on its own and is logged with its duration, and replicas starting together take turns on a lock
(the one waiting logs whose lock it is). The rollout waits for it: allow for the longest migration in
`helm upgrade --timeout` and the Deployment's progress deadline ([upgrading.md](upgrading.md#what-happens-to-your-database)).
The search index Job (`indexJob.enabled`, on by default) runs at each install and upgrade, but the release doesn't
wait for it: a ledger's first index build can take longer than `helm upgrade`'s timeout, so it is a plain Job, one
per revision (`<release>-receiptdb-index-<revision>`), kept until `indexJob.ttlSecondsAfterFinished` (a day) after it
ends, and stopped if it runs longer than `indexJob.activeDeadlineSeconds` (six hours; `0` for no limit), so a Job
that never finishes isn't kept for ever. Its build takes the database's build turn like every ReceiptDB build, so it
queues behind a server's build running at the time ("waiting" in its log, once a minute), and that wait counts
within the same deadline. Each upgrade's Job has its own name, so a failed or stopped one never
blocks a later upgrade. The deadline is for a Job that hangs, not a limit to build within: a ledger whose first build
needs longer (hundreds of millions of vectors) wants a higher one, or `0`, before the install. PostgreSQL finishes a
build whose Job was stopped (or whose pod was killed or drained); until the next build (the next upgrade's Job, or
`receipt index build`) takes that index up, `receipt index status` reports it `invalid` and searches run exactly.
Follow the Job with `kubectl logs job/<its name>`; `receipt index status` (or `GET /v1/status`) says when the index is
ready, and searches work meanwhile, exactly and slower. Don't pass `--wait-for-jobs` (or Terraform's
`wait_for_jobs = true`): that waits for the build again. The chart deploys no Postgres: a parallel build's shared memory
(`/dev/shm`, or `min_dynamic_shared_memory`) is the database's own deployment's to size
([scaling.md](scaling.md#the-search-index), "Shared memory for parallel builds").

**`helm rollback` doesn't go back** once the new release has migrated the schema: there is no downgrade, and going
back is a restore ([rolling back](upgrading.md#rolling-back)). A rollback still renders the older revision, so its
pods' and its index Job's `migrate` init containers run the older image against the newer schema and fail
(`SchemaTooNewError`): the pods don't start, which is why it isn't a way back, and that index Job fails harmlessly and
is removed by its TTL.
Secrets can come as files instead: `extraVolumes` and `extraVolumeMounts` mount a Secret or a CSI volume into every
pod, each secret's `_FILE` form points at its file, and `existingSecret: ""` loads no Secret at all; `serviceAccount`
gives the pods an identity of their own, and `jobEnv` gives every ReceiptDB pod but the API's (the connector watchers,
the authorization watcher, the CronJobs, the index Job and the `pii scan` Job) settings of their own. Their annotations
come in two values, since an injected sidecar suits a pod that runs for ever and not one that must complete:
`jobPodAnnotations` for the Jobs (the CronJobs, the index Job, the `pii scan` Job) and `watcherPodAnnotations` for the
watchers (the connectors' and the authorization watcher; unset, they take `jobPodAnnotations`)
([Secrets from Vault](security.md#secrets-from-vault)). None of these changes anything until set.

The connectors' source tokens (`GRAPH_ACCESS_TOKEN`, `SHAREPOINT_ACCESS_TOKEN`, `GOOGLE_ACCESS_TOKEN`, the
`CONFLUENCE_*` settings, `SLACK_BOT_TOKEN`, the object stores' `AWS_*` and `AZURE_STORAGE_*`) belong in a Secret of their own, `connectorSecret`: the connector watchers and the `jobs:` entries
that run `receipt-ee sync` load it, and the API pods only while a connector is rechecked at the source (a
`connectors:` entry with `recheck: always` or `behind`, which also passes `--recheck`; `recheckInApi: true` for one run
under `jobs:`). Use read-only tokens: the API reads one per connector type it rechecks
([enterprise/live-recheck.md](../enterprise/live-recheck.md)), and never `SHAREPOINT_ACCESS_TOKEN`, which only the
SharePoint sync reads (its site groups' members, [enterprise/connectors/sharepoint.md](../enterprise/connectors/sharepoint.md#sharepoints-site-groups)). Kept in `existingSecret` instead, they reach every pod.

### Kubernetes sketch

What the chart renders, cut down: the API, and a SharePoint watcher as its own Deployment (`connectors:`). The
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

### The subject secret

When ReceiptDB erases a record it keeps hashes of the subjects, URIs, content and reasons involved, so it can still
say "this was erased" and refuse the same data again. `RECEIPTDB_SUBJECT_SECRET` keys those hashes (HMAC-SHA256).
Without it they are plain SHA-256 digests, and anyone holding a copy of the database or a backup can confirm a
guessed email address or URI against them ([configuration.md](../configuration.md)).

The chart requires it by default (`requireSubjectSecret: true`). Every pod reads it from the key
`RECEIPTDB_SUBJECT_SECRET` in the Secret `existingSecret` names, and a pod whose Secret lacks that key doesn't start:
Kubernetes reports `CreateContainerConfigError` and names the missing key. With `existingSecret: ""`, set
`RECEIPTDB_SUBJECT_SECRET_FILE` in `env` to a mounted file instead, or the render stops.

- **Set it before the first write.** Hashes written without it are converted at the first start that has it (the
  `migrate` init container does this), so adding it later is possible but rewrites every stored hash, and backups
  taken before then keep the plain digests until they expire.
- **Keep a copy outside the cluster**, with your backups but not in the database. A restored database needs the same
  secret: with a different one, the hashes already stored no longer match, so ReceiptDB stops recognising what it
  erased. To change it, follow `RECEIPTDB_SUBJECT_SECRET_PREVIOUS` ([configuration.md](../configuration.md)); never
  just replace it.
- **ReceiptDB Enterprise with crypto-shredding** derives the secret from the master key and ignores this variable:
  set `requireSubjectSecret: false` (the Vault examples in `deploy/helm/examples/` do).

`requireSubjectSecret: false` also lets a pod start without it, with plain digests and a warning at each start.

## Running the chart from Argo CD

An Argo CD `Application` installs the chart from this repository's `deploy/helm/receiptdb` at a release's tag, with
your values in `valuesObject`:

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: receiptdb
  namespace: argocd
spec:
  project: default
  source:
    repoURL: https://github.com/counterfoillabs/receiptdb.git
    targetRevision: v<version>
    path: deploy/helm/receiptdb
    helm:
      valuesObject:
        existingSecret: receiptdb
        ingress:
          enabled: true
          hosts:
            - host: receiptdb.example.com
              paths: [{path: /, pathType: Prefix}]
  destination:
    server: https://kubernetes.default.svc
    namespace: receiptdb
  syncPolicy:
    automated: {prune: true, selfHeal: true}
```

The Secret that `existingSecret` names is created outside the Application, as for `helm install` (`kubectl create
secret`, or your secrets operator): keep secrets out of `valuesObject`, which anyone who can read the Application
sees.

The chart's signature covers the chart published to `oci://ghcr.io/counterfoillabs/charts/receiptdb`, not this git
path: installed from the path, nothing is signed and what you rely on is the repository's tag. To install the signed
chart, make the source a Helm OCI one: `repoURL: ghcr.io/counterfoillabs/charts` (without `oci://`), `chart: receiptdb`
and `targetRevision: <version>` in place of `path`. The Community chart is public, so Argo CD needs no repository
entry for it; a registry that needs credentials is registered as a repository of type `helm` with `enableOCI: "true"`.
Check the chart first with [the chart's `cosign verify`](../verifying-releases.md#verify-the-chart): Argo CD doesn't
check its signature for you.

Argo CD renders the chart itself and runs Helm's hooks as its own: the `pii scan` Job is a
`post-install,post-upgrade` hook, so it runs after each sync that changes the release, and is deleted once it
succeeds (`hook-succeeded`). The index Job is a PostSync hook of Argo CD's own, recreated at each sync.

## Running the chart on OpenShift

Every ReceiptDB container the chart starts runs as the image's user, UID 10001, with `runAsNonRoot`, no privilege
escalation and every capability dropped; the chart's Presidio analyzer (`pii.analyzer.enabled`) runs as UID 1001.
The chart sets these in its templates, not from values. OpenShift's default `restricted-v2` security context
constraint gives each pod a UID from the namespace's range and refuses a pod that names its own, so give the pods'
service account one that admits a fixed non-root UID, `nonroot-v2`:

```yaml
serviceAccount:
  create: true
```

```bash
oc adm policy add-scc-to-user nonroot-v2 -z receiptdb -n receiptdb   # the release receiptdb's service account
```

With `serviceAccount.create`, the API, the index Job, the CronJobs, the `pii scan` Job and the watchers all run as
that account (named after the release, `receiptdb` for a release named `receiptdb`). The Presidio analyzer runs as the
namespace's `default` account, which then needs the same constraint. The API serves plain HTTP on the Service's port
`http`: expose it with the chart's Ingress (`ingress.enabled`), which OpenShift's router serves as a Route, or with a
Route of your own that terminates TLS (`oc create route edge receiptdb --service=receiptdb --port=http`).

## Installing the chart with Terraform

Terraform's `helm`, `kubernetes` and `random` providers install the published chart at a release's version,
with the Secret beside it. The database is your managed service's own resource ([PostgreSQL](postgres.md) says what it
needs); its connection string comes in as a variable:

```hcl
variable "database_dsn" {
  type      = string
  sensitive = true   # postgresql://receipt:…@db.internal:5432/receipt?sslmode=require
}

resource "random_password" "api_key" {
  length  = 64
  special = false
}

resource "random_password" "subject_secret" {
  length  = 64
  special = false
}

resource "kubernetes_secret" "receiptdb" {
  metadata {
    name      = "receiptdb"
    namespace = "receiptdb"
  }
  data = {
    RECEIPTDB_DSN            = var.database_dsn
    RECEIPTDB_API_KEY        = random_password.api_key.result
    RECEIPTDB_SUBJECT_SECRET = random_password.subject_secret.result
  }
}

resource "helm_release" "receiptdb" {
  name       = "receiptdb"
  namespace  = "receiptdb"
  repository = "oci://ghcr.io/counterfoillabs/charts"
  chart      = "receiptdb"
  version    = "<version>"
  depends_on = [kubernetes_secret.receiptdb]
  values = [<<-EOT
    existingSecret: receiptdb
    replicaCount: 2
  EOT
  ]
}
```

Any value of the chart goes in the `values` document; secret settings go in the Secret, never in `values`, which
Terraform keeps in its state and plan output. The subject secret lives in Terraform's state too: keep a copy outside it,
since a replaced `random_password` would be a new secret ([The subject secret](#the-subject-secret)).
