# Secrets and hardening

For operators securing a deployment: where the secrets live and how they rotate, bringing them from Vault, and the
settings that harden the API, its rate limits included, and what leaves your network.

## Secrets and configuration

Every setting is an environment variable, listed with its meaning and default in
[configuration.md](../configuration.md), which also says which ones are secrets; `receipt config check`
validates a deployment's environment, prints it with secrets redacted and checks the database, before
the server is started ([configuration.md](../configuration.md#checking-the-configuration)). In production:

- Keep the secrets (the DSNs, the API key, the subject-hash secret, the webhook and metrics tokens,
  the SCIM token, the licence key, the connector credentials) in your secrets manager, and prefer
  scoped keys and SSO over the break-glass `RECEIPTDB_API_KEY`.
- The master key for crypto-shredding should come from your KMS or Vault as an encrypted data key
  (`RECEIPTDB_MASTER_KEY_KMS_CIPHERTEXT`, its GCP and Azure equivalents, or HashiCorp Vault's Transit engine,
  `RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT`; [Backups and erasure](backup-restore.md#backups-and-erasure)): the plaintext never leaves process memory.
  `RECEIPTDB_MASTER_KEY_FILE` reads a mounted secret instead; `RECEIPTDB_MASTER_KEY` inline is for development only.
- Every secret can be a file: `NAME_FILE` names it ([configuration.md](../configuration.md)), and the connection
  strings are read from theirs at each new connection, so a rotated database password needs no restart. In the Helm
  chart, `extraVolumes` and `extraVolumeMounts` mount them, the signing key too.

### Rotating the API key

`RECEIPTDB_API_KEY` is read at start, so a new key reaches the replicas by a rolling restart, and for that while the
old key is accepted beside it:

1. Put the new key in `RECEIPTDB_API_KEY`, the old one in `RECEIPTDB_API_KEY_PREVIOUS`, and when the old one should stop
   in `RECEIPTDB_API_KEY_PREVIOUS_UNTIL` (an RFC 3339 time with its offset, at most 7 days ahead); roll the replicas.
   In the Helm chart the two keys go in the secret `existingSecret` names, or as `_FILE` mounts (the Vault examples in
   `deploy/helm/examples/` show `RECEIPTDB_API_KEY_PREVIOUS_FILE`, commented), and `_UNTIL`, not a secret, beside them
   or in `env`.
2. Move the clients to the new key. A request with the old one acts as the API key does; each process warns at its first
   such request, naming the time left, and `receiptdb_api_key_requests_total{form="previous"}` counts them (summed
   across replicas, it is the clients still to move).
3. Remove `RECEIPTDB_API_KEY_PREVIOUS` and `_UNTIL` and roll again, or let `_UNTIL` pass: from then the old key is a
   wrong key (401). A replica started after `_UNTIL` still starts, with a warning to remove them.

`receipt config check` refuses a previous key without the key, equal to it, without `_UNTIL`, or with one more than 7
days ahead, as the server's start does; a key under 32 characters is a warning.

## Secrets from Vault

<a id="secrets-from-vault"></a>Two ways to bring secrets from HashiCorp Vault into the pods, both as files, with no
`envFrom` and nothing in the image; each has a worked values file in `deploy/helm/examples/`, which the chart's
tests render. The master key's own setup (Transit, the auth methods, rotation) is in
[enterprise/key-management.md](../enterprise/key-management.md#hashicorp-vault). Both log in with the pods' service
account, so both set `serviceAccount.automountToken: true`: the chart mounts no service-account token otherwise,
since ReceiptDB never calls the Kubernetes API.

- **The Vault Agent injector** (`vault-agent.yaml`, recommended): the Agent runs beside the API, logs in with the
  pod's service account (Kubernetes auth, a role bound to `serviceAccount`), and renders each secret to a file under
  `/vault/secrets`: the DSN from the database engine through a template, the API key, the licence and the master
  key's ciphertext from KV. The server's one Transit call goes through the Agent's listener
  (`RECEIPTDB_VAULT_AUTH=agent`), so the pod holds no Vault credential. The Jobs (the index Job, the CronJobs, the
  `pii scan` Job) run the Agent as an init container only (`vault.hashicorp.com/agent-pre-populate-only: "true"` in
  `jobPodAnnotations`): a sidecar would keep a Job's pod running for ever, a CronJob under `Forbid` would never run
  again, and `helm upgrade` would wait on the index hook until it timed out. Without a listener there, they log in
  themselves (`jobEnv`: `RECEIPTDB_VAULT_AUTH=kubernetes`). `jobPodAnnotations` is never copied from `podAnnotations`
  for this reason. The watchers (the connectors' and the authorization watcher) run for ever, so they run the Agent
  as a sidecar, as the API does (`watcherPodAnnotations`, the API's annotations in the example): an init container
  there would render the DSN once, and after Vault's first rotation each watcher's next new connection would fail
  until the pod restarted. They take `jobEnv`, so they log in themselves too. Unset, `watcherPodAnnotations` is
  `jobPodAnnotations`, the init-only Agent: set it when you use the Agent with a rotated password. The API pods'
  `migrate` init container runs before the Agent's sidecar has rendered anything, so with the Agent set
  `vault.hashicorp.com/agent-init-first: "true"` in `podAnnotations` (the example does): the Agent's own init
  container then renders the files first.
- **The Secrets Store CSI driver** with Vault's provider (`vault-csi.yaml` and the `SecretProviderClass` beside it):
  one file per object under `/mnt/secrets`, mounted through `extraVolumes`; every pod logs in for the master key with
  `RECEIPTDB_VAULT_AUTH=kubernetes`. Vault's CSI provider writes one field per file and has no templates, so it can't
  build a connection string from the database engine's username and password: here the DSN is kept whole in KV. With
  the driver's rotation on, a DSN changed in KV reaches the next connection. The driver's "sync as a Kubernetes
  Secret" works with `existingSecret` too, without rotation.

**Database passwords from Vault's database engine.** Use a *static role*: Vault rotates the password of the role the
server already connects as, which keeps its ownership and grants (`vault write database/static-roles/receiptdb
db_name=… username=receipt rotation_period=24h`, and the Agent's template reads `database/static-creds/receiptdb`).
The server reads `RECEIPTDB_DSN_FILE` (and `RECEIPTDB_DIRECT_DSN_FILE`, `RECEIPTDB_KEYSTORE_DSN_FILE`) at each new
connection; connections already open keep working, since Postgres checks a password only at connect. Between Vault's
change and the Agent's rewrite of the file, the server's pools retry a refused connection with backoff, reading the
file each time; the CLI, the jobs and the server's own direct connections read it again once, a second later. Pooled
connections are replaced after `RECEIPTDB_POOL_MAX_LIFETIME` (an hour) regardless. *Dynamic* roles, a new Postgres
role per lease dropped at its end, are not supported: the server creates and migrates tables at runtime, and they
would belong to a role about to be dropped ([limitations.md](../limitations.md#scope)). Behind PgBouncer the
application authenticates to PgBouncer, so PgBouncer must learn the new password: its `auth_query` (through an
`auth_user`, with SCRAM on both sides) does, a static `userlist.txt` doesn't. The rotation test runs on a direct
connection; through PgBouncer it is not yet tested.

## Security hardening

- Terminate TLS at the load balancer; the API speaks plain HTTP inside your network.
- When the API is authenticated (an API key, or Enterprise's scoped keys or sign-in), `/metrics` answers 401 unless the scraper brings `RECEIPTDB_METRICS_TOKEN` (or `RECEIPTDB_METRICS_PUBLIC=1` opens it; `RECEIPTDB_METRICS=off` removes it). `/docs`, `/redoc` and `/openapi.json` answer without an API key: they hold the API's shape, no data; `RECEIPTDB_API_DOCS=off` removes the two pages and puts `/openapi.json` behind the key, if the API is reachable from outside your network. With the Enterprise explorer licensed they are off unless `RECEIPTDB_API_DOCS=on`.
- Don't expose Postgres publicly. Give the API a role that owns only its schemas.
- Slow clients can't hold the API's turns. A request takes a turn (one of `RECEIPTDB_POOL_SIZE` database connections per process) only once its whole body has arrived. Until then it waits outside, with `RECEIPTDB_BODY_TIMEOUT` (60 s) for the whole body and at most `RECEIPTDB_BODY_BUFFERS` bodies (128) arriving at once in a process, the bodies arriving and the whole ones waiting their turn holding at most `RECEIPTDB_BODY_BUFFER_BYTES` (128 MiB) between them. Past those a body still arriving gets 408, so a flood of uploads that never finish keeps out no request that sends its body promptly, with or without a key, with an Enterprise bearer, on SCIM and on the DSR webhooks. The body that gives way is the oldest of the client address holding the most (an IPv6 /64 is one address), so a flood from one address displaces itself and not another client's large upload over a slow link; among addresses holding the same it is the body arriving longest. The address is the one the server sees: behind a proxy that doesn't buffer requests, set `RECEIPTDB_FORWARDED_ALLOW_IPS`, or every client is the proxy's address. A process's memory for request bodies is then at most `RECEIPTDB_BODY_BUFFER_BYTES` plus `RECEIPTDB_POOL_SIZE` × `RECEIPTDB_MAX_BODY_BYTES` for the requests being served (128 MiB + 160 MiB at the defaults, before parsing), whatever clients send. `receiptdb_gate_requests_total` counts these as `body_late`, `body_displaced` and `body_busy` ([monitoring.md](monitoring.md)). Clients that upload large bodies over slow links need `RECEIPTDB_BODY_TIMEOUT` raised with `RECEIPTDB_MAX_BODY_BYTES`; a proxy that buffers requests, like ingress-nginx by default, sends each body at once.
- Prefer scoped keys (`receipt-ee key create`) and SSO over the break-glass key; revoke keys you don't use.
- Keep `RECEIPTDB_SCAN=heuristics` on and add a classifier (`prompt-guard`, `lakera`, `model`) for sources you don't control ([Scanning new sources](../guides/content-safety.md#scanning-new-sources)).
- Label sources at ingestion (`trust`, `license`, `readers`, `subjects`). Unlabelled sources get the most restrictive trust and licence (untrusted, restricted), but a source without `readers` is readable by everyone, anonymous callers included: give `readers` to anything that isn't for everyone.
- Run `receipt-ee anchor-log` hourly and ship its output off the database host; run `receipt-ee verify-log --public-key=<key> --anchors <file>` on a schedule and alert on failure.

### Rate limits

Two limits, both per server process and both off by default:

- **Requests per caller:** `RECEIPTDB_RATE_LIMIT` requests a second (and `RECEIPTDB_RATE_BURST` at once, twice the rate
  by default) for each caller: the API key (its previous form counted with it), each Enterprise key, signed-in user and
  SCIM token, and on a server without authentication (loopback only) every caller as one, `anonymous`. It covers `/v1`,
  `/mcp` and SCIM; `/health`, `/ready`, `/metrics` and the DSR webhooks (OneTrust's and Transcend's, authenticated by
  their own signatures, [Data-subject requests](../compliance/dsr.md#data-subject-requests)) are exempt. Over it, 429 with `Retry-After`; the clients' errors carry it (`ApiError.retry_after`, the TypeScript
  client's `retryAfter`), and `receiptdb_rate_limited_total{caller_kind,tenant}` counts the refusals. In Enterprise the
  limit is charged after the key or token is verified and before the tenant's quotas, so a refused request costs no
  quota. With one API key in Community, it is a cap on the deployment's traffic per process.
- **Failed authentications per client address:** `RECEIPTDB_AUTH_FAILURES_PER_MINUTE`. Past it, an address gets 429 for
  every request, the right key included, until it refills: it slows a scan of keys and the 401s it would log. Each
  request takes its token before its key is compared and gets it back once the key verifies, so keys sent all at once
  are compared no more often than the limit allows. A request that finds the address's last tokens taken by
  comparisons still under way waits for them to end (at most 5 seconds) instead of being refused, so requests with
  the right key aren't refused for arriving together. The address is the TCP peer unless the peer is a proxy named in
  `RECEIPTDB_FORWARDED_ALLOW_IPS` (`receipt serve
  --forwarded-allow-ips`), whose `X-Forwarded-For` then names the client. **Behind an ingress or a load balancer, set
  that first** (in the Helm chart, `env.RECEIPTDB_FORWARDED_ALLOW_IPS`): without it every client has the proxy's
  address, and one client's failures, a service still on a rotated-out key say, lock all of them out. `receipt config
  check` warns when the throttle is on and no proxy is trusted. **The trusted set must hold no client.** From a trusted
  peer the server (uvicorn) reads `X-Forwarded-For` from the right, skips every address in the trusted set and takes
  the first that isn't (under `*`, the leftmost). A proxy that appends its client's address to the header the client
  sent (AWS ALB, HAProxy's `option forwardfor`, Envoy and Istio) leaves the entries before it the client's own choice:
  if the trusted set holds the client's real address too (a pod network or a subnet shared with callers), that address
  is skipped and the forged one believed, so a scanner names a fresh address for each attempt and is never throttled,
  and the access log's `client` is forged with it. So: behind a proxy that replaces the header (ingress-nginx's
  default; Traefik's, unless its entry point's `forwardedHeaders.trustedIPs` or `insecure` trusts the peer), `*` with a
  NetworkPolicy that admits only the proxy; behind one that appends, the proxy's own addresses and nothing more, which
  in a cluster means a controller with addresses of its own (a dedicated node pool, `hostNetwork`, a static range),
  never the pod network's CIDR. A replacing proxy is safe only as the first hop: behind a load balancer, its own trust
  list must name only that balancer (ingress-nginx's `proxy-real-ip-cidr` with `use-forwarded-headers`, whose default
  `0.0.0.0/0` trusts every upstream and passes the client's own entry on as the only one; Traefik's
  `forwardedHeaders.trustedIPs`), and no value of `RECEIPTDB_FORWARDED_ALLOW_IPS` can correct a proxy that trusts
  too much. The chart ships no NetworkPolicy; the one `*` relies on is yours. A client address that isn't an IP
  address counts as one, `invalid`.

With N replicas of W workers a caller may make N x W times the rate: the limits blunt a runaway client, and an exact
limit across a deployment belongs in front of it. Enterprise's daily quotas per tenant are exact across replicas (after a
database failover a day's count can be short, never over:
[tenants](../enterprise/tenants.md#counts-across-a-failover)).

## What leaves your network

Nothing, unless a setting names a destination. The list, with the switch for each; `receipt config check`
shows which are set:

- **The configured model** (`RECEIPTDB_MODEL`, default `anthropic:…`, so Anthropic's API; `RECEIPTDB_MODEL_BASE_URL`
  or `OPENAI_BASE_URL` for an OpenAI-compatible endpoint, `RECEIPTDB_MODEL_REGION` for Bedrock): called by
  `receipt ask`, `receipt follow-up --reanswer`, grounding checks when `RECEIPTDB_GROUNDING=model` (the model
  `RECEIPTDB_GROUNDING_MODEL` names, if set), and the model injection scanner (`RECEIPTDB_SCAN=model`, or your code's).
  Search, explain, lineage, retraction and erasure never call a model. An `ollama:` model or an OpenAI-compatible
  endpoint on this machine (a loopback host) is the destination `local`; an Ollama elsewhere is `ollama`. No model is
  sent content whose egress labels don't allow its destination.
- **Memory extraction** (`RECEIPTDB_MEMORY_MODEL`): the `/v1/memory` endpoints call the model it names,
  and don't exist without it. An embedder alone (`RECEIPTDB_EMBED_MODEL`, `RECEIPTDB_MEMORY_EMBED_MODEL`) calls no model.
- **Embeddings.** `openai:<model>` and `ollama:<model>` embedders call the endpoint in
  `RECEIPTDB_EMBED_BASE_URL` (OpenAI's API by default for `openai:`, Ollama's on this machine for `ollama:`), and
  never with a record whose egress labels don't allow it. A sentence-transformers model runs
  locally, but its weights are downloaded from huggingface.co the first time; the log says so before it
  happens (the CLI's default embedder is one), `HF_HUB_OFFLINE=1` refuses it, and the `hash` embedder
  needs nothing.
- **Scanners** (`RECEIPTDB_SCAN`): `lakera` sends each new source's text to Lakera Guard
  (`RECEIPTDB_LAKERA_URL`), `http` to your service (`RECEIPTDB_SCAN_HTTP_URL`), `model` to the configured model, and
  `pii` to a Presidio analyzer service when `RECEIPTDB_PII_URL` names one (unset, Presidio runs in the process); never a
  source whose egress labels don't allow that destination. `prompt-guard` runs locally, but its weights come from
  huggingface.co unless `RECEIPTDB_PROMPT_GUARD_MODEL` names a directory.
- **Webhooks** (`RECEIPTDB_WEBHOOK_URL`, and each Enterprise tenant's endpoint): lifecycle events are POSTed
  there, signed.
- **The audit log to a SIEM** (`RECEIPTDB_SIEM_SPLUNK_URL`, `RECEIPTDB_SIEM_OTLP_URL`, `RECEIPTDB_SIEM_SYSLOG_URL`): each
  sink set gets the events ([ops/integrations.md](integrations.md#exporting-the-audit-log-to-a-siem)).
- **Answers as spans** (`RECEIPTDB_LANGFUSE_URL`, `RECEIPTDB_PHOENIX_URL`): answer receipts go to Langfuse or Phoenix,
  their content as `RECEIPTDB_ANSWER_SPANS_CONTENT` allows ([ops/integrations.md](integrations.md#answers-in-langfuse-and-phoenix)).
- **Lineage** (`RECEIPTDB_OPENLINEAGE_URL`): lineage events go to the OpenLineage endpoint
  ([ops/integrations.md](integrations.md#lineage-in-a-data-catalog-openlineage)).
- **Privacy-request platforms:** Transcend's Sombra gateway (`RECEIPTDB_TRANSCEND_SOMBRA_URL`) receives each request's
  result and is asked for its signing key; OneTrust (`RECEIPTDB_ONETRUST_URL`) is polled every
  `RECEIPTDB_ONETRUST_POLL_SECONDS` and told each result ([compliance/dsr.md](../compliance/dsr.md#data-subject-requests)).
- **Tracing** (`RECEIPTDB_TRACING=on`): spans go to the OTLP endpoint the OpenTelemetry SDK's own
  `OTEL_EXPORTER_OTLP_ENDPOINT` names (localhost by default).
- **Importing** (`receipt import`): reads the store the command names, with `RECEIPTDB_IMPORT_API_KEY` or
  `RECEIPTDB_IMPORT_DSN`.
- **Enterprise:** the master key is unwrapped at start through AWS KMS, Google Cloud KMS or Azure Key Vault when a
  `RECEIPTDB_MASTER_KEY_*_CIPHERTEXT` is set, or HashiCorp Vault's Transit engine at `VAULT_ADDR` with
  `RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT`; a separate key store database when `RECEIPTDB_KEYSTORE_DSN` names one;
  `RECEIPTDB_OIDC_ISSUER` is fetched for its discovery document and signing keys (at the first sign-in, then hourly,
  and on a token signed by an unknown key at most every 30 s), and the explorer's browser signs in there; the
  authorization engine (`RECEIPTDB_AUTHZ_URL`, SpiceDB or OpenFGA) is asked for groups and readers;
  `receipt-ee sync` calls the connector's API (Google Drive, SharePoint, Slack, Confluence at `CONFLUENCE_URL`, S3 and
  SQS, Cloud Storage and Pub/Sub, Blob Storage and Storage queues) with the credentials you give it, and Google's Admin
  SDK Directory API with `receipt-ee sync gdrive --group-ids`; and the API server itself reads Graph, Drive or
  Confluence (or the engine) for a connector synced with `--recheck`
  ([enterprise/live-recheck.md](../enterprise/live-recheck.md)).
- **Your framework's own telemetry.** Haystack sends anonymous usage events to deepset (PostHog) when a pipeline runs
  (the first run, then at most once a minute per pipeline), with ReceiptDB's document store in it or not, unless
  `HAYSTACK_TELEMETRY_ENABLED=False` is set before Haystack is imported; ReceiptDB leaves that setting to you, since it
  is your process's. ReceiptDB does not switch on LangChain's tracing to LangSmith (`LANGSMITH_TRACING`,
  `LANGCHAIN_TRACING_V2` or their older names); leaving it off is yours to do. The images contain neither framework.
- **Never:** no telemetry, by default or ever: no usage statistics, no update checks, no licence server (licences are
  verified offline against an embedded public key), and the MCP endpoint calls nothing (the agent's model is the
  agent's). The code has none of them, and `tests/test_telemetry.py` checks what it runs: no analytics client
  is imported, importing any module reaches nothing, and the API server with no destination set (so no embedder and
  no `/mcp`), through a write, a search, an explanation, a retraction and an erasure, reaches nothing but its
  database. Opt-in usage statistics, if ever offered, would come with their own decision: anonymous counts
  only, documented field by field, shown to you before anything is sent, and off when air-gapped.

Every outbound call is bounded in size and time, so an endpoint that answers without end, or drips its answer,
can't grow the server's memory or hold its thread:

- **ReceiptDB's own calls** (`receiptdb/outbound.py`): a sender that keeps only a line of the answer (webhooks, the
  SIEM, span and lineage sinks, Sombra's results) reads its first 64 KiB; a reply that is parsed (an OpenAI-compatible
  model's or embeddings endpoint's, a scanner's, Presidio's, OneTrust's, an importer's page) is refused past 16 MiB,
  256 MiB for vectors. The deadline covers the whole call, connecting, the request, the status line and headers
  included: every read and write waits only for what it leaves, so a server that drips its headers is cut off too.
  Sizes are counted as the answer unpacks, so a small compressed answer can't unpack past its cap. Resolving the
  host's name is the system resolver's, under its own timeouts.
- **An `anthropic:` model**: the SDK's own HTTP client under the same bounds, the whole request within
  `RECEIPTDB_MODEL_TIMEOUT`, its answer 16 MiB at most, and no retries, so the timeout is the call's bound. The
  environment's proxy settings (`HTTPS_PROXY`, `NO_PROXY`) apply as they do to the SDK's own client.
- **A `bedrock:` model**: botocore's settings, one attempt, 10 s to connect and `RECEIPTDB_MODEL_TIMEOUT` for each
  read. botocore has no overall deadline or answer-size setting; the endpoint is AWS's own.
- **Enterprise:**
  - the connectors (Google Drive, SharePoint and Graph, Slack, Confluence, S3 and SQS, Cloud Storage and Pub/Sub,
    Blob Storage and Storage queues), in a sync and in the live recheck: each request, each retry, whole within 300 s,
    a listing or other answer refused past 64 MiB, a file's content past the connector's `--max-bytes` as it is read
    (a file is one request: with `--max-bytes` raised far past its 25 MiB, it must still arrive within the 300 s);
  - the authorization engine (SpiceDB, OpenFGA): each request whole within `RECEIPTDB_AUTHZ_TIMEOUT_SECONDS` (the
    live recheck's own deadline there), its answer 16 MiB at most; SpiceDB's Watch feed stays open by design, each
    wait bounded by its quiet period and each message 16 MiB at most;
  - the identity provider (`RECEIPTDB_OIDC_ISSUER`: Okta, Entra ID or any other): the discovery document and key set,
    each fetch whole within 10 s, 16 MiB at most;
  - HashiCorp Vault: each request whole within 10 s (or the start window, if shorter), its answer 64 KiB at most;
  - the engine, the identity provider and Vault are reached through the environment's proxy settings (`HTTPS_PROXY`,
    `NO_PROXY`) when there are any, under the same bounds;
  - AWS KMS, Google Cloud KMS and Azure Key Vault: their SDKs' timeouts and retries, bounded by
    `RECEIPTDB_MASTER_KEY_STARTUP_SECONDS` ([enterprise/key-management.md](../enterprise/key-management.md));
  - the separate key store database (`RECEIPTDB_KEYSTORE_DSN`): a pooled PostgreSQL connection, its wait and each
    statement bounded as the ledger's are.
